use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use aionui_api_types::WebSocketMessage;
use aionui_realtime::{
    ConnectionId, MessageRouter, NoopMessageRouter, WebSocketCloseCode, WebSocketManager, WsHandlerState,
    ws_upgrade_handler,
};
use axum::Router;
use axum::routing::get;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite;

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

/// Start an axum server with the WebSocket handler and return its address.
async fn start_server(state: WsHandlerState) -> SocketAddr {
    let app = Router::new().route("/ws", get(ws_upgrade_handler)).with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    addr
}

fn default_state() -> (WsHandlerState, Arc<WebSocketManager>) {
    let manager = Arc::new(WebSocketManager::new());
    let state = WsHandlerState {
        manager: manager.clone(),
        router: Arc::new(NoopMessageRouter),
        token_validator: Arc::new(|t| t == "valid-token"),
        token_user_resolver: Arc::new(|t| {
            Box::pin(async move { (t == "valid-token").then(|| "test-user".to_owned()) })
        }),
        token_extractor: Arc::new(|headers| {
            headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.strip_prefix("Bearer "))
                .map(|s| s.to_owned())
        }),
    };
    (state, manager)
}

/// Connect with an Authorization header.
async fn connect_with_token(
    addr: SocketAddr,
    token: &str,
) -> (
    futures_util::stream::SplitSink<
        tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
        tungstenite::Message,
    >,
    futures_util::stream::SplitStream<
        tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    >,
) {
    connect_with_token_query(addr, token, "").await
}

/// Connect with an Authorization header and an optional query string (e.g. `?heartbeat=1`).
async fn connect_with_token_query(
    addr: SocketAddr,
    token: &str,
    query: &str,
) -> (
    futures_util::stream::SplitSink<
        tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
        tungstenite::Message,
    >,
    futures_util::stream::SplitStream<
        tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    >,
) {
    let url = format!("ws://{addr}/ws{query}");
    let request = tungstenite::http::Request::builder()
        .uri(&url)
        .header("Host", addr.to_string())
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header("Sec-WebSocket-Key", tungstenite::handshake::client::generate_key())
        .header("Authorization", format!("Bearer {token}"))
        .body(())
        .unwrap();

    let (ws, _) = tokio_tungstenite::connect_async(request).await.unwrap();
    ws.split()
}

/// Connect without any auth header.
async fn connect_no_token(
    addr: SocketAddr,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let url = format!("ws://{addr}/ws");
    let (ws, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    ws
}

/// Read the next text message within a timeout.
async fn read_text<S>(stream: &mut S) -> Value
where
    S: StreamExt<Item = Result<tungstenite::Message, tungstenite::Error>> + Unpin,
{
    let timeout = Duration::from_secs(5);
    tokio::time::timeout(timeout, async {
        loop {
            match stream.next().await {
                Some(Ok(tungstenite::Message::Text(t))) => {
                    return serde_json::from_str::<Value>(&t).unwrap();
                }
                Some(Ok(tungstenite::Message::Close(_))) => {
                    panic!("unexpected close frame");
                }
                Some(Err(e)) => {
                    panic!("read error: {e}");
                }
                None => {
                    panic!("stream ended");
                }
                _ => continue, // skip ping/pong/binary
            }
        }
    })
    .await
    .expect("read timed out")
}

/// Read until a close frame is received, returning the close code.
async fn read_close<S>(stream: &mut S) -> Option<u16>
where
    S: StreamExt<Item = Result<tungstenite::Message, tungstenite::Error>> + Unpin,
{
    let timeout = Duration::from_secs(5);
    tokio::time::timeout(timeout, async {
        loop {
            match stream.next().await {
                Some(Ok(tungstenite::Message::Close(frame))) => {
                    return frame.map(|f| f.code.into());
                }
                Some(Ok(_)) => continue,
                Some(Err(_)) => return None,
                None => return None,
            }
        }
    })
    .await
    .expect("read_close timed out")
}

fn send_json(text: &str) -> tungstenite::Message {
    tungstenite::Message::Text(text.into())
}

fn assert_realtime_error(msg: &Value, code: &str, recoverable: bool) {
    assert_eq!(msg["name"], "realtime.error");
    assert_eq!(msg["data"]["code"], code);
    assert!(msg["data"]["message"].is_string());
    assert_eq!(msg["data"]["recoverable"], recoverable);
    assert!(msg["data"]["details"].is_object());
}

fn assert_invalid_message_error(msg: &Value) {
    assert_realtime_error(msg, "REALTIME_INVALID_MESSAGE", true);
    assert_eq!(
        msg["data"]["details"]["expected"],
        r#"{ "name": "event-name", "data": {...} }"#
    );
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn valid_token_connects_successfully() {
    let (state, manager) = default_state();
    let addr = start_server(state).await;

    let (_tx, _rx) = connect_with_token(addr, "valid-token").await;

    // Allow connection to register
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(manager.client_count(), 1);
}

#[tokio::test]
async fn no_token_closes_with_1008() {
    let (state, _) = default_state();
    let addr = start_server(state).await;

    let mut ws = connect_no_token(addr).await;

    let msg = read_text(&mut ws).await;
    assert_realtime_error(&msg, "REALTIME_AUTH_MISSING", false);

    let code = read_close(&mut ws).await;
    assert_eq!(code, Some(1008));
}

#[tokio::test]
async fn invalid_token_sends_realtime_auth_expired_then_closes() {
    let (state, _) = default_state();
    let addr = start_server(state).await;

    let (_, mut rx) = connect_with_token(addr, "bad-token").await;

    let msg = read_text(&mut rx).await;
    assert_realtime_error(&msg, "REALTIME_AUTH_EXPIRED", false);

    let code = read_close(&mut rx).await;
    assert_eq!(code, Some(1008));
}

#[tokio::test]
async fn invalid_json_message_returns_error() {
    let (state, _) = default_state();
    let addr = start_server(state).await;

    let (mut tx, mut rx) = connect_with_token(addr, "valid-token").await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    tx.send(send_json("not valid json")).await.unwrap();

    let msg = read_text(&mut rx).await;
    assert_invalid_message_error(&msg);

    let payload = json!({
        "name": "subscribe-show-open",
        "data": {"id": "still-open", "data": {"properties": ["openFile"]}}
    });
    tx.send(send_json(&payload.to_string())).await.unwrap();

    let msg = read_text(&mut rx).await;
    assert_eq!(msg["name"], "show-open-request");
    assert_eq!(msg["data"]["id"], "still-open");
}

#[tokio::test]
async fn missing_fields_returns_error() {
    let (state, _) = default_state();
    let addr = start_server(state).await;

    let (mut tx, mut rx) = connect_with_token(addr, "valid-token").await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    tx.send(send_json(r#"{"foo":"bar"}"#)).await.unwrap();

    let msg = read_text(&mut rx).await;
    assert_invalid_message_error(&msg);
}

#[tokio::test]
async fn invalid_envelope_returns_error() {
    let (state, _) = default_state();
    let addr = start_server(state).await;

    let (mut tx, mut rx) = connect_with_token(addr, "valid-token").await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    tx.send(send_json(r#"{"name":"","data":{}}"#)).await.unwrap();

    let msg = read_text(&mut rx).await;
    assert_invalid_message_error(&msg);
}

#[tokio::test]
async fn subscribe_show_open_replies_with_show_open_request() {
    let (state, _) = default_state();
    let addr = start_server(state).await;

    let (mut tx, mut rx) = connect_with_token(addr, "valid-token").await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Mirrors the @office-ai/platform bridge envelope shape produced by
    // `invoke('show-open', { properties: ['openFile'] })`.
    let payload = json!({
        "name": "subscribe-show-open",
        "data": {"id": "abc123", "data": {"properties": ["openFile"]}}
    });
    tx.send(send_json(&payload.to_string())).await.unwrap();

    let msg = read_text(&mut rx).await;
    assert_eq!(msg["name"], "show-open-request");
    assert_eq!(msg["data"]["id"], "abc123");
    assert_eq!(msg["data"]["isFileMode"], true);
    assert_eq!(msg["data"]["properties"], json!(["openFile"]));
}

#[tokio::test]
async fn subscribe_show_open_directory_mode() {
    let (state, _) = default_state();
    let addr = start_server(state).await;

    let (mut tx, mut rx) = connect_with_token(addr, "valid-token").await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    let payload = json!({
        "name": "subscribe-show-open",
        "data": {"id": "dir1", "data": {"properties": ["openFile", "openDirectory"]}}
    });
    tx.send(send_json(&payload.to_string())).await.unwrap();

    let msg = read_text(&mut rx).await;
    assert_eq!(msg["name"], "show-open-request");
    assert_eq!(msg["data"]["id"], "dir1");
    assert_eq!(msg["data"]["isFileMode"], false);
}

#[tokio::test]
async fn broadcast_reaches_all_connected_clients() {
    let (state, manager) = default_state();
    let addr = start_server(state).await;

    let (_, mut rx1) = connect_with_token(addr, "valid-token").await;
    let (_, mut rx2) = connect_with_token(addr, "valid-token").await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert_eq!(manager.client_count(), 2);

    let event = WebSocketMessage::new("test-broadcast", json!({"seq": 1}));
    manager.broadcast_all(event);

    let msg1 = read_text(&mut rx1).await;
    let msg2 = read_text(&mut rx2).await;

    assert_eq!(msg1["name"], "test-broadcast");
    assert_eq!(msg2["name"], "test-broadcast");
}

#[tokio::test]
async fn unicast_reaches_only_target() {
    let (state, manager) = default_state();
    let addr = start_server(state).await;

    let (_, mut rx1) = connect_with_token(addr, "valid-token").await;
    let (_, mut rx2) = connect_with_token(addr, "valid-token").await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert_eq!(manager.client_count(), 2);

    // IDs are sequential starting from 1
    let first_conn_id = ConnectionId(1);

    let msg = WebSocketMessage::new("unicast-test", json!({"target": true}));
    manager.send_to(first_conn_id, msg);

    let received = read_text(&mut rx1).await;
    assert_eq!(received["name"], "unicast-test");

    // rx2 should not have received anything — check with short timeout
    let timeout_result = tokio::time::timeout(Duration::from_millis(200), rx2.next()).await;
    assert!(timeout_result.is_err(), "rx2 should not receive the unicast");
}

#[tokio::test]
async fn client_disconnect_removes_from_manager() {
    let (state, manager) = default_state();
    let addr = start_server(state).await;

    let (mut tx, _rx) = connect_with_token(addr, "valid-token").await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(manager.client_count(), 1);

    // Send close frame
    tx.send(tungstenite::Message::Close(None)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert_eq!(manager.client_count(), 0);
}

#[tokio::test]
async fn pong_message_does_not_generate_response() {
    let (state, _) = default_state();
    let addr = start_server(state).await;

    let (mut tx, mut rx) = connect_with_token(addr, "valid-token").await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    let pong = json!({"name": "pong", "data": {}});
    tx.send(send_json(&pong.to_string())).await.unwrap();

    // pong should not generate any response
    let timeout_result = tokio::time::timeout(Duration::from_millis(200), rx.next()).await;
    assert!(timeout_result.is_err(), "pong should not generate a response");
}

#[tokio::test]
async fn unknown_message_routed_to_message_router() {
    use std::sync::atomic::{AtomicBool, Ordering};

    struct TrackingRouter {
        called: AtomicBool,
    }
    impl MessageRouter for TrackingRouter {
        fn route(&self, _conn_id: ConnectionId, _user_id: &str, _name: &str, _data: Value) -> bool {
            self.called.store(true, Ordering::Relaxed);
            true
        }
    }

    let manager = Arc::new(WebSocketManager::new());
    let router = Arc::new(TrackingRouter {
        called: AtomicBool::new(false),
    });
    let state = WsHandlerState {
        manager: manager.clone(),
        router: router.clone(),
        token_validator: Arc::new(|t| t == "valid-token"),
        token_user_resolver: Arc::new(|t| {
            Box::pin(async move { (t == "valid-token").then(|| "test-user".to_owned()) })
        }),
        token_extractor: Arc::new(|headers| {
            headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.strip_prefix("Bearer "))
                .map(|s| s.to_owned())
        }),
    };

    let addr = start_server(state).await;
    let (mut tx, _rx) = connect_with_token(addr, "valid-token").await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    let msg = json!({"name": "custom.business-event", "data": {"key": "val"}});
    tx.send(send_json(&msg.to_string())).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert!(router.called.load(Ordering::Relaxed));
}

#[tokio::test]
async fn multiple_concurrent_connections() {
    let (state, manager) = default_state();
    let addr = start_server(state).await;

    let mut handles = Vec::new();
    for _ in 0..10 {
        handles.push(tokio::spawn(
            async move { connect_with_token(addr, "valid-token").await },
        ));
    }

    let mut connections = Vec::new();
    for h in handles {
        connections.push(h.await.unwrap());
    }

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(manager.client_count(), 10);
}

// ---------------------------------------------------------------------------
// Server-initiated close / cleanup (BUG-150)
// ---------------------------------------------------------------------------

struct RecordingRouter {
    disconnected: std::sync::Mutex<Vec<ConnectionId>>,
}

impl RecordingRouter {
    fn new() -> Self {
        Self {
            disconnected: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn disconnected(&self) -> Vec<ConnectionId> {
        self.disconnected.lock().unwrap().clone()
    }
}

impl MessageRouter for RecordingRouter {
    fn route(&self, _conn_id: ConnectionId, _user_id: &str, _name: &str, _data: Value) -> bool {
        false
    }

    fn on_disconnect(&self, conn_id: ConnectionId) {
        self.disconnected.lock().unwrap().push(conn_id);
    }
}

fn recording_state() -> (WsHandlerState, Arc<WebSocketManager>, Arc<RecordingRouter>) {
    let manager = Arc::new(WebSocketManager::new());
    let router = Arc::new(RecordingRouter::new());
    let state = WsHandlerState {
        manager: manager.clone(),
        router: router.clone(),
        token_validator: Arc::new(|t| t == "valid-token"),
        token_user_resolver: Arc::new(|t| {
            Box::pin(async move { (t == "valid-token").then(|| "test-user".to_owned()) })
        }),
        token_extractor: Arc::new(|headers| {
            headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.strip_prefix("Bearer "))
                .map(|s| s.to_owned())
        }),
    };
    (state, manager, router)
}

async fn wait_for(predicate: impl Fn() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        if predicate() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("condition not met within 3s");
}

#[tokio::test]
async fn forced_close_delivers_close_frame_1013_and_cleans_up() {
    let (state, manager, router) = recording_state();
    let addr = start_server(state).await;

    let (_tx, mut rx) = connect_with_token(addr, "valid-token").await;
    wait_for(|| manager.client_count() == 1).await;

    let conn_ids = manager.connection_ids_for_user("test-user");
    assert_eq!(conn_ids.len(), 1);
    let conn_id = conn_ids[0];

    assert!(manager.close_client(
        conn_id,
        WebSocketCloseCode::TryAgainLater,
        "ordered stream backpressure"
    ));
    assert_eq!(manager.client_count(), 0, "close_client removes the connection");

    let code = read_close(&mut rx).await;
    assert_eq!(
        code,
        Some(1013),
        "forced close must deliver a 1013 TryAgainLater close frame"
    );
    wait_for(|| router.disconnected().contains(&conn_id)).await;

    // The server accepts a fresh connection after the forced close.
    let (_tx2, _rx2) = connect_with_token(addr, "valid-token").await;
    wait_for(|| manager.client_count() == 1).await;
}

#[tokio::test]
async fn disconnect_user_delivers_auth_error_then_1008_and_cleans_up() {
    let (state, manager, router) = recording_state();
    let addr = start_server(state).await;

    let (_tx, mut rx) = connect_with_token(addr, "valid-token").await;
    wait_for(|| manager.client_count() == 1).await;
    let conn_id = manager.connection_ids_for_user("test-user")[0];

    assert_eq!(manager.disconnect_user("test-user", "session revoked"), 1);
    assert_eq!(manager.client_count(), 0);

    let msg = read_text(&mut rx).await;
    assert_realtime_error(&msg, "REALTIME_AUTH_EXPIRED", false);
    let code = read_close(&mut rx).await;
    assert_eq!(code, Some(1008), "session revocation keeps the auth 1008 close code");
    wait_for(|| router.disconnected().contains(&conn_id)).await;
}

#[tokio::test]
async fn silent_remove_still_closes_and_cleans_up() {
    let (state, manager, router) = recording_state();
    let addr = start_server(state).await;

    let (_tx, mut rx) = connect_with_token(addr, "valid-token").await;
    wait_for(|| manager.client_count() == 1).await;
    let conn_id = manager.connection_ids_for_user("test-user")[0];

    // Even a bare remove (no close signal) must not leave a half-open socket:
    // the send loop drains and emits the fallback close frame.
    manager.remove_client(conn_id);
    assert_eq!(manager.client_count(), 0);

    let code = read_close(&mut rx).await;
    assert_eq!(code, Some(1013), "silent removal falls back to a 1013 close frame");
    wait_for(|| router.disconnected().contains(&conn_id)).await;
}

// ---------------------------------------------------------------------------
// Heartbeat opt-in (`?heartbeat=1`) — BUG-150 submission B
// ---------------------------------------------------------------------------

#[tokio::test]
async fn heartbeat_opt_in_connection_receives_ping_pongs_and_cleans_up() {
    let (state, manager) = default_state();
    let addr = start_server(state).await;

    let (mut tx, mut rx) = connect_with_token_query(addr, "valid-token", "?heartbeat=1").await;
    wait_for(|| manager.client_count() == 1).await;

    // Starting the heartbeat loop ticks immediately; the opt-in connection
    // receives the application-level ping.
    let heartbeat = manager.start_heartbeat_once(Arc::new(|_| true));
    assert!(heartbeat.is_some(), "first start returns the heartbeat handle");
    let msg = read_text(&mut rx).await;
    assert_eq!(msg["name"], "ping");

    // Replying with pong keeps the connection alive.
    tx.send(send_json(r#"{"name":"pong","data":{}}"#)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(manager.client_count(), 1);

    // Closing still cleans up the connection.
    tx.send(tungstenite::Message::Close(None)).await.unwrap();
    wait_for(|| manager.client_count() == 0).await;
}

#[tokio::test]
async fn unmarked_connection_is_skipped_by_heartbeat() {
    let (state, manager) = default_state();
    let addr = start_server(state).await;

    let (_tx, mut rx) = connect_with_token(addr, "valid-token").await;
    wait_for(|| manager.client_count() == 1).await;

    // Even with an always-expired validator, the heartbeat loop must skip a
    // connection that did not opt in — old clients see zero behavior change.
    let heartbeat = manager.start_heartbeat_once(Arc::new(|_| false));
    assert!(heartbeat.is_some());

    let no_message = tokio::time::timeout(Duration::from_millis(300), rx.next()).await;
    assert!(
        no_message.is_err(),
        "unmarked connection must not receive heartbeat pings"
    );
    assert_eq!(
        manager.client_count(),
        1,
        "unmarked connection must not be closed by heartbeat"
    );
}

#[tokio::test]
async fn heartbeat_closes_expired_token_opt_in_connection_with_1008() {
    let (state, manager) = default_state();
    let addr = start_server(state).await;

    let (_tx, mut rx) = connect_with_token_query(addr, "valid-token", "?heartbeat=true").await;
    wait_for(|| manager.client_count() == 1).await;

    // Heartbeat runs with an expired-token validator: the opt-in connection is
    // closed with the auth 1008 code (token expiry keeps auth semantics).
    let heartbeat = manager.start_heartbeat_once(Arc::new(|_| false));
    assert!(heartbeat.is_some());

    let msg = read_text(&mut rx).await;
    assert_realtime_error(&msg, "REALTIME_AUTH_EXPIRED", false);
    let code = read_close(&mut rx).await;
    assert_eq!(code, Some(1008));
    wait_for(|| manager.client_count() == 0).await;
}

// BUG-219: a saturated broadcast queue used to drop the heartbeat ping
// (`try_send` Full) and kill a live connection at the 60s timeout. The ping now
// rides an out-of-band watch slot that the send loop drains ahead of business
// frames, so the client still receives it while the queue is full.
#[tokio::test]
async fn heartbeat_ping_delivered_when_broadcast_queue_is_saturated() {
    let (state, manager) = default_state();
    let addr = start_server(state).await;

    let (mut tx, mut rx) = connect_with_token_query(addr, "valid-token", "?heartbeat=1").await;
    wait_for(|| manager.client_count() == 1).await;

    // Flood the bounded outbound queue while the client is not reading: large
    // frames fill the socket buffers and block the send loop, so the 64-slot
    // channel fills and the manager starts dropping business broadcasts.
    let payload = "x".repeat(128 * 1024);
    for seq in 0..80 {
        manager.broadcast_to_user(
            "test-user",
            WebSocketMessage::new("flood", json!({ "seq": seq, "payload": payload })),
        );
    }

    // Start the heartbeat loop: the immediate tick queues the ping out of band.
    let heartbeat = manager.start_heartbeat_once(Arc::new(|_| true));
    assert!(heartbeat.is_some(), "first start returns the heartbeat handle");

    // Now read: the send loop prefers the pending ping over the remaining
    // business backlog, so the ping arrives even though the queue was full.
    let ping = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let msg = read_text(&mut rx).await;
            if msg["name"] == "ping" {
                break msg;
            }
        }
    })
    .await
    .expect("ping must be delivered while the broadcast queue is saturated");
    assert!(ping["data"]["timestamp"].is_u64());

    tx.send(send_json(r#"{"name":"pong","data":{}}"#)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(manager.client_count(), 1, "the healthy connection stays open");

    tx.send(tungstenite::Message::Close(None)).await.unwrap();
    wait_for(|| manager.client_count() == 0).await;
    heartbeat.unwrap().abort();
}
