use std::sync::Arc;
use std::time::Duration;
use std::{future::Future, pin::Pin};

use aionui_api_types::WebSocketMessage;
use axum::extract::WebSocketUpgrade;
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use axum::http::HeaderMap;
use axum::response::IntoResponse;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::{mpsc, watch};
use tracing::{debug, info};

use crate::manager::{TokenValidator, WebSocketManager};
use crate::router::MessageRouter;
use crate::types::{
    ConnectionClose, ConnectionId, PER_CONNECTION_BUFFER, RealtimeError, WebSocketCloseCode, WsOutbound,
};

/// Extracts a JWT token from WebSocket upgrade request headers.
///
/// Injected by `aionui-app` — wraps `aionui_auth::extract_token_from_ws_headers`
/// so that `aionui-realtime` does not depend on `aionui-auth` directly.
pub type TokenExtractor = Arc<dyn Fn(&HeaderMap) -> Option<String> + Send + Sync>;

/// Resolves a verified JWT token to the active internal user ID it represents.
pub type TokenUserResolver = Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = Option<String>> + Send>> + Send + Sync>;

/// Shared state required by the WebSocket upgrade handler.
#[derive(Clone)]
pub struct WsHandlerState {
    pub manager: Arc<WebSocketManager>,
    pub router: Arc<dyn MessageRouter>,
    pub token_validator: TokenValidator,
    pub token_user_resolver: TokenUserResolver,
    pub token_extractor: TokenExtractor,
}

/// Axum handler for HTTP → WebSocket upgrade.
///
/// Extracts a JWT token from the request headers, validates it,
/// and upgrades the connection to WebSocket on success.
/// On authentication failure, sends `realtime.error` and closes with 1008.
///
/// When the token is carried via `Sec-WebSocket-Protocol`, the server
/// echoes the protocol header back so the client handshake succeeds.
pub async fn ws_upgrade_handler(
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    uri: axum::http::Uri,
    axum::extract::State(state): axum::extract::State<WsHandlerState>,
) -> impl IntoResponse {
    let token = (state.token_extractor)(&headers);
    let heartbeat = heartbeat_opt_in_from_query(uri.query());

    // Echo Sec-WebSocket-Protocol so clients using it for auth
    // receive a valid subprotocol negotiation response.
    let ws = if let Some(protocol) = headers
        .get("sec-websocket-protocol")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_owned())
    {
        ws.protocols([protocol])
    } else {
        ws
    };

    ws.on_upgrade(move |socket| async move {
        handle_socket(socket, token, heartbeat, state).await;
    })
}

/// Whether the upgrade request opted into server heartbeats via the query
/// string (`?heartbeat=1` or `?heartbeat=true`). Unknown/extra parameters are
/// ignored; without the flag the connection keeps the previous no-heartbeat
/// behavior (old clients see zero change).
fn heartbeat_opt_in_from_query(query: Option<&str>) -> bool {
    query
        .map(|q| {
            q.split('&').any(|kv| {
                let (key, value) = kv.split_once('=').unwrap_or((kv, ""));
                key == "heartbeat" && matches!(value, "1" | "true")
            })
        })
        .unwrap_or(false)
}

/// Post-upgrade connection handler.
///
/// Validates the token, registers the client, spawns send/recv loops.
async fn handle_socket(socket: WebSocket, token: Option<String>, heartbeat: bool, state: WsHandlerState) {
    let Some(token) = token else {
        send_realtime_error_and_close(socket, RealtimeError::AuthMissing, "authentication required").await;
        return;
    };

    if !(state.token_validator)(&token) {
        send_realtime_error_and_close(socket, RealtimeError::AuthExpired, "authentication failed").await;
        return;
    }

    let Some(user_id) = (state.token_user_resolver)(token.clone()).await else {
        send_realtime_error_and_close(socket, RealtimeError::AuthExpired, "authentication failed").await;
        return;
    };

    let (tx, rx) = mpsc::channel::<WsOutbound>(PER_CONNECTION_BUFFER);
    let (conn_id, close_rx, ping_rx) = state
        .manager
        .add_client_with_heartbeat(user_id.clone(), token, tx, heartbeat);

    info!(%conn_id, user_id = %user_id, "websocket connection established");

    let (ws_sender, ws_receiver) = socket.split();
    let close_observer = close_rx.clone();

    let mut send_handle = tokio::spawn(send_loop(conn_id, rx, ws_sender, close_rx, ping_rx));

    // Whichever side finishes first tears the whole connection down: a
    // server-initiated close (sent by send_loop) must end recv_loop too,
    // otherwise the receiver stays parked on a half-open socket forever.
    let send_finished = tokio::select! {
        _ = recv_loop(conn_id, &user_id, ws_receiver, &state) => false,
        _ = &mut send_handle => true,
    };
    if !send_finished {
        send_handle.abort();
        let _ = send_handle.await;
    }

    state.manager.remove_client(conn_id);
    // Let stateful routers release per-connection state (e.g. fs subscriptions).
    state.router.on_disconnect(conn_id);
    let close = close_observer.borrow().clone();
    info!(
        %conn_id,
        user_id = %user_id,
        close_code = ?close.as_ref().map(|c| c.code),
        close_reason = %close.as_ref().map(|c| c.reason.as_str()).unwrap_or(""),
        "websocket connection closed"
    );
}

/// Send a realtime boundary error event, then close with 1008.
async fn send_realtime_error_and_close(mut socket: WebSocket, error: RealtimeError, reason: &str) {
    if let Ok(text) = serde_json::to_string(&error.into_event()) {
        let _ = socket.send(Message::Text(text.into())).await;
    }
    let close = Message::Close(Some(CloseFrame {
        code: WebSocketCloseCode::PolicyViolation.as_u16(),
        reason: reason.into(),
    }));
    let _ = socket.send(close).await;
}

// -------------------------------------------------------------------
// Send loop
// -------------------------------------------------------------------

/// Upper bound for writing the final WebSocket Close frame while a connection
/// is being torn down. A peer that stops reading must not pin teardown.
const CLOSE_WRITE_TIMEOUT: Duration = Duration::from_secs(1);

/// Result of writing one text frame while watching the close signal.
enum SendOutcome {
    /// Frame written.
    Sent,
    /// An explicit close request arrived while the frame was in flight; the
    /// frame was cancelled and the loop should break to the close path.
    CloseRequested,
    /// The socket write failed; the loop should exit.
    SocketClosed,
    /// The close sender was dropped mid-send; the frame was dropped and the
    /// loop should stop watching `close_rx` and drain the rest.
    WatchDropped,
}

/// Write one text frame while staying close-aware (same cancellation shape as
/// the original `WsOutbound::Text` branch): `close_rx` wins over an in-flight
/// write, and a dropped close sender switches the loop to drain mode.
async fn send_text_watched(
    sender: &mut futures_util::stream::SplitSink<WebSocket, Message>,
    conn_id: ConnectionId,
    text: String,
    close_rx: &mut watch::Receiver<Option<ConnectionClose>>,
) -> SendOutcome {
    let send_fut = sender.send(Message::Text(text.into()));
    tokio::pin!(send_fut);
    tokio::select! {
        biased;
        changed = close_rx.changed() => match changed {
            // Explicit close requested while this frame was in flight.
            Ok(()) => SendOutcome::CloseRequested,
            // close_tx dropped mid-send: drop this frame and drain the rest.
            Err(_) => SendOutcome::WatchDropped,
        },
        res = &mut send_fut => {
            if res.is_err() {
                debug!(%conn_id, "send loop: socket write failed, exiting");
                SendOutcome::SocketClosed
            } else {
                SendOutcome::Sent
            }
        }
    }
}

/// Reads `WsOutbound` from the per-connection channel and forwards them to the
/// WebSocket sink, honors server-initiated close requests on `close_rx`, and
/// drains the out-of-band heartbeat ping slot (`ping_rx`) ahead of business
/// frames (priority: close > ping > business, BUG-219).
///
/// `Close` / `TextThenClose` frames and server-initiated closes are terminal:
/// after sending the Close frame (bounded by [`CLOSE_WRITE_TIMEOUT`]) the loop
/// returns so `handle_socket` drops the receive half and tears the socket down.
async fn send_loop(
    conn_id: ConnectionId,
    mut rx: mpsc::Receiver<WsOutbound>,
    mut sender: futures_util::stream::SplitSink<WebSocket, Message>,
    mut close_rx: watch::Receiver<Option<ConnectionClose>>,
    mut ping_rx: watch::Receiver<Option<String>>,
) {
    // A close request may have arrived between registration and this task starting.
    let initial_close = close_rx.borrow_and_update().clone();
    if let Some(close) = initial_close {
        send_close(&mut sender, conn_id, close.code, close.reason).await;
        return;
    }
    // Mark the initial `None` ping slot as seen so `changed()` only fires for
    // pings queued after this send loop started.
    let _ = ping_rx.borrow_and_update();

    let mut watch_open = true;
    let mut ping_open = true;
    loop {
        let next = if watch_open {
            tokio::select! {
                biased;
                changed = close_rx.changed() => {
                    match changed {
                        // Explicit close request (close_client / terminal handling).
                        Ok(()) => None,
                        // close_tx dropped (bare remove_client): stop watching for close
                        // requests and keep draining whatever is already queued in `rx`.
                        Err(_) => {
                            watch_open = false;
                            continue;
                        }
                    }
                }
                changed = ping_rx.changed(), if ping_open => {
                    match changed {
                        Ok(()) => {
                            let ping_text = ping_rx.borrow_and_update().clone();
                            if let Some(text) = ping_text {
                                match send_text_watched(&mut sender, conn_id, text, &mut close_rx).await {
                                    SendOutcome::Sent => {}
                                    SendOutcome::CloseRequested => break,
                                    SendOutcome::SocketClosed => return,
                                    SendOutcome::WatchDropped => {
                                        watch_open = false;
                                    }
                                }
                            }
                        }
                        // Ping sender dropped (connection removed): the branch
                        // would be immediately ready forever; stop polling it.
                        Err(_) => ping_open = false,
                    }
                    continue;
                }
                outbound = rx.recv() => outbound,
            }
        } else {
            rx.recv().await
        };
        let Some(outbound) = next else { break };
        match outbound {
            WsOutbound::Text(text) => {
                if !watch_open {
                    if sender.send(Message::Text(text.into())).await.is_err() {
                        debug!(%conn_id, "send loop: socket write failed, exiting");
                        return;
                    }
                    continue;
                }
                match send_text_watched(&mut sender, conn_id, text, &mut close_rx).await {
                    SendOutcome::Sent => {}
                    SendOutcome::CloseRequested => break,
                    SendOutcome::SocketClosed => return,
                    SendOutcome::WatchDropped => {
                        watch_open = false;
                    }
                }
            }
            WsOutbound::Close(code, reason) => {
                send_close(&mut sender, conn_id, code, reason).await;
                return;
            }
            WsOutbound::TextThenClose(text, code, reason) => {
                if sender.send(Message::Text(text.into())).await.is_err() {
                    debug!(%conn_id, "send loop: socket write failed, exiting");
                    return;
                }
                send_close(&mut sender, conn_id, code, reason).await;
                return;
            }
        }
    }

    // Close path: explicit close request (or sender dropped / channel drained).
    let close = { close_rx.borrow().clone() }.unwrap_or(ConnectionClose {
        code: WebSocketCloseCode::TryAgainLater,
        reason: "connection closed".to_owned(),
    });
    send_close(&mut sender, conn_id, close.code, close.reason).await;
}

/// Write a WebSocket Close frame and flush, bounded by [`CLOSE_WRITE_TIMEOUT`].
async fn send_close(
    sender: &mut futures_util::stream::SplitSink<WebSocket, Message>,
    conn_id: ConnectionId,
    code: WebSocketCloseCode,
    reason: String,
) {
    let frame = Message::Close(Some(CloseFrame {
        code: code.as_u16(),
        reason: reason.into(),
    }));
    let timed_out = tokio::time::timeout(CLOSE_WRITE_TIMEOUT, async {
        let _ = sender.send(frame).await;
        let _ = sender.flush().await;
    })
    .await
    .is_err();
    if timed_out {
        debug!(%conn_id, "send loop: close frame write timed out");
    }
}

// -------------------------------------------------------------------
// Receive loop
// -------------------------------------------------------------------

/// Reads messages from the WebSocket stream, parses JSON, routes.
async fn recv_loop(
    conn_id: ConnectionId,
    user_id: &str,
    mut receiver: futures_util::stream::SplitStream<WebSocket>,
    state: &WsHandlerState,
) {
    while let Some(result) = receiver.next().await {
        let msg = match result {
            Ok(m) => m,
            Err(e) => {
                debug!(%conn_id, error = %e, "recv error, closing");
                break;
            }
        };

        match msg {
            Message::Text(text) => {
                handle_text_message(conn_id, user_id, &text, state);
            }
            Message::Close(_) => {
                debug!(%conn_id, "received close frame");
                break;
            }
            // Ping/Pong at the WebSocket protocol level are handled
            // automatically by axum/tungstenite. Binary frames are ignored.
            _ => {}
        }
    }
}

/// Process a text message: parse JSON, dispatch to built-in or router.
fn handle_text_message(conn_id: ConnectionId, user_id: &str, text: &str, state: &WsHandlerState) {
    let parsed: Result<WebSocketMessage<Value>, _> = serde_json::from_str(text);

    let msg = match parsed {
        Ok(m) => m,
        Err(_) => {
            send_error_response(state, conn_id);
            return;
        }
    };

    if msg.name.trim().is_empty() {
        send_error_response(state, conn_id);
        return;
    }

    match msg.name.as_str() {
        "pong" => {
            state.manager.update_last_ping(conn_id);
        }
        "subscribe-show-open" => {
            handle_subscribe_show_open(state, conn_id, msg.data);
        }
        name => {
            if !state.router.route(conn_id, user_id, name, msg.data) {
                send_realtime_error(state, conn_id, RealtimeError::UnsupportedMessage);
            }
        }
    }
}

/// Send an error response for invalid message format.
fn send_error_response(state: &WsHandlerState, conn_id: ConnectionId) {
    send_realtime_error(state, conn_id, RealtimeError::InvalidMessage);
}

fn send_realtime_error(state: &WsHandlerState, conn_id: ConnectionId, error: RealtimeError) {
    state.manager.send_to(conn_id, error.into_event());
}

/// Handle `subscribe-show-open`: reply with `show-open-request`.
///
/// The inbound `data` is the @office-ai/platform bridge envelope
/// `{ id, data: <user-params> }`. The renderer awaits a callback whose event
/// name embeds `id` (`subscribe.callback-show-open<id>`), so we must echo it
/// back; without it, the frontend's `useDirectorySelection` hook builds the
/// wrong callback name and the original `invoke()` Promise never resolves.
///
/// `isFileMode` is `true` when `properties` contains `openFile`
/// but NOT `openDirectory`.
fn handle_subscribe_show_open(state: &WsHandlerState, conn_id: ConnectionId, data: Value) {
    let id = data.get("id").and_then(|v| v.as_str()).unwrap_or("").to_owned();
    let inner = data.get("data").unwrap_or(&Value::Null);

    let properties = inner
        .get("properties")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();

    let has_open_file = properties.iter().any(|v| v.as_str() == Some("openFile"));
    let has_open_directory = properties.iter().any(|v| v.as_str() == Some("openDirectory"));

    let is_file_mode = has_open_file && !has_open_directory;

    let response = WebSocketMessage::new(
        "show-open-request",
        json!({
            "id": id,
            "properties": properties,
            "isFileMode": is_file_mode,
        }),
    );

    state.manager.send_to(conn_id, response);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_state(manager: Arc<WebSocketManager>) -> WsHandlerState {
        WsHandlerState {
            manager,
            router: Arc::new(crate::router::NoopMessageRouter),
            token_validator: Arc::new(|_| true),
            token_user_resolver: Arc::new(|_| Box::pin(async { Some("system_default_user".into()) })),
            token_extractor: Arc::new(|_| None),
        }
    }

    fn assert_invalid_message_error(text: &str) {
        let parsed: Value = serde_json::from_str(text).unwrap();
        assert_eq!(parsed["name"], "realtime.error");
        assert_eq!(parsed["data"]["code"], "REALTIME_INVALID_MESSAGE");
        assert!(parsed["data"]["message"].is_string());
        assert_eq!(parsed["data"]["recoverable"], true);
        assert_eq!(
            parsed["data"]["details"]["expected"],
            r#"{ "name": "event-name", "data": {...} }"#
        );
    }

    fn assert_unsupported_message_error(text: &str) {
        let parsed: Value = serde_json::from_str(text).unwrap();
        assert_eq!(parsed["name"], "realtime.error");
        assert_eq!(parsed["data"]["code"], "REALTIME_UNSUPPORTED_MESSAGE");
        assert_eq!(parsed["data"]["recoverable"], true);
        assert!(parsed["data"]["message"].is_string());
        assert!(parsed["data"]["details"].is_object());
    }

    #[test]
    fn subscribe_show_open_file_mode() {
        let manager = Arc::new(WebSocketManager::new());
        let (tx, mut rx) = mpsc::channel(PER_CONNECTION_BUFFER);
        let conn_id = manager.add_client("tok".into(), tx);
        let state = test_state(manager);

        let data = json!({"id": "abc123", "data": {"properties": ["openFile"]}});
        handle_subscribe_show_open(&state, conn_id, data);

        let msg = rx.try_recv().unwrap();
        match msg {
            WsOutbound::Text(text) => {
                let parsed: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(parsed["name"], "show-open-request");
                assert_eq!(parsed["data"]["id"], "abc123");
                assert_eq!(parsed["data"]["isFileMode"], true);
                assert_eq!(parsed["data"]["properties"], json!(["openFile"]));
            }
            _ => panic!("expected Text"),
        }
    }

    #[test]
    fn subscribe_show_open_directory_mode() {
        let manager = Arc::new(WebSocketManager::new());
        let (tx, mut rx) = mpsc::channel(PER_CONNECTION_BUFFER);
        let conn_id = manager.add_client("tok".into(), tx);
        let state = test_state(manager);

        let data = json!({"id": "dir1", "data": {"properties": ["openDirectory"]}});
        handle_subscribe_show_open(&state, conn_id, data);

        let msg = rx.try_recv().unwrap();
        match msg {
            WsOutbound::Text(text) => {
                let parsed: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(parsed["data"]["id"], "dir1");
                assert_eq!(parsed["data"]["isFileMode"], false);
            }
            _ => panic!("expected Text"),
        }
    }

    #[test]
    fn subscribe_show_open_mixed_mode() {
        let manager = Arc::new(WebSocketManager::new());
        let (tx, mut rx) = mpsc::channel(PER_CONNECTION_BUFFER);
        let conn_id = manager.add_client("tok".into(), tx);
        let state = test_state(manager);

        let data = json!({"id": "mixed", "data": {"properties": ["openFile", "openDirectory"]}});
        handle_subscribe_show_open(&state, conn_id, data);

        let msg = rx.try_recv().unwrap();
        match msg {
            WsOutbound::Text(text) => {
                let parsed: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(parsed["data"]["id"], "mixed");
                assert_eq!(parsed["data"]["isFileMode"], false);
            }
            _ => panic!("expected Text"),
        }
    }

    #[test]
    fn subscribe_show_open_empty_properties() {
        let manager = Arc::new(WebSocketManager::new());
        let (tx, mut rx) = mpsc::channel(PER_CONNECTION_BUFFER);
        let conn_id = manager.add_client("tok".into(), tx);
        let state = test_state(manager);

        let data = json!({"id": "empty", "data": {"properties": []}});
        handle_subscribe_show_open(&state, conn_id, data);

        let msg = rx.try_recv().unwrap();
        match msg {
            WsOutbound::Text(text) => {
                let parsed: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(parsed["data"]["id"], "empty");
                assert_eq!(parsed["data"]["isFileMode"], false);
            }
            _ => panic!("expected Text"),
        }
    }

    #[test]
    fn subscribe_show_open_missing_properties() {
        let manager = Arc::new(WebSocketManager::new());
        let (tx, mut rx) = mpsc::channel(PER_CONNECTION_BUFFER);
        let conn_id = manager.add_client("tok".into(), tx);
        let state = test_state(manager);

        handle_subscribe_show_open(&state, conn_id, json!({"id": "noprops", "data": {}}));

        let msg = rx.try_recv().unwrap();
        match msg {
            WsOutbound::Text(text) => {
                let parsed: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(parsed["data"]["id"], "noprops");
                assert_eq!(parsed["data"]["isFileMode"], false);
                assert_eq!(parsed["data"]["properties"], json!([]));
            }
            _ => panic!("expected Text"),
        }
    }

    #[test]
    fn subscribe_show_open_missing_id_falls_back_to_empty_string() {
        let manager = Arc::new(WebSocketManager::new());
        let (tx, mut rx) = mpsc::channel(PER_CONNECTION_BUFFER);
        let conn_id = manager.add_client("tok".into(), tx);
        let state = test_state(manager);

        handle_subscribe_show_open(&state, conn_id, json!({}));

        let msg = rx.try_recv().unwrap();
        match msg {
            WsOutbound::Text(text) => {
                let parsed: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(parsed["data"]["id"], "");
                assert_eq!(parsed["data"]["isFileMode"], false);
                assert_eq!(parsed["data"]["properties"], json!([]));
            }
            _ => panic!("expected Text"),
        }
    }

    #[test]
    fn text_message_pong_updates_last_ping() {
        let manager = Arc::new(WebSocketManager::new());
        let (tx, _rx) = mpsc::channel(PER_CONNECTION_BUFFER);
        let conn_id = manager.add_client("tok".into(), tx);
        let state = test_state(manager);

        std::thread::sleep(std::time::Duration::from_millis(5));

        handle_text_message(conn_id, "user-1", r#"{"name":"pong","data":{}}"#, &state);
        // No panic = success (update_last_ping was called)
    }

    #[test]
    fn text_message_invalid_json_sends_error() {
        let manager = Arc::new(WebSocketManager::new());
        let (tx, mut rx) = mpsc::channel(PER_CONNECTION_BUFFER);
        let conn_id = manager.add_client("tok".into(), tx);
        let state = test_state(manager);

        handle_text_message(conn_id, "user-1", "not json", &state);

        let msg = rx.try_recv().unwrap();
        match msg {
            WsOutbound::Text(text) => {
                assert_invalid_message_error(&text);
            }
            _ => panic!("expected error text"),
        }
    }

    #[test]
    fn text_message_missing_fields_sends_error() {
        let manager = Arc::new(WebSocketManager::new());
        let (tx, mut rx) = mpsc::channel(PER_CONNECTION_BUFFER);
        let conn_id = manager.add_client("tok".into(), tx);
        let state = test_state(manager);

        handle_text_message(conn_id, "user-1", r#"{"foo":"bar"}"#, &state);

        let msg = rx.try_recv().unwrap();
        match msg {
            WsOutbound::Text(text) => {
                assert_invalid_message_error(&text);
            }
            _ => panic!("expected error text"),
        }
    }

    #[test]
    fn text_message_empty_name_sends_error() {
        let manager = Arc::new(WebSocketManager::new());
        let (tx, mut rx) = mpsc::channel(PER_CONNECTION_BUFFER);
        let conn_id = manager.add_client("tok".into(), tx);
        let state = test_state(manager);

        handle_text_message(conn_id, "user-1", r#"{"name":"","data":{}}"#, &state);

        let msg = rx.try_recv().unwrap();
        match msg {
            WsOutbound::Text(text) => {
                assert_invalid_message_error(&text);
            }
            _ => panic!("expected error text"),
        }
    }

    #[test]
    fn text_message_routes_unknown_to_router() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct TestRouter {
            called: AtomicBool,
        }
        impl MessageRouter for TestRouter {
            fn route(&self, _conn_id: ConnectionId, _user_id: &str, _name: &str, _data: Value) -> bool {
                self.called.store(true, Ordering::Relaxed);
                true
            }
        }

        let manager = Arc::new(WebSocketManager::new());
        let (tx, _rx) = mpsc::channel(PER_CONNECTION_BUFFER);
        let conn_id = manager.add_client("tok".into(), tx);

        let router = Arc::new(TestRouter {
            called: AtomicBool::new(false),
        });
        let state = WsHandlerState {
            manager,
            router: router.clone(),
            token_validator: Arc::new(|_| true),
            token_user_resolver: Arc::new(|_| Box::pin(async { Some("system_default_user".into()) })),
            token_extractor: Arc::new(|_| None),
        };

        handle_text_message(
            conn_id,
            "user-1",
            r#"{"name":"conversation.send-message","data":{"text":"hi"}}"#,
            &state,
        );

        assert!(router.called.load(Ordering::Relaxed));
    }

    #[test]
    fn text_message_unhandled_by_router_sends_unsupported_error() {
        let manager = Arc::new(WebSocketManager::new());
        let (tx, mut rx) = mpsc::channel(PER_CONNECTION_BUFFER);
        let conn_id = manager.add_client("tok".into(), tx);
        let state = test_state(manager);

        handle_text_message(
            conn_id,
            "user-1",
            r#"{"name":"conversation.send-message","data":{"text":"hi"}}"#,
            &state,
        );

        let msg = rx.try_recv().unwrap();
        match msg {
            WsOutbound::Text(text) => {
                assert_unsupported_message_error(&text);
            }
            _ => panic!("expected unsupported message error"),
        }
    }

    #[test]
    fn error_response_to_disconnected_client_is_noop() {
        let manager = Arc::new(WebSocketManager::new());
        let (tx, rx) = mpsc::channel(PER_CONNECTION_BUFFER);
        let conn_id = manager.add_client("tok".into(), tx);
        drop(rx); // close channel

        let state = test_state(manager.clone());

        // Should not panic — client will be removed
        send_error_response(&state, conn_id);
        assert_eq!(manager.client_count(), 0);
    }

    #[test]
    fn heartbeat_opt_in_query_parsing() {
        for yes in [
            "heartbeat=1",
            "heartbeat=true",
            "foo=bar&heartbeat=1",
            "heartbeat=true&x=y",
        ] {
            assert!(heartbeat_opt_in_from_query(Some(yes)), "{yes}");
        }
        for no in [
            "",
            "heartbeat=0",
            "heartbeat=false",
            "heartbeat",
            "foo=heartbeat=1",
            "x=1",
        ] {
            assert!(!heartbeat_opt_in_from_query(Some(no)), "{no}");
        }
        assert!(!heartbeat_opt_in_from_query(None));
    }

    // -----------------------------------------------------------------------
    // p1634 C: BUG-219 saturation discriminator. A saturated broadcast queue
    // used to drop the heartbeat ping (`try_send` Full) and kill a live
    // connection at the 60s timeout. The ping now rides an out-of-band watch
    // slot that the send loop drains ahead of business frames, so the client
    // still receives it while the queue is provably full.
    // -----------------------------------------------------------------------

    type TestWsStream = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

    async fn start_test_server(state: WsHandlerState) -> std::net::SocketAddr {
        let app = axum::Router::new()
            .route("/ws", axum::routing::get(ws_upgrade_handler))
            .with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        addr
    }

    fn saturation_state() -> (WsHandlerState, Arc<WebSocketManager>) {
        let manager = Arc::new(WebSocketManager::new());
        let state = WsHandlerState {
            manager: manager.clone(),
            router: Arc::new(crate::router::NoopMessageRouter),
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

    async fn connect_heartbeat_stream(
        addr: std::net::SocketAddr,
    ) -> (
        futures_util::stream::SplitSink<TestWsStream, tokio_tungstenite::tungstenite::Message>,
        futures_util::stream::SplitStream<TestWsStream>,
    ) {
        use tokio_tungstenite::tungstenite;
        let url = format!("ws://{addr}/ws?heartbeat=1");
        let request = tungstenite::http::Request::builder()
            .uri(&url)
            .header("Host", addr.to_string())
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .header("Sec-WebSocket-Version", "13")
            .header("Sec-WebSocket-Key", tungstenite::handshake::client::generate_key())
            .header("Authorization", "Bearer valid-token")
            .body(())
            .unwrap();
        let (ws, _) = tokio_tungstenite::connect_async(request).await.unwrap();
        ws.split()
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

    async fn read_json_text<S>(stream: &mut S) -> Value
    where
        S: StreamExt<Item = Result<tokio_tungstenite::tungstenite::Message, tokio_tungstenite::tungstenite::Error>>
            + Unpin,
    {
        let timeout = Duration::from_secs(5);
        tokio::time::timeout(timeout, async {
            loop {
                match stream.next().await {
                    Some(Ok(tokio_tungstenite::tungstenite::Message::Text(t))) => {
                        return serde_json::from_str::<Value>(&t).unwrap();
                    }
                    Some(Ok(tokio_tungstenite::tungstenite::Message::Close(_))) => {
                        panic!("unexpected close frame");
                    }
                    Some(Err(e)) => panic!("read error: {e}"),
                    None => panic!("stream ended"),
                    _ => continue,
                }
            }
        })
        .await
        .expect("read timed out")
    }

    #[tokio::test]
    async fn heartbeat_ping_delivered_when_broadcast_queue_is_saturated() {
        use tokio_tungstenite::tungstenite;

        let (state, manager) = saturation_state();
        let addr = start_test_server(state).await;

        let (mut tx, mut rx) = connect_heartbeat_stream(addr).await;
        wait_for(|| manager.client_count() == 1).await;
        let conn_id = manager.connection_ids_for_user("test-user")[0];

        // The client is not reading. Flood until the bounded outbound queue is
        // provably full (`capacity() == Some(0)`): the send loop is blocked on
        // the socket write and the 64-slot channel is saturated, so a ping
        // sent through `tx` (the pre-BUG-219 path) would be dropped as Full.
        let payload = "x".repeat(128 * 1024);
        let mut seq = 0usize;
        let capacity = loop {
            let cap = manager.outbound_capacity(conn_id);
            if cap == Some(0) {
                break cap;
            }
            assert!(
                seq < 300,
                "broadcast queue never saturated after {seq} floods: capacity={cap:?}"
            );
            manager.broadcast_to_user(
                "test-user",
                WebSocketMessage::new("flood", json!({ "seq": seq, "payload": payload })),
            );
            seq += 1;
        };
        assert_eq!(capacity, Some(0), "the outbound queue must be saturated");

        // Immediate tick queues the ping out of band.
        let heartbeat = manager.start_heartbeat_once(Arc::new(|_| true));
        assert!(heartbeat.is_some(), "first start returns the heartbeat handle");
        // The immediate tick runs in the spawned heartbeat task; wait (bounded
        // yield loop) until the ping is actually queued in the watch slot so the
        // client cannot start reading before the tick ran — no scheduling-order
        // assumption. (p1699 C2)
        for _ in 0..200 {
            if manager.ping_pending(conn_id) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            manager.ping_pending(conn_id),
            "heartbeat tick did not queue the ping before the client started reading"
        );

        // Read until ping: only flood frames may precede it, and the send loop
        // drains the out-of-band ping ahead of the backlog (at most an
        // in-flight frame is ahead of it).
        let (ping, before_ping) = tokio::time::timeout(Duration::from_secs(10), async {
            let mut before_ping = 0usize;
            loop {
                let msg = read_json_text(&mut rx).await;
                match msg["name"].as_str() {
                    Some("ping") => break (msg, before_ping),
                    Some("flood") => before_ping += 1,
                    _ => {}
                }
            }
        })
        .await
        .expect("ping must be delivered while the broadcast queue is saturated");
        // Frames already accepted by the kernel socket buffers before the ping
        // was queued (plus the in-flight write) precede the ping in the TCP
        // stream; that count depends on OS socket buffering (observed 3-5 with
        // 128 KiB frames) and must stay well below the saturated backlog (~64
        // slots) the out-of-band ping skips. Relative limit: 25% of the flooded
        // backlog, floored at 8. The pre-BUG-219 path drops the ping on Full, so
        // no ping ever arrives; a ping ordered behind the backlog lands at
        // ~backlog > limit.
        let backlog = seq;
        let limit = (backlog / 4).max(8);
        assert!(
            before_ping <= limit,
            "ping must jump ahead of the backlog: before_ping={before_ping} backlog={backlog} capacity={capacity:?} limit={limit}"
        );
        assert!(ping["data"]["timestamp"].is_u64());

        tx.send(tungstenite::Message::Text(r#"{"name":"pong","data":{}}"#.into()))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(manager.client_count(), 1, "the healthy connection stays open");

        tx.send(tungstenite::Message::Close(None)).await.unwrap();
        wait_for(|| manager.client_count() == 0).await;
        heartbeat.unwrap().abort();
    }
}
