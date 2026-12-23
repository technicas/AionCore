//! App-level end-to-end heartbeat test (BUG-150 low item L9).
//!
//! Exercises the production router path (`create_router_with_runtime`, keeping
//! the returned `RouterRuntime` alive) over a real loopback WebSocket:
//! `/ws?heartbeat=1` receives server pings and stays usable after a pong,
//! `/ws` without the flag skips the heartbeat, and the
//! `AIONUI_REALTIME_HEARTBEAT=0` kill switch disables the loop entirely.
//!
//! Kept in its own integration-test binary (a single test) because
//! `AIONUI_REALTIME_HEARTBEAT` is process-global and read when the router is
//! built.

use std::net::SocketAddr;
use std::time::Duration;

use aionui_app::{AppConfig, AppServices, create_router_with_runtime};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite;

type WsSink = futures_util::stream::SplitSink<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    tungstenite::Message,
>;
type WsStream = futures_util::stream::SplitStream<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
>;

/// Seed an active Core user row and sign a valid JWT for it (the WS handshake
/// validates the token against the users table).
async fn sign_token(services: &AppServices, user_id: &str) -> String {
    sqlx::query(
        "INSERT OR IGNORE INTO users (id, username, password_hash, created_at, updated_at) \
         VALUES (?, ?, 'hash', 0, 0)",
    )
    .bind(user_id)
    .bind(user_id)
    .execute(services.database.pool())
    .await
    .unwrap();
    services.jwt_service.sign(user_id, "testuser").unwrap()
}

async fn serve(router: axum::Router) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    addr
}

async fn connect(addr: SocketAddr, token: &str, query: &str) -> (WsSink, WsStream) {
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

    let (ws, _) = tokio::time::timeout(Duration::from_secs(5), tokio_tungstenite::connect_async(request))
        .await
        .expect("ws connect timed out")
        .expect("ws connect failed");
    ws.split()
}

/// Outcome of waiting for the next text frame.
#[derive(Debug)]
enum NextText {
    /// A JSON text frame arrived.
    Frame(Value),
    /// No text frame arrived within the wait window; the connection stayed open.
    Timeout,
    /// The connection ended (peer close frame, read error, or stream end).
    Closed,
}

/// Read the next text frame within `wait`, distinguishing an idle timeout from
/// a closed connection so a dropped socket cannot satisfy a "no frame" check.
async fn next_text(stream: &mut WsStream, wait: Duration) -> NextText {
    let read = tokio::time::timeout(wait, async {
        loop {
            match stream.next().await {
                Some(Ok(tungstenite::Message::Text(text))) => {
                    return NextText::Frame(serde_json::from_str::<Value>(&text).unwrap());
                }
                Some(Ok(tungstenite::Message::Close(_))) => return NextText::Closed,
                Some(Ok(_)) => continue,
                Some(Err(_)) | None => return NextText::Closed,
            }
        }
    })
    .await;
    match read {
        Ok(outcome) => outcome,
        Err(_) => NextText::Timeout,
    }
}

/// Wait for an expected text frame, failing loudly on timeout or close.
async fn expect_text(stream: &mut WsStream, wait: Duration, what: &str) -> Value {
    match next_text(stream, wait).await {
        NextText::Frame(value) => value,
        NextText::Timeout => panic!("timed out waiting for {what}"),
        NextText::Closed => panic!("connection closed while waiting for {what}"),
    }
}

/// Assert no text frame arrives within `wait` and the connection stays open.
async fn expect_no_text(stream: &mut WsStream, wait: Duration, what: &str) {
    match next_text(stream, wait).await {
        NextText::Timeout => {}
        other => panic!("expected no text frame for {what}, got {other:?}"),
    }
}

async fn subscribe_show_open_probe(sink: &mut WsSink, stream: &mut WsStream) -> Value {
    let probe = json!({
        "name": "subscribe-show-open",
        "data": {"id": "alive", "data": {"properties": ["openFile"]}}
    });
    sink.send(tungstenite::Message::Text(probe.to_string().into()))
        .await
        .unwrap();
    expect_text(stream, Duration::from_secs(5), "subscribe-show-open reply").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn app_heartbeat_opt_in_pong_and_kill_switch() {
    // Start from a clean environment: an outer AIONUI_REALTIME_HEARTBEAT
    // kill-switch value would otherwise disable the loop in step 1 and fail the
    // default-path assertion. Restore the original value after the kill-switch
    // step below.
    let saved_heartbeat_env = std::env::var_os("AIONUI_REALTIME_HEARTBEAT");
    // SAFETY: this integration-test binary contains a single test, so no other
    // test thread reads the process environment concurrently.
    unsafe { std::env::remove_var("AIONUI_REALTIME_HEARTBEAT") };

    // 1) Default env: the production router path starts the heartbeat loop and
    //    keeps it alive as long as the returned RouterRuntime is held.
    let db1 = aionui_db::init_database_memory().await.unwrap();
    let services1 = AppServices::from_config_for_tests(db1, &AppConfig::default())
        .await
        .unwrap();
    let (router1, runtime1) = create_router_with_runtime(&services1)
        .await
        .expect("build runtime router");
    assert!(
        runtime1.heartbeat_handle.is_some(),
        "heartbeat loop must start by default on the production router path"
    );

    // 2) Kill switch: AIONUI_REALTIME_HEARTBEAT=0 disables the loop.
    // SAFETY: this integration-test binary contains a single test, so no other
    // test thread reads the process environment concurrently.
    unsafe { std::env::set_var("AIONUI_REALTIME_HEARTBEAT", "0") };
    let db2 = aionui_db::init_database_memory().await.unwrap();
    let services2 = AppServices::from_config_for_tests(db2, &AppConfig::default())
        .await
        .unwrap();
    let (router2, runtime2) = create_router_with_runtime(&services2)
        .await
        .expect("build kill-switch router");
    assert!(
        runtime2.heartbeat_handle.is_none(),
        "AIONUI_REALTIME_HEARTBEAT=0 must disable the heartbeat loop"
    );
    // SAFETY: same single-test-process guarantee as above.
    unsafe {
        match saved_heartbeat_env {
            Some(value) => std::env::set_var("AIONUI_REALTIME_HEARTBEAT", value),
            None => std::env::remove_var("AIONUI_REALTIME_HEARTBEAT"),
        }
    }

    let token1 = sign_token(&services1, "hb-user-1").await;
    let token1b = sign_token(&services1, "hb-user-2").await;
    let token2 = sign_token(&services2, "hb-user-2").await;
    let addr1 = serve(router1).await;
    let addr2 = serve(router2).await;

    let (mut marked_tx, mut marked_rx) = connect(addr1, &token1, "?heartbeat=1").await;
    let (mut unmarked_tx, mut unmarked_rx) = connect(addr1, &token1b, "").await;
    let (_kill_tx, mut kill_rx) = connect(addr2, &token2, "?heartbeat=1").await;

    // The app-path heartbeat loop starts with the router, whose immediate
    // first tick runs before this client connects; the next ping arrives on
    // the following HEARTBEAT_INTERVAL (30 s) tick, so wait with a ceiling
    // above one interval (still below the 60 s timeout).
    let ping = expect_text(
        &mut marked_rx,
        Duration::from_secs(40),
        "heartbeat ping on opt-in /ws?heartbeat=1",
    )
    .await;
    assert_eq!(ping["name"], "ping", "unexpected first frame: {ping}");

    // Both other connections were registered before the same tick: an
    // unmarked connection and a kill-switched connection must stay open and
    // receive no ping (a close or an unexpected frame fails the assertion).
    expect_no_text(&mut unmarked_rx, Duration::from_millis(500), "unmarked /ws connection").await;
    expect_no_text(
        &mut kill_rx,
        Duration::from_millis(500),
        "kill-switch /ws?heartbeat=1 connection",
    )
    .await;

    // Replying pong keeps the opt-in connection alive and usable.
    marked_tx
        .send(tungstenite::Message::Text(r#"{"name":"pong","data":{}}"#.into()))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let reply = subscribe_show_open_probe(&mut marked_tx, &mut marked_rx).await;
    assert_eq!(reply["name"], "show-open-request");
    assert_eq!(reply["data"]["id"], "alive");

    // Unmarked connection is also still usable for ordinary traffic.
    let reply = subscribe_show_open_probe(&mut unmarked_tx, &mut unmarked_rx).await;
    assert_eq!(reply["name"], "show-open-request");

    drop(runtime1);
    drop(runtime2);
    services1.database.close().await;
    services2.database.close().await;
}
