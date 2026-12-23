//! End-to-end WS session re-validation test (BUG-145 low 3 follow-up, P5-687).
//!
//! Offline `aioncore user set-password` only bumps `session_generation` in the
//! database (no cross-process push). This test boots the production router
//! path, opens real loopback WebSocket connections (both with and without
//! `?heartbeat=1`), simulates the offline password change through the same
//! domain function (`set_local_password`, which never invokes the in-process
//! `session_revoked_hook`), runs one re-validation pass, and asserts that both
//! connections receive `realtime.error` (`REALTIME_AUTH_EXPIRED`) followed by
//! close `1008` (`session revoked`).
//!
//! Kept in its own integration-test binary so the in-memory database and
//! background router tasks are isolated from other e2e suites.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use aionui_app::{AppConfig, AppServices, build_session_revalidator, create_router_with_runtime};
use futures_util::stream::SplitSink;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite;

type WsSink = SplitSink<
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

async fn wait_for_clients(manager: &aionui_realtime::WebSocketManager, expected: usize, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if manager.client_count() == expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!(
        "timed out waiting for {expected} websocket clients, have {}",
        manager.client_count()
    );
}

/// Wait for a non-ping text frame (heartbeat pings may arrive on opted-in
/// connections and are skipped so they cannot be mistaken for the reply).
async fn next_non_ping_text(stream: &mut WsStream, wait: Duration, what: &str) -> Value {
    let fut = async {
        loop {
            match stream.next().await {
                Some(Ok(tungstenite::Message::Text(text))) => {
                    let value: Value = serde_json::from_str(&text).unwrap();
                    if value["name"] == "ping" {
                        continue;
                    }
                    return value;
                }
                Some(Ok(tungstenite::Message::Close(_))) => panic!("connection closed while waiting for {what}"),
                Some(Ok(_)) => continue,
                Some(Err(e)) => panic!("ws read error while waiting for {what}: {e}"),
                None => panic!("stream ended while waiting for {what}"),
            }
        }
    };
    tokio::time::timeout(wait, fut)
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"))
}

/// Read until a close frame arrives: expect the terminal `realtime.error` text
/// frame first, then a code/reason-bearing close frame.
async fn read_until_revoked_close(stream: &mut WsStream, wait: Duration) -> (Value, u16, String) {
    let fut = async {
        let mut error: Option<Value> = None;
        loop {
            match stream.next().await {
                Some(Ok(tungstenite::Message::Text(text))) => {
                    let value: Value = serde_json::from_str(&text).unwrap();
                    if value["name"] == "ping" {
                        continue;
                    }
                    error = Some(value);
                }
                Some(Ok(tungstenite::Message::Close(Some(frame)))) => {
                    let error = error.expect("realtime.error text frame must precede the close frame");
                    return (error, u16::from(frame.code), frame.reason.to_string());
                }
                Some(Ok(tungstenite::Message::Close(None))) => panic!("close frame without code/reason"),
                Some(Ok(_)) => continue,
                Some(Err(e)) => panic!("ws read error before close: {e}"),
                None => panic!("stream ended before close frame"),
            }
        }
    };
    tokio::time::timeout(wait, fut)
        .await
        .expect("timed out waiting for revoked close frame")
}

async fn subscribe_probe(sink: &mut WsSink, stream: &mut WsStream) -> Value {
    let probe = json!({
        "name": "subscribe-show-open",
        "data": {"id": "alive", "data": {"properties": ["openFile"]}}
    });
    sink.send(tungstenite::Message::Text(probe.to_string().into()))
        .await
        .unwrap();
    next_non_ping_text(stream, Duration::from_secs(5), "subscribe-show-open reply").await
}

fn test_config(data_dir: &std::path::Path) -> AppConfig {
    AppConfig {
        data_dir: data_dir.to_path_buf(),
        work_dir: data_dir.to_path_buf(),
        ..AppConfig::default()
    }
}

#[tokio::test]
async fn offline_password_change_closes_existing_ws_connections() {
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path());
    let db = aionui_db::init_database_memory().await.unwrap();
    let services = AppServices::from_config_for_tests(db, &config).await.unwrap();
    let (router, _runtime) = create_router_with_runtime(&services)
        .await
        .expect("build runtime router");
    let addr = serve(router).await;
    let token = sign_token(&services, "user-reval-1").await;

    // One opted-in heartbeat connection and one unmarked (old client) connection.
    let (_marked_tx, mut marked_rx) = connect(addr, &token, "?heartbeat=1").await;
    let (_unmarked_tx, mut unmarked_rx) = connect(addr, &token, "").await;
    wait_for_clients(&services.ws_manager, 2, Duration::from_secs(2)).await;

    // Offline password change from another process: only touches the database
    // (updates the hash + bumps session_generation); it never calls the
    // in-process session_revoked_hook, so only periodic re-validation can
    // close the existing sockets.
    aionui_auth::set_local_password(
        services.user_repo.as_ref(),
        Some("user-reval-1"),
        "StrongResetPassphrase-2026!",
    )
    .await
    .expect("offline set_local_password");

    let revalidator = build_session_revalidator(&services).expect("non-local mode must build a revalidator");
    let closed = services.ws_manager.revalidate_sessions_once(&revalidator).await;
    assert_eq!(
        closed, 2,
        "both the heartbeat-opted-in and unmarked connections must be closed"
    );

    for (label, stream) in [("opt-in", &mut marked_rx), ("unmarked", &mut unmarked_rx)] {
        let (err, code, reason) = read_until_revoked_close(stream, Duration::from_secs(5)).await;
        assert_eq!(err["name"], "realtime.error", "{label}: unexpected frame {err}");
        assert_eq!(err["data"]["code"], "REALTIME_AUTH_EXPIRED", "{label}: {err}");
        assert_eq!(err["data"]["recoverable"], false, "{label}: {err}");
        assert_eq!(code, 1008, "{label}: unexpected close code");
        assert_eq!(reason, "session revoked", "{label}: unexpected close reason");
    }
    assert_eq!(services.ws_manager.client_count(), 0);
    services.database.close().await;
}

#[tokio::test]
async fn active_session_survives_revalidation() {
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path());
    let db = aionui_db::init_database_memory().await.unwrap();
    let services = AppServices::from_config_for_tests(db, &config).await.unwrap();
    let (router, _runtime) = create_router_with_runtime(&services)
        .await
        .expect("build runtime router");
    let addr = serve(router).await;
    let token = sign_token(&services, "user-reval-2").await;

    let (mut tx, mut rx) = connect(addr, &token, "?heartbeat=1").await;
    wait_for_clients(&services.ws_manager, 1, Duration::from_secs(2)).await;

    let revalidator = build_session_revalidator(&services).expect("non-local mode must build a revalidator");
    assert_eq!(services.ws_manager.revalidate_sessions_once(&revalidator).await, 0);
    assert_eq!(services.ws_manager.revalidate_sessions_once(&revalidator).await, 0);
    assert_eq!(
        services.ws_manager.client_count(),
        1,
        "an active session must stay connected"
    );
    let reply = subscribe_probe(&mut tx, &mut rx).await;
    assert_eq!(reply["name"], "show-open-request");
    services.database.close().await;
}

#[tokio::test]
async fn local_mode_has_no_revalidator_and_keeps_connections() {
    let tmp = tempfile::tempdir().unwrap();
    let config = AppConfig {
        local: true,
        ..test_config(tmp.path())
    };
    let db = aionui_db::init_database_memory().await.unwrap();
    let services = AppServices::from_config_for_tests(db, &config).await.unwrap();
    assert!(
        build_session_revalidator(&services).is_none(),
        "--local must not build a session revalidator"
    );

    let (router, _runtime) = create_router_with_runtime(&services).await.expect("build local router");
    let addr = serve(router).await;
    let (mut tx, mut rx) = connect(addr, "local", "").await;
    wait_for_clients(&services.ws_manager, 1, Duration::from_secs(2)).await;

    let reply = subscribe_probe(&mut tx, &mut rx).await;
    assert_eq!(reply["name"], "show-open-request");
    assert_eq!(
        services.ws_manager.client_count(),
        1,
        "--local connection must stay open"
    );
    services.database.close().await;
}
