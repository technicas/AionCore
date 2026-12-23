//! Verifies an explicitly allowlisted Origin can upgrade `/api/stt/stream` in
//! non-local mode. Kept in its own integration-test binary because
//! `AIONUI_CORS_ORIGINS` is process-global and read when the router is built.

use std::sync::Arc;
use std::time::Duration;

use aionui_app::{AppConfig, AppServices, create_router};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::{self, Message};

const TEST_TIMEOUT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn non_local_stt_stream_allows_allowlisted_origin() {
    // SAFETY: this test binary contains a single test, so no other test thread
    // reads the process environment concurrently.
    unsafe { std::env::set_var("AIONUI_CORS_ORIGINS", "http://allowed.example:5173") };

    let db = aionui_db::init_database_memory().await.unwrap();
    let services = AppServices::from_config_for_tests(db, &AppConfig::default())
        .await
        .unwrap();
    let router = create_router(&services).await.expect("build router");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    let repo = Arc::new(aionui_db::SqliteClientPreferenceRepository::new(
        services.database.pool().clone(),
    ));
    let prefs = aionui_system::ClientPrefService::new(repo);
    let mut update = aionui_api_types::UpdateClientPreferencesRequest::new();
    update.insert(
        "tools.speechToText".to_owned(),
        json!({ "enabled": false, "provider": "openai" }),
    );
    prefs.update_preferences("system_default_user", update).await.unwrap();

    let token = services.jwt_service.sign("system_default_user", "admin").unwrap();
    let request = tungstenite::http::Request::builder()
        .uri(format!("ws://{addr}/api/stt/stream"))
        .header("Host", addr.to_string())
        .header("Origin", "http://allowed.example:5173")
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header("Sec-WebSocket-Key", tungstenite::handshake::client::generate_key())
        .header("Authorization", format!("Bearer {token}"))
        .body(())
        .unwrap();

    let (mut ws, _) = tokio::time::timeout(TEST_TIMEOUT, tokio_tungstenite::connect_async(request))
        .await
        .expect("timed out")
        .expect("allowlisted origin must pass the STT Origin guard");

    tokio::time::timeout(
        TEST_TIMEOUT,
        ws.send(Message::Text(
            r#"{"type":"start","format":"pcm16","sampleRate":16000,"channels":1}"#.into(),
        )),
    )
    .await
    .expect("timed out sending start")
    .unwrap();
    let frame = tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Text(text))) => {
                    return serde_json::from_str::<serde_json::Value>(text.as_str()).unwrap();
                }
                Some(Ok(_)) => continue,
                other => panic!("unexpected websocket read result: {other:?}"),
            }
        }
    })
    .await
    .expect("timed out reading frame");
    assert_eq!(frame["type"], "error");
    assert_eq!(frame["code"], "STT_DISABLED");
}
