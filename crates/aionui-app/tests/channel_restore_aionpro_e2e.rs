//! App-level E2E for BUG-121 AionPro channel restore (P5-699).
//!
//! Uses the production router path (`create_router_with_runtime`) and keeps
//! the returned `RouterRuntime` alive so the channel restore coordinator task
//! is held (and only aborted when the runtime is dropped). Each scenario seeds
//! an enabled channel row whose type has no runtime implementation, so restore
//! takes the metadata-only path (no network / no plugin credentials) and
//! broadcasts `channel.plugin-status-changed` — observed through the event bus
//! to prove restore was triggered.

use std::time::Duration;

use aionui_api_types::WebSocketMessage;
use aionui_app::{AppConfig, AppServices, IdentityMode, create_router_with_runtime};
use aionui_db::models::{ChannelPluginRow, ExternalUserProjection};
use aionui_db::{IChannelRepository, SqliteChannelRepository, UserType, init_database_memory};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::Value;
use tokio::sync::broadcast::error::RecvError;
use tower::ServiceExt;

const BOOTSTRAP: &str = "bootstrap-secret";
const PLUGIN_ID: &str = "unknown-e2e";
const PLUGIN_TYPE: &str = "unknown_channel_type";

async fn seed_enabled_unknown_plugin(services: &AppServices, owner_user_id: &str) {
    let repo = SqliteChannelRepository::new(services.database.pool().clone());
    let now = aionui_common::now_ms();
    let row = ChannelPluginRow {
        id: PLUGIN_ID.to_owned(),
        owner_user_id: owner_user_id.to_owned(),
        r#type: PLUGIN_TYPE.to_owned(),
        name: "Unknown E2E".to_owned(),
        enabled: true,
        config: "{}".to_owned(),
        status: None,
        last_connected: None,
        created_at: now,
        updated_at: now,
    };
    repo.upsert_plugin(owner_user_id, &row).await.unwrap();
}

async fn wait_for_status_event(
    rx: &mut tokio::sync::broadcast::Receiver<WebSocketMessage<Value>>,
    owner_user_id: &str,
) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Ok(msg)) => {
                if msg.name == "channel.plugin-status-changed" && msg.data["plugin_id"] == PLUGIN_ID {
                    assert_eq!(
                        msg.data["user_id"], owner_user_id,
                        "status event must be scoped to the resolved owner: {msg:?}"
                    );
                    return msg.data;
                }
            }
            Ok(Err(RecvError::Lagged(_))) => continue,
            Ok(Err(RecvError::Closed)) => panic!("event bus closed"),
            Err(_) => panic!("timed out waiting for channel.plugin-status-changed event"),
        }
    }
}

async fn assert_no_status_event(
    rx: &mut tokio::sync::broadcast::Receiver<WebSocketMessage<Value>>,
    duration: Duration,
) {
    let deadline = tokio::time::Instant::now() + duration;
    loop {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Ok(msg)) => {
                assert!(
                    !(msg.name == "channel.plugin-status-changed" && msg.data["plugin_id"] == PLUGIN_ID),
                    "restore event must not fire before an owner exists: {msg:?}"
                );
            }
            Ok(Err(RecvError::Lagged(_))) => continue,
            Ok(Err(RecvError::Closed)) => panic!("event bus closed"),
            Err(_) => return,
        }
    }
}

fn aionpro_config(tmp: &std::path::Path) -> AppConfig {
    AppConfig {
        identity_mode: IdentityMode::AionPro,
        bootstrap_secret: Some(BOOTSTRAP.to_owned()),
        data_dir: tmp.to_path_buf(),
        work_dir: tmp.to_path_buf(),
        ..AppConfig::default()
    }
}

#[tokio::test]
async fn pending_owner_restores_after_external_user_provisioning() {
    let tmp = tempfile::tempdir().unwrap();
    let config = aionpro_config(tmp.path());
    let db = init_database_memory().await.unwrap();
    let services = AppServices::from_config_for_tests(db, &config).await.unwrap();
    // This local-mode binding row is adopted by the first external user.
    seed_enabled_unknown_plugin(&services, "system_default_user").await;

    let mut rx = services.event_bus.subscribe();
    let (router, runtime) = create_router_with_runtime(&services)
        .await
        .expect("build runtime router");
    assert!(
        runtime.channel_restore_handle.is_some(),
        "restore coordinator task must be held by the runtime"
    );

    // Pending at startup (no aionpro user yet): no restore events.
    assert_no_status_event(&mut rx, Duration::from_millis(200)).await;

    // First external provisioning creates the owner, adopts the local channel
    // row, and notifies the coordinator through the auth owner_ready_hook.
    let request = Request::builder()
        .method("PUT")
        .uri("/api/auth/internal/external-users/pro-e2e")
        .header("content-type", "application/json")
        .header("x-aioncore-bootstrap-secret", BOOTSTRAP)
        .body(Body::from(r#"{"user_type":"aionpro","username":"Pro E2E"}"#))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let json: Value = serde_json::from_slice(&body).unwrap();
    let owner_id = json["data"]["user_id"]
        .as_str()
        .expect("provisioned user_id")
        .to_owned();

    wait_for_status_event(&mut rx, &owner_id).await;

    drop(runtime);
    services.database.close().await;
}

#[tokio::test]
async fn existing_owner_restores_on_startup_without_login() {
    let tmp = tempfile::tempdir().unwrap();
    let config = aionpro_config(tmp.path());
    let db = init_database_memory().await.unwrap();
    let services = AppServices::from_config_for_tests(db, &config).await.unwrap();

    let owner = services
        .user_repo
        .ensure_external_user(
            UserType::Aionpro,
            "ext-existing-owner",
            ExternalUserProjection::default(),
        )
        .await
        .unwrap();
    seed_enabled_unknown_plugin(&services, &owner.id).await;

    let mut rx = services.event_bus.subscribe();
    let (router, runtime) = create_router_with_runtime(&services)
        .await
        .expect("build runtime router");
    assert!(
        runtime.channel_restore_handle.is_some(),
        "restore coordinator task must be held by the runtime"
    );
    let _ = router;

    wait_for_status_event(&mut rx, &owner.id).await;

    drop(runtime);
    services.database.close().await;
}
