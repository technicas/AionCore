use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use aionui_db::{
    CreateProviderParams, IProviderRepository, SqliteProviderRepository, UpdateProviderParams, init_database,
};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};

async fn init_provider_db() -> (
    tempfile::TempDir,
    std::path::PathBuf,
    aionui_db::Database,
    SqliteProviderRepository,
    aionui_db::models::Provider,
) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("provider.db");
    let db = init_database(&path).await.unwrap();
    let repo = SqliteProviderRepository::new(db.pool().clone());
    let provider = repo
        .create(CreateProviderParams {
            id: Some("parallel-provider"),
            user_id: "system_default_user",
            platform: "openai",
            name: "original",
            base_url: "https://example.invalid",
            api_key_encrypted: "synthetic",
            models: "[]",
            enabled: true,
            capabilities: "[]",
            context_limit: None,
            model_protocols: None,
            model_enabled: None,
            model_health: None,
            model_settings: "{}",
            bedrock_config: None,
            extra_headers_encrypted: None,
            is_full_url: false,
        })
        .await
        .unwrap();
    (dir, path, db, repo, provider)
}

#[tokio::test]
async fn concurrent_provider_partial_updates_preserve_independent_fields() {
    let (_dir, path, db, _repo, provider) = init_provider_db().await;
    db.close().await;

    // On the old SELECT-then-UPDATE implementation, release both SELECTs
    // together so both writers carry the same stale snapshot. The fixed
    // single UPDATE commits before releasing its connection.
    let enabled = Arc::new(AtomicBool::new(false));
    let releases = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let pool = SqlitePoolOptions::new()
        .min_connections(2)
        .max_connections(2)
        .after_release({
            let enabled = enabled.clone();
            move |_, _| {
                let enabled = enabled.clone();
                let releases = releases.clone();
                let barrier = barrier.clone();
                Box::pin(async move {
                    if enabled.load(Ordering::SeqCst) && releases.fetch_add(1, Ordering::SeqCst) < 2 {
                        barrier.wait().await;
                    }
                    Ok(true)
                })
            }
        })
        .connect_with(SqliteConnectOptions::new().filename(&path))
        .await
        .unwrap();
    let repo = SqliteProviderRepository::new(pool.clone());
    enabled.store(true, Ordering::SeqCst);
    let updates = async {
        tokio::try_join!(
            repo.update(
                "system_default_user",
                &provider.id,
                UpdateProviderParams {
                    name: Some("renamed"),
                    ..Default::default()
                }
            ),
            repo.update(
                "system_default_user",
                &provider.id,
                UpdateProviderParams {
                    models: Some("[\"retained-model\"]"),
                    ..Default::default()
                }
            ),
        )
    };
    tokio::time::timeout(Duration::from_secs(5), updates)
        .await
        .unwrap()
        .unwrap();
    let updated = repo
        .find_by_id("system_default_user", &provider.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated.name, "renamed");
    assert_eq!(updated.models, "[\"retained-model\"]");
    pool.close().await;
}

#[tokio::test]
async fn provider_update_nullable_fields_distinguish_omit_clear_and_set() {
    let (_dir, _path, db, repo, provider) = init_provider_db().await;
    let user = "system_default_user";

    // Set every nullable field and every simple optional field in one update.
    let set = repo
        .update(
            user,
            &provider.id,
            UpdateProviderParams {
                platform: Some("anthropic"),
                name: Some("renamed"),
                base_url: Some("https://example.invalid/v2"),
                api_key_encrypted: Some("synthetic-2"),
                models: Some("[\"m1\"]"),
                enabled: Some(false),
                capabilities: Some("[\"vision\"]"),
                context_limit: Some(Some(4096)),
                model_protocols: Some(Some(r#"{"m1":"anthropic"}"#)),
                model_enabled: Some(Some(r#"{"m1":true}"#)),
                model_health: Some(Some(r#"{"m1":"ok"}"#)),
                model_settings: Some(r#"{"m1":{"temperature":0.2}}"#),
                bedrock_config: Some(Some(r#"{"region":"us-east-1"}"#)),
                extra_headers_encrypted: Some(Some("synthetic-headers")),
                is_full_url: Some(true),
            },
        )
        .await
        .unwrap();
    // RETURNING * must decode the complete updated row.
    assert_eq!(set.id, provider.id);
    assert_eq!(set.user_id, user);
    assert_eq!(set.platform, "anthropic");
    assert_eq!(set.name, "renamed");
    assert_eq!(set.base_url, "https://example.invalid/v2");
    assert_eq!(set.api_key_encrypted, "synthetic-2");
    assert_eq!(set.models, "[\"m1\"]");
    assert!(!set.enabled);
    assert_eq!(set.capabilities, "[\"vision\"]");
    assert_eq!(set.context_limit, Some(4096));
    assert_eq!(set.model_protocols.as_deref(), Some(r#"{"m1":"anthropic"}"#));
    assert_eq!(set.model_enabled.as_deref(), Some(r#"{"m1":true}"#));
    assert_eq!(set.model_health.as_deref(), Some(r#"{"m1":"ok"}"#));
    assert_eq!(set.model_settings, r#"{"m1":{"temperature":0.2}}"#);
    assert_eq!(set.bedrock_config.as_deref(), Some(r#"{"region":"us-east-1"}"#));
    assert_eq!(set.extra_headers_encrypted.as_deref(), Some("synthetic-headers"));
    assert!(set.is_full_url);
    assert_eq!(set.created_at, provider.created_at);
    assert!(set.updated_at >= provider.updated_at);

    // Omitted fields (None) keep their stored values.
    let kept = repo
        .update(
            user,
            &provider.id,
            UpdateProviderParams {
                name: Some("renamed-again"),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(kept.name, "renamed-again");
    assert_eq!(kept.platform, "anthropic");
    assert_eq!(kept.context_limit, Some(4096));
    assert_eq!(kept.model_protocols.as_deref(), Some(r#"{"m1":"anthropic"}"#));
    assert_eq!(kept.model_enabled.as_deref(), Some(r#"{"m1":true}"#));
    assert_eq!(kept.model_health.as_deref(), Some(r#"{"m1":"ok"}"#));
    assert_eq!(kept.bedrock_config.as_deref(), Some(r#"{"region":"us-east-1"}"#));
    assert_eq!(kept.extra_headers_encrypted.as_deref(), Some("synthetic-headers"));
    assert_eq!(kept.models, "[\"m1\"]");
    assert!(!kept.enabled);
    assert!(kept.is_full_url);

    // Some(None) explicitly clears nullable columns to NULL.
    let cleared = repo
        .update(
            user,
            &provider.id,
            UpdateProviderParams {
                context_limit: Some(None),
                model_protocols: Some(None),
                model_enabled: Some(None),
                model_health: Some(None),
                bedrock_config: Some(None),
                extra_headers_encrypted: Some(None),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(cleared.context_limit, None);
    assert_eq!(cleared.model_protocols, None);
    assert_eq!(cleared.model_enabled, None);
    assert_eq!(cleared.model_health, None);
    assert_eq!(cleared.bedrock_config, None);
    assert_eq!(cleared.extra_headers_encrypted, None);
    // Non-nullable fields are untouched by the clear.
    assert_eq!(cleared.name, "renamed-again");
    assert_eq!(cleared.models, "[\"m1\"]");
    assert_eq!(cleared.model_settings, r#"{"m1":{"temperature":0.2}}"#);

    db.close().await;
}
