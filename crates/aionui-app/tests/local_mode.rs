use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use serde_json::Value;
use tower::ServiceExt;

#[tokio::test]
async fn test_local_mode_skips_auth() {
    let db = aionui_db::init_database_memory().await.unwrap();
    let config = aionui_app::AppConfig {
        local: true,
        ..Default::default()
    };
    let services = aionui_app::AppServices::from_config_for_tests(db, &config)
        .await
        .unwrap();

    let router = aionui_app::create_router(&services).await.expect("build router");

    // Health check should work
    let response = router
        .clone()
        .oneshot(Request::builder().uri("/health").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    // An authenticated endpoint should work WITHOUT a token in local mode
    let response = router
        .oneshot(Request::builder().uri("/api/settings").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_ne!(response.status(), StatusCode::FORBIDDEN);

    services.database.close().await;
}

#[tokio::test]
async fn test_non_local_mode_requires_auth() {
    let db = aionui_db::init_database_memory().await.unwrap();
    let services = aionui_app::AppServices::from_config_for_tests(db, &aionui_app::AppConfig::default())
        .await
        .unwrap();

    let router = aionui_app::create_router(&services).await.expect("build router");

    let response = router
        .oneshot(Request::builder().uri("/api/settings").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["code"], "UNAUTHORIZED");

    services.database.close().await;
}

#[tokio::test]
async fn test_local_mode_aionpro_requires_session_and_allows_bootstrap_provision_without_csrf() {
    let db = aionui_db::init_database_memory().await.unwrap();
    let config = aionui_app::AppConfig {
        identity_mode: aionui_app::IdentityMode::AionPro,
        bootstrap_secret: Some("bootstrap-secret".to_string()),
        ..Default::default()
    };
    let services = aionui_app::AppServices::from_config_for_tests(db, &config)
        .await
        .unwrap();
    let router = aionui_app::create_router(&services).await.expect("build router");

    let business_response = router
        .clone()
        .oneshot(Request::builder().uri("/api/settings").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(business_response.status(), StatusCode::UNAUTHORIZED);

    let provision_response = router
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/auth/internal/external-users/pro-app")
                .header("content-type", "application/json")
                .header("x-aioncore-bootstrap-secret", "bootstrap-secret")
                .body(Body::from(r#"{"user_type":"aionpro","username":"Pro App User"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(provision_response.status(), StatusCode::OK);
    let body = to_bytes(provision_response.into_body(), usize::MAX).await.unwrap();
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["data"]["user_type"], "aionpro");
    assert_ne!(json["data"]["user_id"], "system_default_user");

    services.database.close().await;
}

#[tokio::test]
async fn local_mode_omits_auth_phase_header() {
    let db = aionui_db::init_database_memory().await.unwrap();
    let config = aionui_app::AppConfig {
        local: true,
        ..Default::default()
    };
    let services = aionui_app::AppServices::from_config_for_tests(db, &config)
        .await
        .unwrap();
    let router = aionui_app::create_router(&services).await.expect("build router");

    let response = router
        .oneshot(Request::builder().uri("/api/settings").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert!(
        response.headers().get("x-aioncore-auth-phase").is_none(),
        "local mode must not advertise the non-local auth phase capability"
    );
    services.database.close().await;
}

#[tokio::test]
async fn non_local_modes_advertise_auth_phase_header() {
    for identity_mode in [aionui_app::IdentityMode::WebUi, aionui_app::IdentityMode::AionPro] {
        let db = aionui_db::init_database_memory().await.unwrap();
        let config = aionui_app::AppConfig {
            identity_mode,
            bootstrap_secret: Some("bootstrap-secret".to_owned()),
            ..Default::default()
        };
        let services = aionui_app::AppServices::from_config_for_tests(db, &config)
            .await
            .unwrap();
        let router = aionui_app::create_router(&services).await.expect("build router");

        let response = router
            .oneshot(
                Request::builder()
                    .uri("/api/settings/client")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            response
                .headers()
                .get("x-aioncore-auth-phase")
                .and_then(|value| value.to_str().ok()),
            Some("1"),
            "anonymous non-local 401 responses must expose the Phase 1 capability header"
        );
        services.database.close().await;
    }
}

#[tokio::test]
async fn local_mode_auth_user_returns_local_default_user() {
    let db = aionui_db::init_database_memory().await.unwrap();
    let config = aionui_app::AppConfig {
        local: true,
        ..Default::default()
    };
    let services = aionui_app::AppServices::from_config_for_tests(db, &config)
        .await
        .unwrap();
    let router = aionui_app::create_router(&services).await.expect("build router");

    let response = router
        .oneshot(Request::builder().uri("/api/auth/user").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["success"], true);
    assert_eq!(json["user"]["id"], "system_default_user");
    assert_eq!(json["user"]["username"], "system_default_user");
    services.database.close().await;
}

#[tokio::test]
async fn non_local_mode_auth_user_requires_auth() {
    let db = aionui_db::init_database_memory().await.unwrap();
    let services = aionui_app::AppServices::from_config_for_tests(db, &aionui_app::AppConfig::default())
        .await
        .unwrap();
    let router = aionui_app::create_router(&services).await.expect("build router");

    let response = router
        .oneshot(Request::builder().uri("/api/auth/user").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["code"], "UNAUTHORIZED");
    services.database.close().await;
}

#[tokio::test]
async fn non_local_origin_rejection_403_keeps_auth_phase_header() {
    // BUG-145 low 4: the capability header must survive the 403 responses
    // emitted by the origin/CSRF guards (not only 401s).
    let db = aionui_db::init_database_memory().await.unwrap();
    let config = aionui_app::AppConfig {
        identity_mode: aionui_app::IdentityMode::WebUi,
        bootstrap_secret: Some("bootstrap-secret".to_owned()),
        ..Default::default()
    };
    let services = aionui_app::AppServices::from_config_for_tests(db, &config)
        .await
        .unwrap();
    let router = aionui_app::create_router(&services).await.expect("build router");

    let response = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/login")
                .header("host", "webui.example:25808")
                .header("origin", "http://evil.example:25808")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"username":"admin","password":"x"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        response
            .headers()
            .get("x-aioncore-auth-phase")
            .and_then(|value| value.to_str().ok()),
        Some("1"),
        "403 origin/CSRF rejections must keep the Phase 1 capability header"
    );
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["code"], "CSRF_INVALID");
    services.database.close().await;
}
