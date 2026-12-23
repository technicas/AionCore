//! Verifies the non-local CORS allowlist actually mounts credentialed CORS
//! headers and answers preflight requests. Kept in its own integration-test
//! binary because `AIONUI_CORS_ORIGINS` is process-global and read when the
//! router is built.

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use tower::ServiceExt;

const ALLOWED_ORIGIN: &str = "http://allowed.example:5173";
const EVIL_ORIGIN: &str = "http://evil.example:5173";

#[tokio::test]
async fn non_local_allowlisted_origin_gets_credentialed_cors_headers() {
    // SAFETY: this test binary contains a single test, so no other test thread
    // reads the process environment concurrently.
    unsafe { std::env::set_var("AIONUI_CORS_ORIGINS", ALLOWED_ORIGIN) };

    let db = aionui_db::init_database_memory().await.unwrap();
    let services = aionui_app::AppServices::from_config_for_tests(db, &aionui_app::AppConfig::default())
        .await
        .unwrap();
    let router = aionui_app::create_router(&services).await.expect("build router");

    // 1. Simple request from an allowlisted origin.
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/health")
                .header(header::ORIGIN, ALLOWED_ORIGIN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .and_then(|value| value.to_str().ok()),
        Some(ALLOWED_ORIGIN)
    );
    assert_eq!(
        response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_CREDENTIALS)
            .and_then(|value| value.to_str().ok()),
        Some("true")
    );

    // 2. Preflight from the allowlisted origin: the CORS layer answers it
    //    (not the CSRF/Origin guards) with the allowlist headers.
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("OPTIONS")
                .uri("/api/settings/client")
                .header(header::ORIGIN, ALLOWED_ORIGIN)
                .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
                .header(header::ACCESS_CONTROL_REQUEST_HEADERS, "content-type,x-csrf-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        response.status().is_success(),
        "preflight must succeed, got {}",
        response.status()
    );
    assert_eq!(
        response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .and_then(|value| value.to_str().ok()),
        Some(ALLOWED_ORIGIN)
    );
    assert_eq!(
        response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_CREDENTIALS)
            .and_then(|value| value.to_str().ok()),
        Some("true")
    );
    let methods = response
        .headers()
        .get(header::ACCESS_CONTROL_ALLOW_METHODS)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    assert!(
        methods
            .split(',')
            .any(|method| method.trim().eq_ignore_ascii_case("POST")),
        "allow-methods must include POST, got: {methods}"
    );
    let allowed_headers = response
        .headers()
        .get(header::ACCESS_CONTROL_ALLOW_HEADERS)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    assert!(
        allowed_headers.to_ascii_lowercase().contains("x-csrf-token"),
        "allow-headers must include x-csrf-token, got: {allowed_headers}"
    );

    // 3. Non-allowlisted origin gets no CORS allow-origin header.
    let response = router
        .oneshot(
            Request::builder()
                .uri("/health")
                .header(header::ORIGIN, EVIL_ORIGIN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        response.headers().get(header::ACCESS_CONTROL_ALLOW_ORIGIN).is_none(),
        "non-allowlisted origin must not be reflected"
    );

    services.database.close().await;
}
