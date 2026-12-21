//! Black-box integration tests for auth REST API routes.
//!
//! Covers test-plan items T4 (login), T5 (logout), T6 (auth status),
//! T7 (current user), T8 (change password), T9 (refresh token),
//! T10 (ws token), T11 (QR login).

use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt;
use tower::ServiceExt;

use aionui_auth::{
    AuthIdentityMode, AuthRouterState, CookieConfig, JwtService, OwnerReadyHook, QrTokenStore, RefreshCoalescer,
    SessionRevokedHook, auth_routes, hash_password,
};
use aionui_db::models::{ExternalUserProjection, User};
use aionui_db::{DbError, IUserRepository, SqliteUserRepository, UserStatus, UserType, init_database_memory};

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

/// Create a test app with an in-memory database.
async fn test_app() -> (Router, TestContext) {
    test_app_with_local(false).await
}

async fn test_app_with_local(local: bool) -> (Router, TestContext) {
    test_app_with_options(local, None).await
}

async fn test_app_with_options(local: bool, bootstrap_secret: Option<&str>) -> (Router, TestContext) {
    test_app_with_options_and_hook(local, bootstrap_secret, false, None).await
}

async fn test_app_with_options_and_hook(
    local: bool,
    bootstrap_secret: Option<&str>,
    aionpro_mode: bool,
    session_revoked_hook: Option<Arc<SessionRevokedHook>>,
) -> (Router, TestContext) {
    let db = init_database_memory().await.unwrap();
    let user_repo = Arc::new(SqliteUserRepository::new(db.pool().clone())) as Arc<dyn IUserRepository>;
    let jwt_service = Arc::new(JwtService::new("test_secret_for_routes".into()));
    let cookie_config = Arc::new(CookieConfig {
        secure: false,
        same_site: "Lax",
    });
    let qr_token_store = Arc::new(QrTokenStore::new());

    let state = AuthRouterState {
        jwt_service: jwt_service.clone(),
        refresh_coalescer: RefreshCoalescer::new(),
        user_repo: user_repo.clone(),
        fs_adopter: None,
        cookie_config,
        qr_token_store: qr_token_store.clone(),
        identity_mode: if local {
            AuthIdentityMode::Local
        } else if aionpro_mode {
            AuthIdentityMode::AionPro
        } else {
            AuthIdentityMode::UserSession
        },
        bootstrap_secret: bootstrap_secret.map(Arc::<str>::from),
        session_revoked_hook,
        owner_ready_hook: None,
        local,
        aionpro_mode,
    };

    let app = auth_routes(state);
    let ctx = TestContext {
        jwt_service,
        user_repo,
        qr_token_store,
        _db: db,
    };
    (app, ctx)
}

/// Holds references needed by test assertions.
struct TestContext {
    jwt_service: Arc<JwtService>,
    user_repo: Arc<dyn IUserRepository>,
    qr_token_store: Arc<QrTokenStore>,
    _db: aionui_db::Database,
}

/// Helper: create a test user with known credentials.
///
/// The seeded `system_default_user` row already uses `username = "admin"` with
/// an empty password hash. If the test asks for that username, update the seed
/// row in place instead of trying to INSERT a duplicate. Any other username
/// takes the normal create_user path.
async fn create_test_user(ctx: &TestContext, username: &str, password: &str) {
    let hash = hash_password(password).unwrap();
    if username == "admin" {
        ctx.user_repo
            .set_system_user_credentials(username, &hash)
            .await
            .unwrap();
    } else {
        ctx.user_repo.create_user(username, &hash).await.unwrap();
    }
}

/// Helper: perform a JSON POST request.
fn json_post(uri: &str, body: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_owned()))
        .unwrap()
}

fn json_post_with_bootstrap_secret(uri: &str, body: &str, secret: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .header("x-aioncore-bootstrap-secret", secret)
        .body(Body::from(body.to_owned()))
        .unwrap()
}

fn json_put_with_bootstrap_secret(uri: &str, body: &str, secret: &str) -> Request<Body> {
    Request::builder()
        .method("PUT")
        .uri(uri)
        .header("content-type", "application/json")
        .header("x-aioncore-bootstrap-secret", secret)
        .body(Body::from(body.to_owned()))
        .unwrap()
}

fn json_put_anonymous(uri: &str, body: &str) -> Request<Body> {
    Request::builder()
        .method("PUT")
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_owned()))
        .unwrap()
}

/// Helper: perform a JSON POST request with auth token.
fn json_post_with_token(uri: &str, body: &str, token: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {token}"))
        .body(Body::from(body.to_owned()))
        .unwrap()
}

/// Helper: perform a GET request with auth token.
fn get_with_token(uri: &str, token: &str) -> Request<Body> {
    Request::builder()
        .method("GET")
        .uri(uri)
        .header("authorization", format!("Bearer {token}"))
        .body(Body::empty())
        .unwrap()
}

/// Helper: perform a GET request without auth.
fn get_anonymous(uri: &str) -> Request<Body> {
    Request::builder().method("GET").uri(uri).body(Body::empty()).unwrap()
}

/// Helper: extract response body as JSON.
async fn body_json(resp: axum::response::Response) -> serde_json::Value {
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

fn extract_session_token(resp: &axum::response::Response) -> Option<String> {
    resp.headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .find_map(|cookie| {
            cookie
                .split(',')
                .find(|part| part.trim_start().starts_with("aionui-session="))
                .and_then(|part| part.trim_start().strip_prefix("aionui-session="))
                .and_then(|value| value.split(';').next())
                .map(str::to_owned)
        })
}

fn extract_refresh_token(resp: &axum::response::Response) -> Option<String> {
    resp.headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .find_map(|cookie| {
            cookie
                .split(',')
                .find(|part| part.trim_start().starts_with("aionui-refresh="))
                .and_then(|part| part.trim_start().strip_prefix("aionui-refresh="))
                .and_then(|value| value.split(';').next())
                .map(str::to_owned)
        })
}

/// Return every raw `Set-Cookie` header value on the response.
fn set_cookie_values(resp: &axum::response::Response) -> Vec<String> {
    resp.headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .map(str::to_owned)
        .collect()
}

/// POST carrying a `Cookie` header, used to exercise the refresh-cookie path.
/// The JSON body is intentionally empty: when the cookie is present the handler
/// must not read the body at all.
fn post_with_cookie(uri: &str, cookie: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .header("cookie", cookie)
        .body(Body::from("{}"))
        .unwrap()
}

/// Helper: login and return (token, user_id).
async fn login(app: &mut Router, username: &str, password: &str) -> (String, String) {
    let req = json_post(
        "/login",
        &format!(r#"{{"username":"{username}","password":"{password}"}}"#),
    );
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    let token = json["token"].as_str().unwrap().to_owned();
    let user_id = json["user"]["id"].as_str().unwrap().to_owned();
    (token, user_id)
}

fn json_post_anonymous(uri: &str, body: &str) -> Request<Body> {
    json_post(uri, body)
}

// ===========================================================================
// T4. Login (POST /login)
// ===========================================================================

#[tokio::test]
async fn t4_1_login_success() {
    let (app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "StrongP@ss1").await;

    let req = json_post("/login", r#"{"username":"admin","password":"StrongP@ss1"}"#);
    let resp = app.clone().oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);

    // Check Set-Cookie header
    let set_cookie = resp.headers().get(header::SET_COOKIE).unwrap().to_str().unwrap();
    assert!(set_cookie.contains("aionui-session="));
    assert!(set_cookie.contains("HttpOnly"));

    let json = body_json(resp).await;
    assert_eq!(json["success"], true);
    assert_eq!(json["message"], "Login successful");
    assert!(json["token"].is_string());
    assert_eq!(json["user"]["username"], "admin");
    assert!(json["user"]["id"].is_string());

    // Verify the returned token is valid
    let token = json["token"].as_str().unwrap();
    assert!(ctx.jwt_service.verify(token).is_ok());
}

#[tokio::test]
async fn t4_2_login_nonexistent_user() {
    let (app, _ctx) = test_app().await;

    let req = json_post("/login", r#"{"username":"ghost","password":"whatever"}"#);
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["success"], false);
    assert_eq!(json["code"], "UNAUTHORIZED");
}

#[tokio::test]
async fn t4_3_login_wrong_password() {
    let (app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "CorrectP@ss1").await;

    let req = json_post("/login", r#"{"username":"admin","password":"WrongPass1"}"#);
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "UNAUTHORIZED");
}

#[tokio::test]
async fn t4_4_login_missing_fields() {
    let (app, _ctx) = test_app().await;

    // Missing password
    let req = json_post("/login", r#"{"username":"admin"}"#);
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // Missing username
    let req = json_post("/login", r#"{"password":"test"}"#);
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // Empty body
    let req = json_post("/login", r#"{}"#);
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn login_rejects_aionpro_mode() {
    let (app, ctx) = test_app_with_options_and_hook(false, Some("bootstrap-secret"), true, None).await;
    create_test_user(&ctx, "admin", "StrongP@ss1").await;

    let resp = app
        .oneshot(json_post("/login", r#"{"username":"admin","password":"StrongP@ss1"}"#))
        .await
        .unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "USER_CONTEXT_REQUIRED");
}

#[tokio::test]
async fn t4_5_login_empty_password_hash_returns_401() {
    // Regression: when the seeded system user has an empty password_hash
    // (first-run local mode), POST /login must return 401, not 500.
    let (app, _ctx) = test_app_with_local(true).await;

    let req = json_post("/login", r#"{"username":"admin","password":"anything"}"#);
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["success"], false);
    assert_eq!(json["code"], "UNAUTHORIZED");
}

#[tokio::test]
async fn t4_6_login_username_too_long() {
    let (app, _ctx) = test_app().await;

    let long_name = "a".repeat(33);
    let body = format!(r#"{{"username":"{long_name}","password":"test1234"}}"#);
    let req = json_post("/login", &body);
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn t4_6_login_password_too_long() {
    let (app, _ctx) = test_app().await;

    let long_pass = "a".repeat(129);
    let body = format!(r#"{{"username":"admin","password":"{long_pass}"}}"#);
    let req = json_post("/login", &body);
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

// ===========================================================================
// T5. Logout (POST /logout)
// ===========================================================================

#[tokio::test]
async fn t5_1_logout_success() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "StrongP@ss1").await;
    let (token, _) = login(&mut app, "admin", "StrongP@ss1").await;

    let req = json_post_with_token("/logout", "", &token);
    let resp = app.clone().oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);

    // Cookie should be cleared
    let set_cookie = resp.headers().get(header::SET_COOKIE).unwrap().to_str().unwrap();
    assert!(set_cookie.contains("Max-Age=0"));

    let json = body_json(resp).await;
    assert_eq!(json["success"], true);
    assert_eq!(json["message"], "Logged out successfully");
}

#[tokio::test]
async fn t5_2_logout_token_becomes_invalid() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "StrongP@ss1").await;
    let (token, _) = login(&mut app, "admin", "StrongP@ss1").await;

    // Logout
    let req = json_post_with_token("/logout", "", &token);
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Try to use the token
    let req = get_with_token("/api/auth/user", &token);
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "UNAUTHORIZED");
}

#[tokio::test]
async fn t5_3_logout_unauthenticated() {
    let (app, _ctx) = test_app().await;

    let req = Request::builder()
        .method("POST")
        .uri("/logout")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "UNAUTHORIZED");
}

// ===========================================================================
// T6. Auth Status (GET /api/auth/status)
// ===========================================================================

#[tokio::test]
async fn t6_1_status_needs_setup() {
    let (app, _ctx) = test_app().await;

    let req = get_anonymous("/api/auth/status");
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["success"], true);
    assert_eq!(json["needs_setup"], true);
    assert_eq!(json["is_authenticated"], false);
    assert_eq!(json["auth_mode"], true);
}

#[tokio::test]
async fn t6_2_status_has_users() {
    let (app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "StrongP@ss1").await;

    let req = get_anonymous("/api/auth/status");
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["needs_setup"], false);
}

#[tokio::test]
async fn t6_3_status_authenticated() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "StrongP@ss1").await;
    let (token, _) = login(&mut app, "admin", "StrongP@ss1").await;

    let req = get_with_token("/api/auth/status", &token);
    let resp = app.oneshot(req).await.unwrap();

    let json = body_json(resp).await;
    assert_eq!(json["is_authenticated"], true);
}

#[tokio::test]
async fn t6_4_status_unauthenticated() {
    let (app, _ctx) = test_app().await;

    let req = get_anonymous("/api/auth/status");
    let resp = app.oneshot(req).await.unwrap();

    let json = body_json(resp).await;
    assert_eq!(json["is_authenticated"], false);
    // Public endpoint: unauthenticated callers still receive auth_mode.
    assert_eq!(json["auth_mode"], true);
}

#[tokio::test]
async fn t6_5_status_local_mode_auth_mode_false() {
    let (app, _ctx) = test_app_with_local(true).await;

    let req = get_anonymous("/api/auth/status");
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["auth_mode"], false);
}

#[tokio::test]
async fn t6_6_status_aionpro_mode_auth_mode_true() {
    let (app, _ctx) = test_app_with_options_and_hook(false, None, true, None).await;

    let req = get_anonymous("/api/auth/status");
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["auth_mode"], true);
}

// ===========================================================================
// T7. Current User (GET /api/auth/user)
// ===========================================================================

#[tokio::test]
async fn t7_1_get_user_success() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "StrongP@ss1").await;
    let (token, _) = login(&mut app, "admin", "StrongP@ss1").await;

    let req = get_with_token("/api/auth/user", &token);
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["success"], true);
    assert_eq!(json["user"]["username"], "admin");
    assert!(json["user"]["id"].is_string());
}

#[tokio::test]
async fn t7_2_get_user_invalid_token() {
    let (app, _ctx) = test_app().await;

    let req = get_with_token("/api/auth/user", "invalid.jwt.token");
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "UNAUTHORIZED");
}

#[tokio::test]
async fn t7_3_get_user_no_token() {
    let (app, _ctx) = test_app().await;

    let req = get_anonymous("/api/auth/user");
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "UNAUTHORIZED");
}

// ===========================================================================
// T8. Change Password (POST /api/auth/change-password)
// ===========================================================================

#[tokio::test]
async fn t8_1_change_password_success() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;
    let (token, _) = login(&mut app, "admin", "OldP@ssword1").await;

    let req = json_post_with_token(
        "/api/auth/change-password",
        r#"{"current_password":"OldP@ssword1","new_password":"NewP@ssword2"}"#,
        &token,
    );
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["success"], true);
    assert_eq!(json["message"], "Password changed successfully");
}

#[tokio::test]
async fn t8_2_change_password_old_token_invalidated() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;
    let (token, _) = login(&mut app, "admin", "OldP@ssword1").await;

    // Change password
    let req = json_post_with_token(
        "/api/auth/change-password",
        r#"{"current_password":"OldP@ssword1","new_password":"NewP@ssword2"}"#,
        &token,
    );
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Old token should be invalid (JWT secret rotated)
    let req = get_with_token("/api/auth/user", &token);
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "UNAUTHORIZED");
}

#[tokio::test]
async fn t8_3_change_password_wrong_current() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "CorrectP@ss1").await;
    let (token, _) = login(&mut app, "admin", "CorrectP@ss1").await;

    let req = json_post_with_token(
        "/api/auth/change-password",
        r#"{"current_password":"WrongP@ss1","new_password":"NewP@ssword2"}"#,
        &token,
    );
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "UNAUTHORIZED");
}

#[tokio::test]
async fn t8_4_change_password_new_too_short() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;
    let (token, _) = login(&mut app, "admin", "OldP@ssword1").await;

    let req = json_post_with_token(
        "/api/auth/change-password",
        r#"{"current_password":"OldP@ssword1","new_password":"short"}"#,
        &token,
    );
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn t8_6_change_password_weak() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;
    let (token, _) = login(&mut app, "admin", "OldP@ssword1").await;

    let req = json_post_with_token(
        "/api/auth/change-password",
        r#"{"current_password":"OldP@ssword1","new_password":"password"}"#,
        &token,
    );
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn t8_7_change_password_missing_fields() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;
    let (token, _) = login(&mut app, "admin", "OldP@ssword1").await;

    // Missing newPassword
    let req = json_post_with_token(
        "/api/auth/change-password",
        r#"{"current_password":"OldP@ssword1"}"#,
        &token,
    );
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // Missing currentPassword
    let req = json_post_with_token(
        "/api/auth/change-password",
        r#"{"new_password":"NewP@ssword2"}"#,
        &token,
    );
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

// ===========================================================================
// T9. Refresh Token (POST /api/auth/refresh)
// ===========================================================================

#[tokio::test]
async fn t9_1_refresh_token_success() {
    let (app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "StrongP@ss1").await;
    let refresh = ctx.jwt_service.sign_refresh("system_default_user", "admin", 0).unwrap();

    let body = format!(r#"{{"token":"{refresh}"}}"#);
    let req = json_post("/api/auth/refresh", &body);
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["success"], true);
    assert!(json["token"].is_string());

    // New token should be valid
    let new_token = json["token"].as_str().unwrap();
    assert!(ctx.jwt_service.verify_access(new_token).is_ok());
}

/// BUG-145: the legacy body path must not exchange an access token for a
/// fresh token pair.
#[tokio::test]
async fn t9_1_refresh_body_rejects_access_token() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "StrongP@ss1").await;
    let (access_token, _) = login(&mut app, "admin", "StrongP@ss1").await;

    let body = format!(r#"{{"token":"{access_token}"}}"#);
    let resp = app.oneshot(json_post("/api/auth/refresh", &body)).await.unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "UNAUTHORIZED");
}

#[tokio::test]
async fn t9_2_refresh_invalid_token() {
    let (app, _ctx) = test_app().await;

    let req = json_post("/api/auth/refresh", r#"{"token":"fake.jwt.token"}"#);
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "UNAUTHORIZED");
}

#[tokio::test]
async fn t9_3_refresh_missing_token() {
    let (app, _ctx) = test_app().await;

    let req = json_post("/api/auth/refresh", r#"{}"#);
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn refresh_rejects_local_user_token_in_aionpro_mode() {
    let (app, ctx) = test_app_with_options_and_hook(false, Some("bootstrap-secret"), true, None).await;
    let token = ctx
        .jwt_service
        .sign_refresh("system_default_user", "system_default_user", 0)
        .unwrap();

    let body = format!(r#"{{"token":"{token}"}}"#);
    let resp = app.oneshot(json_post("/api/auth/refresh", &body)).await.unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "USER_CONTEXT_REQUIRED");
}

#[tokio::test]
async fn refresh_via_cookie_success() {
    let (app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "StrongP@ss1").await;
    // Login issues both the access (session) and refresh cookies.
    let login_resp = app
        .clone()
        .oneshot(json_post("/login", r#"{"username":"admin","password":"StrongP@ss1"}"#))
        .await
        .unwrap();
    assert_eq!(login_resp.status(), StatusCode::OK);
    let refresh_cookie = extract_refresh_token(&login_resp).expect("login should set a refresh cookie");

    // Present ONLY the refresh cookie (no body token) to the refresh endpoint.
    let req = post_with_cookie("/api/auth/refresh", &format!("aionui-refresh={refresh_cookie}"));
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["success"], true);
    // The minted token is a usable access token.
    let new_access = json["token"].as_str().unwrap();
    assert!(ctx.jwt_service.verify_access(new_access).is_ok());
}

#[tokio::test]
async fn refresh_via_cookie_rotates_both_cookies() {
    let (app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "StrongP@ss1").await;
    let login_resp = app
        .clone()
        .oneshot(json_post("/login", r#"{"username":"admin","password":"StrongP@ss1"}"#))
        .await
        .unwrap();
    let refresh_cookie = extract_refresh_token(&login_resp).expect("login should set a refresh cookie");

    let req = post_with_cookie("/api/auth/refresh", &format!("aionui-refresh={refresh_cookie}"));
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // A refresh rotates BOTH cookies (sliding refresh): a new access cookie and
    // a new refresh cookie, the latter still HttpOnly and scoped to the refresh
    // path so it is never sent on ordinary requests.
    let cookies = set_cookie_values(&resp);
    assert!(
        cookies.iter().any(|c| c.starts_with("aionui-session=")),
        "missing rotated session cookie: {cookies:?}"
    );
    let refresh_set = cookies
        .iter()
        .find(|c| c.starts_with("aionui-refresh="))
        .unwrap_or_else(|| panic!("missing rotated refresh cookie: {cookies:?}"));
    assert!(
        refresh_set.contains("Path=/api/auth/refresh"),
        "refresh cookie not path-scoped: {refresh_set}"
    );
    assert!(
        refresh_set.contains("HttpOnly"),
        "refresh cookie must be HttpOnly: {refresh_set}"
    );
}

#[tokio::test]
async fn refresh_rejects_access_token_in_refresh_cookie() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "StrongP@ss1").await;
    // The token login returns is an ACCESS token.
    let (access, _) = login(&mut app, "admin", "StrongP@ss1").await;

    // Presenting it via the refresh cookie must be rejected: only refresh tokens
    // are accepted on the cookie path (verify_refresh), so a stolen access token
    // cannot be replayed to mint a long-lived session.
    let req = post_with_cookie("/api/auth/refresh", &format!("aionui-refresh={access}"));
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "UNAUTHORIZED");
    // Sanity: the same token still verifies fine as an access token.
    assert!(ctx.jwt_service.verify_access(&access).is_ok());
}

#[tokio::test]
async fn refresh_rejects_invalid_refresh_cookie() {
    let (app, _ctx) = test_app().await;

    let req = post_with_cookie("/api/auth/refresh", "aionui-refresh=not.a.jwt");
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "UNAUTHORIZED");
}

#[tokio::test]
async fn refresh_after_session_revocation_fails() {
    let (app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "StrongP@ss1").await;
    let login_resp = app
        .clone()
        .oneshot(json_post("/login", r#"{"username":"admin","password":"StrongP@ss1"}"#))
        .await
        .unwrap();
    let refresh_cookie = extract_refresh_token(&login_resp).expect("login should set a refresh cookie");
    let user_id = body_json(login_resp).await["user"]["id"].as_str().unwrap().to_owned();

    // Revoke all sessions for the user (logout-everywhere / password change).
    ctx.user_repo.increment_session_generation(&user_id).await.unwrap();

    // The old refresh cookie now carries a stale session generation and must be
    // rejected — revocation reaches refresh tokens too.
    let req = post_with_cookie("/api/auth/refresh", &format!("aionui-refresh={refresh_cookie}"));
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "UNAUTHORIZED");
}

#[tokio::test]
async fn refresh_concurrent_same_cookie_all_succeed() {
    let (app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "StrongP@ss1").await;
    let login_resp = app
        .clone()
        .oneshot(json_post("/login", r#"{"username":"admin","password":"StrongP@ss1"}"#))
        .await
        .unwrap();
    let refresh_cookie = extract_refresh_token(&login_resp).expect("login should set a refresh cookie");
    let cookie = format!("aionui-refresh={refresh_cookie}");

    // Fire several concurrent refreshes with the SAME refresh cookie — the shape
    // of a real access-token-expiry storm. The backend coalescer must let them
    // all succeed; exactly-once execution is asserted in the singleflight unit
    // tests.
    let mut handles = Vec::new();
    for _ in 0..4 {
        let app = app.clone();
        let cookie = cookie.clone();
        handles.push(tokio::spawn(async move {
            app.oneshot(post_with_cookie("/api/auth/refresh", &cookie))
                .await
                .unwrap()
        }));
    }
    for handle in handles {
        let resp = handle.await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let json = body_json(resp).await;
        assert!(ctx.jwt_service.verify_access(json["token"].as_str().unwrap()).is_ok());
    }
}

// ===========================================================================
// T10. WebSocket Token (GET /api/ws-token)
// ===========================================================================

#[tokio::test]
async fn t10_1_ws_token_success() {
    let (mut app, _ctx) = test_app().await;
    create_test_user(&_ctx, "admin", "StrongP@ss1").await;
    let (token, _) = login(&mut app, "admin", "StrongP@ss1").await;

    let req = get_with_token("/api/ws-token", &token);
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["success"], true);
    assert!(json["ws_token"].is_string());
    assert!(json["expires_in"].is_number());

    // expires_in should be 30 days in milliseconds
    let expires_in = json["expires_in"].as_u64().unwrap();
    assert_eq!(expires_in, 30 * 24 * 60 * 60 * 1000);
}

#[tokio::test]
async fn t10_2_ws_token_unauthenticated() {
    let (app, _ctx) = test_app().await;

    let req = get_anonymous("/api/ws-token");
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "UNAUTHORIZED");
}

// ===========================================================================
// T11. QR Login (POST /api/auth/qr-login)
// ===========================================================================

#[tokio::test]
async fn t11_1_qr_login_success() {
    let (app, ctx) = test_app().await;

    // Set up system user with credentials so login works
    let hash = hash_password("syspass123").unwrap();
    ctx.user_repo
        .set_system_user_credentials("sysadmin", &hash)
        .await
        .unwrap();

    // Generate QR token
    let qr_token = ctx.qr_token_store.generate();

    let body = format!(r#"{{"qr_token":"{qr_token}"}}"#);
    let req = json_post("/api/auth/qr-login", &body);
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);

    // Check Set-Cookie
    let set_cookie = resp.headers().get(header::SET_COOKIE).unwrap().to_str().unwrap();
    assert!(set_cookie.contains("aionui-session="));

    let json = body_json(resp).await;
    assert_eq!(json["success"], true);
    assert!(json["token"].is_string());
    assert_eq!(json["user"]["username"], "sysadmin");
}

#[tokio::test]
async fn t11_2_qr_login_invalid_token() {
    let (app, _ctx) = test_app().await;

    let req = json_post("/api/auth/qr-login", r#"{"qr_token":"nonexistent"}"#);
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "UNAUTHORIZED");
}

#[tokio::test]
async fn t11_4_qr_login_already_used() {
    let (app, ctx) = test_app().await;

    let hash = hash_password("syspass123").unwrap();
    ctx.user_repo
        .set_system_user_credentials("sysadmin", &hash)
        .await
        .unwrap();

    let qr_token = ctx.qr_token_store.generate();

    // First use succeeds
    let body = format!(r#"{{"qr_token":"{qr_token}"}}"#);
    let req = json_post("/api/auth/qr-login", &body);
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Second use fails
    let req = json_post("/api/auth/qr-login", &body);
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "UNAUTHORIZED");
}

#[tokio::test]
async fn t11_5_qr_login_missing_token() {
    let (app, _ctx) = test_app().await;

    let req = json_post("/api/auth/qr-login", r#"{}"#);
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn qr_login_rejects_aionpro_mode() {
    let (app, ctx) = test_app_with_options_and_hook(false, Some("bootstrap-secret"), true, None).await;
    let qr_token = ctx.qr_token_store.generate();

    let body = format!(r#"{{"qr_token":"{qr_token}"}}"#);
    let resp = app.oneshot(json_post("/api/auth/qr-login", &body)).await.unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "USER_CONTEXT_REQUIRED");
}

// ===========================================================================
// QR Login Page (GET /qr-login)
// ===========================================================================

#[tokio::test]
async fn qr_login_page_returns_html() {
    let (app, _ctx) = test_app().await;

    let req = get_anonymous("/qr-login");
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    let content_type = resp.headers().get("content-type").unwrap().to_str().unwrap();
    assert!(content_type.contains("text/html"));
}

// ===========================================================================
// Internal external user provision and session exchange
// ===========================================================================

#[tokio::test]
async fn external_user_provision_requires_bootstrap_secret() {
    let (app, _ctx) = test_app_with_options(false, Some("bootstrap-secret")).await;

    let resp = app
        .oneshot(json_put_anonymous(
            "/api/auth/internal/external-users/pro-1",
            r#"{"user_type":"aionpro","username":"Pro User"}"#,
        ))
        .await
        .unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "BOOTSTRAP_SECRET_REQUIRED");
}

#[tokio::test]
async fn external_user_provision_rejects_wrong_bootstrap_secret() {
    let (app, _ctx) = test_app_with_options(false, Some("bootstrap-secret")).await;

    let resp = app
        .oneshot(json_put_with_bootstrap_secret(
            "/api/auth/internal/external-users/pro-1",
            r#"{"user_type":"aionpro","username":"Pro User"}"#,
            "wrong-secret",
        ))
        .await
        .unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "INVALID_BOOTSTRAP_SECRET");
}

#[tokio::test]
async fn external_user_provision_is_idempotent() {
    let (app, _ctx) = test_app_with_options(false, Some("bootstrap-secret")).await;
    let body = r#"{"user_type":"aionpro","username":"Pro User","email":"pro@example.com"}"#;

    let first = app
        .clone()
        .oneshot(json_put_with_bootstrap_secret(
            "/api/auth/internal/external-users/pro-1",
            body,
            "bootstrap-secret",
        ))
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    let first_json = body_json(first).await;
    let user_id = first_json["data"]["user_id"].as_str().unwrap().to_owned();
    assert_eq!(first_json["data"]["user_type"], "aionpro");
    assert_eq!(first_json["data"]["external_user_id"], "pro-1");

    let second = app
        .oneshot(json_put_with_bootstrap_secret(
            "/api/auth/internal/external-users/pro-1",
            r#"{"user_type":"aionpro","username":"Ignored"}"#,
            "bootstrap-secret",
        ))
        .await
        .unwrap();
    assert_eq!(second.status(), StatusCode::OK);
    let second_json = body_json(second).await;
    assert_eq!(second_json["data"]["user_id"], user_id);
}

#[tokio::test]
async fn external_session_exchange_returns_cookie_without_json_token() {
    let (app, _ctx) = test_app_with_options(false, Some("bootstrap-secret")).await;

    let provision = app
        .clone()
        .oneshot(json_put_with_bootstrap_secret(
            "/api/auth/internal/external-users/pro-session",
            r#"{"user_type":"aionpro","username":"Pro User"}"#,
            "bootstrap-secret",
        ))
        .await
        .unwrap();
    assert_eq!(provision.status(), StatusCode::OK);

    let session = app
        .clone()
        .oneshot(json_post_with_bootstrap_secret(
            "/api/auth/internal/external-sessions",
            r#"{"user_type":"aionpro","external_user_id":"pro-session"}"#,
            "bootstrap-secret",
        ))
        .await
        .unwrap();
    assert_eq!(session.status(), StatusCode::OK);
    assert!(session.headers().get(header::SET_COOKIE).is_some());
    let token = extract_session_token(&session).unwrap();
    let json = body_json(session).await;
    assert!(json["data"].get("token").is_none());
    assert_eq!(json["data"]["user"]["username"], "Pro User");

    let user_resp = app.oneshot(get_with_token("/api/auth/user", &token)).await.unwrap();
    assert_eq!(user_resp.status(), StatusCode::OK);
    let user_json = body_json(user_resp).await;
    assert_eq!(user_json["user"]["username"], "Pro User");
}

#[tokio::test]
async fn external_session_exchange_rejects_unprovisioned_user() {
    let (app, _ctx) = test_app_with_options(false, Some("bootstrap-secret")).await;

    let resp = app
        .oneshot(json_post_with_bootstrap_secret(
            "/api/auth/internal/external-sessions",
            r#"{"user_type":"aionpro","external_user_id":"missing"}"#,
            "bootstrap-secret",
        ))
        .await
        .unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "USER_CONTEXT_REQUIRED");
}

#[tokio::test]
async fn external_session_revoke_invalidates_existing_token() {
    let revoked_users = Arc::new(Mutex::new(Vec::new()));
    let hook_users = revoked_users.clone();
    let (app, _ctx) = test_app_with_options_and_hook(
        false,
        Some("bootstrap-secret"),
        false,
        Some(Arc::new(move |user_id: &str| {
            hook_users.lock().unwrap().push(user_id.to_owned());
        })),
    )
    .await;

    let provision = app
        .clone()
        .oneshot(json_put_with_bootstrap_secret(
            "/api/auth/internal/external-users/pro-revoke",
            r#"{"user_type":"aionpro","username":"Pro User"}"#,
            "bootstrap-secret",
        ))
        .await
        .unwrap();
    assert_eq!(provision.status(), StatusCode::OK);

    let session = app
        .clone()
        .oneshot(json_post_with_bootstrap_secret(
            "/api/auth/internal/external-sessions",
            r#"{"user_type":"aionpro","external_user_id":"pro-revoke"}"#,
            "bootstrap-secret",
        ))
        .await
        .unwrap();
    assert_eq!(session.status(), StatusCode::OK);
    let token = extract_session_token(&session).unwrap();
    let session_json = body_json(session).await;
    assert_eq!(session_json["data"]["session_generation"], 0);
    assert!(session_json["data"].get("token").is_none());

    let revoke = app
        .clone()
        .oneshot(json_post_with_bootstrap_secret(
            "/api/auth/internal/external-sessions/revoke",
            r#"{"user_type":"aionpro","external_user_id":"pro-revoke"}"#,
            "bootstrap-secret",
        ))
        .await
        .unwrap();
    assert_eq!(revoke.status(), StatusCode::OK);
    let revoke_json = body_json(revoke).await;
    assert_eq!(revoke_json["data"]["session_generation"], 1);
    assert_eq!(
        revoked_users.lock().unwrap().as_slice(),
        &[revoke_json["data"]["user_id"].as_str().unwrap().to_owned()]
    );

    let user_resp = app.oneshot(get_with_token("/api/auth/user", &token)).await.unwrap();
    assert_eq!(user_resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn external_session_exchange_rejects_disabled_user() {
    let (app, ctx) = test_app_with_options(false, Some("bootstrap-secret")).await;
    let provision = app
        .clone()
        .oneshot(json_put_with_bootstrap_secret(
            "/api/auth/internal/external-users/pro-disabled",
            r#"{"user_type":"aionpro","username":"Disabled"}"#,
            "bootstrap-secret",
        ))
        .await
        .unwrap();
    let provision_json = body_json(provision).await;
    let user_id = provision_json["data"]["user_id"].as_str().unwrap();
    ctx.user_repo.set_status(user_id, UserStatus::Disabled).await.unwrap();

    let resp = app
        .oneshot(json_post_with_bootstrap_secret(
            "/api/auth/internal/external-sessions",
            r#"{"user_type":"aionpro","external_user_id":"pro-disabled"}"#,
            "bootstrap-secret",
        ))
        .await
        .unwrap();

    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "USER_DISABLED");
}

// ===========================================================================
// T12. Local-only internal user routes
// ===========================================================================

#[tokio::test]
async fn t12_1_internal_user_routes_forbidden_outside_local_mode() {
    let (app, _ctx) = test_app().await;

    let resp = app
        .oneshot(get_anonymous("/api/auth/internal/users/system"))
        .await
        .unwrap();

    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn t12_2_internal_user_routes_work_in_local_mode() {
    let (app, ctx) = test_app_with_local(true).await;
    create_test_user(&ctx, "admin", "StrongP@ss1").await;

    let system_resp = app
        .clone()
        .oneshot(get_anonymous("/api/auth/internal/users/system"))
        .await
        .unwrap();
    assert_eq!(system_resp.status(), StatusCode::OK);
    let system_json = body_json(system_resp).await;
    assert_eq!(system_json["data"]["id"], "system_default_user");
    assert!(system_json["data"].get("password_hash").is_none());
    assert!(system_json["data"].get("jwt_secret").is_none());

    let user_resp = app
        .clone()
        .oneshot(get_anonymous("/api/auth/internal/users/by-username/admin"))
        .await
        .unwrap();
    assert_eq!(user_resp.status(), StatusCode::OK);
    let user_json = body_json(user_resp).await;
    assert!(user_json["data"].get("password_hash").is_none());
    assert!(user_json["data"].get("jwt_secret").is_none());
    let user_id = user_json["data"]["id"].as_str().unwrap().to_owned();

    let update_resp = app
        .clone()
        .oneshot(json_post_anonymous(
            &format!("/api/auth/internal/users/{user_id}/username"),
            r#"{"username":"renamed-admin"}"#,
        ))
        .await
        .unwrap();
    assert_eq!(update_resp.status(), StatusCode::OK);

    let renamed_resp = app
        .oneshot(get_anonymous("/api/auth/internal/users/by-username/renamed-admin"))
        .await
        .unwrap();
    assert_eq!(renamed_resp.status(), StatusCode::OK);
    let renamed_json = body_json(renamed_resp).await;
    assert_eq!(renamed_json["data"]["id"], user_id);
    assert_eq!(renamed_json["data"]["username"], "renamed-admin");
}

// ===========================================================================
// BUG-145 Phase 1 — bootstrap secret gate / reset revocation / logout bump
// ===========================================================================

#[tokio::test]
async fn reset_password_local_mode_returns_username_and_revokes_sessions() {
    let (mut app, ctx) = test_app_with_local(true).await;
    create_test_user(&ctx, "admin", "StrongP@ss1").await;
    let (token, _) = login(&mut app, "admin", "StrongP@ss1").await;
    let generation_before = ctx
        .user_repo
        .find_by_id("system_default_user")
        .await
        .unwrap()
        .unwrap()
        .session_generation;

    let resp = app
        .clone()
        .oneshot(json_post("/api/webui/reset-password", "{}"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert!(json["data"]["new_password"].is_string());
    assert_eq!(json["data"]["username"], "admin");

    let generation_after = ctx
        .user_repo
        .find_by_id("system_default_user")
        .await
        .unwrap()
        .unwrap()
        .session_generation;
    assert!(
        generation_after > generation_before,
        "reset-password must bump session_generation"
    );
    // Local mode does not authenticate JWTs; the revoked session is observable
    // through the rotated signing secret and the bumped generation.
    assert!(
        ctx.jwt_service.verify_access(&token).is_err(),
        "reset-password must invalidate pre-reset access tokens"
    );
    let user_resp = app.oneshot(get_anonymous("/api/auth/user")).await.unwrap();
    assert_eq!(user_resp.status(), StatusCode::OK);
    let user_json = body_json(user_resp).await;
    assert_eq!(user_json["user"]["id"], "system_default_user");
    assert_eq!(user_json["user"]["username"], "system_default_user");
}

#[tokio::test]
async fn reset_password_non_local_requires_bootstrap_secret() {
    let (app, _ctx) = test_app().await;
    let resp = app.oneshot(json_post("/api/webui/reset-password", "{}")).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "BOOTSTRAP_SECRET_REQUIRED");
}

#[tokio::test]
async fn reset_password_non_local_rejects_wrong_bootstrap_secret() {
    let (app, _ctx) = test_app_with_options(false, Some("expected-secret")).await;
    let resp = app
        .oneshot(json_post_with_bootstrap_secret(
            "/api/webui/reset-password",
            "{}",
            "wrong-secret",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "INVALID_BOOTSTRAP_SECRET");
}

#[tokio::test]
async fn reset_password_non_local_accepts_bootstrap_secret_and_revokes_sessions() {
    let (mut app, ctx) = test_app_with_options(false, Some("bootstrap-secret")).await;
    create_test_user(&ctx, "admin", "StrongP@ss1").await;
    let (access_token, _) = login(&mut app, "admin", "StrongP@ss1").await;

    let resp = app
        .clone()
        .oneshot(json_post_with_bootstrap_secret(
            "/api/webui/reset-password",
            "{}",
            "bootstrap-secret",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    let new_password = json["data"]["new_password"].as_str().unwrap().to_owned();
    assert_eq!(json["data"]["username"], "admin");

    let old_token_resp = app
        .clone()
        .oneshot(get_with_token("/api/auth/user", &access_token))
        .await
        .unwrap();
    assert_eq!(old_token_resp.status(), StatusCode::UNAUTHORIZED);

    let login_resp = app
        .oneshot(json_post(
            "/login",
            &format!(r#"{{"username":"admin","password":"{new_password}"}}"#),
        ))
        .await
        .unwrap();
    assert_eq!(login_resp.status(), StatusCode::OK, "new password must work");
}

#[tokio::test]
async fn logout_revokes_other_sessions_via_session_generation() {
    let (app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "StrongP@ss1").await;
    let login_resp = app
        .clone()
        .oneshot(json_post("/login", r#"{"username":"admin","password":"StrongP@ss1"}"#))
        .await
        .unwrap();
    assert_eq!(login_resp.status(), StatusCode::OK);
    let refresh_cookie = extract_refresh_token(&login_resp).expect("refresh cookie");
    let login_json = body_json(login_resp).await;
    let access_token = login_json["token"].as_str().unwrap().to_owned();
    let generation_before = ctx
        .user_repo
        .find_by_id("system_default_user")
        .await
        .unwrap()
        .unwrap()
        .session_generation;

    let resp = app
        .clone()
        .oneshot(json_post_with_token("/logout", "{}", &access_token))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let generation_after = ctx
        .user_repo
        .find_by_id("system_default_user")
        .await
        .unwrap()
        .unwrap()
        .session_generation;
    assert!(
        generation_after > generation_before,
        "logout must bump session_generation"
    );

    let refresh_resp = app
        .clone()
        .oneshot(post_with_cookie(
            "/api/auth/refresh",
            &format!("aionui-refresh={refresh_cookie}"),
        ))
        .await
        .unwrap();
    assert_eq!(
        refresh_resp.status(),
        StatusCode::UNAUTHORIZED,
        "refresh token from the logged-out session must be rejected"
    );

    // A separately minted access token at the old generation must also fail.
    let other_access = ctx
        .jwt_service
        .sign_with_session_generation("system_default_user", "admin", generation_before)
        .unwrap();
    let other_resp = app
        .oneshot(get_with_token("/api/auth/user", &other_access))
        .await
        .unwrap();
    assert_eq!(other_resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn get_user_local_mode_returns_default_user_without_token() {
    let (app, _ctx) = test_app_with_local(true).await;

    let resp = app.oneshot(get_anonymous("/api/auth/user")).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["success"], true);
    assert_eq!(json["user"]["id"], "system_default_user");
    assert_eq!(json["user"]["username"], "system_default_user");
}

#[tokio::test]
async fn get_user_aionpro_mode_requires_auth() {
    let (app, _ctx) = test_app_with_options_and_hook(false, None, true, None).await;

    let resp = app.oneshot(get_anonymous("/api/auth/user")).await.unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "UNAUTHORIZED");
}

#[tokio::test]
async fn reset_password_rejects_empty_bootstrap_secret_configuration() {
    let (app, _ctx) = test_app_with_options(false, Some("")).await;

    let resp = app
        .oneshot(json_post_with_bootstrap_secret("/api/webui/reset-password", "{}", ""))
        .await
        .unwrap();

    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "BOOTSTRAP_SECRET_REQUIRED");
}

// ---------------------------------------------------------------------------
// BUG-145 low 2: logout bump failure must fail closed
// ---------------------------------------------------------------------------

/// Thin wrapper over the real repository whose `increment_session_generation`
/// fails (DB error during logout revocation); every other call delegates.
struct FailingBumpRepo {
    inner: Arc<dyn IUserRepository>,
}

#[async_trait::async_trait]
impl IUserRepository for FailingBumpRepo {
    async fn has_users(&self) -> Result<bool, DbError> {
        self.inner.has_users().await
    }

    async fn get_system_user(&self) -> Result<Option<User>, DbError> {
        self.inner.get_system_user().await
    }

    async fn get_primary_webui_user(&self) -> Result<Option<User>, DbError> {
        self.inner.get_primary_webui_user().await
    }

    async fn set_system_user_credentials(&self, username: &str, password_hash: &str) -> Result<(), DbError> {
        self.inner.set_system_user_credentials(username, password_hash).await
    }

    async fn create_user(&self, username: &str, password_hash: &str) -> Result<User, DbError> {
        self.inner.create_user(username, password_hash).await
    }

    async fn find_by_username(&self, username: &str) -> Result<Option<User>, DbError> {
        self.inner.find_by_username(username).await
    }

    async fn ensure_external_user(
        &self,
        user_type: UserType,
        external_user_id: &str,
        projection: ExternalUserProjection,
    ) -> Result<User, DbError> {
        self.inner
            .ensure_external_user(user_type, external_user_id, projection)
            .await
    }

    async fn find_by_external_user_id(
        &self,
        user_type: UserType,
        external_user_id: &str,
    ) -> Result<Option<User>, DbError> {
        self.inner.find_by_external_user_id(user_type, external_user_id).await
    }

    async fn adopt_system_default_data(&self, owner_id: &str) -> Result<u64, DbError> {
        self.inner.adopt_system_default_data(owner_id).await
    }

    async fn is_default_data_adopter(&self, owner_id: &str) -> Result<bool, DbError> {
        self.inner.is_default_data_adopter(owner_id).await
    }

    async fn find_by_id(&self, id: &str) -> Result<Option<User>, DbError> {
        self.inner.find_by_id(id).await
    }

    async fn find_active_by_id(&self, id: &str) -> Result<Option<User>, DbError> {
        self.inner.find_active_by_id(id).await
    }

    async fn list_users(&self) -> Result<Vec<User>, DbError> {
        self.inner.list_users().await
    }

    async fn count_users(&self) -> Result<i64, DbError> {
        self.inner.count_users().await
    }

    async fn update_password(&self, user_id: &str, password_hash: &str) -> Result<(), DbError> {
        self.inner.update_password(user_id, password_hash).await
    }

    async fn update_username(&self, user_id: &str, username: &str) -> Result<(), DbError> {
        self.inner.update_username(user_id, username).await
    }

    async fn update_last_login(&self, user_id: &str) -> Result<(), DbError> {
        self.inner.update_last_login(user_id).await
    }

    async fn update_jwt_secret(&self, user_id: &str, jwt_secret: &str) -> Result<(), DbError> {
        self.inner.update_jwt_secret(user_id, jwt_secret).await
    }

    async fn update_encryption_secret(&self, user_id: &str, encryption_secret: &str) -> Result<(), DbError> {
        self.inner.update_encryption_secret(user_id, encryption_secret).await
    }

    async fn set_status(&self, user_id: &str, status: UserStatus) -> Result<(), DbError> {
        self.inner.set_status(user_id, status).await
    }

    async fn increment_session_generation(&self, _user_id: &str) -> Result<i64, DbError> {
        Err(DbError::Init("injected session generation failure".into()))
    }
}

fn non_local_state(
    user_repo: Arc<dyn IUserRepository>,
    jwt_service: Arc<JwtService>,
    session_revoked_hook: Option<Arc<SessionRevokedHook>>,
) -> AuthRouterState {
    AuthRouterState {
        jwt_service,
        refresh_coalescer: RefreshCoalescer::new(),
        user_repo,
        fs_adopter: None,
        cookie_config: Arc::new(CookieConfig {
            secure: false,
            same_site: "Lax",
        }),
        qr_token_store: Arc::new(QrTokenStore::new()),
        identity_mode: AuthIdentityMode::UserSession,
        bootstrap_secret: None,
        session_revoked_hook,
        owner_ready_hook: None,
        local: false,
        aionpro_mode: false,
    }
}

async fn test_app_with_owner_ready_hook(
    aionpro_mode: bool,
    bootstrap_secret: Option<&str>,
    owner_ready_hook: Option<Arc<OwnerReadyHook>>,
) -> (Router, TestContext) {
    let db = init_database_memory().await.unwrap();
    let user_repo = Arc::new(SqliteUserRepository::new(db.pool().clone())) as Arc<dyn IUserRepository>;
    let jwt_service = Arc::new(JwtService::new("test_secret_for_routes".into()));
    let cookie_config = Arc::new(CookieConfig {
        secure: false,
        same_site: "Lax",
    });
    let qr_token_store = Arc::new(QrTokenStore::new());

    let state = AuthRouterState {
        jwt_service: jwt_service.clone(),
        refresh_coalescer: RefreshCoalescer::new(),
        user_repo: user_repo.clone(),
        fs_adopter: None,
        cookie_config,
        qr_token_store: qr_token_store.clone(),
        identity_mode: if aionpro_mode {
            AuthIdentityMode::AionPro
        } else {
            AuthIdentityMode::UserSession
        },
        bootstrap_secret: bootstrap_secret.map(Arc::<str>::from),
        session_revoked_hook: None,
        owner_ready_hook,
        local: false,
        aionpro_mode,
    };

    let app = auth_routes(state);
    let ctx = TestContext {
        jwt_service,
        user_repo,
        qr_token_store,
        _db: db,
    };
    (app, ctx)
}

#[tokio::test]
async fn logout_bump_failure_returns_internal_error_skips_hook_and_clears_cookies() {
    let db = init_database_memory().await.unwrap();
    let inner: Arc<dyn IUserRepository> = Arc::new(SqliteUserRepository::new(db.pool().clone()));
    let failing: Arc<dyn IUserRepository> = Arc::new(FailingBumpRepo { inner: inner.clone() });
    inner
        .set_system_user_credentials("admin", &hash_password("StrongP@ss1").unwrap())
        .await
        .unwrap();

    let hook_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let calls = hook_calls.clone();
    let hook: Arc<SessionRevokedHook> = Arc::new(move |_user_id: &str| {
        calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    });
    let jwt_service = Arc::new(JwtService::new("test_secret_for_routes".into()));
    let app = auth_routes(non_local_state(failing.clone(), jwt_service.clone(), Some(hook)));

    let generation_before = inner
        .find_by_id("system_default_user")
        .await
        .unwrap()
        .unwrap()
        .session_generation;
    let token = jwt_service.sign("system_default_user", "admin").unwrap();

    let resp = app
        .clone()
        .oneshot(json_post_with_token("/logout", "{}", &token))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let cookies: Vec<String> = resp
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok().map(str::to_owned))
        .collect();
    assert_eq!(cookies.len(), 2, "clear session and refresh cookies: {cookies:?}");
    assert!(
        cookies
            .iter()
            .any(|c| c.starts_with("aionui-session=") && c.contains("Max-Age=0")),
        "{cookies:?}"
    );
    assert!(
        cookies
            .iter()
            .any(|c| c.starts_with("aionui-refresh=") && c.contains("Max-Age=0")),
        "{cookies:?}"
    );
    let json = body_json(resp).await;
    assert_eq!(json["success"], false);
    assert_eq!(json["code"], "SESSION_REVOCATION_FAILED");

    assert_eq!(
        hook_calls.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "revocation hook must not run when the durable bump failed"
    );
    let generation_after = inner
        .find_by_id("system_default_user")
        .await
        .unwrap()
        .unwrap()
        .session_generation;
    assert_eq!(generation_after, generation_before, "generation must stay unchanged");

    // The current token was still blacklisted before the failed bump.
    let user_resp = app.oneshot(get_with_token("/api/auth/user", &token)).await.unwrap();
    assert_eq!(user_resp.status(), StatusCode::UNAUTHORIZED);
    db.close().await;
}

#[tokio::test]
async fn logout_bump_success_calls_hook_and_returns_200() {
    let hook_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let calls = hook_calls.clone();
    let hook: Arc<SessionRevokedHook> = Arc::new(move |_user_id: &str| {
        calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    });
    let (app, ctx) = test_app_with_options_and_hook(false, None, false, Some(hook)).await;
    create_test_user(&ctx, "admin", "StrongP@ss1").await;
    let generation_before = ctx
        .user_repo
        .find_by_id("system_default_user")
        .await
        .unwrap()
        .unwrap()
        .session_generation;
    let token = ctx.jwt_service.sign("system_default_user", "admin").unwrap();

    let resp = app
        .oneshot(json_post_with_token("/logout", "{}", &token))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(hook_calls.load(std::sync::atomic::Ordering::SeqCst), 1);

    let generation_after = ctx
        .user_repo
        .find_by_id("system_default_user")
        .await
        .unwrap()
        .unwrap()
        .session_generation;
    assert_eq!(generation_after, generation_before + 1);
}

// ===========================================================================
// Owner ready hook (BUG-121)
// ===========================================================================

#[tokio::test]
async fn owner_ready_hook_called_after_external_user_and_session_success() {
    let calls = Arc::new(Mutex::new(Vec::<String>::new()));
    let hook_calls = calls.clone();
    let hook: Arc<OwnerReadyHook> = Arc::new(move |user_id: &str| {
        hook_calls.lock().unwrap().push(user_id.to_owned());
    });
    let (app, _ctx) = test_app_with_owner_ready_hook(true, Some("bootstrap-secret"), Some(hook)).await;

    let provision = app
        .clone()
        .oneshot(json_put_with_bootstrap_secret(
            "/api/auth/internal/external-users/pro-hook",
            r#"{"user_type":"aionpro","username":"Pro Hook"}"#,
            "bootstrap-secret",
        ))
        .await
        .unwrap();
    assert_eq!(provision.status(), StatusCode::OK);
    let provision_json = body_json(provision).await;
    let user_id = provision_json["data"]["user_id"].as_str().unwrap().to_owned();
    assert_eq!(
        &*calls.lock().unwrap(),
        std::slice::from_ref(&user_id),
        "external user provisioning success must notify the owner-ready hook"
    );

    let session = app
        .clone()
        .oneshot(json_post_with_bootstrap_secret(
            "/api/auth/internal/external-sessions",
            r#"{"user_type":"aionpro","external_user_id":"pro-hook"}"#,
            "bootstrap-secret",
        ))
        .await
        .unwrap();
    assert_eq!(session.status(), StatusCode::OK);
    assert_eq!(
        &*calls.lock().unwrap(),
        &[user_id.clone(), user_id],
        "external session exchange success must notify the owner-ready hook"
    );
}

#[tokio::test]
async fn owner_ready_hook_not_called_on_failed_or_rejected_requests() {
    let calls = Arc::new(Mutex::new(Vec::<String>::new()));
    let hook_calls = calls.clone();
    let hook: Arc<OwnerReadyHook> = Arc::new(move |user_id: &str| {
        hook_calls.lock().unwrap().push(user_id.to_owned());
    });
    let (app, _ctx) = test_app_with_owner_ready_hook(true, Some("bootstrap-secret"), Some(hook)).await;

    let missing_secret = app
        .clone()
        .oneshot(json_put_anonymous(
            "/api/auth/internal/external-users/pro-no-secret",
            r#"{"user_type":"aionpro","username":"No Secret"}"#,
        ))
        .await
        .unwrap();
    assert_eq!(missing_secret.status(), StatusCode::UNAUTHORIZED);

    let unprovisioned = app
        .clone()
        .oneshot(json_post_with_bootstrap_secret(
            "/api/auth/internal/external-sessions",
            r#"{"user_type":"aionpro","external_user_id":"missing"}"#,
            "bootstrap-secret",
        ))
        .await
        .unwrap();
    assert_eq!(unprovisioned.status(), StatusCode::UNAUTHORIZED);

    // AionPro rejects web password login and QR login up front; the rejection
    // must not notify the owner-ready hook.
    let login = app
        .clone()
        .oneshot(json_post("/login", r#"{"username":"admin","password":"whatever"}"#))
        .await
        .unwrap();
    assert_eq!(login.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(body_json(login).await["code"], "USER_CONTEXT_REQUIRED");

    let qr = app
        .oneshot(json_post("/api/auth/qr-login", r#"{"qr_token":"invalid"}"#))
        .await
        .unwrap();
    assert_eq!(qr.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(body_json(qr).await["code"], "USER_CONTEXT_REQUIRED");

    assert!(
        calls.lock().unwrap().is_empty(),
        "failed or rejected requests must not notify the owner-ready hook"
    );
}

// ===========================================================================
// T8b. Change Username (POST /api/auth/change-username)
// ===========================================================================

#[tokio::test]
async fn t8b_1_change_username_success_persists_and_revokes_old_token() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;
    let (old_token, user_id) = login(&mut app, "admin", "OldP@ssword1").await;

    let req = json_post_with_token(
        "/api/auth/change-username",
        r#"{"current_password":"OldP@ssword1","new_username":"renamed_admin"}"#,
        &old_token,
    );
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["success"], true);
    assert_eq!(json["data"]["username"], "renamed_admin");

    let user = ctx.user_repo.find_by_id(&user_id).await.unwrap().unwrap();
    assert_eq!(user.username.as_deref(), Some("renamed_admin"));

    // Old access token is rejected: bumping session_generation invalidates it
    // even though its signature is still valid.
    let resp = app
        .clone()
        .oneshot(get_with_token("/api/auth/user", &old_token))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(body_json(resp).await["code"], "UNAUTHORIZED");

    // The old username no longer logs in; the new one does, and the fresh JWT
    // carries the new username claim.
    let old_login = app
        .clone()
        .oneshot(json_post("/login", r#"{"username":"admin","password":"OldP@ssword1"}"#))
        .await
        .unwrap();
    assert_eq!(old_login.status(), StatusCode::UNAUTHORIZED);

    let (new_token, _) = login(&mut app, "renamed_admin", "OldP@ssword1").await;
    let claims = ctx.jwt_service.verify_access(&new_token).unwrap();
    assert_eq!(claims.username, "renamed_admin");
    assert_eq!(claims.user_id, user_id);
    assert_eq!(claims.session_generation, 1);
}

#[tokio::test]
async fn t8b_2_change_username_wrong_current_password_401() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;
    let (token, user_id) = login(&mut app, "admin", "OldP@ssword1").await;

    let req = json_post_with_token(
        "/api/auth/change-username",
        r#"{"current_password":"WrongP@ssword1","new_username":"renamed_admin"}"#,
        &token,
    );
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(body_json(resp).await["code"], "UNAUTHORIZED");

    let user = ctx.user_repo.find_by_id(&user_id).await.unwrap().unwrap();
    assert_eq!(user.username.as_deref(), Some("admin"));
    assert_eq!(user.session_generation, 0);

    // A rejected attempt must not revoke the caller's live session.
    let resp = app.oneshot(get_with_token("/api/auth/user", &token)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn t8b_3_change_username_invalid_username_400() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;
    let (token, user_id) = login(&mut app, "admin", "OldP@ssword1").await;

    let long_name = "a".repeat(33);
    let cases = [
        "ab",
        "bad name",
        "bad@name",
        "-badname",
        "badname-",
        "_badname",
        "bad.name",
        long_name.as_str(),
    ];
    for new_name in cases {
        let body = format!(r#"{{"current_password":"OldP@ssword1","new_username":"{new_name}"}}"#);
        let resp = app
            .clone()
            .oneshot(json_post_with_token("/api/auth/change-username", &body, &token))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "case: {new_name:?}");
        assert_eq!(body_json(resp).await["code"], "BAD_REQUEST");
    }

    let user = ctx.user_repo.find_by_id(&user_id).await.unwrap().unwrap();
    assert_eq!(user.username.as_deref(), Some("admin"));
    assert_eq!(user.session_generation, 0);
}

#[tokio::test]
async fn t8b_4_change_username_unauthenticated_401() {
    let (app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;

    let resp = app
        .oneshot(json_post(
            "/api/auth/change-username",
            r#"{"current_password":"OldP@ssword1","new_username":"renamed_admin"}"#,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(body_json(resp).await["code"], "UNAUTHORIZED");

    let user = ctx.user_repo.find_by_id("system_default_user").await.unwrap().unwrap();
    assert_eq!(user.username.as_deref(), Some("admin"));
}

#[tokio::test]
async fn t8b_5_change_username_is_scoped_to_current_user() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;
    create_test_user(&ctx, "bobby", "BobP@ssword1").await;
    let (admin_token, _admin_id) = login(&mut app, "admin", "OldP@ssword1").await;
    let (bob_token, bob_id) = login(&mut app, "bobby", "BobP@ssword1").await;

    // Body tries to smuggle a target user_id; the endpoint must ignore it and
    // only rename the authenticated caller.
    let body = format!(r#"{{"current_password":"OldP@ssword1","new_username":"admin_new","user_id":"{bob_id}"}}"#);
    let resp = app
        .clone()
        .oneshot(json_post_with_token("/api/auth/change-username", &body, &admin_token))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_json(resp).await["data"]["username"], "admin_new");

    let admin = ctx.user_repo.find_by_id("system_default_user").await.unwrap().unwrap();
    let bob = ctx.user_repo.find_by_id(&bob_id).await.unwrap().unwrap();
    assert_eq!(admin.username.as_deref(), Some("admin_new"));
    assert_eq!(bob.username.as_deref(), Some("bobby"));

    // Bob's session survives: only the caller's generation was bumped and the
    // JWT signing secret was not rotated.
    let resp = app
        .clone()
        .oneshot(get_with_token("/api/auth/user", &bob_token))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["user"]["id"], bob_id);
    assert_eq!(json["user"]["username"], "bobby");

    // Bob's own rename cannot touch the other account either.
    let body = r#"{"current_password":"BobP@ssword1","new_username":"bobby_two","user_id":"system_default_user"}"#;
    let resp = app
        .clone()
        .oneshot(json_post_with_token("/api/auth/change-username", body, &bob_token))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_json(resp).await["data"]["username"], "bobby_two");
    let admin = ctx.user_repo.find_by_id("system_default_user").await.unwrap().unwrap();
    assert_eq!(admin.username.as_deref(), Some("admin_new"));
    // Note: bob's rename bumped bob's own generation, so his earlier token is
    // now revoked just like the admin's was.
    let resp = app.oneshot(get_with_token("/api/auth/user", &bob_token)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn t8b_6_change_username_revokes_old_refresh_token() {
    let (app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;

    let login_resp = app
        .clone()
        .oneshot(json_post("/login", r#"{"username":"admin","password":"OldP@ssword1"}"#))
        .await
        .unwrap();
    assert_eq!(login_resp.status(), StatusCode::OK);
    let token = extract_session_token(&login_resp).unwrap();
    let refresh = extract_refresh_token(&login_resp).unwrap();

    let resp = app
        .clone()
        .oneshot(json_post_with_token(
            "/api/auth/change-username",
            r#"{"current_password":"OldP@ssword1","new_username":"renamed_admin"}"#,
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp = app
        .oneshot(post_with_cookie(
            "/api/auth/refresh",
            &format!("aionui-refresh={refresh}"),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(body_json(resp).await["code"], "UNAUTHORIZED");
}

#[tokio::test]
async fn t8b_7_change_username_jwt_claim_consistency() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;
    let (old_token, user_id) = login(&mut app, "admin", "OldP@ssword1").await;

    let old_claims = ctx.jwt_service.verify_access(&old_token).unwrap();
    assert_eq!(old_claims.username, "admin");
    assert_eq!(old_claims.session_generation, 0);

    let resp = app
        .clone()
        .oneshot(json_post_with_token(
            "/api/auth/change-username",
            r#"{"current_password":"OldP@ssword1","new_username":"renamed_admin"}"#,
            &old_token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // The old token still verifies cryptographically (secret unchanged) and
    // its username claim is now stale, but the bumped session_generation makes
    // the auth middleware reject it as an identity credential.
    let stale_claims = ctx.jwt_service.verify_access(&old_token).unwrap();
    assert_eq!(stale_claims.username, "admin");
    assert_eq!(stale_claims.session_generation, 0);
    let resp = app
        .clone()
        .oneshot(get_with_token("/api/auth/user", &old_token))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(body_json(resp).await["code"], "UNAUTHORIZED");

    let (new_token, _) = login(&mut app, "renamed_admin", "OldP@ssword1").await;
    let new_claims = ctx.jwt_service.verify_access(&new_token).unwrap();
    assert_eq!(new_claims.user_id, user_id);
    assert_eq!(new_claims.username, "renamed_admin");
    assert_eq!(new_claims.session_generation, 1);
}

#[tokio::test]
async fn t8b_8_change_username_duplicate_conflict_409() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;
    create_test_user(&ctx, "bobby", "BobP@ssword1").await;
    let (token, user_id) = login(&mut app, "admin", "OldP@ssword1").await;

    let resp = app
        .clone()
        .oneshot(json_post_with_token(
            "/api/auth/change-username",
            r#"{"current_password":"OldP@ssword1","new_username":"bobby"}"#,
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    assert_eq!(body_json(resp).await["code"], "CONFLICT");

    let user = ctx.user_repo.find_by_id(&user_id).await.unwrap().unwrap();
    assert_eq!(user.username.as_deref(), Some("admin"));
    assert_eq!(user.session_generation, 0);

    // Failed rename must not revoke the caller's live session.
    let resp = app.oneshot(get_with_token("/api/auth/user", &token)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn t8b_9_change_username_same_name_is_noop() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;
    let (token, user_id) = login(&mut app, "admin", "OldP@ssword1").await;

    let resp = app
        .clone()
        .oneshot(json_post_with_token(
            "/api/auth/change-username",
            r#"{"current_password":"OldP@ssword1","new_username":"admin"}"#,
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_json(resp).await["data"]["username"], "admin");

    let user = ctx.user_repo.find_by_id(&user_id).await.unwrap().unwrap();
    assert_eq!(user.session_generation, 0);
    // No identity change happened, so the caller stays signed in.
    let resp = app.oneshot(get_with_token("/api/auth/user", &token)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn t8b_10_change_username_hook_on_success_only() {
    let hook_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let calls = hook_calls.clone();
    let hook: Arc<SessionRevokedHook> = Arc::new(move |_user_id: &str| {
        calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    });
    let (mut app, ctx) = test_app_with_options_and_hook(false, None, false, Some(hook)).await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;
    create_test_user(&ctx, "bobby", "BobP@ssword1").await;
    let (token, _) = login(&mut app, "admin", "OldP@ssword1").await;

    // Wrong password: no hook.
    let resp = app
        .clone()
        .oneshot(json_post_with_token(
            "/api/auth/change-username",
            r#"{"current_password":"WrongP@ssword1","new_username":"renamed_admin"}"#,
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(hook_calls.load(std::sync::atomic::Ordering::SeqCst), 0);

    // Duplicate username: no hook.
    let resp = app
        .clone()
        .oneshot(json_post_with_token(
            "/api/auth/change-username",
            r#"{"current_password":"OldP@ssword1","new_username":"bobby"}"#,
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    assert_eq!(hook_calls.load(std::sync::atomic::Ordering::SeqCst), 0);

    // Same name: no identity change, no hook.
    let resp = app
        .clone()
        .oneshot(json_post_with_token(
            "/api/auth/change-username",
            r#"{"current_password":"OldP@ssword1","new_username":"admin"}"#,
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(hook_calls.load(std::sync::atomic::Ordering::SeqCst), 0);

    // Successful rename: hook fires once.
    let resp = app
        .oneshot(json_post_with_token(
            "/api/auth/change-username",
            r#"{"current_password":"OldP@ssword1","new_username":"renamed_admin"}"#,
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(hook_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn t8b_11_change_username_missing_fields_400() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;
    let (token, _) = login(&mut app, "admin", "OldP@ssword1").await;

    let resp = app
        .clone()
        .oneshot(json_post_with_token(
            "/api/auth/change-username",
            r#"{"current_password":"OldP@ssword1"}"#,
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    let resp = app
        .oneshot(json_post_with_token(
            "/api/auth/change-username",
            r#"{"new_username":"renamed_admin"}"#,
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn t8b_12_change_username_trims_whitespace() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;
    let (token, user_id) = login(&mut app, "admin", "OldP@ssword1").await;

    let resp = app
        .oneshot(json_post_with_token(
            "/api/auth/change-username",
            r#"{"current_password":"OldP@ssword1","new_username":"  renamed_admin  "}"#,
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_json(resp).await["data"]["username"], "renamed_admin");

    let user = ctx.user_repo.find_by_id(&user_id).await.unwrap().unwrap();
    assert_eq!(user.username.as_deref(), Some("renamed_admin"));
}

#[tokio::test]
async fn t8b_13_change_username_rejects_non_local_account_403() {
    let (app, _ctx) = test_app_with_options(false, Some("bootstrap-secret")).await;

    let provision = app
        .clone()
        .oneshot(json_put_with_bootstrap_secret(
            "/api/auth/internal/external-users/pro-only",
            r#"{"user_type":"aionpro","username":"Pro Only"}"#,
            "bootstrap-secret",
        ))
        .await
        .unwrap();
    assert_eq!(provision.status(), StatusCode::OK);

    let session = app
        .clone()
        .oneshot(json_post_with_bootstrap_secret(
            "/api/auth/internal/external-sessions",
            r#"{"user_type":"aionpro","external_user_id":"pro-only"}"#,
            "bootstrap-secret",
        ))
        .await
        .unwrap();
    assert_eq!(session.status(), StatusCode::OK);
    let token = extract_session_token(&session).unwrap();

    let resp = app
        .oneshot(json_post_with_token(
            "/api/auth/change-username",
            r#"{"current_password":"whatever","new_username":"renamed_pro"}"#,
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    assert_eq!(body_json(resp).await["code"], "FORBIDDEN");
}

#[tokio::test]
async fn t8b_14_change_username_passwordless_user_401() {
    // The seeded system user starts with an empty password hash; a stale token
    // minted for it must get 401 on the password check, never a 500 from bcrypt.
    let (app, ctx) = test_app().await;
    let token = ctx
        .jwt_service
        .sign_with_session_generation("system_default_user", "admin", 0)
        .unwrap();

    let resp = app
        .oneshot(json_post_with_token(
            "/api/auth/change-username",
            r#"{"current_password":"whatever","new_username":"renamed_admin"}"#,
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(body_json(resp).await["code"], "UNAUTHORIZED");

    let user = ctx.user_repo.find_by_id("system_default_user").await.unwrap().unwrap();
    assert_eq!(user.username.as_deref(), Some("admin"));
}

// ===========================================================================
// T11b. Authenticated QR token generation (POST /api/auth/generate-qr-token)
// ===========================================================================

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[tokio::test]
async fn t11b_1_generate_qr_token_success_and_consumable() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;
    let (token, user_id) = login(&mut app, "admin", "OldP@ssword1").await;

    let resp = app
        .clone()
        .oneshot(json_post_with_token(
            "/api/auth/generate-qr-token",
            r#"{"current_password":"OldP@ssword1"}"#,
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["success"], true);
    let qr = json["data"]["token"].as_str().unwrap().to_owned();
    assert_eq!(qr.len(), 64);
    assert!(qr.chars().all(|c| c.is_ascii_hexdigit()));
    let expires_at_ms = json["data"]["expires_at_ms"].as_i64().unwrap();
    // TTL is 5 minutes from creation.
    let delta = expires_at_ms - now_ms();
    assert!(
        (280_000..=305_000).contains(&delta),
        "expires_at_ms should be ~now + 5min, delta={delta}"
    );
    assert_eq!(ctx.qr_token_store.token_count(), 1);

    // The generated token can be exchanged for a session through the existing
    // /api/auth/qr-login consumer, and the resulting access token works.
    let body = format!(r#"{{"qr_token":"{qr}"}}"#);
    let resp = app
        .clone()
        .oneshot(json_post("/api/auth/qr-login", &body))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["success"], true);
    assert_eq!(json["user"]["id"], user_id);
    assert_eq!(json["user"]["username"], "admin");
    let access = json["token"].as_str().unwrap().to_owned();

    let resp = app
        .clone()
        .oneshot(get_with_token("/api/auth/user", &access))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["user"]["id"], user_id);
    assert_eq!(json["user"]["username"], "admin");

    // One-time: replaying the same QR token is rejected.
    let resp = app.oneshot(json_post("/api/auth/qr-login", &body)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(body_json(resp).await["code"], "UNAUTHORIZED");
}

#[tokio::test]
async fn t11b_2_generate_qr_token_wrong_password_401() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;
    let (token, _) = login(&mut app, "admin", "OldP@ssword1").await;

    let resp = app
        .oneshot(json_post_with_token(
            "/api/auth/generate-qr-token",
            r#"{"current_password":"WrongP@ssword1"}"#,
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(body_json(resp).await["code"], "UNAUTHORIZED");
    assert_eq!(ctx.qr_token_store.token_count(), 0);
}

#[tokio::test]
async fn t11b_3_generate_qr_token_missing_empty_or_oversized_password_400() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;
    let (token, _) = login(&mut app, "admin", "OldP@ssword1").await;

    let long_password = "a".repeat(129);
    let long_body = format!(r#"{{"current_password":"{long_password}"}}"#);
    let cases: [&str; 3] = ["{}", r#"{"current_password":""}"#, long_body.as_str()];
    for body in cases {
        let resp = app
            .clone()
            .oneshot(json_post_with_token("/api/auth/generate-qr-token", body, &token))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "body: {body}");
        assert_eq!(body_json(resp).await["code"], "BAD_REQUEST");
    }
    assert_eq!(ctx.qr_token_store.token_count(), 0);
}

#[tokio::test]
async fn t11b_4_generate_qr_token_unauthenticated_401() {
    let (app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;

    let resp = app
        .oneshot(json_post(
            "/api/auth/generate-qr-token",
            r#"{"current_password":"OldP@ssword1"}"#,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(body_json(resp).await["code"], "UNAUTHORIZED");
    assert_eq!(ctx.qr_token_store.token_count(), 0);
}

#[tokio::test]
async fn t11b_5_generate_qr_token_verifies_current_users_password_only() {
    let (mut app, ctx) = test_app().await;
    create_test_user(&ctx, "admin", "OldP@ssword1").await;
    create_test_user(&ctx, "bobby", "BobP@ssword1").await;
    let (bob_token, bob_id) = login(&mut app, "bobby", "BobP@ssword1").await;

    // Another account's password must not authorize bob's token.
    let resp = app
        .clone()
        .oneshot(json_post_with_token(
            "/api/auth/generate-qr-token",
            r#"{"current_password":"OldP@ssword1"}"#,
            &bob_token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(ctx.qr_token_store.token_count(), 0);

    // Bob's own password succeeds.
    let resp = app
        .clone()
        .oneshot(json_post_with_token(
            "/api/auth/generate-qr-token",
            r#"{"current_password":"BobP@ssword1"}"#,
            &bob_token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    let qr = json["data"]["token"].as_str().unwrap().to_owned();

    // Existing /api/auth/qr-login consumer semantics (unchanged): the QR token
    // is not bound to its generator; scanning it always signs in the primary
    // WebUI user (system_default_user here, not bob).
    let body = format!(r#"{{"qr_token":"{qr}"}}"#);
    let resp = app.oneshot(json_post("/api/auth/qr-login", &body)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_ne!(json["user"]["id"], bob_id);
    assert_eq!(json["user"]["id"], "system_default_user");
}

#[tokio::test]
async fn t11b_6_generate_qr_token_rejects_non_local_account_403() {
    let (app, ctx) = test_app_with_options(false, Some("bootstrap-secret")).await;

    let provision = app
        .clone()
        .oneshot(json_put_with_bootstrap_secret(
            "/api/auth/internal/external-users/pro-qr",
            r#"{"user_type":"aionpro","username":"Pro QR"}"#,
            "bootstrap-secret",
        ))
        .await
        .unwrap();
    assert_eq!(provision.status(), StatusCode::OK);

    let session = app
        .clone()
        .oneshot(json_post_with_bootstrap_secret(
            "/api/auth/internal/external-sessions",
            r#"{"user_type":"aionpro","external_user_id":"pro-qr"}"#,
            "bootstrap-secret",
        ))
        .await
        .unwrap();
    assert_eq!(session.status(), StatusCode::OK);
    let token = extract_session_token(&session).unwrap();

    let resp = app
        .oneshot(json_post_with_token(
            "/api/auth/generate-qr-token",
            r#"{"current_password":"whatever"}"#,
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    assert_eq!(body_json(resp).await["code"], "FORBIDDEN");
    assert_eq!(ctx.qr_token_store.token_count(), 0);
}

#[tokio::test]
async fn t11b_7_generate_qr_token_passwordless_user_401() {
    // Seeded system user has an empty password hash: a token minted for it
    // must get 401 on the password check, never a 500 from bcrypt.
    let (app, ctx) = test_app().await;
    let token = ctx
        .jwt_service
        .sign_with_session_generation("system_default_user", "admin", 0)
        .unwrap();

    let resp = app
        .oneshot(json_post_with_token(
            "/api/auth/generate-qr-token",
            r#"{"current_password":"whatever"}"#,
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(body_json(resp).await["code"], "UNAUTHORIZED");
    assert_eq!(ctx.qr_token_store.token_count(), 0);
}
