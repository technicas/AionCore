//! Local graceful-shutdown endpoint for the desktop host (P5-1646 / P1.2).
//!
//! AionUi's `stop()` cannot deliver a graceful signal to a console child on
//! Windows (`taskkill /PID /T` without `/F` does not terminate it, and the
//! launcher force-kills after 5s), so the desktop host instead asks aioncore
//! over loopback HTTP to begin the SAME graceful shutdown the OS-signal path
//! uses: drain -> close the database pool -> record the clean-shutdown marker
//! -> exit.
//!
//! Security:
//! - The route is mounted ONLY when the launcher passed a non-empty per-launch
//!   `AIONCORE_SHUTDOWN_TOKEN` environment variable. An old launcher that does
//!   not pass it gets no route at all (404) and keeps its force-kill fallback.
//! - Only loopback peers are accepted (`403` otherwise).
//! - The request must carry the matching `x-aioncore-shutdown-token` header
//!   (constant-time compare, `401` otherwise).
//! - The path is `/internal/shutdown` — deliberately NOT under `/api/*`, which
//!   the desktop static server proxies to the backend for browser sessions.
//! - Deliberately NOT behind `auth_middleware`: local mode has no user session
//!   and this route's own token is the credential.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio::sync::Notify;

/// Environment variable carrying the per-launch shutdown token (minted by the
/// desktop launcher for every spawn).
pub const SHUTDOWN_TOKEN_ENV: &str = "AIONCORE_SHUTDOWN_TOKEN";
/// Header that must carry the same token on the shutdown request.
pub const SHUTDOWN_TOKEN_HEADER: &str = "x-aioncore-shutdown-token";
/// Loopback-only graceful-shutdown endpoint path. Non-`/api` on purpose (the
/// desktop static server proxies `/api/*` from browser sessions).
pub const SHUTDOWN_PATH: &str = "/internal/shutdown";

#[derive(Clone)]
pub struct LocalShutdownRouterState {
    /// Per-launch token from the launch environment; the route is only
    /// mounted when this is non-empty.
    pub token: Arc<str>,
    /// Fires the server's graceful-shutdown sequence.
    pub notify: Arc<Notify>,
}

/// The token the launcher handed us (`AIONCORE_SHUTDOWN_TOKEN`), or `None`
/// when absent/empty — in which case the route is not mounted at all.
pub fn local_shutdown_token_from_env() -> Option<Arc<str>> {
    std::env::var(SHUTDOWN_TOKEN_ENV)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
        .map(Arc::<str>::from)
}

pub fn local_shutdown_routes(state: LocalShutdownRouterState) -> Router {
    Router::new()
        .route(SHUTDOWN_PATH, post(handle_local_shutdown))
        .with_state(state)
}

/// Why a local shutdown request was refused (kept plain so this file stays
/// free of HTTP-boundary error types; the handler serializes it as JSON).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ShutdownRejection {
    status: StatusCode,
    code: &'static str,
    message: &'static str,
}

/// Loopback + token guard, kept pure so tests can exercise it without HTTP.
fn authorize_local_shutdown(peer: SocketAddr, headers: &HeaderMap, expected: &str) -> Result<(), ShutdownRejection> {
    if !peer.ip().is_loopback() {
        return Err(ShutdownRejection {
            status: StatusCode::FORBIDDEN,
            code: "LOCAL_SHUTDOWN_LOOPBACK_REQUIRED",
            message: "Local shutdown is only accepted from the loopback interface.",
        });
    }
    let Some(actual) = headers
        .get(SHUTDOWN_TOKEN_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Err(ShutdownRejection {
            status: StatusCode::UNAUTHORIZED,
            code: "SHUTDOWN_TOKEN_REQUIRED",
            message: "Shutdown token required.",
        });
    };
    if constant_time_eq(actual.as_bytes(), expected.as_bytes()) {
        Ok(())
    } else {
        Err(ShutdownRejection {
            status: StatusCode::UNAUTHORIZED,
            code: "INVALID_SHUTDOWN_TOKEN",
            message: "Invalid shutdown token.",
        })
    }
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let max_len = left.len().max(right.len());
    let mut diff = left.len() ^ right.len();
    for idx in 0..max_len {
        let l = left.get(idx).copied().unwrap_or(0);
        let r = right.get(idx).copied().unwrap_or(0);
        diff |= usize::from(l ^ r);
    }
    diff == 0
}

async fn handle_local_shutdown(
    State(state): State<LocalShutdownRouterState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> (StatusCode, Json<Value>) {
    if let Err(rejection) = authorize_local_shutdown(peer, &headers, &state.token) {
        tracing::warn!(
            peer = %peer,
            path = SHUTDOWN_PATH,
            code = rejection.code,
            "local shutdown request rejected"
        );
        return (
            rejection.status,
            Json(json!({ "code": rejection.code, "message": rejection.message })),
        );
    }
    state.notify.notify_one();
    tracing::info!(
        peer = %peer,
        path = SHUTDOWN_PATH,
        "local shutdown requested over HTTP; starting graceful shutdown"
    );
    (StatusCode::ACCEPTED, Json(json!({ "status": "shutting_down" })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    fn loopback() -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], 50_000))
    }

    fn headers_with_token(token: Option<&str>) -> HeaderMap {
        let mut headers = HeaderMap::new();
        if let Some(token) = token {
            headers.insert(SHUTDOWN_TOKEN_HEADER, token.parse().unwrap());
        }
        headers
    }

    #[test]
    fn authorize_accepts_loopback_with_matching_token() {
        let guard = authorize_local_shutdown(loopback(), &headers_with_token(Some("tok-123")), "tok-123");
        assert!(guard.is_ok());
    }

    #[test]
    fn authorize_rejects_non_loopback_peer_with_403() {
        let remote = SocketAddr::from(([192, 168, 1, 20], 50_000));
        let err = authorize_local_shutdown(remote, &headers_with_token(Some("tok-123")), "tok-123").unwrap_err();
        assert_eq!(err.status, StatusCode::FORBIDDEN);
        assert_eq!(err.code, "LOCAL_SHUTDOWN_LOOPBACK_REQUIRED");
    }

    #[test]
    fn authorize_rejects_missing_token_with_401() {
        let err = authorize_local_shutdown(loopback(), &headers_with_token(None), "tok-123").unwrap_err();
        assert_eq!(err.status, StatusCode::UNAUTHORIZED);
        assert_eq!(err.code, "SHUTDOWN_TOKEN_REQUIRED");
    }

    #[test]
    fn authorize_rejects_wrong_token_with_401() {
        let err = authorize_local_shutdown(loopback(), &headers_with_token(Some("wrong")), "tok-123").unwrap_err();
        assert_eq!(err.status, StatusCode::UNAUTHORIZED);
        assert_eq!(err.code, "INVALID_SHUTDOWN_TOKEN");
    }

    #[test]
    fn constant_time_eq_matches_equal_and_differs_otherwise() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"abcd"));
        assert!(!constant_time_eq(b"", b"x"));
    }

    #[tokio::test]
    async fn post_internal_shutdown_returns_202_and_fires_notify() {
        let notify = Arc::new(Notify::new());
        let app = local_shutdown_routes(LocalShutdownRouterState {
            token: Arc::from("tok-123"),
            notify: notify.clone(),
        });
        let mut request = Request::builder()
            .method("POST")
            .uri(SHUTDOWN_PATH)
            .header(SHUTDOWN_TOKEN_HEADER, "tok-123")
            .body(Body::empty())
            .unwrap();
        request.extensions_mut().insert(ConnectInfo(loopback()));
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        tokio::time::timeout(std::time::Duration::from_secs(1), notify.notified())
            .await
            .expect("authorized request must fire the shutdown notify");
    }

    #[tokio::test]
    async fn post_internal_shutdown_without_token_returns_401_and_does_not_fire_notify() {
        let notify = Arc::new(Notify::new());
        let app = local_shutdown_routes(LocalShutdownRouterState {
            token: Arc::from("tok-123"),
            notify: notify.clone(),
        });
        let mut request = Request::builder()
            .method("POST")
            .uri(SHUTDOWN_PATH)
            .body(Body::empty())
            .unwrap();
        request.extensions_mut().insert(ConnectInfo(loopback()));
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), notify.notified())
                .await
                .is_err(),
            "an unauthorized request must not trigger shutdown"
        );
    }
}
