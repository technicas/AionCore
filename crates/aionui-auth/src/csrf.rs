#![allow(clippy::disallowed_types)]

use std::fmt::Write as _;
use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{HeaderValue, Method, header};
use axum::middleware::Next;
use axum::response::Response;

use aionui_common::ApiError;
use aionui_common::constants::{CSRF_COOKIE_NAME, CSRF_HEADER_NAME};

use crate::cookie::CookieConfig;
use crate::extract::extract_cookie_value;

/// CSRF protection middleware using the Double Submit Cookie pattern.
///
/// Behavior:
/// - Safe methods (GET, HEAD, OPTIONS) bypass validation.
/// - Exempt paths (`/login`, `/api/auth/qr-login`, Bootstrap-secret internal auth) bypass validation.
/// - All other requests must include an `x-csrf-token` header whose value
///   matches the `aionui-csrf-token` cookie.
/// - Sets the CSRF cookie on responses if the client does not have one.
pub async fn csrf_middleware(
    State(cookie_config): State<Arc<CookieConfig>>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let method = request.method().clone();
    let path = request.uri().path().to_owned();

    // Extract CSRF cookie before consuming the request
    let csrf_cookie = extract_cookie_value(request.headers(), CSRF_COOKIE_NAME);

    // Validate CSRF for state-changing requests
    let needs_validation = matches!(method, Method::POST | Method::PUT | Method::DELETE | Method::PATCH);
    // Requests on the runtime-token channel are exempt: CSRF defends against
    // cookie-bearing cross-site requests, while the helper CLI authenticates
    // via an explicit custom header (never ambient cookies) that browsers
    // cannot attach cross-site without a CORS preflight. The token itself is
    // still fully validated by the auth middleware behind this layer.
    let is_runtime_token_request = request.headers().contains_key(crate::middleware::RUNTIME_TOKEN_HEADER);
    // agy's PreToolUse callback. A local `aioncore antigravity-hook` process
    // posts here for every tool the agent wants to run; it has no user session
    // and no CSRF token to present. The route is already deliberately outside
    // `auth_middleware` for that reason, and the handler authenticates it with a
    // per-conversation token instead (`x-aionui-hook-token`) — but the CSRF
    // layer is global, so it rejected what auth had been told to let through.
    //
    // Exempting it is safe on CSRF's own terms: this layer stops a browser
    // attaching AMBIENT COOKIES to a cross-site request, and the endpoint reads
    // no cookie. A forged call still has to carry a token minted per
    // conversation and held in memory.
    //
    // Without this, every agy tool call is answered 403 CSRF_INVALID and the
    // hook reads that as "no answer" and denies (measured 2026-08-14: 9/9 then
    // 12/12 calls rejected across two live runs).
    let is_antigravity_hook = path.starts_with("/internal/antigravity-hook/");
    let is_exempt = path == "/login"
        || path == "/api/auth/qr-login"
        || path == "/api/webui/reset-password"
        || path.starts_with("/api/auth/internal/external-users/")
        || path.starts_with("/api/auth/internal/external-sessions")
        || is_antigravity_hook
        || is_runtime_token_request;

    if needs_validation && !is_exempt {
        let header_token = request
            .headers()
            .get(CSRF_HEADER_NAME)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_owned());

        match (&csrf_cookie, header_token) {
            (Some(cookie), Some(ref hdr)) if !cookie.is_empty() && cookie == hdr => {
                // Valid: cookie and header match
            }
            _ => {
                return Err(ApiError::CsrfInvalid("CSRF token validation failed".into()));
            }
        }
    }

    let mut response = next.run(request).await;

    // Set CSRF cookie if the client doesn't have one
    if csrf_cookie.is_none() {
        let token = generate_csrf_token();
        let cookie_str = cookie_config.build_csrf_cookie(&token);
        if let Ok(value) = HeaderValue::from_str(&cookie_str) {
            response.headers_mut().append(header::SET_COOKIE, value);
        }
    }

    Ok(response)
}

/// Environment variable holding the comma-separated explicit CORS/Origin
/// allowlist for non-local deployments (BUG-145 R1).
pub const CORS_ORIGINS_ENV: &str = "AIONUI_CORS_ORIGINS";

/// Parse the explicit origin allowlist from `AIONUI_CORS_ORIGINS`
/// (comma-separated, trimmed, trailing slash normalized away).
pub fn parse_allowed_origins(raw: Option<&str>) -> Vec<String> {
    raw.unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|origin| !origin.is_empty())
        .map(|origin| origin.trim_end_matches('/').to_owned())
        .collect()
}

/// Shared state for the Origin/Host guard middleware (BUG-145 R1).
#[derive(Clone)]
pub struct OriginCheckState {
    pub allowed_origins: Arc<Vec<String>>,
    /// `true` for the dedicated WebSocket route (validate every request
    /// carrying an Origin); `false` for the HTTP router (validate state-changing
    /// methods and WebSocket upgrade requests, like CSRF).
    pub check_all_methods: bool,
}

/// Reject cross-origin state-changing requests (and WS upgrades) using the
/// `Origin`/`Host` headers. Missing `Origin` is allowed (CLI/Node clients);
/// `Origin: null` is rejected; an origin matching the explicit allowlist or
/// whose authority equals `Host` is allowed.
pub async fn origin_check_middleware(
    State(state): State<OriginCheckState>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let method = request.method();
    let is_state_changing = matches!(*method, Method::POST | Method::PUT | Method::DELETE | Method::PATCH);
    // WebSocket upgrades are GET requests, so they need their own trigger even
    // when `check_all_methods` is false (`/api/stt/stream` lives on the main
    // router, which only checks state-changing methods by default).
    let is_ws_upgrade = is_websocket_upgrade(request.headers());
    if (state.check_all_methods || is_state_changing || is_ws_upgrade)
        && !origin_allowed(request.headers(), &state.allowed_origins)
    {
        return Err(ApiError::CsrfInvalid("Cross-origin request rejected".into()));
    }
    Ok(next.run(request).await)
}

fn is_websocket_upgrade(headers: &axum::http::HeaderMap) -> bool {
    headers
        .get(header::UPGRADE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("websocket"))
        })
}

/// Whether a request's `Origin` header (if any) is acceptable.
pub fn origin_allowed(headers: &axum::http::HeaderMap, allowed_origins: &[String]) -> bool {
    let Some(origin) = headers.get(axum::http::header::ORIGIN) else {
        return true;
    };
    let Ok(origin) = origin.to_str() else {
        return false;
    };
    let origin = origin.trim();
    if origin.is_empty() || origin.eq_ignore_ascii_case("null") {
        return false;
    }
    if allowed_origins
        .iter()
        .any(|allowed| allowed.eq_ignore_ascii_case(origin.trim_end_matches('/')))
    {
        return true;
    }
    let Some(host) = headers
        .get(axum::http::header::HOST)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    let authority = origin
        .strip_prefix("http://")
        .or_else(|| origin.strip_prefix("https://"))
        .unwrap_or(origin)
        .trim_end_matches('/');
    authority.eq_ignore_ascii_case(host.trim())
}

/// Generate a cryptographically random 32-byte CSRF token as a hex string.
fn generate_csrf_token() -> String {
    let mut buf = [0u8; 32];
    getrandom::getrandom(&mut buf).expect("OS entropy source unavailable");
    let mut hex = String::with_capacity(64);
    for byte in buf {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn csrf_token_is_64_hex_chars() {
        let token = generate_csrf_token();
        assert_eq!(token.len(), 64);
        assert!(token.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn csrf_tokens_are_unique() {
        let t1 = generate_csrf_token();
        let t2 = generate_csrf_token();
        assert_ne!(t1, t2);
    }

    #[test]
    fn allowed_origins_parse_trims_and_skips_empty_entries() {
        assert_eq!(
            parse_allowed_origins(Some(" https://a.example , ,http://b.example:3000/ ")),
            vec!["https://a.example".to_owned(), "http://b.example:3000".to_owned()]
        );
        assert!(parse_allowed_origins(None).is_empty());
        assert!(parse_allowed_origins(Some(" , ")).is_empty());
    }

    #[test]
    fn origin_allowed_requires_same_host_or_explicit_allowlist() {
        let mut headers = axum::http::HeaderMap::new();
        assert!(origin_allowed(&headers, &[]), "missing Origin is allowed");

        headers.insert(header::HOST, HeaderValue::from_static("example.test:25808"));
        headers.insert(header::ORIGIN, HeaderValue::from_static("http://example.test:25808"));
        assert!(origin_allowed(&headers, &[]));

        headers.insert(header::ORIGIN, HeaderValue::from_static("https://example.test:25808"));
        assert!(
            origin_allowed(&headers, &[]),
            "scheme is invisible behind TLS proxies; authority match is enough"
        );

        headers.insert(header::ORIGIN, HeaderValue::from_static("http://evil.test:25808"));
        assert!(!origin_allowed(&headers, &[]));
        assert!(origin_allowed(&headers, &["http://evil.test:25808".to_owned()]));

        headers.insert(header::ORIGIN, HeaderValue::from_static("null"));
        assert!(!origin_allowed(&headers, &[]));

        headers.remove(header::HOST);
        headers.insert(header::ORIGIN, HeaderValue::from_static("http://example.test"));
        assert!(!origin_allowed(&headers, &[]), "missing Host rejects Origin");
    }
}
