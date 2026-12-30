//! HTTP request access-log layer.

use std::time::Instant;

use aionui_common::{ApiErrorLogContext, generate_short_id};
use axum::Router;
use axum::extract::Request;
use axum::middleware::{self, Next};
use axum::response::Response;

const REQUEST_ID_HEADER: &str = "x-request-id";
const MAX_QUERY_KEYS: usize = 16;

pub(super) fn with_access_log(router: Router) -> Router {
    router.layer(middleware::from_fn(access_log))
}

async fn access_log(request: Request, next: Next) -> Response {
    let started = Instant::now();
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let query_keys = query_keys(request.uri().query());
    let request_id = request
        .headers()
        .get(REQUEST_ID_HEADER)
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.trim().is_empty())
        .map(str::to_owned)
        .unwrap_or_else(generate_short_id);

    let response = next.run(request).await;
    let status = response.status().as_u16();
    let latency_ms = started.elapsed().as_millis() as u64;
    let error_context = response.extensions().get::<ApiErrorLogContext>();
    let error_code = error_context.map(|context| context.code).unwrap_or("");
    let error_message = error_context.map(|context| context.message.as_str()).unwrap_or("");

    if status >= 500 {
        tracing::error!(
            request_id = %request_id,
            method = %method,
            path = %path,
            query_keys = %query_keys,
            status,
            latency_ms,
            error_code,
            error_message,
            "http response"
        );
    } else if status >= 400 {
        if is_readiness_probe(method.as_str(), &path, status, error_code) {
            // REQ-068 (C7): expected pre-ready read-only probe — keep the same
            // message/fields as the WARN branch, downgraded to INFO only.
            tracing::info!(
                request_id = %request_id,
                method = %method,
                path = %path,
                query_keys = %query_keys,
                status,
                latency_ms,
                error_code,
                error_message,
                "http response"
            );
        } else {
            tracing::warn!(
                request_id = %request_id,
                method = %method,
                path = %path,
                query_keys = %query_keys,
                status,
                latency_ms,
                error_code,
                error_message,
                "http response"
            );
        }
    } else {
        tracing::info!(
            request_id = %request_id,
            method = %method,
            path = %path,
            query_keys = %query_keys,
            status,
            latency_ms,
            "http response"
        );
    }

    response
}

/// REQ-068 (C7): whether a 4xx response is an expected read-only readiness
/// probe that should be logged at INFO instead of WARN.
///
/// Only an exact `GET` + exact path shape + matching error code triple
/// qualifies; every other 4xx (other methods/paths/codes, 400s, 401/403,
/// trailing slashes, empty ids) stays WARN. 5xx never reaches this function
/// (always ERROR).
///
/// - `404 AGENT_NOT_READY` on `GET /api/conversations/{id}/slash-commands`
/// - `409 TEAM_RUNTIME_NOT_READY | TEAM_MEMBER_RUNTIME_STARTING` on
///   `GET /api/teams/{id}/conversations/{cid}/config-options`
fn is_readiness_probe(method: &str, path: &str, status: u16, error_code: &str) -> bool {
    if method != "GET" {
        return false;
    }
    match status {
        404 if error_code == "AGENT_NOT_READY" => {
            let mut segments = path.split('/');
            matches!(
                (
                    segments.next(),
                    segments.next(),
                    segments.next(),
                    segments.next(),
                    segments.next(),
                    segments.next(),
                ),
                (Some(""), Some("api"), Some("conversations"), Some(id), Some("slash-commands"), None)
                    if !id.is_empty()
            )
        }
        409 if matches!(error_code, "TEAM_RUNTIME_NOT_READY" | "TEAM_MEMBER_RUNTIME_STARTING") => {
            let mut segments = path.split('/');
            matches!(
                (
                    segments.next(),
                    segments.next(),
                    segments.next(),
                    segments.next(),
                    segments.next(),
                    segments.next(),
                    segments.next(),
                    segments.next(),
                ),
                (
                    Some(""),
                    Some("api"),
                    Some("teams"),
                    Some(team_id),
                    Some("conversations"),
                    Some(conv_id),
                    Some("config-options"),
                    None,
                ) if !team_id.is_empty() && !conv_id.is_empty()
            )
        }
        _ => false,
    }
}

fn query_keys(query: Option<&str>) -> String {
    query
        .into_iter()
        .flat_map(|query| query.split('&'))
        .filter_map(|pair| {
            let key = pair.split_once('=').map_or(pair, |(key, _)| key).trim();
            (!key.is_empty()).then_some(key)
        })
        .take(MAX_QUERY_KEYS)
        .collect::<Vec<_>>()
        .join(",")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_keys_omit_values() {
        assert_eq!(
            query_keys(Some("path=/Users/alice/project&token=secret&flag&empty=")),
            "path,token,flag,empty"
        );
    }

    #[test]
    fn readiness_probe_hits_only_exact_method_path_and_code() {
        let hits = [
            // slash-commands readiness probe (404 AGENT_NOT_READY, GET only).
            (
                "GET",
                "/api/conversations/conv-1/slash-commands",
                404,
                "AGENT_NOT_READY",
            ),
            // team config-options readiness probe (409, both starting codes, GET only).
            (
                "GET",
                "/api/teams/team-1/conversations/conv-1/config-options",
                409,
                "TEAM_RUNTIME_NOT_READY",
            ),
            (
                "GET",
                "/api/teams/team-1/conversations/conv-1/config-options",
                409,
                "TEAM_MEMBER_RUNTIME_STARTING",
            ),
        ];
        for (method, path, status, code) in hits {
            assert!(
                is_readiness_probe(method, path, status, code),
                "expected hit for ({method} {path} {status} {code})"
            );
        }

        let misses = [
            // Same paths/codes but wrong HTTP methods: mutations stay WARN.
            (
                "PUT",
                "/api/teams/team-1/conversations/conv-1/config-options",
                409,
                "TEAM_RUNTIME_NOT_READY",
            ),
            (
                "PUT",
                "/api/teams/team-1/conversations/conv-1/config-options",
                409,
                "TEAM_MEMBER_RUNTIME_STARTING",
            ),
            (
                "POST",
                "/api/teams/team-1/conversations/conv-1/config-options",
                409,
                "TEAM_MEMBER_RUNTIME_STARTING",
            ),
            (
                "POST",
                "/api/teams/team-1/conversations/conv-1/config-options",
                409,
                "TEAM_RUNTIME_NOT_READY",
            ),
            (
                "PUT",
                "/api/teams/team-1/conversations/conv-1/config-options/model",
                409,
                "TEAM_MEMBER_RUNTIME_STARTING",
            ),
            (
                "POST",
                "/api/conversations/conv-1/slash-commands",
                404,
                "AGENT_NOT_READY",
            ),
            (
                "PUT",
                "/api/conversations/conv-1/slash-commands",
                404,
                "AGENT_NOT_READY",
            ),
            (
                "DELETE",
                "/api/conversations/conv-1/slash-commands",
                404,
                "AGENT_NOT_READY",
            ),
            // Same code, other path shapes.
            (
                "GET",
                "/api/conversations/conv-1/config-options",
                409,
                "TEAM_RUNTIME_NOT_READY",
            ),
            (
                "GET",
                "/api/teams/team-1/conversations/conv-1/config-options/model",
                409,
                "TEAM_RUNTIME_NOT_READY",
            ),
            (
                "GET",
                "/api/teams/team-1/conversations/conv-1/config-options/model",
                409,
                "TEAM_MEMBER_RUNTIME_STARTING",
            ),
            ("GET", "/api/teams/team-1/other", 409, "TEAM_RUNTIME_NOT_READY"),
            ("GET", "/api/teams/team-1/other", 409, "TEAM_MEMBER_RUNTIME_STARTING"),
            (
                "GET",
                "/api/teams/team-1/conversations/conv-1/config-options",
                409,
                "TEAM_MEMBER_RUNTIME_FAILED",
            ),
            (
                "GET",
                "/api/teams/team-1/conversations/conv-1/config-options",
                409,
                "TEAM_MEMBER_BUSY",
            ),
            (
                "GET",
                "/api/teams/team-1/conversations/conv-1/config-options",
                409,
                "BAD_REQUEST",
            ),
            ("GET", "/api/teams/team-1/conversations/conv-1/config-options", 409, ""),
            // Same path, other status / error code.
            ("GET", "/api/conversations/conv-1/slash-commands", 404, "NOT_FOUND"),
            ("GET", "/api/conversations/conv-1/slash-commands", 404, ""),
            (
                "GET",
                "/api/conversations/conv-1/slash-commands",
                500,
                "AGENT_NOT_READY",
            ),
            (
                "GET",
                "/api/conversations/conv-1/slash-commands",
                200,
                "AGENT_NOT_READY",
            ),
            (
                "GET",
                "/api/teams/team-1/conversations/conv-1/config-options",
                500,
                "TEAM_RUNTIME_NOT_READY",
            ),
            (
                "GET",
                "/api/teams/team-1/conversations/conv-1/config-options",
                200,
                "TEAM_MEMBER_RUNTIME_STARTING",
            ),
            (
                "GET",
                "/api/teams/team-1/conversations/conv-1/config-options",
                400,
                "TEAM_RUNTIME_NOT_READY",
            ),
            // Real 400s observed in production stay WARN.
            ("GET", "/api/channel/settings/wecom", 400, "BAD_REQUEST"),
            ("POST", "/api/fs/metadata", 400, "BAD_REQUEST"),
            ("POST", "/api/fs/image-base64", 400, "BAD_REQUEST"),
            // 401/403 never downgrade.
            (
                "GET",
                "/api/conversations/conv-1/slash-commands",
                401,
                "AGENT_NOT_READY",
            ),
            (
                "GET",
                "/api/conversations/conv-1/slash-commands",
                403,
                "AGENT_NOT_READY",
            ),
            (
                "GET",
                "/api/teams/team-1/conversations/conv-1/config-options",
                403,
                "TEAM_MEMBER_RUNTIME_STARTING",
            ),
            // Path shape edges: trailing slash, empty id, extra segments.
            (
                "GET",
                "/api/conversations/conv-1/slash-commands/",
                404,
                "AGENT_NOT_READY",
            ),
            ("GET", "/api/conversations//slash-commands", 404, "AGENT_NOT_READY"),
            (
                "GET",
                "/api/conversations/conv-1/extra/slash-commands",
                404,
                "AGENT_NOT_READY",
            ),
            ("GET", "/slash-commands", 404, "AGENT_NOT_READY"),
            (
                "GET",
                "/api/teams/team-1/conversations/conv-1/config-options/",
                409,
                "TEAM_RUNTIME_NOT_READY",
            ),
            (
                "GET",
                "/api/teams//conversations/conv-1/config-options",
                409,
                "TEAM_RUNTIME_NOT_READY",
            ),
            (
                "GET",
                "/api/teams/team-1/conversations//config-options",
                409,
                "TEAM_MEMBER_RUNTIME_STARTING",
            ),
            (
                "GET",
                "/api/teams/team-1/conversations/conv-1/extra/config-options",
                409,
                "TEAM_RUNTIME_NOT_READY",
            ),
            (
                "GET",
                "/api/teams/team-1/conversations/conv-1/config-options/extra",
                409,
                "TEAM_RUNTIME_NOT_READY",
            ),
        ];
        for (method, path, status, code) in misses {
            assert!(
                !is_readiness_probe(method, path, status, code),
                "expected miss for ({method} {path} {status} {code})"
            );
        }
    }

    // ─── P5-1733 G2: access-log level wiring + field output (tracing capture) ─

    use std::io::Write;
    use std::sync::{Arc, Mutex};

    use axum::body::Body;
    use axum::extract::Query;
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use axum::routing::{get, put};
    use tower::ServiceExt;
    use tracing_subscriber::fmt;

    #[derive(Clone)]
    struct SharedBuf(Arc<Mutex<Vec<u8>>>);

    impl Write for SharedBuf {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Holds a thread-local TRACE subscriber across the test's awaits. The
    /// `#[tokio::test(flavor = "current_thread")]` future is driven by
    /// `block_on` on the test thread, so the middleware's synchronous trace
    /// events are captured by the thread-local dispatch.
    struct Capture {
        second_dispatch: tracing::Dispatch,
        guard: tracing::subscriber::DefaultGuard,
        buffer: Arc<Mutex<Vec<u8>>>,
    }

    impl Capture {
        fn install() -> Self {
            let buffer = Arc::new(Mutex::new(Vec::<u8>::new()));
            let make_writer = {
                let buffer = Arc::clone(&buffer);
                move || SharedBuf(Arc::clone(&buffer))
            };
            let subscriber = fmt::Subscriber::builder()
                .with_max_level(tracing::Level::TRACE)
                .with_writer(make_writer)
                .with_ansi(false)
                .finish();
            // Keep a Dispatch constructed for the capture duration so the
            // callsite interest cache cannot fast-path our events to `never`
            // (same technique as the existing `capture_logs` helpers).
            let second_dispatch = tracing::Dispatch::new(
                fmt::Subscriber::builder()
                    .with_max_level(tracing::Level::TRACE)
                    .with_writer(std::io::sink)
                    .with_ansi(false)
                    .finish(),
            );
            let guard = tracing::subscriber::set_default(subscriber);
            tracing::callsite::rebuild_interest_cache();
            Self {
                second_dispatch,
                guard,
                buffer,
            }
        }

        fn logs(&self) -> String {
            let _keep_alive = (&self.second_dispatch, &self.guard);
            String::from_utf8(self.buffer.lock().unwrap().clone()).unwrap()
        }
    }

    /// Build a response carrying the same `ApiErrorLogContext` extension the
    /// production `ApiError::into_response` inserts (aionui-app's clippy
    /// config disallows using `ApiError` outside route/middleware code).
    fn error_response(status: StatusCode, code: &'static str, message: &str) -> Response {
        let mut response = (status, message.to_owned()).into_response();
        response.extensions_mut().insert(ApiErrorLogContext {
            code,
            message: message.to_owned(),
        });
        response
    }

    async fn h_agent_not_ready() -> Response {
        error_response(
            StatusCode::NOT_FOUND,
            "AGENT_NOT_READY",
            "No active agent yet; the command catalog is available after the agent initializes",
        )
    }

    async fn h_team_not_ready() -> Response {
        error_response(
            StatusCode::CONFLICT,
            "TEAM_RUNTIME_NOT_READY",
            "Team agent runtime is not ready for conversation: conv-1",
        )
    }

    async fn h_member_starting() -> Response {
        error_response(
            StatusCode::CONFLICT,
            "TEAM_MEMBER_RUNTIME_STARTING",
            "Team member runtime is starting",
        )
    }

    async fn h_team_config(Query(params): Query<std::collections::HashMap<String, String>>) -> Response {
        if params.contains_key("starting") {
            h_member_starting().await
        } else {
            h_team_not_ready().await
        }
    }

    async fn h_bad_request() -> Response {
        error_response(StatusCode::BAD_REQUEST, "BAD_REQUEST", "Invalid platform: wecom")
    }

    async fn h_server_error() -> Response {
        (StatusCode::INTERNAL_SERVER_ERROR, "boom").into_response()
    }

    async fn h_ok() -> Response {
        (StatusCode::OK, "ok").into_response()
    }

    /// Minimal router wrapped in the real production access-log layer (only
    /// the handlers are stubbed).
    fn logged_router() -> Router {
        with_access_log(
            Router::new()
                .route("/api/conversations/{id}/slash-commands", get(h_agent_not_ready))
                .route(
                    "/api/teams/{id}/conversations/{cid}/config-options",
                    get(h_team_config).put(h_member_starting),
                )
                .route(
                    "/api/teams/{id}/conversations/{cid}/config-options/{option}",
                    put(h_member_starting),
                )
                .route("/api/channel/settings/wecom", get(h_bad_request))
                .route("/api/boom", get(h_server_error))
                .route("/api/ok", get(h_ok)),
        )
    }

    fn http_request(method: &str, uri: &str, request_id: &str) -> Request {
        Request::builder()
            .method(method)
            .uri(uri)
            .header(REQUEST_ID_HEADER, request_id)
            .body(Body::empty())
            .unwrap()
    }

    fn response_line<'a>(logs: &'a str, request_id: &str) -> &'a str {
        let needle = format!("request_id={request_id}");
        logs.lines()
            .find(|line| line.contains("http response") && line.contains(&needle))
            .unwrap_or_else(|| panic!("no http response log for {request_id}; logs:\n{logs}"))
    }

    /// Field value in the fmt output may be quoted (plain `&str` field) or
    /// bare (`%` display); accept either.
    fn has_field(line: &str, key: &str, value: &str) -> bool {
        line.contains(&format!("{key}={value}")) || line.contains(&format!("{key}=\"{value}\""))
    }

    #[tokio::test(flavor = "current_thread")]
    async fn access_log_readiness_probes_are_info_with_same_fields() {
        let capture = Capture::install();

        let resp = logged_router()
            .oneshot(http_request(
                "GET",
                "/api/conversations/conv-1/slash-commands?foo=1&token=secret",
                "req-slash",
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        let resp = logged_router()
            .oneshot(http_request(
                "GET",
                "/api/teams/team-1/conversations/conv-1/config-options",
                "req-team",
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CONFLICT);

        let resp = logged_router()
            .oneshot(http_request(
                "GET",
                "/api/teams/team-1/conversations/conv-1/config-options?starting=1",
                "req-starting",
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CONFLICT);

        let logs = capture.logs();
        let slash = response_line(&logs, "req-slash");
        let team = response_line(&logs, "req-team");
        let starting = response_line(&logs, "req-starting");

        for (line, status, code, path) in [
            (
                slash,
                "404",
                "AGENT_NOT_READY",
                "/api/conversations/conv-1/slash-commands",
            ),
            (
                team,
                "409",
                "TEAM_RUNTIME_NOT_READY",
                "/api/teams/team-1/conversations/conv-1/config-options",
            ),
            (
                starting,
                "409",
                "TEAM_MEMBER_RUNTIME_STARTING",
                "/api/teams/team-1/conversations/conv-1/config-options",
            ),
        ] {
            assert!(line.contains("INFO"), "readiness probe must log at INFO: {line}");
            assert!(
                !line.contains("WARN") && !line.contains("ERROR"),
                "readiness probe must not log WARN/ERROR: {line}"
            );
            assert!(line.contains("http response"), "{line}");
            assert!(line.contains("method=GET"), "{line}");
            assert!(has_field(line, "path", path), "{line}");
            assert!(line.contains("query_keys="), "same fields as the WARN branch: {line}");
            assert!(line.contains(&format!("status={status}")), "{line}");
            assert!(line.contains("latency_ms="), "{line}");
            assert!(has_field(line, "error_code", code), "{line}");
            assert!(line.contains("error_message="), "{line}");
        }
        // Query values never reach the log — only key names.
        assert!(slash.contains("query_keys=foo,token"), "{slash}");
        assert!(!slash.contains("secret") && !slash.contains("foo=1"), "{slash}");
        assert!(!logs.contains(" WARN ") && !logs.contains(" ERROR "), "{logs}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn access_log_non_probe_4xx_warn_and_5xx_error_and_200_info() {
        let capture = Capture::install();

        let resp = logged_router()
            .oneshot(http_request(
                "PUT",
                "/api/teams/team-1/conversations/conv-1/config-options/model",
                "req-put",
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CONFLICT);

        let resp = logged_router()
            .oneshot(http_request("GET", "/api/channel/settings/wecom", "req-wecom"))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let resp = logged_router()
            .oneshot(http_request("GET", "/api/boom", "req-boom"))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);

        let resp = logged_router()
            .oneshot(http_request("GET", "/api/ok", "req-ok"))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let logs = capture.logs();

        let put = response_line(&logs, "req-put");
        assert!(put.contains("WARN"), "PUT 409 stays WARN: {put}");
        assert!(put.contains("method=PUT"), "{put}");
        assert!(put.contains("status=409"), "{put}");
        assert!(has_field(put, "error_code", "TEAM_MEMBER_RUNTIME_STARTING"), "{put}");

        let wecom = response_line(&logs, "req-wecom");
        assert!(wecom.contains("WARN"), "real 400 stays WARN: {wecom}");
        assert!(wecom.contains("status=400"), "{wecom}");
        assert!(has_field(wecom, "error_code", "BAD_REQUEST"), "{wecom}");
        assert!(wecom.contains("Invalid platform: wecom"), "{wecom}");

        let boom = response_line(&logs, "req-boom");
        assert!(boom.contains("ERROR"), "5xx stays ERROR: {boom}");
        assert!(boom.contains("status=500"), "{boom}");
        assert!(!boom.contains("WARN"), "{boom}");

        let ok = response_line(&logs, "req-ok");
        assert!(ok.contains("INFO"), "{ok}");
        assert!(ok.contains("status=200"), "{ok}");
        assert!(
            !ok.contains("error_code") && !ok.contains("error_message"),
            "<400 logs carry no error fields: {ok}"
        );
        assert!(!ok.contains("WARN") && !ok.contains("ERROR"), "{ok}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn access_log_generates_request_id_when_header_is_blank() {
        let capture = Capture::install();

        let resp = logged_router()
            .oneshot(http_request("GET", "/api/ok", "   "))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let resp = logged_router()
            .oneshot(http_request("GET", "/api/ok", "fixed-req-1"))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let logs = capture.logs();
        let lines: Vec<&str> = logs.lines().filter(|line| line.contains("http response")).collect();
        assert_eq!(lines.len(), 2, "{logs}");

        // Blank header is ignored → a generated, non-empty request id is logged.
        let generated = lines[0];
        let request_id = generated
            .split_whitespace()
            .find_map(|field| field.strip_prefix("request_id="))
            .unwrap_or_else(|| panic!("request_id field missing: {generated}"));
        assert!(
            !request_id.is_empty() && request_id != "\"\"" && request_id != "   ",
            "blank header must fall back to a generated id: {generated}"
        );

        // Explicit header value is echoed verbatim.
        assert!(lines[1].contains("request_id=fixed-req-1"), "{}", lines[1]);
    }
}
