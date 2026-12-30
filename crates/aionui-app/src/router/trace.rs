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
}
