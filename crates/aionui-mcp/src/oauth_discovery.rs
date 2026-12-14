//! OAuth endpoint discovery and dynamic client registration for MCP servers.
//!
//! Implements the discovery chain the MCP authorization spec requires:
//!
//! 1. RFC 9728 protected-resource metadata to locate the authorization server
//! 2. RFC 8414 / OIDC authorization-server metadata for the endpoints
//! 3. RFC 7591 dynamic client registration when the server advertises it
//!
//! The well-known probe order matters: RFC 8414 inserts `.well-known/...`
//! between the origin and the resource path (`/sse` -> `/.well-known/x/sse`),
//! which is *not* the same as appending it to the full URL. Appending to the
//! full path is what many public MCP servers reject, so both spellings are
//! tried, origin-relative first.
//!
//! Security boundaries (BUG-129 follow-up): discovery is driven by remote
//! metadata, so every URL we contact is restricted to `http`/`https`.
//! Cross-host targets (PRM `authorization_servers`, discovered endpoints,
//! registration endpoint) must be `https` and resolve only to public
//! addresses; same-host targets stay allowed so local `http://localhost/...`
//! development servers keep working. Requests do not follow redirects, are
//! time-bounded, and response bodies are size-capped. See `validate_endpoint_url`.

use std::net::IpAddr;
use std::time::Duration;

use serde::Deserialize;
use url::Url;

use crate::error::McpError;

/// Timeout applied to every discovery/registration HTTP request.
const DISCOVERY_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
/// Connect timeout for the hardened discovery client.
const DISCOVERY_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
/// Upper bound for metadata / PRM / registration response bodies.
const MAX_DISCOVERY_BODY_BYTES: usize = 256 * 1024;
/// Cap on RFC 9728 `authorization_servers` entries we will probe.
const MAX_AUTHORIZATION_SERVERS: usize = 5;
/// Bound for cross-host DNS resolution checks.
const DNS_CHECK_TIMEOUT: Duration = Duration::from_secs(2);

/// OAuth Authorization Server Metadata (RFC 8414) — subset of fields we need.
#[derive(Debug, Clone, Deserialize)]
pub struct OAuthServerMetadata {
    pub authorization_endpoint: String,
    pub token_endpoint: String,
    /// RFC 7591 dynamic client registration endpoint, when supported.
    #[serde(default)]
    pub registration_endpoint: Option<String>,
}

/// OAuth Protected Resource Metadata (RFC 9728) — subset of fields we need.
#[derive(Debug, Deserialize)]
struct ProtectedResourceMetadata {
    #[serde(default)]
    authorization_servers: Vec<String>,
}

/// Credentials for the OAuth client used against one MCP server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientCredentials {
    pub client_id: String,
    pub client_secret: Option<String>,
}

/// Successful RFC 7591 registration response — subset of fields we need.
#[derive(Debug, Deserialize)]
struct RegistrationResponse {
    client_id: String,
    #[serde(default)]
    client_secret: Option<String>,
}

/// Build the candidate well-known URLs for a metadata document, in probe order.
///
/// For `https://host/sse` and suffix `oauth-authorization-server` this yields:
///
/// 1. `https://host/.well-known/oauth-authorization-server/sse` (RFC 8414)
/// 2. `https://host/.well-known/oauth-authorization-server` (path-less form)
/// 3. `https://host/sse/.well-known/oauth-authorization-server` (legacy)
///
/// Returns an empty vec when `server_url` cannot be parsed as a URL or is not
/// an `http`/`https` URL.
pub fn well_known_candidates(server_url: &str, suffix: &str) -> Vec<String> {
    let Ok(url) = Url::parse(server_url) else {
        return Vec::new();
    };
    if !is_http_scheme(&url) {
        return Vec::new();
    }
    let Some(origin) = url_origin(&url) else {
        return Vec::new();
    };

    let path = url.path().trim_end_matches('/');
    let mut candidates = Vec::new();

    if !path.is_empty() {
        candidates.push(format!("{origin}/.well-known/{suffix}{path}"));
    }
    candidates.push(format!("{origin}/.well-known/{suffix}"));
    if !path.is_empty() {
        let legacy = format!("{origin}{path}/.well-known/{suffix}");
        if !candidates.contains(&legacy) {
            candidates.push(legacy);
        }
    }

    candidates
}

fn is_http_scheme(url: &Url) -> bool {
    matches!(url.scheme(), "http" | "https")
}

/// Serialize a URL's origin as `scheme://host[:port]`.
///
/// Only `http`/`https` URLs reach this helper; `Url::origin()` is exact for
/// those special schemes (including IPv6 brackets and non-default ports).
fn url_origin(url: &Url) -> Option<String> {
    if !is_http_scheme(url) {
        return None;
    }
    url.host_str()?;
    Some(url.origin().ascii_serialization())
}

fn normalized_host(url: &Url) -> Option<String> {
    url.host_str()
        .map(|host| host.trim_matches(['[', ']']).to_ascii_lowercase())
}

fn is_blocked_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let octets = v4.octets();
            v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_broadcast()
                || v4.is_unspecified()
                || v4.is_multicast()
                || v4.is_documentation()
                || octets[0] == 0
                || (octets[0] == 100 && (64..=127).contains(&octets[1]))
        }
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return is_blocked_ip(IpAddr::V4(mapped));
            }
            let segments = v6.segments();
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || (segments[0] & 0xfe00) == 0xfc00
                || (segments[0] & 0xffc0) == 0xfe80
                || (segments[0] & 0xffc0) == 0xfec0
                || (segments[0] == 0x2001 && segments[1] == 0x0db8)
        }
    }
}

/// Validate a URL that discovery/registration wants to contact.
///
/// Rules:
/// - only `http`/`https` schemes;
/// - targets on the same host as the configured MCP `server_url` are allowed
///   (so local `http://localhost:3000/mcp` development works);
/// - cross-host targets must use `https` and must not be a loopback, private,
///   link-local, unspecified, multicast, broadcast or documentation address
///   (literal IPs and DNS resolutions are both checked).
async fn validate_endpoint_url(raw: &str, server_url: &str) -> Result<(), String> {
    let url = Url::parse(raw).map_err(|e| format!("invalid URL: {e}"))?;
    if !is_http_scheme(&url) {
        return Err("only http and https URLs are allowed".to_owned());
    }
    let host = normalized_host(&url).ok_or_else(|| "URL has no host".to_owned())?;
    let configured_host = Url::parse(server_url).ok().and_then(|u| normalized_host(&u));
    if configured_host.as_deref() == Some(host.as_str()) {
        return Ok(());
    }
    if url.scheme() != "https" {
        return Err("cross-host discovery targets must use https".to_owned());
    }
    validate_public_destination(&url, &host).await
}

async fn validate_public_destination(url: &Url, host: &str) -> Result<(), String> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return if is_blocked_ip(ip) {
            Err("target host is not a public address".to_owned())
        } else {
            Ok(())
        };
    }
    let host_no_dot = host.trim_end_matches('.');
    if host_no_dot == "localhost" || host_no_dot.ends_with(".localhost") || host_no_dot.ends_with(".local") {
        return Err("target host resolves to a local address".to_owned());
    }
    let port = url.port_or_known_default().unwrap_or(443);
    let lookup = tokio::time::timeout(DNS_CHECK_TIMEOUT, tokio::net::lookup_host((host_no_dot, port)))
        .await
        .map_err(|_| "DNS lookup timed out".to_owned())?
        .map_err(|e| format!("DNS lookup failed: {e}"))?;
    let mut saw_address = false;
    for address in lookup {
        saw_address = true;
        if is_blocked_ip(address.ip()) {
            return Err("target host resolves to a non-public address".to_owned());
        }
    }
    if !saw_address {
        return Err("target host did not resolve".to_owned());
    }
    Ok(())
}

async fn metadata_endpoints_allowed(metadata: &OAuthServerMetadata, server_url: &str) -> bool {
    if validate_endpoint_url(&metadata.authorization_endpoint, server_url)
        .await
        .is_err()
    {
        return false;
    }
    if validate_endpoint_url(&metadata.token_endpoint, server_url)
        .await
        .is_err()
    {
        return false;
    }
    if let Some(registration_endpoint) = metadata.registration_endpoint.as_deref()
        && validate_endpoint_url(registration_endpoint, server_url).await.is_err()
    {
        return false;
    }
    true
}

/// HTTP client builder shared by production discovery and tests.
///
/// Redirects are disabled (a 3xx must not bounce the probe to another host),
/// and requests are time-bounded. Proxy settings are left to reqwest's default
/// environment handling so users behind a proxy keep working.
pub(crate) fn discovery_client_builder() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(DISCOVERY_REQUEST_TIMEOUT)
        .connect_timeout(DISCOVERY_CONNECT_TIMEOUT)
}

pub(crate) fn hardened_http_client() -> Result<reqwest::Client, McpError> {
    discovery_client_builder()
        .build()
        .map_err(|e| McpError::OAuthDiscovery(format!("Failed to build discovery HTTP client: {e}")))
}

/// Discovery and registration over a shared HTTP client.
pub struct OAuthDiscovery<'a> {
    http_client: &'a reqwest::Client,
}

impl<'a> OAuthDiscovery<'a> {
    pub fn new(http_client: &'a reqwest::Client) -> Self {
        Self { http_client }
    }

    /// Discover the authorization server metadata for an MCP server URL.
    ///
    /// Follows the RFC 9728 pointer when present, then probes RFC 8414 and
    /// OIDC well-known locations. Returns the first document that parses and
    /// passes URL safety validation.
    pub async fn discover(&self, server_url: &str) -> Result<OAuthServerMetadata, McpError> {
        let parsed = Url::parse(server_url)
            .map_err(|e| McpError::OAuthDiscovery(format!("Invalid server URL '{server_url}': {e}")))?;
        if !is_http_scheme(&parsed) {
            return Err(McpError::OAuthDiscovery(format!(
                "Invalid server URL '{server_url}': only http and https URLs are supported for OAuth discovery"
            )));
        }
        if parsed.host_str().is_none() {
            return Err(McpError::OAuthDiscovery(format!(
                "Invalid server URL '{server_url}': missing host"
            )));
        }

        // RFC 9728: the resource may name its authorization server(s).
        let mut issuers: Vec<String> = Vec::new();
        for candidate in well_known_candidates(server_url, "oauth-protected-resource") {
            if let Some(resource) = self.fetch::<ProtectedResourceMetadata>(&candidate).await {
                for issuer in resource.authorization_servers {
                    let issuer = issuer.trim().to_owned();
                    if issuer.is_empty() || issuers.len() >= MAX_AUTHORIZATION_SERVERS {
                        continue;
                    }
                    if validate_endpoint_url(&issuer, server_url).await.is_err() {
                        continue;
                    }
                    if !issuers.iter().any(|existing| existing.eq_ignore_ascii_case(&issuer)) {
                        issuers.push(issuer);
                    }
                }
                break;
            }
        }

        // Probe the advertised issuers first, then the resource URL itself.
        let mut probe_bases: Vec<String> = issuers;
        if !probe_bases.iter().any(|base| base == server_url) {
            probe_bases.push(server_url.to_string());
        }

        for base in &probe_bases {
            for suffix in ["oauth-authorization-server", "openid-configuration"] {
                for candidate in well_known_candidates(base, suffix) {
                    if let Some(metadata) = self.fetch::<OAuthServerMetadata>(&candidate).await
                        && metadata_endpoints_allowed(&metadata, server_url).await
                    {
                        return Ok(metadata);
                    }
                }
            }
        }

        Err(McpError::OAuthDiscovery(format!(
            "Could not discover OAuth endpoints for '{server_url}'. \
             The server did not publish RFC 8414 authorization-server metadata, \
             OpenID configuration, or RFC 9728 protected-resource metadata at any \
             well-known location."
        )))
    }

    /// Register a public OAuth client via RFC 7591 dynamic client registration.
    pub async fn register_client(
        &self,
        server_url: &str,
        registration_endpoint: &str,
        redirect_uri: &str,
    ) -> Result<ClientCredentials, McpError> {
        validate_endpoint_url(registration_endpoint, server_url)
            .await
            .map_err(|reason| {
                McpError::OAuthDiscovery(format!("Client registration endpoint is not allowed: {reason}"))
            })?;

        let body = serde_json::json!({
            "client_name": "AionUi",
            "redirect_uris": [redirect_uri],
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
            "token_endpoint_auth_method": "none",
        });

        let response = tokio::time::timeout(
            DISCOVERY_REQUEST_TIMEOUT,
            self.http_client.post(registration_endpoint).json(&body).send(),
        )
        .await
        .map_err(|_| McpError::OAuthDiscovery("Client registration request timed out".to_owned()))?
        .map_err(|e| McpError::OAuthDiscovery(format!("Client registration request failed: {e}")))?;

        let status = response.status();
        if !status.is_success() {
            return Err(McpError::OAuthDiscovery(format!(
                "Client registration returned {status}"
            )));
        }

        let bytes = tokio::time::timeout(
            DISCOVERY_REQUEST_TIMEOUT,
            read_body_limited(response, MAX_DISCOVERY_BODY_BYTES),
        )
        .await
        .map_err(|_| McpError::OAuthDiscovery("Client registration response timed out".to_owned()))?
        .map_err(|reason| McpError::OAuthDiscovery(format!("Client registration response rejected: {reason}")))?;

        let registered: RegistrationResponse = serde_json::from_slice(&bytes)
            .map_err(|e| McpError::OAuthDiscovery(format!("Failed to parse client registration response: {e}")))?;
        if registered.client_id.trim().is_empty() {
            return Err(McpError::OAuthDiscovery(
                "Client registration response did not include a client_id".to_owned(),
            ));
        }

        Ok(ClientCredentials {
            client_id: registered.client_id,
            client_secret: registered.client_secret,
        })
    }

    /// GET and deserialize a metadata document, returning `None` on any failure.
    async fn fetch<T: serde::de::DeserializeOwned>(&self, url: &str) -> Option<T> {
        let response = tokio::time::timeout(DISCOVERY_REQUEST_TIMEOUT, self.http_client.get(url).send())
            .await
            .ok()?
            .ok()?;
        if !response.status().is_success() {
            return None;
        }
        if response
            .content_length()
            .is_some_and(|length| length > MAX_DISCOVERY_BODY_BYTES as u64)
        {
            return None;
        }
        let bytes = tokio::time::timeout(
            DISCOVERY_REQUEST_TIMEOUT,
            read_body_limited(response, MAX_DISCOVERY_BODY_BYTES),
        )
        .await
        .ok()?
        .ok()?;
        serde_json::from_slice(&bytes).ok()
    }
}

async fn read_body_limited(mut response: reqwest::Response, limit: usize) -> Result<Vec<u8>, &'static str> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| "failed to read response body")? {
        if body.len().saturating_add(chunk.len()) > limit {
            return Err("response body exceeds size limit");
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use axum::Router;
    use axum::body::{Body, Bytes};
    use axum::extract::State;
    use axum::http::{HeaderName, HeaderValue, Method, StatusCode, Uri};
    use axum::response::{IntoResponse, Response};

    use super::discovery_client_builder;

    #[derive(Clone)]
    struct MockResponse {
        status: StatusCode,
        headers: Vec<(String, String)>,
        body: String,
    }

    #[derive(Default)]
    pub(crate) struct MockState {
        routes: Mutex<HashMap<(String, String), MockResponse>>,
        requests: Mutex<Vec<(String, String, String)>>,
    }

    impl MockState {
        pub(crate) fn new() -> Arc<Self> {
            Arc::new(Self::default())
        }

        pub(crate) fn route(&self, method: &str, path: &str, status: u16, body: &str) {
            self.route_with_headers(method, path, status, body, &[]);
        }

        pub(crate) fn route_with_headers(
            &self,
            method: &str,
            path: &str,
            status: u16,
            body: &str,
            headers: &[(&str, &str)],
        ) {
            self.routes.lock().unwrap().insert(
                (method.to_owned(), path.to_owned()),
                MockResponse {
                    status: StatusCode::from_u16(status).unwrap(),
                    headers: headers
                        .iter()
                        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                        .collect(),
                    body: body.to_owned(),
                },
            );
        }

        pub(crate) fn requests(&self) -> Vec<(String, String, String)> {
            self.requests.lock().unwrap().clone()
        }

        pub(crate) fn request_count(&self, method: &str, path: &str) -> usize {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .filter(|(m, p, _)| m == method && p == path)
                .count()
        }
    }

    async fn handle(State(state): State<Arc<MockState>>, method: Method, uri: Uri, body: Bytes) -> impl IntoResponse {
        let method = method.as_str().to_owned();
        let path = uri.path().to_owned();
        state.requests.lock().unwrap().push((
            method.clone(),
            path.clone(),
            String::from_utf8_lossy(&body).into_owned(),
        ));
        let response = state.routes.lock().unwrap().get(&(method, path)).cloned();
        match response {
            Some(response) => {
                let mut out = Response::new(Body::from(response.body));
                *out.status_mut() = response.status;
                for (name, value) in response.headers {
                    if let Ok(name) = HeaderName::from_bytes(name.as_bytes())
                        && let Ok(value) = HeaderValue::from_str(&value)
                    {
                        out.headers_mut().insert(name, value);
                    }
                }
                out
            }
            None => StatusCode::NOT_FOUND.into_response(),
        }
    }

    pub(crate) async fn spawn_mock_server(state: Arc<MockState>) -> String {
        let app = Router::new().fallback(handle).with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://127.0.0.1:{}", addr.port())
    }

    pub(crate) fn no_proxy_client() -> reqwest::Client {
        discovery_client_builder().no_proxy().build().unwrap()
    }

    pub(crate) fn metadata_json(base: &str) -> String {
        format!(r#"{{"authorization_endpoint":"{base}/authorize","token_endpoint":"{base}/token"}}"#)
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{MockState, metadata_json, no_proxy_client, spawn_mock_server};
    use super::*;

    #[test]
    fn candidates_put_origin_relative_path_suffix_first() {
        let candidates = well_known_candidates("https://mcp.monday.com/sse", "oauth-authorization-server");
        assert_eq!(
            candidates,
            vec![
                "https://mcp.monday.com/.well-known/oauth-authorization-server/sse",
                "https://mcp.monday.com/.well-known/oauth-authorization-server",
                "https://mcp.monday.com/sse/.well-known/oauth-authorization-server",
            ]
        );
    }

    /// Regression guard for the reported bug: the legacy "append to full path"
    /// spelling must not be the only thing we try, because public MCP servers
    /// answer 401 there.
    #[test]
    fn candidates_are_not_only_the_legacy_appended_form() {
        let legacy = "https://mcp.monday.com/sse/.well-known/oauth-authorization-server";
        let candidates = well_known_candidates("https://mcp.monday.com/sse", "oauth-authorization-server");
        assert!(candidates.len() > 1);
        assert_ne!(candidates[0], legacy);
        assert!(candidates.contains(&legacy.to_string()));
    }

    #[test]
    fn candidates_for_root_url_have_no_duplicate_path_forms() {
        let candidates = well_known_candidates("https://example.com/", "openid-configuration");
        assert_eq!(candidates, vec!["https://example.com/.well-known/openid-configuration"]);
    }

    #[test]
    fn candidates_preserve_non_default_port() {
        let candidates = well_known_candidates("http://127.0.0.1:8931/mcp", "oauth-authorization-server");
        assert_eq!(
            candidates[0],
            "http://127.0.0.1:8931/.well-known/oauth-authorization-server/mcp"
        );
    }

    #[test]
    fn candidates_for_nested_path() {
        let candidates = well_known_candidates("https://example.com/api/v1/mcp", "oauth-protected-resource");
        assert_eq!(
            candidates[0],
            "https://example.com/.well-known/oauth-protected-resource/api/v1/mcp"
        );
    }

    #[test]
    fn candidates_empty_for_unparseable_url() {
        assert!(well_known_candidates("not a url", "oauth-authorization-server").is_empty());
    }

    #[test]
    fn candidates_reject_non_http_schemes() {
        assert!(well_known_candidates("ftp://example.com/mcp", "oauth-authorization-server").is_empty());
        assert!(well_known_candidates("file:///etc/passwd", "oauth-authorization-server").is_empty());
    }

    #[test]
    fn candidates_drop_query_and_fragment() {
        let candidates = well_known_candidates(
            "https://example.com/mcp?token=secret#frag",
            "oauth-authorization-server",
        );
        assert_eq!(
            candidates,
            vec![
                "https://example.com/.well-known/oauth-authorization-server/mcp",
                "https://example.com/.well-known/oauth-authorization-server",
                "https://example.com/mcp/.well-known/oauth-authorization-server",
            ]
        );
        assert!(candidates.iter().all(|c| !c.contains("secret") && !c.contains("frag")));
    }

    #[test]
    fn metadata_parses_without_registration_endpoint() {
        let metadata: OAuthServerMetadata = serde_json::from_str(
            r#"{"authorization_endpoint":"https://a.example/auth","token_endpoint":"https://a.example/token"}"#,
        )
        .unwrap();
        assert_eq!(metadata.registration_endpoint, None);
    }

    #[test]
    fn metadata_parses_with_registration_endpoint_and_extra_fields() {
        let metadata: OAuthServerMetadata = serde_json::from_str(
            r#"{"issuer":"https://a.example","authorization_endpoint":"https://a.example/auth",
                "token_endpoint":"https://a.example/token",
                "registration_endpoint":"https://a.example/register"}"#,
        )
        .unwrap();
        assert_eq!(
            metadata.registration_endpoint.as_deref(),
            Some("https://a.example/register")
        );
    }

    #[tokio::test]
    async fn endpoint_policy_allows_same_host_and_public_https_targets() {
        assert!(
            validate_endpoint_url("http://127.0.0.1:9000/mcp", "http://127.0.0.1:8931/mcp")
                .await
                .is_ok(),
            "same-host http is allowed for local development"
        );
        assert!(
            validate_endpoint_url("https://8.8.8.8/.well-known/x", "https://mcp.example.com/mcp")
                .await
                .is_ok(),
            "cross-host public https literal is allowed"
        );
    }

    #[tokio::test]
    async fn endpoint_policy_rejects_unsafe_targets() {
        let configured = "https://mcp.example.com/mcp";
        let unsafe_urls = [
            "http://8.8.8.8/x",
            "ftp://8.8.8.8/x",
            "file:///etc/passwd",
            "https://localhost/x",
            "https://foo.localhost/x",
            "https://127.0.0.1/x",
            "https://10.0.0.5/x",
            "https://192.168.1.10/x",
            "https://172.16.0.1/x",
            "https://169.254.169.254/latest/meta-data",
            "https://[::1]/x",
            "https://[fc00::1]/x",
            "https://[fe80::1]/x",
            "https://[::ffff:127.0.0.1]/x",
            "not a url",
        ];
        for url in unsafe_urls {
            assert!(
                validate_endpoint_url(url, configured).await.is_err(),
                "unsafe endpoint must be rejected: {url}"
            );
        }
        assert!(
            validate_endpoint_url("http://8.8.8.8/x", "http://mcp.example.com/mcp")
                .await
                .is_err(),
            "cross-host http must be rejected even relative to an http server"
        );
    }

    #[tokio::test]
    async fn discovery_falls_back_to_origin_root_metadata_for_path_server() {
        let state = MockState::new();
        let base = spawn_mock_server(state.clone()).await;
        state.route(
            "GET",
            "/.well-known/oauth-authorization-server",
            200,
            &metadata_json(&base),
        );
        let server_url = format!("{base}/mcp");
        let metadata = OAuthDiscovery::new(&no_proxy_client())
            .discover(&server_url)
            .await
            .expect("origin-root metadata must be discovered");
        assert_eq!(metadata.authorization_endpoint, format!("{base}/authorize"));

        let paths: Vec<_> = state
            .requests()
            .into_iter()
            .filter(|(method, path, _)| method == "GET" && path.contains("oauth-authorization-server"))
            .map(|(_, path, _)| path)
            .collect();
        assert_eq!(
            paths,
            vec![
                "/.well-known/oauth-authorization-server/mcp".to_owned(),
                "/.well-known/oauth-authorization-server".to_owned(),
            ],
            "RFC 8414 path-inserted candidate is tried before the origin root"
        );
    }

    #[tokio::test]
    async fn discovery_accepts_path_inserted_metadata() {
        let state = MockState::new();
        let base = spawn_mock_server(state.clone()).await;
        state.route(
            "GET",
            "/.well-known/oauth-authorization-server/mcp",
            200,
            &metadata_json(&base),
        );
        let metadata = OAuthDiscovery::new(&no_proxy_client())
            .discover(&format!("{base}/mcp"))
            .await
            .expect("path-inserted metadata must be discovered");
        assert_eq!(metadata.token_endpoint, format!("{base}/token"));
        assert_eq!(state.request_count("GET", "/.well-known/oauth-authorization-server"), 0);
    }

    #[tokio::test]
    async fn discovery_falls_back_to_openid_configuration() {
        let state = MockState::new();
        let base = spawn_mock_server(state.clone()).await;
        state.route("GET", "/.well-known/openid-configuration", 200, &metadata_json(&base));
        let metadata = OAuthDiscovery::new(&no_proxy_client())
            .discover(&format!("{base}/mcp"))
            .await
            .expect("OIDC metadata must be discovered");
        assert_eq!(metadata.authorization_endpoint, format!("{base}/authorize"));
        assert!(state.request_count("GET", "/.well-known/openid-configuration") >= 1);
    }

    #[tokio::test]
    async fn discovery_reports_oauth_discovery_error_when_all_candidates_fail() {
        let state = MockState::new();
        let base = spawn_mock_server(state.clone()).await;
        let error = OAuthDiscovery::new(&no_proxy_client())
            .discover(&format!("{base}/mcp"))
            .await
            .expect_err("all 404 candidates must fail discovery");
        assert!(matches!(error, McpError::OAuthDiscovery(_)), "got {error:?}");
        assert!(error.to_string().contains("Could not discover OAuth endpoints"));
    }

    #[tokio::test]
    async fn discovery_follows_protected_resource_metadata_to_another_port() {
        let as_state = MockState::new();
        let as_base = spawn_mock_server(as_state.clone()).await;
        as_state.route(
            "GET",
            "/.well-known/oauth-authorization-server",
            200,
            &metadata_json(&as_base),
        );

        let resource_state = MockState::new();
        let resource_base = spawn_mock_server(resource_state.clone()).await;
        resource_state.route(
            "GET",
            "/.well-known/oauth-protected-resource/mcp",
            200,
            &format!(r#"{{"authorization_servers":["{as_base}"]}}"#),
        );

        let metadata = OAuthDiscovery::new(&no_proxy_client())
            .discover(&format!("{resource_base}/mcp"))
            .await
            .expect("PRM authorization_servers must drive AS discovery");
        assert_eq!(metadata.authorization_endpoint, format!("{as_base}/authorize"));
        assert!(as_state.request_count("GET", "/.well-known/oauth-authorization-server") >= 1);
    }

    #[tokio::test]
    async fn discovery_rejects_cross_host_http_authorization_server_from_prm() {
        let as_state = MockState::new();
        let as_base = spawn_mock_server(as_state.clone()).await;
        as_state.route(
            "GET",
            "/.well-known/oauth-authorization-server",
            200,
            &metadata_json(&as_base),
        );
        let as_port = Url::parse(&as_base).unwrap().port().unwrap();

        let resource_state = MockState::new();
        let resource_base = spawn_mock_server(resource_state.clone()).await;
        resource_state.route(
            "GET",
            "/.well-known/oauth-protected-resource/mcp",
            200,
            &format!(r#"{{"authorization_servers":["http://localhost:{as_port}"]}}"#),
        );

        let error = OAuthDiscovery::new(&no_proxy_client())
            .discover(&format!("{resource_base}/mcp"))
            .await
            .expect_err("cross-host http issuer must be rejected");
        assert!(matches!(error, McpError::OAuthDiscovery(_)));
        assert!(
            as_state.requests().is_empty(),
            "rejected issuer must never receive a request"
        );
    }

    #[tokio::test]
    async fn discovery_does_not_follow_redirects() {
        let redirect_target = MockState::new();
        let target_base = spawn_mock_server(redirect_target.clone()).await;
        redirect_target.route("GET", "/meta", 200, &metadata_json(&target_base));

        let state = MockState::new();
        let base = spawn_mock_server(state.clone()).await;
        state.route_with_headers(
            "GET",
            "/.well-known/oauth-authorization-server",
            302,
            "",
            &[("location", &format!("{target_base}/meta"))],
        );

        let client = no_proxy_client();
        let discovery = OAuthDiscovery::new(&client);
        let error = discovery
            .discover(&base)
            .await
            .expect_err("a redirect must not be followed during discovery");
        assert!(matches!(error, McpError::OAuthDiscovery(_)));
        assert!(
            redirect_target.requests().is_empty(),
            "redirect target must never be contacted"
        );
    }

    #[tokio::test]
    async fn discovery_rejects_oversized_metadata_body() {
        let state = MockState::new();
        let base = spawn_mock_server(state.clone()).await;
        let padding = "x".repeat(MAX_DISCOVERY_BODY_BYTES + 1024);
        let big = format!(
            r#"{{"authorization_endpoint":"{base}/authorize","token_endpoint":"{base}/token","padding":"{padding}"}}"#
        );
        state.route("GET", "/.well-known/oauth-authorization-server", 200, &big);

        let error = OAuthDiscovery::new(&no_proxy_client())
            .discover(&base)
            .await
            .expect_err("oversized metadata must be rejected");
        assert!(matches!(error, McpError::OAuthDiscovery(_)));
    }

    #[tokio::test]
    async fn discovery_rejects_invalid_server_urls_without_network() {
        let client = no_proxy_client();
        for raw in ["not a url", "ftp://example.com/mcp", "file:///etc/passwd"] {
            let error = OAuthDiscovery::new(&client)
                .discover(raw)
                .await
                .expect_err("invalid server URL must fail");
            assert!(matches!(error, McpError::OAuthDiscovery(_)), "{raw}: {error:?}");
        }
    }

    #[tokio::test]
    async fn discovery_skips_metadata_with_unsafe_endpoints() {
        let state = MockState::new();
        let base = spawn_mock_server(state.clone()).await;
        state.route(
            "GET",
            "/.well-known/oauth-authorization-server",
            200,
            r#"{"authorization_endpoint":"http://169.254.169.254/latest","token_endpoint":"https://169.254.169.254/token"}"#,
        );
        let error = OAuthDiscovery::new(&no_proxy_client())
            .discover(&base)
            .await
            .expect_err("unsafe metadata endpoints must be rejected");
        assert!(matches!(error, McpError::OAuthDiscovery(_)));
    }
}
