use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use url::Url;

use crate::error::ExtensionError;

/// HTTP fetch configuration shared by market source refresh and URL import.
#[derive(Debug, Clone)]
pub struct FetcherConfig {
    pub connect_timeout: Duration,
    pub total_timeout: Duration,
    pub markdown_timeout: Duration,
    pub zip_limit_bytes: u64,
    pub markdown_limit_bytes: u64,
    pub max_redirects: usize,
    /// Test-only escape hatch: allows loopback targets and plain http.
    /// Production construction always sets this to `false`.
    pub allow_loopback: bool,
}

impl Default for FetcherConfig {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(10),
            total_timeout: Duration::from_secs(60),
            markdown_timeout: Duration::from_secs(20),
            zip_limit_bytes: 20 * 1024 * 1024,
            markdown_limit_bytes: 2 * 1024 * 1024,
            max_redirects: 3,
            allow_loopback: false,
        }
    }
}

#[derive(Debug)]
pub enum FetchedBody {
    NotModified,
    Ok {
        bytes: Vec<u8>,
        etag: Option<String>,
        content_type: Option<String>,
        final_url: String,
    },
}

fn is_test_loopback_host(host: &str) -> bool {
    let normalized = host.trim_matches(|c| c == '[' || c == ']').to_ascii_lowercase();
    matches!(normalized.as_str(), "127.0.0.1" | "localhost" | "::1")
}

fn is_forbidden_ipv4(ip: std::net::Ipv4Addr) -> bool {
    let octets = ip.octets();
    if ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_unspecified()
        || ip.is_broadcast()
        || ip.is_multicast()
        || ip.is_documentation()
    {
        return true;
    }
    let (a, b, _c, _d) = (octets[0], octets[1], octets[2], octets[3]);
    // 0.0.0.0/8, 100.64.0.0/10 (CGNAT), 198.18.0.0/15 (benchmarking),
    // 192.0.0.0/24 (IETF protocol assignments), 240.0.0.0/4 (reserved).
    a == 0
        || (a == 100 && (64..=127).contains(&b))
        || (a == 198 && (b == 18 || b == 19))
        || (a == 192 && b == 0 && octets[2] == 0)
        || a >= 240
}

fn is_forbidden_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_forbidden_ipv4(v4),
        IpAddr::V6(v6) => {
            if v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || v6.is_unique_local()
                || v6.is_unicast_link_local()
            {
                return true;
            }
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return is_forbidden_ipv4(mapped);
            }
            false
        }
    }
}

fn reject_forbidden_hostname(host: &str) -> Result<(), ExtensionError> {
    let lower = host.trim_matches(|c| c == '[' || c == ']').to_ascii_lowercase();
    let forbidden_suffixes = [".localhost", ".local", ".internal", ".home.arpa"];
    if lower == "localhost" || forbidden_suffixes.iter().any(|suffix| lower.ends_with(suffix)) || !lower.contains('.') {
        return Err(ExtensionError::SkillImportUrlForbiddenTarget(host.to_owned()));
    }
    Ok(())
}

/// Parse a URL and enforce the shared URL-shape rules: https only, no
/// embedded credentials, default port (443) only, non-empty host.
pub fn parse_and_validate_url(raw: &str, allow_loopback: bool) -> Result<Url, ExtensionError> {
    let url = Url::parse(raw.trim()).map_err(|err| ExtensionError::SkillImportUrlInvalid(err.to_string()))?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err(ExtensionError::SkillImportUrlInvalid(
            "URL must not contain credentials".to_owned(),
        ));
    }
    let host = url
        .host_str()
        .filter(|host| !host.is_empty())
        .ok_or_else(|| ExtensionError::SkillImportUrlInvalid("missing host".to_owned()))?;
    let loopback_test = allow_loopback && is_test_loopback_host(host);
    if let Some(port) = url.port()
        && port != 443
        && !loopback_test
    {
        return Err(ExtensionError::SkillImportUrlInvalid(format!(
            "port {port} is not allowed"
        )));
    }
    if url.scheme() != "https" && !(loopback_test && url.scheme() == "http") {
        return Err(ExtensionError::SkillImportUrlInvalid(format!(
            "scheme '{}' is not allowed",
            url.scheme()
        )));
    }
    if !loopback_test {
        if let Ok(ip) = host.trim_matches(|c| c == '[' || c == ']').parse::<IpAddr>() {
            if is_forbidden_ip(ip) {
                return Err(ExtensionError::SkillImportUrlForbiddenTarget(host.to_owned()));
            }
        } else {
            reject_forbidden_hostname(host)?;
        }
    }
    Ok(url)
}

/// Validate every DNS-resolved address for `host`; any forbidden address
/// rejects the whole host.
pub(crate) fn validate_resolved_addresses(
    host: &str,
    addresses: &[SocketAddr],
    allow_loopback: bool,
) -> Result<(), ExtensionError> {
    if allow_loopback && is_test_loopback_host(host) {
        return Ok(());
    }
    for address in addresses {
        if is_forbidden_ip(address.ip()) {
            return Err(ExtensionError::SkillImportUrlForbiddenTarget(host.to_owned()));
        }
    }
    Ok(())
}

async fn resolve_and_pin_async(
    host: &str,
    allow_loopback: bool,
) -> Result<Option<(String, SocketAddr)>, ExtensionError> {
    let bare_host = host.trim_matches(|c| c == '[' || c == ']');
    if bare_host.parse::<IpAddr>().is_ok() {
        return Ok(None);
    }
    let resolved = tokio::net::lookup_host((host, 443u16))
        .await
        .map_err(|err| ExtensionError::SkillImportUrlFetchFailed(format!("DNS lookup failed: {err}")))?;
    let addresses: Vec<SocketAddr> = resolved.collect();
    if addresses.is_empty() {
        return Err(ExtensionError::SkillImportUrlFetchFailed(
            "DNS lookup returned no addresses".to_owned(),
        ));
    }
    validate_resolved_addresses(host, &addresses, allow_loopback)?;
    Ok(Some((host.to_owned(), addresses[0])))
}

fn build_client(cfg: &FetcherConfig, pin: Option<(String, SocketAddr)>) -> Result<reqwest::Client, ExtensionError> {
    let mut builder = reqwest::Client::builder()
        .connect_timeout(cfg.connect_timeout)
        .redirect(reqwest::redirect::Policy::none());
    if let Some((domain, address)) = pin {
        builder = builder.resolve(&domain, address);
    }
    builder
        .build()
        .map_err(|err| ExtensionError::SkillImportUrlFetchFailed(err.to_string()))
}

/// Download a URL with SSRF checks, per-hop redirect validation, DNS pinning
/// and a streaming size cap.
pub async fn fetch_url(
    raw_url: &str,
    if_none_match: Option<&str>,
    cfg: &FetcherConfig,
    timeout: Duration,
    limit_bytes: u64,
) -> Result<FetchedBody, ExtensionError> {
    let fetch_future = fetch_url_inner(raw_url, if_none_match, cfg, limit_bytes);
    match tokio::time::timeout(timeout, fetch_future).await {
        Ok(result) => result,
        Err(_) => Err(ExtensionError::SkillImportUrlTimeout(format!(
            "download exceeded {timeout:?}"
        ))),
    }
}

async fn fetch_url_inner(
    raw_url: &str,
    if_none_match: Option<&str>,
    cfg: &FetcherConfig,
    limit_bytes: u64,
) -> Result<FetchedBody, ExtensionError> {
    let mut current = parse_and_validate_url(raw_url, cfg.allow_loopback)?;
    let mut redirects = 0usize;
    let user_agent = format!("aionui/{}", env!("CARGO_PKG_VERSION"));

    loop {
        let host = current
            .host_str()
            .ok_or_else(|| ExtensionError::SkillImportUrlInvalid("missing host".to_owned()))?
            .to_owned();
        let pin = resolve_and_pin_async(&host, cfg.allow_loopback).await?;
        let client = build_client(cfg, pin)?;

        let mut request = client
            .get(current.clone())
            .header(reqwest::header::USER_AGENT, &user_agent);
        if redirects == 0
            && let Some(etag) = if_none_match
        {
            request = request.header(reqwest::header::IF_NONE_MATCH, etag);
        }

        let response = request.send().await.map_err(|err| {
            if err.is_timeout() {
                ExtensionError::SkillImportUrlTimeout(err.to_string())
            } else {
                ExtensionError::SkillImportUrlFetchFailed(err.to_string())
            }
        })?;

        let status = response.status();
        if status == reqwest::StatusCode::NOT_MODIFIED {
            return Ok(FetchedBody::NotModified);
        }
        if status.is_redirection() {
            let location = response
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|value| value.to_str().ok())
                .ok_or_else(|| ExtensionError::SkillImportUrlFetchFailed("redirect without Location".to_owned()))?;
            redirects += 1;
            if redirects > cfg.max_redirects {
                return Err(ExtensionError::SkillImportUrlFetchFailed(format!(
                    "too many redirects (limit {})",
                    cfg.max_redirects
                )));
            }
            let next = current
                .join(location)
                .map_err(|err| ExtensionError::SkillImportUrlFetchFailed(format!("invalid redirect: {err}")))?;
            // Re-validate every hop (scheme, port, host rules); the next
            // loop iteration resolves and pins the new host again.
            parse_and_validate_url(next.as_str(), cfg.allow_loopback)?;
            current = next;
            continue;
        }
        if !status.is_success() {
            return Err(ExtensionError::SkillImportUrlFetchFailed(format!(
                "HTTP status {status}"
            )));
        }

        if let Some(declared) = response
            .headers()
            .get(reqwest::header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
            && declared > limit_bytes
        {
            return Err(ExtensionError::SkillImportUrlTooLarge {
                limit_bytes,
                actual_bytes: Some(declared),
            });
        }

        let etag = response
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);

        let mut response = response;
        let mut bytes: Vec<u8> = Vec::new();
        loop {
            let chunk = response.chunk().await.map_err(|err| {
                if err.is_timeout() {
                    ExtensionError::SkillImportUrlTimeout(err.to_string())
                } else {
                    ExtensionError::SkillImportUrlFetchFailed(err.to_string())
                }
            })?;
            let Some(chunk) = chunk else {
                break;
            };
            if bytes.len().saturating_add(chunk.len()) as u64 > limit_bytes {
                return Err(ExtensionError::SkillImportUrlTooLarge {
                    limit_bytes,
                    actual_bytes: Some((bytes.len() + chunk.len()) as u64),
                });
            }
            bytes.extend_from_slice(&chunk);
        }

        return Ok(FetchedBody::Ok {
            bytes,
            etag,
            content_type,
            final_url: current.to_string(),
        });
    }
}

/// Plan for `POST /api/skills/import-url`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportUrlPlan {
    /// Canonical source recorded in provenance (repo root URL or raw URL).
    pub canonical_source_url: String,
    pub fetch_url: String,
    pub source_ref: Option<String>,
    pub is_github_repo: bool,
    pub markdown_hint: bool,
}

fn validate_github_segment(segment: &str) -> bool {
    !segment.is_empty()
        && segment.len() <= 100
        && !segment.contains("..")
        && segment
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
}

fn validate_github_ref(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 100
        && !value.contains("..")
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | '/'))
}

/// Classify a URL for import: GitHub repo (rewritten to codeload zip),
/// single SKILL.md candidate, or generic https URL.
pub fn plan_import_url(raw: &str, allow_loopback: bool) -> Result<ImportUrlPlan, ExtensionError> {
    let url = parse_and_validate_url(raw, allow_loopback)?;
    let host = url.host_str().unwrap_or("").to_ascii_lowercase();
    let trimmed_host = host.trim_start_matches("www.");
    if trimmed_host == "github.com" {
        let segments: Vec<&str> = url
            .path_segments()
            .map(|segments| segments.filter(|segment| !segment.is_empty()).collect())
            .unwrap_or_default();
        if segments.len() < 2 {
            return Err(ExtensionError::SkillImportUrlUnsupported(
                "GitHub URL must include owner and repo".to_owned(),
            ));
        }
        let owner = segments[0];
        if !validate_github_segment(owner) {
            return Err(ExtensionError::SkillImportUrlUnsupported(format!(
                "invalid GitHub owner: {owner}"
            )));
        }
        let repo_raw = segments[1];
        let repo = repo_raw.strip_suffix(".git").unwrap_or(repo_raw);
        if !validate_github_segment(repo) {
            return Err(ExtensionError::SkillImportUrlUnsupported(format!(
                "invalid GitHub repo: {repo_raw}"
            )));
        }
        let reference = match segments.len() {
            2 => None,
            4 if segments[2] == "tree" => {
                let reference = segments[3];
                if !validate_github_ref(reference) {
                    return Err(ExtensionError::SkillImportUrlUnsupported(format!(
                        "invalid GitHub ref: {reference}"
                    )));
                }
                Some(reference.to_owned())
            }
            _ => {
                return Err(ExtensionError::SkillImportUrlUnsupported(
                    "unsupported GitHub URL path".to_owned(),
                ));
            }
        };
        let reference_text = reference.clone().unwrap_or_else(|| "HEAD".to_owned());
        let fetch_url = format!("https://codeload.github.com/{owner}/{repo}/zip/{reference_text}");
        let canonical_source_url = format!("https://github.com/{owner}/{repo}");
        return Ok(ImportUrlPlan {
            canonical_source_url,
            fetch_url,
            source_ref: Some(format!("ref:{owner}/{repo}@{reference_text}")),
            is_github_repo: true,
            markdown_hint: false,
        });
    }

    let path_lower = url.path().to_ascii_lowercase();
    let markdown_hint = path_lower.ends_with(".md") || path_lower.ends_with("/skill.md");
    Ok(ImportUrlPlan {
        canonical_source_url: url.to_string(),
        fetch_url: url.to_string(),
        source_ref: None,
        is_github_repo: false,
        markdown_hint,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_non_https_and_malformed_urls() {
        for bad in [
            "http://example.com/skill.zip",
            "file:///etc/passwd",
            "ftp://example.com/x.zip",
            "data:text/plain,hello",
            "not a url",
            "https://user:pass@example.com/x.zip",
            "https://example.com:8443/x.zip",
        ] {
            let err = parse_and_validate_url(bad, false).unwrap_err();
            assert!(
                matches!(err, ExtensionError::SkillImportUrlInvalid(_)),
                "{bad}: got {err:?}"
            );
        }
    }

    #[test]
    fn rejects_private_and_loopback_targets() {
        for bad in [
            "https://127.0.0.1/x.zip",
            "https://localhost/x.zip",
            "https://10.0.0.1/x.zip",
            "https://172.16.0.1/x.zip",
            "https://192.168.1.1/x.zip",
            "https://169.254.1.1/x.zip",
            "https://100.64.0.1/x.zip",
            "https://0.0.0.0/x.zip",
            "https://[::1]/x.zip",
            "https://[::ffff:127.0.0.1]/x.zip",
            "https://foo.local/x.zip",
            "https://service.internal/x.zip",
            "https://intranet/x.zip",
            "https://example.localhost/x.zip",
        ] {
            let err = parse_and_validate_url(bad, false).unwrap_err();
            assert!(
                matches!(err, ExtensionError::SkillImportUrlForbiddenTarget(_)),
                "{bad}: got {err:?}"
            );
        }
    }

    #[test]
    fn github_urls_are_rewritten_to_codeload() {
        let plan = plan_import_url("https://github.com/owner/repo", false).unwrap();
        assert_eq!(plan.fetch_url, "https://codeload.github.com/owner/repo/zip/HEAD");
        assert_eq!(plan.canonical_source_url, "https://github.com/owner/repo");
        assert_eq!(plan.source_ref.as_deref(), Some("ref:owner/repo@HEAD"));
        assert!(plan.is_github_repo);

        let plan = plan_import_url("https://github.com/owner/repo.git", false).unwrap();
        assert_eq!(plan.fetch_url, "https://codeload.github.com/owner/repo/zip/HEAD");

        let plan = plan_import_url("https://github.com/owner/repo/tree/v1.2.3", false).unwrap();
        assert_eq!(plan.fetch_url, "https://codeload.github.com/owner/repo/zip/v1.2.3");
        assert_eq!(plan.source_ref.as_deref(), Some("ref:owner/repo@v1.2.3"));
    }

    #[test]
    fn dns_resolved_private_addresses_are_rejected() {
        let private: &[&str] = &[
            "127.0.0.1:443",
            "10.1.2.3:443",
            "172.20.0.1:443",
            "192.168.0.10:443",
            "169.254.169.254:443",
            "[::1]:443",
            "[::ffff:127.0.0.1]:443",
            "[fc00::1]:443",
            "[fe80::1]:443",
        ];
        for address in private {
            let parsed: SocketAddr = address.parse().unwrap();
            let err = validate_resolved_addresses("example.com", &[parsed], false).unwrap_err();
            assert!(
                matches!(err, ExtensionError::SkillImportUrlForbiddenTarget(_)),
                "{address}: got {err:?}"
            );
        }
        let allowed: SocketAddr = "93.184.216.34:443".parse().unwrap();
        assert!(validate_resolved_addresses("example.com", &[allowed], false).is_ok());
    }

    #[test]
    fn non_github_markdown_urls_are_hinted() {
        let plan = plan_import_url("https://raw.example.com/x/SKILL.md", false).unwrap();
        assert!(plan.markdown_hint);
        assert!(!plan.is_github_repo);
        assert_eq!(plan.canonical_source_url, "https://raw.example.com/x/SKILL.md");
        assert_eq!(plan.source_ref, None);

        let plan = plan_import_url("https://example.com/pkg.zip", false).unwrap();
        assert!(!plan.markdown_hint);
    }

    #[test]
    fn github_other_paths_are_unsupported() {
        for bad in [
            "https://github.com/owner/repo/blob/main/SKILL.md",
            "https://github.com/owner/repo/issues",
            "https://github.com/owner/repo/tree",
            "https://github.com/owner/../evil",
            "https://github.com/owner/repo/tree/a/../../b",
        ] {
            let err = plan_import_url(bad, false).unwrap_err();
            assert!(
                matches!(err, ExtensionError::SkillImportUrlUnsupported(_)),
                "{bad}: got {err:?}"
            );
        }
    }
}
