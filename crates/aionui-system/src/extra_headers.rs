//! Outgoing-request helpers for provider-level custom HTTP headers (BUG-094).
//!
//! The API boundary (`ProviderService`, model-fetch / protocol-detect request
//! validation) rejects malformed or reserved entries; this module turns a
//! stored/provider-supplied map into reqwest headers defensively (skipping
//! anything unusable with a warn that names the header, never its value).

use std::collections::BTreeMap;

use aionui_common::extra_headers::{
    decrypt_extra_headers, is_valid_extra_header, trim_extra_headers, validate_extra_headers,
};
use tracing::warn;

use crate::error::SystemError;

/// Validate an optional request `extra_headers` map (raw value ASCII check;
/// names/values trimmed for emptiness/length).
pub(crate) fn validate_optional_extra_headers(headers: &Option<BTreeMap<String, String>>) -> Result<(), SystemError> {
    let Some(headers) = headers else {
        return Ok(());
    };
    validate_extra_headers(headers).map_err(SystemError::BadRequest)
}

/// Trim an optional request map and drop an empty map (no headers configured).
pub(crate) fn normalize_optional_extra_headers(
    headers: &Option<BTreeMap<String, String>>,
) -> Option<BTreeMap<String, String>> {
    headers
        .as_ref()
        .map(trim_extra_headers)
        .filter(|headers| !headers.is_empty())
}

/// Decode a provider row's `extra_headers_encrypted` column leniently: an
/// undecryptable or unparseable payload degrades to `None` with a warn that
/// names only the provider id / name (never the ciphertext or header values).
pub(crate) fn decode_provider_extra_headers(
    provider_id: &str,
    provider_name: &str,
    encrypted: Option<&str>,
    key: &[u8; 32],
) -> Option<BTreeMap<String, String>> {
    let encrypted = encrypted?.trim();
    if encrypted.is_empty() {
        return None;
    }
    match decrypt_extra_headers(encrypted, key) {
        Ok(headers) if headers.is_empty() => None,
        Ok(headers) => Some(headers),
        Err(error) => {
            warn!(
                provider_id,
                provider_name,
                %error,
                "provider extra_headers failed to decrypt or parse; ignoring stored headers"
            );
            None
        }
    }
}

/// Apply provider extra headers onto a reqwest request builder. Call AFTER the
/// default headers so a custom header overrides a same-named default (mirrors
/// aionrs). Reserved or malformed entries are skipped defensively.
pub(crate) fn apply_extra_headers(
    mut builder: reqwest::RequestBuilder,
    extra_headers: Option<&BTreeMap<String, String>>,
) -> reqwest::RequestBuilder {
    let Some(headers) = extra_headers else {
        return builder;
    };
    for (raw_name, raw_value) in headers {
        let name = raw_name.trim();
        let value = raw_value.trim();
        if !is_valid_extra_header(name, value) {
            warn!(header_name = %name, "Skipping invalid or reserved provider extra header");
            continue;
        }
        builder = builder.header(name, value);
    }
    builder
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect()
    }

    #[test]
    fn validate_optional_accepts_absent_and_valid_headers() {
        assert!(validate_optional_extra_headers(&None).is_ok());
        assert!(validate_optional_extra_headers(&Some(BTreeMap::new())).is_ok());
        assert!(validate_optional_extra_headers(&Some(map(&[("X-Custom", "v")]))).is_ok());
    }

    #[test]
    fn validate_optional_rejects_reserved_and_invalid() {
        assert!(validate_optional_extra_headers(&Some(map(&[("Host", "evil")]))).is_err());
        assert!(validate_optional_extra_headers(&Some(map(&[("X-Custom", "a\r\nb")]))).is_err());
    }

    #[test]
    fn normalize_trims_and_drops_empty_map() {
        assert!(normalize_optional_extra_headers(&None).is_none());
        assert!(normalize_optional_extra_headers(&Some(BTreeMap::new())).is_none());
        let normalized = normalize_optional_extra_headers(&Some(map(&[(" X-A ", " v ")]))).unwrap();
        assert_eq!(normalized.get("X-A").map(String::as_str), Some("v"));
    }

    #[test]
    fn decode_provider_extra_headers_handles_absent_garbage_and_valid() {
        let key = [0x33u8; 32];
        assert!(decode_provider_extra_headers("p1", "P", None, &key).is_none());
        assert!(decode_provider_extra_headers("p1", "P", Some("   "), &key).is_none());
        assert!(decode_provider_extra_headers("p1", "P", Some("not-base64!!"), &key).is_none());

        let encrypted = aionui_common::extra_headers::encrypt_extra_headers(&map(&[("X-A", "1")]), &key).unwrap();
        let decoded = decode_provider_extra_headers("p1", "P", Some(&encrypted), &key).unwrap();
        assert_eq!(decoded.get("X-A").map(String::as_str), Some("1"));
    }

    #[test]
    fn apply_extra_headers_skips_reserved_and_adds_valid() {
        let client = reqwest::Client::new();
        let headers = map(&[("X-Custom", "value"), ("Host", "evil")]);
        let req = apply_extra_headers(client.get("https://example.com"), Some(&headers))
            .build()
            .unwrap();
        assert_eq!(req.headers().get("x-custom").unwrap(), "value");
        assert!(req.headers().get("host").is_none(), "reserved header must be skipped");
    }
}
