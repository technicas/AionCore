//! Provider-level custom HTTP headers (BUG-094).
//!
//! Shared primitives used by the provider service (validation + encrypted
//! at-rest encoding) and by every consumer that turns a stored/provider-supplied
//! map into outgoing request headers (aionrs compat overrides, model discovery,
//! protocol detection).
//!
//! Validation mirrors the frontend `extraHeaders.ts` and aionrs
//! `TransportCompat.extra_headers` so a header accepted at the API boundary is
//! not silently dropped at request time. Error messages never include a header
//! value (they may name the index and the header name).

use std::collections::{BTreeMap, HashSet};

use crate::crypto::{CryptoError, decrypt_string, encrypt_string};

/// Maximum number of custom headers per provider.
pub const MAX_EXTRA_HEADERS: usize = 50;
/// Maximum header name length.
pub const MAX_HEADER_NAME_LENGTH: usize = 128;
/// Maximum header value length (in bytes; values are ASCII-only).
pub const MAX_HEADER_VALUE_LENGTH: usize = 4096;

/// Transport-managed headers that custom headers may not override
/// (mirrors aionrs `RESERVED_EXTRA_HEADERS` / frontend `RESERVED_HEADER_NAMES`).
pub const RESERVED_HEADER_NAMES: &[&str] = &[
    "host",
    "content-length",
    "content-type",
    "transfer-encoding",
    "connection",
    "te",
    "trailer",
    "upgrade",
];

/// Error decoding a stored `extra_headers_encrypted` column.
#[derive(Debug, thiserror::Error)]
pub enum ExtraHeadersDecodeError {
    #[error("failed to decrypt extra_headers: {0}")]
    Crypto(#[from] CryptoError),
    #[error("invalid extra_headers JSON: {0}")]
    Json(#[from] serde_json::Error),
}

/// Whether `name` is one of the transport-managed reserved headers
/// (case-insensitive, trimmed).
pub fn is_reserved_header_name(name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    RESERVED_HEADER_NAMES.contains(&lower.as_str())
}

/// RFC 7230 token character.
fn is_tchar(byte: u8) -> bool {
    matches!(
        byte,
        b'!' | b'#' | b'$' | b'%' | b'&' | b'\'' | b'*' | b'+' | b'-' | b'.' | b'^' | b'_' | b'`' | b'|' | b'~'
    ) || byte.is_ascii_alphanumeric()
}

/// Header value characters: horizontal tab or visible ASCII (0x20..=0x7E).
/// Rejects CR/LF/CTL and non-ASCII so header injection is impossible.
fn is_valid_header_value_byte(byte: u8) -> bool {
    byte == b'\t' || (0x20..=0x7E).contains(&byte)
}

/// Whether a single header name/value pair is usable on the wire
/// (trimmed non-empty, RFC 7230 name, not reserved, value within limits).
pub fn is_valid_extra_header(name: &str, value: &str) -> bool {
    let name = name.trim();
    let value = value.trim();
    if name.is_empty() || value.is_empty() {
        return false;
    }
    if name.len() > MAX_HEADER_NAME_LENGTH || value.len() > MAX_HEADER_VALUE_LENGTH {
        return false;
    }
    if !name.bytes().all(is_tchar) || is_reserved_header_name(name) {
        return false;
    }
    value.bytes().all(is_valid_header_value_byte)
}

/// Trim header names and values, keeping every entry (including ones that will
/// later fail validation, e.g. empty names) so callers can reject them.
pub fn trim_extra_headers(headers: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    headers
        .iter()
        .map(|(name, value)| (name.trim().to_owned(), value.trim().to_owned()))
        .collect()
}

/// Validate a trimmed `extra_headers` map. Mirrors `extraHeaders.ts`.
///
/// Rules:
/// - at most [`MAX_EXTRA_HEADERS`] entries;
/// - names: non-empty after trim, RFC 7230 tchar only, at most
///   [`MAX_HEADER_NAME_LENGTH`], not one of [`RESERVED_HEADER_NAMES`]
///   (case-insensitive), unique case-insensitively;
/// - values: non-empty after trim, at most [`MAX_HEADER_VALUE_LENGTH`], only
///   `\t` and `0x20..=0x7E`.
///
/// Errors name the entry index, the offending header name, or the limit, never
/// a header value.
pub fn validate_extra_headers(headers: &BTreeMap<String, String>) -> Result<(), String> {
    if headers.len() > MAX_EXTRA_HEADERS {
        return Err(format!("extra_headers accepts at most {MAX_EXTRA_HEADERS} entries"));
    }

    let mut seen: HashSet<String> = HashSet::with_capacity(headers.len());
    for (index, (name, value)) in headers.iter().enumerate() {
        let name = name.trim();
        if name.is_empty() {
            return Err(format!("extra_headers[{index}].name is required"));
        }
        if name.len() > MAX_HEADER_NAME_LENGTH {
            return Err(format!(
                "extra_headers[{index}].name must be at most {MAX_HEADER_NAME_LENGTH} characters"
            ));
        }
        if !name.bytes().all(is_tchar) {
            return Err(format!("extra_headers[{index}].name is not a valid HTTP header name"));
        }
        if is_reserved_header_name(name) {
            return Err(format!(
                "extra_headers[{index}].name '{name}' is reserved by the transport"
            ));
        }
        if !seen.insert(name.to_ascii_lowercase()) {
            return Err(format!("extra_headers[{index}].name '{name}' is duplicated"));
        }
        let value_trimmed = value.trim();
        if value_trimmed.is_empty() {
            return Err(format!("extra_headers[{index}].value is required"));
        }
        if value_trimmed.len() > MAX_HEADER_VALUE_LENGTH {
            return Err(format!(
                "extra_headers[{index}].value must be at most {MAX_HEADER_VALUE_LENGTH} characters"
            ));
        }
        // Check the RAW value for control characters: a trailing CR/LF must be
        // rejected, not silently trimmed away.
        if !value.bytes().all(is_valid_header_value_byte) {
            return Err(format!(
                "extra_headers[{index}].value contains characters outside tab and visible ASCII"
            ));
        }
    }
    Ok(())
}

/// Serialize and encrypt an `extra_headers` map for the
/// `providers.extra_headers_encrypted` column (same AES-256-GCM scheme as
/// `api_key_encrypted`).
pub fn encrypt_extra_headers(headers: &BTreeMap<String, String>, key: &[u8]) -> Result<String, CryptoError> {
    let json = serde_json::to_string(headers)
        .map_err(|error| CryptoError::Encryption(format!("serialize extra_headers: {error}")))?;
    encrypt_string(&json, key)
}

/// Decrypt and parse a stored `extra_headers_encrypted` column.
pub fn decrypt_extra_headers(encrypted: &str, key: &[u8]) -> Result<BTreeMap<String, String>, ExtraHeadersDecodeError> {
    let json = decrypt_string(encrypted, key)?;
    let headers = serde_json::from_str::<BTreeMap<String, String>>(&json)?;
    Ok(headers)
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: [u8; 32] = [0x5A; 32];

    fn map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect()
    }

    #[test]
    fn validate_accepts_valid_headers() {
        assert!(validate_extra_headers(&map(&[("X-Custom-Header", "value-123"), ("X-Trace", "a\tb")])).is_ok());
        assert!(validate_extra_headers(&BTreeMap::new()).is_ok());
    }

    #[test]
    fn validate_accepts_boundary_lengths() {
        let name = "a".repeat(MAX_HEADER_NAME_LENGTH);
        let value = "v".repeat(MAX_HEADER_VALUE_LENGTH);
        assert!(validate_extra_headers(&map(&[(&name, &value)])).is_ok());

        let mut fifty = BTreeMap::new();
        for i in 0..MAX_EXTRA_HEADERS {
            fifty.insert(format!("x-h-{i}"), "v".to_owned());
        }
        assert!(validate_extra_headers(&fifty).is_ok());
    }

    #[test]
    fn validate_rejects_too_many_entries() {
        let mut over = BTreeMap::new();
        for i in 0..=MAX_EXTRA_HEADERS {
            over.insert(format!("x-h-{i}"), "v".to_owned());
        }
        let err = validate_extra_headers(&over).unwrap_err();
        assert!(err.contains("at most 50"), "unexpected error: {err}");
    }

    #[test]
    fn validate_rejects_bad_names() {
        let marker = "MARKER-VALUE-xyz";
        for name in ["", "   ", "bad name", "bad:name", "bad/name", "bad@name", "x-ü"] {
            let err = validate_extra_headers(&map(&[(name, marker)])).unwrap_err();
            assert!(
                err.contains("name") && !err.contains(marker),
                "name {name:?} error must not echo values: {err}"
            );
        }
        let too_long = "a".repeat(MAX_HEADER_NAME_LENGTH + 1);
        assert!(validate_extra_headers(&map(&[(&too_long, "v")])).is_err());
    }

    #[test]
    fn validate_rejects_reserved_header_names_case_insensitively() {
        for name in [
            "Host",
            "content-length",
            "Content-Type",
            "TRANSFER-ENCODING",
            "connection",
            "te",
            "trailer",
            "upgrade",
        ] {
            let err = validate_extra_headers(&map(&[(name, "secret-value")])).unwrap_err();
            assert!(err.contains("reserved"), "case {name}: {err}");
            assert!(
                !err.contains("secret-value"),
                "error must not leak the header value: {err}"
            );
        }
    }

    #[test]
    fn validate_rejects_duplicate_names_case_insensitively() {
        let headers = map(&[("X-Foo", "one"), ("x-foo", "two")]);
        let err = validate_extra_headers(&headers).unwrap_err();
        assert!(err.contains("duplicated"), "unexpected error: {err}");
    }

    #[test]
    fn validate_rejects_bad_values_without_echoing_them() {
        let marker = "TOP-SECRET-VALUE";
        for value in [
            format!("{marker}\r\ninjected: 1"),
            format!("{marker}\n"),
            format!("{marker}\x00"),
            format!("{marker}é"),
            "   ".to_owned(),
        ] {
            let err = validate_extra_headers(&map(&[("X-Foo", &value)])).unwrap_err();
            assert!(!err.contains(marker), "error must not leak the value: {err}");
            assert!(err.contains("value"), "unexpected error: {err}");
        }
        let too_long = "v".repeat(MAX_HEADER_VALUE_LENGTH + 1);
        let err = validate_extra_headers(&map(&[("X-Foo", &too_long)])).unwrap_err();
        assert!(err.contains("at most 4096"), "unexpected error: {err}");
    }

    #[test]
    fn encrypt_decrypt_roundtrip() {
        let headers = map(&[("X-Api-Version", "2024-01"), ("X-Trace", "abc")]);
        let encrypted = encrypt_extra_headers(&headers, &KEY).unwrap();
        assert!(!encrypted.contains("X-Api-Version"));
        assert!(!encrypted.contains("2024-01"));
        let decoded = decrypt_extra_headers(&encrypted, &KEY).unwrap();
        assert_eq!(decoded, headers);
    }

    #[test]
    fn decrypt_rejects_wrong_key_and_garbage() {
        let headers = map(&[("X-Trace", "abc")]);
        let encrypted = encrypt_extra_headers(&headers, &KEY).unwrap();
        assert!(matches!(
            decrypt_extra_headers(&encrypted, &[0x11; 32]),
            Err(ExtraHeadersDecodeError::Crypto(_))
        ));
        assert!(matches!(
            decrypt_extra_headers("not-base64!!", &KEY),
            Err(ExtraHeadersDecodeError::Crypto(_))
        ));
    }

    #[test]
    fn trim_keeps_entries_and_trims_both_sides() {
        let trimmed = trim_extra_headers(&map(&[("  X-Foo  ", "  bar  ")]));
        assert_eq!(trimmed.get("X-Foo").map(String::as_str), Some("bar"));
    }

    #[test]
    fn is_valid_extra_header_filters_reserved_and_invalid() {
        assert!(is_valid_extra_header("X-Custom", "v"));
        assert!(!is_valid_extra_header("Content-Type", "application/json"));
        assert!(!is_valid_extra_header("X-Custom", "line\r\nbreak"));
        assert!(!is_valid_extra_header("", "v"));
        assert!(!is_valid_extra_header("X-Custom", ""));
    }
}
