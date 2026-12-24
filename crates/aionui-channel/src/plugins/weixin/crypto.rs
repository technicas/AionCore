//! Crypto helpers for WeChat iLink media upload (BUG-087).
//!
//! Protocol shape mirrors the legacy AionUi `WeixinMonitor` implementation:
//! AES-128-ECB with PKCS#7 padding over the raw file bytes (16-byte random
//! key), raw-file MD5 hex in `getuploadurl`, and a base64-of-hex-key
//! `aes_key` in the `sendmessage` media item.

use aes::cipher::{BlockDecryptMut, BlockEncryptMut, KeyInit, block_padding::Pkcs7};
use base64::Engine as _;
use ecb::{Decryptor, Encryptor};
use md5::Digest as _;

use crate::error::ChannelError;

pub(crate) const AES_KEY_BYTES: usize = 16;
pub(crate) const FILE_KEY_BYTES: usize = 16;
const AES_BLOCK_BYTES: usize = 16;

type Aes128EcbEnc = Encryptor<aes::Aes128>;
type Aes128EcbDec = Decryptor<aes::Aes128>;

/// PKCS#7 padded ciphertext length for AES-ECB: always adds 1..=16 bytes.
pub(crate) fn aes_ecb_padded_len(raw_len: usize) -> usize {
    (raw_len / AES_BLOCK_BYTES + 1) * AES_BLOCK_BYTES
}

/// Encrypt `plaintext` with AES-128-ECB + PKCS#7 padding.
pub(crate) fn encrypt_aes_ecb_pkcs7(plaintext: &[u8], key: &[u8; AES_KEY_BYTES]) -> Result<Vec<u8>, ChannelError> {
    let mut buf = vec![0u8; aes_ecb_padded_len(plaintext.len())];
    buf[..plaintext.len()].copy_from_slice(plaintext);
    let cipher = Aes128EcbEnc::new_from_slice(key)
        .map_err(|error| ChannelError::EncryptionFailed(format!("invalid AES-128-ECB key: {error}")))?;
    let encrypted = cipher
        .encrypt_padded_mut::<Pkcs7>(&mut buf, plaintext.len())
        .map_err(|error| ChannelError::EncryptionFailed(format!("AES-128-ECB encrypt failed: {error}")))?;
    Ok(encrypted.to_vec())
}

/// Lowercase hex MD5 of the raw (unencrypted) file bytes.
pub(crate) fn raw_file_md5_hex(bytes: &[u8]) -> String {
    hex::encode(md5::Md5::digest(bytes))
}

pub(crate) fn random_aes_key() -> Result<[u8; AES_KEY_BYTES], ChannelError> {
    let mut key = [0u8; AES_KEY_BYTES];
    getrandom::getrandom(&mut key)
        .map_err(|error| ChannelError::EncryptionFailed(format!("AES key generation failed: {error}")))?;
    Ok(key)
}

/// 16 random bytes rendered as lowercase hex (32 chars) for `filekey`.
pub(crate) fn random_file_key_hex() -> Result<String, ChannelError> {
    let mut key = [0u8; FILE_KEY_BYTES];
    getrandom::getrandom(&mut key)
        .map_err(|error| ChannelError::EncryptionFailed(format!("file key generation failed: {error}")))?;
    Ok(hex::encode(key))
}

/// `sendmessage` media `aes_key`: base64 of the ASCII hex key string.
pub(crate) fn message_aes_key(aes_key_hex: &str) -> String {
    base64::engine::general_purpose::STANDARD.encode(aes_key_hex.as_bytes())
}

/// Decrypt AES-128-ECB + PKCS#7 ciphertext (inbound CDN media, BUG-087).
pub(crate) fn decrypt_aes_ecb_pkcs7(ciphertext: &[u8], key: &[u8; AES_KEY_BYTES]) -> Result<Vec<u8>, ChannelError> {
    if ciphertext.is_empty() || !ciphertext.len().is_multiple_of(AES_BLOCK_BYTES) {
        return Err(ChannelError::EncryptionFailed(format!(
            "AES-128-ECB decrypt requires a non-empty multiple of 16 bytes, got {}",
            ciphertext.len()
        )));
    }
    let mut buf = ciphertext.to_vec();
    let cipher = Aes128EcbDec::new_from_slice(key)
        .map_err(|error| ChannelError::EncryptionFailed(format!("invalid AES-128-ECB key: {error}")))?;
    let decrypted = cipher
        .decrypt_padded_mut::<Pkcs7>(&mut buf)
        .map_err(|error| ChannelError::EncryptionFailed(format!("AES-128-ECB decrypt failed: {error}")))?;
    Ok(decrypted.to_vec())
}

/// Decode the inbound media AES key from a WeChat media item: `aeskey` (32
/// hex chars) takes priority; otherwise `media.aes_key` is base64 of either
/// the raw 16-byte key or a 32-char ASCII hex key. Returns `None` when no key
/// is present or it cannot be decoded (reference behavior: treat as plaintext).
pub(crate) fn decode_media_aes_key(aeskey: Option<&str>, media_aes_key: Option<&str>) -> Option<[u8; AES_KEY_BYTES]> {
    if let Some(key) = aeskey.and_then(parse_hex_aes_key) {
        return Some(key);
    }
    let encoded = media_aes_key?.trim();
    if encoded.is_empty() {
        return None;
    }
    let decoded = base64::engine::general_purpose::STANDARD.decode(encoded).ok()?;
    match decoded.len() {
        AES_KEY_BYTES => decoded.try_into().ok(),
        32 => {
            let ascii = std::str::from_utf8(&decoded).ok()?;
            parse_hex_aes_key(ascii)
        }
        _ => None,
    }
}

/// Parse a 32-char ASCII hex AES key into 16 raw bytes.
pub(crate) fn parse_hex_aes_key(hex_key: &str) -> Option<[u8; AES_KEY_BYTES]> {
    let trimmed = hex_key.trim();
    if trimmed.len() != AES_KEY_BYTES * 2 || !trimmed.is_ascii() {
        return None;
    }
    let bytes = hex::decode(trimmed).ok()?;
    bytes.try_into().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn padded_len_always_adds_a_full_pkcs7_block_when_aligned() {
        assert_eq!(aes_ecb_padded_len(0), 16);
        assert_eq!(aes_ecb_padded_len(1), 16);
        assert_eq!(aes_ecb_padded_len(15), 16);
        assert_eq!(aes_ecb_padded_len(16), 32);
        assert_eq!(aes_ecb_padded_len(17), 32);
        assert_eq!(aes_ecb_padded_len(31), 32);
        assert_eq!(aes_ecb_padded_len(32), 48);
    }

    #[test]
    fn aes_ecb_encrypt_matches_reference_vector() {
        // Reference vector from the `ecb` crate documentation: key = [0x42; 16],
        // plaintext = "hello world! this is my plaintext." (32 bytes).
        let key = [0x42u8; 16];
        let plaintext = b"hello world! this is my plaintext.";
        let ciphertext = encrypt_aes_ecb_pkcs7(plaintext, &key).expect("encrypt");

        let expected = concat!(
            "42b153410851a931eb3e6c048867ae5f",
            "95eb20b42e176b07840db75688be9c70",
            "e4670ea0d87a71be5f9f3099b4fff3dc",
        );
        assert_eq!(hex::encode(&ciphertext), expected);
        assert_eq!(ciphertext.len(), aes_ecb_padded_len(plaintext.len()));
    }

    #[test]
    fn raw_file_md5_is_lowercase_hex_of_plaintext() {
        assert_eq!(raw_file_md5_hex(b""), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(raw_file_md5_hex(b"abc"), "900150983cd24fb0d6963f7d28e17f72");
    }

    #[test]
    fn message_aes_key_is_base64_of_hex_string() {
        let hex_key = "00112233445566778899aabbccddeeff";
        let encoded = message_aes_key(hex_key);

        let decoded = base64::engine::general_purpose::STANDARD
            .decode(encoded.as_bytes())
            .expect("valid base64");
        assert_eq!(decoded, hex_key.as_bytes());
    }

    #[test]
    fn decrypt_roundtrips_encrypted_payloads() {
        let key = [0x42u8; 16];
        for plaintext in [&b""[..], b"abc", b"0123456789abcdef", b"inbound media payload"] {
            let ciphertext = encrypt_aes_ecb_pkcs7(plaintext, &key).expect("encrypt");
            let decrypted = decrypt_aes_ecb_pkcs7(&ciphertext, &key).expect("decrypt");
            assert_eq!(decrypted, plaintext);
        }
    }

    #[test]
    fn decrypt_rejects_empty_non_block_and_bad_padding() {
        let key = [0x42u8; 16];
        assert!(decrypt_aes_ecb_pkcs7(&[], &key).is_err());
        assert!(decrypt_aes_ecb_pkcs7(&[1, 2, 3], &key).is_err());

        let mut ciphertext = encrypt_aes_ecb_pkcs7(b"hello world", &key).expect("encrypt");
        let last = ciphertext.len() - 1;
        ciphertext[last] ^= 0xFF;
        assert!(
            decrypt_aes_ecb_pkcs7(&ciphertext, &key).is_err(),
            "corrupted padding must be rejected"
        );
    }

    #[test]
    fn decode_media_aes_key_accepts_hex_and_base64_forms() {
        let raw = [
            0x00u8, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
        ];
        let hex_key = hex::encode(raw);
        // 1) `aeskey` hex wins over media.aes_key.
        assert_eq!(decode_media_aes_key(Some(&hex_key), Some("ignored")), Some(raw));
        // 2) media.aes_key = base64(raw 16 bytes).
        let b64_raw = base64::engine::general_purpose::STANDARD.encode(raw);
        assert_eq!(decode_media_aes_key(None, Some(&b64_raw)), Some(raw));
        // 3) media.aes_key = base64(ASCII hex string), as produced outbound.
        let b64_hex = message_aes_key(&hex_key);
        assert_eq!(decode_media_aes_key(None, Some(&b64_hex)), Some(raw));
        // 4) absent / malformed keys decode to None (plaintext path).
        assert_eq!(decode_media_aes_key(None, None), None);
        assert_eq!(decode_media_aes_key(Some("not-hex"), None), None);
        assert_eq!(decode_media_aes_key(None, Some("!!!not-base64")), None);
        assert_eq!(
            decode_media_aes_key(None, Some(&base64::engine::general_purpose::STANDARD.encode([1u8; 7]))),
            None
        );
    }

    #[test]
    fn parse_hex_aes_key_requires_exactly_32_hex_chars() {
        let raw = [0xabu8; 16];
        assert_eq!(parse_hex_aes_key(&hex::encode(raw)), Some(raw));
        assert_eq!(parse_hex_aes_key(&format!("  {}  ", hex::encode(raw))), Some(raw));
        assert_eq!(parse_hex_aes_key("abcd"), None);
        assert_eq!(parse_hex_aes_key(&"g".repeat(32)), None);
    }

    #[test]
    fn random_keys_have_expected_sizes_and_differ() {
        let key_a = random_aes_key().expect("key a");
        let key_b = random_aes_key().expect("key b");
        assert_eq!(key_a.len(), 16);
        assert_ne!(key_a, key_b);

        let file_key = random_file_key_hex().expect("file key");
        assert_eq!(file_key.len(), 32);
        assert!(file_key.chars().all(|ch| ch.is_ascii_hexdigit()));
        assert_ne!(file_key, random_file_key_hex().expect("file key 2"));
    }
}
