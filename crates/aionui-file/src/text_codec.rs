//! Text encoding detection and checked re-encoding for preview/write-back
//! (BUG-151).
//!
//! The only encodings the preview can safely round-trip are UTF-8 (with or
//! without BOM), UTF-16LE/BE (BOM required) and GBK/GB18030 (only when the
//! decoded text re-encodes byte-for-byte identically). Anything else — binary
//! data, malformed UTF-8 after a BOM, text that cannot round-trip — is rejected
//! with [`DecodeError`] so the route can answer 422 `UNSUPPORTED_ENCODING`
//! instead of guessing.
//!
//! Pure policy only; the service owns I/O and the route owns HTTP mapping.

use aionui_api_types::TextEncoding;
use encoding_rs::{CoderResult, Encoding, GB18030, GBK, UTF_16BE, UTF_16LE};

/// Maximum number of C0 control characters (excluding `\t \n \f \r`) a text
/// file may contain before it is treated as binary.
const MAX_CONTROL_CHARS: usize = 8;
/// Denominator for the 0.1% control-character ceiling: `count * 1000 <= len`.
const CONTROL_RATIO_SCALE: usize = 1000;

/// The text, detected encoding and BOM flag of a decoded file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedText {
    pub text: String,
    pub encoding: TextEncoding,
    pub bom: bool,
}

/// Why a byte buffer is not a supported text file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    #[error("invalid UTF-8 after UTF-8 BOM")]
    InvalidUtf8Bom,
    #[error("invalid UTF-16 after UTF-16 BOM")]
    InvalidUtf16,
    #[error("binary content: NUL byte")]
    BinaryNul,
    #[error("binary content: too many control characters")]
    ControlCharacters,
    #[error("not a supported text encoding")]
    UnsupportedEncoding,
}

/// Why text cannot be encoded in the requested encoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum EncodeError {
    /// The text contains a character the target encoding cannot represent.
    /// Encoding must never substitute numeric character references (`&#...;`).
    #[error("text contains characters that cannot be represented in the target encoding")]
    EncodingUnmappable,
    /// A BOM was requested for an encoding that has no BOM (GBK/GB18030).
    #[error("a BOM is not supported for this encoding")]
    BomNotSupported,
}

/// Detect the encoding of `bytes` and decode it to text.
///
/// Order (BUG-151 §4): BOM sniff → strict UTF-8 (no BOM) → NUL/control gate →
/// GB18030 decode + reasonableness + lossless round-trip (GBK before GB18030).
/// A successful decode always satisfies `encode(text, encoding, bom) == bytes`.
pub fn decode_text(bytes: &[u8]) -> Result<DecodedText, DecodeError> {
    if bytes.is_empty() {
        return Ok(DecodedText {
            text: String::new(),
            encoding: TextEncoding::Utf8,
            bom: false,
        });
    }

    // 1. BOM sniff. Never fall back to the GB guess after a BOM matched: a
    // malformed payload behind a BOM is corruption, not another encoding.
    if let Some((encoding, bom_len)) = Encoding::for_bom(bytes) {
        let body = &bytes[bom_len..];
        if encoding == encoding_rs::UTF_8 {
            let text = std::str::from_utf8(body).map_err(|_| DecodeError::InvalidUtf8Bom)?;
            check_raw_controls(body)?;
            return Ok(DecodedText {
                text: text.to_owned(),
                encoding: TextEncoding::Utf8,
                bom: true,
            });
        }
        let (text, had_errors) = if encoding == UTF_16LE {
            UTF_16LE.decode_with_bom_removal(bytes)
        } else {
            UTF_16BE.decode_with_bom_removal(bytes)
        };
        if had_errors || !text_controls_ok(&text) {
            return Err(DecodeError::InvalidUtf16);
        }
        return Ok(DecodedText {
            text: text.into_owned(),
            encoding: if encoding == UTF_16LE {
                TextEncoding::Utf16Le
            } else {
                TextEncoding::Utf16Be
            },
            bom: true,
        });
    }

    // 2. Strict UTF-8 (no BOM). Plain ASCII lands here deterministically and
    // never enters the GBK guess; binary control data is still gated below.
    if let Ok(text) = std::str::from_utf8(bytes) {
        check_raw_controls(bytes)?;
        return Ok(DecodedText {
            text: text.to_owned(),
            encoding: TextEncoding::Utf8,
            bom: false,
        });
    }

    // 3. NUL/control gate before attempting the legacy fallback.
    check_raw_controls(bytes)?;

    // 4. GB18030 fallback with reasonableness and a byte-for-byte round-trip.
    let (text, had_errors) = GB18030.decode_without_bom_handling(bytes);
    if had_errors {
        return Err(DecodeError::UnsupportedEncoding);
    }
    if !text_controls_ok(&text) {
        return Err(DecodeError::ControlCharacters);
    }
    if let Ok(gbk_bytes) = encode_without_replacement(GBK, &text)
        && gbk_bytes == bytes
    {
        return Ok(DecodedText {
            text: text.into_owned(),
            encoding: TextEncoding::Gbk,
            bom: false,
        });
    }
    if let Ok(gb18030_bytes) = encode_without_replacement(GB18030, &text)
        && gb18030_bytes == bytes
    {
        return Ok(DecodedText {
            text: text.into_owned(),
            encoding: TextEncoding::Gb18030,
            bom: false,
        });
    }

    Err(DecodeError::UnsupportedEncoding)
}

/// Encode `text` in `encoding`, optionally prepending a BOM where supported.
///
/// `gbk`/`gb18030` refuse any unmappable character (including via numeric
/// character references) with [`EncodeError::EncodingUnmappable`]; `bom=true`
/// with either is [`EncodeError::BomNotSupported`].
pub fn encode_text_checked(text: &str, encoding: TextEncoding, bom: bool) -> Result<Vec<u8>, EncodeError> {
    match encoding {
        TextEncoding::Utf8 => {
            let mut out = Vec::with_capacity(text.len() + usize::from(bom) * 3);
            if bom {
                out.extend_from_slice(&[0xEF, 0xBB, 0xBF]);
            }
            out.extend_from_slice(text.as_bytes());
            Ok(out)
        }
        TextEncoding::Utf16Le => Ok(encode_utf16(text, true, bom)),
        TextEncoding::Utf16Be => Ok(encode_utf16(text, false, bom)),
        TextEncoding::Gbk => {
            if bom {
                return Err(EncodeError::BomNotSupported);
            }
            encode_without_replacement(GBK, text)
        }
        TextEncoding::Gb18030 => {
            if bom {
                return Err(EncodeError::BomNotSupported);
            }
            encode_without_replacement(GB18030, text)
        }
    }
}

fn encode_utf16(text: &str, little_endian: bool, bom: bool) -> Vec<u8> {
    let mut out = Vec::with_capacity(text.len() * 2 + usize::from(bom) * 2);
    if bom {
        out.extend_from_slice(if little_endian { &[0xFF, 0xFE] } else { &[0xFE, 0xFF] });
    }
    for unit in text.encode_utf16() {
        let bytes = if little_endian {
            unit.to_le_bytes()
        } else {
            unit.to_be_bytes()
        };
        out.extend_from_slice(&bytes);
    }
    out
}

/// Encode through a fresh `encoding_rs` encoder and fail on ANY unmappable
/// character. `encode_from_utf8_to_vec` substitutes numeric character
/// references on unmappables; `had_errors` is the flag that lets us discard
/// the buffer instead of writing those substitutions to disk.
fn encode_without_replacement(encoding: &'static Encoding, text: &str) -> Result<Vec<u8>, EncodeError> {
    if text.is_empty() {
        return Ok(Vec::new());
    }
    let mut encoder = encoding.new_encoder();
    let capacity = encoder
        .max_buffer_length_from_utf8_if_no_unmappables(text.len())
        .ok_or(EncodeError::EncodingUnmappable)?;
    let mut out = Vec::with_capacity(capacity);
    let (result, _, had_errors) = encoder.encode_from_utf8_to_vec(text, &mut out, true);
    if had_errors || matches!(result, CoderResult::OutputFull) {
        return Err(EncodeError::EncodingUnmappable);
    }
    Ok(out)
}

fn is_c0_control(byte: u8) -> bool {
    byte < 0x20 && !matches!(byte, b'\t' | b'\n' | 0x0C | b'\r')
}

fn check_raw_controls(bytes: &[u8]) -> Result<(), DecodeError> {
    let mut controls = 0usize;
    for &byte in bytes {
        if byte == 0 {
            return Err(DecodeError::BinaryNul);
        }
        if is_c0_control(byte) {
            controls += 1;
        }
    }
    if controls > MAX_CONTROL_CHARS || controls.saturating_mul(CONTROL_RATIO_SCALE) > bytes.len() {
        return Err(DecodeError::ControlCharacters);
    }
    Ok(())
}

fn text_controls_ok(text: &str) -> bool {
    let mut controls = 0usize;
    let mut total = 0usize;
    for ch in text.chars() {
        total += 1;
        if ch == '\0' {
            return false;
        }
        let code = ch as u32;
        if code < 0x20 && !matches!(ch, '\t' | '\n' | '\x0C' | '\r') {
            controls += 1;
        }
    }
    controls <= MAX_CONTROL_CHARS && controls.saturating_mul(CONTROL_RATIO_SCALE) <= total
}

#[cfg(test)]
mod tests {
    use super::*;

    const GBK_PHP_SOURCE: &str = "<?php\n// 中文注释\necho \"你好\";\n?>";
    #[rustfmt::skip]
    const GBK_PHP_BYTES: &[u8] = &[
        0x3C, 0x3F, 0x70, 0x68, 0x70, 0x0A, 0x2F, 0x2F, 0x20, 0xD6, 0xD0, 0xCE, 0xC4, 0xD7, 0xA2, 0xCA, 0xCD,
        0x0A, 0x65, 0x63, 0x68, 0x6F, 0x20, 0x22, 0xC4, 0xE3, 0xBA, 0xC3, 0x22, 0x3B, 0x0A, 0x3F, 0x3E,
    ];

    fn round_trip(bytes: &[u8]) -> DecodedText {
        let decoded = decode_text(bytes).expect("must decode");
        let reencoded = encode_text_checked(&decoded.text, decoded.encoding, decoded.bom).expect("must re-encode");
        assert_eq!(reencoded, bytes, "encode(decode(bytes)) must equal bytes");
        decoded
    }

    #[test]
    fn empty_file_is_utf8_without_bom() {
        let decoded = round_trip(b"");
        assert_eq!(decoded.text, "");
        assert_eq!(decoded.encoding, TextEncoding::Utf8);
        assert!(!decoded.bom);
        assert_eq!(encode_text_checked("", TextEncoding::Utf8, false).unwrap(), b"");
    }

    #[test]
    fn plain_ascii_lands_on_utf8() {
        let decoded = round_trip(b"hello\r\nworld\n");
        assert_eq!(decoded.text, "hello\r\nworld\n");
        assert_eq!(decoded.encoding, TextEncoding::Utf8);
        assert!(!decoded.bom);
    }

    #[test]
    fn utf8_without_and_with_bom_round_trip() {
        let no_bom = "中文 utf8\n";
        let decoded = round_trip(no_bom.as_bytes());
        assert_eq!(decoded.text, no_bom);
        assert_eq!(decoded.encoding, TextEncoding::Utf8);
        assert!(!decoded.bom);

        let mut with_bom = vec![0xEF, 0xBB, 0xBF];
        with_bom.extend_from_slice(no_bom.as_bytes());
        let decoded = round_trip(&with_bom);
        assert_eq!(decoded.text, no_bom, "BOM is stripped from the text");
        assert_eq!(decoded.encoding, TextEncoding::Utf8);
        assert!(decoded.bom);
        assert_eq!(
            encode_text_checked(no_bom, TextEncoding::Utf8, true).unwrap(),
            with_bom,
            "bom=true restores the UTF-8 BOM"
        );
    }

    #[test]
    fn invalid_utf8_after_utf8_bom_is_rejected_without_fallback() {
        let bytes = [0xEF, 0xBB, 0xBF, 0xFF, 0xFE, 0x41];
        assert_eq!(decode_text(&bytes), Err(DecodeError::InvalidUtf8Bom));
        let bytes = [0xEF, 0xBB, 0xBF, 0xD6, 0xD0]; // GBK bytes after a UTF-8 BOM
        assert_eq!(decode_text(&bytes), Err(DecodeError::InvalidUtf8Bom));
    }

    #[test]
    fn utf16le_and_be_with_bom_round_trip() {
        let text = "hi 你好\n";
        for (encoding, bom, little_endian) in [
            (TextEncoding::Utf16Le, [0xFF, 0xFE], true),
            (TextEncoding::Utf16Be, [0xFE, 0xFF], false),
        ] {
            let bytes = encode_text_checked(text, encoding, true).unwrap();
            assert_eq!(&bytes[..2], &bom);
            let decoded = round_trip(&bytes);
            assert_eq!(decoded.text, text);
            assert_eq!(decoded.encoding, encoding);
            assert!(decoded.bom);
            let reencoded = encode_text_checked(&decoded.text, decoded.encoding, decoded.bom).unwrap();
            assert_eq!(reencoded, bytes);
            let _ = little_endian;
        }
    }

    #[test]
    fn invalid_utf16_is_rejected() {
        // Odd byte count: FF FE then one dangling byte.
        assert_eq!(decode_text(&[0xFF, 0xFE, 0x61]).unwrap_err(), DecodeError::InvalidUtf16);
        // Lone high surrogate after the BOM.
        assert_eq!(
            decode_text(&[0xFF, 0xFE, 0x00, 0xD8]).unwrap_err(),
            DecodeError::InvalidUtf16
        );
        // NUL code unit is treated as binary.
        assert_eq!(
            decode_text(&[0xFE, 0xFF, 0x00, 0x00]).unwrap_err(),
            DecodeError::InvalidUtf16
        );
    }

    #[test]
    fn gbk_php_fixture_decodes_as_gbk_and_round_trips() {
        let decoded = round_trip(GBK_PHP_BYTES);
        assert_eq!(decoded.text, GBK_PHP_SOURCE);
        assert_eq!(decoded.encoding, TextEncoding::Gbk);
        assert!(!decoded.bom);
        assert_eq!(
            encode_text_checked(GBK_PHP_SOURCE, TextEncoding::Gbk, false).unwrap(),
            GBK_PHP_BYTES
        );

        // CRLF + trailing blank lines survive byte-for-byte.
        let crlf_source = "第一行\r\n\r\n第二行\r\n";
        let crlf_bytes = encode_text_checked(crlf_source, TextEncoding::Gbk, false).unwrap();
        let decoded = round_trip(&crlf_bytes);
        assert_eq!(decoded.text, crlf_source);
        assert_eq!(decoded.encoding, TextEncoding::Gbk);
    }

    #[test]
    fn gb18030_four_byte_character_decodes_as_gb18030_and_round_trips() {
        // U+1F600 😀 in GB18030 is the 4-byte sequence 94 39 FC 36 (WHATWG table).
        let source = "四字节 \"😀\"";
        let bytes = encode_text_checked(source, TextEncoding::Gb18030, false).unwrap();
        assert!(
            bytes.windows(4).any(|w| w == [0x94, 0x39, 0xFC, 0x36]),
            "expected the 4-byte GB18030 sequence, got {bytes:02X?}"
        );
        let decoded = round_trip(&bytes);
        assert_eq!(decoded.text, source);
        assert_eq!(decoded.encoding, TextEncoding::Gb18030);
        assert!(!decoded.bom);
        // GBK cannot represent the astral character.
        assert_eq!(
            encode_text_checked(source, TextEncoding::Gbk, false),
            Err(EncodeError::EncodingUnmappable)
        );
    }

    #[test]
    fn binary_and_control_gates_reject() {
        // NUL byte in otherwise-invalid-UTF8 and in ASCII payloads.
        assert_eq!(decode_text(&[0x00, 0x01, 0x02]), Err(DecodeError::BinaryNul));
        assert_eq!(
            decode_text(&[0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00]),
            Err(DecodeError::BinaryNul)
        );
        // Many C0 controls without NUL: fails the 0.1% / absolute ceiling.
        let mut controls = vec![0x01u8; 9];
        controls.extend_from_slice(&[0xFF; 8]);
        assert_eq!(decode_text(&controls), Err(DecodeError::ControlCharacters));
        // A short file with even one control byte exceeds 0.1%.
        let mut single = b"hello".to_vec();
        single.push(0x07);
        assert_eq!(decode_text(&single), Err(DecodeError::ControlCharacters));
        // Tab/newline/CR/form-feed are allowed whitespace.
        let decoded = round_trip(b"a\tb\nc\rd\x0ce");
        assert_eq!(decoded.encoding, TextEncoding::Utf8);
    }

    #[test]
    fn invalid_utf8_and_non_gbk_bytes_are_unsupported() {
        assert_eq!(
            decode_text(&[0x81]),
            Err(DecodeError::UnsupportedEncoding),
            "truncated GB18030 lead byte"
        );
        // 0xFF is invalid UTF-8 and not a GB18030 byte sequence.
        assert_eq!(decode_text(&[0xFF, 0xFF]), Err(DecodeError::UnsupportedEncoding));
        // Truncated 4-byte GB18030 sequence.
        assert_eq!(decode_text(&[0x81, 0x30, 0x81]), Err(DecodeError::UnsupportedEncoding));
        // Known limitation (BUG-151 §7): Big5 bytes that also form legal GBK
        // pairs decode as GBK (e.g. A4 A4 A4 E5 = "いゅ"); they still round-trip
        // byte-for-byte, so saving never corrupts the file.
    }

    #[test]
    fn encoding_never_substitutes_numeric_character_references() {
        assert_eq!(
            encode_text_checked("中文 😀", TextEncoding::Gbk, false),
            Err(EncodeError::EncodingUnmappable)
        );
        assert_eq!(
            encode_text_checked("a", TextEncoding::Gbk, true),
            Err(EncodeError::BomNotSupported)
        );
        assert_eq!(
            encode_text_checked("a", TextEncoding::Gb18030, true),
            Err(EncodeError::BomNotSupported)
        );
    }
}
