//! Inbound channel attachments (BUG-189).
//!
//! Platform plugins parse incoming media into [`UnifiedAttachment`] entries,
//! but the channel pipeline has no path from a platform-hosted resource to a
//! local file the agent can read. This module defines the resolver contract
//! the orchestrator calls before dispatching a message, plus the local-file
//! writer shared by platform implementations.
//!
//! The saved file lives under `temp_dir()/aionui/channel-inbound/<platform>/
//! <message_id>/<name>`, which is inside the `Upload` root
//! `ProjectService::resolve_chat_message` requires (`temp_dir()/aionui`), so
//! the orchestrator can hand it to `send_to_agent` as
//! [`ChatFileRef::Upload`](aionui_api_types::ChatFileRef::Upload).

use std::path::PathBuf;

use async_trait::async_trait;
use tracing::info;

use crate::attachment::{MAX_ATTACHMENT_FILE_BYTES, MAX_ATTACHMENT_IMAGE_BYTES};
use crate::types::{PluginType, UnifiedAttachment};

/// Notice shown when a message carries neither deliverable text nor a
/// materialized attachment.
pub const NOTICE_NO_CONTENT: &str = "⚠️ 未识别到可处理的文字、图片或文件内容，请重新发送";

/// Why an inbound attachment could not be turned into a local file.
///
/// The raw detail (`DownloadFailed` / `WriteFailed`) is for logs only;
/// [`notice`](Self::notice) returns fixed Chinese wording the orchestrator
/// sends to the user instead of exposing internal errors.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InboundAttachmentError {
    /// No plugin/resolver is available for the platform (text-only channel).
    #[error("platform does not support inbound attachments")]
    Unsupported,
    /// The attachment carried no usable file key.
    #[error("attachment is missing file_id")]
    MissingFileId,
    /// The platform download failed (network, API error, bad response).
    #[error("attachment download failed: {0}")]
    DownloadFailed(String),
    /// The downloaded resource exceeded the image size limit.
    #[error("attachment exceeds {max_bytes} bytes")]
    TooLarge { max_bytes: usize },
    /// The download returned zero bytes.
    #[error("attachment is empty")]
    Empty,
    /// Non-image attachment or bytes whose magic number is not a supported
    /// image format.
    #[error("unsupported attachment type: {0}")]
    UnsupportedType(String),
    /// Writing the local temp file failed.
    #[error("failed to save attachment: {0}")]
    WriteFailed(String),
}

impl InboundAttachmentError {
    /// User-facing Chinese notice for this failure class.
    pub fn notice(&self) -> String {
        match self {
            Self::Unsupported => "⚠️ 当前渠道暂不支持接收图片或文件，请发送文字消息".to_owned(),
            Self::MissingFileId => "⚠️ 图片或文件信息缺失，无法下载，请重新发送".to_owned(),
            Self::DownloadFailed(_) => "⚠️ 图片或文件下载失败，请稍后重试".to_owned(),
            Self::TooLarge { max_bytes } => {
                format!("⚠️ 图片或文件过大（超过 {}MB），无法处理", max_bytes / (1024 * 1024))
            }
            Self::Empty => "⚠️ 图片或文件内容为空，无法处理".to_owned(),
            Self::UnsupportedType(_) => {
                "⚠️ 暂不支持该类型的消息或图片/文件格式，请发送文字、常见图片（JPG/PNG/GIF/WebP）或文件".to_owned()
            }
            Self::WriteFailed(_) => "⚠️ 图片或文件保存失败，请稍后重试".to_owned(),
        }
    }
}

/// A platform attachment saved to the managed temp directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaterializedAttachment {
    pub path: PathBuf,
    pub file_name: String,
    pub mime_type: String,
    pub size: u64,
}

/// Turns a platform-hosted incoming attachment into a local file under the
/// managed upload root.
///
/// Implemented by the channel manager (which looks up the platform plugin),
/// so the orchestrator stays platform-agnostic; tests inject a mock resolver.
#[async_trait]
pub trait InboundAttachmentResolver: Send + Sync {
    async fn materialize(
        &self,
        owner_user_id: &str,
        platform: PluginType,
        message_id: &str,
        attachment: &UnifiedAttachment,
    ) -> Result<MaterializedAttachment, InboundAttachmentError>;
}

/// Identify a supported image by magic bytes.
///
/// Returns `(mime_type, extension)`. The declared response/attachment MIME is
/// not trusted: Lark's image messages hard-code `image/jpeg` at parse time
/// while the actual payload may be PNG/WebP, and an error page must never be
/// written with an image extension. Unknown bytes are rejected rather than
/// defaulted to `image/jpeg`.
pub fn sniff_image_mime(bytes: &[u8]) -> Option<(&'static str, &'static str)> {
    if bytes.len() >= 3 && bytes[0] == 0xFF && bytes[1] == 0xD8 && bytes[2] == 0xFF {
        return Some(("image/jpeg", "jpg"));
    }
    const PNG_MAGIC: &[u8] = &[0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A];
    if bytes.len() >= PNG_MAGIC.len() && &bytes[..PNG_MAGIC.len()] == PNG_MAGIC {
        return Some(("image/png", "png"));
    }
    if bytes.len() >= 6 && (&bytes[..6] == b"GIF87a" || &bytes[..6] == b"GIF89a") {
        return Some(("image/gif", "gif"));
    }
    if bytes.len() >= 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return Some(("image/webp", "webp"));
    }
    None
}

/// Validate image bytes and save them under
/// `temp_dir()/aionui/channel-inbound/<platform>/<message_id>/`.
///
/// `file_key` only names the file; it is sanitised so platform-provided values
/// can never escape the directory.
pub async fn save_inbound_image(
    platform: PluginType,
    message_id: &str,
    file_key: &str,
    bytes: &[u8],
) -> Result<MaterializedAttachment, InboundAttachmentError> {
    if file_key.trim().is_empty() {
        return Err(InboundAttachmentError::MissingFileId);
    }
    if bytes.is_empty() {
        return Err(InboundAttachmentError::Empty);
    }
    if bytes.len() > MAX_ATTACHMENT_IMAGE_BYTES {
        return Err(InboundAttachmentError::TooLarge {
            max_bytes: MAX_ATTACHMENT_IMAGE_BYTES,
        });
    }
    let Some((mime_type, ext)) = sniff_image_mime(bytes) else {
        return Err(InboundAttachmentError::UnsupportedType(
            "magic bytes are not JPEG/PNG/GIF/WebP".to_owned(),
        ));
    };

    let dir = std::env::temp_dir()
        .join("aionui")
        .join("channel-inbound")
        .join(platform.to_string())
        .join(sanitize_component(message_id));
    let file_name = format!("image_{}.{}", sanitize_component(file_key), ext);
    let path = dir.join(&file_name);

    tokio::fs::create_dir_all(&dir)
        .await
        .map_err(|e| InboundAttachmentError::WriteFailed(format!("create dir failed: {e}")))?;
    tokio::fs::write(&path, bytes)
        .await
        .map_err(|e| InboundAttachmentError::WriteFailed(format!("write file failed: {e}")))?;

    info!(
        platform = %platform,
        bytes = bytes.len(),
        mime_type,
        "inbound image saved to temp directory"
    );

    Ok(MaterializedAttachment {
        path,
        file_name,
        mime_type: mime_type.to_owned(),
        size: bytes.len() as u64,
    })
}

/// Validate generic file bytes and save them under the same managed directory
/// as [`save_inbound_image`]. Non-image attachments are capped at
/// `MAX_ATTACHMENT_FILE_BYTES`; the platform-provided name is sanitised to a
/// single safe path segment while keeping a readable stem/extension.
pub async fn save_inbound_file(
    platform: PluginType,
    message_id: &str,
    file_name: &str,
    bytes: &[u8],
) -> Result<MaterializedAttachment, InboundAttachmentError> {
    if bytes.is_empty() {
        return Err(InboundAttachmentError::Empty);
    }
    if bytes.len() > MAX_ATTACHMENT_FILE_BYTES {
        return Err(InboundAttachmentError::TooLarge {
            max_bytes: MAX_ATTACHMENT_FILE_BYTES,
        });
    }

    let dir = std::env::temp_dir()
        .join("aionui")
        .join("channel-inbound")
        .join(platform.to_string())
        .join(sanitize_component(message_id));
    let file_name = format!("file_{}", sanitize_inbound_file_name(file_name));
    let path = dir.join(&file_name);

    tokio::fs::create_dir_all(&dir)
        .await
        .map_err(|e| InboundAttachmentError::WriteFailed(format!("create dir failed: {e}")))?;
    tokio::fs::write(&path, bytes)
        .await
        .map_err(|e| InboundAttachmentError::WriteFailed(format!("write file failed: {e}")))?;

    info!(
        platform = %platform,
        bytes = bytes.len(),
        file_name = %file_name,
        "inbound file saved to temp directory"
    );

    Ok(MaterializedAttachment {
        path,
        file_name,
        mime_type: "application/octet-stream".to_owned(),
        size: bytes.len() as u64,
    })
}

/// Reduce an untrusted attachment name to one safe path segment: strip any
/// directory part, keep ASCII alphanumerics plus `-`, `_` and a single `.`
/// (runs of dots collapse; leading/trailing dots are dropped), replace
/// everything else with `_`, cap at 80 chars, and fall back to `attachment`.
fn sanitize_inbound_file_name(file_name: &str) -> String {
    let base = file_name.rsplit(['/', '\\']).next().unwrap_or("");
    let base = base.trim().trim_matches('.');
    let mut out = String::with_capacity(base.len().min(80));
    let mut prev_dot = false;
    for ch in base.chars().take(80) {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
            out.push(ch);
            prev_dot = false;
        } else if ch == '.' && !prev_dot {
            out.push('.');
            prev_dot = true;
        } else {
            out.push('_');
            prev_dot = false;
        }
    }
    let trimmed = out.trim_matches(|c| c == '.' || c == '_');
    if trimmed.is_empty() {
        "attachment".to_owned()
    } else {
        trimmed.to_owned()
    }
}

/// Reduce an untrusted platform identifier to one safe path segment.
///
/// Only ASCII alphanumerics plus `-` and `_` survive; everything else becomes
/// `_`, so `.`/`..`/separators cannot appear. Empty results fall back to
/// `"unknown"`.
fn sanitize_component(value: &str) -> String {
    let mut out = String::with_capacity(value.len().min(64));
    for ch in value.chars().take(64) {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    if out.is_empty() { "unknown".to_owned() } else { out }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PNG_BYTES: &[u8] = &[0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00];

    #[test]
    fn sniff_image_mime_recognizes_supported_formats() {
        heuristics_assert(b"\xFF\xD8\xFF\xE0", Some(("image/jpeg", "jpg")));
        heuristics_assert(PNG_BYTES, Some(("image/png", "png")));
        heuristics_assert(b"GIF89a....", Some(("image/gif", "gif")));
        heuristics_assert(b"RIFF\x00\x00\x00\x00WEBPVP8 ", Some(("image/webp", "webp")));
        heuristics_assert(b"<html>not an image</html>", None);
        heuristics_assert(b"", None);
    }

    fn heuristics_assert(bytes: &[u8], expected: Option<(&'static str, &'static str)>) {
        assert_eq!(sniff_image_mime(bytes), expected);
    }

    #[test]
    fn sanitize_component_strips_traversal_and_separators() {
        assert_eq!(sanitize_component("om_123-abc"), "om_123-abc");
        assert_eq!(sanitize_component("../../etc/passwd"), "______etc_passwd");
        assert_eq!(sanitize_component(".."), "__");
        assert_eq!(sanitize_component(""), "unknown");
        assert!(!sanitize_component("a/b\\c").contains(['/', '\\']));
    }

    #[tokio::test]
    async fn save_inbound_image_writes_under_managed_upload_root() {
        let message_id = format!("test_bug189_{}", std::process::id());
        let key = "img_v3_test_key";
        let saved = save_inbound_image(PluginType::Lark, &message_id, key, PNG_BYTES)
            .await
            .unwrap();
        assert!(saved.path.is_file(), "saved file must exist: {:?}", saved.path);
        assert_eq!(saved.mime_type, "image/png");
        assert_eq!(saved.file_name, "image_img_v3_test_key.png");
        assert_eq!(saved.size, PNG_BYTES.len() as u64);
        let upload_root = std::env::temp_dir().join("aionui");
        assert!(
            saved.path.starts_with(&upload_root),
            "path must stay under Upload root: {:?}",
            saved.path
        );
        assert!(
            saved
                .path
                .components()
                .all(|c| !matches!(c, std::path::Component::ParentDir)),
            "sanitized path must not contain parent traversal"
        );
        // Synthetic parent-dir segments in a message id are flattened to `_`.
        let saved_traversal = save_inbound_image(PluginType::Lark, "../x/../../y", key, PNG_BYTES)
            .await
            .unwrap();
        assert!(
            saved_traversal
                .path
                .starts_with(upload_root.join("channel-inbound").join("lark"))
        );
        let _ = tokio::fs::remove_dir_all(
            std::env::temp_dir()
                .join("aionui")
                .join("channel-inbound")
                .join("lark")
                .join(sanitize_component(&message_id)),
        )
        .await;
        let _ = tokio::fs::remove_dir_all(
            std::env::temp_dir()
                .join("aionui")
                .join("channel-inbound")
                .join("lark")
                .join(sanitize_component("../x/../../y")),
        )
        .await;
    }

    #[tokio::test]
    async fn save_inbound_image_rejects_missing_key_empty_oversize_and_unknown_bytes() {
        let missing = save_inbound_image(PluginType::Lark, "m1", "   ", PNG_BYTES)
            .await
            .unwrap_err();
        assert_eq!(missing, InboundAttachmentError::MissingFileId);
        assert!(missing.notice().contains("图片或文件信息缺失"));

        let empty = save_inbound_image(PluginType::Lark, "m1", "k", b"").await.unwrap_err();
        assert_eq!(empty, InboundAttachmentError::Empty);

        let big = vec![0u8; MAX_ATTACHMENT_IMAGE_BYTES + 1];
        let too_large = save_inbound_image(PluginType::Lark, "m1", "k", &big).await.unwrap_err();
        assert_eq!(
            too_large,
            InboundAttachmentError::TooLarge {
                max_bytes: MAX_ATTACHMENT_IMAGE_BYTES
            }
        );
        assert!(too_large.notice().contains("10MB"));

        let unknown = save_inbound_image(PluginType::Lark, "m1", "k", b"not-an-image")
            .await
            .unwrap_err();
        assert!(matches!(unknown, InboundAttachmentError::UnsupportedType(_)));
        assert!(unknown.notice().contains("暂不支持"));
    }

    #[tokio::test]
    async fn save_inbound_file_writes_sanitized_name_under_upload_root() {
        let saved = save_inbound_file(PluginType::Weixin, "msg-1", "report.pdf", b"pdf-bytes")
            .await
            .unwrap();
        assert_eq!(saved.file_name, "file_report.pdf");
        assert_eq!(saved.size, 9);
        assert_eq!(saved.mime_type, "application/octet-stream");
        let root = std::env::temp_dir().join("aionui");
        assert!(saved.path.starts_with(&root), "{:?}", saved.path);
        assert_eq!(std::fs::read(&saved.path).unwrap(), b"pdf-bytes");

        let traversal = save_inbound_file(PluginType::Weixin, "msg-1", "../../etc/passwd", b"x")
            .await
            .unwrap();
        assert_eq!(traversal.file_name, "file_passwd");
        assert!(!traversal.file_name.contains(['/', '\\']));
        assert!(traversal.path.starts_with(&root));

        let unnamed = save_inbound_file(PluginType::Weixin, "msg-1", "  ", b"x")
            .await
            .unwrap();
        assert_eq!(unnamed.file_name, "file_attachment");
        assert_eq!(std::fs::read(&unnamed.path).unwrap(), b"x");

        let scattered = save_inbound_file(PluginType::Weixin, "msg-1", "a/b/c..d\u{4e2d}.txt", b"x")
            .await
            .unwrap();
        assert_eq!(scattered.file_name, "file_c._d_.txt");
        assert!(scattered.path.starts_with(&root));

        tokio::fs::remove_dir_all(root.join("channel-inbound").join("weixin").join("msg-1"))
            .await
            .expect("clean inbound file test dir");
    }

    #[tokio::test]
    async fn save_inbound_file_rejects_empty_and_oversize() {
        let empty = save_inbound_file(PluginType::Weixin, "m2", "a.txt", b"")
            .await
            .unwrap_err();
        assert_eq!(empty, InboundAttachmentError::Empty);
        assert!(empty.notice().contains("图片或文件"));

        let big = vec![0u8; MAX_ATTACHMENT_FILE_BYTES + 1];
        let too_large = save_inbound_file(PluginType::Weixin, "m2", "a.bin", &big)
            .await
            .unwrap_err();
        assert_eq!(
            too_large,
            InboundAttachmentError::TooLarge {
                max_bytes: MAX_ATTACHMENT_FILE_BYTES
            }
        );
        assert!(too_large.notice().contains("20MB"));
    }
}
