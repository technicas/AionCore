//! Persist tool-result images inside the conversation workspace so the
//! frontend can render them by path.
//!
//! The bytes are written under `<workspace>/.aionui/tool-images/`, which the
//! `/api/fs/image-base64` sandbox already trusts because it lives inside the
//! session workspace. BUG-218: when the workspace is read-only (for example a
//! folder under `Program Files`), the store falls back to a managed directory
//! under the application work dir — `<work_dir>/tool-images/<conversation_id>/`
//! — instead of degrading the image to a text placeholder. Nothing here logs
//! image bytes — only failures are logged by the callers, without payloads.

use std::path::{Path, PathBuf};

/// Images above this size are not persisted; the caller degrades to a text
/// placeholder instead of writing a huge file.
pub(crate) const TOOL_IMAGE_MAX_BYTES: usize = 10 * 1024 * 1024;

/// Upper bound of one sanitized conversation directory segment.
const CONVERSATION_DIR_MAX_LEN: usize = 80;

/// Why a tool-result image could not be persisted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ToolImageError {
    /// No image store was wired for this event (tests / paths without a workspace).
    NoStore,
    /// The image payload was empty.
    Empty,
    /// The image exceeded [`TOOL_IMAGE_MAX_BYTES`].
    Oversized,
    /// The MIME type is not one of the supported image types.
    UnsupportedMime,
    /// The target directory could not be created.
    CreateDirFailed,
    /// The image file could not be written.
    WriteFailed,
    /// Both the workspace directory and the managed fallback directory failed.
    FallbackFailed,
    /// The ACP image payload was not valid base64 and could not be decoded.
    DecodeFailed,
}

impl ToolImageError {
    /// Stable reason string for structured logs (never changes the legacy warn
    /// message text, which is matched by operators).
    pub(crate) fn reason(self) -> &'static str {
        match self {
            Self::NoStore => "no_store",
            Self::Empty => "empty",
            Self::Oversized => "oversized",
            Self::UnsupportedMime => "unsupported_mime",
            Self::CreateDirFailed => "create_dir_failed",
            Self::WriteFailed => "write_failed",
            Self::FallbackFailed => "fallback_failed",
            Self::DecodeFailed => "decode_failed",
        }
    }
}

/// One image in a tool result that could not be persisted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ToolImageFailure {
    pub index: usize,
    pub mime_type: String,
    pub byte_len: usize,
    pub error: ToolImageError,
}

/// Identifiers attached to the structured tool-image log helpers. Exactly one
/// of `conversation_id` (session_agent path) or `session_id` (ACP translate
/// path) is set; the two paths keep their distinct field names.
pub(crate) struct ToolImageLogContext<'a> {
    pub conversation_id: Option<&'a str>,
    pub session_id: Option<&'a str>,
    pub tool_use_id: &'a str,
}

/// Log one tool-result image that could not be persisted and degraded to a
/// text placeholder. The legacy message text is unchanged (operators grep it);
/// structured fields carry the reason, mime, decoded size, index and count.
/// Never logs image bytes. (P5-1623 / P5-1634 B)
pub(crate) fn warn_tool_image_persist_failure(
    ctx: ToolImageLogContext<'_>,
    failure: &ToolImageFailure,
    image_count: usize,
) {
    if let Some(conversation_id) = ctx.conversation_id {
        tracing::warn!(
            conversation_id,
            tool_use_id = %ctx.tool_use_id,
            reason = failure.error.reason(),
            mime_type = %failure.mime_type,
            byte_len = failure.byte_len,
            image_index = failure.index,
            image_count,
            "tool result image could not be persisted; degraded to a text placeholder"
        );
    } else {
        tracing::warn!(
            session_id = %ctx.session_id.unwrap_or(""),
            tool_use_id = %ctx.tool_use_id,
            reason = failure.error.reason(),
            mime_type = %failure.mime_type,
            byte_len = failure.byte_len,
            image_index = failure.index,
            image_count,
            "tool result image could not be persisted; degraded to a text placeholder"
        );
    }
}

/// Debug log when the first tool-result image persisted but extra images were
/// degraded to text placeholders (dropped beyond the single-image protocol, or
/// extra images that failed to persist). Never logs image bytes. (P5-1634 B)
pub(crate) fn debug_extra_tool_result_images(
    ctx: ToolImageLogContext<'_>,
    image_count: usize,
    dropped_images: usize,
    failed_extra: usize,
) {
    if let Some(conversation_id) = ctx.conversation_id {
        tracing::debug!(
            conversation_id,
            tool_use_id = %ctx.tool_use_id,
            image_count,
            dropped_images,
            failed_images = failed_extra,
            "additional tool result images degraded to text placeholders"
        );
    } else {
        tracing::debug!(
            session_id = %ctx.session_id.unwrap_or(""),
            tool_use_id = %ctx.tool_use_id,
            image_count,
            dropped_images,
            failed_images = failed_extra,
            "additional tool result images degraded to text placeholders"
        );
    }
}

/// Managed fallback directory for one conversation under the application work
/// dir: `<work_dir>/tool-images/<sanitized conversation_id>/`.
///
/// The conversation id becomes a single directory segment: only ASCII
/// alphanumerics, `-` and `_` survive, so separators and `..` can never
/// traverse; the length is capped and an empty/fully-masked id maps to
/// `unknown`.
pub(crate) fn managed_tool_images_dir(work_dir: &Path, conversation_id: &str) -> PathBuf {
    work_dir
        .join("tool-images")
        .join(sanitize_conversation_id(conversation_id))
}

fn sanitize_conversation_id(conversation_id: &str) -> String {
    let cleaned: String = conversation_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .take(CONVERSATION_DIR_MAX_LEN)
        .collect();
    if cleaned.chars().all(|c| c == '_') {
        "unknown".to_owned()
    } else {
        cleaned
    }
}

/// Managed directory for tool-result images inside one workspace, with an
/// optional per-conversation fallback root used when the workspace is not
/// writable (BUG-218).
#[derive(Debug, Clone)]
pub(crate) struct ToolImageStore {
    workspace_root: PathBuf,
    fallback_root: Option<PathBuf>,
    conversation_id: Option<String>,
}

impl ToolImageStore {
    pub(crate) fn for_workspace(workspace: impl AsRef<Path>) -> Self {
        Self {
            workspace_root: workspace.as_ref().join(".aionui").join("tool-images"),
            fallback_root: None,
            conversation_id: None,
        }
    }

    /// Like [`Self::for_workspace`], but falls back to `fallback_root` (the
    /// per-conversation managed directory from [`managed_tool_images_dir`])
    /// when the workspace directory cannot be created or written.
    pub(crate) fn for_workspace_with_fallback(
        workspace: impl AsRef<Path>,
        fallback_root: impl AsRef<Path>,
        conversation_id: &str,
    ) -> Self {
        Self {
            workspace_root: workspace.as_ref().join(".aionui").join("tool-images"),
            fallback_root: Some(fallback_root.as_ref().to_path_buf()),
            conversation_id: Some(conversation_id.to_owned()),
        }
    }

    /// Write one image and return its absolute path.
    ///
    /// Unsupported MIME types, empty and oversized payloads fail without
    /// touching the filesystem. A workspace IO failure (read-only location such
    /// as `Program Files`) retries in the managed fallback directory; when both
    /// fail the error is [`ToolImageError::FallbackFailed`]. A timestamped name
    /// plus a numeric suffix keeps existing files intact.
    pub(crate) fn persist(&self, mime_type: &str, bytes: &[u8]) -> Result<PathBuf, ToolImageError> {
        if bytes.is_empty() {
            return Err(ToolImageError::Empty);
        }
        if bytes.len() > TOOL_IMAGE_MAX_BYTES {
            return Err(ToolImageError::Oversized);
        }
        let extension = image_extension_for_mime(mime_type).ok_or(ToolImageError::UnsupportedMime)?;
        let stamp = aionui_common::now_ms();
        match write_image(&self.workspace_root, extension, stamp, bytes) {
            Ok(path) => Ok(path),
            Err(workspace_error) => {
                let Some(fallback_root) = self.fallback_root.as_deref() else {
                    return Err(workspace_error);
                };
                match write_image(fallback_root, extension, stamp, bytes) {
                    Ok(path) => {
                        tracing::info!(
                            conversation_id = self.conversation_id.as_deref().unwrap_or(""),
                            reason = workspace_error.reason(),
                            fallback = "managed",
                            "tool result image persisted to managed fallback directory"
                        );
                        Ok(path)
                    }
                    Err(_) => Err(ToolImageError::FallbackFailed),
                }
            }
        }
    }
}

fn write_image(root: &Path, extension: &str, stamp: i64, bytes: &[u8]) -> Result<PathBuf, ToolImageError> {
    std::fs::create_dir_all(root).map_err(|_| ToolImageError::CreateDirFailed)?;
    for attempt in 0..100 {
        let name = if attempt == 0 {
            format!("tool-{stamp}.{extension}")
        } else {
            format!("tool-{stamp}-{attempt}.{extension}")
        };
        let candidate = root.join(name);
        if candidate.exists() {
            continue;
        }
        std::fs::write(&candidate, bytes).map_err(|_| ToolImageError::WriteFailed)?;
        return Ok(candidate);
    }
    Err(ToolImageError::WriteFailed)
}

fn image_extension_for_mime(mime_type: &str) -> Option<&'static str> {
    match mime_type.trim().to_ascii_lowercase().as_str() {
        "image/png" => Some("png"),
        "image/jpeg" | "image/jpg" => Some("jpg"),
        "image/webp" => Some("webp"),
        "image/gif" => Some("gif"),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Make `<workspace>/.aionui/tool-images` impossible to create by placing a
    /// regular file where the `.aionui` directory would be. Cross-platform and
    /// independent of process privileges (works even as Administrator).
    fn block_workspace_store(workspace: &Path) {
        std::fs::write(workspace.join(".aionui"), b"not a directory").unwrap();
    }

    #[test]
    fn persists_a_png_under_the_workspace_and_never_overwrites() {
        let dir = tempfile::tempdir().unwrap();
        let store = ToolImageStore::for_workspace(dir.path());
        let first = store.persist("image/png", b"png-bytes").expect("persist");
        let second = store.persist("image/png", b"png-bytes-2").expect("persist");

        assert!(first.starts_with(dir.path().join(".aionui/tool-images")));
        assert_ne!(first, second, "a second write must not overwrite the first");
        assert_eq!(std::fs::read(&first).unwrap(), b"png-bytes");
        assert_eq!(std::fs::read(&second).unwrap(), b"png-bytes-2");
    }

    #[test]
    fn rejects_unsupported_types_empty_and_oversized_payloads() {
        let dir = tempfile::tempdir().unwrap();
        let store = ToolImageStore::for_workspace(dir.path());

        assert_eq!(
            store.persist("application/pdf", b"pdf"),
            Err(ToolImageError::UnsupportedMime)
        );
        assert_eq!(store.persist("image/png", b""), Err(ToolImageError::Empty));
        let oversized = vec![0u8; TOOL_IMAGE_MAX_BYTES + 1];
        assert_eq!(store.persist("image/png", &oversized), Err(ToolImageError::Oversized));
    }

    #[test]
    fn workspace_failure_falls_back_to_the_managed_directory() {
        let workspace = tempfile::tempdir().unwrap();
        block_workspace_store(workspace.path());
        let fallback_base = tempfile::tempdir().unwrap();
        let fallback = managed_tool_images_dir(fallback_base.path(), "conv-123");
        let store = ToolImageStore::for_workspace_with_fallback(workspace.path(), &fallback, "conv-123");

        let first = store.persist("image/png", b"png-bytes").expect("fallback persist");
        let second = store.persist("image/jpeg", b"jpeg-bytes").expect("fallback persist");

        assert!(first.starts_with(&fallback), "{first:?} must be under {fallback:?}");
        assert!(second.starts_with(&fallback));
        assert_ne!(first, second, "a second fallback write must not overwrite the first");
        assert_eq!(std::fs::read(&first).unwrap(), b"png-bytes");
        assert_eq!(std::fs::read(&second).unwrap(), b"jpeg-bytes");
        assert!(!workspace.path().join(".aionui").is_dir(), "workspace stayed untouched");
    }

    #[test]
    fn non_fallback_errors_do_not_touch_the_managed_directory() {
        let workspace = tempfile::tempdir().unwrap();
        let fallback_base = tempfile::tempdir().unwrap();
        let fallback = managed_tool_images_dir(fallback_base.path(), "conv-123");
        let store = ToolImageStore::for_workspace_with_fallback(workspace.path(), &fallback, "conv-123");

        assert_eq!(
            store.persist("application/pdf", b"pdf"),
            Err(ToolImageError::UnsupportedMime)
        );
        assert_eq!(store.persist("image/png", b""), Err(ToolImageError::Empty));
        let oversized = vec![0u8; TOOL_IMAGE_MAX_BYTES + 1];
        assert_eq!(store.persist("image/png", &oversized), Err(ToolImageError::Oversized));
        assert!(
            !fallback.exists(),
            "validation failures must not create the fallback dir"
        );
    }

    #[test]
    fn both_roots_failing_returns_fallback_failed() {
        let workspace = tempfile::tempdir().unwrap();
        block_workspace_store(workspace.path());
        let fallback_base = tempfile::tempdir().unwrap();
        let fallback = managed_tool_images_dir(fallback_base.path(), "conv-123");
        // Block the fallback dir as well: its parent `tool-images` is a file.
        std::fs::create_dir_all(fallback_base.path().join("tool-images")).unwrap();
        std::fs::write(fallback_base.path().join("tool-images").join("conv-123"), b"file").unwrap();
        let store = ToolImageStore::for_workspace_with_fallback(workspace.path(), &fallback, "conv-123");

        assert_eq!(
            store.persist("image/png", b"png-bytes"),
            Err(ToolImageError::FallbackFailed)
        );
    }

    #[test]
    fn workspace_store_without_fallback_reports_the_workspace_failure() {
        let workspace = tempfile::tempdir().unwrap();
        block_workspace_store(workspace.path());
        let store = ToolImageStore::for_workspace(workspace.path());

        assert_eq!(
            store.persist("image/png", b"png-bytes"),
            Err(ToolImageError::CreateDirFailed)
        );
    }

    #[test]
    fn managed_dir_sanitizes_the_conversation_segment() {
        let base = Path::new("/srv/work");
        let dir = managed_tool_images_dir(base, "../evil/..\\conv:id");
        assert!(dir.starts_with(base.join("tool-images")));
        let segment = dir
            .strip_prefix(base.join("tool-images"))
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();
        assert_eq!(segment, "___evil____conv_id");
        assert!(!segment.contains('/') && !segment.contains('\\') && !segment.contains(':'));

        assert_eq!(
            managed_tool_images_dir(base, "..")
                .strip_prefix(base.join("tool-images"))
                .unwrap(),
            Path::new("unknown")
        );
        assert_eq!(
            managed_tool_images_dir(base, "")
                .strip_prefix(base.join("tool-images"))
                .unwrap(),
            Path::new("unknown")
        );
        let long = "a".repeat(200);
        assert_eq!(
            managed_tool_images_dir(base, &long)
                .strip_prefix(base.join("tool-images"))
                .unwrap()
                .to_str()
                .unwrap()
                .len(),
            CONVERSATION_DIR_MAX_LEN
        );
        assert_eq!(
            managed_tool_images_dir(base, "01a2add9-3e7c-72d1-9886-e5e147b7ce5f")
                .strip_prefix(base.join("tool-images"))
                .unwrap(),
            Path::new("01a2add9-3e7c-72d1-9886-e5e147b7ce5f")
        );
    }

    #[test]
    fn error_reasons_are_stable() {
        assert_eq!(ToolImageError::NoStore.reason(), "no_store");
        assert_eq!(ToolImageError::Empty.reason(), "empty");
        assert_eq!(ToolImageError::Oversized.reason(), "oversized");
        assert_eq!(ToolImageError::UnsupportedMime.reason(), "unsupported_mime");
        assert_eq!(ToolImageError::CreateDirFailed.reason(), "create_dir_failed");
        assert_eq!(ToolImageError::WriteFailed.reason(), "write_failed");
        assert_eq!(ToolImageError::FallbackFailed.reason(), "fallback_failed");
        assert_eq!(ToolImageError::DecodeFailed.reason(), "decode_failed");
    }
}
