//! Persist tool-result images inside the conversation workspace so the
//! frontend can render them by path.
//!
//! The bytes are written under `<workspace>/.aionui/tool-images/`, which the
//! `/api/fs/image-base64` sandbox already trusts because it lives inside the
//! session workspace. Nothing here logs image bytes — only failures are logged
//! by the callers, without payloads.

use std::path::{Path, PathBuf};

/// Images above this size are not persisted; the caller degrades to a text
/// placeholder instead of writing a huge file.
pub(crate) const TOOL_IMAGE_MAX_BYTES: usize = 10 * 1024 * 1024;

/// Managed directory for tool-result images inside one workspace.
#[derive(Debug, Clone)]
pub(crate) struct ToolImageStore {
    root: PathBuf,
}

impl ToolImageStore {
    pub(crate) fn for_workspace(workspace: impl AsRef<Path>) -> Self {
        Self {
            root: workspace.as_ref().join(".aionui").join("tool-images"),
        }
    }

    /// Write one image and return its absolute path.
    ///
    /// Returns `None` for an unsupported MIME type, an empty or oversized
    /// payload, or any IO failure; the caller degrades to a text placeholder.
    /// A timestamped name plus a numeric suffix keeps existing files intact.
    pub(crate) fn persist(&self, mime_type: &str, bytes: &[u8]) -> Option<PathBuf> {
        if bytes.is_empty() || bytes.len() > TOOL_IMAGE_MAX_BYTES {
            return None;
        }
        let extension = image_extension_for_mime(mime_type)?;
        std::fs::create_dir_all(&self.root).ok()?;
        let stamp = aionui_common::now_ms();
        for attempt in 0..100 {
            let name = if attempt == 0 {
                format!("tool-{stamp}.{extension}")
            } else {
                format!("tool-{stamp}-{attempt}.{extension}")
            };
            let candidate = self.root.join(name);
            if candidate.exists() {
                continue;
            }
            std::fs::write(&candidate, bytes).ok()?;
            return Some(candidate);
        }
        None
    }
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

        assert!(store.persist("application/pdf", b"pdf").is_none());
        assert!(store.persist("image/png", b"").is_none());
        let oversized = vec![0u8; TOOL_IMAGE_MAX_BYTES + 1];
        assert!(store.persist("image/png", &oversized).is_none());
    }
}
