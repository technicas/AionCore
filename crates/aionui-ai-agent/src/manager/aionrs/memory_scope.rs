//! Stable memory directory scope for embedded aionrs sessions (REQ-046 phase B).
//!
//! The directory must not depend on the per-conversation auto workspace
//! (`conversations/users/<user>/<date>/aionrs-temp-<id>`), otherwise every new
//! conversation starts with an empty memory. Custom (project-bound) workspaces
//! keep a per-project scope; auto-provisioned workspaces share a stable
//! per-user `default` project scope.

use std::path::{Path, PathBuf};

/// Project key shared by auto-provisioned per-conversation workspaces.
pub(crate) const DEFAULT_PROJECT_KEY: &str = "default";

/// Maximum sanitized key length before truncation with a hash suffix.
const MAX_KEY_LENGTH: usize = 120;
/// Length of the readable prefix kept when a key is hashed.
const HASHED_PREFIX_LENGTH: usize = 100;

/// Resolve the stable memory directory for one embedded aionrs session:
/// `<data_dir>/aionrs-memory/users/<user>/projects/<project>/memory`.
pub(crate) fn memory_dir_for(data_dir: &Path, user_id: &str, workspace: &str, is_custom_workspace: bool) -> PathBuf {
    let user = aionui_common::user_dir_name(user_id).unwrap_or_else(|_| sanitize_key(user_id));
    let project = project_key(workspace, is_custom_workspace);
    data_dir
        .join("aionrs-memory")
        .join("users")
        .join(user)
        .join("projects")
        .join(project)
        .join("memory")
}

/// Stable project key for a workspace.
///
/// Custom workspaces map to a sanitized workspace path (case-insensitive,
/// separator-normalized). Auto-provisioned workspaces always map to
/// [`DEFAULT_PROJECT_KEY`] so memory is shared across conversations.
pub(crate) fn project_key(workspace: &str, is_custom_workspace: bool) -> String {
    let trimmed = workspace.trim();
    if !is_custom_workspace || trimmed.is_empty() {
        return DEFAULT_PROJECT_KEY.to_owned();
    }
    let normalized = trimmed.replace('\\', "/");
    let normalized = normalized.trim_end_matches('/').to_ascii_lowercase();
    sanitize_key(&normalized)
}

fn sanitize_key(raw: &str) -> String {
    let mapped: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    let trimmed = mapped.trim_matches('-');
    let key = if trimmed.is_empty() {
        DEFAULT_PROJECT_KEY
    } else {
        trimmed
    };
    if key.len() <= MAX_KEY_LENGTH {
        return key.to_owned();
    }
    let prefix_end = key.floor_char_boundary(HASHED_PREFIX_LENGTH);
    format!("{}-{:016x}", &key[..prefix_end], fnv1a64(raw.as_bytes()))
}

fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

#[cfg(test)]
#[path = "memory_scope_test.rs"]
mod memory_scope_test;
