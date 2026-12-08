//! Git-based workspace snapshot service.
//!
//! Supports two modes:
//! - **git-repo**: directory already has `.git` — uses it directly.
//! - **snapshot**: no `.git` — creates a temporary git repo that tracks the
//!   workspace via a separate worktree.

mod helpers;

use aionui_common::FileChangeOperation;

use crate::error::FileError;
use dashmap::DashMap;
use git2::Repository;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::types::{CompareResult, SnapshotInfo, SnapshotMode};

use helpers::{
    SNAPSHOT_DIR_PREFIX, WorkspaceState, build_info, discard_single_file, init_snapshot_repo, list_branches, open_repo,
    parse_statuses, read_baseline, reset_single_file, resolve_workspace, snapshot_dir_is_live,
    stage_all_with_deletions, stage_single_file, temp_repo_path, unstage_all_files, unstage_single_file,
};

/// Leftover snapshot directories younger than this are never swept: a
/// directory is created before its lock is taken, so a concurrent cleanup must
/// leave a freshly made one alone (an initial commit over a large workspace can
/// take a while).
const SNAPSHOT_STALE_AFTER: Duration = Duration::from_secs(60 * 60);

/// Outcome of one cleanup sweep.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SnapshotCleanupStats {
    /// Directories removed.
    pub removed: usize,
    /// Bytes reclaimed (best effort; unreadable files count as 0).
    pub freed_bytes: u64,
}

// ---------------------------------------------------------------------------
// SnapshotService
// ---------------------------------------------------------------------------

/// Git-based workspace snapshot service.
pub struct SnapshotService {
    workspaces: DashMap<String, WorkspaceState>,
}

impl Default for SnapshotService {
    fn default() -> Self {
        Self::new()
    }
}

impl SnapshotService {
    pub fn new() -> Self {
        Self {
            workspaces: DashMap::new(),
        }
    }
}

/// Sweep `root` for stale snapshot directories. Split out from the public
/// method so tests can point it at a private directory instead of the real
/// system temp dir.
fn cleanup_stale_snapshots_in(root: &Path, stale_after: Duration, active: &[PathBuf]) -> SnapshotCleanupStats {
    let mut stats = SnapshotCleanupStats::default();
    let entries = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(e) => {
            tracing::warn!(root = %root.display(), error = %e, "Failed to read temp dir for snapshot cleanup");
            return stats;
        }
    };
    for entry in entries.flatten() {
        let name = match entry.file_name().into_string() {
            Ok(name) => name,
            Err(_) => continue,
        };
        if !name.starts_with(SNAPSHOT_DIR_PREFIX) {
            continue;
        }
        let path = entry.path();
        let metadata = match entry.metadata() {
            Ok(metadata) if metadata.is_dir() => metadata,
            Ok(_) => continue,
            Err(e) => {
                tracing::warn!(path = %path.display(), error = %e, "Failed to stat snapshot directory");
                continue;
            }
        };
        if active.iter().any(|active| active == &path) {
            continue;
        }
        match metadata.modified() {
            Ok(modified) => {
                if modified.elapsed().is_ok_and(|age| age < stale_after) {
                    continue;
                }
            }
            Err(e) => {
                tracing::warn!(path = %path.display(), error = %e, "Failed to read snapshot mtime");
                continue;
            }
        }
        match snapshot_dir_is_live(&path) {
            Ok(true) => {
                tracing::debug!(path = %path.display(), "Snapshot directory is in use; skipping");
                continue;
            }
            Ok(false) => {}
            Err(e) => {
                tracing::warn!(path = %path.display(), error = %e, "Failed to probe snapshot lock; skipping");
                continue;
            }
        }
        let freed = dir_size(&path);
        match std::fs::remove_dir_all(&path) {
            Ok(()) => {
                stats.removed += 1;
                stats.freed_bytes += freed;
                tracing::debug!(path = %path.display(), freed_bytes = freed, "Removed stale snapshot directory");
            }
            // `dispose` (or another instance) may have won the race; the
            // directory is gone either way.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                stats.removed += 1;
                stats.freed_bytes += freed;
            }
            Err(e) => {
                tracing::warn!(path = %path.display(), error = %e, "Failed to clean up stale snapshot directory");
            }
        }
    }
    tracing::info!(
        removed = stats.removed,
        freed_bytes = stats.freed_bytes,
        "Snapshot cleanup finished"
    );
    stats
}

/// Recursive size of a directory; unreadable entries count as 0.
fn dir_size(path: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    let mut total = 0;
    for entry in entries.flatten() {
        match entry.metadata() {
            Ok(metadata) if metadata.is_dir() => total += dir_size(&entry.path()),
            Ok(metadata) => total += metadata.len(),
            Err(_) => {}
        }
    }
    total
}

// ---------------------------------------------------------------------------
// Helper: get workspace state or return error
// ---------------------------------------------------------------------------

fn get_state(workspaces: &DashMap<String, WorkspaceState>, workspace: &str) -> Result<WorkspaceState, FileError> {
    workspaces
        .get(workspace)
        .map(|r| r.clone())
        .ok_or_else(|| FileError::BadRequest(format!("Workspace not initialized: {}", workspace)))
}

// ---------------------------------------------------------------------------
// ISnapshotService implementation
// ---------------------------------------------------------------------------

#[async_trait::async_trait]
impl crate::traits::ISnapshotService for SnapshotService {
    async fn init(&self, workspace: &str) -> Result<SnapshotInfo, FileError> {
        let ws = workspace.to_owned();

        // Check if already initialized
        if let Some(state) = self.workspaces.get(&ws) {
            let st = state.clone();
            return tokio::task::spawn_blocking(move || {
                let repo = open_repo(&st)?;
                Ok(build_info(st.mode, &repo))
            })
            .await
            .map_err(|e| FileError::Internal(format!("Blocking task failed: {}", e)))?;
        }

        let ws_clone = ws.clone();
        let result = tokio::task::spawn_blocking(move || {
            let canonical = resolve_workspace(&ws_clone)?;
            let canonical_str = canonical.to_string_lossy().to_string();

            let git_dir = canonical.join(".git");
            let (mode, repo_path, lock) = if git_dir.exists() {
                (SnapshotMode::GitRepo, canonical.clone(), None)
            } else {
                let temp = temp_repo_path(&canonical_str);
                let lock = init_snapshot_repo(&canonical, &temp)?;
                (SnapshotMode::Snapshot, temp, Some(std::sync::Arc::new(lock)))
            };

            let state = WorkspaceState {
                mode,
                repo_path: repo_path.clone(),
                workspace_path: canonical,
                lock,
            };

            let repo = Repository::open(&repo_path)
                .map_err(|e| FileError::Internal(format!("Failed to open repo after init: {}", e)))?;
            let info = build_info(mode, &repo);

            Ok::<(WorkspaceState, SnapshotInfo), FileError>((state, info))
        })
        .await
        .map_err(|e| FileError::Internal(format!("Blocking task failed: {}", e)))??;

        let (state, info) = result;
        self.workspaces.insert(ws, state);
        Ok(info)
    }

    async fn get_info(&self, workspace: &str) -> Result<SnapshotInfo, FileError> {
        let state = get_state(&self.workspaces, workspace)?;

        tokio::task::spawn_blocking(move || {
            let repo = open_repo(&state)?;
            Ok(build_info(state.mode, &repo))
        })
        .await
        .map_err(|e| FileError::Internal(format!("Blocking task failed: {}", e)))?
    }

    async fn compare(&self, workspace: &str) -> Result<CompareResult, FileError> {
        let state = get_state(&self.workspaces, workspace)?;

        tokio::task::spawn_blocking(move || {
            let repo = open_repo(&state)?;
            parse_statuses(&repo, &state.workspace_path)
        })
        .await
        .map_err(|e| FileError::Internal(format!("Blocking task failed: {}", e)))?
    }

    async fn get_baseline_content(&self, workspace: &str, file_path: &str) -> Result<Option<String>, FileError> {
        let state = get_state(&self.workspaces, workspace)?;
        let rel = file_path.to_owned();

        tokio::task::spawn_blocking(move || {
            let repo = open_repo(&state)?;
            read_baseline(&repo, &rel)
        })
        .await
        .map_err(|e| FileError::Internal(format!("Blocking task failed: {}", e)))?
    }

    async fn stage_file(&self, workspace: &str, file_path: &str) -> Result<(), FileError> {
        let state = get_state(&self.workspaces, workspace)?;
        let fp = file_path.to_owned();

        tokio::task::spawn_blocking(move || {
            let repo = open_repo(&state)?;
            stage_single_file(&repo, &fp)
        })
        .await
        .map_err(|e| FileError::Internal(format!("Blocking task failed: {}", e)))?
    }

    async fn stage_all(&self, workspace: &str) -> Result<(), FileError> {
        let state = get_state(&self.workspaces, workspace)?;

        tokio::task::spawn_blocking(move || {
            let repo = open_repo(&state)?;
            stage_all_with_deletions(&repo)
        })
        .await
        .map_err(|e| FileError::Internal(format!("Blocking task failed: {}", e)))?
    }

    async fn unstage_file(&self, workspace: &str, file_path: &str) -> Result<(), FileError> {
        let state = get_state(&self.workspaces, workspace)?;
        let fp = file_path.to_owned();

        tokio::task::spawn_blocking(move || {
            let repo = open_repo(&state)?;
            unstage_single_file(&repo, &fp)
        })
        .await
        .map_err(|e| FileError::Internal(format!("Blocking task failed: {}", e)))?
    }

    async fn unstage_all(&self, workspace: &str) -> Result<(), FileError> {
        let state = get_state(&self.workspaces, workspace)?;

        tokio::task::spawn_blocking(move || {
            let repo = open_repo(&state)?;
            unstage_all_files(&repo)
        })
        .await
        .map_err(|e| FileError::Internal(format!("Blocking task failed: {}", e)))?
    }

    async fn discard_file(
        &self,
        workspace: &str,
        file_path: &str,
        operation: FileChangeOperation,
    ) -> Result<(), FileError> {
        let state = get_state(&self.workspaces, workspace)?;
        let fp = file_path.to_owned();

        tokio::task::spawn_blocking(move || {
            let repo = open_repo(&state)?;
            discard_single_file(&repo, &state.workspace_path, &fp, operation)
        })
        .await
        .map_err(|e| FileError::Internal(format!("Blocking task failed: {}", e)))?
    }

    async fn reset_file(
        &self,
        workspace: &str,
        file_path: &str,
        operation: FileChangeOperation,
    ) -> Result<(), FileError> {
        let state = get_state(&self.workspaces, workspace)?;
        let fp = file_path.to_owned();

        tokio::task::spawn_blocking(move || {
            let repo = open_repo(&state)?;
            reset_single_file(&repo, &state.workspace_path, &fp, operation)
        })
        .await
        .map_err(|e| FileError::Internal(format!("Blocking task failed: {}", e)))?
    }

    async fn get_branches(&self, workspace: &str) -> Result<Vec<String>, FileError> {
        let state = get_state(&self.workspaces, workspace)?;

        tokio::task::spawn_blocking(move || {
            let repo = open_repo(&state)?;
            list_branches(&repo)
        })
        .await
        .map_err(|e| FileError::Internal(format!("Blocking task failed: {}", e)))?
    }

    async fn dispose(&self, workspace: &str) -> Result<(), FileError> {
        let state = match self.workspaces.remove(workspace) {
            Some((_, s)) => s,
            // Already disposed or never initialized -- idempotent
            None => return Ok(()),
        };

        if state.mode == SnapshotMode::Snapshot {
            let WorkspaceState {
                mode: _,
                repo_path,
                workspace_path: _,
                lock,
            } = state;
            // Windows refuses to delete a directory that still contains an open
            // handle, and this is our own lock file — release it first.
            drop(lock);
            tokio::task::spawn_blocking(move || {
                if repo_path.exists() {
                    match std::fs::remove_dir_all(&repo_path) {
                        Ok(()) => {}
                        // A concurrent cleanup may have removed it already.
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => {
                            return Err(FileError::Internal(format!(
                                "Failed to remove snapshot dir {}: {}",
                                repo_path.display(),
                                e
                            )));
                        }
                    }
                }
                Ok(())
            })
            .await
            .map_err(|e| FileError::Internal(format!("Blocking task failed: {}", e)))?
        } else {
            // git-repo mode: nothing to clean up
            Ok(())
        }
    }

    /// Remove leftover `aionui-snapshot-*` directories from the system temp
    /// dir. Run at startup and periodically. Blocking — call off the async
    /// runtime (e.g. `spawn_blocking`).
    ///
    /// A directory is removed only when ALL hold:
    /// - it is not one of this service's live workspaces,
    /// - its mtime is older than [`SNAPSHOT_STALE_AFTER`] (closes the window
    ///   between directory creation and lock acquisition),
    /// - its lock file can be locked exclusively, i.e. no live process (this
    ///   one or another AionCore instance) owns it.
    ///
    /// Stale directories are caches: `init_snapshot_repo` always wipes and
    /// rebuilds the directory for a workspace before using it, so removing one
    /// never loses a baseline that the next run would have read.
    fn cleanup_stale_snapshots(&self) -> SnapshotCleanupStats {
        let active: Vec<PathBuf> = self
            .workspaces
            .iter()
            .map(|entry| entry.value().repo_path.clone())
            .collect();
        cleanup_stale_snapshots_in(&std::env::temp_dir(), SNAPSHOT_STALE_AFTER, &active)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_snapshot_dir(root: &Path, name: &str) -> PathBuf {
        let dir = root.join(name);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("payload.bin"), vec![0u8; 1024]).unwrap();
        dir
    }

    #[test]
    fn cleanup_removes_unlocked_directories_and_keeps_locked_ones() {
        let root = tempfile::tempdir().unwrap();
        let stale = make_snapshot_dir(root.path(), "aionui-snapshot-stale");
        let live = make_snapshot_dir(root.path(), "aionui-snapshot-live");
        let unrelated = make_snapshot_dir(root.path(), "not-a-snapshot");

        // A live session holds this lock for the workspace's lifetime.
        let lock = helpers::acquire_snapshot_lock(&live).unwrap();

        let stats = cleanup_stale_snapshots_in(root.path(), Duration::ZERO, &[]);

        assert_eq!(stats.removed, 1);
        assert!(stats.freed_bytes >= 1024, "freed bytes must be counted");
        assert!(!stale.exists(), "an unlocked, stale directory must be removed");
        assert!(live.exists(), "a locked snapshot belongs to a live session");
        assert!(unrelated.exists(), "only aionui-snapshot-* is swept");
        drop(lock);
    }

    #[test]
    fn cleanup_leaves_fresh_directories_alone() {
        let root = tempfile::tempdir().unwrap();
        let fresh = make_snapshot_dir(root.path(), "aionui-snapshot-fresh");

        let stats = cleanup_stale_snapshots_in(root.path(), Duration::from_secs(3600), &[]);

        assert_eq!(stats.removed, 0, "a directory created just now is not stale");
        assert!(fresh.exists());
    }

    #[test]
    fn cleanup_skips_the_services_own_active_workspace() {
        let root = tempfile::tempdir().unwrap();
        let active = make_snapshot_dir(root.path(), "aionui-snapshot-active");

        let stats = cleanup_stale_snapshots_in(root.path(), Duration::ZERO, std::slice::from_ref(&active));

        assert_eq!(stats.removed, 0);
        assert!(active.exists());
    }
}
