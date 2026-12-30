//! `GitScmProvider` — the git implementation of [`IScmProvider`], in-process
//! via git2 (no external binary, so headless and cross-platform).
//!
//! Written against the git2 public API only; it shares no code with the
//! checkpoint snapshot service in `aionui-file`, which models a single
//! workspace and a temp-repo mode neither of which fits source control.
//!
//! git2 handles are synchronous and not `Send`, so every repository access runs
//! inside `spawn_blocking` and the handle never crosses an await point (the same
//! shape the filename-search walk uses).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use git2::{Delta, DiffOptions, ErrorClass, ErrorCode, Repository, Status, StatusOptions, StatusShow};

use super::error::ScmError;
use super::provider::{IScmProvider, IScmStaging, IScmWorktree};
use super::trash_sink::{PlatformTrash, TrashSink};
use super::types::{
    ContentRef, DiffContent, FileRef, RepoRef, ResolvedRoot, ScmActionFailure, ScmActionOutcome, ScmCapabilities,
    ScmCreatedWorktree, ScmHead, ScmRemovedWorktree, ScmRepository, ScmRepositoryState, ScmResource, ScmResourceState,
    ScmStatus, ScmWorktreeStatus, ScmWorktreeStatusReport,
};

/// Cap on resources in one status result.
///
/// Applies to untracked entries too, deliberately: scan cost tracks the number
/// of non-ignored files (tracked ∪ untracked), and an agent creating files in
/// bulk goes down exactly that path, so counting only tracked changes would
/// leave the real growth uncapped.
pub(super) const STATUS_RESOURCE_LIMIT: usize = 10_000;

/// Largest blob inlined into a diff before it is reported as truncated.
const DIFF_CONTENT_LIMIT: usize = 1 << 20;

/// Largest number of add/delete candidates for which rename detection is run.
///
/// Rename detection compares content similarity across every delete × add pair,
/// so its cost grows super-linearly in the number of candidates: measured on
/// this workspace at ~12ms for 100 renames, 109ms for 500, 366ms for 1000 and
/// ~1.0s for 3000, against ~12ms with detection off. Bulk moves are exactly the
/// case that would stall the panel, so past this many candidates the pass is
/// skipped and those files are reported as a delete plus a create — accurate,
/// just less informative than a rename.
const RENAME_DETECTION_CANDIDATE_LIMIT: usize = 400;

/// Registry entry: what the provider remembers per discovered repository.
///
/// Only the on-disk locations. Repository handles are reopened per operation
/// rather than cached, so nothing non-`Send` is held across awaits and a repo
/// replaced on disk cannot leave a stale handle behind.
#[derive(Debug, Clone)]
struct RepoEntry {
    /// Work-tree root (the pe root itself: one repo per pe at most).
    workdir: PathBuf,
    /// The **real** git directory. For a linked worktree or a submodule the
    /// `.git` entry beside the work tree is a file pointing elsewhere, so this is
    /// what a metadata watch must be armed on.
    git_dir: PathBuf,
    /// The pe identity this repository belongs to (for worktree error data).
    pe_id: String,
    /// Whether this entry is a linked worktree (REQ-053).
    is_worktree: bool,
}

/// git source-control provider.
pub struct GitScmProvider {
    /// Discovered repositories by opaque `repo_id`.
    repos: std::sync::RwLock<HashMap<String, RepoEntry>>,
    /// Where discarded untracked files go. Injectable so the "never delete
    /// outright" guarantee is testable; production always uses the platform trash.
    trash: Arc<dyn TrashSink>,
}

impl GitScmProvider {
    pub fn new() -> Self {
        Self::with_trash(Arc::new(PlatformTrash))
    }

    /// Build with a specific trash sink. Crate-internal: the outward contract
    /// takes no sink argument, so this exists for tests (and for a future
    /// platform override) without widening the public API.
    pub(super) fn with_trash(trash: Arc<dyn TrashSink>) -> Self {
        Self {
            repos: std::sync::RwLock::new(HashMap::new()),
            trash,
        }
    }

    /// Opaque `repo_id` for a discovered repository. Generation rule only —
    /// consumers must not parse it back.
    ///
    /// A pe root that is itself the repository has `relative_path == ""` and keeps
    /// the historical `scm:{pe_id}` form, so ids for the common one-repo-per-pe
    /// case are unchanged. A child repository discovered one level under a
    /// workspace root folds its `relative_path` in, keeping ids stable and unique
    /// across the children of one pe (which all share `pe_id`).
    fn repo_id_for(pe_id: &str, relative_path: &str) -> String {
        if relative_path.is_empty() {
            format!("scm:{pe_id}")
        } else {
            format!("scm:{pe_id}/{relative_path}")
        }
    }

    /// The real git directory of a discovered repository, for arming a metadata
    /// watch. `None` when the repository is not known.
    pub(super) fn git_dir_of(&self, repo: &RepoRef) -> Option<PathBuf> {
        self.repos
            .read()
            .expect("scm repo registry poisoned")
            .get(&repo.repo_id)
            .map(|entry| entry.git_dir.clone())
    }

    /// Drop a repository's cached workdir / git-dir handle. Called when the runtime
    /// releases a repository that has left every project, so a stale entry cannot
    /// outlive the repository it describes.
    pub(super) fn forget(&self, repo_id: &str) {
        self.repos.write().expect("scm repo registry poisoned").remove(repo_id);
    }

    /// Register a freshly created linked worktree so the next request in the
    /// same runtime can address it without a full re-discovery (REQ-053).
    pub(super) fn register_worktree(&self, repo_id: &str, workdir: PathBuf, git_dir: PathBuf, pe_id: &str) {
        self.repos.write().expect("scm repo registry poisoned").insert(
            repo_id.to_owned(),
            RepoEntry {
                workdir,
                git_dir,
                pe_id: pe_id.to_owned(),
                is_worktree: true,
            },
        );
    }

    fn entry(&self, repo: &RepoRef) -> Result<RepoEntry, ScmError> {
        self.repos
            .read()
            .expect("scm repo registry poisoned")
            .get(&repo.repo_id)
            .cloned()
            .ok_or_else(|| ScmError::UnknownRepository {
                repo_id: repo.repo_id.clone(),
            })
    }
}

impl Default for GitScmProvider {
    fn default() -> Self {
        Self::new()
    }
}

/// Display string for a repository/worktree working directory: keeps the path
/// as git2 reports it but drops the trailing separator git2 appends, so the
/// same directory compares equal whether it came from discovery or creation.
fn root_path_string(path: &Path) -> String {
    let normalized = path.to_string_lossy().replace('\\', "/");
    normalized.trim_end_matches('/').to_owned()
}

/// Map a git2 failure into the neutral taxonomy, tagged with the operation.
fn engine_error(context: &'static str, err: &git2::Error) -> ScmError {
    ScmError::OperationFailed {
        context,
        message: format!("{} (class={:?}, code={:?})", err.message(), err.class(), err.code()),
    }
}

/// Whether a failed `statuses()` call is the known stale-index writeback
/// failure, i.e. worth retrying without index writeback.
///
/// Two real causes: a read-only `.git` whose index is stale, and an
/// `index.lock` held by a concurrent git command. Both surface as a failure of
/// the whole call rather than a silent downgrade, so they must be caught
/// explicitly instead of being reported to the user as "source control broke".
fn is_index_writeback_failure(err: &git2::Error) -> bool {
    matches!(err.code(), ErrorCode::Locked)
        || matches!(err.class(), ErrorClass::Index | ErrorClass::Os | ErrorClass::Filesystem)
}

/// Classify one git status flag set into the neutral state plus its staged side.
///
/// Order matters and encodes the data-safety rule: conflicted and renamed are
/// recognized before the regular create/modify/delete folding, because folding
/// them into `modified` invites a user to stage or discard a conflict
/// resolution, or hides that a path changed.
fn classify(status: Status) -> Vec<(ScmResourceState, Option<bool>)> {
    if status.contains(Status::CONFLICTED) {
        return vec![(ScmResourceState::Conflicted, None)];
    }

    let mut out = Vec::new();

    // Index side (staged).
    if status.contains(Status::INDEX_RENAMED) {
        out.push((ScmResourceState::Renamed, Some(true)));
    } else if status.contains(Status::INDEX_NEW) {
        out.push((ScmResourceState::Created, Some(true)));
    } else if status.contains(Status::INDEX_DELETED) {
        out.push((ScmResourceState::Deleted, Some(true)));
    } else if status.intersects(Status::INDEX_MODIFIED | Status::INDEX_TYPECHANGE) {
        out.push((ScmResourceState::Modified, Some(true)));
    }

    // Work-tree side (unstaged). A file can appear on both sides at once — it
    // then yields two resources, which is how "staged and further edited" is
    // represented without a nested shape.
    if status.contains(Status::WT_RENAMED) {
        out.push((ScmResourceState::Renamed, Some(false)));
    } else if status.contains(Status::WT_NEW) {
        out.push((ScmResourceState::Created, Some(false)));
    } else if status.contains(Status::WT_DELETED) {
        out.push((ScmResourceState::Deleted, Some(false)));
    } else if status.intersects(Status::WT_MODIFIED | Status::WT_TYPECHANGE) {
        out.push((ScmResourceState::Modified, Some(false)));
    }

    out
}

/// Read head as the neutral model sees it: branch name, or detached.
fn read_head(repo: &Repository) -> Option<ScmHead> {
    match repo.head() {
        Ok(head) => {
            let detached = repo.head_detached().unwrap_or(false);
            Some(ScmHead {
                // git2 0.21: Reference::shorthand() returns Result (was Option in
                // 0.20). `.ok()` keeps the prior "unreadable/unborn head → None"
                // semantics — an unborn head is a normal state, not an error to log.
                name: head.shorthand().ok().map(str::to_owned),
                detached: detached.then_some(true),
            })
        }
        // Unborn head (fresh repo, no commit yet) is a normal state, not an
        // error: the repository exists and has a change list.
        Err(_) => Some(ScmHead::default()),
    }
}

/// The plain, `Send` data one opened repository contributes to discovery. Kept
/// free of git2 handles so it can cross the blocking-task boundary.
struct OpenedRepo {
    /// Directory name relative to the workspace root; empty for the root itself.
    relative_path: String,
    workdir: PathBuf,
    /// The repository's own git dir (`Repository::path`), what a watch arms on.
    git_dir: PathBuf,
    /// The shared common dir (`Repository::commondir`): for a linked worktree
    /// this is its primary repository's git dir, otherwise it equals `git_dir`.
    common_dir: PathBuf,
    is_worktree: bool,
    head: Option<ScmHead>,
}

/// Open a single path as a repository, returning its discovery data.
///
/// `Ok(None)` covers both "not a repository" and "bare repository": a bare repo
/// has no work tree and thus no change list to show, so surfacing it would only
/// yield a repo whose every operation fails. Any other git error propagates.
fn open_repo(path: &Path, relative_path: String) -> Result<Option<OpenedRepo>, git2::Error> {
    match Repository::open(path) {
        Ok(repo) => {
            let Some(workdir) = repo.workdir().map(Path::to_path_buf) else {
                tracing::debug!(?path, "scm discover: bare repository has no work tree, not surfaced");
                return Ok(None);
            };
            Ok(Some(OpenedRepo {
                relative_path,
                workdir,
                git_dir: repo.path().to_path_buf(),
                common_dir: repo.commondir().to_path_buf(),
                is_worktree: repo.is_worktree(),
                head: read_head(&repo),
            }))
        }
        Err(err) if matches!(err.code(), ErrorCode::NotFound) => Ok(None),
        Err(err) => Err(err),
    }
}

/// Read one level of `root`'s child directories and surface each that opens as a
/// repository. Never recurses. Skips dotfiles/hidden entries, non-directories,
/// and symlinks (a symlink is not descended into — it is not a child directory
/// of this workspace in any meaningful sense and could point anywhere).
///
/// A directory that fails to open as a repository is simply skipped; only a
/// hard read error on an individual child is logged. A `read_dir` failure on the
/// root yields an empty set rather than an error: an unreadable workspace root
/// is "no repositories here", consistent with the not-a-repository outcome.
fn discover_child_repos(root: &Path) -> Vec<OpenedRepo> {
    let entries = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(err) => {
            tracing::debug!(?root, error = %err, "scm discover: workspace root not readable");
            return vec![];
        }
    };

    let mut repos = vec![];
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        // Skip hidden entries (`.git`, `.DS_Store`, editor dirs, …).
        if name.starts_with('.') {
            continue;
        }
        // `file_type` does not follow symlinks, so a symlinked directory reports
        // as a symlink and is excluded here.
        match entry.file_type() {
            Ok(ft) if ft.is_dir() => {}
            Ok(_) => continue,
            Err(err) => {
                tracing::debug!(?name, error = %err, "scm discover: child file_type failed, skipping");
                continue;
            }
        }
        match open_repo(&entry.path(), name.to_owned()) {
            Ok(Some(opened)) => repos.push(opened),
            Ok(None) => {}
            Err(err) => {
                tracing::debug!(?name, error = %err, "scm discover: child open failed, skipping");
            }
        }
    }
    repos
}

/// A path key for worktree/primary matching that tolerates macOS realpath and
/// case differences. Falls back to the raw path when canonicalization fails
/// (e.g. a transient race), which at worst misses a link and renders the
/// worktree at the outer level — never a wrong match.
fn canonical_key(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// The path of `target` relative to `root_key`, as a normalized forward-slash
/// string, or `None` when `target` is not strictly inside `root_key`. Both sides
/// are canonicalized before comparison (macOS realpath/case tolerance, matching
/// `canonical_key`). Returns `None` for the root itself (empty relative) and for
/// any path that would need `..` or a root/prefix component to reach: a surfaced
/// repository must be a clean descendant, expressible as a pe-relative `FileRef`
/// (`FileRef.relative_path` is pe-anchored — no `..`, no absolute — by contract).
fn pe_relative_path(root_key: &Path, target: &Path) -> Option<String> {
    let target_key = canonical_key(target);
    let rel = target_key.strip_prefix(root_key).ok()?;
    let mut parts = vec![];
    for comp in rel.components() {
        match comp {
            std::path::Component::Normal(segment) => parts.push(segment.to_str()?.to_owned()),
            // `..`, a root, or a Windows prefix cannot occur inside a strict
            // descendant; treat any of them as "not representable" rather than
            // fabricating a path that violates the FileRef contract.
            _ => return None,
        }
    }
    if parts.is_empty() {
        return None;
    }
    Some(parts.join("/"))
}

/// Enumerate the linked worktrees of the repository at `repo_path`, surfacing each
/// whose work tree lives inside `pe_root_key` (a canonicalized pe root).
///
/// A worktree outside the pe root is skipped with a log: it has no pe-relative
/// path, and every SCM identity (a repo root, a resource file) is pe-anchored by
/// contract, so it cannot be represented. This is why the enumeration is bounded
/// to the pe subtree rather than surfacing every worktree git knows.
///
/// The worktree set is asked from git (`Repository::worktrees`), never scanned
/// from the filesystem, so a submodule or nested repository is never mistaken for
/// a worktree — and worktrees the one-level child walk cannot reach (deeper than
/// one level, or behind a dot-directory such as `.worktrees/`) are still found.
///
/// Any failure — an unreadable set, a pruned/locked entry, a path that no longer
/// opens, a transient race — drops that entry and keeps discovery going: a
/// worktree is an enrichment, never a reason to fail the primary's discovery.
fn enumerate_linked_worktrees(repo_path: &Path, pe_root_key: &Path) -> Vec<OpenedRepo> {
    let repo = match Repository::open(repo_path) {
        Ok(repo) => repo,
        Err(err) => {
            tracing::debug!(?repo_path, error = %err, "scm discover: reopen for worktree enumeration failed, skipping");
            return vec![];
        }
    };
    let names = match repo.worktrees() {
        Ok(names) => names,
        Err(err) => {
            tracing::debug!(?repo_path, error = %err, "scm discover: worktree list failed, skipping");
            return vec![];
        }
    };

    let mut out = vec![];
    for entry in names.iter() {
        // `StringArray::iter` yields `Result<Option<&str>, _>`: an iteration error
        // or a non-UTF-8 name is skipped (neither can address a pe-relative path).
        let Ok(Some(name)) = entry else {
            continue;
        };
        let worktree = match repo.find_worktree(name) {
            Ok(worktree) => worktree,
            Err(err) => {
                tracing::debug!(name, error = %err, "scm discover: find_worktree failed, skipping");
                continue;
            }
        };
        let wt_path = worktree.path();
        let Some(relative_path) = pe_relative_path(pe_root_key, wt_path) else {
            tracing::debug!(
                name,
                ?wt_path,
                "scm discover: linked worktree lives outside the pe root, not surfaced"
            );
            continue;
        };
        match open_repo(wt_path, relative_path) {
            Ok(Some(opened)) => out.push(opened),
            // A pruned, bare, or already-gone worktree opens to nothing.
            Ok(None) => {}
            Err(err) => {
                tracing::debug!(name, error = %err, "scm discover: worktree open failed, skipping");
            }
        }
    }
    out
}

/// Drop repeated repositories by canonicalized work-tree path, keeping the first.
///
/// A linked worktree can be reached two ways in one discovery — enumerated from
/// its primary, and (in the workspace-container case) also walked as an immediate
/// child directory — and both carry the same work tree. Keeping the first
/// preserves the child walk's `relative_path`, which for an immediate-child
/// worktree equals the enumerated one anyway.
fn dedup_by_workdir(opened: &mut Vec<OpenedRepo>) {
    let mut seen = std::collections::HashSet::new();
    opened.retain(|o| seen.insert(canonical_key(&o.workdir)));
}

/// Run one `statuses()` pass, with the stale-index fallback.
///
/// Index writeback is on by default because without it a single external
/// mtime-churning pass (touch, build output, unpack, rsync) makes every later
/// recompute read all file contents, and that does not self-heal. When
/// writeback itself is impossible, the call is retried read-only: the resource
/// list is identical, only the timing degrades, and the degradation is logged
/// and reported rather than hidden.
fn collect_status(repo: &Repository) -> Result<(Vec<ScmResource>, bool, bool, Option<ScmHead>), ScmError> {
    // Read head in the same blocking pass that computes the change list: a
    // checkout moves head, and the status frame is the only frame the refresh
    // path emits, so head must ride along with it or a branch switch never
    // reaches the client (see `ScmStatus::head`).
    let head = read_head(repo);
    // First pass without rename detection: it is the cheap one, and its
    // add/delete count is exactly the input size rename detection would work on.
    let (probe, degraded) = match run_statuses(repo, true, false) {
        Ok(s) => (s, false),
        Err(err) if is_index_writeback_failure(&err) => {
            tracing::warn!(
                error = %err.message(),
                class = ?err.class(),
                code = ?err.code(),
                "scm status: index writeback failed, retrying without it (degraded: recompute stays slow \
                 until the index can be refreshed — read-only .git or a concurrent git holding index.lock)"
            );
            (
                run_statuses(repo, false, false).map_err(|e| engine_error("status", &e))?,
                true,
            )
        }
        Err(err) => return Err(engine_error("status", &err)),
    };

    // Rename detection only has work to do when something was added and
    // something removed; running it on a bulk move is what costs seconds.
    let candidates = probe
        .iter()
        .filter(|e| {
            e.status()
                .intersects(Status::INDEX_NEW | Status::INDEX_DELETED | Status::WT_NEW | Status::WT_DELETED)
        })
        .count();
    let detect_renames = candidates > 0 && candidates <= RENAME_DETECTION_CANDIDATE_LIMIT;
    if candidates > RENAME_DETECTION_CANDIDATE_LIMIT {
        tracing::info!(
            candidates,
            limit = RENAME_DETECTION_CANDIDATE_LIMIT,
            "scm status: skipping rename detection, too many add/delete candidates \
             (renames surface as delete + create)"
        );
    }

    let statuses_owned = if detect_renames {
        // Writeback already happened (or was proven impossible) in the probe, so
        // this pass never needs it again.
        run_statuses(repo, false, true).map_err(|e| engine_error("status", &e))?
    } else {
        probe
    };

    let mut resources = Vec::new();
    let mut truncated = false;

    for entry in statuses_owned.iter() {
        // git2 0.21: StatusEntry::path() returns Result (was Option in 0.20).
        // `.ok()` keeps the prior "non-UTF-8 path → skip" behavior; the Err case
        // is exactly the non-UTF-8 path we already warn-and-skip.
        let Some(path) = entry.path().ok() else {
            // Non-UTF-8 path: skipped rather than lossily rendered, since a
            // mangled path would not round-trip back to a real file.
            tracing::warn!("scm status: skipping entry with non-UTF-8 path");
            continue;
        };
        // The wire contract says `relative_path` is `/`-separated, and libgit2
        // stores repo paths that way on every platform (it converts `\` to `/` on
        // input, see git2's `path_to_repo_path`). So this is reported, not
        // rewritten: a blind `\` → `/` substitution would corrupt the identity of
        // files whose *name* legitimately contains a backslash, which is valid on
        // Linux and macOS. If this ever fires, the fix belongs at whichever layer
        // actually produced the separator — not silently here.
        if path.contains('\\') {
            tracing::warn!(
                repo_relative_path = %path,
                "scm status: path contains a backslash where the contract expects `/`-separated \
                 segments; reporting as-is (see cross-platform checklist)"
            );
        }
        // For a rename, `entry.path()` is the OLD path; the current path lives in
        // the delta's new_file. Reporting the old path as the resource identity
        // would point the UI at a file that no longer exists, so the two are
        // taken from the delta explicitly.
        //
        // Each side is filtered **before** choosing between them: a file can carry a
        // non-rename change on the index side and a rename on the work-tree side
        // (stage an edit, then move the file). Selecting first and filtering after
        // would take the index delta merely because it exists, then discard it for
        // not being a rename — losing the rename sitting on the other side, and with
        // it the file's real current path.
        let rename_of = |delta: git2::DiffDelta<'_>| {
            let from = delta.old_file().path()?.to_string_lossy().into_owned();
            let to = delta.new_file().path()?.to_string_lossy().into_owned();
            Some((from, to))
        };
        let rename_pair = entry
            .head_to_index()
            .filter(|d| d.status() == Delta::Renamed)
            .and_then(rename_of)
            .or_else(|| {
                entry
                    .index_to_workdir()
                    .filter(|d| d.status() == Delta::Renamed)
                    .and_then(rename_of)
            });
        let current_path = rename_pair.as_ref().map_or(path, |(_, to)| to.as_str());
        let rename_from = rename_pair.as_ref().map(|(from, _)| from.clone());

        for (state, staged) in classify(entry.status()) {
            if resources.len() >= STATUS_RESOURCE_LIMIT {
                truncated = true;
                break;
            }
            resources.push(ScmResource {
                file: FileRef {
                    pe_id: String::new(), // filled by the caller, which owns identity
                    relative_path: current_path.to_owned(),
                },
                repo_relative_path: current_path.to_owned(),
                state,
                staged,
                rename_from: matches!(state, ScmResourceState::Renamed)
                    .then(|| rename_from.clone())
                    .flatten(),
            });
        }
        if truncated {
            break;
        }
    }

    Ok((resources, truncated, degraded, head))
}

fn run_statuses(
    repo: &Repository,
    update_index: bool,
    detect_renames: bool,
) -> Result<git2::Statuses<'_>, git2::Error> {
    let mut opts = StatusOptions::new();
    opts.show(StatusShow::IndexAndWorkdir)
        .include_untracked(true)
        .recurse_untracked_dirs(true)
        .include_ignored(false)
        .include_unmodified(false)
        .renames_head_to_index(detect_renames)
        .renames_index_to_workdir(detect_renames)
        .update_index(update_index);
    repo.statuses(Some(&mut opts))
}

/// Read a blob at one anchor. `None` = the file has no version there.
fn read_at(repo: &Repository, rel: &str, at: ContentRef) -> Result<Option<Vec<u8>>, ScmError> {
    let path = Path::new(rel);
    match at {
        ContentRef::Working => {
            let Some(workdir) = repo.workdir() else {
                return Err(ScmError::OperationFailed {
                    context: "original",
                    message: "bare repository has no work tree".to_owned(),
                });
            };
            match std::fs::read(workdir.join(path)) {
                Ok(bytes) => Ok(Some(bytes)),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(err) => Err(ScmError::Io {
                    path: rel.to_owned(),
                    message: err.to_string(),
                }),
            }
        }
        ContentRef::Staged => {
            let index = repo.index().map_err(|e| engine_error("original", &e))?;
            if let Some(entry) = index.get_path(path, 0) {
                let blob = repo.find_blob(entry.id).map_err(|e| engine_error("original", &e))?;
                return Ok(Some(blob.content().to_vec()));
            }
            // No resolved entry. Two very different situations share that shape, and
            // conflating them produces wrong output rather than an error:
            //
            //  * the file simply is not staged — "no content here" is the truthful
            //    answer, and callers render it as an addition;
            //  * the file is **conflicted**, so the index holds the three sides of
            //    the conflict instead of one resolved version. There is no "staged
            //    version" to return, and answering "no content" would let a diff
            //    against it read as *the whole file was deleted* while the file sits
            //    intact on disk.
            //
            // The second case is therefore refused, with the same meaning the
            // actions use for conflicted resources: not now, resolve the conflict
            // first.
            let conflicted = [1, 2, 3].iter().any(|stage| index.get_path(path, *stage).is_some());
            if conflicted {
                return Err(ScmError::OpaqueResource { path: rel.to_owned() });
            }
            Ok(None)
        }
        ContentRef::Committed => {
            let Ok(head) = repo.head() else {
                return Ok(None); // unborn head: nothing committed yet
            };
            let tree = head.peel_to_tree().map_err(|e| engine_error("original", &e))?;
            match tree.get_path(path) {
                Ok(entry) => {
                    let blob = repo.find_blob(entry.id()).map_err(|e| engine_error("original", &e))?;
                    Ok(Some(blob.content().to_vec()))
                }
                Err(err) if err.code() == ErrorCode::NotFound => Ok(None),
                Err(err) => Err(engine_error("original", &err)),
            }
        }
    }
}

/// Build a unified patch between two anchors for one file.
fn diff_between(repo: &Repository, rel: &str, from: ContentRef, to: ContentRef) -> Result<DiffContent, ScmError> {
    let old = read_at(repo, rel, from)?;
    let new = read_at(repo, rel, to)?;

    let is_binary = |b: &Vec<u8>| b.contains(&0);
    if old.as_ref().is_some_and(is_binary) || new.as_ref().is_some_and(is_binary) {
        return Ok(DiffContent {
            binary: true,
            ..DiffContent::default()
        });
    }
    if old.as_ref().is_some_and(|b| b.len() > DIFF_CONTENT_LIMIT)
        || new.as_ref().is_some_and(|b| b.len() > DIFF_CONTENT_LIMIT)
    {
        return Ok(DiffContent {
            truncated: true,
            ..DiffContent::default()
        });
    }

    let mut patch = String::new();
    let mut opts = DiffOptions::new();
    git2::Patch::from_buffers(
        old.as_deref().unwrap_or_default(),
        Some(Path::new(rel)),
        new.as_deref().unwrap_or_default(),
        Some(Path::new(rel)),
        Some(&mut opts),
    )
    .and_then(|mut p| {
        p.print(&mut |_, _, line| {
            match line.origin() {
                '+' | '-' | ' ' => patch.push(line.origin()),
                _ => {}
            }
            patch.push_str(&String::from_utf8_lossy(line.content()));
            true
        })
    })
    .map_err(|e| engine_error("diff", &e))?;

    Ok(DiffContent {
        patch: Some(patch),
        ..DiffContent::default()
    })
}

/// Restore tracked files to their committed content and send untracked ones to
/// the system trash.
///
/// Untracked files are never unlinked: a discard that permanently destroys a
/// file the version-control system has no copy of is unrecoverable, so the
/// platform trash is the floor.
fn revert_paths(repo: &Repository, rels: &[String], trash: &dyn TrashSink) -> Result<Vec<(usize, String)>, ScmError> {
    let Some(workdir) = repo.workdir().map(Path::to_path_buf) else {
        return Err(ScmError::OperationFailed {
            context: "revert",
            message: "bare repository has no work tree".to_owned(),
        });
    };

    // One scan for the whole request; consulted per file below.
    let rename_sources = rename_sources(repo);

    // Indices into `rels`, so a failure can be reported against the exact request
    // item it came from.
    let mut tracked: Vec<(usize, &String)> = Vec::new();
    let mut to_trash: Vec<(usize, PathBuf)> = Vec::new();
    // Renames: (request index, path it came from, absolute path it moved to).
    let mut renamed: Vec<(usize, String, PathBuf)> = Vec::new();

    for (index, rel) in rels.iter().enumerate() {
        let status = repo
            .status_file(Path::new(rel.as_str()))
            .map_err(|e| engine_error("revert", &e))?;

        // Same opaque rule the status model states: a conflicted resource offers
        // no action, because acting on it can destroy a half-finished resolution.
        if classify(status).first().is_some_and(|(state, _)| state.is_opaque()) {
            return Err(ScmError::OpaqueResource { path: rel.clone() });
        }

        // A rename is reported to clients as **one** resource, so discarding it has
        // to undo the whole move: bring back the path the file came from, and send
        // the path it moved to through the trash. Treating the new path as a plain
        // untracked creation — which is what its raw flags look like — would trash
        // it and leave the old path missing, i.e. lose the file from both places
        // while reporting success.
        if let Some(from) = rename_sources.get(rel.as_str()) {
            renamed.push((index, from.clone(), workdir.join(rel)));
            continue;
        }

        if status.contains(Status::WT_NEW) && !status.intersects(Status::INDEX_NEW) {
            to_trash.push((index, workdir.join(rel)));
        } else {
            tracked.push((index, rel));
        }
    }

    // Failures are collected, not returned early: the files in one request are
    // independent, and stopping midway would leave earlier ones already changed
    // while telling the caller only "failed".
    let mut failed: Vec<(usize, String)> = Vec::new();

    if !tracked.is_empty() {
        // Restored from the **index**, not from the last commit.
        //
        // This is what discarding a working-tree change means, and it matches the
        // version-control system's own behaviour: restoring from the index drops
        // the unstaged edit and keeps whatever was staged, whereas restoring from
        // the last commit would additionally throw away the staged version — and
        // doing that *without* also updating the index produces a state the engine
        // itself never creates: work tree at the commit, index still holding the
        // staged version, so the file shows changes on **both** sides and the
        // change count does not go down even though the user asked to discard.
        //
        // For a file whose staged version equals the committed one — the common
        // case — the two sources are identical, so this needs no special casing.
        //
        // Checked out one at a time so one unreadable path does not cost the other
        // files their restore.
        for (index, rel) in &tracked {
            let mut builder = git2::build::CheckoutBuilder::new();
            builder.force().remove_untracked(false).update_index(false);
            builder.path(rel.as_str());
            // `None` = the repository's own index.
            if let Err(err) = repo.checkout_index(None, Some(&mut builder)) {
                failed.push((*index, err.message().to_owned()));
            }
        }
    }

    // Undo each rename as the pair it is: restore the source, then remove the
    // destination. Source first, so a failure to restore leaves the file present at
    // its new path rather than at neither.
    for (index, from, to) in renamed {
        let mut builder = git2::build::CheckoutBuilder::new();
        builder.force().remove_untracked(false).update_index(false);
        builder.path(from.as_str());
        // From HEAD, not the index: a staged rename has removed the source from the
        // index, so the index has nothing to restore it from.
        let restored = match repo.head().and_then(|h| h.peel(git2::ObjectType::Commit)) {
            Ok(obj) => repo
                .checkout_tree(&obj, Some(&mut builder))
                .map_err(|err| err.message().to_owned()),
            Err(err) => Err(err.message().to_owned()),
        };
        if let Err(message) = restored {
            failed.push((index, format!("restoring {from} failed: {message}")));
            continue;
        }
        if let Err(message) = trash.trash(&to) {
            failed.push((index, format!("move to trash failed: {message}")));
        }
    }

    for (index, path) in to_trash {
        // Never swallowed and never followed by a delete: a failed trash move must
        // leave the file in place.
        if let Err(message) = trash.trash(&path) {
            failed.push((index, format!("move to trash failed: {message}")));
        }
    }

    Ok(failed)
}

/// Every rename in the repository, as `destination -> source`.
///
/// Built in **one** pass and consulted from memory afterwards. Two reasons, and
/// both matter:
///
///  * Correctness. Scanning per file invites the mistake of aborting the scan on
///    the first entry that is not a rename — `?` inside such a loop returns from
///    the whole function, not just that iteration, so a single unrelated modified
///    file would hide every rename behind it. Here non-renames are simply skipped.
///  * Cost. A repository-wide status is not cheap, and doing one per requested
///    file turns a multi-file discard into as many full scans as there are files.
fn rename_sources(repo: &Repository) -> HashMap<String, String> {
    let mut opts = StatusOptions::new();
    opts.show(StatusShow::IndexAndWorkdir)
        .include_untracked(true)
        .recurse_untracked_dirs(true)
        .renames_head_to_index(true)
        .renames_index_to_workdir(true);
    let Ok(statuses) = repo.statuses(Some(&mut opts)) else {
        return HashMap::new();
    };

    let mut sources = HashMap::new();
    for entry in statuses.iter() {
        // Each side is checked independently, and anything that is not a rename is
        // skipped rather than ending the scan.
        let pair = entry
            .head_to_index()
            .filter(|d| d.status() == Delta::Renamed)
            .or_else(|| entry.index_to_workdir().filter(|d| d.status() == Delta::Renamed));
        let Some(pair) = pair else { continue };
        let (Some(from), Some(to)) = (pair.old_file().path(), pair.new_file().path()) else {
            continue;
        };
        sources.insert(to.to_string_lossy().into_owned(), from.to_string_lossy().into_owned());
    }
    sources
}

/// Pair per-file failures back with the identities the caller passed in.
///
/// The engine works in repository-relative paths; the outward result must speak
/// the same `{ pe_id, relative_path }` identity the caller used, so failures are
/// carried back by **position** in the request rather than re-derived or matched
/// by path.
///
/// Position, not path, because the identity must be exactly the one the caller
/// sent: a path-based lookup can miss (duplicate entries, any normalisation the
/// engine applies) and would then have to invent something, and an invented
/// identity — a blank `pe_id`, say — matches nothing on the client and silently
/// turns "this file failed" into "something failed, unclear what". Every engine
/// site derives its index from the same request slice, so an out-of-range index
/// means an internal invariant broke; that is reported as a whole-request failure
/// instead of being papered over.
fn outcome_of(files: &[FileRef], failed: Vec<(usize, String)>) -> Result<ScmActionOutcome, ScmError> {
    let mut failures = Vec::with_capacity(failed.len());
    for (index, reason) in failed {
        let Some(file) = files.get(index) else {
            debug_assert!(false, "failure index {index} out of range for {} files", files.len());
            return Err(ScmError::OperationFailed {
                context: "action_result",
                message: format!(
                    "internal: failure index {index} out of range for {} requested files",
                    files.len()
                ),
            });
        };
        failures.push(ScmActionFailure {
            file: file.clone(),
            reason,
        });
    }
    Ok(ScmActionOutcome { failed: failures })
}

/// Open the repository for one operation, on a blocking thread.
///
/// Every git2 access funnels through here so no `Repository` (not `Send`) is
/// ever held across an await.
async fn with_repo<T, F>(workdir: PathBuf, context: &'static str, f: F) -> Result<T, ScmError>
where
    T: Send + 'static,
    F: FnOnce(&Repository) -> Result<T, ScmError> + Send + 'static,
{
    tokio::task::spawn_blocking(move || {
        let repo = Repository::open(&workdir).map_err(|e| engine_error(context, &e))?;
        f(&repo)
    })
    .await
    .map_err(|err| ScmError::OperationFailed {
        context,
        message: format!("blocking task failed: {err}"),
    })?
}

/// Validate the requested anchors against this provider's capabilities.
///
/// git has a staging area, so `Staged` is always allowed here; the check exists
/// so the rule lives with the contract rather than only in a provider that
/// happens to support it.
fn check_anchor(caps: ScmCapabilities, anchor: ContentRef) -> Result<(), ScmError> {
    if matches!(anchor, ContentRef::Staged) && !caps.staging {
        return Err(ScmError::unsupported_staged_anchor());
    }
    Ok(())
}

#[async_trait]
impl IScmProvider for GitScmProvider {
    fn provider_id(&self) -> &str {
        "git"
    }

    fn capabilities(&self) -> ScmCapabilities {
        ScmCapabilities {
            staging: true,
            local_branches: true,
            // Stage 2: the engine could serve these (revwalk / network), but the
            // contract must not advertise what the protocol does not expose yet.
            history_graph: false,
            remote_ops: false,
            // REQ-053: worktree create/remove/status is implemented below.
            worktree: true,
        }
    }

    fn worktree(&self) -> Option<&dyn IScmWorktree> {
        Some(self)
    }

    async fn discover(&self, root: &ResolvedRoot) -> Result<Vec<ScmRepository>, ScmError> {
        let root_path = PathBuf::from(&root.absolute_path);
        let discover_children = root.discover_children;

        // All git access happens in one blocking pass: opening the root, and —
        // only when the root is not itself a repository and the policy allows —
        // reading one level of child directories and opening each. The closure
        // returns just the plain data each surfaced repository needs; identity
        // and registry insertion stay on the async side.
        let opened = tokio::task::spawn_blocking(move || -> Result<Vec<OpenedRepo>, git2::Error> {
            let pe_root_key = canonical_key(&root_path);

            // Base set. `open` (not `discover`): a root is at most one repo — never
            // walk up to a parent repository, never enumerate nested ones. A
            // submodule is therefore never mis-captured, since we never descend
            // into a repo.
            let mut opened = if let Some(root_repo) = open_repo(&root_path, String::new())? {
                vec![root_repo]
            } else if discover_children {
                // The root itself is not a repository: relax by exactly one level
                // and surface each immediate child directory that is a repository.
                discover_child_repos(&root_path)
            } else {
                vec![]
            };

            // Enrich: also surface each surfaced repo's linked worktrees that live
            // inside the pe root tree. The worktree set comes from git, not a
            // filesystem scan, so this reaches worktrees the child walk never would
            // (deeper than one level, or behind a dot-directory like `.worktrees/`)
            // while still never mis-capturing a submodule or nested repo. Bounded
            // to the pe subtree because a worktree outside it has no pe-relative
            // `FileRef` (see `enumerate_linked_worktrees`).
            let mut worktrees = vec![];
            for repo in &opened {
                if repo.is_worktree {
                    continue;
                }
                worktrees.extend(enumerate_linked_worktrees(&repo.workdir, &pe_root_key));
            }
            opened.extend(worktrees);
            // A worktree can be both enumerated and (in the container case) walked
            // as a child; surface it once.
            dedup_by_workdir(&mut opened);
            Ok(opened)
        })
        .await
        .map_err(|err| ScmError::OperationFailed {
            context: "discover",
            message: format!("blocking task failed: {err}"),
        })?
        .map_err(|e| engine_error("discover", &e))?;

        // Index surfaced repositories by their common directory so a linked
        // worktree can point at its primary repository when the primary is also
        // in view. Keyed by canonicalized common dir: macOS reports symlinked and
        // case-variant paths that only agree after realpath resolution (see
        // `watch.rs`). A non-worktree's `path()` equals its `commondir()`, so this
        // maps "primary common dir" → its repo_id.
        let common_to_repo_id: HashMap<PathBuf, String> = opened
            .iter()
            .filter(|o| !o.is_worktree)
            .map(|o| {
                (
                    canonical_key(&o.git_dir),
                    Self::repo_id_for(&root.pe_id, &o.relative_path),
                )
            })
            .collect();

        let caps = self.capabilities();
        let mut repos = Vec::with_capacity(opened.len());
        for o in opened {
            let repo_id = Self::repo_id_for(&root.pe_id, &o.relative_path);
            let worktree_of = if o.is_worktree {
                // Match by real git directory, never by path text: the primary's
                // gitdir is this worktree's common dir.
                common_to_repo_id.get(&canonical_key(&o.common_dir)).cloned()
            } else {
                None
            };

            self.repos.write().expect("scm repo registry poisoned").insert(
                repo_id.clone(),
                RepoEntry {
                    workdir: o.workdir.clone(),
                    git_dir: o.git_dir,
                    pe_id: root.pe_id.clone(),
                    is_worktree: o.is_worktree,
                },
            );

            // A child repository is a repository found *inside* the pe root, not
            // the pe root itself, so the entry's own name (`pe_name`) does not
            // apply to it; only the pe root (relative_path == "") carries it.
            let is_child = !o.relative_path.is_empty();
            repos.push(ScmRepository {
                repo_id,
                provider_id: self.provider_id().to_owned(),
                root: FileRef {
                    pe_id: root.pe_id.clone(),
                    relative_path: o.relative_path.clone(),
                },
                label: if is_child {
                    o.relative_path.clone()
                } else {
                    root.label.clone()
                },
                // Passed through untouched for the pe root: identity resolution
                // already decided whether the entry has a name of its own, and the
                // provider must not second-guess it.
                pe_name: if is_child { None } else { root.pe_name.clone() },
                head: o.head,
                is_worktree: o.is_worktree,
                worktree_of,
                root_path: Some(root_path_string(&o.workdir)),
                worktree_used_by: None,
                worktree_status: None,
                capabilities: caps,
                state: ScmRepositoryState::Idle,
            });
        }

        Ok(repos)
    }

    async fn status(&self, repo: &RepoRef) -> Result<ScmStatus, ScmError> {
        let entry = self.entry(repo)?;
        // Identity is deliberately left unassembled: a provider knows only
        // repository-relative paths, and pe identity comes from the resolved root,
        // so the orchestration layer owns it (`formal/runtime/source-control.md`).
        // Resources therefore carry an empty `pe_id` until that layer fills it.
        let (resources, truncated, degraded, head) = with_repo(entry.workdir, "status", collect_status).await?;

        if truncated {
            tracing::info!(
                repo_id = %repo.repo_id,
                limit = STATUS_RESOURCE_LIMIT,
                "scm status: resource list truncated at limit"
            );
        }

        Ok(ScmStatus {
            repository: repo.clone(),
            resources,
            head,
            // Left at zero: allocating the sequence is the orchestration layer's
            // job, inside the critical section that serializes recomputes.
            seq: 0,
            truncated,
            degraded,
        })
    }

    async fn diff(
        &self,
        repo: &RepoRef,
        file: &FileRef,
        from: ContentRef,
        to: ContentRef,
    ) -> Result<DiffContent, ScmError> {
        check_anchor(self.capabilities(), from)?;
        check_anchor(self.capabilities(), to)?;
        let entry = self.entry(repo)?;
        let rel = file.relative_path.clone();
        with_repo(entry.workdir, "diff", move |r| diff_between(r, &rel, from, to)).await
    }

    async fn original(&self, repo: &RepoRef, file: &FileRef, at: ContentRef) -> Result<Option<Vec<u8>>, ScmError> {
        check_anchor(self.capabilities(), at)?;
        let entry = self.entry(repo)?;
        let rel = file.relative_path.clone();
        with_repo(entry.workdir, "original", move |r| read_at(r, &rel, at)).await
    }

    async fn revert(&self, repo: &RepoRef, files: &[FileRef]) -> Result<ScmActionOutcome, ScmError> {
        let entry = self.entry(repo)?;
        let rels: Vec<String> = files.iter().map(|f| f.relative_path.clone()).collect();
        let trash = Arc::clone(&self.trash);
        let failed = with_repo(entry.workdir, "revert", move |r| revert_paths(r, &rels, trash.as_ref())).await?;
        outcome_of(files, failed)
    }

    fn staging(&self) -> Option<&dyn IScmStaging> {
        Some(self)
    }
}

#[async_trait]
impl IScmStaging for GitScmProvider {
    async fn stage(&self, repo: &RepoRef, files: &[FileRef]) -> Result<ScmActionOutcome, ScmError> {
        let entry = self.entry(repo)?;
        let rels: Vec<String> = files.iter().map(|f| f.relative_path.clone()).collect();

        let failed = with_repo(entry.workdir, "stage", move |r| {
            let mut index = r.index().map_err(|e| engine_error("stage", &e))?;
            // Pre-check every file before touching the index, so a conflicted
            // selection is refused without half-staging the rest.
            for rel in &rels {
                let status = r
                    .status_file(Path::new(rel.as_str()))
                    .map_err(|e| engine_error("stage", &e))?;
                if classify(status).first().is_some_and(|(state, _)| state.is_opaque()) {
                    return Err(ScmError::OpaqueResource { path: rel.clone() });
                }
            }

            let mut failed: Vec<(usize, String)> = Vec::new();
            for (slot, rel) in rels.iter().enumerate() {
                let path = Path::new(rel.as_str());
                // A deletion must be recorded as a removal: `add_path` on a
                // missing file fails, which would make staging a delete error.
                let exists = r.workdir().is_some_and(|w| w.join(path).exists());
                let res = if exists {
                    index.add_path(path)
                } else {
                    index.remove_path(path)
                };
                if let Err(err) = res {
                    failed.push((slot, err.message().to_owned()));
                }
            }
            // Written once: the files that were added stay staged even though a
            // sibling failed, which is what best effort means here.
            index.write().map_err(|e| engine_error("stage", &e))?;
            Ok(failed)
        })
        .await?;
        outcome_of(files, failed)
    }

    async fn unstage(&self, repo: &RepoRef, files: &[FileRef]) -> Result<ScmActionOutcome, ScmError> {
        let entry = self.entry(repo)?;
        let rels: Vec<String> = files.iter().map(|f| f.relative_path.clone()).collect();

        let failed = with_repo(entry.workdir, "unstage", move |r| {
            // Same pre-check as stage and discard: a conflicted selection is
            // refused before the index is touched, so all three actions offer the
            // identical all-or-nothing guarantee for blocked resources.
            for rel in &rels {
                let status = r
                    .status_file(Path::new(rel.as_str()))
                    .map_err(|e| engine_error("unstage", &e))?;
                if classify(status).first().is_some_and(|(state, _)| state.is_opaque()) {
                    return Err(ScmError::OpaqueResource { path: rel.clone() });
                }
            }

            match r.head().and_then(|h| h.peel(git2::ObjectType::Commit)) {
                Ok(obj) => {
                    // Fast path first: resetting the whole selection in one call is
                    // dramatically cheaper than one call per file — measured at
                    // roughly 15× for a hundred files and 35× for a few thousand,
                    // which is the difference between instant and a visible stall.
                    // Only when it fails is the batch retried file by file, to find
                    // out *which* entries are at fault; correctness of the per-file
                    // report is preserved without paying for it on every request.
                    let mut failed: Vec<(usize, String)> = Vec::new();
                    if r.reset_default(Some(&obj), rels.iter().map(String::as_str)).is_err() {
                        for (index, rel) in rels.iter().enumerate() {
                            if let Err(err) = r.reset_default(Some(&obj), [rel.as_str()].iter()) {
                                failed.push((index, err.message().to_owned()));
                            }
                        }
                    }
                    Ok(failed)
                }
                // Unborn head: there is no committed version to reset to, so
                // unstaging means dropping the entry from the index entirely.
                Err(err) if err.code() == ErrorCode::UnbornBranch => {
                    let mut index = r.index().map_err(|e| engine_error("unstage", &e))?;
                    let mut failed: Vec<(usize, String)> = Vec::new();
                    for (index_of, rel) in rels.iter().enumerate() {
                        if let Err(err) = index.remove_path(Path::new(rel.as_str())) {
                            failed.push((index_of, err.message().to_owned()));
                        }
                    }
                    index.write().map_err(|e| engine_error("unstage", &e))?;
                    Ok(failed)
                }
                Err(err) => Err(engine_error("unstage", &err)),
            }
        })
        .await?;
        outcome_of(files, failed)
    }
}

// ── REQ-053 worktree management (git2, in-process) ──────────────────────

/// Worktree names double as directory and branch names, so the allowed set is
/// deliberately narrow: ASCII alphanumerics plus `._-`, starting alphanumeric,
/// at most 64 chars, never a Windows reserved device name. `Reference::is_valid_name`
/// is the second gate (git's own ref-name rules).
fn validate_worktree_name(name: &str) -> Result<(), ScmError> {
    let invalid = || ScmError::worktree("worktree_invalid_name", serde_json::json!({ "name": name }));
    if name.is_empty() || name.chars().count() > 64 {
        return Err(invalid());
    }
    if name.starts_with('.') || name.starts_with('-') || name.ends_with('.') || name.ends_with(".lock") {
        return Err(invalid());
    }
    if !name.chars().next().is_some_and(|c| c.is_ascii_alphanumeric()) {
        return Err(invalid());
    }
    if name
        .chars()
        .any(|c| c.is_control() || c == '\0' || !(c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')))
    {
        return Err(invalid());
    }
    let stem = name.split('.').next().unwrap_or(name).to_ascii_uppercase();
    const RESERVED: &[&str] = &[
        "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9", "LPT1",
        "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
    ];
    if RESERVED.contains(&stem.as_str()) {
        return Err(invalid());
    }
    if !git2::Reference::is_valid_name(&format!("refs/heads/{name}")) {
        return Err(invalid());
    }
    Ok(())
}

fn validate_from_ref_input(from_ref: &str) -> Result<(), ScmError> {
    let trimmed = from_ref.trim();
    if trimmed.is_empty()
        || trimmed.chars().count() > 255
        || trimmed.starts_with('-')
        || trimmed.chars().any(|c| c.is_control() || c == '\0')
    {
        return Err(ScmError::worktree(
            "worktree_invalid_ref",
            serde_json::json!({ "from_ref": from_ref }),
        ));
    }
    Ok(())
}

/// Count modified/untracked entries for dirty checks (`dirty` includes
/// untracked files because removal recursively deletes the directory).
fn worktree_dirty_counts(repo: &Repository) -> Result<(u32, u32, bool), ScmError> {
    let mut opts = StatusOptions::new();
    opts.show(StatusShow::IndexAndWorkdir)
        .include_untracked(true)
        .recurse_untracked_dirs(true)
        .include_ignored(false);
    let statuses = repo
        .statuses(Some(&mut opts))
        .map_err(|e| engine_error("worktree_status", &e))?;

    let mut modified = 0u32;
    let mut untracked = 0u32;
    let mut truncated = false;
    for entry in statuses.iter() {
        let status = entry.status();
        if status.is_empty() || status == Status::IGNORED {
            continue;
        }
        let index_side = status.intersects(
            Status::INDEX_NEW
                | Status::INDEX_MODIFIED
                | Status::INDEX_DELETED
                | Status::INDEX_RENAMED
                | Status::INDEX_TYPECHANGE,
        );
        let wt_change = status.intersects(
            Status::WT_MODIFIED | Status::WT_DELETED | Status::WT_RENAMED | Status::WT_TYPECHANGE | Status::CONFLICTED,
        );
        if status.contains(Status::WT_NEW) && !index_side && !wt_change {
            untracked = untracked.saturating_add(1);
        } else {
            modified = modified.saturating_add(1);
        }
        if modified.saturating_add(untracked) >= STATUS_RESOURCE_LIMIT as u32 {
            truncated = true;
            break;
        }
    }
    Ok((modified, untracked, truncated))
}

fn create_worktree_blocking(
    primary_workdir: &Path,
    pe_id: &str,
    name: &str,
    from_ref: Option<&str>,
) -> Result<ScmCreatedWorktree, ScmError> {
    validate_worktree_name(name)?;
    if let Some(raw) = from_ref {
        validate_from_ref_input(raw)?;
    }
    let primary = Repository::open(primary_workdir).map_err(|e| {
        if matches!(e.code(), ErrorCode::NotFound) {
            ScmError::worktree(
                "worktree_not_a_repository",
                serde_json::json!({ "root": primary_workdir.to_string_lossy() }),
            )
        } else {
            engine_error("worktree_create", &e)
        }
    })?;
    if primary.is_bare() {
        return Err(ScmError::worktree(
            "worktree_not_a_repository",
            serde_json::json!({ "root": primary_workdir.to_string_lossy() }),
        ));
    }

    // Directory constraint: everything lives under `<primary>/.worktrees/<name>`,
    // and a `.worktrees` symlink pointing outside the primary repository is a
    // scope escape.
    let primary_key = canonical_key(primary_workdir);
    let out_of_scope = || ScmError::worktree("worktree_out_of_scope", serde_json::json!({ "pe_id": pe_id }));
    let worktrees_dir = primary_workdir.join(".worktrees");
    match std::fs::symlink_metadata(&worktrees_dir) {
        Ok(meta) => {
            // P5-1768 (REQ-053): a link that cannot be resolved (a dangling
            // symlink) is not trusted as in-scope — `canonical_key` would fall
            // back to the lexical path and hide wherever the link points.
            // Reject it as a scope escape instead of reporting the generic
            // "not a directory".
            if meta.file_type().is_symlink() && std::fs::canonicalize(&worktrees_dir).is_err() {
                return Err(out_of_scope());
            }
            let protected = canonical_key(&worktrees_dir);
            if !protected.starts_with(&primary_key) {
                return Err(out_of_scope());
            }
            if !protected.is_dir() {
                return Err(ScmError::OperationFailed {
                    context: "worktree_create",
                    message: format!("{} exists but is not a directory", worktrees_dir.display()),
                });
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir_all(&worktrees_dir).map_err(|e| ScmError::OperationFailed {
                context: "worktree_create",
                message: format!("failed to create {}: {e}", worktrees_dir.display()),
            })?;
            if !canonical_key(&worktrees_dir).starts_with(&primary_key) {
                return Err(out_of_scope());
            }
        }
        Err(err) => {
            return Err(ScmError::OperationFailed {
                context: "worktree_create",
                message: format!("failed to inspect {}: {err}", worktrees_dir.display()),
            });
        }
    }

    let target = worktrees_dir.join(name);
    // `symlink_metadata` also sees a dangling symlink, which must count as
    // "already exists" rather than being followed by the worktree checkout.
    if std::fs::symlink_metadata(&target).is_ok() {
        return Err(ScmError::worktree(
            "worktree_exists",
            serde_json::json!({ "name": name, "path": target.to_string_lossy() }),
        ));
    }
    if primary.find_worktree(name).is_ok() {
        return Err(ScmError::worktree(
            "worktree_exists",
            serde_json::json!({ "name": name, "path": target.to_string_lossy() }),
        ));
    }
    if primary.find_branch(name, git2::BranchType::Local).is_ok() {
        return Err(ScmError::worktree(
            "worktree_branch_exists",
            serde_json::json!({ "branch": name }),
        ));
    }

    let invalid_ref = |raw: &str| ScmError::worktree("worktree_invalid_ref", serde_json::json!({ "from_ref": raw }));
    let start_commit = match from_ref {
        Some(raw) => primary
            .revparse_single(raw.trim())
            .map_err(|_| invalid_ref(raw))?
            .peel_to_commit()
            .map_err(|_| invalid_ref(raw))?,
        None => primary
            .head()
            .ok()
            .and_then(|head| head.peel_to_commit().ok())
            .ok_or_else(|| invalid_ref("HEAD"))?,
    };
    let from_commit = start_commit.id().to_string();
    let resolved_from_ref = match from_ref {
        Some(raw) => Some(raw.trim().to_owned()),
        None => read_head(&primary).and_then(|head| head.name),
    };

    let branch = primary
        .branch(name, &start_commit, false)
        .map_err(|err| match err.code() {
            ErrorCode::Exists => ScmError::worktree("worktree_branch_exists", serde_json::json!({ "branch": name })),
            ErrorCode::InvalidSpec => ScmError::worktree("worktree_invalid_name", serde_json::json!({ "name": name })),
            _ => engine_error("worktree_create", &err),
        })?;
    let branch_ref = branch.into_reference();

    let mut opts = git2::WorktreeAddOptions::new();
    opts.reference(Some(&branch_ref));
    let created = primary.worktree(name, &target, Some(&opts));
    let worktree = match created {
        Ok(worktree) => worktree,
        Err(err) => {
            // Roll back the branch we just created so a failed create leaves no
            // orphan ref; the target directory did not exist before this call.
            if let Ok(mut orphan) = primary.find_branch(name, git2::BranchType::Local) {
                let _ = orphan.delete();
            }
            let _ = std::fs::remove_dir_all(&target);
            let reason = match err.code() {
                ErrorCode::Exists => {
                    return Err(ScmError::worktree(
                        "worktree_exists",
                        serde_json::json!({ "name": name, "path": target.to_string_lossy() }),
                    ));
                }
                _ => engine_error("worktree_create", &err),
            };
            return Err(reason);
        }
    };
    let _ = worktree;
    if !canonical_key(&target).starts_with(&primary_key) {
        if let Ok(mut orphan) = primary.find_branch(name, git2::BranchType::Local) {
            let _ = orphan.delete();
        }
        let _ = std::fs::remove_dir_all(&target);
        return Err(out_of_scope());
    }
    let git_dir = Repository::open(&target)
        .map(|repo| repo.path().to_path_buf())
        .map_err(|e| engine_error("worktree_create", &e))?;

    Ok(ScmCreatedWorktree {
        name: name.to_owned(),
        branch: name.to_owned(),
        from_ref: resolved_from_ref,
        from_commit,
        path: root_path_string(&target),
        relative_path: format!(".worktrees/{name}"),
        git_dir,
    })
}

fn remove_worktree_blocking(workdir: &Path, repo_id: &str, force: bool) -> Result<ScmRemovedWorktree, ScmError> {
    let repo = Repository::open(workdir).map_err(|err| {
        if matches!(err.code(), ErrorCode::NotFound) {
            ScmError::worktree("worktree_not_found", serde_json::json!({ "repository": repo_id }))
        } else {
            engine_error("worktree_remove", &err)
        }
    })?;
    if !repo.is_worktree() {
        return Err(ScmError::worktree(
            "worktree_is_primary",
            serde_json::json!({ "repo_id": repo_id }),
        ));
    }
    let branch_kept = repo
        .head()
        .ok()
        .and_then(|head| head.shorthand().ok().map(str::to_owned));
    let worktree = git2::Worktree::open_from_repository(&repo).map_err(|err| {
        if matches!(err.code(), ErrorCode::NotFound) {
            ScmError::worktree("worktree_not_found", serde_json::json!({ "repository": repo_id }))
        } else {
            engine_error("worktree_remove", &err)
        }
    })?;
    match worktree.is_locked() {
        Ok(git2::WorktreeLockStatus::Unlocked) => {}
        Ok(git2::WorktreeLockStatus::Locked(reason)) => {
            let mut data = serde_json::Map::new();
            data.insert("repo_id".to_owned(), serde_json::json!(repo_id));
            if let Some(reason) = reason {
                data.insert("reason".to_owned(), serde_json::json!(reason));
            }
            return Err(ScmError::worktree("worktree_locked", serde_json::Value::Object(data)));
        }
        Err(err) => return Err(engine_error("worktree_remove", &err)),
    }
    if !force {
        let (modified, untracked, truncated) = worktree_dirty_counts(&repo)?;
        if modified > 0 || untracked > 0 {
            return Err(ScmError::worktree(
                "worktree_dirty",
                serde_json::json!({
                    "modified": modified,
                    "untracked": untracked,
                    "truncated": truncated,
                }),
            ));
        }
    }
    let mut opts = git2::WorktreePruneOptions::new();
    opts.valid(true).working_tree(true).locked(false);
    worktree
        .prune(Some(&mut opts))
        .map_err(|err| engine_error("worktree_remove", &err))?;
    if workdir.exists() {
        return Err(ScmError::OperationFailed {
            context: "worktree_remove",
            message: "worktree directory still exists after prune".to_owned(),
        });
    }
    Ok(ScmRemovedWorktree {
        removed: true,
        branch_kept,
    })
}

#[async_trait]
impl IScmWorktree for GitScmProvider {
    async fn create_worktree(
        &self,
        primary: &RepoRef,
        name: &str,
        from_ref: Option<&str>,
    ) -> Result<ScmCreatedWorktree, ScmError> {
        let entry = self.entry(primary).map_err(|_| {
            ScmError::worktree(
                "worktree_not_found",
                serde_json::json!({ "repository": primary.repo_id }),
            )
        })?;
        if entry.is_worktree {
            return Err(ScmError::worktree(
                "worktree_is_worktree_target",
                serde_json::json!({ "repo_id": primary.repo_id }),
            ));
        }
        let workdir = entry.workdir;
        let pe_id = entry.pe_id;
        let name = name.to_owned();
        let from_ref = from_ref.map(str::to_owned);
        tokio::task::spawn_blocking(move || create_worktree_blocking(&workdir, &pe_id, &name, from_ref.as_deref()))
            .await
            .map_err(|err| ScmError::OperationFailed {
                context: "worktree_create",
                message: format!("blocking task failed: {err}"),
            })?
    }

    async fn remove_worktree(
        &self,
        repo: &RepoRef,
        force: bool,
        used_by: &[String],
    ) -> Result<ScmRemovedWorktree, ScmError> {
        if !used_by.is_empty() {
            return Err(ScmError::worktree(
                "worktree_in_use",
                serde_json::json!({ "conversation_ids": used_by }),
            ));
        }
        let entry = self
            .entry(repo)
            .map_err(|_| ScmError::worktree("worktree_not_found", serde_json::json!({ "repository": repo.repo_id })))?;
        if !entry.is_worktree {
            return Err(ScmError::worktree(
                "worktree_is_primary",
                serde_json::json!({ "repo_id": repo.repo_id }),
            ));
        }
        let workdir = entry.workdir;
        let repo_id = repo.repo_id.clone();
        tokio::task::spawn_blocking(move || remove_worktree_blocking(&workdir, &repo_id, force))
            .await
            .map_err(|err| ScmError::OperationFailed {
                context: "worktree_remove",
                message: format!("blocking task failed: {err}"),
            })?
    }

    async fn worktree_status(&self, repo: &RepoRef) -> Result<ScmWorktreeStatusReport, ScmError> {
        let entry = self
            .entry(repo)
            .map_err(|_| ScmError::worktree("worktree_not_found", serde_json::json!({ "repository": repo.repo_id })))?;
        let workdir = entry.workdir;
        tokio::task::spawn_blocking(move || -> Result<ScmWorktreeStatusReport, ScmError> {
            let repo = Repository::open(&workdir).map_err(|err| engine_error("worktree_status", &err))?;
            let (modified, untracked, truncated) = worktree_dirty_counts(&repo)?;
            Ok(ScmWorktreeStatusReport {
                status: ScmWorktreeStatus {
                    modified: Some(modified),
                    untracked: Some(untracked),
                    dirty: Some(modified > 0 || untracked > 0),
                },
                truncated,
            })
        })
        .await
        .map_err(|err| ScmError::OperationFailed {
            context: "worktree_status",
            message: format!("blocking task failed: {err}"),
        })?
    }
}

#[cfg(test)]
#[path = "git_provider_test.rs"]
mod git_provider_test;
