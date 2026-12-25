//! File-sandbox policy for `/api/fs/*`, the office preview routes and project
//! registration.
//!
//! The defaults suit the desktop app, where the HTTP client is the local user:
//! the sandbox roots are the temp dir, the home dir and the work dir, and a
//! request may widen them with the `root` / `workspace` it sends (the folder the
//! user picked). A deployment that serves several users from one process (a
//! hosted or shared workspace) can tighten both with environment variables:
//!
//! - `AIONUI_FS_ALLOWED_ROOTS`: the sandbox roots, separated like `PATH`
//!   (`:` on Unix, `;` on Windows). Replaces the defaults when set and non-empty.
//! - `AIONUI_FS_STRICT_CLIENT_ROOTS=1` (or `true`): a request-supplied root never
//!   widens the sandbox, and a folder can only be registered as a project
//!   workspace or attached folder inside the roots. Without this, a client could
//!   name any directory as its `root`, or register it as a project, and then read
//!   and write anywhere the server process can.

use std::path::{Path, PathBuf};

const ALLOWED_ROOTS_ENV: &str = "AIONUI_FS_ALLOWED_ROOTS";
const STRICT_CLIENT_ROOTS_ENV: &str = "AIONUI_FS_STRICT_CLIENT_ROOTS";

/// The sandbox roots: `AIONUI_FS_ALLOWED_ROOTS` if set, otherwise the defaults.
///
/// Configured entries are canonicalized, de-duplicated and must be existing
/// directories: relative or unavailable entries are dropped with a warning.
/// If a non-empty `AIONUI_FS_ALLOWED_ROOTS` yields no usable root the result
/// is empty (fail-closed: every filesystem path is refused) and an error is
/// logged, so a misconfigured strict deployment cannot silently fall back to
/// the wider defaults.
pub(crate) fn allowed_roots(work_dir: Option<&Path>) -> Vec<PathBuf> {
    let configured = std::env::var_os(ALLOWED_ROOTS_ENV);
    let roots = allowed_roots_from(configured.as_deref(), work_dir);
    let strict = !trust_client_roots();
    tracing::info!(
        fs_sandbox_roots_count = roots.len(),
        fs_sandbox_strict = strict,
        "resolved file sandbox roots"
    );
    if strict
        && configured.as_deref().is_some_and(|value| !value.is_empty())
        && let Some(wd) = work_dir
    {
        let wd_canonical = std::fs::canonicalize(wd).unwrap_or_else(|_| wd.to_path_buf());
        let conversations = wd_canonical.join("conversations");
        if !roots.iter().any(|root| conversations.starts_with(root)) {
            tracing::warn!(
                conversations = %conversations.display(),
                "AIONUI_FS_STRICT_CLIENT_ROOTS is on but the conversations dir under work_dir is outside AIONUI_FS_ALLOWED_ROOTS; temp workspaces will be refused"
            );
        }
    }
    roots
}

/// Whether request-supplied roots are trusted (`AIONUI_FS_STRICT_CLIENT_ROOTS` unset or false).
pub(crate) fn trust_client_roots() -> bool {
    !is_truthy(std::env::var(STRICT_CLIENT_ROOTS_ENV).ok().as_deref())
}

fn allowed_roots_from(configured: Option<&std::ffi::OsStr>, work_dir: Option<&Path>) -> Vec<PathBuf> {
    if let Some(value) = configured {
        let entries: Vec<PathBuf> = std::env::split_paths(value)
            .filter(|p| !p.as_os_str().is_empty())
            .collect();
        if !entries.is_empty() {
            let mut roots: Vec<PathBuf> = Vec::new();
            for entry in entries {
                if !entry.is_absolute() {
                    tracing::warn!(root = %entry.display(), "ignoring relative AIONUI_FS_ALLOWED_ROOTS entry");
                    continue;
                }
                match std::fs::canonicalize(&entry) {
                    Ok(canonical) if canonical.is_dir() => {
                        if !roots.contains(&canonical) {
                            roots.push(canonical);
                        }
                    }
                    Ok(_) => {
                        tracing::warn!(
                            root = %entry.display(),
                            "ignoring AIONUI_FS_ALLOWED_ROOTS entry: not a directory"
                        );
                    }
                    Err(error) => {
                        tracing::warn!(
                            root = %entry.display(),
                            %error,
                            "ignoring AIONUI_FS_ALLOWED_ROOTS entry: unavailable"
                        );
                    }
                }
            }
            if roots.is_empty() {
                tracing::error!(
                    "AIONUI_FS_ALLOWED_ROOTS produced no usable sandbox roots; all filesystem paths will be refused"
                );
            } else if let Some(wd) = work_dir
                && !wd.as_os_str().is_empty()
                && let Ok(canonical_wd) = std::fs::canonicalize(wd)
                && canonical_wd.is_dir()
            {
                // BUG-218: tool-result images fall back to
                // `<work_dir>/tool-images/<conversation_id>/` when the workspace
                // is read-only; keep that managed directory readable even when
                // AIONUI_FS_ALLOWED_ROOTS replaced the defaults. Only this
                // subdirectory is added (never widens to the whole work_dir),
                // and an empty configured result stays fail-closed above. The
                // directory itself may not exist yet — the sandbox
                // canonicalizes roots per request, so it works as soon as the
                // first fallback image is written.
                let tool_images_root = canonical_wd.join("tool-images");
                if !roots.iter().any(|root| root == &tool_images_root) {
                    roots.push(tool_images_root);
                }
            }
            return roots;
        }
    }
    default_allowed_roots(work_dir)
}

fn is_truthy(value: Option<&str>) -> bool {
    matches!(
        value.map(|v| v.trim().to_ascii_lowercase()).as_deref(),
        Some("1" | "true" | "yes" | "on")
    )
}

fn default_allowed_roots(work_dir: Option<&Path>) -> Vec<PathBuf> {
    let mut roots = vec![
        std::env::temp_dir(),
        dirs::home_dir().unwrap_or_else(std::env::temp_dir),
    ];
    // Auto-provisioned per-conversation workspaces live under
    // `{work_dir}/conversations/{label}-temp-{id}/`. On Windows the
    // operator may put `work_dir` on a separate drive (e.g. `X:\AionUi`)
    // that's neither under `temp_dir` nor `home_dir`. Including `work_dir`
    // keeps temp workspaces on the default allowlist without widening it
    // to unrelated paths.
    if let Some(wd) = work_dir
        && !wd.as_os_str().is_empty()
        && !roots.iter().any(|r| r == wd)
    {
        roots.push(wd.to_path_buf());
    }
    roots
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_temp_home_and_work_dir() {
        let wd = PathBuf::from("/srv/work");
        let roots = allowed_roots_from(None, Some(&wd));
        assert!(roots.contains(&std::env::temp_dir()));
        assert!(roots.contains(&wd));
    }

    #[test]
    fn configured_roots_replace_the_defaults() {
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        let sep = if cfg!(windows) { ";" } else { ":" };
        let value = format!("{}{sep}{}", first.path().display(), second.path().display());
        let roots = allowed_roots_from(Some(std::ffi::OsStr::new(&value)), Some(Path::new("/srv/work")));
        assert_eq!(
            roots,
            vec![
                std::fs::canonicalize(first.path()).unwrap(),
                std::fs::canonicalize(second.path()).unwrap()
            ]
        );
    }

    #[test]
    fn configured_roots_are_deduplicated_and_invalid_entries_are_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("does-not-exist");
        let plain_file = dir.path().join("plain.txt");
        std::fs::write(&plain_file, "x").unwrap();
        let sep = if cfg!(windows) { ";" } else { ":" };
        let value = format!(
            "{}{sep}{}{sep}relative/path{sep}{}{sep}{}",
            dir.path().display(),
            dir.path().display(),
            missing.display(),
            plain_file.display()
        );
        let roots = allowed_roots_from(Some(std::ffi::OsStr::new(&value)), None);
        assert_eq!(roots, vec![std::fs::canonicalize(dir.path()).unwrap()]);
    }

    #[test]
    fn configured_roots_with_no_valid_entries_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing");
        let roots = allowed_roots_from(Some(missing.as_os_str()), Some(Path::new("/srv/work")));
        assert!(
            roots.is_empty(),
            "invalid configured roots must fail closed instead of falling back to wider defaults"
        );
        // Fail-closed wins over the BUG-218 tool-images addition as well.
        let existing_work_dir = tempfile::tempdir().unwrap();
        let roots = allowed_roots_from(Some(missing.as_os_str()), Some(existing_work_dir.path()));
        assert!(
            roots.is_empty(),
            "an existing work_dir must not revive an empty configured roots list"
        );
    }

    #[test]
    fn configured_roots_include_work_dir_tool_images_when_work_dir_exists() {
        let first = tempfile::tempdir().unwrap();
        let work_dir = tempfile::tempdir().unwrap();
        let value = first.path().display().to_string();
        let roots = allowed_roots_from(Some(std::ffi::OsStr::new(&value)), Some(work_dir.path()));
        let expected_tool_images = std::fs::canonicalize(work_dir.path()).unwrap().join("tool-images");
        assert_eq!(
            roots,
            vec![std::fs::canonicalize(first.path()).unwrap(), expected_tool_images],
            "configured roots plus the managed tool-images fallback directory"
        );
        assert!(
            !roots.contains(&std::fs::canonicalize(work_dir.path()).unwrap()),
            "only the tool-images subdirectory is added, not the whole work_dir"
        );

        // An explicit tool-images root is not duplicated.
        let value = format!(
            "{}{}{}",
            first.path().display(),
            if cfg!(windows) { ";" } else { ":" },
            std::fs::canonicalize(work_dir.path())
                .unwrap()
                .join("tool-images")
                .display()
        );
        // The explicit tool-images dir must exist to be accepted as a configured entry.
        std::fs::create_dir_all(work_dir.path().join("tool-images")).unwrap();
        let roots = allowed_roots_from(Some(std::ffi::OsStr::new(&value)), Some(work_dir.path()));
        let expected_tool_images = std::fs::canonicalize(work_dir.path()).unwrap().join("tool-images");
        assert_eq!(
            roots.iter().filter(|root| **root == expected_tool_images).count(),
            1,
            "an explicit tool-images root must not be duplicated"
        );
    }

    #[test]
    fn configured_roots_without_existing_work_dir_are_unchanged() {
        let first = tempfile::tempdir().unwrap();
        let value = first.path().display().to_string();
        let missing_work_dir = first.path().join("no-such-work-dir");
        let roots = allowed_roots_from(Some(std::ffi::OsStr::new(&value)), Some(&missing_work_dir));
        assert_eq!(roots, vec![std::fs::canonicalize(first.path()).unwrap()]);
    }

    #[test]
    fn empty_configured_roots_fall_back_to_the_defaults() {
        let roots = allowed_roots_from(Some(std::ffi::OsStr::new("")), None);
        assert!(roots.contains(&std::env::temp_dir()));
    }

    #[test]
    fn strict_flag_values() {
        for v in ["1", "true", "TRUE", " yes ", "on"] {
            assert!(is_truthy(Some(v)), "{v}");
        }
        for v in ["0", "false", "", "no"] {
            assert!(!is_truthy(Some(v)), "{v}");
        }
        assert!(!is_truthy(None));
    }
}
