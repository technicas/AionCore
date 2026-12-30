//! Unit tests for the workspace-binding containment helpers (REQ-053 / P5-1768).
//!
//! These exercise the pure comparison logic and the real-path key on the
//! current platform. The symlink-escape end-to-end cases (a link inside a
//! project root pointing outside it) are `#[cfg(unix)]` tests in
//! `aionui-conversation` / `scm::git_provider_test` and do not run on Windows.

use super::*;

#[test]
fn workspace_matches_root_prefers_real_paths_when_both_resolve() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("project");
    let nested = root.join("sub");
    let outside = dir.path().join("outside");
    std::fs::create_dir_all(&nested).unwrap();
    std::fs::create_dir_all(&outside).unwrap();

    let root_real = real_containment_key(&root).expect("root resolves on disk");
    let ws_real = real_containment_key(&nested).expect("nested workspace resolves on disk");

    // Both sides resolve and the real paths nest -> matched at the real depth.
    assert_eq!(
        workspace_matches_root(&nested, Some(&ws_real), &root, Some(&root_real)),
        Some(root_real.components().count())
    );

    // Both sides resolve but their real paths do not nest -> rejected even
    // though the lexical paths would match (the symlink-escape shape).
    let outside_real = real_containment_key(&outside).expect("outside resolves on disk");
    assert_eq!(
        workspace_matches_root(&nested, Some(&outside_real), &root, Some(&root_real)),
        None,
        "real paths decide whenever both sides resolve"
    );
    // The same rule applies to the root itself: a resolved workspace equal to
    // another directory is not inside this root.
    assert_eq!(
        workspace_matches_root(&root, Some(&outside_real), &root, Some(&root_real)),
        None
    );
}

#[test]
fn workspace_matches_root_falls_back_to_lexical_when_a_side_is_unresolved() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("project");
    let missing_ws = root.join("link").join("sub");
    let sibling_root = dir.path().join("project2");

    // Neither side resolves (missing paths): the lexical prefix decides.
    assert_eq!(
        workspace_matches_root(&missing_ws, None, &root, None),
        Some(root.components().count())
    );
    assert_eq!(workspace_matches_root(&sibling_root, None, &root, None), None);

    // A resolved root with an unresolvable workspace still falls back to the
    // lexical paths (no new rejection for a missing workspace).
    std::fs::create_dir_all(&root).unwrap();
    let root_real = real_containment_key(&root);
    assert!(root_real.is_some());
    assert_eq!(
        workspace_matches_root(&missing_ws, None, &root, root_real.as_deref()),
        Some(root.components().count())
    );

    // Sibling names are compared per component, never by string prefix.
    assert_eq!(
        workspace_matches_root(&root.join("sub"), None, &sibling_root, None),
        None
    );
}

#[test]
fn real_containment_key_resolves_existing_dirs_and_rejects_missing_paths() {
    let dir = tempfile::tempdir().unwrap();
    let existing = dir.path().join("real-dir");
    std::fs::create_dir_all(&existing).unwrap();

    let key = real_containment_key(&existing).expect("existing dir resolves on disk");
    let dir_key = real_containment_key(dir.path()).expect("tempdir resolves on disk");
    assert!(
        key.starts_with(&dir_key),
        "resolved path must stay under the resolved tempdir: {key:?} vs {dir_key:?}"
    );
    assert!(real_containment_key(&dir.path().join("missing")).is_none());
}
