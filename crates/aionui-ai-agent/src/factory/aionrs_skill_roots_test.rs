//! BUG-122 option B: unit tests for `resolve_aionrs_skill_roots`.

use super::*;
use aionui_extension::skill_view::view_skills_dir;

fn make_existing_view_dir() -> (tempfile::TempDir, PathBuf) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let view = view_skills_dir(tmp.path(), "user-1", "conv-1").expect("view_skills_dir");
    std::fs::create_dir_all(&view).expect("create view dir");
    (tmp, view)
}

#[test]
fn channel_session_gets_no_skill_roots_even_with_skills_and_dir() {
    let (tmp, _view) = make_existing_view_dir();
    let roots = resolve_aionrs_skill_roots(tmp.path(), "user-1", "conv-1", true, &["alpha".to_owned()]);
    assert!(roots.is_empty(), "channel sessions must keep deny-Skill: {roots:?}");
}

#[test]
fn empty_skill_list_gets_no_skill_roots() {
    let (tmp, _view) = make_existing_view_dir();
    let roots = resolve_aionrs_skill_roots(tmp.path(), "user-1", "conv-1", false, &[]);
    assert!(roots.is_empty(), "no resolved skills must keep deny-Skill: {roots:?}");
}

#[test]
fn desktop_session_with_skills_and_existing_dir_gets_one_root() {
    let (tmp, view) = make_existing_view_dir();
    let roots = resolve_aionrs_skill_roots(tmp.path(), "user-1", "conv-1", false, &["alpha".to_owned()]);
    assert_eq!(roots, vec![view]);
}

#[test]
fn desktop_session_with_missing_view_dir_gets_no_skill_roots() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let roots = resolve_aionrs_skill_roots(tmp.path(), "user-1", "conv-1", false, &["alpha".to_owned()]);
    assert!(roots.is_empty(), "missing view dir must keep deny-Skill: {roots:?}");
}
