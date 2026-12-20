use std::path::Path;

use super::*;

#[test]
fn memory_dir_is_stable_for_same_inputs() {
    let base = Path::new("/data");
    let first = memory_dir_for(base, "user_019f8de8-3537-7c73-8d92-3bfde17eb1ee", "D:\\AionUi", true);
    let second = memory_dir_for(base, "user_019f8de8-3537-7c73-8d92-3bfde17eb1ee", "D:\\AionUi", true);
    assert_eq!(first, second);
    assert_eq!(
        first,
        base.join("aionrs-memory")
            .join("users")
            .join("019f8de8-3537-7c73-8d92-3bfde17eb1ee")
            .join("projects")
            .join("d--aionui")
            .join("memory")
    );
}

#[test]
fn different_users_get_isolated_directories() {
    let base = Path::new("/data");
    let a = memory_dir_for(base, "user_aaaa", "D:\\proj", true);
    let b = memory_dir_for(base, "user_bbbb", "D:\\proj", true);
    assert_ne!(a, b);
    assert!(a.starts_with(base.join("aionrs-memory").join("users").join("aaaa")));
    assert!(b.starts_with(base.join("aionrs-memory").join("users").join("bbbb")));
}

#[test]
fn different_custom_projects_get_isolated_directories() {
    let base = Path::new("/data");
    let a = memory_dir_for(base, "user_a", "D:\\proj-one", true);
    let b = memory_dir_for(base, "user_a", "D:\\proj-two", true);
    assert_ne!(a, b);
    assert!(a.ends_with("projects/d--proj-one/memory"));
    assert!(b.ends_with("projects/d--proj-two/memory"));
}

#[test]
fn auto_temp_workspaces_share_the_default_scope() {
    let base = Path::new("/data");
    let daily = memory_dir_for(
        base,
        "user_a",
        "/data/conversations/users/a/2026/12/21/aionrs-temp-019a1111",
        false,
    );
    let next_day = memory_dir_for(
        base,
        "user_a",
        "/data/conversations/users/a/2026/12/22/aionrs-temp-019a2222",
        false,
    );
    assert_eq!(daily, next_day);
    assert!(daily.ends_with("projects/default/memory"));
}

#[test]
fn empty_workspace_falls_back_to_default_scope() {
    assert_eq!(project_key("   ", true), DEFAULT_PROJECT_KEY);
    assert_eq!(project_key("", false), DEFAULT_PROJECT_KEY);
}

#[test]
fn workspace_key_normalizes_case_separators_and_trailing_slashes() {
    let a = project_key("D:\\AionUi\\", true);
    let b = project_key("d:/aionui", true);
    assert_eq!(a, b);
    assert_eq!(a, "d--aionui");
}

#[test]
fn long_workspace_key_is_truncated_with_stable_hash() {
    let long_workspace = format!("/very/{}", "segment".repeat(40));
    let key_a = project_key(&long_workspace, true);
    let key_b = project_key(&long_workspace, true);
    assert_eq!(key_a, key_b);
    assert!(key_a.len() <= MAX_KEY_LENGTH + 17, "key len {}", key_a.len());
    assert!(key_a.contains('-'));
    // A different long workspace must not collide after truncation.
    let other = format!("{}x", long_workspace);
    assert_ne!(key_a, project_key(&other, true));
}

#[test]
fn unsafe_user_id_and_workspace_are_sanitized_into_single_path_segments() {
    let base = Path::new("/data");
    let dir = memory_dir_for(base, "..\\evil/user", "C:\\proj\\..\\other", true);
    let relative = dir.strip_prefix(base).unwrap();
    for component in relative.components() {
        let text = component.as_os_str().to_string_lossy();
        assert!(!text.contains('\\'), "component must not contain backslash: {text}");
        assert!(text != ".." && text != ".", "component must not be traversal: {text}");
    }
    assert!(dir.ends_with("memory"));
}

#[test]
fn default_user_id_produces_safe_directory() {
    let base = Path::new("/data");
    let dir = memory_dir_for(base, "system_default_user", "D:\\AionUi", true);
    assert!(dir.starts_with(base.join("aionrs-memory").join("users").join("system_default_user")));
}
