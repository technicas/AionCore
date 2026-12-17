//! REQ-038: the embedded builtin-skills corpus must ship the upstream
//! ui-ux-pro-max skill packet (minus its Python test tree) and materialize it
//! so the assistant's `enabled_skills` entry resolves on disk.

use std::path::Path;

use aionui_extension::skill_service::{SkillPaths, SkillSource, list_available_skills, parse_frontmatter_fields};
use aionui_extension::startup_materialize::materialize_if_needed;
use aionui_extension::{builtin_skills_corpus, builtin_skills_materialize_marker};
use include_dir::Dir;
use tempfile::TempDir;

fn corpus_files(dir: &Dir<'static>, prefix: &str, out: &mut Vec<String>) {
    for file in dir.files() {
        let path = file.path().to_string_lossy().replace('\\', "/");
        if path.starts_with(prefix) {
            out.push(path);
        }
    }
    for sub in dir.dirs() {
        corpus_files(sub, prefix, out);
    }
}

fn skill_paths(root: &Path) -> SkillPaths {
    SkillPaths {
        data_dir: root.to_path_buf(),
        user_skills_dir: root.join("skills"),
        cron_skills_dir: root.join("cron").join("skills"),
        builtin_skills_dir: root.join("builtin-skills"),
        builtin_rules_dir: root.join("builtin-rules"),
        assistant_rules_dir: root.join("assistant-rules"),
        assistant_skills_dir: root.join("assistant-skills"),
    }
}

#[test]
fn embedded_corpus_ships_ui_ux_pro_max_packet_without_tests() {
    let corpus = builtin_skills_corpus();
    let mut files = Vec::new();
    corpus_files(corpus, "ui-ux-pro-max/", &mut files);
    files.sort();

    assert_eq!(files.len(), 51, "unexpected file count: {files:#?}");
    for required in [
        "ui-ux-pro-max/SKILL.md",
        "ui-ux-pro-max/LICENSE",
        "ui-ux-pro-max/PROVENANCE.md",
        "ui-ux-pro-max/data/catalog-summary.json",
        "ui-ux-pro-max/data/styles.csv",
        "ui-ux-pro-max/data/colors.csv",
        "ui-ux-pro-max/data/typography.csv",
        "ui-ux-pro-max/data/ux-guidelines.csv",
        "ui-ux-pro-max/data/stacks/html-tailwind.csv",
        "ui-ux-pro-max/references/pro-rules.md",
        "ui-ux-pro-max/references/quick-reference.md",
        "ui-ux-pro-max/scripts/search.py",
        "ui-ux-pro-max/scripts/core.py",
        "ui-ux-pro-max/scripts/design_system.py",
        "ui-ux-pro-max/scripts/preview.py",
        "ui-ux-pro-max/scripts/reasoning_contract.py",
        "ui-ux-pro-max/scripts/validate_data.py",
    ] {
        assert!(files.iter().any(|f| f == required), "missing embedded asset {required}");
    }
    assert!(
        files.iter().all(|f| !f.contains("/scripts/tests/")),
        "upstream test tree must not be shipped"
    );
    assert!(files.iter().all(|f| !f.contains(".git")));

    let skill_md = corpus
        .get_file("ui-ux-pro-max/SKILL.md")
        .expect("SKILL.md")
        .contents_utf8()
        .expect("SKILL.md utf-8");
    let (name, description) = parse_frontmatter_fields(skill_md).expect("valid SKILL.md frontmatter");
    assert_eq!(name, "ui-ux-pro-max");
    assert!(
        description.contains("80 searchable styles"),
        "description: {description}"
    );
    assert!(
        skill_md.contains("python scripts/search.py"),
        "skill workflow should keep the script command"
    );
}

#[tokio::test]
async fn embedded_ui_ux_pro_max_materializes_for_marker_refresh_and_lists_as_builtin() {
    let tmp = TempDir::new().unwrap();
    let corpus = builtin_skills_corpus();
    let marker = builtin_skills_materialize_marker(corpus, "test-version");

    let wrote = materialize_if_needed(tmp.path(), corpus, &marker).await.unwrap();
    assert!(wrote, "first run with a new marker should materialize the corpus");

    let target = tmp.path().join("builtin-skills").join("ui-ux-pro-max");
    for rel in [
        "SKILL.md",
        "LICENSE",
        "PROVENANCE.md",
        "scripts/search.py",
        "scripts/core.py",
        "data/styles.csv",
        "data/stacks/html-tailwind.csv",
        "references/quick-reference.md",
    ] {
        assert!(target.join(rel).is_file(), "materialized file missing: {rel}");
    }
    assert!(!target.join("scripts/tests").exists(), "tests must not be materialized");

    // Wrong marker content triggers a refresh on the next binary.
    let second = materialize_if_needed(tmp.path(), corpus, "next-version").await.unwrap();
    assert!(second, "changed marker must refresh the materialized tree");

    let paths = skill_paths(tmp.path());
    let skills = list_available_skills(&paths).await.unwrap();
    let ui_ux = skills
        .iter()
        .find(|s| s.name == "ui-ux-pro-max")
        .expect("ui-ux-pro-max should be listed as a builtin skill");
    assert_eq!(ui_ux.source, SkillSource::Builtin);
    assert_eq!(ui_ux.relative_location.as_deref(), Some("ui-ux-pro-max/SKILL.md"));
    assert!(Path::new(&ui_ux.location).is_file());
    assert!(
        ui_ux.description.contains("80 searchable styles"),
        "{}",
        ui_ux.description
    );
}
