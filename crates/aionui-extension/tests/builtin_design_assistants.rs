//! REQ-040 / P5-877: the embedded builtin-skills corpus ships the three
//! comparison design assistants (frontend-design, hallmark and the compact
//! ux-ui-agent-skills packet) and materializes them so each assistant's
//! `enabled_skills` entry resolves on disk.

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
fn embedded_corpus_ships_three_design_assistant_packets() {
    let corpus = builtin_skills_corpus();
    let checks: [(&str, usize, &[&str]); 5] = [
        (
            "frontend-design/",
            3,
            &[
                "frontend-design/SKILL.md",
                "frontend-design/LICENSE.txt",
                "frontend-design/PROVENANCE.md",
            ],
        ),
        (
            "hallmark/",
            166,
            &[
                "hallmark/SKILL.md",
                "hallmark/LICENSE",
                "hallmark/PROVENANCE.md",
                "hallmark/references/gates.md",
                "hallmark/references/themes/index.json",
                "hallmark/scripts/sloplint.mjs",
                "hallmark/scripts/photos.json",
            ],
        ),
        (
            "ux-ui-agent-skills/",
            197,
            &[
                "ux-ui-agent-skills/SKILL.md",
                "ux-ui-agent-skills/LICENSE",
                "ux-ui-agent-skills/PROVENANCE.md",
                "ux-ui-agent-skills/CLAUDE.md",
                "ux-ui-agent-skills/tokens/colors.json",
                "ux-ui-agent-skills/components/atoms.md",
                "ux-ui-agent-skills/.claude/skills/design-component/SKILL.md",
                "ux-ui-agent-skills/.claude/skills/design-qa/SKILL.md",
                "ux-ui-agent-skills/scripts/gate.mjs",
            ],
        ),
        (
            "huashu-design/",
            407,
            &[
                "huashu-design/SKILL.md",
                "huashu-design/LICENSE",
                "huashu-design/PROVENANCE.md",
                "huashu-design/references/design-styles.md",
                "huashu-design/scripts/design_lint.py",
                "huashu-design/scripts/offline.py",
                "huashu-design/assets/style-specimens/sheet-web.jpg",
                "huashu-design/assets/vendor/babel.min.js",
                "huashu-design/assets/animations.jsx",
            ],
        ),
        (
            "unslop/",
            19,
            &[
                "unslop/SKILL.md",
                "unslop/LICENSE",
                "unslop/PROVENANCE.md",
                "unslop/references/signs.md",
                "unslop/references/refs/beacon-engraving.webp",
                "unslop/scripts/snapshot.mjs",
                "unslop/agents/openai.yaml",
            ],
        ),
    ];

    for (prefix, expected_count, required) in checks {
        let mut files = Vec::new();
        corpus_files(corpus, prefix, &mut files);
        files.sort();
        assert_eq!(
            files.len(),
            expected_count,
            "unexpected file count for {prefix}: {files:#?}"
        );
        for item in required {
            assert!(files.iter().any(|f| f == item), "missing embedded asset {item}");
        }
        assert!(
            files
                .iter()
                .all(|f| !f.contains("/scripts/fixtures/") && !f.contains("/scripts/tests/")),
            "test fixtures must not be shipped for {prefix}"
        );
        assert!(
            files.iter().all(|f| !f.ends_with(".test.mjs")),
            "test scripts must not be shipped for {prefix}"
        );
        assert!(
            files.iter().all(|f| !f.contains("/.git/") && !f.ends_with("/.git")),
            "git metadata must not be shipped for {prefix}"
        );
        assert!(
            files.iter().all(|f| !f.contains("design-systems/")),
            "XIAS design-systems library stays omitted"
        );

        let skill_md = corpus
            .get_file(format!("{prefix}SKILL.md"))
            .unwrap_or_else(|| panic!("{prefix}SKILL.md"))
            .contents_utf8()
            .expect("SKILL.md utf-8");
        let (name, description) = parse_frontmatter_fields(skill_md).expect("valid SKILL.md frontmatter");
        assert_eq!(name, prefix.trim_end_matches('/'));
        assert!(!description.is_empty(), "description for {prefix}");
    }

    let hallmark = corpus
        .get_file("hallmark/SKILL.md")
        .expect("hallmark SKILL.md")
        .contents_utf8()
        .expect("utf-8");
    assert!(hallmark.contains("Powered by Together AI"));
    let xias = corpus
        .get_file("ux-ui-agent-skills/SKILL.md")
        .expect("XIAS SKILL.md")
        .contents_utf8()
        .expect("utf-8");
    assert!(
        xias.contains("CLAUDE_SKILL_DIR"),
        "XIAS entry must document the path mapping"
    );
    assert!(
        xias.contains("guidance-only"),
        "XIAS entry must document guidance-only mode"
    );

    let mut huashu_files = Vec::new();
    corpus_files(corpus, "huashu-design/", &mut huashu_files);
    assert!(
        huashu_files
            .iter()
            .all(|f| !f.contains("/assets/bgm-") && !f.contains("/assets/showcases/")),
        "huashu-design BGM and showcases stay omitted"
    );

    let unslop_license = corpus
        .get_file("unslop/LICENSE")
        .expect("unslop LICENSE")
        .contents_utf8()
        .expect("utf-8");
    assert!(unslop_license.contains("Attribution 4.0 International"));
    let unslop_skill = corpus
        .get_file("unslop/SKILL.md")
        .expect("unslop SKILL.md")
        .contents_utf8()
        .expect("utf-8");
    assert!(unslop_skill.contains("Damir Sokolovsky"));
    assert!(unslop_skill.contains("CC BY 4.0"));
}

#[tokio::test]
async fn embedded_design_assistant_skills_materialize_and_list_as_builtin() {
    let tmp = TempDir::new().unwrap();
    let corpus = builtin_skills_corpus();
    let marker = builtin_skills_materialize_marker(corpus, "test-version");

    let wrote = materialize_if_needed(tmp.path(), corpus, &marker).await.unwrap();
    assert!(wrote, "first run with a new marker should materialize the corpus");

    for (name, files) in [
        ("frontend-design", &["SKILL.md", "LICENSE.txt", "PROVENANCE.md"][..]),
        (
            "hallmark",
            &[
                "SKILL.md",
                "LICENSE",
                "PROVENANCE.md",
                "scripts/sloplint.mjs",
                "references/themes/index.json",
            ][..],
        ),
        (
            "ux-ui-agent-skills",
            &[
                "SKILL.md",
                "LICENSE",
                "PROVENANCE.md",
                "CLAUDE.md",
                "tokens/colors.json",
                ".claude/skills/design-component/SKILL.md",
            ][..],
        ),
        (
            "huashu-design",
            &[
                "SKILL.md",
                "LICENSE",
                "PROVENANCE.md",
                "scripts/design_lint.py",
                "references/design-styles.md",
                "assets/style-specimens/sheet-web.jpg",
            ][..],
        ),
        (
            "unslop",
            &[
                "SKILL.md",
                "LICENSE",
                "PROVENANCE.md",
                "references/signs.md",
                "scripts/snapshot.mjs",
            ][..],
        ),
    ] {
        let target = tmp.path().join("builtin-skills").join(name);
        for rel in files {
            assert!(target.join(rel).is_file(), "materialized file missing: {name}/{rel}");
        }
    }
    assert!(!tmp.path().join("builtin-skills/hallmark/scripts/fixtures").exists());
    assert!(
        !tmp.path()
            .join("builtin-skills/ux-ui-agent-skills/design-systems")
            .exists()
    );
    assert!(
        !tmp.path()
            .join("builtin-skills/huashu-design/assets/showcases")
            .exists()
    );

    let paths = skill_paths(tmp.path());
    let skills = list_available_skills(&paths).await.unwrap();
    for name in [
        "frontend-design",
        "hallmark",
        "ux-ui-agent-skills",
        "huashu-design",
        "unslop",
    ] {
        let item = skills
            .iter()
            .find(|s| s.name == name)
            .unwrap_or_else(|| panic!("{name} should be listed as a builtin skill"));
        assert_eq!(item.source, SkillSource::Builtin);
        assert_eq!(
            item.relative_location.as_deref(),
            Some(format!("{name}/SKILL.md").as_str())
        );
        assert!(Path::new(&item.location).is_file());
        assert!(!item.description.is_empty(), "{name} description");
    }
}
