use std::collections::HashMap;
use std::io::{Cursor, Read};

use crate::constants::SKILL_MANIFEST_FILE;
use crate::error::ExtensionError;
use crate::skill_service::{
    archive_root_prefix, normalize_market_description, parse_skill_frontmatter_meta, zip_error,
};

use super::sources::{SourceDef, SourceLayout};

/// One skill discovered inside a market source archive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveSkill {
    /// Frontmatter name, falling back to the directory name.
    pub name: String,
    /// Archive-relative skill directory (e.g. `skills/foo`).
    pub path: String,
    pub description: String,
    pub version: Option<String>,
    pub license: Option<String>,
    pub has_scripts: bool,
}

const SCRIPT_EXTENSIONS: &[&str] = &["sh", "py", "js", "ts", "rb", "ps1", "bat", "cmd"];

fn is_excluded_path(path: &str) -> bool {
    let parts: Vec<&str> = path.split('/').collect();
    if parts
        .iter()
        .any(|segment| matches!(*segment, ".git" | "node_modules" | "target"))
    {
        return true;
    }
    parts
        .windows(2)
        .any(|window| window[0] == "tests" && window[1] == "fixtures")
}

fn match_layout(layout: SourceLayout, normalized: &str) -> Option<String> {
    if is_excluded_path(normalized) {
        return None;
    }
    let parts: Vec<&str> = normalized.split('/').collect();
    match layout {
        SourceLayout::SkillsRoot => {
            if parts.len() == 3 && parts[0] == "skills" && parts[2] == SKILL_MANIFEST_FILE {
                Some(format!("skills/{}", parts[1]))
            } else {
                None
            }
        }
        SourceLayout::PluginsSkillsRoot => {
            if parts.len() == 5 && parts[0] == "plugins" && parts[2] == "skills" && parts[4] == SKILL_MANIFEST_FILE {
                Some(format!("plugins/{}/skills/{}", parts[1], parts[3]))
            } else {
                None
            }
        }
    }
}

fn read_entry_bytes(archive: &mut zip::ZipArchive<Cursor<&[u8]>>, index: usize) -> Option<Vec<u8>> {
    let mut entry = archive.by_index(index).ok()?;
    let mut buffer = Vec::new();
    entry.read_to_end(&mut buffer).ok()?;
    Some(buffer)
}

fn json_string(value: &serde_json::Value, key: &str) -> Option<String> {
    value
        .get(key)
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

fn marketplace_version(marketplace: &serde_json::Value, skill_path: &str) -> Option<String> {
    let plugins = marketplace.get("plugins").and_then(|p| p.as_array());
    if let Some(plugins) = plugins {
        let wanted_dotted = format!("./{skill_path}");
        for plugin in plugins {
            let lists_skill = plugin.get("skills").and_then(|s| s.as_array()).is_some_and(|skills| {
                skills.iter().filter_map(|s| s.as_str()).any(|entry| {
                    let trimmed = entry.trim_start_matches("./");
                    trimmed == skill_path || entry == wanted_dotted
                })
            });
            if lists_skill && let Some(version) = json_string(plugin, "version") {
                return Some(version);
            }
        }
        if plugins.len() == 1
            && let Some(version) = json_string(&plugins[0], "version")
        {
            return Some(version);
        }
    }
    marketplace.get("metadata").and_then(|m| json_string(m, "version"))
}

/// Scan a source archive and return the skills it exposes.
///
/// The archive is a GitHub codeload zip (`<repo>-<ref>/...` wrapper stripped
/// automatically). Only SKILL.md entries matching `source.layout` are
/// considered; fixture directories (`tests/fixtures`) are excluded.
pub fn scan_archive_skills(source: &SourceDef, zip_bytes: &[u8]) -> Result<Vec<ArchiveSkill>, ExtensionError> {
    let mut archive = zip::ZipArchive::new(Cursor::new(zip_bytes)).map_err(zip_error)?;
    let mut raw_names = Vec::with_capacity(archive.len());
    for index in 0..archive.len() {
        let entry = archive.by_index(index).map_err(zip_error)?;
        raw_names.push(entry.name().to_string());
    }
    let root = archive_root_prefix(&raw_names);

    let normalized_names: Vec<String> = raw_names
        .iter()
        .map(|name| match &root {
            Some(root) => name
                .strip_prefix(&format!("{root}/"))
                .map(str::to_owned)
                .unwrap_or_else(|| name.clone()),
            None => name.clone(),
        })
        .collect();

    // Files grouped per skill directory for has_scripts and metadata.
    let mut skill_manifest_indexes: HashMap<String, usize> = HashMap::new();
    for (index, normalized) in normalized_names.iter().enumerate() {
        if normalized.ends_with('/') {
            continue;
        }
        if let Some(skill_path) = match_layout(source.layout, normalized)
            && normalized.as_str() == format!("{skill_path}/{SKILL_MANIFEST_FILE}")
        {
            skill_manifest_indexes.insert(skill_path, index);
        }
    }
    let mut skill_files: HashMap<String, Vec<String>> = HashMap::new();
    for normalized in &normalized_names {
        if normalized.ends_with('/') {
            continue;
        }
        for skill_path in skill_manifest_indexes.keys() {
            if normalized.starts_with(&format!("{skill_path}/")) {
                skill_files
                    .entry(skill_path.clone())
                    .or_default()
                    .push(normalized.clone());
            }
        }
    }

    let mut plugin_versions: HashMap<String, String> = HashMap::new();
    let mut marketplace: Option<serde_json::Value> = None;
    for (index, normalized) in normalized_names.iter().enumerate() {
        if normalized.ends_with("/.claude-plugin/plugin.json") {
            if let Some(bytes) = read_entry_bytes(&mut archive, index)
                && let Ok(value) = serde_json::from_slice::<serde_json::Value>(&bytes)
                && let Some(version) = json_string(&value, "version")
            {
                let plugin_dir = normalized.trim_end_matches("/.claude-plugin/plugin.json").to_owned();
                plugin_versions.insert(plugin_dir, version);
            }
        } else if normalized == ".claude-plugin/marketplace.json"
            && let Some(bytes) = read_entry_bytes(&mut archive, index)
        {
            marketplace = serde_json::from_slice::<serde_json::Value>(&bytes).ok();
        }
    }

    let mut skills = Vec::new();
    for (skill_path, manifest_index) in skill_manifest_indexes {
        let Some(bytes) = read_entry_bytes(&mut archive, manifest_index) else {
            continue;
        };
        let Ok(content) = String::from_utf8(bytes) else {
            continue;
        };
        let Some(meta) = parse_skill_frontmatter_meta(&content) else {
            continue;
        };
        let dir_name = skill_path.rsplit('/').next().unwrap_or(&skill_path).to_owned();
        let name = if meta.name.is_empty() { dir_name } else { meta.name };
        let version = meta
            .version
            .or_else(|| {
                // Plugin layout: plugins/<plugin>/skills/<skill> -> plugin.json
                let parts: Vec<&str> = skill_path.split('/').collect();
                if parts.len() == 4 && parts[0] == "plugins" {
                    let plugin_dir = format!("plugins/{}", parts[1]);
                    plugin_versions.get(&plugin_dir).cloned()
                } else {
                    None
                }
            })
            .or_else(|| {
                marketplace
                    .as_ref()
                    .and_then(|marketplace| marketplace_version(marketplace, &skill_path))
            });
        let files = skill_files.get(&skill_path).cloned().unwrap_or_default();
        let has_scripts = files.iter().any(|file| {
            std::path::Path::new(file)
                .extension()
                .and_then(|ext| ext.to_str())
                .is_some_and(|ext| SCRIPT_EXTENSIONS.contains(&ext.to_ascii_lowercase().as_str()))
        });
        let license = meta
            .license
            .or_else(|| Some(source.license.to_owned()))
            .filter(|value| !value.is_empty());
        skills.push(ArchiveSkill {
            name,
            path: skill_path,
            description: normalize_market_description(&meta.description),
            version,
            license,
            has_scripts,
        });
    }

    skills.sort_by(|left, right| left.name.cmp(&right.name).then(left.path.cmp(&right.path)));
    Ok(skills)
}

/// Resolve the archive skill directory for `name` (re-scans the archive).
pub fn find_archive_skill(
    source: &SourceDef,
    zip_bytes: &[u8],
    name: &str,
) -> Result<Option<ArchiveSkill>, ExtensionError> {
    let mut matches: Vec<ArchiveSkill> = scan_archive_skills(source, zip_bytes)?
        .into_iter()
        .filter(|skill| skill.name == name)
        .collect();
    if matches.len() > 1 {
        // Prefer the shallowest path (e.g. avoid duplicate nested copies).
        matches.sort_by_key(|skill| skill.path.matches('/').count());
    }
    Ok(matches.into_iter().next())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use zip::write::SimpleFileOptions;

    fn build_zip(entries: &[(&str, &str)]) -> Vec<u8> {
        let mut cursor = std::io::Cursor::new(Vec::new());
        {
            let mut writer = zip::ZipWriter::new(&mut cursor);
            let options = SimpleFileOptions::default();
            for (path, content) in entries {
                writer.start_file(*path, options).unwrap();
                writer.write_all(content.as_bytes()).unwrap();
            }
            writer.finish().unwrap();
        }
        cursor.into_inner()
    }

    fn skill_md(name: &str, description: &str) -> String {
        format!("---\nname: {name}\ndescription: {description}\n---\n\n# {name}\n")
    }

    #[test]
    fn scans_skills_root_layout_and_strips_archive_root() {
        let source = SourceDef::find("anthropics-skills").unwrap();
        let alpha = skill_md("alpha", "Alpha skill description");
        let zip = build_zip(&[
            ("skills-main/README.md", "# repo"),
            ("skills-main/skills/alpha/SKILL.md", &alpha),
            ("skills-main/skills/alpha/references/guide.md", "guide"),
            ("skills-main/skills/no-desc/SKILL.md", "---\nname: no-desc\n---\nbody"),
            ("skills-main/other/not-a-skill/SKILL.md", &alpha),
        ]);
        let skills = scan_archive_skills(source, &zip).unwrap();
        assert_eq!(skills.len(), 1);
        assert_eq!(skills[0].name, "alpha");
        assert_eq!(skills[0].path, "skills/alpha");
        assert_eq!(skills[0].description, "Alpha skill description");
        assert_eq!(skills[0].license.as_deref(), Some("Apache-2.0"));
        assert!(!skills[0].has_scripts);
        assert!(skills[0].version.is_none());
    }

    #[test]
    fn scans_plugin_layout_with_plugin_json_version_and_excludes_fixtures() {
        let source = SourceDef::find("trailofbits-skills").unwrap();
        let sharp = skill_md(
            "sharp-edges",
            "Identifies error-prone APIs.\n  Use when   reviewing designs.",
        );
        let fixture = skill_md("fixture-skill", "Fixtures must be excluded");
        let zip = build_zip(&[
            (
                "skills-main/plugins/sharp-edges/.claude-plugin/plugin.json",
                r#"{"name":"sharp-edges","version":"1.1.3"}"#,
            ),
            ("skills-main/plugins/sharp-edges/skills/sharp-edges/SKILL.md", &sharp),
            (
                "skills-main/plugins/sharp-edges/skills/sharp-edges/scripts/check.py",
                "print('x')",
            ),
            (
                "skills-main/plugins/code-improver/tests/fixtures/fix-skill/SKILL.md",
                &fixture,
            ),
            (
                "skills-main/plugins/other/skills/other/SKILL.md",
                &skill_md("other", "Other"),
            ),
        ]);
        let skills = scan_archive_skills(source, &zip).unwrap();
        let names: Vec<&str> = skills.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, vec!["other", "sharp-edges"]);
        let sharp = skills.iter().find(|s| s.name == "sharp-edges").unwrap();
        assert_eq!(sharp.path, "plugins/sharp-edges/skills/sharp-edges");
        assert_eq!(sharp.version.as_deref(), Some("1.1.3"));
        assert_eq!(sharp.license.as_deref(), Some("CC-BY-SA-4.0"));
        assert!(sharp.has_scripts);
        assert_eq!(
            sharp.description,
            "Identifies error-prone APIs. Use when reviewing designs."
        );
        let other = skills.iter().find(|s| s.name == "other").unwrap();
        assert_eq!(other.path, "plugins/other/skills/other");
        assert!(!other.has_scripts);
    }

    #[test]
    fn falls_back_to_marketplace_version_and_truncates_description() {
        let source = SourceDef::find("addyosmani-agent-skills").unwrap();
        let long_desc = "word ".repeat(200);
        let skill = skill_md("security-and-hardening", &long_desc);
        let zip = build_zip(&[
            (
                "agent-skills-main/.claude-plugin/marketplace.json",
                r#"{"plugins":[{"name":"agent-skills","version":"0.6.21"}]}"#,
            ),
            ("agent-skills-main/skills/security-and-hardening/SKILL.md", &skill),
        ]);
        let skills = scan_archive_skills(source, &zip).unwrap();
        assert_eq!(skills.len(), 1);
        assert_eq!(skills[0].version.as_deref(), Some("0.6.21"));
        assert!(skills[0].description.chars().count() <= 500);
        assert!(!skills[0].description.contains("  "));
    }

    #[test]
    fn frontmatter_version_and_license_win_over_source_defaults() {
        let source = SourceDef::find("obra-superpowers").unwrap();
        let skill = "---\nname: custom\ndescription: Custom\nversion: 2.0.0\nlicense: BSD-3-Clause\n---\n";
        let zip = build_zip(&[("superpowers-main/skills/custom/SKILL.md", skill)]);
        let skills = scan_archive_skills(source, &zip).unwrap();
        assert_eq!(skills[0].version.as_deref(), Some("2.0.0"));
        assert_eq!(skills[0].license.as_deref(), Some("BSD-3-Clause"));
    }
}
