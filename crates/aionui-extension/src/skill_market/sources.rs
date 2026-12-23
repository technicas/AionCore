use aionui_api_types::SkillMarketSourceKind;

/// Directory layout used by a market source archive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceLayout {
    /// `skills/<skill>/SKILL.md`
    SkillsRoot,
    /// `plugins/<plugin>/skills/<skill>/SKILL.md`
    PluginsSkillsRoot,
}

/// Static definition of a skills market source (REQ-056).
///
/// The catalog is derived at runtime from the upstream GitHub archive; this
/// registry only records where to fetch and how to read each repository.
#[derive(Debug, Clone, Copy)]
pub struct SourceDef {
    pub id: &'static str,
    pub name: &'static str,
    pub kind: SkillMarketSourceKind,
    pub owner: &'static str,
    pub repo: &'static str,
    pub branch: &'static str,
    pub license: &'static str,
    pub layout: SourceLayout,
}

/// Default market sources, in display order.
pub const SOURCES: &[SourceDef] = &[
    SourceDef {
        id: "anthropics-skills",
        name: "Anthropic Skills",
        kind: SkillMarketSourceKind::Official,
        owner: "anthropics",
        repo: "skills",
        branch: "main",
        license: "Apache-2.0",
        layout: SourceLayout::SkillsRoot,
    },
    SourceDef {
        id: "obra-superpowers",
        name: "Superpowers",
        kind: SkillMarketSourceKind::Community,
        owner: "obra",
        repo: "superpowers",
        branch: "main",
        license: "MIT",
        layout: SourceLayout::SkillsRoot,
    },
    SourceDef {
        id: "addyosmani-agent-skills",
        name: "Addy Osmani Agent Skills",
        kind: SkillMarketSourceKind::Community,
        owner: "addyosmani",
        repo: "agent-skills",
        branch: "main",
        license: "MIT",
        layout: SourceLayout::SkillsRoot,
    },
    SourceDef {
        id: "trailofbits-skills",
        name: "Trail of Bits Skills",
        kind: SkillMarketSourceKind::Security,
        owner: "trailofbits",
        repo: "skills",
        branch: "main",
        license: "CC-BY-SA-4.0",
        layout: SourceLayout::PluginsSkillsRoot,
    },
];

impl SourceDef {
    pub fn find(id: &str) -> Option<&'static SourceDef> {
        SOURCES.iter().find(|source| source.id == id)
    }

    pub fn repo_url(&self) -> String {
        format!("https://github.com/{}/{}", self.owner, self.repo)
    }

    /// Default zip URL requested from codeload (no GitHub API involved).
    pub fn zip_url(&self) -> String {
        format!(
            "https://codeload.github.com/{}/{}/zip/refs/heads/{}",
            self.owner, self.repo, self.branch
        )
    }

    pub fn skill_page_url(&self, path: &str) -> String {
        format!("{}/tree/{}/{}", self.repo_url(), self.branch, path)
    }
}
