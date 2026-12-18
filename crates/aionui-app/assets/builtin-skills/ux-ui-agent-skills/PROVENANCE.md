# PROVENANCE — ux-ui-agent-skills (XIAS)

- Source: https://github.com/plugin87/ux-ui-agent-skills
- Version / pinned commit: v3.1.1 / `d0ee2fa38edea5eba0b3d3a4a43f6b7e9ab923a6` (2026-11-18)
- License: MIT (see `LICENSE`, Copyright (c) 2026 Thientan Soparat)
- Bundled for AionUi built-in assistant `ux-ui-agent-skills` (REQ-040 / P5-877), 2026-12-18.
- Upstream tree: 2,721 files / 40,113,840 B. Copied core: 195 upstream files / 1,321,067 B (before local `SKILL.md` and `PROVENANCE.md`):
  - `.claude/skills/` (26 SKILL.md), `.claude/rules/` (7 rules), `.claude/agents/design-critic.md`
  - `accessibility/`, `bin/`, `components/`, `content/`, `docs/`, `frameworks/`, `hooks/`, `mcp/`, `reference/`, `scripts/`, `taste/`, `templates/`, `tokens/`, `workflows/`
  - root `CLAUDE.md`, `AGENTS.md`, `README.md`, `CHANGELOG.md`, `LICENSE`, `SECURITY.md`, `CONTEXT.md`, `package.json`, `stats.json`
- Excluded from upstream: `design-systems/` (2,148 files / ~28.1 MB library; intentionally omitted for binary size), `examples/` (5.1 MB), `tests/`, `evals/`, `plugin-evals/`, `.github/`, `.claude-plugin/`, `.claude/settings.json`, `package-lock.json`, `.gitignore`, `.mcp.example.json`, `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`.
- Local additions: root `SKILL.md` (AionUi single-skill entry wrapper and path/omission adaptation) and this `PROVENANCE.md`; assistant rules live under `builtin-assistants/rules/ux-ui-agent-skills.*.md`.
- Runtime notes: upstream files are unchanged. Sub-skills refer to `${CLAUDE_SKILL_DIR}/../../..` as the kit root; the local root `SKILL.md` documents how to map that variable to this skill directory. Gate scripts need Node.js 20+, Python 3, and Chrome for the 34 browser gates; without them the skill runs in guidance-only mode.
