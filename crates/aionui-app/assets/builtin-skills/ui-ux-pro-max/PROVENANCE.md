# Provenance

- Source repository: <https://github.com/nextlevelbuilder/ui-ux-pro-max-skill>
- Pinned commit: `b8120d26abb98dd435d8fdc47f780e44475b357b` (main, 2026-12-17)
- License: MIT — see [LICENSE](./LICENSE) (Copyright (c) 2024 Next Level Builder)
- Imported paths from the upstream `.claude/skills/ui-ux-pro-max/`:
  `SKILL.md`, `data/`, `references/`, `scripts/*.py` (production scripts only),
  plus the repository root `LICENSE`.
- Excluded from upstream: `scripts/tests/` (tests and fixtures) and all
  repository-level files outside the skill directory.
- Upstream files are kept byte-identical. Only this `PROVENANCE.md` is added
  locally; the assistant wrapper lives in
  `assets/builtin-assistants/rules/ui-ux-pro-max.{locale}.md`.
- Runtime dependency: Python 3 (standard library only; upstream scripts make
  no network calls and install nothing). Third-party data notices are kept
  verbatim in `data/data-provenance.json` and `data/google-font-licenses.json`.
