# PROVENANCE — hallmark

- Source: https://github.com/Nutlope/hallmark
- Pinned commit: `04977e15f3dfd6ee4b74c887dac3eb52665d6c92` (2026-11-11, HEAD of `main`; no GitHub Release)
- Source path: `skills/hallmark/`
- License: MIT (see `LICENSE`, Copyright (c) 2026 Hallmark contributors)
- Bundled for AionUi built-in assistant `hallmark` (REQ-040 / P5-877), 2026-12-18.
- Included: `SKILL.md`, `LICENSE`, `agents/openai.yaml`, `references/` (including 50 themes: 50 `.md` + 50 `.jpg`), `scripts/` production scripts and `scripts/photos.json`.
- Excluded: `scripts/fixtures/` test fixtures (18 files) and `*.test.mjs` test scripts (4 files) — 22 upstream files; upstream repo `site/`, `eval/`, `docs/` and other non-skill files were not copied.
- Result: 165 upstream files, 6,907,657 B (plus this `PROVENANCE.md`).
- Runtime notes: Node.js 18+ is optional for `scripts/sloplint.mjs` / `theme.mjs` / `capture.mjs`; `sloplint --render` and screenshots additionally need `puppeteer-core` and Chrome. `scripts/photos.json` references Wikimedia Commons photo URLs (network needed if photos are fetched). `TOGETHER_API_KEY` is optional and drives only the image-comp step.
