# PROVENANCE — huashu-design

- Source: https://github.com/alchaincyf/huashu-design
- Version / pinned commit: v3.5.0 / `43dc901889c24750a5661fd8defdd98695c57155` (2026-12-10)
- License: MIT (see `LICENSE`, Copyright (c) 2026 alchaincyf (花叔 · 花生))
- Bundled for AionUi built-in assistant `huashu-design` (REQ-040 / P5-877), 2026-12-18.
- Upstream tree: 496 files / 49,327,790 B. Copied: 406 upstream files / 18,131,057 B (before local `PROVENANCE.md`):
  - root: `SKILL.md` (21,708 B), `LICENSE`, `SECURITY.md`, `README.md`, `package.json`
  - `references/` (48 files), `scripts/` (production scripts, `scripts/tests/` excluded), `demos/` (23 sample files)
  - `assets/`: root JSX/JS/HTML components, `appstore/`, `director-notes-samples/`, `sfx/`, `style-specimens/` (12 MB style samples), `vendor/` (Babel/React libraries used by `scripts/offline.py`)
- Excluded for size (safe-trim, documented degradation): `assets/bgm-*.mp3` (6 files, ~27 MB built-in background music), `assets/showcases/` (49 files / 3.3 MB sample gallery; not referenced by SKILL.md/references/scripts), `scripts/tests/` (29 files / 143 KB), `test-prompts.json`, `.env.example`, `.gitignore`, `cordis.patch.yml`, `package-lock.json`, `README.en.md`.
- Runtime notes: Python 3 and Node.js are optional/feature-dependent; `design_lint.py`/`polish.py`/`learn.py` work without Playwright (Playwright-based screenshot checks skip when absent); video/narration/PPTX export scripts need Node/Python tooling and some cloud scripts call external APIs (not auto-run). `scripts/cloud/` and `scripts/gen_image.py` are present but network/API use is opt-in. `$HD` (skill root) and `python3`→`python`/`py -3` handling are documented in the assistant rule entry. Built-in BGM library is omitted: audio/video flows should skip BGM or use user-provided music; `assets/showcases/` samples are omitted.
- Upstream scope note (SKILL.md): production web apps / backend systems are out of scope; use for HTML prototypes, slides, animations, infographics, App Store images, mini-program designs, etc.
