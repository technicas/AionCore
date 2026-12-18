# PROVENANCE — unslop

- Source: https://github.com/heydamir/unslop
- Pinned commit: `896748a3220f50b16070b065941d9abba9e9b4f3` (2026-12-11)
- License: Creative Commons Attribution 4.0 International (CC BY 4.0) — see `LICENSE` (full license text).
- Attribution (required by CC BY 4.0 and by the skill itself): unslop was created by **Damir Sokolovsky (@heydamir)**, https://x.com/heydamir · https://heydamir.design/unslop · https://github.com/heydamir/unslop. Keep this credit in any copy or adaptation.
- Bundled for AionUi built-in assistant `unslop` (REQ-040 / P5-877), 2026-12-18.
- Included: upstream `skills/unslop/` 17 files / 1,456,839 B, unchanged (`SKILL.md` 32,353 B, 5 webp reference images, `references/*.md`, `scripts/{snapshot,story,story-path}.mjs`, `agents/openai.yaml`) + repo root `LICENSE` + this `PROVENANCE.md`.
- Excluded: upstream `examples/`, `test/`, `.claude-plugin/`, `README.md`, `CITATION.cff`, `.gitignore` (not needed by the skill runtime).
- Runtime notes: Node.js + Playwright + Chromium are optional — only needed for live-site snapshot / story video generation (`scripts/snapshot.mjs`, `scripts/story.mjs`). Core guidance works offline without Node. Do not auto-install Playwright/Chromium. Optional image-generation tools are not bundled.
