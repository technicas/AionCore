# PROVENANCE — unslop

- Source: https://github.com/heydamir/unslop
- Pinned commit: `7b01aa91a3f0074dadc00d6d4b3d098ab12dcbfd` (2026-12-18); updated 2026-12-20 from `896748a3220f50b16070b065941d9abba9e9b4f3` (2026-12-11, 13 upstream commits; includes story-step-0/real-original rule, proof-slot rule, snapshot local stylesheet read restriction, Windows path handling, story metadata validation).
- License: Creative Commons Attribution 4.0 International (CC BY 4.0) — see `LICENSE` (full license text; unchanged upstream).
- Attribution (required by CC BY 4.0 and by the skill itself): unslop was created by **Damir Sokolovsky (@heydamir)**, https://x.com/heydamir · https://heydamir.design/unslop · https://github.com/heydamir/unslop. Keep this credit in any copy or adaptation.
- Bundled for AionUi built-in assistant `unslop` (REQ-040 / P5-877), 2026-12-18.
- Included: upstream `skills/unslop/` 17 files / 1,459,100 B, unchanged (`SKILL.md` 33,522 B, 5 webp reference images, `references/*.md`, `scripts/{snapshot 11,156 B, story 25,601 B, story-path}.mjs`, `agents/openai.yaml`) + repo root `LICENSE` (18,657 B) + this `PROVENANCE.md`.
- Excluded: upstream `examples/`, `test/`, `.claude-plugin/`, `README.md`, `CITATION.cff`, `.gitignore` (not needed by the skill runtime).
- Runtime notes: Node.js + Playwright + Chromium are optional — only needed for live-site snapshot / story video generation (`scripts/snapshot.mjs`, `scripts/story.mjs`). Core guidance works offline without Node. Do not auto-install Playwright/Chromium. Optional image-generation tools are not bundled.
