---
name: ux-ui-agent-skills
description: "UX/UI Agent Skills (XIAS) — design-system doctrine for coding agents: 26 runnable design skills, 52 component specs, DTCG tokens, 8 interaction states, 16 framework adapters, WCAG 2.2 AA/AAA, and 52 objective gates (34 in a real browser). Use when designing, reviewing, auditing, or implementing UI screens, components, design systems, accessibility, tokens, or design QA. AionUi compact edition: design-systems library, examples, tests and evals are omitted."
---

# UX/UI Agent Skills (XIAS) — AionUi compact edition

Bundled adaptation of `plugin87/ux-ui-agent-skills` v3.1.1 (MIT, commit `d0ee2fa38edea5eba0b3d3a4a43f6b7e9ab923a6`). This edition keeps the doctrine, 26 skills, 7 rules, component/accessibility specs, DTCG tokens, framework adapters, scripts and hooks. Upstream `design-systems/` (2,144 named systems, ~28 MB), `examples/`, `tests/`, `evals/`, `plugin-evals/` and `.github/` are intentionally not bundled.

## How to use this skill in AionUi

1. **Locate the kit root.** `KIT_ROOT` is the directory containing this `SKILL.md` (the materialized `builtin-skills/ux-ui-agent-skills/` folder). Read `KIT_ROOT/CLAUDE.md` first: it holds the Decision Framework, Verification Protocol, Request Router and Non-Negotiables.
2. **Pick a sub-skill and follow it.** Sub-skills live at `KIT_ROOT/.claude/skills/<name>/SKILL.md` (list below). Upstream sub-skills use `${CLAUDE_SKILL_DIR}/../../..` for the kit root; in this bundle `CLAUDE_SKILL_DIR` means `KIT_ROOT/.claude/skills/<name>` so `../../..` resolves to `KIT_ROOT`. Before running any command copied from a sub-skill, replace `${CLAUDE_SKILL_DIR}` with the absolute sub-skill directory (or export `CLAUDE_SKILL_DIR="$KIT_ROOT/.claude/skills/<name>"` in that shell invocation). Example Step 0 check: `ls "$KIT_ROOT/tokens" >/dev/null 2>&1 && echo KIT_OK || echo KIT_MISSING`.
3. **Load references on demand (do not bulk-read):**
   - Rules: `KIT_ROOT/.claude/rules/{accessibility,brand-and-operations,components,frameworks,review-and-research,tokens-and-color,typography-and-spacing}.md`
   - Specs: `KIT_ROOT/components/*.md`, `KIT_ROOT/accessibility/*.md`, `KIT_ROOT/workflows/*.md`, `KIT_ROOT/tokens/*.json`, `KIT_ROOT/frameworks/adapters/*.md`, `KIT_ROOT/taste/*.md`
   - Critic: `KIT_ROOT/.claude/agents/design-critic.md` (use as an adversarial reviewer lens; if subagents are unavailable, run the critique checklist in the same turn and label it as self-review).
4. **Runtime and gates.** Node.js 20+, Python 3, and Chrome (for the 34 browser gates) are required to run scripts such as `scripts/gate.mjs`, `scripts/accuracy_report.mjs`, `scripts/measure_render.mjs`, `scripts/verify_states.mjs`, `scripts/lint_hardcodes.py`, `scripts/validate_tokens.py`. Playwright/axe-core are dev dependencies declared in `package.json`; do **not** auto-install packages or download browsers, do not assume network access. If a runtime or dependency is missing, continue in **guidance-only mode** using the doctrine/specs, explicitly list which gates were skipped, and never invent a contrast ratio, pass count, or N/N result. If a browser is unavailable, a render gate printing `SKIPPED` is **not** a pass.
5. **Omitted upstream material (graceful fallback).**
   - `design-systems/library/*`, `design-systems/catalog.md`, `design-systems/crosswalk.md`, `design-systems/interop-protocol.md` are not bundled. For `apply-aesthetic`, use archetypes plus the project's own design system instead of named library systems; for `migrate-design-system`, map by role/intent across the six axes and say the crosswalk table is unavailable; for `apply-aesthetic`/`design-screen` never claim a library system was loaded.
   - `examples/*` paths referenced by sub-skills (`examples/showcase/`, `examples/component-states/`, `examples/golden/`, etc.) are not bundled; build the needed harness or reference yourself and note that upstream examples are absent.
   - `tests/`, `evals/`, `plugin-evals/` are absent; do not run `npm test`/`node evals/run.mjs` expecting upstream fixtures.
6. **Respect the project's own system.** When working inside an existing product (e.g. AionUi), existing tokens, `DESIGN.md`, components and conventions take precedence over the kit's reference values; reuse them instead of replacing them. Follow the kit's non-negotiables (verified gates, tokens by intent, 8 states, WCAG 2.2, no emoji, paired typography/spacing discipline). Reply in the user's language (Chinese by default for AionUi users).

## Sub-skills (26, at `.claude/skills/<name>/SKILL.md`)

- `design-doctrine` — house rules for any design/UI work: verification protocol, no-emoji, token-by-intent, non-negotiables.
- `grill-me` — interrogate the brief before building; record unasked decisions.
- `design-tokens` — create/extend/audit DTCG tokens (primitive → semantic → component).
- `token-build` — token build pipeline (CSS variables, Tailwind, JS outputs).
- `brandkit` — generate an accessible brand design system from a brief.
- `apply-aesthetic` — apply a visual direction or archetype (named system library omitted; use archetypes/project system).
- `design-component` — component spec: anatomy, variants, sizes, 8 states, token mapping, accessibility.
- `design-screen` — end-to-end page/screen/app design.
- `design-code` — accessible, token-driven component code for any framework (adapters in `frameworks/`).
- `design-review` — 6-dimension weighted review + Nielsen heuristics + prioritized findings.
- `critique` — adversarial rejection-oriented critique after gates are green.
- `a11y-audit` — WCAG 2.2 AA/AAA + ARIA patterns with criterion-referenced findings.
- `design-qa` — QA gates: token/hardcode lint, axe, contrast, visual regression across states/themes/RTL.
- `gate` — run the one-command quality gate and report the real N/N.
- `data-dashboard` — dense analytical dashboards / trading terminals drawn from tokens.
- `image-to-code` — reference image/mockup to token-driven accessible code.
- `redesign` — audit and upgrade an existing site/app without breaking behavior.
- `prototype` — fidelity ladder and validation plan.
- `performance` — Core Web Vitals and UI performance rules.
- `ux-writing` — UI copy, errors, empty states, microcopy, voice and tone.
- `governance` — design-system evolution, SemVer, deprecation/contribution workflow.
- `migrate-design-system` — map to/from external design systems (Crosswalk Method; crosswalk tables omitted).
- `figma-integration` — Figma/code token sync (Figma MCP optional).
- `scaffold-project` — scaffold a new design-product project.
- `ship` — pre-release gate and checklist.
- `observe` — inspect local hook/session evidence of rule compliance.
