#!/usr/bin/env bash
set -euo pipefail

if [[ -n "$(git diff --name-only)" ]]; then
    # Only stage tracked modifications (P5-1469 B1-2): `git add -A` would
    # sweep unrelated untracked files into the auto-fix commit.
    git add -u
    git commit -m "chore: apply auto-fixes (fmt + clippy)"
fi
