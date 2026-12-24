$ErrorActionPreference = "Stop"

$changed = git diff --name-only
if ($LASTEXITCODE -ne 0) {
    exit $LASTEXITCODE
}

if (-not [string]::IsNullOrWhiteSpace(($changed -join "`n"))) {
    # Only stage tracked modifications (P5-1469 B1-2): `git add -A` would
    # sweep unrelated untracked files into the auto-fix commit.
    git add -u
    if ($LASTEXITCODE -ne 0) {
        exit $LASTEXITCODE
    }

    git commit -m "chore: apply auto-fixes (fmt + clippy)"
    exit $LASTEXITCODE
}
