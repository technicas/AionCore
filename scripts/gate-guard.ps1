# Rejects a direct `just push` on Windows unless it came from gate-push.ps1
# (AIONUI_GATE_WRAPPER=1) or an interactive terminal opted out explicitly
# (AIONUI_GATE_ALLOW_DIRECT=1). CI and macOS/Linux never run this guard.
$wrapped = $env:AIONUI_GATE_WRAPPER -eq '1'
$allowed = $env:AIONUI_GATE_ALLOW_DIRECT -eq '1'
if ($wrapped -or $allowed) { exit 0 }

Write-Host ''
Write-Host 'ERROR: on Windows, run the push gate through scripts/gate-push.ps1, not `just push` directly.' -ForegroundColor Red
Write-Host '  Usage: pwsh scripts/gate-push.ps1 [-NoWindow] [-Tail 40] [-JustArgs "<git push args>"]'
Write-Host '  The wrapper opens a visible progress window, writes the log under %TEMP%\aionui-gate-<repo>\,'
Write-Host '  and passes the `just push` exit code through unchanged.'
Write-Host '  Interactive terminals that really need a direct run: set AIONUI_GATE_ALLOW_DIRECT=1.'
Write-Host '  CI and macOS/Linux are unaffected by this guard.'
Write-Host ''
exit 2
