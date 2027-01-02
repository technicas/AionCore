# Runs the `just push` gate with a visible progress window.
#
# Why: AGENTS requires the gate to be watchable by a human. Running `just push`
# from an agent shell gives no visible progress; this wrapper guarantees one.
#
# Behavior:
# - Windows: starts a pwsh window that follows the log (kept open after the gate
#   so failures can be read), verifies via EnumWindows that the window is
#   actually visible (prints window_visible/window_pid at the top of the log;
#   a failed self-check is reported as false and the gate still runs).
# - macOS/Linux: no window; degrades to `just push 2>&1 | Tee-Object` (the
#   PowerShell equivalent of `| tee` with ${PIPESTATUS[0]}).
# - Exit code of `just push` is passed through unchanged; it is also written to
#   <log>.exit and the log ends with `GATE_DONE exit=<n>`.
#
# Usage:
#   pwsh scripts/gate-push.ps1
#   pwsh scripts/gate-push.ps1 -NoWindow
#   pwsh scripts/gate-push.ps1 -JustArgs "-u origin feat/branch"
param(
    [switch]$NoWindow,
    [int]$Tail = 40,
    [string]$JustArgs = '',
    [switch]$CheckToolchain,
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$Rest
)

# A bare `pwsh -NoProfile` does not inherit the agent shell's PATH, so cargo may
# be missing even though the fork keeps a self-contained toolchain. Probe the
# fork root (repo/../..) and wire RUSTUP_HOME/CARGO_HOME/PATH when found.
function Ensure-ForkToolchain {
    $forkRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
    if (-not (Get-Command cargo -ErrorAction SilentlyContinue)) {
        $rustHome = Join-Path $forkRoot '.tools\rust'
        $cargoExe = Join-Path $rustHome 'bin\cargo.exe'
        if (Test-Path $cargoExe) {
            $env:RUSTUP_HOME = $rustHome
            $env:CARGO_HOME = $rustHome
            $env:PATH = (Join-Path $rustHome 'bin') + [IO.Path]::PathSeparator + $env:PATH
            Write-Host "using fork rust toolchain: $rustHome"
        } else {
            Write-Warning "cargo not found on PATH and no fork toolchain at $rustHome; the gate may fail"
        }
    }
}

$ErrorActionPreference = 'Stop'

Ensure-ForkToolchain
if ($CheckToolchain) {
    foreach ($name in 'cargo', 'rustc', 'node', 'bun', 'just') {
        $cmd = Get-Command $name -ErrorAction SilentlyContinue | Select-Object -First 1
        if ($cmd) { Write-Host "$name=$($cmd.Source)" } else { Write-Host "$name=<missing>" }
    }
    exit 0
}

$repo = Split-Path -Leaf (Split-Path -Parent $PSScriptRoot)
$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
$tempRoot = if ($env:TEMP) { $env:TEMP } else { [IO.Path]::GetTempPath() }
$logDir = Join-Path $tempRoot "aionui-gate-$repo"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null
$log = Join-Path $logDir "gate-$stamp.log"
$title = "AIONUI GATE $repo $stamp"

function Write-GateLog([string]$line) {
    Add-Content -LiteralPath $log -Value $line -Encoding utf8
}

$forward = @()
if ($JustArgs.Trim()) { $forward += ($JustArgs.Trim() -split '\s+') }
if ($Rest) { $forward += $Rest }

Write-GateLog "repo=$repo"
Write-GateLog "log=$log"
Write-GateLog "started=$(Get-Date -Format o)"
Write-GateLog "forwarded_args=$($forward -join ' ')"

$isWindowsHost = ($PSVersionTable.PSEdition -eq 'Desktop') -or [bool]$IsWindows
$windowPid = 0
$windowOwnerPid = 0
$windowVisible = $false

if (-not $NoWindow -and $isWindowsHost) {
    $hostExe = (Get-Command pwsh -ErrorAction SilentlyContinue | Select-Object -First 1).Source
    if (-not $hostExe) { $hostExe = (Get-Command powershell -ErrorAction SilentlyContinue | Select-Object -First 1).Source }
    $escapedLog = $log.Replace("'", "''")
    $windowCommand = "`$Host.UI.RawUI.WindowTitle='$title'; Get-Content -LiteralPath '$escapedLog' -Wait -Tail $Tail"
    $window = Start-Process -FilePath $hostExe -ArgumentList '-NoExit', '-Command', $windowCommand -WindowStyle Normal -PassThru
    $windowPid = $window.Id
    Start-Sleep -Milliseconds 1500
    try {
        if (-not ('AionUiGateWindowProbe' -as [type])) {
            Add-Type @"
using System;
using System.Text;
using System.Runtime.InteropServices;
public class AionUiGateWindowProbe {
    public delegate bool EnumProc(IntPtr h, IntPtr l);
    [DllImport("user32.dll")] public static extern bool EnumWindows(EnumProc cb, IntPtr l);
    [DllImport("user32.dll")] public static extern uint GetWindowThreadProcessId(IntPtr h, out uint pid);
    [DllImport("user32.dll")] public static extern bool IsWindowVisible(IntPtr h);
    [DllImport("user32.dll", CharSet=CharSet.Unicode)] public static extern int GetWindowText(IntPtr h, StringBuilder s, int n);
}
"@
        }
        $script:probeMatch = $false
        $script:probePid = 0
        $probe = [AionUiGateWindowProbe+EnumProc]{
            param($h, $l)
            if ([AionUiGateWindowProbe]::IsWindowVisible($h)) {
                $sb = New-Object System.Text.StringBuilder 256
                [void][AionUiGateWindowProbe]::GetWindowText($h, $sb, 256)
                if ($sb.ToString() -eq $title) {
                    $ownerPid = 0
                    [void][AionUiGateWindowProbe]::GetWindowThreadProcessId($h, [ref]$ownerPid)
                    $script:probeMatch = $true
                    $script:probePid = [int]$ownerPid
                }
            }
            return $true
        }
        [void][AionUiGateWindowProbe]::EnumWindows($probe, [IntPtr]::Zero)
        $windowVisible = [bool]$script:probeMatch
        $windowOwnerPid = [int]$script:probePid
    } catch {
        $windowVisible = $false
    }
}

if ($NoWindow -or -not $isWindowsHost) {
    Write-GateLog 'window_enabled=false'
    Write-GateLog 'window_visible=n/a'
} else {
    Write-GateLog "window_pid=$windowPid"
    Write-GateLog "window_owner_pid=$windowOwnerPid"
    Write-GateLog "window_visible=$windowVisible"
}
if (-not $NoWindow -and $isWindowsHost -and -not $windowVisible) {
    Write-GateLog 'WARNING: progress window self-check failed; continuing (log is still written)'
    Write-Host "WARNING: could not confirm the progress window is visible; log: $log" -ForegroundColor Yellow
}

$env:AIONUI_GATE_WRAPPER = '1'
$exitCode = 1
$exitCodeAssigned = $false
try {
    # P5-1470 C-4-2: run with Continue so a host/console non-terminating error
    # (e.g. the progress window closing with Win32 0xE9) cannot abort the run
    # and overwrite a successful `just push` exit code. The child's own exit
    # code stays authoritative; an unset code still means failure.
    $ErrorActionPreference = 'Continue'
    $global:LASTEXITCODE = $null
    # P5-1841/P5-1842 (design-drafts/p1841/design-c.md, design-drafts/p1856/design.md):
    # run `just push` through .NET Process with stdout/stderr pumped line-by-line into
    # the log, and wait for the direct child only. The old `& just push @forward 2>&1 >> $log`
    # was a PowerShell pipe that waited for EOF: on AionCore a leaked grandchild kept the
    # pipe write end open long after `just` exited, so the wrapper hung ~54-55 min before
    # GATE_DONE (fork.84 09:29:46 -> 10:23:47, fork.87 04:45:11 -> 05:40:17). A cmd-side
    # file redirect avoids the EOF wait but holds the log file without write sharing,
    # which makes the finalize Add-Content fail (isolated test f). The pump writes the log
    # itself and closes before finalize, so neither problem applies. P5-1856: event
    # callbacks only enqueue (Interlocked pending + last-activity); Run pumps while waiting
    # and drains the queue after exit (both streams at EOF, or >= 100 ms idle; cap 5 s)
    # before closing, and write failures are contained and counted instead of escaping to
    # the ThreadPool. Output is decoded as UTF-8: UTF-8 sources keep CJK, local code page
    # 936 sources (e.g. cmd echo of CJK text) become U+FFFD; ASCII verdict lines are
    # unaffected.
    if (-not ('AionUiGateLogPump' -as [type])) {
        Add-Type -TypeDefinition @'
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Text;
using System.Threading;

public static class AionUiGateLogPump
{
    private static readonly object Sync = new object();
    private static readonly UTF8Encoding Utf8 = new UTF8Encoding(false);
    private static volatile bool _closed;
    private static string _log;
    private static ConcurrentQueue<string> _queue = new ConcurrentQueue<string>();
    private static int _pending;
    private static int _eofCount;
    private static int _writeErrors;
    private static int _reportedError;
    private static long _lastActivityTicks;

    private static void OnLine(string line)
    {
        if (line == null) { Interlocked.Increment(ref _eofCount); return; }
        if (_closed) return;
        Interlocked.Increment(ref _pending);
        Interlocked.Exchange(ref _lastActivityTicks, Stopwatch.GetTimestamp());
        try
        {
            _queue.Enqueue(line);
        }
        catch (Exception ex)
        {
            Interlocked.Increment(ref _writeErrors);
            if (Interlocked.CompareExchange(ref _reportedError, 1, 0) == 0)
            {
                try { Console.Error.WriteLine("AionUiGateLogPump: line enqueue failed: " + ex.Message); } catch { }
            }
        }
        finally
        {
            Interlocked.Exchange(ref _lastActivityTicks, Stopwatch.GetTimestamp());
            Interlocked.Decrement(ref _pending);
        }
    }

    // Writes every queued line in one open/append/close; never throws to the caller.
    private static void Pump()
    {
        if (_closed || _queue.IsEmpty) return;
        lock (Sync)
        {
            if (_closed) return;
            List<string> batch = new List<string>();
            string line;
            while (_queue.TryDequeue(out line)) batch.Add(line);
            if (batch.Count == 0) return;
            for (int i = 0; ; i++)
            {
                try
                {
                    using (FileStream fs = new FileStream(_log, FileMode.Append, FileAccess.Write, FileShare.ReadWrite | FileShare.Delete))
                    using (StreamWriter sw = new StreamWriter(fs, Utf8))
                    {
                        for (int k = 0; k < batch.Count; k++) { sw.Write(batch[k]); sw.Write('\n'); }
                    }
                    return;
                }
                catch (Exception ex)
                {
                    if (i >= 20)
                    {
                        Interlocked.Add(ref _writeErrors, batch.Count);
                        if (Interlocked.CompareExchange(ref _reportedError, 1, 0) == 0)
                        {
                            try { Console.Error.WriteLine("AionUiGateLogPump: log append failed (dropped " + batch.Count + " line(s)): " + ex.Message); } catch { }
                        }
                        return;
                    }
                    Thread.Sleep(5);
                }
            }
        }
    }

    public static int Run(string fileName, string[] args, string workingDirectory, string logPath)
    {
        _log = logPath;
        _closed = false;
        _queue = new ConcurrentQueue<string>();
        Interlocked.Exchange(ref _pending, 0);
        Interlocked.Exchange(ref _eofCount, 0);
        Interlocked.Exchange(ref _writeErrors, 0);
        Interlocked.Exchange(ref _reportedError, 0);
        Interlocked.Exchange(ref _lastActivityTicks, Stopwatch.GetTimestamp());
        ProcessStartInfo psi = new ProcessStartInfo(fileName);
        psi.UseShellExecute = false;
        psi.RedirectStandardOutput = true;
        psi.RedirectStandardError = true;
        psi.StandardOutputEncoding = Utf8;
        psi.StandardErrorEncoding = Utf8;
        psi.WorkingDirectory = workingDirectory;
        foreach (string a in args) psi.ArgumentList.Add(a);

        using (Process p = new Process())
        {
            p.StartInfo = psi;
            p.OutputDataReceived += (s, e) => OnLine(e.Data);
            p.ErrorDataReceived += (s, e) => OnLine(e.Data);
            p.Start();
            p.BeginOutputReadLine();
            p.BeginErrorReadLine();
            // Wait for the direct child only (HasExited poll). Do not use
            // WaitForExit(): on .NET 11 both WaitForExit() and WaitForExit(-1)
            // still wait for the async readers / pipe EOF (7.2 s with a
            // grandchild holding the pipe for 8 s; WaitForExit(int.MaxValue)
            // and this poll return in ~0.2 s). Output is pumped while waiting.
            while (!p.HasExited) { Pump(); Thread.Sleep(15); }
            int code = p.ExitCode;
            // Drain the queue before closing: wait until nothing is pending, the
            // queue is empty and either both pipes reached EOF (e.Data == null on
            // each stream) or no line arrived for >=100 ms; cap the drain at 5 s
            // (a leaked grandchild that keeps writing must not extend the wait).
            Stopwatch drain = Stopwatch.StartNew();
            while (true)
            {
                Pump();
                long last = Interlocked.Read(ref _lastActivityTicks);
                double idleMs = (Stopwatch.GetTimestamp() - last) * 1000.0 / Stopwatch.Frequency;
                if (_queue.IsEmpty && Volatile.Read(ref _pending) == 0 && (Volatile.Read(ref _eofCount) >= 2 || idleMs >= 100)) break;
                if (drain.ElapsedMilliseconds >= 5000)
                {
                    try { Console.Error.WriteLine("AionUiGateLogPump: drain timeout after 5000 ms (pending=" + Volatile.Read(ref _pending) + ", eof=" + Volatile.Read(ref _eofCount) + ")"); } catch { }
                    break;
                }
                Thread.Sleep(5);
            }
            lock (Sync) { _closed = true; }
            int errors = Volatile.Read(ref _writeErrors);
            if (errors > 0)
            {
                try { Console.Error.WriteLine("AionUiGateLogPump: dropped " + errors + " line(s) because the log could not be written"); } catch { }
            }
            return code;
        }
    }
}
'@
    }
    $pumpArgs = @('push') + @($forward | ForEach-Object { [string]$_ })
    $exitCode = [int][AionUiGateLogPump]::Run('just', [string[]]$pumpArgs, (Get-Location).ProviderPath, $log)
    $exitCodeAssigned = $true
} catch {
    if (-not $exitCodeAssigned) {
        try { Add-Content -LiteralPath $log -Value "ERROR: $($_.Exception.Message)" -Encoding utf8 } catch { Write-Host "WARN: could not append error to log" }
        $exitCode = 1
    } else {
        try { Add-Content -LiteralPath $log -Value "WARN: post-run error ignored: $($_.Exception.Message)" -Encoding utf8 } catch { Write-Host "WARN: post-run error (log append failed)" }
    }
}

# P5-1470 C-4-2: finalize steps are independent; a failing finalize step only
# warns and never changes the child's exit code.
function Invoke-GateFinalStep {
    param([string]$Name, [scriptblock]$Body)
    $ErrorActionPreference = 'Stop'
    try {
        & $Body
    } catch {
        $reason = "$($_.Exception.Message)"
        try { Write-Host "WARN: finalize step '$Name' failed: $reason" } catch { }
        try {
            Add-Content -LiteralPath $log -Value "WARN: finalize step '$Name' failed: $reason" -Encoding utf8
        } catch {
            Write-Host "WARN: could not append finalize warning for '$Name' to log"
        }
    }
}
Invoke-GateFinalStep 'finished' { Write-GateLog "finished=$(Get-Date -Format o)" }
Invoke-GateFinalStep 'exit-file' { Set-Content -LiteralPath "$log.exit" -Value $exitCode -Encoding ascii }
Invoke-GateFinalStep 'gate-done' { Add-Content -LiteralPath $log -Value "GATE_DONE exit=$exitCode" -Encoding utf8 }
Invoke-GateFinalStep 'tail' { Get-Content -LiteralPath $log -Tail 20 | Write-Host }
Invoke-GateFinalStep 'summary' {
    Write-Host "gate log: $log"
    Write-Host "GATE_DONE exit=$exitCode"
}
exit $exitCode
