//! Client-hosted terminal service backing the ACP `terminal/*` methods.
//!
//! When the initialize handshake advertises `clientCapabilities.terminal`,
//! an agent may delegate command execution to us: `terminal/create` spawns
//! the process HERE (via the runtime spawn Builder), the agent polls
//! `terminal/output` / awaits `terminal/wait_for_exit`, and either side can
//! `terminal/kill`. We own the process and the output buffer, so the UI can
//! stream output live and the user can stop a single command without
//! killing the agent.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use dashmap::DashMap;
use tokio::io::AsyncReadExt;
use tokio::process::Child;
use tokio::sync::{Mutex, watch};
use tracing::{info, warn};

/// Default retained-output cap when the agent does not send
/// `outputByteLimit` (protocol: truncate from the FRONT, at char boundary).
pub const DEFAULT_OUTPUT_BYTE_LIMIT: u64 = 1024 * 1024;

/// How long a running client terminal keeps counting as live background work
/// (upstream #4399 / BUG-076). This window bounds two things at once:
///
/// - the turn claim is held while a delegated command runs, so the agent's
///   trailing notifications are not attributed to the next turn;
/// - the idle scanner is kept away from an agent that is still working.
///
/// It must stay in the same order of magnitude as the idle-reclaim threshold
/// (`idle_scanner`), otherwise one leaked terminal would pin an agent for the
/// life of the process. 30 minutes matches the default idle threshold.
pub const LIVE_BACKGROUND_MAX_AGE: Duration = Duration::from_secs(30 * 60);

/// A client terminal whose exit has not been published yet.
struct RunningTerminal {
    started_at: Instant,
    /// The `live_background_tasks` probe runs on every drain poll (100 ms) and
    /// every idle scan, so the "exceeded the window" warning must be emitted
    /// once per terminal, not once per tick.
    warned: AtomicBool,
}

/// Terminal command exit outcome (mirrors ACP `TerminalExitStatus`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TerminalExit {
    pub exit_code: Option<u32>,
    /// Present when terminated by signal (e.g. user stop → SIGKILL).
    pub signaled: bool,
}

/// Snapshot returned by [`TerminalRegistry::output`].
#[derive(Debug, Clone)]
pub struct TerminalOutputSnapshot {
    pub output: String,
    pub truncated: bool,
    pub exit: Option<TerminalExit>,
}

struct TerminalEntry {
    /// Held for kill; `None` once reaped (by the poller or by a kill).
    child: Arc<Mutex<Option<Child>>>,
    buffer: Arc<Mutex<OutputBuffer>>,
    exit_rx: watch::Receiver<Option<TerminalExit>>,
    /// Kills publish the exit themselves — the reaper may be gone by then.
    exit_tx: watch::Sender<Option<TerminalExit>>,
    command_line: String,
}

struct OutputBuffer {
    data: String,
    truncated: bool,
    limit: usize,
}

impl OutputBuffer {
    fn push(&mut self, chunk: &str) {
        self.data.push_str(chunk);
        if self.data.len() > self.limit {
            // Truncate from the beginning at a char boundary (protocol MUST).
            let mut cut = self.data.len() - self.limit;
            while !self.data.is_char_boundary(cut) {
                cut += 1;
            }
            self.data.drain(..cut);
            self.truncated = true;
        }
    }
}

/// Terminal ids are minted from a PROCESS-global counter, not a per-registry
/// one: an agent restart builds a fresh registry, and a per-registry counter
/// would hand out `aionui-term-1` again — colliding with the card the
/// frontend still has on screen for the same conversation (cards are keyed by
/// terminal id).
static NEXT_TERMINAL_SEQ: AtomicU64 = AtomicU64::new(0);

/// All live terminals of ONE agent connection. Dropped/`kill_all`-ed with it.
#[derive(Default)]
pub struct TerminalRegistry {
    entries: Mutex<HashMap<String, TerminalEntry>>,
    /// Log correlation label (the owning conversation id; empty for probes).
    label: String,
    /// Fallback working directory when the agent sends no `cwd` — the
    /// conversation's workspace. Without it a command would inherit the
    /// aioncore process's cwd (the app bundle), which is never what the
    /// agent means.
    default_cwd: Option<std::path::PathBuf>,
    /// P5-268 (BUG-065/#4267): the conversation runtime env the AGENT process
    /// was spawned with (`AIONUI_HELPER_BIN` / `BASE_URL` / `USER_ID` /
    /// `CONVERSATION_ID` / `RUNTIME_TOKEN`). Client-hosted terminals execute
    /// commands on the agent's behalf and must see the same runtime context —
    /// without it `$AIONUI_HELPER_BIN` expanded empty and `aioncore config`
    /// failed with CONFIG_ENV_MISSING. Only this filtered set is inherited;
    /// provider keys and other spawn env never reach a terminal.
    inherited_env: Vec<(String, String)>,
    /// Synchronous mirror of the entries whose exit has not been published.
    /// [`Self::running_count`] is called from `IAgentTask::live_background_tasks`,
    /// a sync trait method polled every 100 ms, so it cannot await the
    /// `entries` mutex. Keyed by terminal id; removals are idempotent so the
    /// reaper, `kill` and `release` may all observe the same exit.
    running: Arc<DashMap<String, RunningTerminal>>,
}

impl TerminalRegistry {
    pub fn new(label: impl Into<String>, default_cwd: Option<std::path::PathBuf>) -> Self {
        Self {
            label: label.into(),
            default_cwd,
            ..Self::default()
        }
    }

    /// P5-268: same as [`Self::new`], plus the filtered `AIONUI_*` runtime env
    /// the agent process was spawned with. Applied to every terminal this
    /// registry spawns; an explicit `terminal/create` env entry still wins.
    pub fn with_runtime_env(
        label: impl Into<String>,
        default_cwd: Option<std::path::PathBuf>,
        inherited_env: Vec<(String, String)>,
    ) -> Self {
        Self {
            label: label.into(),
            default_cwd,
            inherited_env,
            ..Self::default()
        }
    }
}

/// Parameters for [`TerminalRegistry::create`] (decoded from
/// `terminal/create`).
pub struct CreateTerminalParams {
    pub command: String,
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
    pub cwd: Option<std::path::PathBuf>,
    pub output_byte_limit: Option<u64>,
}

impl TerminalRegistry {
    /// Spawn the command and register a terminal for it.
    pub async fn create(&self, params: CreateTerminalParams) -> Result<String, String> {
        // Agents disagree on the `command` contract: grok wraps itself in
        // `/bin/bash -lc '<line>'` (command + args), while codebuddy sends the
        // whole compound line — `sleep 2 && echo hi` — as a bare `command`
        // with no args, expecting shell interpretation (live-captured
        // 2026-08-05: direct exec ENOENTs on the compound string). Rule:
        // explicit args → exec verbatim; no args → run the line through the
        // platform shell.
        let mut builder = if params.args.is_empty() {
            #[cfg(unix)]
            {
                let mut b = aionui_runtime::Builder::new("/bin/sh");
                b.arg("-c").arg(&params.command);
                b
            }
            #[cfg(windows)]
            {
                let mut b = aionui_runtime::Builder::new("cmd");
                b.arg("/C").arg(&params.command);
                b
            }
        } else {
            let mut b = aionui_runtime::Builder::new(&params.command);
            b.args(&params.args);
            b
        };
        builder
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        for (k, v) in &self.inherited_env {
            builder.env(k, v);
        }
        for (k, v) in &params.env {
            // Agent-supplied env comes LAST so an explicit terminal/create
            // value overrides the inherited runtime context.
            builder.env(k, v);
        }
        if let Some(cwd) = params.cwd.as_ref().or(self.default_cwd.as_ref()) {
            builder.current_dir(cwd);
        }
        let mut child = builder.spawn().map_err(|e| format!("spawn failed: {e}"))?;

        let id = format!("aionui-term-{}", NEXT_TERMINAL_SEQ.fetch_add(1, Ordering::Relaxed) + 1);
        // Register for the sync live-background probe BEFORE the reaper task
        // starts: the reaper removes this entry when the child exits, and a
        // removal racing ahead of the insert would leave a stale entry behind.
        self.running.insert(
            id.clone(),
            RunningTerminal {
                started_at: Instant::now(),
                warned: AtomicBool::new(false),
            },
        );
        let command_line = std::iter::once(params.command.as_str())
            .chain(params.args.iter().map(String::as_str))
            .collect::<Vec<_>>()
            .join(" ");
        info!(
            conversation_id = %self.label,
            terminal_id = %id,
            command = %command_line,
            "client terminal created"
        );

        let limit = params.output_byte_limit.unwrap_or(DEFAULT_OUTPUT_BYTE_LIMIT) as usize;
        let buffer = Arc::new(Mutex::new(OutputBuffer {
            data: String::new(),
            truncated: false,
            limit: limit.max(1),
        }));
        let (exit_tx, exit_rx) = watch::channel(None);

        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let child = Arc::new(Mutex::new(Some(child)));

        // Reader task: drain both streams into the ring buffer. It may OUTLIVE
        // the command — a backgrounded grandchild inherits the pipes and holds
        // them open — so exit detection must not depend on it.
        let task_buffer = Arc::clone(&buffer);
        tokio::spawn(async move {
            let mut out = stdout;
            let mut err = stderr;
            let mut out_buf = [0u8; 8192];
            let mut err_buf = [0u8; 8192];
            let mut out_open = out.is_some();
            let mut err_open = err.is_some();
            while out_open || err_open {
                tokio::select! {
                    r = async { out.as_mut().unwrap().read(&mut out_buf).await }, if out_open => {
                        match r {
                            Ok(0) | Err(_) => out_open = false,
                            Ok(n) => task_buffer.lock().await.push(&String::from_utf8_lossy(&out_buf[..n])),
                        }
                    }
                    r = async { err.as_mut().unwrap().read(&mut err_buf).await }, if err_open => {
                        match r {
                            Ok(0) | Err(_) => err_open = false,
                            Ok(n) => task_buffer.lock().await.push(&String::from_utf8_lossy(&err_buf[..n])),
                        }
                    }
                }
            }
        });

        // Reaper: poll the DIRECT child. `sh -c 'sleep 30 &'` exits instantly
        // while its backgrounded child keeps the stdout pipe open, so waiting
        // on stream EOF would hang the terminal forever (live-reproduced).
        // try_wait is polled rather than awaiting `wait()` under the lock so a
        // concurrent kill can always take the mutex.
        let reap_child = Arc::clone(&child);
        let reap_tx = exit_tx.clone();
        let reap_id = id.clone();
        let reap_running = Arc::clone(&self.running);
        tokio::spawn(async move {
            loop {
                {
                    let mut guard = reap_child.lock().await;
                    match guard.as_mut() {
                        Some(c) => match c.try_wait() {
                            Ok(Some(status)) => {
                                *guard = None;
                                #[cfg(unix)]
                                let signaled = {
                                    use std::os::unix::process::ExitStatusExt as _;
                                    status.signal().is_some()
                                };
                                #[cfg(not(unix))]
                                let signaled = false;
                                reap_running.remove(&reap_id);
                                let _ = reap_tx.send(Some(TerminalExit {
                                    exit_code: status.code().map(|c| c as u32),
                                    signaled,
                                }));
                                return;
                            }
                            Ok(None) => {}
                            Err(e) => {
                                warn!(terminal_id = %reap_id, error = %e, "terminal wait failed");
                                *guard = None;
                                reap_running.remove(&reap_id);
                                let _ = reap_tx.send(Some(TerminalExit {
                                    exit_code: None,
                                    signaled: false,
                                }));
                                return;
                            }
                        },
                        // A kill (or release) already reaped and published.
                        None => return,
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        });

        self.entries.lock().await.insert(
            id.clone(),
            TerminalEntry {
                child,
                buffer,
                exit_rx,
                exit_tx,
                command_line,
            },
        );
        Ok(id)
    }

    /// Current output snapshot (protocol `terminal/output`).
    pub async fn output(&self, terminal_id: &str) -> Option<TerminalOutputSnapshot> {
        let entries = self.entries.lock().await;
        let entry = entries.get(terminal_id)?;
        let buf = entry.buffer.lock().await;
        Some(TerminalOutputSnapshot {
            output: buf.data.clone(),
            truncated: buf.truncated,
            exit: *entry.exit_rx.borrow(),
        })
    }

    /// The command line a terminal is running (for UI display).
    pub async fn command_line(&self, terminal_id: &str) -> Option<String> {
        let entries = self.entries.lock().await;
        Some(entries.get(terminal_id)?.command_line.clone())
    }

    /// Await command completion (protocol `terminal/wait_for_exit`).
    pub async fn wait_for_exit(&self, terminal_id: &str) -> Option<TerminalExit> {
        let mut rx = {
            let entries = self.entries.lock().await;
            entries.get(terminal_id)?.exit_rx.clone()
        };
        loop {
            if let Some(exit) = *rx.borrow() {
                return Some(exit);
            }
            if rx.changed().await.is_err() {
                return (*rx.borrow()).or(Some(TerminalExit {
                    exit_code: None,
                    signaled: true,
                }));
            }
        }
    }

    /// Force-kill the command (protocol `terminal/kill`, also the user's
    /// stop button). The terminal stays registered so output/exit status
    /// remain queryable until `release`.
    pub async fn kill(&self, terminal_id: &str, source: &str) -> bool {
        let Some((child, exit_tx)) = ({
            let entries = self.entries.lock().await;
            entries
                .get(terminal_id)
                .map(|e| (Arc::clone(&e.child), e.exit_tx.clone()))
        }) else {
            return false;
        };
        let mut guard = child.lock().await;
        if let Some(c) = guard.as_mut() {
            info!(terminal_id, source, "client terminal killed");
            // kill_process_tree reaps the child itself, so publish the signal
            // exit here — the reaper sees `None` and stops without a status.
            let _ = aionui_runtime::kill_process_tree(c).await;
            *guard = None;
            let _ = exit_tx.send(Some(TerminalExit {
                exit_code: None,
                signaled: true,
            }));
        }
        // A kill publishes the exit itself, so the terminal is no longer
        // "running" even though it stays queryable until `release`.
        self.running.remove(terminal_id);
        true
    }

    /// Kill (if still running) and forget the terminal (protocol
    /// `terminal/release`).
    pub async fn release(&self, terminal_id: &str) -> bool {
        let entry = self.entries.lock().await.remove(terminal_id);
        self.running.remove(terminal_id);
        match entry {
            Some(entry) => {
                let mut guard = entry.child.lock().await;
                if let Some(c) = guard.as_mut() {
                    let _ = aionui_runtime::kill_process_tree(c).await;
                    *guard = None;
                    let _ = entry.exit_tx.send(Some(TerminalExit {
                        exit_code: None,
                        signaled: true,
                    }));
                }
                true
            }
            None => false,
        }
    }

    /// Tear down every terminal (agent kill / conversation delete).
    pub async fn kill_all(&self) {
        let ids: Vec<String> = self.entries.lock().await.keys().cloned().collect();
        if !ids.is_empty() {
            info!(count = ids.len(), "tearing down all client terminals");
        }
        for id in ids {
            self.release(&id).await;
        }
    }

    /// Ids of all live (not yet released) terminals.
    pub async fn ids(&self) -> Vec<String> {
        self.entries.lock().await.keys().cloned().collect()
    }

    /// Number of terminals still running (exit not published yet) and started
    /// within [`LIVE_BACKGROUND_MAX_AGE`].
    ///
    /// This is the ACP backend's `IAgentTask::live_background_tasks` signal:
    /// while a client-hosted command runs, the trailing turn must keep its
    /// claim and the idle scanner must not reap the agent (upstream #4399 /
    /// BUG-076). Terminals older than the window are excluded and warned
    /// about exactly once — a leaked terminal must not pin the agent forever.
    ///
    /// Synchronous by design: it is called from a 100 ms poll loop. Known
    /// blind spot (protocol boundary, not fixable here): `sh -c 'sleep 30 &'`
    /// exits its direct child immediately, so the backgrounded grandchild is
    /// invisible to this count.
    pub fn running_count(&self) -> usize {
        self.running_count_at(Instant::now())
    }

    /// [`Self::running_count`] at an explicit observation time. Tests advance
    /// `now` instead of subtracting the window from `Instant::now()` (which
    /// panics on freshly booted hosts where `Instant` is measured from boot).
    fn running_count_at(&self, now: Instant) -> usize {
        let mut count = 0;
        for entry in self.running.iter() {
            let age = now.saturating_duration_since(entry.started_at);
            if age <= LIVE_BACKGROUND_MAX_AGE {
                count += 1;
            } else if !entry.warned.swap(true, Ordering::Relaxed) {
                warn!(
                    conversation_id = %self.label,
                    terminal_id = %entry.key(),
                    age_secs = age.as_secs(),
                    "client terminal exceeded the live-background window; no longer counted"
                );
            }
        }
        count
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(cmd: &str, args: &[&str]) -> CreateTerminalParams {
        CreateTerminalParams {
            command: cmd.into(),
            args: args.iter().map(|s| s.to_string()).collect(),
            env: vec![],
            cwd: None,
            output_byte_limit: None,
        }
    }

    /// `wait_for_exit` returns as soon as the direct child is reaped, but the
    /// reader task that drains its stdout is a separate task — so a snapshot
    /// taken the instant after exit can legitimately still be empty. Poll for
    /// the expected text instead of racing it; the bounded wait keeps a real
    /// regression (output never delivered) failing.
    async fn wait_for_output_contains(reg: &TerminalRegistry, id: &str, needle: &str) -> TerminalOutputSnapshot {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut last = reg.output(id).await.expect("terminal should remain registered");
        while tokio::time::Instant::now() < deadline {
            last = reg.output(id).await.expect("terminal should remain registered");
            if last.output.contains(needle) {
                return last;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        last
    }

    #[tokio::test]
    async fn create_runs_command_and_reports_output_and_exit() {
        let reg = TerminalRegistry::new("conv-t", None);
        let id = reg.create(params("echo", &["hello_term"])).await.unwrap();
        let exit = reg.wait_for_exit(&id).await.unwrap();
        assert_eq!(exit.exit_code, Some(0));
        assert!(!exit.signaled);
        let snap = wait_for_output_contains(&reg, &id, "hello_term").await;
        assert!(snap.output.contains("hello_term"));
        assert!(!snap.truncated);
        assert!(snap.exit.is_some());
    }

    #[tokio::test]
    async fn output_byte_limit_truncates_from_front() {
        let reg = TerminalRegistry::new("conv-t", None);
        let mut p = params("sh", &["-c", "printf 'AAAA'; printf 'BBBB'"]);
        p.output_byte_limit = Some(4);
        let id = reg.create(p).await.unwrap();
        reg.wait_for_exit(&id).await.unwrap();
        let snap = wait_for_output_contains(&reg, &id, "BBBB").await;
        assert_eq!(snap.output, "BBBB");
        assert!(snap.truncated);
    }

    #[tokio::test]
    async fn kill_terminates_long_command_with_signal() {
        let reg = TerminalRegistry::new("conv-t", None);
        let id = reg.create(params("sleep", &["30"])).await.unwrap();
        assert!(reg.kill(&id, "test").await);
        let exit = reg.wait_for_exit(&id).await.unwrap();
        assert!(exit.signaled || exit.exit_code.is_none() || exit.exit_code != Some(0));
        // Still queryable until release.
        assert!(reg.output(&id).await.is_some());
        assert!(reg.release(&id).await);
        assert!(reg.output(&id).await.is_none());
    }

    #[tokio::test]
    async fn release_is_idempotent_and_kill_all_clears() {
        let reg = TerminalRegistry::new("conv-t", None);
        let id1 = reg.create(params("sleep", &["30"])).await.unwrap();
        let _id2 = reg.create(params("sleep", &["30"])).await.unwrap();
        assert!(reg.release(&id1).await);
        assert!(!reg.release(&id1).await);
        reg.kill_all().await;
        assert!(reg.ids().await.is_empty());
    }

    #[tokio::test]
    async fn unknown_terminal_id_is_none_or_false() {
        let reg = TerminalRegistry::new("conv-t", None);
        assert!(reg.output("nope").await.is_none());
        assert!(reg.wait_for_exit("nope").await.is_none());
        assert!(!reg.kill("nope", "test").await);
        assert!(!reg.release("nope").await);
    }

    // Upstream #4399 / BUG-076: `running_count` is the ACP backend's
    // live-background signal. It must track running terminals, drop them the
    // moment their exit is published, and stop counting them past the window
    // so a leaked terminal cannot pin the agent forever.

    #[tokio::test]
    async fn running_count_tracks_running_terminals_until_release() {
        let reg = TerminalRegistry::new("conv-t", None);
        assert_eq!(reg.running_count(), 0);
        let id = reg.create(params("sleep", &["30"])).await.unwrap();
        assert_eq!(reg.running_count(), 1);
        assert!(reg.release(&id).await);
        assert_eq!(reg.running_count(), 0);
    }

    #[tokio::test]
    async fn running_count_drops_once_the_exit_is_published() {
        let reg = TerminalRegistry::new("conv-t", None);
        let id = reg.create(params("true", &[])).await.unwrap();
        reg.wait_for_exit(&id).await.unwrap();
        // The reaper removes the running entry before publishing the exit, so
        // this is deterministic once `wait_for_exit` returns.
        assert_eq!(reg.running_count(), 0);
    }

    #[tokio::test]
    async fn running_count_drops_after_kill_while_terminal_stays_queryable() {
        let reg = TerminalRegistry::new("conv-t", None);
        let id = reg.create(params("sleep", &["30"])).await.unwrap();
        assert!(reg.kill(&id, "test").await);
        assert_eq!(reg.running_count(), 0);
        // A killed terminal stays registered for output/exit queries.
        assert!(reg.output(&id).await.is_some());
    }

    #[tokio::test]
    async fn running_count_ignores_terminals_past_the_window_and_warns_once() {
        let reg = TerminalRegistry::new("conv-t", None);
        // A plain `sleep 30` would finish long before the 30-minute window, so
        // age the entry directly instead of waiting.
        let id = reg.create(params("sleep", &["30"])).await.unwrap();
        // Advance the observation clock instead of aging `started_at` backwards:
        // subtracting the window from `Instant::now()` underflows and panics on
        // hosts whose uptime is shorter than the window.
        let now = Instant::now();
        {
            let mut entry = reg.running.get_mut(&id).unwrap();
            entry.started_at = now;
        }
        let past = now + LIVE_BACKGROUND_MAX_AGE + Duration::from_secs(1);
        assert_eq!(reg.running_count_at(past), 0);
        assert!(
            reg.running.get(&id).unwrap().warned.load(Ordering::Relaxed),
            "warns once past the window"
        );
        // The warning is once-per-terminal: a second probe stays silent but
        // still excludes the entry.
        assert_eq!(reg.running_count_at(past), 0);
    }

    #[tokio::test]
    async fn bare_compound_command_runs_through_shell() {
        let reg = TerminalRegistry::new("conv-t", None);
        let mut p = params("true && echo shell_interpreted", &[]);
        p.args = vec![];
        let id = reg.create(p).await.unwrap();
        let exit = reg.wait_for_exit(&id).await.unwrap();
        assert_eq!(exit.exit_code, Some(0));
        let snap = wait_for_output_contains(&reg, &id, "shell_interpreted").await;
        assert!(snap.output.contains("shell_interpreted"), "got: {}", snap.output);
    }

    #[tokio::test]
    async fn background_child_holding_stdout_does_not_hang_exit() {
        // B6: `sh -c 'sleep 30 &'` — the parent exits immediately but the
        // backgrounded child inherits the stdout pipe, so the read side never
        // sees EOF. Waiting on stream close alone would hang forever.
        let reg = TerminalRegistry::new("conv-t", None);
        let id = reg
            .create(params("sh", &["-c", "sleep 30 & echo parent_done"]))
            .await
            .unwrap();
        let exit = tokio::time::timeout(std::time::Duration::from_secs(5), reg.wait_for_exit(&id))
            .await
            .expect("exit must be reported once the direct child exits, not when the pipe closes")
            .unwrap();
        assert_eq!(exit.exit_code, Some(0));
        let snap = wait_for_output_contains(&reg, &id, "parent_done").await;
        assert!(snap.output.contains("parent_done"), "got: {}", snap.output);
    }

    #[tokio::test]
    async fn default_cwd_applies_when_agent_sends_none() {
        // A private temp dir per run: the old fixed, shared path
        // (`temp_dir()/aionui-term-cwd-test`) was raced by every parallel test
        // process on the machine, which made this test flaky.
        let dir = tempfile::TempDir::new().unwrap();
        let reg = TerminalRegistry::new("conv-t", Some(dir.path().to_path_buf()));
        // On Windows `pwd` resolves to Git's MSYS pwd, which prints `/tmp/...`
        // for the mapped temp dir, while `canonicalize` returns a `\\?\C:\...`
        // path — the two forms are not comparable. `cd` with no arguments
        // prints the native current directory instead.
        let command = if cfg!(windows) { "cd" } else { "pwd" };
        let id = reg.create(params(command, &[])).await.unwrap();
        reg.wait_for_exit(&id).await.unwrap();
        // `pwd` prints the resolved path (on macOS temp_dir lives under
        // /var -> /private/var), so compare against the canonicalized full path.
        let canonical = std::fs::canonicalize(dir.path()).unwrap();
        let canonical = canonical.to_string_lossy().into_owned();
        // `canonicalize` prepends the verbatim `\\?\` prefix on Windows; `cd`
        // prints the plain drive path.
        let expected = canonical.strip_prefix(r"\\?\").unwrap_or(&canonical);
        let snap = wait_for_output_contains(&reg, &id, expected).await;
        assert_eq!(
            snap.output.trim(),
            expected,
            "the default cwd should be reported; output: {}",
            snap.output
        );
    }

    #[tokio::test]
    async fn terminal_ids_are_unique_across_registries() {
        // A rebuilt agent gets a fresh registry; ids must not restart at 1 or
        // the frontend's terminal-id-keyed card collides with a stale one.
        let a = TerminalRegistry::new("conv-a", None);
        let b = TerminalRegistry::new("conv-b", None);
        let id_a = a.create(params("true", &[])).await.unwrap();
        let id_b = b.create(params("true", &[])).await.unwrap();
        assert_ne!(id_a, id_b);
    }

    // P5-268 (BUG-065/#4267): a client-hosted terminal runs commands the agent
    // delegates, so it must see the conversation's AIONUI_* runtime context.

    fn print_env(var: &str) -> CreateTerminalParams {
        if cfg!(windows) {
            params("cmd", &["/C", &format!("echo %{var}%")])
        } else {
            params("sh", &["-c", &format!("printf %s \"${var}\"")])
        }
    }

    #[tokio::test]
    async fn terminal_inherits_the_conversation_runtime_env() {
        let marker = "aionui-terminal-inherited-helper";
        let reg = TerminalRegistry::with_runtime_env(
            "conv-t",
            None,
            vec![("AIONUI_HELPER_BIN".to_owned(), marker.to_owned())],
        );
        let id = reg.create(print_env("AIONUI_HELPER_BIN")).await.unwrap();
        reg.wait_for_exit(&id).await.unwrap();

        let snap = wait_for_output_contains(&reg, &id, marker).await;
        assert!(
            snap.output.contains(marker),
            "a client terminal must inherit AIONUI_HELPER_BIN; output: {}",
            snap.output
        );
    }

    #[tokio::test]
    async fn terminal_create_env_overrides_the_inherited_runtime_env() {
        let reg = TerminalRegistry::with_runtime_env(
            "conv-t",
            None,
            vec![("AIONUI_HELPER_BIN".to_owned(), "inherited-value".to_owned())],
        );
        let mut p = print_env("AIONUI_HELPER_BIN");
        p.env = vec![("AIONUI_HELPER_BIN".to_owned(), "explicit-value".to_owned())];
        let id = reg.create(p).await.unwrap();
        reg.wait_for_exit(&id).await.unwrap();

        let snap = wait_for_output_contains(&reg, &id, "explicit-value").await;
        assert!(
            snap.output.contains("explicit-value"),
            "an explicit terminal/create env entry must win; output: {}",
            snap.output
        );
        assert!(!snap.output.contains("inherited-value"));
    }
}
