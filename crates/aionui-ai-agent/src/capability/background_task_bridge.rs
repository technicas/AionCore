//! REQ-044 bridge: project aionrs background commands onto the existing
//! background-task card pipeline.
//!
//! aionrs has no `task_started` wire frames (the Claude lane's source of
//! `SessionEvent::SubagentUpdate`). Instead the launching `ExecCommand`
//! (explicit `run_in_background=true`, or a foreground command promoted to the
//! background automatically and returning a `moved to the background` note
//! followed by the launch prefix line) returns `Command running in background
//! with ID: <id>`, and `BashOutput` / `KillShell` / `ListBackgroundTasks`
//! (plus the unified `TaskOutput` / `TaskStop` entries for command ids `b...`)
//! report the task status. This bridge turns those tool call/result strings
//! into [`WorkflowCard`] progress frames (`ToolProgress::BackgroundTask`), so
//! the relay, persistence and turn-activity projections stay on the one
//! existing background-task path.

use std::collections::HashMap;
use std::sync::Mutex;

use serde_json::Value;

use crate::protocol::events::tool_call::ToolGroupEntry;
use crate::protocol::events::{ToolCallEventData, WorkflowProgressData};
use crate::workflow_progress::{CardStatus, WorkflowCard};

const LAUNCH_PREFIX: &str = "Command running in background with ID: ";
const TASK_ID_PREFIX: &str = "Task ID: ";
const STATUS_PREFIX: &str = "Status: ";
const KILL_PREFIX: &str = "Killed background task ";
const KILL_NOOP_PREFIX: &str = "Background task ";
const KILL_NOOP_MARKER: &str = " is not running: ";
const DESC_MAX_CHARS: usize = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ParsedTaskStatus {
    Running,
    Completed,
    Failed,
    Killed,
}

impl ParsedTaskStatus {
    fn from_status_text(raw: &str) -> Self {
        let lower = raw.trim().to_ascii_lowercase();
        if lower.starts_with("completed") {
            Self::Completed
        } else if lower.starts_with("failed") {
            Self::Failed
        } else if lower.starts_with("killed") {
            Self::Killed
        } else {
            Self::Running
        }
    }

    fn card_status(self) -> Option<CardStatus> {
        match self {
            Self::Running => None,
            Self::Completed => Some(CardStatus::Completed),
            Self::Failed => Some(CardStatus::Errored),
            Self::Killed => Some(CardStatus::Cancelled),
        }
    }
}

#[derive(Debug)]
enum PendingTool {
    /// Every `ExecCommand` call is recorded: a foreground command may still be
    /// promoted to a background task (P5-1312 auto-background) and its result
    /// then carries the launch prefix on a later line.
    ExecCommand {
        args: Value,
    },
    BashOutput {
        bash_id: Option<String>,
    },
    KillShell {
        shell_id: Option<String>,
    },
    /// Unified entry over background commands (`b...`); `sa_...` sub-agents
    /// are owned by `SubagentBridge` and ignored here.
    TaskOutput {
        task_id: Option<String>,
    },
    /// Unified stop entry over background commands (`b...`); `sa_...`
    /// sub-agents are owned by `SubagentBridge` and ignored here.
    TaskStop {
        task_id: Option<String>,
    },
    /// P5-1368: streaming read over a background command's incremental output
    /// (`b...`). Its result has the same `Task ID:` / `Status:` shape as
    /// `BashOutput`, so it refreshes or settles the card the same way.
    Monitor {
        task_id: Option<String>,
    },
    ListTasks,
}

#[derive(Debug)]
struct ActiveBackground {
    card: WorkflowCard,
    call_id: String,
    /// Last observed activity for this card (open or running refresh); used by
    /// the idle-protection TTL defense.
    last_activity_ms: i64,
    ttl_warned: bool,
}

#[derive(Debug, Default)]
struct BridgeState {
    pending: HashMap<String, PendingTool>,
    cards: HashMap<String, ActiveBackground>,
}

#[derive(Debug, Default)]
pub(crate) struct ToolResultOutcome {
    /// Keep the launching `ToolCall` result at `Running`: the background card
    /// owns the row's terminal status now (plain `Completed` would repaint a
    /// live card green).
    pub keep_result_running: bool,
    pub frames: Vec<WorkflowProgressData>,
}

pub(crate) struct BackgroundTaskBridge {
    state: Mutex<BridgeState>,
}

impl BackgroundTaskBridge {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(BridgeState::default()),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, BridgeState> {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Clear per-turn pending tool-call bookkeeping (cards outlive the turn).
    pub(crate) fn begin_turn(&self) {
        self.state().pending.clear();
    }

    /// Number of background tasks still represented by a running card.
    pub(crate) fn live_count(&self) -> usize {
        self.state().cards.len()
    }

    /// Live cards that still protect the agent from idle reclamation. A card
    /// with no activity (open or running refresh) for longer than `ttl_ms` is
    /// treated as stale and stops blocking idle reclaim, logging once per card.
    /// The card itself stays tracked so a late terminal event / `settle_all`
    /// can still settle it — this is a protection TTL, not state reclamation.
    pub(crate) fn live_count_within_ttl(&self, now_ms: i64, ttl_ms: i64) -> usize {
        if ttl_ms <= 0 {
            return self.live_count();
        }
        let mut state = self.state();
        let mut live = 0usize;
        for (task_id, active) in state.cards.iter_mut() {
            let age_ms = now_ms.saturating_sub(active.last_activity_ms);
            if age_ms > ttl_ms {
                if !active.ttl_warned {
                    active.ttl_warned = true;
                    tracing::warn!(
                        target: "aionui_ai_agent::background_task",
                        task_id = %task_id,
                        age_ms,
                        ttl_ms,
                        "background task card exceeded idle-protection TTL; idle reclaim no longer blocked by it"
                    );
                }
            } else {
                live += 1;
            }
        }
        live
    }

    /// Observe a tool call start. Only the background-related tools are kept.
    pub(crate) fn on_tool_call(&self, call_id: &str, name: &str, input: &Value) {
        let pending = match name {
            "ExecCommand" => Some(PendingTool::ExecCommand { args: input.clone() }),
            "BashOutput" => Some(PendingTool::BashOutput {
                bash_id: non_empty_str(input.get("bash_id")),
            }),
            "KillShell" => Some(PendingTool::KillShell {
                shell_id: non_empty_str(input.get("shell_id")),
            }),
            "TaskOutput" => Some(PendingTool::TaskOutput {
                task_id: non_empty_str(input.get("task_id")),
            }),
            "TaskStop" => Some(PendingTool::TaskStop {
                task_id: non_empty_str(input.get("task_id")),
            }),
            "Monitor" => Some(PendingTool::Monitor {
                task_id: non_empty_str(input.get("task_id")),
            }),
            "ListBackgroundTasks" => Some(PendingTool::ListTasks),
            _ => None,
        };
        if let Some(pending) = pending {
            self.state().pending.insert(call_id.to_owned(), pending);
        }
    }

    /// Observe a tool result and return any card frames to emit (plus whether
    /// the launching result should stay `Running`).
    pub(crate) fn on_tool_result(
        &self,
        call_id: &str,
        name: &str,
        is_error: bool,
        content: &str,
        now_ms: i64,
    ) -> ToolResultOutcome {
        let mut state = self.state();
        let pending = state.pending.remove(call_id);
        let mut outcome = ToolResultOutcome::default();
        if is_error {
            return outcome;
        }
        match (name, pending) {
            ("ExecCommand", Some(PendingTool::ExecCommand { args })) => {
                // Both explicit background launches and foreground commands
                // promoted to the background carry the launch prefix (the
                // promoted form adds a note line before it); ordinary
                // foreground results have no prefix and fall through.
                if let Some(task_id) = parse_background_task_id(content)
                    && let Some(frame) = open_card(&mut state, call_id, &task_id, args, now_ms)
                {
                    outcome.keep_result_running = true;
                    outcome.frames.push(frame);
                }
            }
            ("BashOutput", pending) => {
                let bash_id = pending.and_then(|pending| match pending {
                    PendingTool::BashOutput { bash_id } => bash_id,
                    _ => None,
                });
                apply_command_output(&mut state, &mut outcome, bash_id, content, now_ms);
            }
            ("TaskOutput", pending) => {
                let task_id = pending
                    .and_then(|pending| match pending {
                        PendingTool::TaskOutput { task_id } => task_id,
                        _ => None,
                    })
                    .or_else(|| parse_task_id_line(content));
                // Sub-agent ids (`sa_...`) are settled by SubagentBridge; the
                // TaskOutput snapshot for a sub-agent also starts with
                // `Task ID: sa_...`, so only command ids (`b...`) are handled.
                if let Some(task_id) = task_id.filter(|id| id.starts_with('b')) {
                    apply_command_output(&mut state, &mut outcome, Some(task_id), content, now_ms);
                }
            }
            ("Monitor", pending) => {
                let task_id = pending
                    .and_then(|pending| match pending {
                        PendingTool::Monitor { task_id } => task_id,
                        _ => None,
                    })
                    .or_else(|| parse_task_id_line(content));
                // `sa_...` sub-agent ids belong to SubagentBridge; Monitor only
                // refreshes/settles background command cards (`b...`).
                if let Some(task_id) = task_id.filter(|id| id.starts_with('b')) {
                    apply_command_output(&mut state, &mut outcome, Some(task_id), content, now_ms);
                }
            }
            ("KillShell", pending) => {
                let shell_id = pending.and_then(|pending| match pending {
                    PendingTool::KillShell { shell_id } => shell_id,
                    _ => None,
                });
                apply_kill_result(&mut state, &mut outcome, content, shell_id.as_deref(), now_ms);
            }
            ("TaskStop", pending) => {
                let task_id = pending.and_then(|pending| match pending {
                    PendingTool::TaskStop { task_id } => task_id,
                    _ => None,
                });
                // `sa_...` sub-agents are settled by SubagentBridge.
                if task_id.as_deref().is_some_and(|id| !id.starts_with('b')) {
                    return outcome;
                }
                if let Some((resolved_id, status)) = parse_kill_result(content, task_id.as_deref())
                    && resolved_id.starts_with('b')
                {
                    let card_status = status.card_status().unwrap_or(CardStatus::Cancelled);
                    if let Some(frame) = settle_card(&mut state, &resolved_id, card_status, None, now_ms) {
                        outcome.frames.push(frame);
                    }
                }
            }
            ("ListBackgroundTasks", Some(PendingTool::ListTasks)) => {
                for (task_id, status) in parse_task_list(content) {
                    if let Some(card_status) = status.card_status()
                        && let Some(frame) = settle_card(&mut state, &task_id, card_status, None, now_ms)
                    {
                        outcome.frames.push(frame);
                    }
                }
            }
            _ => {}
        }
        outcome
    }

    /// Settle one task by id from a pushed terminal update (aionrs
    /// `background_task_update`). No-op when the task is unknown or already
    /// settled.
    pub(crate) fn settle_task(
        &self,
        task_id: &str,
        status: CardStatus,
        note: Option<String>,
        now_ms: i64,
    ) -> Option<WorkflowProgressData> {
        let mut state = self.state();
        settle_card(&mut state, task_id, status, note, now_ms)
    }

    /// Settle every still-running card (turn error/cancel or session teardown).
    pub(crate) fn settle_all(&self, status: CardStatus, now_ms: i64) -> Vec<WorkflowProgressData> {
        let mut state = self.state();
        state.pending.clear();
        let task_ids: Vec<String> = state.cards.keys().cloned().collect();
        let mut frames = Vec::new();
        for task_id in task_ids {
            if let Some(frame) = settle_card(&mut state, &task_id, status, None, now_ms) {
                frames.push(frame);
            }
        }
        frames
    }
}

/// Apply one command-output result (`BashOutput` / `TaskOutput` for `b...`
/// ids): terminal statuses settle the card, running refreshes its activity.
fn apply_command_output(
    state: &mut BridgeState,
    outcome: &mut ToolResultOutcome,
    task_id: Option<String>,
    content: &str,
    now_ms: i64,
) {
    let task_id = task_id.or_else(|| parse_task_id_line(content));
    let Some(task_id) = task_id else {
        return;
    };
    let Some(status) = parse_status_line(content) else {
        return;
    };
    match status.card_status() {
        Some(card_status) => {
            if let Some(frame) = settle_card(state, &task_id, card_status, None, now_ms) {
                outcome.frames.push(frame);
            }
        }
        None => {
            if let Some(active) = state.cards.get_mut(&task_id) {
                active.last_activity_ms = now_ms;
                if let Some((card, agents)) = active.card.take_emission(now_ms, false) {
                    outcome.frames.push(WorkflowProgressData {
                        card,
                        agents,
                        settle_only: false,
                    });
                }
            }
        }
    }
}

/// Apply one command-stop result (`KillShell`): settles the card from the
/// `Killed background task ...` / `Background task ... is not running` text.
fn apply_kill_result(
    state: &mut BridgeState,
    outcome: &mut ToolResultOutcome,
    content: &str,
    input_id: Option<&str>,
    now_ms: i64,
) {
    if let Some((task_id, status)) = parse_kill_result(content, input_id) {
        let card_status = status.card_status().unwrap_or(CardStatus::Cancelled);
        if let Some(frame) = settle_card(state, &task_id, card_status, None, now_ms) {
            outcome.frames.push(frame);
        }
    }
}

fn non_empty_str(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

fn open_card(
    state: &mut BridgeState,
    call_id: &str,
    task_id: &str,
    args: Value,
    now_ms: i64,
) -> Option<WorkflowProgressData> {
    if state.cards.contains_key(task_id) {
        return None;
    }
    let desc = args.get("cmd").and_then(Value::as_str).and_then(summarize_command);
    let mut card = WorkflowCard::new_background(
        call_id.to_owned(),
        "ExecCommand".to_owned(),
        args,
        task_id,
        desc,
        now_ms,
    );
    let (frame_card, agents): (ToolCallEventData, Vec<ToolGroupEntry>) = card.take_emission(now_ms, true)?;
    state.cards.insert(
        task_id.to_owned(),
        ActiveBackground {
            card,
            call_id: call_id.to_owned(),
            last_activity_ms: now_ms,
            ttl_warned: false,
        },
    );
    tracing::info!(
        target: "aionui_ai_agent::background_task",
        task_id,
        call_id,
        "aionrs background task card opened"
    );
    Some(WorkflowProgressData {
        card: frame_card,
        agents,
        settle_only: false,
    })
}

fn settle_card(
    state: &mut BridgeState,
    task_id: &str,
    status: CardStatus,
    note: Option<String>,
    now_ms: i64,
) -> Option<WorkflowProgressData> {
    let mut active = state.cards.remove(task_id)?;
    let call_id = active.call_id.clone();
    active.card.settle_with_note(status, note);
    let (card, agents) = active.card.take_emission(now_ms, true)?;
    tracing::info!(
        target: "aionui_ai_agent::background_task",
        task_id,
        call_id,
        ?status,
        "aionrs background task card settled"
    );
    Some(WorkflowProgressData {
        card,
        agents,
        settle_only: false,
    })
}

/// First non-empty command line, truncated to [`DESC_MAX_CHARS`] characters.
fn summarize_command(command: &str) -> Option<String> {
    let line = command.lines().map(str::trim).find(|line| !line.is_empty())?;
    if line.chars().count() <= DESC_MAX_CHARS {
        return Some(line.to_owned());
    }
    let mut summary: String = line.chars().take(DESC_MAX_CHARS.saturating_sub(1)).collect();
    summary.push('…');
    Some(summary)
}

/// Prefix of the note line an auto-promoted foreground command puts before
/// the regular launch prefix line.
const PROMOTED_NOTE_PREFIX: &str = "Command still running after ";
const PROMOTED_NOTE_MARKER: &str = "moved to the background automatically (foreground auto-background).";
/// aionrs task ids are `b{seq:07x}` (8 characters).
const BACKGROUND_ID_LEN: usize = 8;

/// Extract the `b...` task id from a launch result.
///
/// Only two shapes are accepted:
/// - explicit background launch: line 0 starts with the launch prefix;
/// - auto-promoted foreground command: line 0 is the promotion note and line 1
///   starts with the launch prefix.
///
/// Later lines and inline text never match, so ordinary foreground output that
/// happens to echo the prefix cannot open a card. The id must look like
/// aionrs' `b{seq:07x}` (8 characters: `b` + 7 lowercase hex digits).
pub(crate) fn parse_background_task_id(content: &str) -> Option<String> {
    let mut lines = content.lines();
    let first = lines.next()?;
    let id_line = if first.starts_with(LAUNCH_PREFIX) {
        first
    } else if is_promoted_note(first) {
        let second = lines.next()?;
        if second.starts_with(LAUNCH_PREFIX) {
            second
        } else {
            return None;
        }
    } else {
        return None;
    };
    let id = id_line.strip_prefix(LAUNCH_PREFIX)?.trim();
    is_background_task_id(id).then(|| id.to_owned())
}

fn is_promoted_note(line: &str) -> bool {
    line.starts_with(PROMOTED_NOTE_PREFIX) && line.contains(PROMOTED_NOTE_MARKER)
}

fn is_background_task_id(id: &str) -> bool {
    id.len() == BACKGROUND_ID_LEN
        && id.as_bytes().first() == Some(&b'b')
        && id.as_bytes()[1..]
            .iter()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn parse_task_id_line(content: &str) -> Option<String> {
    content
        .lines()
        .find_map(|line| line.strip_prefix(TASK_ID_PREFIX))
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
}

fn parse_status_line(content: &str) -> Option<ParsedTaskStatus> {
    content
        .lines()
        .find_map(|line| line.strip_prefix(STATUS_PREFIX))
        .map(ParsedTaskStatus::from_status_text)
}

fn parse_kill_result(content: &str, input_shell_id: Option<&str>) -> Option<(String, ParsedTaskStatus)> {
    let first_line = content.lines().next().unwrap_or("").trim();
    if let Some(rest) = first_line.strip_prefix(KILL_PREFIX) {
        let task_id = rest.trim_end_matches('.').trim();
        let task_id = if task_id.is_empty() {
            input_shell_id?.to_owned()
        } else {
            task_id.to_owned()
        };
        let status = parse_status_line(content).unwrap_or(ParsedTaskStatus::Killed);
        return Some((task_id, status));
    }
    if let Some(rest) = first_line.strip_prefix(KILL_NOOP_PREFIX)
        && let Some((task_id, status_text)) = rest.split_once(KILL_NOOP_MARKER)
    {
        let task_id = task_id.trim();
        if task_id.is_empty() {
            return None;
        }
        return Some((task_id.to_owned(), ParsedTaskStatus::from_status_text(status_text)));
    }
    None
}

fn parse_task_list(content: &str) -> Vec<(String, ParsedTaskStatus)> {
    let mut out = Vec::new();
    for line in content.lines() {
        let Some(rest) = line.strip_prefix("- ") else {
            continue;
        };
        let mut fields = rest.split(" | ");
        let Some(task_id) = fields.next().map(str::trim).filter(|id| !id.is_empty()) else {
            continue;
        };
        let Some(status) = fields.next() else {
            continue;
        };
        out.push((task_id.to_owned(), ParsedTaskStatus::from_status_text(status)));
    }
    out
}

#[cfg(test)]
#[path = "background_task_bridge_test.rs"]
mod background_task_bridge_test;
