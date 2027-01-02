use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use aion_agent::output::{
    BackgroundTaskUpdateEvent, HookEventInfo, InfoLevel, OutputSink, SubagentStepEvent, SubagentUpdateEvent,
};
use aion_protocol::events::{BackgroundTaskStatus, HookEventLevel, StepStatus};
use tokio::sync::broadcast;

use crate::capability::background_task_bridge::BackgroundTaskBridge;
use crate::capability::file_change_bridge::FileChangeTracker;
use crate::capability::subagent_bridge::SubagentBridge;
use crate::protocol::events::{
    AgentStreamEvent, ErrorEventData, FinishEventData, PlanEventData, StartEventData, SubagentStepEventData,
    SubagentStepStatus, TextEventData, ThinkingEventData, TipType, TipsEventData, ToolCallEventData, ToolCallStatus,
};

pub struct BackendOutputSink {
    event_tx: broadcast::Sender<AgentStreamEvent>,
    /// Internal call ids (`aionrs-<tool_use_id>`) whose `TodoWrite` call was
    /// translated into a [`AgentStreamEvent::Plan`] snapshot (REQ-043). The
    /// paired `tool_result` must be suppressed too, otherwise the renderer gets
    /// a terminal frame with no tool card to settle.
    suppressed_tool_calls: Mutex<HashSet<String>>,
    /// Buffered ordinary `ExitPlanMode` tool_call frames (keyed by internal
    /// call id). aionrs already keeps submitted plan calls off the tool
    /// stream; this is the host-side backstop: a successful result
    /// (`is_error == false`) drops the buffered frame together with the
    /// result, while an error result replays the buffered call first so the
    /// error row stays complete (P5-1847).
    pending_exit_plan_calls: Mutex<HashMap<String, ToolCallEventData>>,
    /// REQ-044: projects aionrs background commands (`ExecCommand
    /// run_in_background`, `BashOutput`, `KillShell`, `ListBackgroundTasks`)
    /// onto the existing background-task card frames.
    background_tasks: Option<Arc<BackgroundTaskBridge>>,
    /// REQ-049: projects aionrs sub-agent lifecycle updates onto the existing
    /// subagent background-task card frames.
    subagent_bridge: Option<Arc<SubagentBridge>>,
    /// REQ-047 Phase 2: pairs ApplyPatch/Write/Edit call inputs with their
    /// results to attach a structured `file_changes` summary to the terminal
    /// `tool_call` frame.
    file_changes: FileChangeTracker,
    /// REQ-050: conversation id stamped into hook observability logs when the
    /// production wiring provides it (test sinks may leave it unset).
    conversation_id: Option<String>,
}

impl BackendOutputSink {
    /// Sink without the bridges (unit-test helper; production always wires
    /// [`Self::with_bridges`]).
    #[cfg(test)]
    pub fn new(event_tx: broadcast::Sender<AgentStreamEvent>) -> Self {
        Self {
            event_tx,
            suppressed_tool_calls: Mutex::new(HashSet::new()),
            pending_exit_plan_calls: Mutex::new(HashMap::new()),
            background_tasks: None,
            subagent_bridge: None,
            file_changes: FileChangeTracker::new(),
            conversation_id: None,
        }
    }

    /// Sink wired to the shared background-task bridge only (unit-test helper;
    /// production wires [`Self::with_bridges`]).
    #[cfg(test)]
    pub fn with_background_tasks(
        event_tx: broadcast::Sender<AgentStreamEvent>,
        background_tasks: Arc<BackgroundTaskBridge>,
    ) -> Self {
        Self {
            event_tx,
            suppressed_tool_calls: Mutex::new(HashSet::new()),
            pending_exit_plan_calls: Mutex::new(HashMap::new()),
            background_tasks: Some(background_tasks),
            subagent_bridge: None,
            file_changes: FileChangeTracker::new(),
            conversation_id: None,
        }
    }

    /// Sink wired to both the background-task bridge (REQ-044) and the
    /// sub-agent lifecycle bridge (REQ-049).
    pub fn with_bridges(
        event_tx: broadcast::Sender<AgentStreamEvent>,
        background_tasks: Arc<BackgroundTaskBridge>,
        subagent_bridge: Arc<SubagentBridge>,
    ) -> Self {
        Self {
            event_tx,
            suppressed_tool_calls: Mutex::new(HashSet::new()),
            pending_exit_plan_calls: Mutex::new(HashMap::new()),
            background_tasks: Some(background_tasks),
            subagent_bridge: Some(subagent_bridge),
            file_changes: FileChangeTracker::new(),
            conversation_id: None,
        }
    }

    /// Attach the conversation id used by structural hook observability logs.
    pub fn with_conversation_id(mut self, conversation_id: impl Into<String>) -> Self {
        self.conversation_id = Some(conversation_id.into());
        self
    }

    fn internal_call_id(tool_use_id: &str) -> Option<String> {
        let id = tool_use_id.trim();
        if id.is_empty() {
            None
        } else {
            Some(format!("aionrs-{id}"))
        }
    }

    fn remember_suppressed(&self, call_id: &str) {
        self.suppressed_tool_calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(call_id.to_owned());
    }

    fn take_suppressed(&self, call_id: &str) -> bool {
        self.suppressed_tool_calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(call_id)
    }

    fn buffer_pending_exit_plan_call(&self, frame: ToolCallEventData) {
        let call_id = frame.call_id.clone();
        self.pending_exit_plan_calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(call_id, frame);
    }

    fn take_pending_exit_plan_call(&self, call_id: &str) -> Option<ToolCallEventData> {
        self.pending_exit_plan_calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(call_id)
    }

    fn clear_suppressed(&self) {
        self.suppressed_tool_calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
        // Buffered ExitPlanMode rows belong to the current turn only; a turn
        // boundary must not leave a stale frame for a later result.
        self.pending_exit_plan_calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
        // Pending file-tool inputs belong to the current turn only; a stale
        // one must never attach to a later result that reuses the call_id.
        self.file_changes.begin_turn();
    }

    fn emit_tip(&self, tip_type: TipType, msg: &str) {
        let _ = self.event_tx.send(AgentStreamEvent::Tips(TipsEventData {
            content: msg.to_owned(),
            tip_type,
            code: None,
            params: None,
            supersedes_key: None,
        }));
    }
}

/// Plan entries for an aionrs `TodoWrite` call, or `None` when the payload is
/// not a usable snapshot.
///
/// `input.todos` must be an array and yield at least one valid entry
/// (`content` non-empty string; optional `active_text` / `id` / `priority`).
/// Anything else falls through to the ordinary tool path so a malformed call
/// is never silently swallowed (same policy as the claude/ACP lanes).
/// Map aionrs's step lifecycle status onto the AionCore event mirror.
fn map_subagent_step_status(status: StepStatus) -> SubagentStepStatus {
    match status {
        StepStatus::Running => SubagentStepStatus::Running,
        StepStatus::Done => SubagentStepStatus::Done,
        StepStatus::Error => SubagentStepStatus::Error,
    }
}

fn todo_plan_entries(input: &serde_json::Value) -> Option<Vec<serde_json::Value>> {
    let todos = input.get("todos")?.as_array()?;
    let entries: Vec<serde_json::Value> = todos.iter().filter_map(todo_plan_entry).collect();
    (!entries.is_empty()).then_some(entries)
}

fn todo_plan_entry(todo: &serde_json::Value) -> Option<serde_json::Value> {
    let content = todo.get("content")?.as_str()?;
    if content.trim().is_empty() {
        return None;
    }
    let status = map_todo_status(todo.get("status").and_then(serde_json::Value::as_str));
    let mut entry = serde_json::Map::new();
    entry.insert("content".to_owned(), serde_json::Value::String(content.to_owned()));
    entry.insert("status".to_owned(), serde_json::Value::String(status.to_owned()));
    if let Some(active_text) = todo
        .get("active_text")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        entry.insert(
            "active_text".to_owned(),
            serde_json::Value::String(active_text.to_owned()),
        );
    }
    if let Some(id) = todo
        .get("id")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        entry.insert("id".to_owned(), serde_json::Value::String(id.to_owned()));
    }
    if let Some(priority) = todo.get("priority").and_then(serde_json::Value::as_str) {
        let priority = priority.trim().to_ascii_lowercase();
        if matches!(priority.as_str(), "low" | "medium" | "high") {
            entry.insert("priority".to_owned(), serde_json::Value::String(priority));
        }
    }
    Some(serde_json::Value::Object(entry))
}

/// Normalize a todo status to the wire contract
/// (`pending` / `in_progress` / `completed` / `failed` / `cancelled` /
/// `skipped`). Unknown values degrade to `pending` for forward compatibility.
fn map_todo_status(status: Option<&str>) -> &'static str {
    let normalized = status.unwrap_or("").trim().to_ascii_lowercase();
    match normalized.as_str() {
        "in_progress" | "inprogress" | "active" | "running" | "doing" => "in_progress",
        "completed" | "done" | "complete" => "completed",
        "failed" | "error" => "failed",
        "cancelled" | "canceled" | "stopped" => "cancelled",
        "skipped" => "skipped",
        _ => "pending",
    }
}

impl OutputSink for BackendOutputSink {
    fn emit_text_delta(&self, text: &str, _msg_id: &str) {
        let _ = self.event_tx.send(AgentStreamEvent::Text(TextEventData {
            content: text.to_owned(),
        }));
    }

    fn emit_thinking(&self, text: &str, _msg_id: &str) {
        let _ = self.event_tx.send(AgentStreamEvent::Thinking(ThinkingEventData {
            content: text.to_owned(),
            subject: None,
            duration: None,
            status: None,
        }));
    }

    fn emit_tool_call(&self, tool_use_id: &str, name: &str, input: &str) {
        let Some(call_id) = Self::internal_call_id(tool_use_id) else {
            tracing::error!(tool = name, "Cannot emit tool_call with empty tool_use_id");
            return;
        };
        if name.trim().is_empty() {
            tracing::error!(tool_use_id = %tool_use_id, "Cannot emit tool_call with empty tool name");
            return;
        }
        // REQ-045: AskUserQuestion is surfaced via the dedicated ask frame /
        // recovery confirmation; aionrs already suppresses its tool events, and
        // this is the double-insurance guard against an ordinary tool row.
        if name == "AskUserQuestion" {
            tracing::debug!(tool_use_id = %tool_use_id, "Suppressing aionrs AskUserQuestion tool_call");
            return;
        }

        let parsed_input = serde_json::from_str(input).unwrap_or(serde_json::Value::String(input.to_owned()));

        // REQ-043: aionrs `TodoWrite` is a plan SNAPSHOT, not a tool step.
        // Emit it as `Plan` and remember the call id so its paired result is
        // suppressed too. A malformed payload falls through to the tool path.
        if name == "TodoWrite"
            && let Some(entries) = todo_plan_entries(&parsed_input)
        {
            self.remember_suppressed(&call_id);
            tracing::info!(
                tool_use_id = %tool_use_id,
                call_id = %call_id,
                entries = entries.len(),
                "Emitting aionrs TodoWrite as plan snapshot"
            );
            let _ = self.event_tx.send(AgentStreamEvent::Plan(PlanEventData {
                session_id: None,
                entries,
            }));
            return;
        }

        // P5-1847: host-side backstop for ordinary ExitPlanMode rows. aionrs
        // already keeps submitted plan calls off the tool stream; should one
        // leak, hold its Running frame until the paired result decides: a
        // successful result drops it, an error result replays it first (see
        // emit_tool_result). Not routed through the background/file bridges
        // (ExitPlanMode is neither a background nor a file-changing tool).
        if name == "ExitPlanMode" {
            let frame = ToolCallEventData {
                image: None,
                call_id: call_id.clone(),
                name: name.to_owned(),
                args: parsed_input.clone(),
                status: ToolCallStatus::Running,
                input: Some(parsed_input),
                output: None,
                description: None,
                parent_call_id: None,
                label: None,
                progress: None,
                file_changes: None,
            };
            tracing::debug!(
                tool_use_id = %tool_use_id,
                call_id = %call_id,
                "Buffering aionrs ExitPlanMode tool_call pending its result"
            );
            self.buffer_pending_exit_plan_call(frame);
            return;
        }

        if let Some(bridge) = &self.background_tasks {
            bridge.on_tool_call(&call_id, name, &parsed_input);
        }
        self.file_changes.on_tool_call(&call_id, name, &parsed_input);

        tracing::debug!(
            tool_use_id = %tool_use_id,
            call_id = %call_id,
            tool = name,
            status = ?ToolCallStatus::Running,
            "Derived internal tool_call id from aionrs tool_use_id"
        );
        tracing::info!(
            tool_use_id = %tool_use_id,
            call_id = %call_id,
            tool = name,
            status = ?ToolCallStatus::Running,
            "Emitting aionrs tool_call event"
        );

        let _ = self.event_tx.send(AgentStreamEvent::ToolCall(ToolCallEventData {
            image: None,
            call_id,
            name: name.to_owned(),
            args: parsed_input.clone(),
            status: ToolCallStatus::Running,
            input: Some(parsed_input),
            output: None,
            description: None,
            parent_call_id: None,
            label: None,
            progress: None,
            file_changes: None,
        }));
    }

    fn emit_tool_result(&self, tool_use_id: &str, name: &str, is_error: bool, content: &str) {
        let Some(call_id) = Self::internal_call_id(tool_use_id) else {
            tracing::error!(tool = name, "Cannot emit tool_result with empty tool_use_id");
            return;
        };
        if name.trim().is_empty() {
            tracing::error!(tool_use_id = %tool_use_id, "Cannot emit tool_result with empty tool name");
            return;
        }
        if name == "AskUserQuestion" {
            tracing::debug!(tool_use_id = %tool_use_id, "Suppressing aionrs AskUserQuestion tool_result");
            return;
        }
        // P5-1847: ExitPlanMode ordinary rows — drop a successful row together
        // with its buffered call frame; replay the buffered call before an
        // error row (when one was buffered) so the failure stays visible and
        // complete. Falls through to the regular Error result emission below.
        if name == "ExitPlanMode" {
            let pending = self.take_pending_exit_plan_call(&call_id);
            if !is_error {
                tracing::debug!(
                    tool_use_id = %tool_use_id,
                    call_id = %call_id,
                    buffered = pending.is_some(),
                    "Suppressing aionrs ExitPlanMode tool_result (success) and its buffered tool_call"
                );
                return;
            }
            match pending {
                Some(call) => {
                    let _ = self.event_tx.send(AgentStreamEvent::ToolCall(call));
                }
                None => tracing::debug!(
                    tool_use_id = %tool_use_id,
                    call_id = %call_id,
                    "No buffered aionrs ExitPlanMode tool_call to replay for error result"
                ),
            }
        }
        if self.take_suppressed(&call_id) {
            tracing::debug!(
                tool_use_id = %tool_use_id,
                call_id = %call_id,
                "Suppressing aionrs TodoWrite tool_result after plan snapshot"
            );
            return;
        }

        let status = if is_error {
            ToolCallStatus::Error
        } else {
            ToolCallStatus::Completed
        };
        let background_outcome = self
            .background_tasks
            .as_ref()
            .map(|bridge| bridge.on_tool_result(&call_id, name, is_error, content, aionui_common::now_ms()));
        let status = if background_outcome
            .as_ref()
            .is_some_and(|outcome| outcome.keep_result_running)
        {
            ToolCallStatus::Running
        } else {
            status
        };
        let file_changes = self.file_changes.on_tool_result(&call_id, name, is_error, content);

        tracing::info!(
            tool_use_id = %tool_use_id,
            call_id = %call_id,
            tool = name,
            status = ?status,
            "Emitting aionrs tool_result event"
        );

        let _ = self.event_tx.send(AgentStreamEvent::ToolCall(ToolCallEventData {
            image: None,
            call_id,
            name: name.to_owned(),
            args: serde_json::Value::Null,
            status,
            input: None,
            output: if content.is_empty() {
                None
            } else {
                Some(content.to_owned())
            },
            description: None,
            parent_call_id: None,
            label: None,
            progress: None,
            file_changes,
        }));
        if let Some(outcome) = background_outcome {
            for data in outcome.frames {
                let _ = self.event_tx.send(AgentStreamEvent::WorkflowProgress(data));
            }
        }
    }

    fn emit_stream_start(&self, _msg_id: &str) {
        self.clear_suppressed();
        if let Some(bridge) = &self.background_tasks {
            bridge.begin_turn();
        }
        let _ = self
            .event_tx
            .send(AgentStreamEvent::Start(StartEventData { session_id: None }));
    }

    fn emit_stream_end(
        &self,
        _msg_id: &str,
        _turns: usize,
        input_tokens: u64,
        output_tokens: u64,
        cache_creation_tokens: u64,
        cache_read_tokens: u64,
    ) {
        // BUG-037: the protocol path's only usage report is this call. Forward it
        // BEFORE the terminal so the usage indicator sees it on this turn; a
        // zero report is skipped instead of painting a 0% counter.
        if let Some(frame) = usage_delta_frame(
            0,
            None,
            input_tokens,
            output_tokens,
            cache_creation_tokens,
            cache_read_tokens,
        ) {
            let _ = self.event_tx.send(frame);
        }
        self.clear_suppressed();
        let _ = self
            .event_tx
            .send(AgentStreamEvent::Finish(FinishEventData { session_id: None }));
    }

    fn emit_error(&self, msg: &str) {
        self.clear_suppressed();
        let _ = self
            .event_tx
            .send(AgentStreamEvent::Error(ErrorEventData::legacy(msg, None)));
    }

    fn emit_info(&self, msg: &str) {
        self.emit_tip(TipType::Success, msg);
    }

    /// BUG-069 C-A: map aionrs's explicit informational severity onto the tip
    /// categories the frontend already renders. Legacy `emit_info` callers keep
    /// mapping to `Success` (unchanged); the engine's severity-aware
    /// `emit_info_level` path (e.g. Cache full miss → Warning) stops painting
    /// diagnostics as completed work product.
    fn emit_info_level(&self, level: InfoLevel, msg: &str) {
        let tip_type = match level {
            InfoLevel::Success => TipType::Success,
            InfoLevel::Info => TipType::Info,
            InfoLevel::Warning => TipType::Warning,
        };
        self.emit_tip(tip_type, msg);
    }

    fn emit_subagent_update(&self, event: &SubagentUpdateEvent) {
        let Some(bridge) = &self.subagent_bridge else {
            return;
        };
        let frames = bridge.on_update(event, aionui_common::now_ms());
        for data in frames {
            let _ = self.event_tx.send(AgentStreamEvent::WorkflowProgress(data));
        }
    }

    /// REQ-049 2b: forward one sub-agent tool-call step straight onto the
    /// event stream. The TurnActivity tracker consumes it; the sub-agent
    /// bridge stays lifecycle-only.
    fn emit_subagent_step(&self, event: &SubagentStepEvent) {
        let _ = self
            .event_tx
            .send(AgentStreamEvent::SubagentStep(SubagentStepEventData {
                subagent_id: event.subagent_id.clone(),
                run_seq: event.run_seq,
                step_index: event.step_index,
                call_id: event.call_id.clone(),
                tool_name: event.tool_name.clone(),
                status: map_subagent_step_status(event.status),
                elapsed_ms: event.elapsed_ms,
            }));
    }

    /// REQ-044 #1: aionrs's background watcher reports a shell task's terminal
    /// state (natural exit or kill) as a pushed event, so the card settles even
    /// when the model never calls BashOutput/ListBackgroundTasks again.
    fn emit_background_task_update(&self, event: &BackgroundTaskUpdateEvent) {
        let Some(bridge) = &self.background_tasks else {
            return;
        };
        let Some((status, note)) = background_update_card(event) else {
            tracing::debug!(
                target: "aionui_ai_agent::background_task",
                task_id = %event.task_id,
                status = ?event.status,
                "ignoring non-terminal background task update"
            );
            return;
        };
        tracing::info!(
            target: "aionui_ai_agent::background_task",
            task_id = %event.task_id,
            status = ?event.status,
            exit_code = ?event.exit_code,
            output_path = %event.output_path,
            elapsed_ms = event.elapsed_ms,
            failed = matches!(status, crate::workflow_progress::CardStatus::Errored),
            "aionrs background task terminal update"
        );
        let now = aionui_common::now_ms();
        match bridge.settle_task(&event.task_id, status, note, now) {
            Some(data) => {
                let _ = self.event_tx.send(AgentStreamEvent::WorkflowProgress(data));
            }
            None => {
                tracing::warn!(
                    target: "aionui_ai_agent::background_task",
                    task_id = %event.task_id,
                    status = ?event.status,
                    "background task update for unknown or already-settled card; no frame emitted"
                );
            }
        }
    }

    /// REQ-050 phase 1: aionrs hook invocations surface as structured logs only
    /// (metadata: event/hook/action/level/tool; never prompts, tool input/output,
    /// hook commands or hook output). No WS/DB/TurnActivity frame is emitted.
    fn emit_hook_event(&self, event: &HookEventInfo) {
        let conversation_id = self.conversation_id.as_deref().unwrap_or("");
        let tool = event.tool.as_deref().unwrap_or("");
        if matches!(event.level, HookEventLevel::Warn) {
            tracing::warn!(
                target: "aionui_ai_agent::hooks",
                conversation_id = %conversation_id,
                event = %event.event,
                hook = %event.hook,
                action = %event.action,
                level = %event.level,
                tool = %tool,
                "aionrs hook invocation"
            );
        } else {
            tracing::info!(
                target: "aionui_ai_agent::hooks",
                conversation_id = %conversation_id,
                event = %event.event,
                hook = %event.hook,
                action = %event.action,
                level = %event.level,
                tool = %tool,
                "aionrs hook invocation"
            );
        }
    }
}

fn background_update_card(
    event: &BackgroundTaskUpdateEvent,
) -> Option<(crate::workflow_progress::CardStatus, Option<String>)> {
    use crate::workflow_progress::CardStatus;
    match event.status {
        BackgroundTaskStatus::Running => None,
        BackgroundTaskStatus::Completed => Some((
            CardStatus::Completed,
            event.exit_code.map(|code| format!("exit {code}")),
        )),
        BackgroundTaskStatus::Failed => Some((
            CardStatus::Errored,
            Some(match event.exit_code {
                Some(code) => format!("exit code {code}"),
                None => "failed".to_owned(),
            }),
        )),
        BackgroundTaskStatus::Killed => Some((CardStatus::Cancelled, Some("killed".to_owned()))),
    }
}

/// BUG-037: build the `AcpContextUsage` frame an aionrs turn's usage maps to.
///
/// Shape matches what the session translator emits (the frontend indicator reads
/// `used`, optional `size`/`cost`, and the `_meta` breakdown line).
///
/// `used` is the engine's *current context occupancy* (`context_usage`), not a
/// cumulative token total: a cumulative figure never drops, so a compaction
/// would leave the indicator pinned to the pre-compact value (BUG-052). When
/// the caller has no context status (the protocol-sink path), fall back to the
/// per-turn input+output approximation.
///
/// A frame is emitted whenever there is anything to show: non-zero occupancy
/// (even when this turn reported zero provider tokens — the compact command
/// case, where only the refreshed estimate exists) or non-zero turn deltas.
/// All-zero with no context status returns `None` so a 0-value frame never
/// paints an empty indicator.
///
/// REQ-023 consultation does NOT start firing for aionrs with this frame: the
/// frame only reaches the UI. `AionrsAgentManager` feeds the shared
/// `UsageLatch` from `context_status()` separately (BUG-037 Phase 1) but has
/// no consultation turn of its own.
pub(crate) fn usage_delta_frame(
    context_usage: u64,
    context_window: Option<u64>,
    input_tokens: u64,
    output_tokens: u64,
    cache_creation_tokens: u64,
    cache_read_tokens: u64,
) -> Option<AgentStreamEvent> {
    let used = if context_usage > 0 {
        context_usage
    } else {
        input_tokens.saturating_add(output_tokens)
    };
    if used == 0 {
        return None;
    }
    let mut usage = serde_json::json!({
        "used": used,
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
    });
    if let Some(window) = context_window.filter(|window| *window > 0) {
        usage["size"] = serde_json::json!(window);
    }
    if cache_creation_tokens > 0 || cache_read_tokens > 0 {
        usage["_meta"] = serde_json::json!({
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "cached_read_tokens": cache_read_tokens,
            "cached_write_tokens": cache_creation_tokens,
            "thought_tokens": 0,
        });
    }
    Some(AgentStreamEvent::AcpContextUsage(usage))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_sink() -> (BackendOutputSink, broadcast::Receiver<AgentStreamEvent>) {
        let (tx, rx) = broadcast::channel(16);
        (BackendOutputSink::new(tx), rx)
    }

    #[test]
    fn emit_text_delta_sends_text_event() {
        let (sink, mut rx) = make_sink();
        sink.emit_text_delta("hello", "msg-1");
        let event = rx.try_recv().unwrap();
        match event {
            AgentStreamEvent::Text(data) => assert_eq!(data.content, "hello"),
            other => panic!("Expected Text, got {:?}", other),
        }
    }

    #[test]
    fn emit_thinking_sends_thinking_event() {
        let (sink, mut rx) = make_sink();
        sink.emit_thinking("analyzing...", "msg-1");
        let event = rx.try_recv().unwrap();
        match event {
            AgentStreamEvent::Thinking(data) => assert_eq!(data.content, "analyzing..."),
            other => panic!("Expected Thinking, got {:?}", other),
        }
    }

    #[test]
    fn emit_tool_call_sends_running_tool_call() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_call("call_read_1", "Read", r#"{"path":"/tmp/a.txt"}"#);
        let event = rx.try_recv().unwrap();
        match event {
            AgentStreamEvent::ToolCall(data) => {
                assert_eq!(data.name, "Read");
                assert_eq!(data.status, ToolCallStatus::Running);
            }
            other => panic!("Expected ToolCall, got {:?}", other),
        }
    }

    #[test]
    fn emit_tool_call_with_empty_name_is_ignored() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_call("call_bad", "   ", r#"{"path":"/tmp/a.txt"}"#);
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn emit_tool_result_success_sends_completed() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_result("call_read_1", "Read", false, "file content here");
        let event = rx.try_recv().unwrap();
        match event {
            AgentStreamEvent::ToolCall(data) => {
                assert_eq!(data.name, "Read");
                assert_eq!(data.status, ToolCallStatus::Completed);
            }
            other => panic!("Expected ToolCall, got {:?}", other),
        }
    }

    #[test]
    fn emit_tool_result_with_empty_name_is_ignored() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_result("call_bad", "   ", false, "content");
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn emit_tool_result_error_sends_error_status() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_result("call_bash_1", "Bash", true, "command failed");
        let event = rx.try_recv().unwrap();
        match event {
            AgentStreamEvent::ToolCall(data) => {
                assert_eq!(data.name, "Bash");
                assert_eq!(data.status, ToolCallStatus::Error);
            }
            other => panic!("Expected ToolCall, got {:?}", other),
        }
    }

    #[test]
    fn duplicate_tool_names_use_distinct_internal_call_ids() {
        let (sink, mut rx) = make_sink();

        sink.emit_tool_call("call_a", "Glob", r#"{"pattern":"*.rs"}"#);
        sink.emit_tool_call("call_b", "Glob", r#"{"pattern":"*.toml"}"#);
        sink.emit_tool_result("call_a", "Glob", false, "first");
        sink.emit_tool_result("call_b", "Glob", false, "second");

        let events = (0..4).map(|_| rx.try_recv().unwrap()).collect::<Vec<_>>();

        let mut call_ids = vec![];
        for event in events {
            match event {
                AgentStreamEvent::ToolCall(data) => call_ids.push((data.call_id, data.status)),
                other => panic!("Expected ToolCall, got {:?}", other),
            }
        }

        assert_eq!(call_ids[0].0, "aionrs-call_a");
        assert_eq!(call_ids[1].0, "aionrs-call_b");
        assert_eq!(call_ids[2].0, "aionrs-call_a");
        assert_eq!(call_ids[3].0, "aionrs-call_b");
        assert_eq!(call_ids[2].1, ToolCallStatus::Completed);
        assert_eq!(call_ids[3].1, ToolCallStatus::Completed);
    }

    #[test]
    fn emit_stream_start_sends_start_event() {
        let (sink, mut rx) = make_sink();
        sink.emit_stream_start("msg-1");
        let event = rx.try_recv().unwrap();
        match event {
            AgentStreamEvent::Start(_) => {}
            other => panic!("Expected Start, got {:?}", other),
        }
    }

    // BUG-037: usage (when present) precedes the terminal, and the sink emits
    // exactly one Finish. The old assertion predated that order.
    #[test]
    fn emit_stream_end_sends_finish_event() {
        let (sink, mut rx) = make_sink();
        sink.emit_stream_end("msg-1", 3, 1000, 500, 100, 200);
        match rx.try_recv().unwrap() {
            AgentStreamEvent::AcpContextUsage(_) => {}
            other => panic!("Expected AcpContextUsage before Finish, got {other:?}"),
        }
        match rx.try_recv().unwrap() {
            AgentStreamEvent::Finish(_) => {}
            other => panic!("Expected Finish, got {other:?}"),
        }
        assert!(rx.try_recv().is_err(), "exactly one terminal");
    }

    #[test]
    fn emit_error_sends_error_event() {
        let (sink, mut rx) = make_sink();
        sink.emit_error("something went wrong");
        let event = rx.try_recv().unwrap();
        match event {
            AgentStreamEvent::Error(data) => assert_eq!(data.message, "something went wrong"),
            other => panic!("Expected Error, got {:?}", other),
        }
    }

    #[test]
    fn emit_info_sends_tips_event() {
        let (sink, mut rx) = make_sink();
        sink.emit_info("operation completed");
        let event = rx.try_recv().unwrap();
        match event {
            AgentStreamEvent::Tips(data) => {
                assert_eq!(data.content, "operation completed");
                assert_eq!(data.tip_type, TipType::Success);
            }
            other => panic!("Expected Tips, got {:?}", other),
        }
    }

    // BUG-069 C-A: severity-aware info callbacks map onto distinct tip types
    // instead of painting every engine diagnostic as Success.
    #[test]
    fn emit_info_level_maps_success_to_success_tip() {
        let (sink, mut rx) = make_sink();
        sink.emit_info_level(InfoLevel::Success, "done");
        match rx.try_recv().unwrap() {
            AgentStreamEvent::Tips(data) => {
                assert_eq!(data.content, "done");
                assert_eq!(data.tip_type, TipType::Success);
            }
            other => panic!("Expected Tips, got {:?}", other),
        }
    }

    #[test]
    fn emit_info_level_maps_info_to_info_tip() {
        let (sink, mut rx) = make_sink();
        sink.emit_info_level(InfoLevel::Info, "Cache: 80% hit rate");
        match rx.try_recv().unwrap() {
            AgentStreamEvent::Tips(data) => {
                assert_eq!(data.content, "Cache: 80% hit rate");
                assert_eq!(data.tip_type, TipType::Info);
            }
            other => panic!("Expected Tips, got {:?}", other),
        }
    }

    #[test]
    fn emit_info_level_maps_warning_to_warning_tip() {
        let (sink, mut rx) = make_sink();
        sink.emit_info_level(InfoLevel::Warning, "Cache full miss: TtlExpiry");
        match rx.try_recv().unwrap() {
            AgentStreamEvent::Tips(data) => {
                assert_eq!(data.content, "Cache full miss: TtlExpiry");
                assert_eq!(data.tip_type, TipType::Warning);
            }
            other => panic!("Expected Tips, got {:?}", other),
        }
    }

    #[test]
    fn emit_tool_call_carries_input() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_call("call_glob_1", "Glob", r#"{"pattern":"**/*.rs"}"#);
        let event = rx.try_recv().unwrap();
        match event {
            AgentStreamEvent::ToolCall(data) => {
                assert_eq!(data.name, "Glob");
                assert_eq!(data.status, ToolCallStatus::Running);
                assert!(data.input.is_some());
                assert_eq!(data.input.unwrap()["pattern"], "**/*.rs");
            }
            other => panic!("Expected ToolCall, got {:?}", other),
        }
    }

    #[test]
    fn emit_tool_result_carries_output_and_matching_call_id() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_call("call_glob_1", "Glob", r#"{"pattern":"**/*.rs"}"#);
        let start_event = rx.try_recv().unwrap();
        let start_call_id = match &start_event {
            AgentStreamEvent::ToolCall(data) => data.call_id.clone(),
            _ => panic!("Expected ToolCall"),
        };

        sink.emit_tool_result("call_glob_1", "Glob", false, "src/main.rs\nsrc/lib.rs");
        let event = rx.try_recv().unwrap();
        match event {
            AgentStreamEvent::ToolCall(data) => {
                assert_eq!(data.name, "Glob");
                assert_eq!(data.status, ToolCallStatus::Completed);
                assert_eq!(data.call_id, start_call_id);
                assert_eq!(data.output.as_deref(), Some("src/main.rs\nsrc/lib.rs"));
            }
            other => panic!("Expected ToolCall, got {:?}", other),
        }
    }

    #[test]
    fn emit_tool_result_empty_content_omits_output() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_result("call_glob_1", "Glob", false, "");
        let event = rx.try_recv().unwrap();
        match event {
            AgentStreamEvent::ToolCall(data) => {
                assert!(data.output.is_none());
            }
            other => panic!("Expected ToolCall, got {:?}", other),
        }
    }

    #[test]
    fn no_panic_when_no_receivers() {
        let (tx, _) = broadcast::channel(16);
        let sink = BackendOutputSink::new(tx);
        sink.emit_text_delta("hello", "msg-1");
        sink.emit_thinking("thought", "msg-1");
        sink.emit_tool_call("call_read_1", "Read", "{}");
        sink.emit_tool_result("call_read_1", "Read", false, "ok");
        sink.emit_stream_start("msg-1");
        sink.emit_stream_end("msg-1", 1, 100, 50, 0, 0);
        sink.emit_error("err");
        sink.emit_info("info");
    }

    // BUG-037: the protocol path's usage must reach the indicator, and it must
    // arrive BEFORE the terminal (the relay/pump closes the turn on Finish).
    #[test]
    fn emit_stream_end_forwards_usage_before_finish() {
        let (sink, mut rx) = make_sink();
        sink.emit_stream_end("msg-1", 2, 100, 50, 0, 0);

        let usage = rx.try_recv().unwrap();
        match usage {
            AgentStreamEvent::AcpContextUsage(value) => {
                assert_eq!(value["used"], 150, "used = input + output (approximation)");
                assert_eq!(value["input_tokens"], 100);
                assert_eq!(value["output_tokens"], 50);
                assert!(value.get("_meta").is_none(), "no cache tokens ⇒ no breakdown line");
            }
            other => panic!("Expected AcpContextUsage before Finish, got {other:?}"),
        }
        assert!(
            matches!(rx.try_recv().unwrap(), AgentStreamEvent::Finish(_)),
            "Finish follows the usage frame"
        );
        assert!(rx.try_recv().is_err(), "exactly one terminal");
    }

    #[test]
    fn emit_stream_end_maps_cache_tokens_into_the_breakdown() {
        let (sink, mut rx) = make_sink();
        sink.emit_stream_end("msg-1", 1, 100, 50, 10, 20);
        match rx.try_recv().unwrap() {
            AgentStreamEvent::AcpContextUsage(value) => {
                assert_eq!(value["used"], 150);
                assert_eq!(value["_meta"]["cached_read_tokens"], 20);
                assert_eq!(value["_meta"]["cached_write_tokens"], 10);
                assert_eq!(value["_meta"]["input_tokens"], 100);
                assert_eq!(value["_meta"]["output_tokens"], 50);
                assert_eq!(value["_meta"]["thought_tokens"], 0);
            }
            other => panic!("Expected AcpContextUsage, got {other:?}"),
        }
    }

    // A zero provider report must not paint a 0% indicator: only the terminal
    // is emitted.
    #[test]
    fn emit_stream_end_skips_zero_usage() {
        let (sink, mut rx) = make_sink();
        sink.emit_stream_end("msg-1", 1, 0, 0, 0, 0);
        assert!(
            matches!(rx.try_recv().unwrap(), AgentStreamEvent::Finish(_)),
            "zero usage ⇒ Finish directly, no usage frame"
        );
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn usage_delta_frame_zero_is_none() {
        assert!(usage_delta_frame(0, None, 0, 0, 0, 0).is_none());
        assert!(
            usage_delta_frame(0, Some(200_000), 0, 0, 5, 7).is_none(),
            "cache-only with no occupancy is still nothing to show"
        );
        assert!(usage_delta_frame(0, None, 1, 0, 0, 0).is_some());
    }

    fn usage_json(frame: AgentStreamEvent) -> serde_json::Value {
        match frame {
            AgentStreamEvent::AcpContextUsage(value) => value,
            other => panic!("expected AcpContextUsage, got {other:?}"),
        }
    }

    #[test]
    fn usage_delta_frame_reports_context_occupancy_not_cumulative_tokens() {
        // The compact command returns zero provider tokens; only the refreshed
        // estimate exists. It must still produce a frame, and `used` must be
        // that occupancy — a smaller estimate after compaction simply shows the
        // lower number instead of being suppressed.
        let before = usage_json(usage_delta_frame(12_000, Some(200_000), 0, 0, 0, 0).expect("occupancy > 0 must emit"));
        let after =
            usage_json(usage_delta_frame(3_000, Some(200_000), 0, 0, 0, 0).expect("a post-compact estimate must emit"));
        assert_eq!(before["used"], 12_000);
        assert_eq!(after["used"], 3_000, "used must follow the estimate down");
        assert_eq!(after["size"], 200_000);
    }

    #[test]
    fn usage_delta_frame_without_window_still_reports_used() {
        let frame = usage_json(usage_delta_frame(1_500, None, 0, 0, 0, 0).expect("occupancy emits"));
        assert_eq!(frame["used"], 1_500);
        assert!(
            frame.get("size").is_none(),
            "no window means no percentage, not a dropped frame"
        );
    }

    #[test]
    fn usage_delta_frame_falls_back_to_turn_tokens_without_context_status() {
        let frame = usage_json(usage_delta_frame(0, None, 40, 2, 0, 0).expect("turn tokens emit"));
        assert_eq!(frame["used"], 42);
    }

    #[test]
    fn todo_write_maps_to_plan_and_suppresses_its_tool_result() {
        let (sink, mut rx) = make_sink();
        let input = r#"{"todos":[
            {"content":"read the code","status":"completed"},
            {"content":"write the fix","status":"in_progress","active_text":"Editing the file","priority":"high"},
            {"content":"run tests","status":"pending"}
        ]}"#;

        sink.emit_tool_call("toolu_todo_1", "TodoWrite", input);
        let event = rx.try_recv().unwrap();
        let AgentStreamEvent::Plan(plan) = event else {
            panic!("expected Plan, got {event:?}");
        };
        assert_eq!(plan.session_id, None);
        assert_eq!(plan.entries.len(), 3);
        assert_eq!(plan.entries[0]["content"], "read the code");
        assert_eq!(plan.entries[0]["status"], "completed");
        assert_eq!(plan.entries[1]["content"], "write the fix");
        assert_eq!(plan.entries[1]["status"], "in_progress");
        assert_eq!(plan.entries[1]["active_text"], "Editing the file");
        assert_eq!(plan.entries[1]["priority"], "high");
        assert_eq!(plan.entries[2]["content"], "run tests");
        assert_eq!(plan.entries[2]["status"], "pending");
        assert!(
            plan.entries[0].get("active_text").is_none(),
            "absent optional fields stay absent"
        );

        sink.emit_tool_result("toolu_todo_1", "TodoWrite", false, "Todo list updated: 3 items");
        assert!(
            rx.try_recv().is_err(),
            "the paired TodoWrite tool_result must be suppressed"
        );
    }

    #[test]
    fn todo_write_preserves_six_statuses_and_normalizes_synonyms() {
        let (sink, mut rx) = make_sink();
        let input = r#"{"todos":[
            {"content":"a","status":"pending"},
            {"content":"b","status":"in_progress"},
            {"content":"c","status":"completed"},
            {"content":"d","status":"failed"},
            {"content":"e","status":"cancelled"},
            {"content":"f","status":"skipped"},
            {"content":"g","status":"done"},
            {"content":"h","status":"error"},
            {"content":"i","status":"canceled"},
            {"content":"j","status":"bogus"},
            {"content":"k","status":"InProgress"}
        ]}"#;
        sink.emit_tool_call("toolu_todo_2", "TodoWrite", input);
        let AgentStreamEvent::Plan(plan) = rx.try_recv().unwrap() else {
            panic!("expected Plan");
        };
        let statuses: Vec<&str> = plan
            .entries
            .iter()
            .map(|entry| entry["status"].as_str().unwrap())
            .collect();
        assert_eq!(
            statuses,
            vec![
                "pending",
                "in_progress",
                "completed",
                "failed",
                "cancelled",
                "skipped",
                "completed",
                "failed",
                "cancelled",
                "pending",
                "in_progress"
            ]
        );
    }

    #[test]
    fn todo_write_keeps_valid_entries_and_drops_empty_or_malformed_ones() {
        let (sink, mut rx) = make_sink();
        let input = r#"{"todos":[
            {"content":"valid","status":"pending","id":"t1","priority":"LOW"},
            {"content":"   ","status":"pending"},
            {"status":"completed"},
            "not-an-object",
            {"content":"second","status":"skipped","active_text":"  ","priority":"urgent"}
        ]}"#;
        sink.emit_tool_call("toolu_todo_3", "TodoWrite", input);
        let AgentStreamEvent::Plan(plan) = rx.try_recv().unwrap() else {
            panic!("expected Plan");
        };
        assert_eq!(plan.entries.len(), 2);
        assert_eq!(plan.entries[0]["id"], "t1");
        assert_eq!(plan.entries[0]["priority"], "low");
        assert_eq!(plan.entries[1]["content"], "second");
        assert_eq!(plan.entries[1]["status"], "skipped");
        assert!(
            plan.entries[1].get("active_text").is_none(),
            "blank active_text is omitted"
        );
        assert!(plan.entries[1].get("priority").is_none(), "invalid priority is omitted");
    }

    #[test]
    fn malformed_todo_write_falls_back_to_tool_call_and_keeps_result() {
        for (case, input) in [
            ("missing todos", r#"{"unexpected":1}"#),
            ("todos not array", r#"{"todos":"nope"}"#),
            ("empty todos", r#"{"todos":[]}"#),
            ("no valid entry", r#"{"todos":[{"content":"   ","status":"pending"}]}"#),
            ("not json object", r#"not-json"#),
        ] {
            let (sink, mut rx) = make_sink();
            sink.emit_tool_call("toolu_todo_bad", "TodoWrite", input);
            let event = rx.try_recv().unwrap_or_else(|_| panic!("{case}: expected ToolCall"));
            match event {
                AgentStreamEvent::ToolCall(data) => {
                    assert_eq!(data.name, "TodoWrite", "{case}");
                    assert_eq!(data.status, ToolCallStatus::Running, "{case}");
                }
                other => panic!("{case}: expected ToolCall, got {other:?}"),
            }
            sink.emit_tool_result("toolu_todo_bad", "TodoWrite", true, "Invalid todo list");
            match rx.try_recv().unwrap_or_else(|_| panic!("{case}: expected result")) {
                AgentStreamEvent::ToolCall(data) => {
                    assert_eq!(data.status, ToolCallStatus::Error, "{case}");
                    assert_eq!(data.name, "TodoWrite", "{case}");
                }
                other => panic!("{case}: expected ToolCall result, got {other:?}"),
            }
        }
    }

    #[test]
    fn other_tools_still_emit_around_todo_write() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_call(
            "call_todo",
            "TodoWrite",
            r#"{"todos":[{"content":"step","status":"pending"}]}"#,
        );
        sink.emit_tool_call("call_read", "Read", r#"{"path":"/tmp/a.txt"}"#);
        sink.emit_tool_result("call_todo", "TodoWrite", false, "updated");
        sink.emit_tool_result("call_read", "Read", false, "file contents");

        assert!(
            matches!(rx.try_recv().unwrap(), AgentStreamEvent::Plan(_)),
            "the TodoWrite call becomes a Plan"
        );
        let mut names = Vec::new();
        while let Ok(event) = rx.try_recv() {
            if let AgentStreamEvent::ToolCall(data) = event {
                names.push((data.name, data.status));
            } else {
                panic!("expected only ToolCall events after the Plan, got {event:?}");
            }
        }
        assert_eq!(
            names,
            vec![
                ("Read".to_owned(), ToolCallStatus::Running),
                ("Read".to_owned(), ToolCallStatus::Completed),
            ],
            "only the TodoWrite call/result pair is suppressed"
        );
    }

    #[test]
    fn todo_write_suppression_is_scoped_to_its_call_id_and_cleared_after_result() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_call(
            "call_todo",
            "TodoWrite",
            r#"{"todos":[{"content":"step","status":"pending"}]}"#,
        );
        let _plan = rx.try_recv().unwrap();
        sink.emit_tool_result("call_todo", "TodoWrite", false, "updated");
        assert!(rx.try_recv().is_err(), "TodoWrite result is suppressed");

        // A later call reusing the id after the paired result is not suppressed.
        sink.emit_tool_call("call_todo", "Read", r#"{"path":"/tmp/a.txt"}"#);
        sink.emit_tool_result("call_todo", "Read", false, "ok");
        assert!(matches!(rx.try_recv().unwrap(), AgentStreamEvent::ToolCall(_)));
        assert!(matches!(rx.try_recv().unwrap(), AgentStreamEvent::ToolCall(_)));
    }

    #[test]
    fn stream_error_clears_pending_todo_suppression() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_call(
            "call_todo",
            "TodoWrite",
            r#"{"todos":[{"content":"step","status":"pending"}]}"#,
        );
        let _plan = rx.try_recv().unwrap();
        sink.emit_error("aborted");
        let _error = rx.try_recv().unwrap();
        // The turn failed before the tool_result arrived; a stale id must not
        // swallow a future result that happens to reuse it.
        sink.emit_tool_result("call_todo", "Read", false, "ok");
        assert!(matches!(rx.try_recv().unwrap(), AgentStreamEvent::ToolCall(_)));
    }

    #[test]
    fn subagent_update_projects_workflow_progress_and_tracks_live_cards() {
        use aion_protocol::events::SubagentStatus;

        let (tx, mut rx) = broadcast::channel(16);
        let background = Arc::new(BackgroundTaskBridge::new());
        let subagents = Arc::new(SubagentBridge::new());
        let sink = BackendOutputSink::with_bridges(tx, background, Arc::clone(&subagents));

        let running = SubagentUpdateEvent {
            subagent_id: "sa_1".into(),
            name: "worker".into(),
            status: SubagentStatus::Running,
            parent_call_id: Some("call_spawn".into()),
            description: Some("summarize src/a".into()),
            turns: None,
            tokens_in: None,
            tokens_out: None,
            elapsed_ms: None,
            steps_total: None,
            result_excerpt: None,
            error_excerpt: None,
            agent_type: Some("verifier".into()),
        };
        sink.emit_subagent_update(&running);
        assert_eq!(subagents.live_count(), 1);
        match rx.try_recv().expect("running workflow frame") {
            AgentStreamEvent::WorkflowProgress(data) => {
                assert_eq!(data.card.call_id, "sa_1");
                assert_eq!(data.card.status, ToolCallStatus::Running);
                assert!(!data.settle_only);
                match data.card.progress {
                    Some(crate::protocol::events::tool_call::ToolProgress::BackgroundTask {
                        task_kind,
                        task_id,
                        subagent,
                        ..
                    }) => {
                        assert_eq!(
                            task_kind,
                            crate::protocol::events::tool_call::BackgroundTaskKind::Subagent
                        );
                        assert_eq!(task_id, "sa_1");
                        let meta = subagent.expect("running frame carries subagent metadata");
                        assert_eq!(meta.agent_type.as_deref(), Some("verifier"));
                    }
                    other => panic!("expected BackgroundTask progress, got {other:?}"),
                }
            }
            other => panic!("expected WorkflowProgress, got {other:?}"),
        }

        let completed = SubagentUpdateEvent {
            status: SubagentStatus::Completed,
            turns: Some(1),
            tokens_in: Some(10),
            tokens_out: Some(5),
            elapsed_ms: Some(250),
            ..running
        };
        sink.emit_subagent_update(&completed);
        assert_eq!(subagents.live_count(), 0);
        match rx.try_recv().expect("completed workflow frame") {
            AgentStreamEvent::WorkflowProgress(data) => {
                assert_eq!(data.card.status, ToolCallStatus::Completed);
                assert!(!data.settle_only);
                match data.card.progress {
                    Some(crate::protocol::events::tool_call::ToolProgress::BackgroundTask { subagent, .. }) => {
                        let meta = subagent.expect("completed frame carries subagent metadata");
                        assert_eq!(meta.status, aionui_api_types::TurnActivitySubagentStatus::Completed);
                        assert_eq!(meta.turns, Some(1));
                        assert_eq!(meta.tokens_in, Some(10));
                        assert_eq!(meta.tokens_out, Some(5));
                        assert_eq!(meta.elapsed_ms, Some(250));
                        assert_eq!(meta.agent_type.as_deref(), Some("verifier"));
                    }
                    other => panic!("expected BackgroundTask progress, got {other:?}"),
                }
            }
            other => panic!("expected WorkflowProgress, got {other:?}"),
        }
        assert!(rx.try_recv().is_err(), "no extra frames");
    }

    fn make_sink_with_bridge() -> (
        BackendOutputSink,
        broadcast::Receiver<AgentStreamEvent>,
        Arc<BackgroundTaskBridge>,
    ) {
        let (tx, rx) = broadcast::channel(32);
        let bridge = Arc::new(BackgroundTaskBridge::new());
        (
            BackendOutputSink::with_background_tasks(tx, Arc::clone(&bridge)),
            rx,
            bridge,
        )
    }

    fn drain_events(rx: &mut broadcast::Receiver<AgentStreamEvent>) -> Vec<AgentStreamEvent> {
        let mut events = Vec::new();
        while let Ok(event) = rx.try_recv() {
            events.push(event);
        }
        events
    }

    fn background_task_progress(event: &AgentStreamEvent) -> (String, String, String) {
        let AgentStreamEvent::WorkflowProgress(data) = event else {
            panic!("expected WorkflowProgress, got {event:?}");
        };
        assert!(data.agents.is_empty());
        assert!(!data.settle_only);
        match data.card.progress.as_ref() {
            Some(crate::protocol::events::tool_call::ToolProgress::BackgroundTask {
                task_kind,
                task_id,
                description,
                ..
            }) => (
                format!("{task_kind:?}"),
                task_id.clone(),
                description.clone().unwrap_or_default(),
            ),
            other => panic!("expected BackgroundTask progress, got {other:?}"),
        }
    }

    fn launch_background(sink: &BackendOutputSink, rx: &mut broadcast::Receiver<AgentStreamEvent>) -> String {
        sink.emit_tool_call(
            "tu_exec_1",
            "ExecCommand",
            r#"{"cmd":"sleep 60","run_in_background":true}"#,
        );
        let events = drain_events(rx);
        assert!(matches!(&events[0], AgentStreamEvent::ToolCall(data) if data.name == "ExecCommand"));

        let content =
            "Command running in background with ID: b0000001\nStatus: running\nOutput file: /tmp/b0000001.log";
        sink.emit_tool_result("tu_exec_1", "ExecCommand", false, content);
        let events = drain_events(rx);
        assert_eq!(events.len(), 2, "{events:?}");
        match &events[0] {
            AgentStreamEvent::ToolCall(data) => {
                assert_eq!(data.call_id, "aionrs-tu_exec_1");
                assert_eq!(data.name, "ExecCommand");
                assert_eq!(
                    data.status,
                    ToolCallStatus::Running,
                    "launching result must stay Running while the background card is live"
                );
                assert_eq!(data.output.as_deref(), Some(content));
            }
            other => panic!("expected shielded ToolCall, got {other:?}"),
        }
        let AgentStreamEvent::WorkflowProgress(card) = &events[1] else {
            panic!("expected WorkflowProgress, got {:?}", events[1]);
        };
        assert_eq!(card.card.call_id, "aionrs-tu_exec_1");
        assert_eq!(card.card.name, "ExecCommand");
        assert_eq!(card.card.status, ToolCallStatus::Running);
        assert_eq!(
            card.card.description.as_deref(),
            Some("sleep 60 · bg task b0000001 · 00:00")
        );
        let (kind, task_id, desc) = background_task_progress(&events[1]);
        assert_eq!(kind, "BgTask");
        assert_eq!(task_id, "b0000001");
        assert_eq!(desc, "sleep 60");
        "b0000001".to_owned()
    }

    #[test]
    fn background_exec_opens_card_and_bash_output_completed_settles_it() {
        let (sink, mut rx, bridge) = make_sink_with_bridge();
        let task_id = launch_background(&sink, &mut rx);
        assert_eq!(bridge.live_count(), 1);

        sink.emit_tool_call("tu_out_1", "BashOutput", r#"{"bash_id":"b0000001"}"#);
        let _ = drain_events(&mut rx);
        sink.emit_tool_result(
            "tu_out_1",
            "BashOutput",
            false,
            "Task ID: b0000001\nStatus: completed (exit code 0)\nOutput file: /tmp/b0000001.log\nOutput:\ndone",
        );
        let events = drain_events(&mut rx);
        assert_eq!(events.len(), 2, "{events:?}");
        match &events[0] {
            AgentStreamEvent::ToolCall(data) => {
                assert_eq!(data.name, "BashOutput");
                assert_eq!(data.status, ToolCallStatus::Completed);
            }
            other => panic!("expected BashOutput ToolCall, got {other:?}"),
        }
        let AgentStreamEvent::WorkflowProgress(card) = &events[1] else {
            panic!("expected WorkflowProgress, got {:?}", events[1]);
        };
        assert_eq!(card.card.call_id, "aionrs-tu_exec_1");
        assert_eq!(card.card.status, ToolCallStatus::Completed);
        assert_eq!(background_task_progress(&events[1]).1, task_id);
        assert_eq!(bridge.live_count(), 0);
    }

    #[test]
    fn background_failed_and_killed_statuses_map_to_error_and_canceled() {
        let (sink, mut rx, bridge) = make_sink_with_bridge();
        let _ = launch_background(&sink, &mut rx);
        sink.emit_tool_call("tu_out_fail", "BashOutput", r#"{"bash_id":"b0000001"}"#);
        let _ = drain_events(&mut rx);
        sink.emit_tool_result(
            "tu_out_fail",
            "BashOutput",
            false,
            "Task ID: b0000001\nStatus: failed (exit code 2)\nOutput file: x\nOutput:\nboom",
        );
        let events = drain_events(&mut rx);
        let AgentStreamEvent::WorkflowProgress(card) = &events[1] else {
            panic!("expected WorkflowProgress, got {:?}", events[1]);
        };
        assert_eq!(card.card.status, ToolCallStatus::Error);
        assert_eq!(bridge.live_count(), 0);

        // Fresh launch, terminated with KillShell.
        sink.emit_tool_call(
            "tu_exec_2",
            "ExecCommand",
            r#"{"cmd":"sleep 60","run_in_background":true}"#,
        );
        let _ = drain_events(&mut rx);
        sink.emit_tool_result(
            "tu_exec_2",
            "ExecCommand",
            false,
            "Command running in background with ID: b0000002\nStatus: running\nOutput file: /tmp/b0000002.log",
        );
        let _ = drain_events(&mut rx);
        assert_eq!(bridge.live_count(), 1);

        sink.emit_tool_call("tu_kill_1", "KillShell", r#"{"shell_id":"b0000002"}"#);
        let _ = drain_events(&mut rx);
        sink.emit_tool_result(
            "tu_kill_1",
            "KillShell",
            false,
            "Killed background task b0000002.\nStatus: killed\nOutput file: /tmp/b0000002.log",
        );
        let events = drain_events(&mut rx);
        assert_eq!(events.len(), 2, "{events:?}");
        let AgentStreamEvent::WorkflowProgress(card) = &events[1] else {
            panic!("expected WorkflowProgress, got {:?}", events[1]);
        };
        assert_eq!(card.card.call_id, "aionrs-tu_exec_2");
        assert_eq!(card.card.status, ToolCallStatus::Canceled);
        assert_eq!(background_task_progress(&events[1]).1, "b0000002");
        assert_eq!(bridge.live_count(), 0);
    }

    #[test]
    fn non_background_exec_and_malformed_launch_do_not_create_cards() {
        let (sink, mut rx, bridge) = make_sink_with_bridge();
        sink.emit_tool_call("tu_fg", "ExecCommand", r#"{"cmd":"echo hi"}"#);
        let _ = drain_events(&mut rx);
        sink.emit_tool_result("tu_fg", "ExecCommand", false, "Exit code: 0\nSTDOUT:\nhi\nSTDERR:\n");
        let events = drain_events(&mut rx);
        assert_eq!(events.len(), 1, "foreground tool emits no card: {events:?}");
        assert!(matches!(&events[0], AgentStreamEvent::ToolCall(data) if data.status == ToolCallStatus::Completed));
        assert_eq!(bridge.live_count(), 0);

        sink.emit_tool_call("tu_bad", "ExecCommand", r#"{"cmd":"bad","run_in_background":true}"#);
        let _ = drain_events(&mut rx);
        sink.emit_tool_result("tu_bad", "ExecCommand", true, "Invalid shell");
        let events = drain_events(&mut rx);
        assert_eq!(events.len(), 1, "error result emits no card: {events:?}");
        assert!(matches!(&events[0], AgentStreamEvent::ToolCall(data) if data.status == ToolCallStatus::Error));
        assert_eq!(bridge.live_count(), 0);

        sink.emit_tool_call("tu_bad2", "ExecCommand", r#"{"cmd":"x","run_in_background":true}"#);
        let _ = drain_events(&mut rx);
        sink.emit_tool_result("tu_bad2", "ExecCommand", false, "Exit code: 0");
        let events = drain_events(&mut rx);
        assert_eq!(events.len(), 1);
        assert!(matches!(&events[0], AgentStreamEvent::ToolCall(data) if data.status == ToolCallStatus::Completed));
        assert_eq!(bridge.live_count(), 0);
    }

    #[test]
    fn ask_user_question_tool_events_are_suppressed() {
        let (sink, mut rx, _bridge) = make_sink_with_bridge();

        sink.emit_tool_call("tu_ask", "AskUserQuestion", r#"{"questions":[]}"#);
        sink.emit_tool_result("tu_ask", "AskUserQuestion", false, r#"{"answers":[]}"#);

        let events = drain_events(&mut rx);
        assert!(
            events.is_empty(),
            "AskUserQuestion must not surface as an ordinary tool row: {events:?}"
        );
    }

    fn pending_exit_plan_len(sink: &BackendOutputSink) -> usize {
        sink.pending_exit_plan_calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    #[test]
    fn exit_plan_mode_success_call_and_result_are_suppressed() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_call("tu_plan_ok", "ExitPlanMode", r#"{"plan":"step 1"}"#);
        assert!(
            rx.try_recv().is_err(),
            "the ExitPlanMode call frame is buffered, not emitted yet"
        );
        assert_eq!(pending_exit_plan_len(&sink), 1);

        sink.emit_tool_result("tu_plan_ok", "ExitPlanMode", false, r#"{"approved":true}"#);
        let events = drain_events(&mut rx);
        assert!(
            events.is_empty(),
            "a successful ExitPlanMode row (leaked past aionrs) must not emit call or result: {events:?}"
        );
        assert_eq!(
            pending_exit_plan_len(&sink),
            0,
            "the buffered call is dropped with the success result"
        );

        sink.emit_tool_call("tu_read_1", "Read", r#"{"path":"/tmp/a.txt"}"#);
        sink.emit_tool_result("tu_read_1", "Read", false, "file contents");
        let events = drain_events(&mut rx);
        assert_eq!(events.len(), 2, "later tools still emit normally: {events:?}");
        assert!(matches!(
            &events[0],
            AgentStreamEvent::ToolCall(data) if data.name == "Read" && data.status == ToolCallStatus::Running
        ));
        assert!(matches!(
            &events[1],
            AgentStreamEvent::ToolCall(data) if data.status == ToolCallStatus::Completed
        ));
    }

    #[test]
    fn exit_plan_mode_error_replays_buffered_call_before_error_result() {
        let (sink, mut rx) = make_sink();
        let input = r#"{"plan":"short"}"#;
        sink.emit_tool_call("tu_plan_err", "ExitPlanMode", input);
        assert!(
            rx.try_recv().is_err(),
            "the call frame waits for its result before deciding"
        );
        assert_eq!(pending_exit_plan_len(&sink), 1);

        sink.emit_tool_result(
            "tu_plan_err",
            "ExitPlanMode",
            true,
            "ExitPlanMode: `plan` must be a string",
        );
        let events = drain_events(&mut rx);
        assert_eq!(events.len(), 2, "an error row emits call then result: {events:?}");
        let AgentStreamEvent::ToolCall(call) = &events[0] else {
            panic!("expected buffered ToolCall first, got {:?}", events[0]);
        };
        assert_eq!(call.call_id, "aionrs-tu_plan_err");
        assert_eq!(call.name, "ExitPlanMode");
        assert_eq!(call.status, ToolCallStatus::Running);
        assert_eq!(call.args, serde_json::json!({"plan": "short"}));
        assert_eq!(call.input, Some(serde_json::json!({"plan": "short"})));
        assert!(call.output.is_none());
        let AgentStreamEvent::ToolCall(result) = &events[1] else {
            panic!("expected ToolCall result second, got {:?}", events[1]);
        };
        assert_eq!(result.call_id, "aionrs-tu_plan_err");
        assert_eq!(result.name, "ExitPlanMode");
        assert_eq!(result.status, ToolCallStatus::Error);
        assert_eq!(result.output.as_deref(), Some("ExitPlanMode: `plan` must be a string"));
        assert_eq!(pending_exit_plan_len(&sink), 0, "the buffered call is taken on result");
    }

    #[test]
    fn exit_plan_mode_error_result_without_buffered_call_emits_result_only() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_result("tu_plan_orphan", "ExitPlanMode", true, "ExitPlanMode: not in plan mode");
        let events = drain_events(&mut rx);
        assert_eq!(
            events.len(),
            1,
            "result-only error keeps the existing single Error frame: {events:?}"
        );
        let AgentStreamEvent::ToolCall(result) = &events[0] else {
            panic!("expected ToolCall result, got {:?}", events[0]);
        };
        assert_eq!(result.call_id, "aionrs-tu_plan_orphan");
        assert_eq!(result.name, "ExitPlanMode");
        assert_eq!(result.status, ToolCallStatus::Error);
        assert_eq!(pending_exit_plan_len(&sink), 0);
    }

    #[test]
    fn exit_plan_mode_suppression_is_scoped_to_call_id() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_call("plan_a", "ExitPlanMode", r#"{"plan":"A"}"#);
        sink.emit_tool_call("plan_b", "ExitPlanMode", r#"{"plan":"B"}"#);
        sink.emit_tool_call("read_1", "Read", r#"{"path":"/tmp/a.txt"}"#);
        assert_eq!(pending_exit_plan_len(&sink), 2);
        let AgentStreamEvent::ToolCall(first) = rx.try_recv().unwrap() else {
            panic!("Read must emit immediately");
        };
        assert_eq!(first.call_id, "aionrs-read_1");
        assert!(rx.try_recv().is_err(), "buffered ExitPlanMode calls stay silent");

        sink.emit_tool_result("plan_b", "ExitPlanMode", true, "ExitPlanMode: plan file is empty");
        sink.emit_tool_result("plan_a", "ExitPlanMode", false, r#"{"approved":true}"#);
        let events = drain_events(&mut rx);
        assert_eq!(events.len(), 2, "only plan_b's error row is emitted: {events:?}");
        let AgentStreamEvent::ToolCall(call) = &events[0] else {
            panic!("expected plan_b call first, got {:?}", events[0]);
        };
        assert_eq!(call.call_id, "aionrs-plan_b");
        assert_eq!(call.status, ToolCallStatus::Running);
        assert_eq!(call.args, serde_json::json!({"plan": "B"}));
        let AgentStreamEvent::ToolCall(result) = &events[1] else {
            panic!("expected plan_b result second, got {:?}", events[1]);
        };
        assert_eq!(result.call_id, "aionrs-plan_b");
        assert_eq!(result.status, ToolCallStatus::Error);
        assert_eq!(result.output.as_deref(), Some("ExitPlanMode: plan file is empty"));
        assert_eq!(
            pending_exit_plan_len(&sink),
            0,
            "both buffered calls are taken by their own ids"
        );
    }

    #[test]
    fn exit_plan_mode_turn_end_and_stream_error_clear_buffered_calls() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_call("plan_end", "ExitPlanMode", r#"{"plan":"P"}"#);
        assert_eq!(pending_exit_plan_len(&sink), 1);
        sink.emit_stream_end("msg-1", 0, 0, 0, 0, 0);
        assert_eq!(
            pending_exit_plan_len(&sink),
            0,
            "stream end clears buffered ExitPlanMode calls"
        );
        let _ = drain_events(&mut rx);
        sink.emit_tool_result("plan_end", "Read", false, "ok");
        let events = drain_events(&mut rx);
        assert_eq!(
            events.len(),
            1,
            "a stale buffered frame must not swallow a later result: {events:?}"
        );
        assert!(matches!(
            &events[0],
            AgentStreamEvent::ToolCall(data)
                if data.call_id == "aionrs-plan_end" && data.status == ToolCallStatus::Completed
        ));

        let (sink, mut rx) = make_sink();
        sink.emit_tool_call("plan_err_end", "ExitPlanMode", r#"{"plan":"P"}"#);
        assert_eq!(pending_exit_plan_len(&sink), 1);
        sink.emit_error("aborted");
        assert_eq!(
            pending_exit_plan_len(&sink),
            0,
            "stream error clears buffered ExitPlanMode calls"
        );
        let events = drain_events(&mut rx);
        assert!(matches!(events.as_slice(), [AgentStreamEvent::Error(_)]), "{events:?}");
    }

    #[test]
    fn exit_plan_mode_repeated_results_and_other_tools_stay_intact() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_call("read_1", "Read", r#"{"path":"/tmp/a.txt"}"#);
        sink.emit_tool_result("read_1", "Read", true, "No such file");
        sink.emit_tool_call("plan_dup", "ExitPlanMode", r#"{"plan":"P"}"#);
        sink.emit_tool_result("plan_dup", "ExitPlanMode", false, r#"{"approved":true}"#);
        // A repeated success result after the buffered call was taken stays silent.
        sink.emit_tool_result("plan_dup", "ExitPlanMode", false, r#"{"approved":true}"#);
        // An error result with no buffered call is emitted as-is (no synthesized call).
        sink.emit_tool_result("plan_dup", "ExitPlanMode", true, "ExitPlanMode: late error");
        let events = drain_events(&mut rx);
        let summary: Vec<(String, ToolCallStatus)> = events
            .iter()
            .filter_map(|event| match event {
                AgentStreamEvent::ToolCall(data) => Some((data.call_id.clone(), data.status)),
                _ => None,
            })
            .collect();
        assert_eq!(
            summary,
            vec![
                ("aionrs-read_1".to_owned(), ToolCallStatus::Running),
                ("aionrs-read_1".to_owned(), ToolCallStatus::Error),
                ("aionrs-plan_dup".to_owned(), ToolCallStatus::Error),
            ],
            "Read frames pass through; repeated success stays silent; late error is result-only: {events:?}"
        );
        assert_eq!(pending_exit_plan_len(&sink), 0);
    }

    #[test]
    fn background_task_update_event_settles_card_by_task_id() {
        for (status, exit_code, expected, note) in [
            (
                BackgroundTaskStatus::Completed,
                Some(0),
                ToolCallStatus::Completed,
                "exit 0",
            ),
            (
                BackgroundTaskStatus::Failed,
                Some(2),
                ToolCallStatus::Error,
                "exit code 2",
            ),
            (BackgroundTaskStatus::Failed, None, ToolCallStatus::Error, "failed"),
            (BackgroundTaskStatus::Killed, None, ToolCallStatus::Canceled, "killed"),
        ] {
            let (sink, mut rx, bridge) = make_sink_with_bridge();
            let task_id = launch_background(&sink, &mut rx);
            assert_eq!(bridge.live_count(), 1);

            sink.emit_background_task_update(&BackgroundTaskUpdateEvent {
                task_id: task_id.clone(),
                status,
                exit_code,
                output_path: "/tmp/b0000001.log".into(),
                elapsed_ms: 1_234,
            });

            let events = drain_events(&mut rx);
            assert_eq!(events.len(), 1, "{status:?}: {events:?}");
            let AgentStreamEvent::WorkflowProgress(data) = &events[0] else {
                panic!("expected WorkflowProgress, got {:?}", events[0]);
            };
            assert_eq!(data.card.call_id, "aionrs-tu_exec_1");
            assert_eq!(data.card.status, expected, "{status:?}");
            let description = data.card.description.as_deref().unwrap_or_default();
            assert!(
                description.contains("bg task b0000001") && description.ends_with(note),
                "{status:?}: {description:?}"
            );
            match data.card.progress.as_ref() {
                Some(crate::protocol::events::tool_call::ToolProgress::BackgroundTask {
                    note: progress_note, ..
                }) => {
                    assert_eq!(progress_note.as_deref(), Some(note), "{status:?}: BUG-210 note mirror");
                }
                other => panic!("{status:?}: expected BackgroundTask progress, got {other:?}"),
            }
            assert_eq!(bridge.live_count(), 0, "{status:?}");
        }
    }

    #[test]
    fn background_task_update_event_ignores_running_and_unknown_task() {
        let (sink, mut rx, bridge) = make_sink_with_bridge();
        let task_id = launch_background(&sink, &mut rx);

        sink.emit_background_task_update(&BackgroundTaskUpdateEvent {
            task_id: task_id.clone(),
            status: BackgroundTaskStatus::Running,
            exit_code: None,
            output_path: String::new(),
            elapsed_ms: 10,
        });
        assert!(drain_events(&mut rx).is_empty(), "running is not a terminal update");
        assert_eq!(bridge.live_count(), 1);

        sink.emit_background_task_update(&BackgroundTaskUpdateEvent {
            task_id: "bunknown".into(),
            status: BackgroundTaskStatus::Completed,
            exit_code: Some(0),
            output_path: "/tmp/bunknown.log".into(),
            elapsed_ms: 10,
        });
        assert!(drain_events(&mut rx).is_empty(), "unknown task id emits nothing");
        assert_eq!(bridge.live_count(), 1, "the real card stays live");
    }

    // ── REQ-047 Phase 2: file_changes on the terminal tool_call frame ──

    fn apply_patch_call_input() -> &'static str {
        r#"{"operations":[
            {"op":"add","path":"notes/a.txt","content":"a\nb\n"},
            {"op":"update","path":"src/lib.rs","edits":[{"old_string":"x","new_string":"y"}]},
            {"op":"delete","path":"old.txt"},
            {"op":"move","path":"from.txt","new_path":"to.txt"}
        ]}"#
    }

    #[test]
    fn apply_patch_result_attaches_file_changes_to_terminal_frame() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_call("toolu_patch", "ApplyPatch", apply_patch_call_input());
        let running = rx.try_recv().unwrap();
        let AgentStreamEvent::ToolCall(running_data) = running else {
            panic!("expected running ToolCall");
        };
        assert!(running_data.file_changes.is_none(), "running frame carries no summary");

        sink.emit_tool_result(
            "toolu_patch",
            "ApplyPatch",
            false,
            "Patch applied: 4 operation(s)\nadded notes/a.txt (+2 lines)\nupdated src/lib.rs (+3/-1 lines)\ndeleted old.txt (-4 lines)\nmoved from.txt -> to.txt",
        );
        let terminal = rx.try_recv().unwrap();
        let AgentStreamEvent::ToolCall(data) = terminal else {
            panic!("expected terminal ToolCall");
        };
        assert_eq!(data.status, ToolCallStatus::Completed);
        // The wire/serde JSON carries the additive field and never null.
        let value = serde_json::to_value(&data).unwrap();
        assert_eq!(value["file_changes"]["result"], "applied");
        assert_eq!(value["file_changes"]["files"][0]["op"], "add");
        assert!(!serde_json::to_string(&value).unwrap().contains("null"));

        let summary = data.file_changes.expect("terminal frame carries file_changes");
        assert_eq!(
            summary.result,
            crate::protocol::events::FileChangeSummaryResult::Applied
        );
        assert_eq!(summary.files.len(), 4);
        assert_eq!(summary.files[0].path, "notes/a.txt");
        assert_eq!(summary.files[0].added, Some(2));
        assert_eq!(summary.files[3].old_path.as_deref(), Some("from.txt"));
        assert_eq!(summary.files[3].path, "to.txt");
    }

    #[test]
    fn failed_apply_patch_terminal_frame_carries_failed_summary() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_call("toolu_bad", "ApplyPatch", apply_patch_call_input());
        let _running = rx.try_recv().unwrap();
        sink.emit_tool_result(
            "toolu_bad",
            "ApplyPatch",
            true,
            "ApplyPatch failed (no files were changed): operation[0] (add): target already exists",
        );
        let AgentStreamEvent::ToolCall(data) = rx.try_recv().unwrap() else {
            panic!("expected ToolCall");
        };
        assert_eq!(data.status, ToolCallStatus::Error);
        let summary = data.file_changes.expect("failed result still carries file_changes");
        assert_eq!(summary.result, crate::protocol::events::FileChangeSummaryResult::Failed);
        assert_eq!(
            summary.files[0].status,
            crate::protocol::events::FileChangeEntryStatus::Failed
        );
        assert_eq!(summary.files[0].error.as_deref(), Some("target already exists"));
        assert_eq!(
            summary.files[1].status,
            crate::protocol::events::FileChangeEntryStatus::Skipped
        );
    }

    #[test]
    fn write_and_edit_results_attach_file_changes() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_call("toolu_w", "Write", r#"{"file_path":"src/new.rs","content":"a\nb\n"}"#);
        let _ = rx.try_recv().unwrap();
        sink.emit_tool_result("toolu_w", "Write", false, "Created src/new.rs (2 lines)");
        let AgentStreamEvent::ToolCall(write) = rx.try_recv().unwrap() else {
            panic!("expected Write ToolCall");
        };
        let summary = write.file_changes.expect("write summary");
        assert_eq!(summary.files[0].path, "src/new.rs");
        assert_eq!(summary.files[0].op, crate::protocol::events::FileChangeOp::Add);
        assert_eq!(summary.files[0].added, Some(2));

        sink.emit_tool_call(
            "toolu_e",
            "Edit",
            r#"{"file_path":"src/lib.rs","old_string":"a\nb","new_string":"a\nc\nd"}"#,
        );
        let _ = rx.try_recv().unwrap();
        sink.emit_tool_result("toolu_e", "Edit", false, "Edited src/lib.rs: replaced 1 occurrence(s)");
        let AgentStreamEvent::ToolCall(edit) = rx.try_recv().unwrap() else {
            panic!("expected Edit ToolCall");
        };
        let summary = edit.file_changes.expect("edit summary");
        assert_eq!(summary.files[0].op, crate::protocol::events::FileChangeOp::Update);
        assert_eq!(summary.files[0].added, Some(2));
        assert_eq!(summary.files[0].removed, Some(1));
    }

    #[test]
    fn non_file_tool_result_omits_file_changes() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_call("toolu_read", "Read", r#"{"file_path":"src/a.rs"}"#);
        let _ = rx.try_recv().unwrap();
        sink.emit_tool_result("toolu_read", "Read", false, "file body");
        let AgentStreamEvent::ToolCall(data) = rx.try_recv().unwrap() else {
            panic!("expected ToolCall");
        };
        assert!(data.file_changes.is_none());
        let value = serde_json::to_value(&data).unwrap();
        assert!(value.get("file_changes").is_none(), "absent field is omitted: {value}");
    }

    #[test]
    fn stream_start_and_end_clear_pending_file_tool_inputs() {
        let (sink, mut rx) = make_sink();
        sink.emit_tool_call(
            "toolu_abandoned",
            "Write",
            r#"{"file_path":"src/old.rs","content":"x"}"#,
        );
        let _ = rx.try_recv().unwrap();
        sink.emit_stream_start("msg");
        let _ = rx.try_recv().unwrap();
        // A stale pending input from the previous turn must not leak into a
        // result that arrives after the boundary.
        sink.emit_tool_result("toolu_abandoned", "Write", false, "Created src/old.rs (1 lines)");
        let AgentStreamEvent::ToolCall(data) = rx.try_recv().unwrap() else {
            panic!("expected ToolCall");
        };
        assert!(data.file_changes.is_none(), "pending file inputs are per-turn");
    }

    #[test]
    fn subagent_step_events_are_forwarded_as_internal_events() {
        let (tx, mut rx) = broadcast::channel(8);
        let sink = BackendOutputSink::new(tx);
        sink.emit_subagent_step(&SubagentStepEvent {
            subagent_id: "sa_1".into(),
            run_seq: 2,
            step_index: 3,
            call_id: "call_3".into(),
            tool_name: "Read".into(),
            status: StepStatus::Running,
            elapsed_ms: None,
        });
        sink.emit_subagent_step(&SubagentStepEvent {
            subagent_id: "sa_1".into(),
            run_seq: 2,
            step_index: 3,
            call_id: "call_3".into(),
            tool_name: "Read".into(),
            status: StepStatus::Done,
            elapsed_ms: Some(45),
        });
        let events = drain_events(&mut rx);
        assert_eq!(events.len(), 2, "{events:?}");
        match &events[0] {
            AgentStreamEvent::SubagentStep(data) => {
                assert_eq!(data.subagent_id, "sa_1");
                assert_eq!(data.run_seq, 2);
                assert_eq!(data.step_index, 3);
                assert_eq!(data.call_id, "call_3");
                assert_eq!(data.tool_name, "Read");
                assert_eq!(data.status, SubagentStepStatus::Running);
                assert_eq!(data.elapsed_ms, None);
            }
            other => panic!("expected SubagentStep, got {other:?}"),
        }
        match &events[1] {
            AgentStreamEvent::SubagentStep(data) => {
                assert_eq!(data.status, SubagentStepStatus::Done);
                assert_eq!(data.elapsed_ms, Some(45));
            }
            other => panic!("expected SubagentStep, got {other:?}"),
        }
    }

    // -- REQ-050: HookEvent structured logging ---------------------------------

    fn capture_logs(max_level: tracing::Level, f: impl FnOnce()) -> String {
        use std::io::Write;
        use tracing_subscriber::fmt;

        #[derive(Clone)]
        struct SharedBuf(Arc<Mutex<Vec<u8>>>);

        impl Write for SharedBuf {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let buffer = Arc::new(Mutex::new(Vec::<u8>::new()));
        let make_writer = {
            let buffer = Arc::clone(&buffer);
            move || SharedBuf(Arc::clone(&buffer))
        };
        // Keep a second thread-local dispatch registered so a concurrent
        // subscriber-less thread cannot cache `Interest::never` globally.
        let _second_dispatch = tracing::Dispatch::new(
            fmt::Subscriber::builder()
                .with_max_level(tracing::Level::TRACE)
                .with_writer(std::io::sink)
                .finish(),
        );
        let subscriber = fmt::Subscriber::builder()
            .with_max_level(max_level)
            .with_writer(make_writer)
            .with_ansi(false)
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            tracing::callsite::rebuild_interest_cache();
            f()
        });
        String::from_utf8(buffer.lock().unwrap().clone()).unwrap()
    }

    #[test]
    fn emit_hook_event_logs_metadata_for_info_and_warn_without_frames() {
        use aion_protocol::events::HookEventAction;

        let (sink, mut rx) = make_sink();
        let sink = sink.with_conversation_id("conv-hook-1");
        let info = HookEventInfo {
            event: "post_tool_use".into(),
            hook: "fmt-check".into(),
            action: HookEventAction::Ran,
            level: HookEventLevel::Info,
            tool: Some("Bash".into()),
        };
        let warn_event = HookEventInfo {
            event: "turn_end".into(),
            hook: "notify".into(),
            action: HookEventAction::TimedOut,
            level: HookEventLevel::Warn,
            tool: None,
        };
        let captured = capture_logs(tracing::Level::INFO, || {
            sink.emit_hook_event(&info);
            sink.emit_hook_event(&warn_event);
        });

        assert!(
            rx.try_recv().is_err(),
            "hook events are log-only: no AgentStreamEvent frame may be emitted"
        );
        assert!(captured.contains("aionrs hook invocation"), "{captured}");
        assert!(captured.contains("conversation_id=conv-hook-1"), "{captured}");
        assert!(captured.contains("event=post_tool_use"), "{captured}");
        assert!(captured.contains("hook=fmt-check"), "{captured}");
        assert!(captured.contains("action=ran"), "{captured}");
        assert!(captured.contains("level=info"), "{captured}");
        assert!(captured.contains("tool=Bash"), "{captured}");
        assert!(captured.contains("WARN"), "warn-level event uses warn: {captured}");
        assert!(captured.contains("event=turn_end"), "{captured}");
        assert!(captured.contains("hook=notify"), "{captured}");
        assert!(captured.contains("action=timed_out"), "{captured}");
        assert!(captured.contains("level=warn"), "{captured}");
    }

    #[test]
    fn emit_hook_event_without_conversation_id_still_logs() {
        let (sink, mut rx) = make_sink();
        let info = HookEventInfo {
            event: "session_end".into(),
            hook: "audit".into(),
            action: aion_protocol::events::HookEventAction::Ran,
            level: HookEventLevel::Info,
            tool: None,
        };
        let captured = capture_logs(tracing::Level::INFO, || sink.emit_hook_event(&info));
        assert!(captured.contains("event=session_end"), "{captured}");
        assert!(captured.contains("hook=audit"), "{captured}");
        assert!(rx.try_recv().is_err());
    }
}
