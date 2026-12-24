//! Turn Activity folder (REQ-037, stage 1).
//!
//! `TurnActivityTracker` observes the same `AgentStreamEvent` stream that
//! `StreamRelay` consumes and folds it into a `TurnActivity` snapshot (header +
//! ordered blocks) for every backend. It never mutates relay state, message
//! rows, or channel delivery.
//!
//! Stage 1 derives everything from existing events: it does not consume
//! `tool_use_summary` / `thinking_summary_delta` / `tool_progress` (P5-798
//! captured 0 occurrences from Claude CLI 2.1.347).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use aionui_ai_agent::AgentStreamEvent;
use aionui_ai_agent::protocol::events::tool_call::{
    BackgroundTaskKind as SourceBgKind, ToolGroupEntryProgress, ToolProgress, WorkflowAgentProgress,
    WorkflowPhaseProgress,
};
use aionui_ai_agent::protocol::events::{
    AcpPermissionEventData, AcpToolCallEventData, AcpToolCallStatus, AgentStatusEventData, ErrorEventData,
    PlanEventData, SubagentStepEventData, SubagentStepStatus, ThinkingEventData, TipType, TipsEventData,
    ToolCallEventData, ToolCallStatus, ToolGroupEntry, ToolGroupStatus, ToolStepKind as SourceStepKind,
    ToolStepLabel as SourceLabel, WorkflowProgressData,
};
use aionui_api_types::{
    ActivityDetailRef, ActivityProgress, ActivityToolProgress, BackgroundTaskKind, HeaderTitleKind,
    TURN_ACTIVITY_SCHEMA_VERSION, TitleSource, ToolGroupKind, ToolStepKind, TurnActivity, TurnActivityBlock,
    TurnActivityBlockKind, TurnActivityBlockStatus, TurnActivityCounts, TurnActivityHeader, TurnActivityStatus,
    TurnActivitySubagent, TurnActivityToolLabel, WorkflowAgentProgress as WireAgent,
    WorkflowPhaseProgress as WirePhase, WorkflowToolSummary as WireSummary,
};
use tracing::warn;

/// Throttle window for content-only updates (running snapshots).
pub const TURN_ACTIVITY_THROTTLE_MS: i64 = 250;
pub const MAX_HEADER_TITLE_TEXT: usize = 200;
pub const MAX_TEXT_NOTE: usize = 512;
pub const MAX_ERROR_TEXT: usize = 1024;
pub const MAX_DESCRIPTION: usize = 256;
/// BUG-210: defensive cap on the terminal note mirrored into the V2 background
/// task progress ("exit 0", "exit code 2", "failed", "killed" are all short).
pub const MAX_BG_NOTE_CHARS: usize = 40;
/// P5-1458 A1: two running tools belong to the same parallel batch only when
/// their start times are within this window (measured from the group start for
/// joins). A long-running member can keep a group open, but later serial tools
/// fall outside the window and stay top-level instead of being swallowed.
pub const PARALLEL_JOIN_WINDOW_MS: i64 = 2_000;

/// P5-1458 A2: background-task tool-call shells never seed, join, or stay in a
/// parallel group; the task is represented by its own `bg:` block.
fn is_background_task_shell(block: &TurnActivityBlock) -> bool {
    matches!(
        &block.progress,
        Some(ActivityProgress::Tool(ActivityToolProgress::BackgroundTask { .. }))
    )
}

/// Leading `[subagent <name>]` label aionrs puts on a sub-agent tool's
/// description. Returns the bracketed label only (including both brackets);
/// malformed or empty-name prefixes return `None` so callers fall back to the
/// existing title.
fn subagent_label(description: &str) -> Option<&str> {
    const PREFIX: &str = "[subagent ";
    let rest = description.strip_prefix(PREFIX)?;
    let end = rest.find(']')?;
    if rest[..end].trim().is_empty() {
        return None;
    }
    Some(&description[..PREFIX.len() + end + 1])
}
/// Hard cap on internal activity blocks. Top-level blocks and `tool_group` /
/// workflow children share the same ordered block list, so both count.
///
/// BUG-163 raised this from 200: a 200-internal-block turn serialized to only
/// ~66 KiB, and 148 top-level blocks (21 of them group containers) plus 52
/// children already tripped the old cap. The 256 KiB JSON byte budget
/// (`MAX_ACTIVITY_JSON_BYTES`) remains the effective guard for detailed blocks
/// (~330 B/block measured ⇒ ~790 blocks); 2000 leaves headroom for long turns
/// after detail stripping (~120 B/block ⇒ ~2180 blocks fit) and still bounds
/// pathological tiny-block turns.
pub const MAX_BLOCKS: usize = 2000;
/// REQ-049 2b: defensive per-sub-agent cap on `substep:` child blocks (aionrs
/// emits at most 30 step events per sub-agent; extras only grow `steps_total`).
pub const MAX_SUBAGENT_STEP_CHILDREN: usize = 30;
/// Final payload safety budget (WS frame / DB TEXT / snapshot history). When
/// exceeded, details are cleared oldest-first and, only if still needed, the
/// oldest top-level blocks / children are dropped; `truncated` becomes true.
pub const MAX_ACTIVITY_JSON_BYTES: usize = 256 * 1024;

/// Injectable clock so throttle/revision tests can run deterministically.
pub trait ActivityClock: Send + Sync {
    fn now_ms(&self) -> i64;
}

#[derive(Debug, Default)]
pub struct SystemActivityClock;

impl ActivityClock for SystemActivityClock {
    fn now_ms(&self) -> i64 {
        aionui_common::now_ms()
    }
}

#[derive(Debug, Clone)]
pub struct TurnActivitySeed {
    pub conversation_id: String,
    pub turn_id: String,
    pub assistant_msg_id: Option<String>,
    pub started_at_ms: Option<i64>,
    pub hidden: bool,
}

struct BlockState {
    block: TurnActivityBlock,
    /// Text-note content (capped) or thinking prefix for first-line derivation.
    buffer: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TitleKey {
    kind: HeaderTitleKind,
    source: TitleSource,
    text: Option<String>,
    label: Option<TurnActivityToolLabel>,
    raw_name: Option<String>,
}

pub struct TurnActivityTracker {
    conversation_id: String,
    turn_id: String,
    assistant_msg_id: Option<String>,
    started_at_ms: Option<i64>,
    ended_at_ms: Option<i64>,
    status: TurnActivityStatus,
    hidden: bool,
    clock: Arc<dyn ActivityClock>,
    throttle_ms: i64,
    revision: u64,
    title_rev: u64,
    last_title_key: Option<TitleKey>,
    blocks: Vec<BlockState>,
    max_blocks: usize,
    next_seq: u64,
    think_segments: u32,
    text_segments: u32,
    parallel_rounds: u32,
    pending_permissions: Vec<String>,
    /// REQ-049 2b: sub-agent steps that arrived before their parent card
    /// (`subagent_id`) was created, keyed by `subagent_id` (bounded).
    pending_subagent_steps: HashMap<String, Vec<SubagentStepEventData>>,
    truncated: bool,
    /// Blocks rejected by `push_block` after `max_blocks` was reached.
    dropped_blocks: u64,
    block_limit_logged: bool,
    byte_trim_logged: bool,
    dirty: bool,
    pending_until_ms: Option<i64>,
    last_emit_ms: Option<i64>,
    last_emitted: Option<TurnActivity>,
}

impl TurnActivityTracker {
    pub fn new(seed: TurnActivitySeed) -> Self {
        let clock: Arc<dyn ActivityClock> = Arc::new(SystemActivityClock);
        Self {
            conversation_id: seed.conversation_id,
            turn_id: seed.turn_id,
            assistant_msg_id: seed.assistant_msg_id,
            started_at_ms: seed.started_at_ms,
            ended_at_ms: None,
            status: TurnActivityStatus::Running,
            hidden: seed.hidden,
            clock,
            throttle_ms: TURN_ACTIVITY_THROTTLE_MS,
            revision: 0,
            title_rev: 0,
            last_title_key: None,
            blocks: Vec::new(),
            max_blocks: MAX_BLOCKS,
            next_seq: 1,
            think_segments: 0,
            text_segments: 0,
            parallel_rounds: 0,
            pending_permissions: Vec::new(),
            pending_subagent_steps: HashMap::new(),
            truncated: false,
            dropped_blocks: 0,
            block_limit_logged: false,
            byte_trim_logged: false,
            dirty: false,
            pending_until_ms: None,
            last_emit_ms: None,
            last_emitted: None,
        }
    }

    pub fn with_clock(mut self, clock: Arc<dyn ActivityClock>) -> Self {
        self.clock = clock;
        self
    }

    pub fn with_throttle_ms(mut self, ms: i64) -> Self {
        self.throttle_ms = ms;
        self
    }

    /// Override the internal block cap (tests use a low threshold to exercise
    /// truncation without building thousands of events).
    pub fn with_max_blocks(mut self, max_blocks: usize) -> Self {
        self.max_blocks = max_blocks.max(1);
        self
    }

    /// Continue revision numbering from a previous attempt of the same turn.
    pub fn with_revision_base(mut self, base: u64) -> Self {
        self.revision = base;
        self
    }

    pub fn set_hidden(&mut self, hidden: bool) {
        self.hidden = hidden;
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Current clock time (same clock used for deadlines).
    pub fn now_ms(&self) -> i64 {
        self.clock.now_ms()
    }

    /// When the next throttled snapshot is due, if any.
    pub fn next_deadline_ms(&self) -> Option<i64> {
        self.pending_until_ms
    }

    /// Fold one stream event bound to a relay-minted segment message id
    /// (thinking segments use the persisted row id for `detail_ref`/block id).
    pub fn observe_with_segment(&mut self, event: &AgentStreamEvent, segment_id: Option<&str>) {
        if let AgentStreamEvent::Thinking(data) = event {
            let now = self.clock.now_ms();
            if !self.is_terminal() {
                self.on_thinking(data, now, segment_id);
            }
            self.dirty = true;
        } else {
            self.observe(event);
        }
    }

    /// Fold one stream event into the activity state.
    pub fn observe(&mut self, event: &AgentStreamEvent) {
        let now = self.clock.now_ms();
        if !self.is_terminal() {
            match event {
                AgentStreamEvent::Start(_) => {}
                AgentStreamEvent::Thinking(data) => self.on_thinking(data, now, None),
                AgentStreamEvent::Text(data) => self.on_text(data, now),
                AgentStreamEvent::ToolCall(data) => self.on_tool_call(data, now),
                AgentStreamEvent::AcpToolCall(data) => self.on_acp_tool_call(data, now),
                AgentStreamEvent::ToolGroup(entries) => self.on_tool_group(entries, now),
                AgentStreamEvent::WorkflowProgress(data) => self.on_workflow_progress(data, now),
                AgentStreamEvent::SubagentStep(data) => self.on_subagent_step(data, now),
                AgentStreamEvent::Plan(data) => self.on_plan(data, now),
                AgentStreamEvent::Permission(value) => self.on_permission_value(value, now),
                AgentStreamEvent::AcpPermission(data) => self.on_acp_permission(data, now),
                AgentStreamEvent::Ask(value) => self.on_ask(value, now),
                AgentStreamEvent::PlanApproval(value) => self.on_plan_approval(value, now),
                AgentStreamEvent::Elicitation(value) => self.on_elicitation(value, now),
                AgentStreamEvent::AgentStatus(data) => self.on_agent_status(data, now),
                AgentStreamEvent::Tips(data) => self.on_tips(data, now),
                AgentStreamEvent::Error(data) => self.on_error(data, now),
                AgentStreamEvent::Finish(_) => self.finish(TurnActivityStatus::Done),
                AgentStreamEvent::SegmentBreak => {
                    self.close_thinking(TurnActivityBlockStatus::Done, now);
                    self.close_text_note(TurnActivityBlockStatus::Done, now);
                }
                _ => {}
            }
        } else if let AgentStreamEvent::Error(data) = event
            && !self.has_error_block()
        {
            self.on_error(data, now);
        }
        self.dirty = true;
    }

    /// Explicit permission resolution (confirm-path hook).
    ///
    /// Terminal/duplicate guard (REQ-037 P5-813 low item): a late decision after
    /// the turn reached a terminal state is ignored (never flips the final
    /// block/counts or bumps revision); a duplicate decision for an already
    /// resolved block is a no-op (allow then deny cannot flip the outcome).
    pub fn resolve_permission(&mut self, request_id: &str, allowed: bool) {
        if self.is_terminal() {
            return;
        }
        let now = self.clock.now_ms();
        let id = format!("perm:{request_id}");
        let Some(state) = self.blocks.iter_mut().find(|b| b.block.id == id) else {
            self.pending_permissions.retain(|p| p != request_id);
            if self.pending_permissions.is_empty() && self.status == TurnActivityStatus::Blocked {
                self.status = TurnActivityStatus::Running;
                self.dirty = true;
            }
            return;
        };
        if !matches!(
            state.block.status,
            TurnActivityBlockStatus::Blocked | TurnActivityBlockStatus::Pending
        ) {
            return;
        }
        state.block.status = if allowed {
            TurnActivityBlockStatus::Done
        } else {
            TurnActivityBlockStatus::Denied
        };
        state.block.ended_at_ms = Some(now);
        self.pending_permissions.retain(|p| p != request_id);
        if self.pending_permissions.is_empty() && self.status == TurnActivityStatus::Blocked {
            self.status = TurnActivityStatus::Running;
        }
        self.dirty = true;
    }

    /// A pending permission was cancelled/retracted without a user allow/deny
    /// choice (`ResolutionDecision::Unknown`). Closes the block as `Stopped`
    /// (never fabricating `Done`/`Denied`) and mirrors `resolve_permission`'s
    /// terminal/duplicate guards and pending-state restoration so a cancelled
    /// approval cannot linger as `Blocked` in the activity summary.
    pub fn cancel_permission(&mut self, request_id: &str) {
        if self.is_terminal() {
            return;
        }
        let now = self.clock.now_ms();
        let id = format!("perm:{request_id}");
        let Some(state) = self.blocks.iter_mut().find(|b| b.block.id == id) else {
            self.pending_permissions.retain(|p| p != request_id);
            if self.pending_permissions.is_empty() && self.status == TurnActivityStatus::Blocked {
                self.status = TurnActivityStatus::Running;
                self.dirty = true;
            }
            return;
        };
        if !matches!(
            state.block.status,
            TurnActivityBlockStatus::Blocked | TurnActivityBlockStatus::Pending
        ) {
            return;
        }
        state.block.status = TurnActivityBlockStatus::Stopped;
        state.block.ended_at_ms = Some(now);
        self.pending_permissions.retain(|p| p != request_id);
        if self.pending_permissions.is_empty() && self.status == TurnActivityStatus::Blocked {
            self.status = TurnActivityStatus::Running;
        }
        self.dirty = true;
    }

    /// Terminal transition driven by the relay (e.g. channel closed → stopped).
    pub fn finish(&mut self, status: TurnActivityStatus) {
        if self.is_terminal() {
            return;
        }
        let now = self.clock.now_ms();
        self.status = status;
        self.ended_at_ms = Some(now);
        let block_status = if status == TurnActivityStatus::Done {
            TurnActivityBlockStatus::Done
        } else {
            TurnActivityBlockStatus::Stopped
        };
        self.close_thinking(block_status, now);
        self.close_text_note(block_status, now);
        self.close_open_tool_calls(block_status, now);
        // Permission blocks are resolved by explicit decision events
        // (`resolve_permission` allow/deny, `cancel_permission` for cancelled /
        // retracted Unknown). A finished turn never fabricates Done for an
        // unresolved block; only an explicit Denied terminal updates pending
        // blocks directly.
        let pending: Vec<String> = self.pending_permissions.drain(..).collect();
        if status == TurnActivityStatus::Denied {
            for entry in pending {
                let target = format!("perm:{entry}");
                if let Some(state) = self.blocks.iter_mut().find(|b| b.block.id == target) {
                    state.block.status = TurnActivityBlockStatus::Denied;
                    state.block.ended_at_ms = Some(now);
                }
            }
        }
        // P5-818 B1: a Stopped turn must not keep any running/pending/blocked
        // block (incl. unresolved permission or workflow containers) — this
        // matches crash-recovery normalization so live and recovered snapshots
        // are identical.
        if status == TurnActivityStatus::Stopped {
            for state in &mut self.blocks {
                if matches!(
                    state.block.status,
                    TurnActivityBlockStatus::Pending
                        | TurnActivityBlockStatus::Running
                        | TurnActivityBlockStatus::Blocked
                ) {
                    state.block.status = TurnActivityBlockStatus::Stopped;
                    if state.block.ended_at_ms.is_none() {
                        state.block.ended_at_ms = Some(now);
                    }
                }
            }
        }
        self.pending_subagent_steps.clear();
        if self.dropped_blocks > 0 {
            let (top_level_blocks, child_blocks) = self.block_counts();
            warn!(
                conversation_id = %self.conversation_id,
                turn_id = %self.turn_id,
                max_blocks = self.max_blocks,
                retained_blocks = self.blocks.len(),
                retained_top_level_blocks = top_level_blocks,
                retained_child_blocks = child_blocks,
                dropped_blocks = self.dropped_blocks,
                reason = "block_limit",
                "turn activity finished after block-limit truncation"
            );
        }
        self.dirty = true;
    }

    /// Poll for a due snapshot. Returns `None` when nothing changed or the
    /// change is still inside the 250ms throttle window.
    pub fn poll(&mut self) -> Option<TurnActivity> {
        if self.hidden {
            self.dirty = false;
            self.pending_until_ms = None;
            return None;
        }
        if !self.dirty && self.pending_until_ms.is_none() {
            return None;
        }
        let now = self.clock.now_ms();
        let candidate = self.synthesize();
        let Some(previous) = self.last_emitted.clone() else {
            return Some(self.emit(candidate, now));
        };
        let mut previous_zero = previous;
        // Compare content ignoring the revision counter: `synthesize()` stamps
        // the last emitted revision, so align the previous snapshot to it.
        previous_zero.revision = candidate.revision;
        if candidate == previous_zero {
            self.dirty = false;
            self.pending_until_ms = None;
            return None;
        }
        if is_structural_change(&previous_zero, &candidate) {
            return Some(self.emit(candidate, now));
        }
        let due = self
            .last_emit_ms
            .is_none_or(|last| now.saturating_sub(last) >= self.throttle_ms);
        if due {
            return Some(self.emit(candidate, now));
        }
        self.pending_until_ms = self.last_emit_ms.map(|last| last.saturating_add(self.throttle_ms));
        None
    }

    /// Current snapshot without emitting (revision = last emitted revision).
    pub fn snapshot(&mut self) -> TurnActivity {
        self.synthesize()
    }

    fn emit(&mut self, mut snapshot: TurnActivity, now: i64) -> TurnActivity {
        self.revision = self.revision.saturating_add(1);
        snapshot.revision = self.revision;
        self.last_emitted = Some(snapshot.clone());
        self.last_emit_ms = Some(now);
        self.dirty = false;
        self.pending_until_ms = None;
        snapshot
    }

    fn is_terminal(&self) -> bool {
        self.status != TurnActivityStatus::Running && self.status != TurnActivityStatus::Blocked
    }

    fn has_error_block(&self) -> bool {
        self.blocks.iter().any(|b| b.block.kind == TurnActivityBlockKind::Error)
    }

    // ── Event handlers ───────────────────────────────────────────────

    fn on_thinking(&mut self, data: &ThinkingEventData, now: i64, segment_id: Option<&str>) {
        if data.status.as_deref() == Some("done") {
            self.close_thinking(TurnActivityBlockStatus::Done, now);
            return;
        }
        if data.content.is_empty() && data.subject.is_none() {
            return;
        }
        self.close_text_note(TurnActivityBlockStatus::Done, now);

        let existing = self.blocks.iter().position(|b| {
            b.block.kind == TurnActivityBlockKind::Thinking && b.block.status == TurnActivityBlockStatus::Running
        });
        let index = if let Some(index) = existing {
            if let Some(seg) = segment_id
                && self.blocks[index]
                    .block
                    .detail_ref
                    .as_ref()
                    .and_then(|r| r.message_id.as_ref())
                    .is_none()
            {
                self.blocks[index].block.detail_ref = Some(ActivityDetailRef {
                    message_id: Some(seg.to_owned()),
                    call_id: None,
                    source: Some("thinking".into()),
                });
            }
            index
        } else {
            self.think_segments += 1;
            let id = match segment_id {
                Some(seg) => format!("think:{seg}"),
                None => format!("think:{}", self.think_segments),
            };
            let Some(index) = self.push_block(
                TurnActivityBlock {
                    id,
                    seq: 0,
                    kind: TurnActivityBlockKind::Thinking,
                    status: TurnActivityBlockStatus::Running,
                    started_at_ms: now,
                    ended_at_ms: None,
                    parent_id: None,
                    title_kind: Some(HeaderTitleKind::ThinkingText),
                    title_text: None,
                    label: None,
                    raw_name: None,
                    description: None,
                    detail_ref: Some(ActivityDetailRef {
                        message_id: segment_id.map(ToOwned::to_owned),
                        call_id: None,
                        source: Some("thinking".into()),
                    }),
                    progress: None,
                    group_kind: None,
                    subagent: None,
                    children: Vec::new(),
                },
                now,
            ) else {
                return;
            };
            index
        };
        let state = &mut self.blocks[index];
        if state.buffer.len() < 512 {
            state.buffer.push_str(&data.content);
        }
        let excerpt = thinking_excerpt(&state.buffer);
        if !excerpt.is_empty() {
            state.block.title_text = Some(excerpt);
        }
    }

    fn on_text(&mut self, data: &aionui_ai_agent::protocol::events::TextEventData, now: i64) {
        if data.content.is_empty() {
            return;
        }
        self.close_thinking(TurnActivityBlockStatus::Done, now);
        let existing = self.blocks.iter().position(|b| {
            b.block.kind == TurnActivityBlockKind::TextNote && b.block.status == TurnActivityBlockStatus::Running
        });
        let index = if let Some(index) = existing {
            index
        } else {
            let id = format!("text:{}", self.text_segments + 1);
            self.text_segments += 1;
            let Some(index) = self.push_block(
                TurnActivityBlock {
                    id,
                    seq: 0,
                    kind: TurnActivityBlockKind::TextNote,
                    status: TurnActivityBlockStatus::Running,
                    started_at_ms: now,
                    ended_at_ms: None,
                    parent_id: None,
                    title_kind: None,
                    title_text: None,
                    label: None,
                    raw_name: None,
                    description: None,
                    detail_ref: Some(ActivityDetailRef {
                        message_id: None,
                        call_id: None,
                        source: Some("text".into()),
                    }),
                    progress: None,
                    group_kind: None,
                    subagent: None,
                    children: Vec::new(),
                },
                now,
            ) else {
                return;
            };
            index
        };
        let state = &mut self.blocks[index];
        if state.buffer.chars().count() < MAX_TEXT_NOTE {
            state.buffer.push_str(&data.content);
        }
    }

    fn on_tool_call(&mut self, data: &ToolCallEventData, now: i64) {
        self.close_thinking(TurnActivityBlockStatus::Done, now);
        self.close_text_note(TurnActivityBlockStatus::Done, now);

        if !data.call_id.trim().is_empty() {
            let status = map_tool_status(data.status);
            let label = data.label.as_ref().map(convert_label);
            let raw_name = (!data.name.trim().is_empty()).then(|| truncate_chars(data.name.trim(), 120));
            let description = data.description.as_deref().map(|d| truncate_chars(d, MAX_DESCRIPTION));
            let is_workflow = matches!(data.progress, Some(ToolProgress::Workflow { .. }));
            if is_workflow {
                self.upsert_workflow_group(data, status, now);
            } else if let Some(existing) = self.find_block_index(&data.call_id) {
                let block = &mut self.blocks[existing].block;
                block.status = status;
                if let Some(label) = label {
                    block.label = Some(label);
                }
                if let Some(raw_name) = raw_name {
                    block.raw_name = Some(raw_name);
                }
                if let Some(description) = description {
                    block.description = Some(description);
                }
                if status.is_terminal_status() && block.ended_at_ms.is_none() {
                    block.ended_at_ms = Some(now);
                }
            } else {
                let block = TurnActivityBlock {
                    id: data.call_id.clone(),
                    seq: 0,
                    kind: TurnActivityBlockKind::ToolCall,
                    status,
                    started_at_ms: now,
                    ended_at_ms: status.is_terminal_status().then_some(now),
                    parent_id: None,
                    title_kind: Some(HeaderTitleKind::ToolStep),
                    title_text: None,
                    label: label.clone(),
                    raw_name: raw_name.clone(),
                    description,
                    detail_ref: Some(ActivityDetailRef {
                        message_id: None,
                        call_id: Some(data.call_id.clone()),
                        source: Some("tool_call".into()),
                    }),
                    progress: data.progress.as_ref().map(convert_progress),
                    group_kind: None,
                    subagent: None,
                    children: Vec::new(),
                };
                if self.push_block(block, now).is_none() {
                    return;
                }
            }

            if status == TurnActivityBlockStatus::Running && !is_workflow {
                self.maybe_group_running_tool(&data.call_id, now);
            }
            if matches!(data.progress, Some(ToolProgress::BackgroundTask { .. })) {
                self.upsert_background_task(data, status, now);
            }
            if is_workflow {
                self.sync_workflow_children(&data.call_id, data.progress.as_ref(), now);
            }
            self.refresh_groups(now);
        }
    }

    fn on_acp_tool_call(&mut self, data: &AcpToolCallEventData, now: i64) {
        self.close_thinking(TurnActivityBlockStatus::Done, now);
        self.close_text_note(TurnActivityBlockStatus::Done, now);
        let call_id = data.update.tool_call_id.clone();
        if call_id.trim().is_empty() {
            return;
        }
        let status = match data.update.status {
            Some(AcpToolCallStatus::Pending) | Some(AcpToolCallStatus::InProgress) => TurnActivityBlockStatus::Running,
            Some(AcpToolCallStatus::Completed) => TurnActivityBlockStatus::Done,
            Some(AcpToolCallStatus::Failed) => TurnActivityBlockStatus::Failed,
            None => self
                .find_block_index(&call_id)
                .map(|i| self.blocks[i].block.status)
                .unwrap_or(TurnActivityBlockStatus::Running),
        };
        let title = data
            .update
            .title
            .as_deref()
            .map(|t| truncate_chars(t.trim(), MAX_HEADER_TITLE_TEXT));
        if let Some(index) = self.find_block_index(&call_id) {
            let block = &mut self.blocks[index].block;
            block.status = status;
            if let Some(title) = title {
                block.title_text = Some(title);
            }
            if status.is_terminal_status() && block.ended_at_ms.is_none() {
                block.ended_at_ms = Some(now);
            }
        } else {
            let block = TurnActivityBlock {
                id: call_id.clone(),
                seq: 0,
                kind: TurnActivityBlockKind::ToolCall,
                status,
                started_at_ms: now,
                ended_at_ms: status.is_terminal_status().then_some(now),
                parent_id: None,
                title_kind: Some(HeaderTitleKind::ToolStep),
                title_text: title,
                label: None,
                raw_name: None,
                description: None,
                detail_ref: Some(ActivityDetailRef {
                    message_id: None,
                    call_id: Some(call_id.clone()),
                    source: Some("acp_tool_call".into()),
                }),
                progress: None,
                group_kind: None,
                subagent: None,
                children: Vec::new(),
            };
            if self.push_block(block, now).is_none() {
                return;
            }
        }
        if status == TurnActivityBlockStatus::Running {
            self.maybe_group_running_tool(&call_id, now);
        }
        self.refresh_groups(now);
    }

    fn on_tool_group(&mut self, entries: &[ToolGroupEntry], now: i64) {
        if entries.is_empty() {
            return;
        }
        self.close_thinking(TurnActivityBlockStatus::Done, now);
        self.close_text_note(TurnActivityBlockStatus::Done, now);

        // A standalone ToolGroup event carries a workflow roster when one of
        // its entries already belongs to a running workflow group.
        let workflow_group = self.blocks.iter().find_map(|b| {
            (b.block.kind == TurnActivityBlockKind::ToolGroup
                && b.block.group_kind == Some(ToolGroupKind::Workflow)
                && entries.iter().any(|entry| entry.call_id == b.block.id))
            .then(|| b.block.id.clone())
        });
        let group_id = if let Some(id) = workflow_group {
            Some(id)
        } else {
            // P5-1458 A2: background-task shells never enter a parallel group;
            // skip group creation when every entry is such a shell.
            let attachable = entries.iter().any(|entry| {
                self.find_block_index(&entry.call_id)
                    .is_none_or(|index| !is_background_task_shell(&self.blocks[index].block))
            });
            attachable.then(|| self.ensure_parallel_group_for_entries(entries, now))
        };
        for entry in entries {
            let status = map_tool_group_status(entry.status);
            let description = entry.description.as_deref().map(|d| truncate_chars(d, MAX_DESCRIPTION));
            if let Some(index) = self.find_block_index(&entry.call_id) {
                let block = &mut self.blocks[index].block;
                block.status = status;
                if block.parent_id.is_none()
                    && !is_background_task_shell(block)
                    && let Some(group_id) = group_id.as_ref()
                {
                    block.parent_id = Some(group_id.clone());
                }
                if let Some(description) = description {
                    block.description = Some(description);
                }
                if entry.name.trim() != "" {
                    block.raw_name = Some(truncate_chars(entry.name.trim(), 120));
                }
                if status.is_terminal_status() && block.ended_at_ms.is_none() {
                    block.ended_at_ms = Some(now);
                }
            } else {
                let block = TurnActivityBlock {
                    id: entry.call_id.clone(),
                    seq: 0,
                    kind: TurnActivityBlockKind::ToolCall,
                    status,
                    started_at_ms: now,
                    ended_at_ms: status.is_terminal_status().then_some(now),
                    parent_id: group_id.clone(),
                    title_kind: Some(HeaderTitleKind::ToolStep),
                    title_text: None,
                    label: None,
                    raw_name: (!entry.name.trim().is_empty()).then(|| truncate_chars(entry.name.trim(), 120)),
                    description,
                    detail_ref: Some(ActivityDetailRef {
                        message_id: None,
                        call_id: Some(entry.call_id.clone()),
                        source: Some("tool_group".into()),
                    }),
                    progress: None,
                    group_kind: None,
                    subagent: None,
                    children: Vec::new(),
                };
                if self.push_block(block, now).is_none() {
                    continue;
                }
            }
        }
        self.refresh_groups(now);
    }

    fn on_workflow_progress(&mut self, data: &WorkflowProgressData, now: i64) {
        let call_id = data.card.call_id.clone();
        let status = map_tool_status(data.card.status);
        if data.settle_only && self.find_block_index(&call_id).is_none() {
            return;
        }
        self.upsert_workflow_group(&data.card, status, now);
        self.sync_workflow_children(&call_id, data.card.progress.as_ref(), now);
        for (index, entry) in data.agents.iter().enumerate() {
            let child_id = format!("subagent:{}:{}", call_id, index);
            let child_status = map_tool_group_status(entry.status);
            let title = if entry.name.trim().is_empty() {
                None
            } else {
                Some(truncate_chars(entry.name.trim(), MAX_HEADER_TITLE_TEXT))
            };
            let description = entry.description.as_deref().map(|d| truncate_chars(d, MAX_DESCRIPTION));
            if let Some(existing) = self.find_block_index(&child_id) {
                let block = &mut self.blocks[existing].block;
                block.status = child_status;
                if let Some(title) = title {
                    block.title_text = Some(title);
                }
                if let Some(description) = description {
                    block.description = Some(description);
                }
                if child_status.is_terminal_status() && block.ended_at_ms.is_none() {
                    block.ended_at_ms = Some(now);
                }
            } else if let Some(entry_progress) = entry.progress.as_ref() {
                let block = make_subagent_block(&child_id, &call_id, entry_progress, child_status, now);
                if self.push_block(block, now).is_none() {
                    break;
                }
            } else {
                let block = TurnActivityBlock {
                    id: child_id,
                    seq: 0,
                    kind: TurnActivityBlockKind::Subagent,
                    status: child_status,
                    started_at_ms: now,
                    ended_at_ms: child_status.is_terminal_status().then_some(now),
                    parent_id: Some(call_id.clone()),
                    title_kind: None,
                    title_text: title,
                    label: None,
                    raw_name: None,
                    description,
                    detail_ref: Some(ActivityDetailRef {
                        message_id: None,
                        call_id: Some(call_id.clone()),
                        source: Some("workflow".into()),
                    }),
                    progress: None,
                    group_kind: None,
                    subagent: None,
                    children: Vec::new(),
                };
                if self.push_block(block, now).is_none() {
                    break;
                }
            }
        }
        self.refresh_groups(now);
    }

    /// REQ-049 2b: fold one sub-agent tool-call step into the parent
    /// sub-agent card's children (`substep:{subagent_id}:{step_index}`).
    ///
    /// Out-of-order steps (before the parent lifecycle card exists) are
    /// buffered per `subagent_id` (bounded to
    /// [`MAX_SUBAGENT_STEP_CHILDREN`]) and replayed when
    /// `upsert_workflow_group` creates the parent. A late step for an
    /// already-terminal parent only updates an existing child block; it never
    /// appends a new child after the parent closed.
    fn on_subagent_step(&mut self, data: &SubagentStepEventData, now: i64) {
        if self.find_block_index(&data.subagent_id).is_none() {
            let pending = self.pending_subagent_steps.entry(data.subagent_id.clone()).or_default();
            if let Some(existing) = pending
                .iter_mut()
                .find(|step| step.step_index == data.step_index && step.call_id == data.call_id)
            {
                *existing = data.clone();
            } else if pending.len() < MAX_SUBAGENT_STEP_CHILDREN {
                pending.push(data.clone());
            }
            return;
        }
        self.apply_subagent_step(data, now);
    }

    fn flush_pending_subagent_steps(&mut self, subagent_id: &str, now: i64) {
        let Some(steps) = self.pending_subagent_steps.remove(subagent_id) else {
            return;
        };
        for step in steps {
            self.apply_subagent_step(&step, now);
        }
    }

    fn apply_subagent_step(&mut self, data: &SubagentStepEventData, now: i64) {
        let status = map_subagent_step_status(data.status);
        let child_id = format!("substep:{}:{}", data.subagent_id, data.step_index);
        let raw_name = (!data.tool_name.trim().is_empty()).then(|| truncate_chars(data.tool_name.trim(), 120));
        if let Some(index) = self.find_block_index(&child_id) {
            let block = &mut self.blocks[index].block;
            block.status = status;
            if let Some(name) = raw_name {
                block.raw_name = Some(name);
            }
            if let Some(elapsed_ms) = data.elapsed_ms {
                block.ended_at_ms = Some(block.started_at_ms.saturating_add(elapsed_ms as i64));
            }
            if status.is_terminal_status() && block.ended_at_ms.is_none() {
                block.ended_at_ms = Some(now);
            }
            return;
        }
        let Some(parent_index) = self.find_block_index(&data.subagent_id) else {
            return;
        };
        if self.blocks[parent_index].block.status.is_terminal_status() {
            return;
        }
        if self.substep_child_count(&data.subagent_id) >= MAX_SUBAGENT_STEP_CHILDREN {
            return;
        }
        let (started_at_ms, ended_at_ms) = if status.is_terminal_status() {
            match data.elapsed_ms {
                Some(elapsed_ms) => (now.saturating_sub(elapsed_ms as i64), Some(now)),
                None => (now, Some(now)),
            }
        } else {
            (now, None)
        };
        let block = TurnActivityBlock {
            id: child_id,
            seq: 0,
            kind: TurnActivityBlockKind::ToolCall,
            status,
            started_at_ms,
            ended_at_ms,
            parent_id: Some(data.subagent_id.clone()),
            title_kind: None,
            title_text: None,
            label: None,
            raw_name,
            description: None,
            detail_ref: None,
            progress: None,
            group_kind: None,
            subagent: None,
            children: Vec::new(),
        };
        let _ = self.push_block(block, now);
    }

    fn substep_child_count(&self, subagent_id: &str) -> usize {
        self.blocks
            .iter()
            .filter(|state| {
                state.block.parent_id.as_deref() == Some(subagent_id) && state.block.id.starts_with("substep:")
            })
            .count()
    }

    fn on_plan(&mut self, data: &PlanEventData, now: i64) {
        let msg_id = self.assistant_msg_id.clone().unwrap_or_else(|| "turn".into());
        let id = format!("plan:{msg_id}");
        let description = Some(plan_description(&data.entries));
        if let Some(index) = self.find_block_index(&id) {
            let block = &mut self.blocks[index].block;
            block.status = TurnActivityBlockStatus::Done;
            block.ended_at_ms = Some(now);
            block.description = description;
            return;
        }
        let block = TurnActivityBlock {
            id: id.clone(),
            seq: 0,
            kind: TurnActivityBlockKind::TaskPlan,
            status: TurnActivityBlockStatus::Done,
            started_at_ms: now,
            ended_at_ms: Some(now),
            parent_id: None,
            title_kind: Some(HeaderTitleKind::Plan),
            title_text: None,
            label: None,
            raw_name: None,
            description,
            detail_ref: Some(ActivityDetailRef {
                message_id: Some(id),
                call_id: None,
                source: Some("plan".into()),
            }),
            progress: None,
            group_kind: None,
            subagent: None,
            children: Vec::new(),
        };
        let _ = self.push_block(block, now);
    }

    fn on_permission_value(&mut self, value: &serde_json::Value, now: i64) {
        let request_id = value
            .get("request_id")
            .or_else(|| value.get("id"))
            .or_else(|| value.get("call_id"))
            .and_then(serde_json::Value::as_str)
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| format!("n{}", self.next_seq));
        let title = value
            .get("title")
            .and_then(serde_json::Value::as_str)
            .or_else(|| value.get("description").and_then(serde_json::Value::as_str))
            .map(|t| truncate_chars(t.trim(), MAX_HEADER_TITLE_TEXT));
        self.add_permission(&request_id, title, now);
    }

    fn on_acp_permission(&mut self, data: &AcpPermissionEventData, now: i64) {
        let (request_id, title) = match data {
            AcpPermissionEventData::Request(req) => (
                req.tool_call.tool_call_id.clone(),
                req.tool_call
                    .title
                    .as_deref()
                    .map(|t| truncate_chars(t.trim(), MAX_HEADER_TITLE_TEXT)),
            ),
            AcpPermissionEventData::Confirmation(conf) => {
                // Align the block id with the confirm() lookup key: Confirmation
                // carries both a random `id` and the tool `call_id`; the confirm
                // path keys on `call_id` (aionrs P5-813 low item), falling back
                // to `id` only when `call_id` is empty.
                let request_id = if conf.call_id.trim().is_empty() {
                    conf.id.clone()
                } else {
                    conf.call_id.clone()
                };
                // P5-1237 / P5-1236 P1-4a: aionrs prefixes a sub-agent tool's
                // description with `[subagent <name>] `, but Confirmation.title
                // stays the plain `{category} wants to use: {tool}`. Splice the
                // label back into the activity block title (display only).
                let text = match (subagent_label(&conf.description), conf.title.as_deref()) {
                    (Some(label), Some(title)) => format!("{label} {title}"),
                    _ => conf.title.as_deref().unwrap_or(conf.description.as_str()).to_owned(),
                };
                let title = Some(truncate_chars(text.trim(), MAX_HEADER_TITLE_TEXT));
                (request_id, title)
            }
        };
        self.add_permission(&request_id, title, now);
    }

    fn on_ask(&mut self, value: &serde_json::Value, now: i64) {
        let request_id = value
            .get("request_id")
            .or_else(|| value.get("id"))
            .and_then(serde_json::Value::as_str)
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| format!("n{}", self.next_seq));
        let title = value
            .get("questions")
            .and_then(serde_json::Value::as_array)
            .and_then(|items| items.first())
            .and_then(|q| q.get("question"))
            .and_then(serde_json::Value::as_str)
            .map(|t| truncate_chars(t.trim(), MAX_HEADER_TITLE_TEXT));
        self.add_permission(&request_id, title, now);
    }

    /// REQ-048: a submitted plan is a blocking permission-style block keyed by
    /// the same `perm:{request_id}` id so `PlanApprovalResolved` resolves it.
    fn on_plan_approval(&mut self, value: &serde_json::Value, now: i64) {
        let request_id = value
            .get("request_id")
            .or_else(|| value.get("id"))
            .and_then(serde_json::Value::as_str)
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| format!("n{}", self.next_seq));
        let title = value
            .get("plan")
            .and_then(serde_json::Value::as_str)
            .and_then(|plan| plan.lines().map(str::trim).find(|line| !line.is_empty()))
            .map(|line| truncate_chars(line, MAX_HEADER_TITLE_TEXT));
        self.add_permission(&request_id, title, now);
    }

    /// REQ-052 Phase B: an MCP elicitation request is a blocking
    /// permission-style block keyed by the same `perm:{request_id}` id so
    /// `ElicitationResolved` resolves it; the title takes the server message.
    fn on_elicitation(&mut self, value: &serde_json::Value, now: i64) {
        let request_id = value
            .get("request_id")
            .or_else(|| value.get("id"))
            .and_then(serde_json::Value::as_str)
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| format!("n{}", self.next_seq));
        let title = value
            .get("message")
            .and_then(serde_json::Value::as_str)
            .map(|message| truncate_chars(message.trim(), MAX_HEADER_TITLE_TEXT));
        self.add_permission(&request_id, title, now);
    }

    fn on_agent_status(&mut self, data: &AgentStatusEventData, now: i64) {
        let status = match data.status.as_str() {
            "error" | "failed" => TurnActivityBlockStatus::Failed,
            "completed" | "done" | "finished" | "idle" => TurnActivityBlockStatus::Done,
            "stopped" | "cancelled" | "canceled" => TurnActivityBlockStatus::Stopped,
            _ => TurnActivityBlockStatus::Running,
        };
        let id = format!("status:{}", self.next_seq);
        let _ = self.push_block(
            TurnActivityBlock {
                id,
                seq: 0,
                kind: TurnActivityBlockKind::Status,
                status,
                started_at_ms: now,
                ended_at_ms: status.is_terminal_status().then_some(now),
                parent_id: None,
                title_kind: None,
                title_text: data.agent_name.as_deref().map(|n| truncate_chars(n, MAX_DESCRIPTION)),
                label: None,
                raw_name: None,
                description: Some(truncate_chars(&data.status, MAX_DESCRIPTION)),
                detail_ref: Some(ActivityDetailRef {
                    message_id: None,
                    call_id: None,
                    source: Some("agent_status".into()),
                }),
                progress: None,
                group_kind: None,
                subagent: None,
                children: Vec::new(),
            },
            now,
        );
    }

    fn on_tips(&mut self, data: &TipsEventData, now: i64) {
        let status = match data.tip_type {
            TipType::Error => TurnActivityBlockStatus::Failed,
            TipType::Info | TipType::Success | TipType::Warning => TurnActivityBlockStatus::Done,
        };
        let id = format!("status:{}", self.next_seq);
        let _ = self.push_block(
            TurnActivityBlock {
                id,
                seq: 0,
                kind: TurnActivityBlockKind::Status,
                status,
                started_at_ms: now,
                ended_at_ms: Some(now),
                parent_id: None,
                title_kind: None,
                title_text: None,
                label: None,
                raw_name: None,
                description: Some(truncate_chars(data.content.trim(), MAX_DESCRIPTION)),
                detail_ref: Some(ActivityDetailRef {
                    message_id: None,
                    call_id: data.code.clone(),
                    source: Some("tips".into()),
                }),
                progress: None,
                group_kind: None,
                subagent: None,
                children: Vec::new(),
            },
            now,
        );
    }

    fn on_error(&mut self, data: &ErrorEventData, now: i64) {
        self.close_thinking(TurnActivityBlockStatus::Stopped, now);
        self.close_text_note(TurnActivityBlockStatus::Stopped, now);
        self.close_open_tool_calls(TurnActivityBlockStatus::Stopped, now);
        let id = format!("error:{}", self.next_seq);
        let _ = self.push_block(
            TurnActivityBlock {
                id,
                seq: 0,
                kind: TurnActivityBlockKind::Error,
                status: TurnActivityBlockStatus::Failed,
                started_at_ms: now,
                ended_at_ms: Some(now),
                parent_id: None,
                title_kind: None,
                title_text: None,
                label: None,
                raw_name: None,
                description: Some(truncate_chars(data.message.trim(), MAX_ERROR_TEXT)),
                detail_ref: Some(ActivityDetailRef {
                    message_id: None,
                    call_id: data.code.and_then(|code| {
                        serde_json::to_value(code)
                            .ok()
                            .and_then(|v| v.as_str().map(ToOwned::to_owned))
                    }),
                    source: Some("error".into()),
                }),
                progress: None,
                group_kind: None,
                subagent: None,
                children: Vec::new(),
            },
            now,
        );
        self.status = TurnActivityStatus::Failed;
        self.ended_at_ms = Some(now);
    }

    // ── Block helpers ────────────────────────────────────────────────

    fn add_permission(&mut self, request_id: &str, title: Option<String>, now: i64) {
        if !self.is_terminal() {
            self.status = TurnActivityStatus::Blocked;
        }
        if !self.pending_permissions.iter().any(|p| p == request_id) {
            self.pending_permissions.push(request_id.to_owned());
        }
        let id = format!("perm:{request_id}");
        if let Some(index) = self.find_block_index(&id) {
            let block = &mut self.blocks[index].block;
            if block.status == TurnActivityBlockStatus::Blocked {
                return;
            }
            block.status = TurnActivityBlockStatus::Blocked;
            block.ended_at_ms = None;
            if let Some(title) = title {
                block.title_text = Some(title);
            }
            return;
        }
        let _ = self.push_block(
            TurnActivityBlock {
                id,
                seq: 0,
                kind: TurnActivityBlockKind::Permission,
                status: TurnActivityBlockStatus::Blocked,
                started_at_ms: now,
                ended_at_ms: None,
                parent_id: None,
                title_kind: Some(HeaderTitleKind::WaitingApproval),
                title_text: title,
                label: None,
                raw_name: None,
                description: None,
                detail_ref: Some(ActivityDetailRef {
                    message_id: None,
                    call_id: Some(request_id.to_owned()),
                    source: Some("permission".into()),
                }),
                progress: None,
                group_kind: None,
                subagent: None,
                children: Vec::new(),
            },
            now,
        );
    }

    fn upsert_background_task(&mut self, data: &ToolCallEventData, status: TurnActivityBlockStatus, now: i64) {
        let Some(ToolProgress::BackgroundTask {
            task_kind,
            task_id,
            description,
            elapsed_ms,
            subagent,
            note,
        }) = &data.progress
        else {
            return;
        };
        let subagent = (*task_kind == SourceBgKind::Subagent)
            .then(|| subagent.clone())
            .flatten()
            .map(TurnActivitySubagent::normalized);
        let call_id = data.call_id.as_str();
        let description = description.as_deref();
        let elapsed_ms = *elapsed_ms;
        let id = format!("bg:{task_id}");
        let progress = ActivityProgress::Tool(ActivityToolProgress::BackgroundTask {
            task_kind: match task_kind {
                SourceBgKind::BgTask => BackgroundTaskKind::BgTask,
                SourceBgKind::Subagent => BackgroundTaskKind::Subagent,
            },
            task_id: task_id.clone(),
            description: description.map(|d| truncate_chars(d, MAX_DESCRIPTION)),
            elapsed_ms,
            note: note.as_deref().map(|n| truncate_chars(n, MAX_BG_NOTE_CHARS)),
        });
        if let Some(index) = self.find_block_index(&id) {
            let block = &mut self.blocks[index].block;
            block.status = status;
            block.progress = Some(progress);
            if subagent.is_some() {
                block.subagent = subagent;
            }
            if status.is_terminal_status() && block.ended_at_ms.is_none() {
                block.ended_at_ms = Some(now);
            }
            return;
        }
        let _ = self.push_block(
            TurnActivityBlock {
                id,
                seq: 0,
                kind: TurnActivityBlockKind::BackgroundTask,
                status,
                started_at_ms: now,
                ended_at_ms: status.is_terminal_status().then_some(now),
                parent_id: (!call_id.trim().is_empty()).then(|| call_id.to_owned()),
                title_kind: None,
                title_text: description.map(|d| truncate_chars(d, MAX_HEADER_TITLE_TEXT)),
                label: None,
                raw_name: None,
                description: description.map(|d| truncate_chars(d, MAX_DESCRIPTION)),
                detail_ref: Some(ActivityDetailRef {
                    message_id: None,
                    call_id: (!call_id.trim().is_empty()).then(|| call_id.to_owned()),
                    source: Some("background_task".into()),
                }),
                progress: Some(progress),
                subagent,
                group_kind: None,
                children: Vec::new(),
            },
            now,
        );
    }

    fn upsert_workflow_group(&mut self, card: &ToolCallEventData, status: TurnActivityBlockStatus, now: i64) {
        let id = card.call_id.clone();
        if id.trim().is_empty() {
            return;
        }
        let label = card.label.as_ref().map(convert_label);
        let raw_name = (!card.name.trim().is_empty()).then(|| truncate_chars(card.name.trim(), 120));
        let description = card.description.as_deref().map(|d| truncate_chars(d, MAX_DESCRIPTION));
        let progress = card.progress.as_ref().map(convert_progress);
        // REQ-049 2a: an aionrs sub-agent card rides a WorkflowProgress with a
        // BackgroundTask(subagent) progress; surface its metadata on the block
        // (frontend falls back to the subagent card layout when present).
        let subagent = match card.progress.as_ref() {
            Some(ToolProgress::BackgroundTask {
                task_kind: SourceBgKind::Subagent,
                subagent,
                ..
            }) => subagent.clone().map(TurnActivitySubagent::normalized),
            _ => None,
        };
        if let Some(index) = self.find_block_index(&id) {
            {
                let block = &mut self.blocks[index].block;
                block.status = status;
                if let Some(label) = label {
                    block.label = Some(label);
                }
                if let Some(raw_name) = raw_name {
                    block.raw_name = Some(raw_name);
                }
                if let Some(description) = description {
                    block.description = Some(description);
                }
                if progress.is_some() {
                    block.progress = progress;
                }
                if subagent.is_some() {
                    block.subagent = subagent;
                }
                if status.is_terminal_status() && block.ended_at_ms.is_none() {
                    block.ended_at_ms = Some(now);
                }
            }
            // P5-1458 A2: the card may reveal that an existing tool-call shell
            // is a background task after it was already grouped; detach it —
            // background tasks live in their own `bg:` block, never a group.
            if self.blocks[index].block.kind == TurnActivityBlockKind::ToolCall
                && is_background_task_shell(&self.blocks[index].block)
            {
                self.detach_from_parallel_group(index);
            }
            return;
        }
        let _ = self.push_block(
            TurnActivityBlock {
                id: id.clone(),
                seq: 0,
                kind: TurnActivityBlockKind::ToolGroup,
                status,
                started_at_ms: now,
                ended_at_ms: status.is_terminal_status().then_some(now),
                parent_id: None,
                title_kind: Some(HeaderTitleKind::ParallelTasks),
                title_text: None,
                label,
                raw_name,
                description,
                detail_ref: Some(ActivityDetailRef {
                    message_id: None,
                    call_id: Some(id.clone()),
                    source: Some("workflow".into()),
                }),
                progress,
                subagent,
                group_kind: Some(ToolGroupKind::Workflow),
                children: Vec::new(),
            },
            now,
        );
        self.flush_pending_subagent_steps(&id, now);
    }

    fn sync_workflow_children(&mut self, group_id: &str, progress: Option<&ToolProgress>, now: i64) {
        let Some(ToolProgress::Workflow { agents, .. }) = progress else {
            return;
        };
        for (index, agent) in agents.iter().enumerate() {
            let child_id = format!("subagent:{}:{}", group_id, index);
            let status = if agent.done {
                TurnActivityBlockStatus::Done
            } else {
                TurnActivityBlockStatus::Running
            };
            let title = agent
                .label
                .as_deref()
                .or(agent.model.as_deref())
                .map(|t| truncate_chars(t, MAX_HEADER_TITLE_TEXT));
            let description = agent
                .last_tool
                .as_ref()
                .map(|t| truncate_chars(&t.name, MAX_DESCRIPTION));
            if let Some(existing) = self.find_block_index(&child_id) {
                let block = &mut self.blocks[existing].block;
                block.status = status;
                if let Some(title) = title {
                    block.title_text = Some(title);
                }
                if let Some(description) = description {
                    block.description = Some(description);
                }
                if status.is_terminal_status() && block.ended_at_ms.is_none() {
                    block.ended_at_ms = Some(now);
                }
            } else {
                let _ = self.push_block(
                    TurnActivityBlock {
                        id: child_id,
                        seq: 0,
                        kind: TurnActivityBlockKind::Subagent,
                        status,
                        started_at_ms: now,
                        ended_at_ms: status.is_terminal_status().then_some(now),
                        parent_id: Some(group_id.to_owned()),
                        title_kind: None,
                        title_text: title,
                        label: None,
                        raw_name: None,
                        description,
                        detail_ref: Some(ActivityDetailRef {
                            message_id: None,
                            call_id: Some(group_id.to_owned()),
                            source: Some("workflow".into()),
                        }),
                        progress: None,
                        group_kind: None,
                        subagent: None,
                        children: Vec::new(),
                    },
                    now,
                );
            }
        }
    }

    /// P5-1458 A2: remove a background-task tool-call shell from a parallel
    /// group. A group left with fewer than two members is dissolved so the
    /// surviving tool returns to the top level instead of lingering in a
    /// one-child "parallel" container.
    fn detach_from_parallel_group(&mut self, index: usize) {
        let Some(parent_id) = self.blocks[index].block.parent_id.clone() else {
            return;
        };
        let parent_is_parallel = self.blocks.iter().any(|b| {
            b.block.id == parent_id
                && b.block.kind == TurnActivityBlockKind::ToolGroup
                && b.block.group_kind == Some(ToolGroupKind::ParallelTasks)
        });
        if !parent_is_parallel {
            return;
        }
        self.blocks[index].block.parent_id = None;
        let remaining_children: Vec<String> = self
            .blocks
            .iter()
            .filter(|b| b.block.parent_id.as_deref() == Some(parent_id.as_str()))
            .map(|b| b.block.id.clone())
            .collect();
        if remaining_children.len() <= 1 {
            for child_id in &remaining_children {
                if let Some(child_index) = self.find_block_index(child_id) {
                    self.blocks[child_index].block.parent_id = None;
                }
            }
            self.blocks.retain(|b| b.block.id != parent_id);
        }
    }

    fn maybe_group_running_tool(&mut self, call_id: &str, now: i64) {
        let Some(index) = self.find_block_index(call_id) else {
            return;
        };
        if self.blocks[index].block.parent_id.is_some() || is_background_task_shell(&self.blocks[index].block) {
            return;
        }
        let current_started = self.blocks[index].block.started_at_ms;
        // Join an already-open parallel group only when this tool started
        // within the batch window measured from the group's start (P5-1458 A1).
        if let Some(group_index) = self.blocks.iter().position(|b| {
            b.block.kind == TurnActivityBlockKind::ToolGroup
                && b.block.group_kind == Some(ToolGroupKind::ParallelTasks)
                && b.block.status == TurnActivityBlockStatus::Running
                && current_started.abs_diff(b.block.started_at_ms) <= PARALLEL_JOIN_WINDOW_MS as u64
        }) {
            let group_id = self.blocks[group_index].block.id.clone();
            self.blocks[index].block.parent_id = Some(group_id);
            return;
        }
        // Otherwise group with another concurrently running top-level non-bg
        // tool that started in the same batch window (P5-1458 A1 + A2).
        let other = self.blocks.iter().position(|b| {
            b.block.id != call_id
                && b.block.kind == TurnActivityBlockKind::ToolCall
                && b.block.status == TurnActivityBlockStatus::Running
                && b.block.parent_id.is_none()
                && !is_background_task_shell(&b.block)
                && current_started.abs_diff(b.block.started_at_ms) <= PARALLEL_JOIN_WINDOW_MS as u64
        });
        let Some(other_index) = other else {
            return;
        };
        self.parallel_rounds += 1;
        let group_id = format!("parallel:{}", self.parallel_rounds);
        let started = self.blocks[index]
            .block
            .started_at_ms
            .min(self.blocks[other_index].block.started_at_ms);
        let group = TurnActivityBlock {
            id: group_id.clone(),
            seq: 0,
            kind: TurnActivityBlockKind::ToolGroup,
            status: TurnActivityBlockStatus::Running,
            started_at_ms: started,
            ended_at_ms: None,
            parent_id: None,
            title_kind: Some(HeaderTitleKind::ParallelTasks),
            title_text: None,
            label: None,
            raw_name: None,
            description: None,
            detail_ref: None,
            progress: None,
            group_kind: Some(ToolGroupKind::ParallelTasks),
            subagent: None,
            children: Vec::new(),
        };
        let _ = self.push_block(group, now);
        self.blocks[other_index].block.parent_id = Some(group_id.clone());
        if let Some(current) = self.find_block_index(call_id) {
            self.blocks[current].block.parent_id = Some(group_id);
        }
    }

    fn ensure_parallel_group_for_entries(&mut self, entries: &[ToolGroupEntry], now: i64) -> String {
        // P5-1458 A1: ToolGroup entries carry no per-entry timestamps, so stay
        // conservative: reuse a running group only while `now` is still inside
        // its batch window; otherwise start a fresh group.
        if let Some(group_id) = self.blocks.iter().find_map(|b| {
            (b.block.kind == TurnActivityBlockKind::ToolGroup
                && b.block.group_kind == Some(ToolGroupKind::ParallelTasks)
                && b.block.status == TurnActivityBlockStatus::Running
                && now.abs_diff(b.block.started_at_ms) <= PARALLEL_JOIN_WINDOW_MS as u64)
                .then(|| b.block.id.clone())
        }) {
            return group_id;
        }
        self.parallel_rounds += 1;
        let group_id = format!("parallel:{}", self.parallel_rounds);
        let _ = entries;
        let _ = self.push_block(
            TurnActivityBlock {
                id: group_id.clone(),
                seq: 0,
                kind: TurnActivityBlockKind::ToolGroup,
                status: TurnActivityBlockStatus::Running,
                started_at_ms: now,
                ended_at_ms: None,
                parent_id: None,
                title_kind: Some(HeaderTitleKind::ParallelTasks),
                title_text: None,
                label: None,
                raw_name: None,
                description: None,
                detail_ref: None,
                progress: None,
                group_kind: Some(ToolGroupKind::ParallelTasks),
                subagent: None,
                children: Vec::new(),
            },
            now,
        );
        group_id
    }

    fn refresh_groups(&mut self, now: i64) {
        let mut updates: Vec<(usize, TurnActivityBlockStatus, bool)> = Vec::new();
        for (index, state) in self.blocks.iter().enumerate() {
            if state.block.kind != TurnActivityBlockKind::ToolGroup
                || state.block.group_kind != Some(ToolGroupKind::ParallelTasks)
            {
                continue;
            }
            let children: Vec<&BlockState> = self
                .blocks
                .iter()
                .filter(|b| b.block.parent_id.as_deref() == Some(state.block.id.as_str()))
                .collect();
            if children.is_empty() {
                continue;
            }
            let status = aggregate_group_status(&children);
            let terminal = status.is_terminal_status();
            if state.block.status != status && terminal {
                updates.push((index, status, true));
            }
        }
        for (index, status, terminal) in updates {
            let block = &mut self.blocks[index].block;
            block.status = status;
            if terminal && block.ended_at_ms.is_none() {
                block.ended_at_ms = Some(now);
            }
        }
    }

    fn close_thinking(&mut self, status: TurnActivityBlockStatus, now: i64) {
        for state in &mut self.blocks {
            if state.block.kind == TurnActivityBlockKind::Thinking
                && state.block.status == TurnActivityBlockStatus::Running
            {
                state.block.status = status;
                state.block.ended_at_ms = Some(now);
            }
        }
    }

    fn close_text_note(&mut self, status: TurnActivityBlockStatus, now: i64) {
        for state in &mut self.blocks {
            if state.block.kind == TurnActivityBlockKind::TextNote
                && state.block.status == TurnActivityBlockStatus::Running
            {
                state.block.status = status;
                state.block.ended_at_ms = Some(now);
                if matches!(status, TurnActivityBlockStatus::Done | TurnActivityBlockStatus::Stopped)
                    && !state.buffer.is_empty()
                {
                    state.block.description = Some(truncate_chars(&state.buffer, MAX_TEXT_NOTE));
                }
            }
        }
    }

    fn close_open_tool_calls(&mut self, status: TurnActivityBlockStatus, now: i64) {
        for state in &mut self.blocks {
            if matches!(
                state.block.kind,
                TurnActivityBlockKind::ToolCall | TurnActivityBlockKind::BackgroundTask
            ) && state.block.status == TurnActivityBlockStatus::Running
            {
                state.block.status = status;
                state.block.ended_at_ms = Some(now);
            }
        }
        let group_targets: Vec<(usize, bool)> = self
            .blocks
            .iter()
            .enumerate()
            .filter(|(_, b)| {
                b.block.kind == TurnActivityBlockKind::ToolGroup
                    && b.block.status == TurnActivityBlockStatus::Running
                    && b.block.group_kind == Some(ToolGroupKind::ParallelTasks)
            })
            .map(|(index, b)| {
                let has_running_child = self.blocks.iter().any(|c| {
                    c.block.parent_id.as_deref() == Some(b.block.id.as_str())
                        && c.block.status == TurnActivityBlockStatus::Running
                });
                (index, !has_running_child)
            })
            .collect();
        for (index, should_close) in group_targets {
            if should_close {
                self.blocks[index].block.status = status;
                self.blocks[index].block.ended_at_ms = Some(now);
            }
        }
    }

    fn find_block_index(&self, id: &str) -> Option<usize> {
        self.blocks.iter().position(|b| b.block.id == id)
    }

    /// Retained internal blocks split into top-level and children (any block
    /// with a `parent_id`, e.g. `tool_group` / workflow children).
    fn block_counts(&self) -> (usize, usize) {
        let child_blocks = self.blocks.iter().filter(|b| b.block.parent_id.is_some()).count();
        (self.blocks.len().saturating_sub(child_blocks), child_blocks)
    }

    fn push_block(&mut self, mut block: TurnActivityBlock, _now: i64) -> Option<usize> {
        if self.blocks.len() >= self.max_blocks {
            self.truncated = true;
            self.dropped_blocks = self.dropped_blocks.saturating_add(1);
            if !self.block_limit_logged {
                self.block_limit_logged = true;
                let (top_level_blocks, child_blocks) = self.block_counts();
                warn!(
                    conversation_id = %self.conversation_id,
                    turn_id = %self.turn_id,
                    max_blocks = self.max_blocks,
                    retained_blocks = self.blocks.len(),
                    retained_top_level_blocks = top_level_blocks,
                    retained_child_blocks = child_blocks,
                    dropped_blocks = self.dropped_blocks,
                    reason = "block_limit",
                    "turn activity truncated: block limit reached, further blocks dropped"
                );
            }
            return None;
        }
        block.seq = self.next_seq;
        self.next_seq += 1;
        block.children.clear();
        self.blocks.push(BlockState {
            block,
            buffer: String::new(),
        });
        Some(self.blocks.len() - 1)
    }

    // ── Snapshot synthesis ───────────────────────────────────────────

    fn synthesize(&mut self) -> TurnActivity {
        let started_at_ms = self.started_at_ms.unwrap_or_else(|| self.clock.now_ms());
        let elapsed_ms = self.ended_at_ms.map(|end| (end - started_at_ms).max(0));
        let counts = compute_counts(&self.blocks);
        let step_count = self
            .blocks
            .iter()
            .filter(|b| b.block.kind == TurnActivityBlockKind::ToolCall)
            .count() as u32;
        let title = self.compute_title();
        let key = TitleKey {
            kind: title.0,
            source: title.1,
            text: title.2.clone(),
            label: title.3.clone(),
            raw_name: title.4.clone(),
        };
        if self.last_title_key.as_ref() != Some(&key) {
            if self.last_title_key.is_some() {
                self.title_rev = self.title_rev.saturating_add(1);
            } else {
                self.title_rev = 1;
            }
            self.last_title_key = Some(key);
        }
        let header = TurnActivityHeader {
            title_kind: title.0,
            title_text: title.2,
            title_label: title.3,
            raw_tool_name: title.4,
            title_source: title.1,
            elapsed_ms,
            step_count,
            counts,
            title_rev: self.title_rev,
        };

        // Top-level blocks ordered by seq; children nest only under ToolGroup
        // containers (other parent_id links stay flat references).
        let group_ids: Vec<&str> = self
            .blocks
            .iter()
            .filter(|b| b.block.kind == TurnActivityBlockKind::ToolGroup)
            .map(|b| b.block.id.as_str())
            .collect();
        let mut top_indices: Vec<usize> = self
            .blocks
            .iter()
            .enumerate()
            .filter(|(_, b)| {
                b.block
                    .parent_id
                    .as_deref()
                    .is_none_or(|parent| !group_ids.contains(&parent))
            })
            .map(|(index, _)| index)
            .collect();
        top_indices.sort_by_key(|&index| self.blocks[index].block.seq);
        let mut blocks = Vec::with_capacity(top_indices.len());
        for index in top_indices {
            let mut block = self.blocks[index].block.clone();
            let mut child_indices: Vec<usize> = self
                .blocks
                .iter()
                .enumerate()
                .filter(|(_, b)| b.block.parent_id.as_deref() == Some(block.id.as_str()))
                .map(|(index, _)| index)
                .collect();
            child_indices.sort_by_key(|&i| self.blocks[i].block.seq);
            block.children = child_indices
                .into_iter()
                .map(|i| self.blocks[i].block.clone())
                .collect();
            blocks.push(block);
        }

        let truncated = self.truncated;
        let mut snapshot = TurnActivity {
            schema_version: TURN_ACTIVITY_SCHEMA_VERSION,
            conversation_id: self.conversation_id.clone(),
            turn_id: self.turn_id.clone(),
            assistant_msg_id: self.assistant_msg_id.clone(),
            started_at_ms,
            ended_at_ms: self.ended_at_ms,
            status: self.status,
            revision: self.revision,
            header,
            blocks,
            truncated,
        };
        if serde_json::to_string(&snapshot).map(|s| s.len()).unwrap_or(0) > MAX_ACTIVITY_JSON_BYTES {
            self.truncated = true;
            let stats = enforce_activity_limit(&mut snapshot);
            if !self.byte_trim_logged {
                self.byte_trim_logged = true;
                let (top_level_blocks, child_blocks) = self.block_counts();
                warn!(
                    conversation_id = %self.conversation_id,
                    turn_id = %self.turn_id,
                    max_bytes = MAX_ACTIVITY_JSON_BYTES,
                    bytes_before = stats.bytes_before,
                    bytes_after = stats.bytes_after,
                    observed_blocks = self.blocks.len(),
                    observed_top_level_blocks = top_level_blocks,
                    observed_child_blocks = child_blocks,
                    cleared_detail_blocks = stats.cleared_detail_blocks,
                    clipped_identifier_blocks = stats.clipped_identifier_blocks,
                    dropped_oldest_blocks = stats.dropped_oldest_blocks,
                    dropped_oldest_children = stats.dropped_oldest_children,
                    reason = "activity_json_byte_budget",
                    "turn activity truncated: snapshot exceeds JSON byte budget, details/steps trimmed"
                );
            }
        }
        snapshot
    }

    /// Running-state header priority (REQ-037 §4, revised for P5-798):
    /// blocking permission → thinking first line / parallel thinking → latest
    /// tool label / raw name → parallel/workflow group → plan → text_note →
    /// Working; terminal states map to WorkedFor/CompletedSteps/...
    fn compute_title(
        &self,
    ) -> (
        HeaderTitleKind,
        TitleSource,
        Option<String>,
        Option<TurnActivityToolLabel>,
        Option<String>,
    ) {
        let blocked = !self.pending_permissions.is_empty()
            || self.status == TurnActivityStatus::Blocked
            || self.blocks.iter().any(|b| {
                b.block.kind == TurnActivityBlockKind::Permission && b.block.status == TurnActivityBlockStatus::Blocked
            });
        match self.status {
            TurnActivityStatus::Running | TurnActivityStatus::Blocked => {
                if blocked {
                    return (HeaderTitleKind::WaitingApproval, TitleSource::Status, None, None, None);
                }
                let running_thinking = self.blocks.iter().find(|b| {
                    b.block.kind == TurnActivityBlockKind::Thinking
                        && b.block.status == TurnActivityBlockStatus::Running
                });
                let running_tool = self.blocks.iter().any(|b| {
                    b.block.kind == TurnActivityBlockKind::ToolCall
                        && b.block.status == TurnActivityBlockStatus::Running
                });
                if let Some(thinking) = running_thinking {
                    // Doc §4 priority: (1) latest thinking first line,
                    // (2) parallel tools (running thinking + running tool)
                    // only when no first-line text is available yet.
                    if let Some(text) = thinking.block.title_text.clone().filter(|t| !t.is_empty()) {
                        return (
                            HeaderTitleKind::ThinkingText,
                            TitleSource::ThinkingFirstLine,
                            Some(text),
                            None,
                            None,
                        );
                    }
                    if running_tool {
                        return (
                            HeaderTitleKind::ThinkingParallel,
                            TitleSource::ThinkingParallel,
                            None,
                            None,
                            None,
                        );
                    }
                    return (HeaderTitleKind::Thinking, TitleSource::Fallback, None, None, None);
                }
                // Latest tool block (tool_call, newest by seq).
                let latest_tool = self
                    .blocks
                    .iter()
                    .filter(|b| b.block.kind == TurnActivityBlockKind::ToolCall)
                    .max_by_key(|b| b.block.seq);
                if let Some(tool) = latest_tool {
                    if let Some(label) = tool.block.label.clone() {
                        return (
                            HeaderTitleKind::ToolStep,
                            TitleSource::ToolLabel,
                            None,
                            Some(label),
                            tool.block.raw_name.clone(),
                        );
                    }
                    if let Some(text) = tool.block.title_text.clone().filter(|t| !t.is_empty()) {
                        return (
                            HeaderTitleKind::ToolStep,
                            TitleSource::ToolName,
                            Some(text),
                            None,
                            tool.block.raw_name.clone(),
                        );
                    }
                    if let Some(raw) = tool.block.raw_name.clone().filter(|n| !n.is_empty()) {
                        return (HeaderTitleKind::ToolStep, TitleSource::ToolName, None, None, Some(raw));
                    }
                }
                let running_group = self.blocks.iter().max_by_key(|b| b.block.seq).filter(|b| {
                    b.block.kind == TurnActivityBlockKind::ToolGroup
                        && b.block.status == TurnActivityBlockStatus::Running
                });
                if running_group.is_some() {
                    let source = running_group
                        .filter(|b| b.block.group_kind == Some(ToolGroupKind::Workflow))
                        .map(|_| TitleSource::ToolGroup)
                        .unwrap_or(TitleSource::ParallelTasks);
                    return (HeaderTitleKind::ParallelTasks, source, None, None, None);
                }
                if self
                    .blocks
                    .iter()
                    .any(|b| b.block.kind == TurnActivityBlockKind::TaskPlan)
                {
                    return (HeaderTitleKind::Plan, TitleSource::Plan, None, None, None);
                }
                if self
                    .blocks
                    .iter()
                    .any(|b| b.block.kind == TurnActivityBlockKind::TextNote)
                {
                    return (HeaderTitleKind::Working, TitleSource::TextNote, None, None, None);
                }
                (HeaderTitleKind::Working, TitleSource::Fallback, None, None, None)
            }
            TurnActivityStatus::Done => {
                let kind = if self
                    .blocks
                    .iter()
                    .filter(|b| b.block.kind == TurnActivityBlockKind::ToolCall)
                    .count()
                    == 0
                {
                    HeaderTitleKind::WorkedFor
                } else {
                    HeaderTitleKind::CompletedSteps
                };
                (kind, TitleSource::Completed, None, None, None)
            }
            TurnActivityStatus::Failed => (HeaderTitleKind::Failed, TitleSource::Status, None, None, None),
            TurnActivityStatus::Stopped => (HeaderTitleKind::Stopped, TitleSource::Status, None, None, None),
            TurnActivityStatus::Denied => (HeaderTitleKind::Denied, TitleSource::Status, None, None, None),
        }
    }
}

/// Summary for a plan block: `"{completed}/{total}"` (REQ-043), e.g. `2/5`.
fn plan_description(entries: &[serde_json::Value]) -> String {
    let completed = entries
        .iter()
        .filter(|entry| {
            entry
                .get("status")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|status| status.eq_ignore_ascii_case("completed"))
        })
        .count();
    format!("{completed}/{}", entries.len())
}

fn activity_json_len(snapshot: &TurnActivity) -> usize {
    serde_json::to_string(snapshot).map(|s| s.len()).unwrap_or(usize::MAX)
}

fn clear_block_text(block: &mut TurnActivityBlock) -> bool {
    let mut changed = false;
    if block.description.take().is_some() {
        changed = true;
    }
    if block.title_text.take().is_some() {
        changed = true;
    }
    for child in &mut block.children {
        changed |= clear_block_text(child);
    }
    changed
}

fn clear_block_labels(block: &mut TurnActivityBlock) -> bool {
    let mut changed = false;
    if block.label.take().is_some() {
        changed = true;
    }
    if block.raw_name.take().is_some() {
        changed = true;
    }
    for child in &mut block.children {
        changed |= clear_block_labels(child);
    }
    changed
}

fn clear_block_progress(block: &mut TurnActivityBlock) -> bool {
    let mut changed = false;
    if block.progress.take().is_some() {
        changed = true;
    }
    for child in &mut block.children {
        changed |= clear_block_progress(child);
    }
    changed
}

#[derive(Debug, Default)]
struct ActivityTrimStats {
    bytes_before: usize,
    bytes_after: usize,
    cleared_detail_blocks: usize,
    clipped_identifier_blocks: usize,
    dropped_oldest_blocks: usize,
    dropped_oldest_children: usize,
}

fn block_json_len(block: &TurnActivityBlock) -> usize {
    serde_json::to_string(block).map(|s| s.len()).unwrap_or(usize::MAX)
}

/// Enforce the 256 KiB snapshot cap. Details are cleared oldest-first in
/// decreasing order of importance (text → labels → progress → identifiers),
/// then the oldest top-level blocks and finally the oldest children are
/// dropped if still over budget. Always sets `truncated` and returns trim
/// stats so the caller can warn-log the cause and drop counts.
fn enforce_activity_limit(snapshot: &mut TurnActivity) -> ActivityTrimStats {
    snapshot.truncated = true;
    let mut stats = ActivityTrimStats {
        bytes_before: activity_json_len(snapshot),
        ..Default::default()
    };
    let mut len = stats.bytes_before;
    if len <= MAX_ACTIVITY_JSON_BYTES {
        stats.bytes_after = len;
        return stats;
    }

    for i in 0..snapshot.blocks.len() {
        if len <= MAX_ACTIVITY_JSON_BYTES {
            break;
        }
        let before = block_json_len(&snapshot.blocks[i]);
        if clear_block_text(&mut snapshot.blocks[i]) {
            let after = block_json_len(&snapshot.blocks[i]);
            len = len.saturating_sub(before).saturating_add(after);
            stats.cleared_detail_blocks += 1;
        }
    }
    if len > MAX_ACTIVITY_JSON_BYTES {
        for i in 0..snapshot.blocks.len() {
            if len <= MAX_ACTIVITY_JSON_BYTES {
                break;
            }
            let before = block_json_len(&snapshot.blocks[i]);
            if clear_block_labels(&mut snapshot.blocks[i]) {
                let after = block_json_len(&snapshot.blocks[i]);
                len = len.saturating_sub(before).saturating_add(after);
                stats.cleared_detail_blocks += 1;
            }
        }
    }
    if len > MAX_ACTIVITY_JSON_BYTES {
        for i in 0..snapshot.blocks.len() {
            if len <= MAX_ACTIVITY_JSON_BYTES {
                break;
            }
            let before = block_json_len(&snapshot.blocks[i]);
            if clear_block_progress(&mut snapshot.blocks[i]) {
                let after = block_json_len(&snapshot.blocks[i]);
                len = len.saturating_sub(before).saturating_add(after);
                stats.cleared_detail_blocks += 1;
            }
        }
    }
    if len > MAX_ACTIVITY_JSON_BYTES {
        for i in 0..snapshot.blocks.len() {
            let before = block_json_len(&snapshot.blocks[i]);
            clip_block_identifiers(&mut snapshot.blocks[i]);
            let after = block_json_len(&snapshot.blocks[i]);
            if after != before {
                len = len.saturating_sub(before).saturating_add(after);
                stats.clipped_identifier_blocks += 1;
            }
        }
    }

    // Drop oldest top-level blocks first (keep at least one), then oldest
    // children inside a remaining block (e.g. one huge tool_group).
    while len > MAX_ACTIVITY_JSON_BYTES && snapshot.blocks.len() > 1 {
        let removed = snapshot.blocks.remove(0);
        len = len.saturating_sub(block_json_len(&removed) + 1);
        stats.dropped_oldest_blocks += 1;
    }
    if len > MAX_ACTIVITY_JSON_BYTES {
        'children: for block in &mut snapshot.blocks {
            while len > MAX_ACTIVITY_JSON_BYTES && !block.children.is_empty() {
                let removed = block.children.remove(0);
                let removed_len = serde_json::to_string(&removed).map(|s| s.len()).unwrap_or(usize::MAX);
                let separator = usize::from(!block.children.is_empty());
                len = len.saturating_sub(removed_len + separator);
                stats.dropped_oldest_children += 1;
            }
            if len <= MAX_ACTIVITY_JSON_BYTES {
                break 'children;
            }
        }
    }

    let mut actual = activity_json_len(snapshot);
    // Defensive: if delta accounting ever drifted, trim with exact
    // re-measurement until under budget (or a single block remains).
    while actual > MAX_ACTIVITY_JSON_BYTES && snapshot.blocks.len() > 1 {
        snapshot.blocks.remove(0);
        stats.dropped_oldest_blocks += 1;
        actual = activity_json_len(snapshot);
    }
    if stats.dropped_oldest_blocks > 0 || stats.dropped_oldest_children > 0 {
        // Counts/step_count must describe the blocks still present in the
        // snapshot, never blocks dropped by the byte budget.
        recount_snapshot_counts(snapshot);
    }
    stats.bytes_after = actual;
    stats
}

/// Recompute header counts + step_count from the serialized (nested) blocks.
pub(crate) fn recount_snapshot_counts(snapshot: &mut TurnActivity) {
    let (counts, step_count) = count_activity_blocks(&snapshot.blocks);
    snapshot.header.counts = counts;
    snapshot.header.step_count = step_count;
}

/// Count blocks present in a serialized snapshot with the same rule as the live
/// tracker (`compute_counts` + the flat `step_count`): every non-{Thinking,
/// TextNote, Status, ToolGroup} block counts once and every ToolCall counts as
/// one step.
///
/// Children are walked recursively so nested `tool_group` / workflow blocks
/// are counted, but each block `id` is counted at most once (REQ-037 L7): a
/// legacy snapshot can serialize the same block both at top level and as a
/// child (e.g. a `BackgroundTask` parented to a `ToolCall`), and recursive
/// counting without de-duplication inflated the restored header counts.
pub(crate) fn count_activity_blocks(blocks: &[TurnActivityBlock]) -> (TurnActivityCounts, u32) {
    fn walk<'a>(
        block: &'a TurnActivityBlock,
        seen: &mut HashSet<&'a str>,
        counts: &mut TurnActivityCounts,
        step_count: &mut u32,
    ) {
        if !seen.insert(block.id.as_str()) {
            return;
        }
        if block.kind == TurnActivityBlockKind::ToolCall {
            *step_count = step_count.saturating_add(1);
        }
        if !matches!(
            block.kind,
            TurnActivityBlockKind::Thinking
                | TurnActivityBlockKind::TextNote
                | TurnActivityBlockKind::Status
                | TurnActivityBlockKind::ToolGroup
        ) {
            let slot = match block.status {
                TurnActivityBlockStatus::Pending | TurnActivityBlockStatus::Running => &mut counts.running,
                TurnActivityBlockStatus::Done => &mut counts.done,
                TurnActivityBlockStatus::Failed => &mut counts.failed,
                TurnActivityBlockStatus::Denied => &mut counts.denied,
                TurnActivityBlockStatus::Blocked => &mut counts.blocked,
                TurnActivityBlockStatus::Stopped => &mut counts.stopped,
            };
            *slot = slot.saturating_add(1);
        }
        for child in &block.children {
            walk(child, seen, counts, step_count);
        }
    }
    let mut seen = HashSet::new();
    let mut counts = TurnActivityCounts::default();
    let mut step_count = 0u32;
    for block in blocks {
        walk(block, &mut seen, &mut counts, &mut step_count);
    }
    (counts, step_count)
}

fn clip_block_identifiers(block: &mut TurnActivityBlock) {
    const MAX_ID_CHARS: usize = 256;
    if block.id.chars().count() > MAX_ID_CHARS {
        block.id = truncate_chars(&block.id, MAX_ID_CHARS);
    }
    if let Some(parent) = &mut block.parent_id
        && parent.chars().count() > MAX_ID_CHARS
    {
        *parent = truncate_chars(parent, MAX_ID_CHARS);
    }
    if let Some(detail) = &mut block.detail_ref {
        for field in [&mut detail.message_id, &mut detail.call_id, &mut detail.source] {
            if let Some(value) = field
                && value.chars().count() > MAX_ID_CHARS
            {
                *value = truncate_chars(value, MAX_ID_CHARS);
            }
        }
    }
    for child in &mut block.children {
        clip_block_identifiers(child);
    }
}

fn compute_counts(blocks: &[BlockState]) -> TurnActivityCounts {
    let mut counts = TurnActivityCounts::default();
    for state in blocks {
        let kind = state.block.kind;
        if matches!(
            kind,
            TurnActivityBlockKind::Thinking
                | TurnActivityBlockKind::TextNote
                | TurnActivityBlockKind::Status
                | TurnActivityBlockKind::ToolGroup
        ) {
            continue;
        }
        match state.block.status {
            TurnActivityBlockStatus::Pending | TurnActivityBlockStatus::Running => counts.running += 1,
            TurnActivityBlockStatus::Done => counts.done += 1,
            TurnActivityBlockStatus::Failed => counts.failed += 1,
            TurnActivityBlockStatus::Denied => counts.denied += 1,
            TurnActivityBlockStatus::Blocked => counts.blocked += 1,
            TurnActivityBlockStatus::Stopped => counts.stopped += 1,
        }
    }
    counts
}

fn aggregate_group_status(children: &[&BlockState]) -> TurnActivityBlockStatus {
    if children
        .iter()
        .any(|c| c.block.status == TurnActivityBlockStatus::Running)
    {
        return TurnActivityBlockStatus::Running;
    }
    if children
        .iter()
        .any(|c| c.block.status == TurnActivityBlockStatus::Failed)
    {
        return TurnActivityBlockStatus::Failed;
    }
    if children
        .iter()
        .any(|c| c.block.status == TurnActivityBlockStatus::Stopped)
    {
        return TurnActivityBlockStatus::Stopped;
    }
    if children
        .iter()
        .any(|c| c.block.status == TurnActivityBlockStatus::Denied)
    {
        return TurnActivityBlockStatus::Denied;
    }
    TurnActivityBlockStatus::Done
}

pub(crate) fn is_structural_change(previous: &TurnActivity, next: &TurnActivity) -> bool {
    if previous.status != next.status
        || previous.ended_at_ms != next.ended_at_ms
        || previous.started_at_ms != next.started_at_ms
    {
        return true;
    }
    let a = &previous.header;
    let b = &next.header;
    if a.title_kind != b.title_kind
        || a.title_source != b.title_source
        || a.title_label != b.title_label
        || a.raw_tool_name != b.raw_tool_name
        || a.step_count != b.step_count
        || a.counts != b.counts
    {
        return true;
    }
    blocks_structurally_differ(&previous.blocks, &next.blocks)
}

fn blocks_structurally_differ(a: &[TurnActivityBlock], b: &[TurnActivityBlock]) -> bool {
    if a.len() != b.len() {
        return true;
    }
    a.iter().zip(b.iter()).any(|(x, y)| {
        x.id != y.id
            || x.seq != y.seq
            || x.kind != y.kind
            || x.status != y.status
            || x.parent_id != y.parent_id
            || x.group_kind != y.group_kind
            || x.label != y.label
            || x.raw_name != y.raw_name
            || x.detail_ref != y.detail_ref
            || x.title_kind != y.title_kind
            || blocks_structurally_differ(&x.children, &y.children)
    })
}

/// REQ-049 2b: map an aionrs sub-agent step lifecycle status onto the
/// TurnActivity block status (`Error` → `Failed`).
fn map_subagent_step_status(status: SubagentStepStatus) -> TurnActivityBlockStatus {
    match status {
        SubagentStepStatus::Running => TurnActivityBlockStatus::Running,
        SubagentStepStatus::Done => TurnActivityBlockStatus::Done,
        SubagentStepStatus::Error => TurnActivityBlockStatus::Failed,
    }
}

pub(crate) fn map_tool_status(status: ToolCallStatus) -> TurnActivityBlockStatus {
    match status {
        ToolCallStatus::Running => TurnActivityBlockStatus::Running,
        ToolCallStatus::Completed => TurnActivityBlockStatus::Done,
        ToolCallStatus::Error => TurnActivityBlockStatus::Failed,
        ToolCallStatus::Canceled => TurnActivityBlockStatus::Stopped,
    }
}

fn map_tool_group_status(status: ToolGroupStatus) -> TurnActivityBlockStatus {
    match status {
        ToolGroupStatus::Pending | ToolGroupStatus::Confirming | ToolGroupStatus::Executing => {
            TurnActivityBlockStatus::Running
        }
        ToolGroupStatus::Success => TurnActivityBlockStatus::Done,
        ToolGroupStatus::Error => TurnActivityBlockStatus::Failed,
        ToolGroupStatus::Canceled => TurnActivityBlockStatus::Stopped,
    }
}

fn convert_label(label: &SourceLabel) -> TurnActivityToolLabel {
    let kind = match label.kind {
        SourceStepKind::Run => ToolStepKind::Run,
        SourceStepKind::Read => ToolStepKind::Read,
        SourceStepKind::Edit => ToolStepKind::Edit,
        SourceStepKind::Write => ToolStepKind::Write,
        SourceStepKind::Search => ToolStepKind::Search,
        SourceStepKind::Glob => ToolStepKind::Glob,
        SourceStepKind::Fetch => ToolStepKind::Fetch,
        SourceStepKind::Skill => ToolStepKind::Skill,
        SourceStepKind::ListFiles => ToolStepKind::ListFiles,
        SourceStepKind::Agent => ToolStepKind::Agent,
        SourceStepKind::TaskCreate => ToolStepKind::TaskCreate,
        SourceStepKind::TaskUpdate => ToolStepKind::TaskUpdate,
        SourceStepKind::StopTask => ToolStepKind::StopTask,
        SourceStepKind::Message => ToolStepKind::Message,
        SourceStepKind::Monitor => ToolStepKind::Monitor,
        SourceStepKind::Subagent => ToolStepKind::Subagent,
        SourceStepKind::Raw => ToolStepKind::Raw,
    };
    TurnActivityToolLabel {
        kind,
        detail: label
            .detail
            .as_deref()
            .map(|d| truncate_chars(d, MAX_HEADER_TITLE_TEXT)),
        detail_source: label.detail_source.clone(),
        task_id: label.task_id.clone(),
        status: label.status.clone(),
        action_count: label.action_count,
        subagent_count: label.subagent_count,
    }
}

fn convert_phase(phase: &WorkflowPhaseProgress) -> WirePhase {
    WirePhase {
        index: phase.index,
        title: phase
            .title
            .as_deref()
            .map(|title| truncate_chars(title, MAX_HEADER_TITLE_TEXT)),
        done: phase.done,
        known: phase.known,
    }
}

fn convert_agent(agent: &WorkflowAgentProgress) -> WireAgent {
    WireAgent {
        label: agent.label.as_deref().map(|s| truncate_chars(s, MAX_HEADER_TITLE_TEXT)),
        model: agent.model.as_deref().map(|s| truncate_chars(s, MAX_HEADER_TITLE_TEXT)),
        done: agent.done,
        tokens: agent.tokens,
        tool_calls: agent.tool_calls,
        last_tool: agent.last_tool.as_ref().map(|t| WireSummary {
            name: truncate_chars(&t.name, MAX_DESCRIPTION),
            summary: t.summary.as_deref().map(|s| truncate_chars(s, MAX_DESCRIPTION)),
        }),
        duration_ms: agent.duration_ms,
        phase_index: agent.phase_index,
        phase_title: agent
            .phase_title
            .as_deref()
            .map(|s| truncate_chars(s, MAX_HEADER_TITLE_TEXT)),
    }
}

fn convert_progress(progress: &ToolProgress) -> ActivityProgress {
    match progress {
        ToolProgress::BackgroundTask {
            task_kind,
            task_id,
            description,
            elapsed_ms,
            note,
            ..
        } => ActivityProgress::Tool(ActivityToolProgress::BackgroundTask {
            task_kind: match task_kind {
                SourceBgKind::BgTask => BackgroundTaskKind::BgTask,
                SourceBgKind::Subagent => BackgroundTaskKind::Subagent,
            },
            task_id: task_id.clone(),
            description: description.as_deref().map(|d| truncate_chars(d, MAX_DESCRIPTION)),
            elapsed_ms: *elapsed_ms,
            note: note.as_deref().map(|n| truncate_chars(n, MAX_BG_NOTE_CHARS)),
        }),
        ToolProgress::Workflow {
            phase,
            agent_label,
            agents_count,
            tokens,
            elapsed_ms,
            phases,
            agents,
        } => ActivityProgress::Tool(ActivityToolProgress::Workflow {
            phase: phase.as_ref().map(convert_phase),
            agent_label: agent_label.as_deref().map(|s| truncate_chars(s, MAX_HEADER_TITLE_TEXT)),
            agents_count: *agents_count,
            tokens: *tokens,
            elapsed_ms: *elapsed_ms,
            phases: phases.iter().map(convert_phase).collect(),
            agents: agents.iter().map(convert_agent).collect(),
        }),
    }
}

fn make_subagent_block(
    id: &str,
    parent_id: &str,
    progress: &ToolGroupEntryProgress,
    status: TurnActivityBlockStatus,
    now: i64,
) -> TurnActivityBlock {
    let title = progress
        .label
        .as_deref()
        .or(progress.model.as_deref())
        .map(|t| truncate_chars(t, MAX_HEADER_TITLE_TEXT));
    let description = progress
        .last_tool
        .as_ref()
        .map(|t| truncate_chars(&t.name, MAX_DESCRIPTION));
    TurnActivityBlock {
        id: id.to_owned(),
        seq: 0,
        kind: TurnActivityBlockKind::Subagent,
        status,
        started_at_ms: now,
        ended_at_ms: status.is_terminal_status().then_some(now),
        parent_id: Some(parent_id.to_owned()),
        title_kind: None,
        title_text: title,
        label: None,
        raw_name: None,
        description,
        detail_ref: Some(ActivityDetailRef {
            message_id: None,
            call_id: Some(parent_id.to_owned()),
            source: Some("workflow".into()),
        }),
        progress: None,
        group_kind: None,
        subagent: None,
        children: Vec::new(),
    }
}

/// Single-line, ≤200-char summary from a thinking buffer's first line, with
/// trailing sentence punctuation stripped.
pub fn thinking_excerpt(raw: &str) -> String {
    let first_line = raw.lines().next().unwrap_or("");
    let collapsed: String = first_line.split_whitespace().collect::<Vec<_>>().join(" ");
    let trimmed = collapsed.trim();
    let without_punct = trimmed
        .trim_end_matches(['。', '.', '!', '！', '?', '？', '…'])
        .trim_end();
    truncate_chars(without_punct, MAX_HEADER_TITLE_TEXT)
}

fn truncate_chars(input: &str, max: usize) -> String {
    if max == 0 {
        return String::new();
    }
    let count = input.chars().count();
    if count <= max {
        return input.to_owned();
    }
    let mut out: String = input.chars().take(max.saturating_sub(1)).collect();
    out.push('…');
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use aionui_ai_agent::protocol::events::tool_call::{
        WorkflowAgentProgress as SrcAgent, WorkflowPhaseProgress as SrcPhase,
    };
    use aionui_ai_agent::protocol::events::{FinishEventData, TextEventData};
    use aionui_api_types::AgentStreamErrorData;
    use std::sync::atomic::{AtomicI64, Ordering};

    #[derive(Default)]
    struct FakeClock {
        now: AtomicI64,
    }

    impl FakeClock {
        fn new(start: i64) -> Arc<Self> {
            Arc::new(Self {
                now: AtomicI64::new(start),
            })
        }
        fn advance(&self, ms: i64) {
            self.now.fetch_add(ms, Ordering::SeqCst);
        }
    }

    impl ActivityClock for FakeClock {
        fn now_ms(&self) -> i64 {
            self.now.load(Ordering::SeqCst)
        }
    }

    fn tracker_with(clock: Arc<FakeClock>) -> TurnActivityTracker {
        TurnActivityTracker::new(TurnActivitySeed {
            conversation_id: "conv-1".into(),
            turn_id: "turn-1".into(),
            assistant_msg_id: Some("msg-1".into()),
            started_at_ms: Some(1_000),
            hidden: false,
        })
        .with_clock(clock)
    }

    fn new_tracker() -> TurnActivityTracker {
        tracker_with(FakeClock::new(1_000))
    }

    fn observe_and_poll(tracker: &mut TurnActivityTracker, event: AgentStreamEvent) -> Option<TurnActivity> {
        tracker.observe(&event);
        tracker.poll()
    }

    fn thinking(content: &str) -> AgentStreamEvent {
        AgentStreamEvent::Thinking(ThinkingEventData {
            content: content.into(),
            subject: None,
            duration: None,
            status: None,
        })
    }

    fn text(content: &str) -> AgentStreamEvent {
        AgentStreamEvent::Text(TextEventData {
            content: content.into(),
        })
    }

    fn tool_running(call_id: &str, name: &str, label: Option<SourceLabel>) -> AgentStreamEvent {
        AgentStreamEvent::ToolCall(ToolCallEventData {
            call_id: call_id.into(),
            name: name.into(),
            args: serde_json::Value::Null,
            status: ToolCallStatus::Running,
            input: None,
            output: None,
            description: None,
            parent_call_id: None,
            image: None,
            label,
            progress: None,
            file_changes: None,
        })
    }

    fn tool_done(call_id: &str, status: ToolCallStatus) -> AgentStreamEvent {
        AgentStreamEvent::ToolCall(ToolCallEventData {
            call_id: call_id.into(),
            name: String::new(),
            args: serde_json::Value::Null,
            status,
            input: None,
            output: None,
            description: None,
            parent_call_id: None,
            image: None,
            label: None,
            progress: None,
            file_changes: None,
        })
    }

    fn read_label(detail: &str) -> SourceLabel {
        SourceLabel {
            kind: SourceStepKind::Read,
            detail: Some(detail.into()),
            detail_source: None,
            task_id: None,
            status: None,
            action_count: None,
            subagent_count: None,
        }
    }

    #[test]
    fn thinking_first_line_is_header_title_with_punctuation_stripped() {
        let mut tracker = new_tracker();
        let snap = observe_and_poll(&mut tracker, thinking("Let me check the file。\nsecond line")).unwrap();
        assert_eq!(snap.revision, 1);
        assert_eq!(snap.status, TurnActivityStatus::Running);
        assert_eq!(snap.header.title_kind, HeaderTitleKind::ThinkingText);
        assert_eq!(snap.header.title_source, TitleSource::ThinkingFirstLine);
        assert_eq!(snap.header.title_text.as_deref(), Some("Let me check the file"));
        assert_eq!(snap.blocks.len(), 1);
        assert_eq!(snap.blocks[0].id, "think:1");
        assert_eq!(snap.blocks[0].kind, TurnActivityBlockKind::Thinking);
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Running);
        assert_eq!(snap.header.step_count, 0);
    }

    #[test]
    fn thinking_excerpt_prefers_first_line_and_bounds_length() {
        assert_eq!(thinking_excerpt("Step one！\nstep two"), "Step one");
        assert_eq!(thinking_excerpt("  multiple   spaces  ..."), "multiple spaces");
        let long = "x".repeat(500);
        let excerpt = thinking_excerpt(&long);
        assert_eq!(excerpt.chars().count(), MAX_HEADER_TITLE_TEXT);
        assert!(excerpt.ends_with('…'));
    }

    #[test]
    fn header_priority_doc_order_thinking_first_line_before_parallel() {
        let mut tracker = new_tracker();
        observe_and_poll(&mut tracker, thinking("Analyzing"));
        let snap = observe_and_poll(&mut tracker, tool_running("c1", "Bash", None)).unwrap();
        // A tool call closes the active thinking block; header shows the tool.
        assert_eq!(snap.header.title_kind, HeaderTitleKind::ToolStep);
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Done);
        // Doc §4 priority 1: latest thinking first line wins even while a tool
        // is running in the same window.
        let snap = observe_and_poll(&mut tracker, thinking("Thinking while tool runs")).unwrap();
        assert_eq!(snap.header.title_kind, HeaderTitleKind::ThinkingText);
        assert_eq!(snap.header.title_source, TitleSource::ThinkingFirstLine);
        assert_eq!(snap.header.title_text.as_deref(), Some("Thinking while tool runs"));

        // Doc §4 priority 2: with no first-line text yet, running thinking +
        // running tool falls through to ThinkingParallel.
        let mut parallel = new_tracker();
        observe_and_poll(&mut parallel, tool_running("c1", "Bash", None));
        let snap = observe_and_poll(&mut parallel, thinking("   ")).unwrap();
        assert_eq!(snap.header.title_kind, HeaderTitleKind::ThinkingParallel);
        assert_eq!(snap.header.title_source, TitleSource::ThinkingParallel);
    }

    #[test]
    fn header_priority_uses_tool_label_then_raw_name() {
        let mut tracker = new_tracker();
        let snap = observe_and_poll(
            &mut tracker,
            tool_running("c1", "Read file", Some(read_label("service.rs"))),
        )
        .unwrap();
        assert_eq!(snap.header.title_kind, HeaderTitleKind::ToolStep);
        assert_eq!(snap.header.title_source, TitleSource::ToolLabel);
        assert_eq!(
            snap.header.title_label.as_ref().unwrap().detail.as_deref(),
            Some("service.rs")
        );
        assert_eq!(snap.header.raw_tool_name.as_deref(), Some("Read file"));

        let mut aionrs = new_tracker();
        let snap = observe_and_poll(&mut aionrs, tool_running("c9", "shell_exec", None)).unwrap();
        assert_eq!(snap.header.title_kind, HeaderTitleKind::ToolStep);
        assert_eq!(snap.header.title_source, TitleSource::ToolName);
        assert_eq!(snap.header.raw_tool_name.as_deref(), Some("shell_exec"));
        assert!(snap.header.title_label.is_none());
    }

    #[test]
    fn header_priority_plan_and_text_note_and_fallback() {
        let mut plan = new_tracker();
        let snap = observe_and_poll(
            &mut plan,
            AgentStreamEvent::Plan(PlanEventData {
                session_id: None,
                entries: vec![serde_json::json!({"content": "a", "status": "pending"})],
            }),
        )
        .unwrap();
        assert_eq!(snap.header.title_kind, HeaderTitleKind::Plan);
        assert_eq!(snap.header.title_source, TitleSource::Plan);
        assert_eq!(snap.blocks[0].id, "plan:msg-1");
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Done);
        assert_eq!(snap.blocks[0].description.as_deref(), Some("0/1"));

        // Updating the same plan replaces the block and refreshes the progress
        // summary (`completed/total`, REQ-043).
        let updated = AgentStreamEvent::Plan(PlanEventData {
            session_id: None,
            entries: vec![
                serde_json::json!({"content": "a", "status": "completed"}),
                serde_json::json!({"content": "b", "status": "in_progress"}),
                serde_json::json!({"content": "c", "status": "pending"}),
            ],
        });
        plan.observe(&updated);
        let snap = plan.snapshot();
        assert_eq!(snap.blocks.len(), 1, "one task_plan block per turn");
        assert_eq!(snap.blocks[0].description.as_deref(), Some("1/3"));

        let mut note = new_tracker();
        let snap = observe_and_poll(&mut note, text("Working on it")).unwrap();
        assert_eq!(snap.header.title_kind, HeaderTitleKind::Working);
        assert_eq!(snap.header.title_source, TitleSource::TextNote);
        let snap = observe_and_poll(&mut note, text(" more"));
        // Content-only update is throttled: no snapshot.
        assert!(snap.is_none());
        assert_eq!(note.snapshot().blocks[0].description.as_deref(), None);
    }

    #[test]
    fn header_fallback_working_without_blocks() {
        let mut tracker = new_tracker();
        let snap = observe_and_poll(&mut tracker, AgentStreamEvent::Start(Default::default())).unwrap();
        assert_eq!(snap.header.title_kind, HeaderTitleKind::Working);
        assert_eq!(snap.header.title_source, TitleSource::Fallback);
        assert_eq!(snap.header.step_count, 0);
    }

    #[test]
    fn tool_status_mapping_and_block_order() {
        let mut tracker = new_tracker();
        observe_and_poll(&mut tracker, tool_running("c1", "Read", Some(read_label("a.rs"))));
        let snap = observe_and_poll(&mut tracker, tool_running("c2", "Bash", None)).unwrap();
        // Two concurrently running tools auto-group into parallel:1.
        assert_eq!(snap.blocks.len(), 1);
        assert_eq!(snap.blocks[0].id, "parallel:1");
        assert_eq!(snap.blocks[0].kind, TurnActivityBlockKind::ToolGroup);
        assert_eq!(snap.blocks[0].group_kind, Some(ToolGroupKind::ParallelTasks));
        assert_eq!(snap.blocks[0].children.len(), 2);
        assert_eq!(snap.blocks[0].children[0].id, "c1");
        assert_eq!(snap.blocks[0].children[1].id, "c2");

        let snap = observe_and_poll(&mut tracker, tool_done("c1", ToolCallStatus::Completed)).unwrap();
        assert_eq!(snap.blocks[0].children[0].status, TurnActivityBlockStatus::Done);
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Running);
        let snap = observe_and_poll(&mut tracker, tool_done("c2", ToolCallStatus::Error)).unwrap();
        assert_eq!(snap.blocks[0].children[1].status, TurnActivityBlockStatus::Failed);
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Failed);
        assert_eq!(snap.header.counts.failed, 1);
        assert_eq!(snap.header.counts.done, 1);
        assert_eq!(snap.header.step_count, 2);
    }

    fn background_task_progress(task_id: &str) -> ToolProgress {
        ToolProgress::BackgroundTask {
            task_kind: SourceBgKind::BgTask,
            task_id: task_id.into(),
            description: Some("run tests".into()),
            elapsed_ms: 0,
            subagent: None,
            note: None,
        }
    }

    fn bg_tool_running(call_id: &str, task_id: &str) -> AgentStreamEvent {
        let mut event = tool_running(call_id, "ExecCommand", None);
        if let AgentStreamEvent::ToolCall(data) = &mut event {
            data.progress = Some(background_task_progress(task_id));
        }
        event
    }

    fn bg_workflow_card(call_id: &str, task_id: &str, status: ToolCallStatus) -> AgentStreamEvent {
        AgentStreamEvent::WorkflowProgress(WorkflowProgressData {
            card: ToolCallEventData {
                call_id: call_id.into(),
                name: "ExecCommand".into(),
                args: serde_json::Value::Null,
                status,
                input: None,
                output: None,
                description: Some(format!("run tests · bg task {task_id} · 00:01")),
                parent_call_id: None,
                image: None,
                label: None,
                progress: Some(background_task_progress(task_id)),
                file_changes: None,
            },
            agents: vec![],
            settle_only: false,
        })
    }

    fn step(
        clock: &FakeClock,
        tracker: &mut TurnActivityTracker,
        advance_ms: i64,
        event: AgentStreamEvent,
    ) -> TurnActivity {
        clock.advance(advance_ms);
        tracker.observe(&event);
        tracker.snapshot()
    }

    fn block_by_id<'a>(snap: &'a TurnActivity, id: &str) -> &'a TurnActivityBlock {
        snap.blocks
            .iter()
            .find(|b| b.id == id)
            .unwrap_or_else(|| panic!("missing block {id}"))
    }

    fn parallel_groups(snap: &TurnActivity) -> Vec<&TurnActivityBlock> {
        snap.blocks
            .iter()
            .filter(|b| {
                b.kind == TurnActivityBlockKind::ToolGroup && b.group_kind == Some(ToolGroupKind::ParallelTasks)
            })
            .collect()
    }

    // P5-1458 A2: a background-task tool-call shell never joins or seeds a
    // parallel group; its `bg:` block still hangs off it as before.
    #[test]
    fn background_task_tool_call_is_not_grouped() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock.clone());
        let _ = step(&clock, &mut tracker, 0, tool_running("c-plain", "Bash", None));
        let _ = step(&clock, &mut tracker, 100, bg_tool_running("c-bg", "b-task-1"));
        let snap = tracker.snapshot();
        assert!(
            parallel_groups(&snap).is_empty(),
            "background shell must not form or join a parallel group: {:?}",
            snap.blocks
        );
        assert_eq!(block_by_id(&snap, "c-bg").parent_id, None);
        assert_eq!(block_by_id(&snap, "c-plain").parent_id, None);
        let bg = block_by_id(&snap, "bg:b-task-1");
        assert_eq!(bg.kind, TurnActivityBlockKind::BackgroundTask);
        assert_eq!(
            bg.parent_id.as_deref(),
            Some("c-bg"),
            "bg row still hangs off its shell"
        );
    }

    // P5-1458 A1 + A2: a long-running background task can no longer keep an
    // open group and swallow later serial tools; same-batch plain tools still
    // group among themselves.
    #[test]
    fn long_running_background_task_does_not_swallow_later_serial_tools() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock.clone());
        let _ = step(&clock, &mut tracker, 0, bg_tool_running("c-bg", "b-long"));
        let snap = tracker.snapshot();
        assert_eq!(block_by_id(&snap, "c-bg").status, TurnActivityBlockStatus::Running);

        let _ = step(&clock, &mut tracker, 482, tool_running("c-b", "Bash", None));
        let snap = tracker.snapshot();
        assert!(
            parallel_groups(&snap).is_empty(),
            "a background shell and a same-batch tool must not group together"
        );

        let _ = step(&clock, &mut tracker, 184, tool_running("c-c", "Read", None));
        let snap = tracker.snapshot();
        let groups = parallel_groups(&snap);
        assert_eq!(groups.len(), 1);
        assert_eq!(
            groups[0].children.iter().map(|c| c.id.as_str()).collect::<Vec<_>>(),
            vec!["c-b", "c-c"],
            "same-batch plain tools group without the background shell"
        );

        // +12s serial tool: outside the join window, must stay top-level even
        // though the group is still open (c-b / c-c running).
        let _ = step(&clock, &mut tracker, 12_000, tool_running("c-d", "Bash", None));
        let snap = tracker.snapshot();
        assert_eq!(block_by_id(&snap, "c-d").parent_id, None);

        // A failed serial tool and the background task settling must not
        // affect the parallel group's status.
        let _ = step(&clock, &mut tracker, 500, tool_done("c-d", ToolCallStatus::Error));
        let _ = step(&clock, &mut tracker, 100, tool_done("c-bg", ToolCallStatus::Completed));
        let snap = tracker.snapshot();
        assert_eq!(block_by_id(&snap, "c-bg").parent_id, None);
        assert_eq!(block_by_id(&snap, "c-bg").status, TurnActivityBlockStatus::Done);
        assert_eq!(block_by_id(&snap, "c-d").status, TurnActivityBlockStatus::Failed);
        let group = parallel_groups(&snap).into_iter().next().unwrap();
        assert_eq!(group.children.len(), 2);
        assert_ne!(
            group.status,
            TurnActivityBlockStatus::Failed,
            "a failed serial tool must not fail the parallel group"
        );

        let _ = step(&clock, &mut tracker, 100, tool_done("c-b", ToolCallStatus::Completed));
        let _ = step(&clock, &mut tracker, 100, tool_done("c-c", ToolCallStatus::Completed));
        let snap = tracker.snapshot();
        assert_eq!(parallel_groups(&snap)[0].status, TurnActivityBlockStatus::Done);
    }

    #[test]
    fn same_batch_parallel_tools_still_group() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock.clone());
        let _ = step(&clock, &mut tracker, 0, tool_running("a", "Read", None));
        let _ = step(&clock, &mut tracker, 300, tool_running("b", "Read", None));
        let _ = step(&clock, &mut tracker, 500, tool_running("c", "Read", None));
        let snap = tracker.snapshot();
        let groups = parallel_groups(&snap);
        assert_eq!(groups.len(), 1);
        assert_eq!(
            groups[0].children.iter().map(|c| c.id.as_str()).collect::<Vec<_>>(),
            vec!["a", "b", "c"]
        );
        let _ = step(&clock, &mut tracker, 100, tool_done("a", ToolCallStatus::Completed));
        let _ = step(&clock, &mut tracker, 100, tool_done("b", ToolCallStatus::Completed));
        let snap = tracker.snapshot();
        assert_eq!(parallel_groups(&snap)[0].status, TurnActivityBlockStatus::Running);
        let _ = step(&clock, &mut tracker, 100, tool_done("c", ToolCallStatus::Error));
        let snap = tracker.snapshot();
        assert_eq!(
            parallel_groups(&snap)[0].status,
            TurnActivityBlockStatus::Failed,
            "aggregate_group_status semantics stay unchanged"
        );
    }

    #[test]
    fn serial_tools_after_group_closed_stay_top_level() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock.clone());
        let _ = step(&clock, &mut tracker, 0, tool_running("g1", "Read", None));
        let _ = step(&clock, &mut tracker, 100, tool_running("g2", "Read", None));
        let _ = step(&clock, &mut tracker, 100, tool_done("g1", ToolCallStatus::Completed));
        let _ = step(&clock, &mut tracker, 100, tool_done("g2", ToolCallStatus::Completed));
        let snap = tracker.snapshot();
        assert_eq!(parallel_groups(&snap)[0].status, TurnActivityBlockStatus::Done);
        let _ = step(&clock, &mut tracker, 12_000, tool_running("s1", "Bash", None));
        let _ = step(&clock, &mut tracker, 100, tool_done("s1", ToolCallStatus::Completed));
        let snap = tracker.snapshot();
        assert_eq!(block_by_id(&snap, "s1").parent_id, None);
        assert_eq!(parallel_groups(&snap).len(), 1);
    }

    // P5-1458 A2 (real aionrs order): the launch ToolCall frame has no progress
    // yet, so a same-batch partner can group with it before the background card
    // arrives. Once the card marks the shell as a background task, the shell is
    // detached and a singleton group is dissolved.
    #[test]
    fn background_task_card_detaches_shell_grouped_before_progress_known() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock.clone());
        let _ = step(&clock, &mut tracker, 0, tool_running("c-bg", "ExecCommand", None));
        let _ = step(&clock, &mut tracker, 50, tool_running("c-other", "Read", None));
        let snap = tracker.snapshot();
        assert_eq!(
            parallel_groups(&snap).len(),
            1,
            "grouped before the background card arrived"
        );

        let _ = step(
            &clock,
            &mut tracker,
            50,
            bg_workflow_card("c-bg", "b-real", ToolCallStatus::Running),
        );
        let snap = tracker.snapshot();
        assert!(
            parallel_groups(&snap).is_empty(),
            "the one-child parallel group is dissolved: {:?}",
            snap.blocks
        );
        assert_eq!(block_by_id(&snap, "c-bg").parent_id, None);
        assert_eq!(block_by_id(&snap, "c-other").parent_id, None);

        let _ = step(&clock, &mut tracker, 50, tool_running("c-late", "Read", None));
        let snap = tracker.snapshot();
        let groups = parallel_groups(&snap);
        assert_eq!(groups.len(), 1);
        assert_eq!(
            groups[0].children.iter().map(|c| c.id.as_str()).collect::<Vec<_>>(),
            vec!["c-other", "c-late"],
            "the background shell is never used as a running partner"
        );
        assert_eq!(block_by_id(&snap, "c-bg").parent_id, None);
    }

    // P5-1458 A1/A2 guard for the ToolGroup-entry path: no timestamps per entry,
    // so a stale open group is not reused, and background shells are not attached.
    // REQ-035 G1: Subagent kind + subagent_count survive the wire → TurnActivity
    // block mapping (the mapping of SourceStepKind is exhaustive).
    #[test]
    fn subagent_label_maps_into_turn_activity_block() {
        let mut tracker = new_tracker();
        let mut event = tool_running("sub-1", "subagent: File Counter", None);
        if let AgentStreamEvent::ToolCall(data) = &mut event {
            data.label = Some(SourceLabel {
                kind: SourceStepKind::Subagent,
                detail: Some("File Counter".into()),
                detail_source: None,
                task_id: None,
                status: None,
                action_count: None,
                subagent_count: Some(2),
            });
        }
        let snap = observe_and_poll(&mut tracker, event).unwrap();
        let block = snap.blocks.iter().find(|b| b.id == "sub-1").unwrap();
        let label = block.label.as_ref().expect("label");
        assert_eq!(label.kind, ToolStepKind::Subagent);
        assert_eq!(label.detail.as_deref(), Some("File Counter"));
        assert_eq!(label.subagent_count, Some(2));
        let json = serde_json::to_value(&snap).unwrap();
        let sub = json["blocks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|b| b["id"] == "sub-1")
            .unwrap();
        assert_eq!(sub["label"]["kind"], "subagent");
        assert_eq!(sub["label"]["subagent_count"], 2);
    }

    #[test]
    fn tool_group_entries_do_not_reuse_stale_group_or_attach_background_shell() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock.clone());
        let _ = step(&clock, &mut tracker, 0, tool_running("a", "Read", None));
        let _ = step(&clock, &mut tracker, 100, tool_running("b", "Read", None));
        assert_eq!(parallel_groups(&tracker.snapshot()).len(), 1);

        clock.advance(5_000);
        tracker.observe(&AgentStreamEvent::ToolGroup(vec![ToolGroupEntry {
            call_id: "g-entry".into(),
            name: "run".into(),
            status: ToolGroupStatus::Executing,
            description: None,
            progress: None,
            file_changes: None,
        }]));
        let snap = tracker.snapshot();
        let groups = parallel_groups(&snap);
        assert_eq!(groups.len(), 2, "the stale open group is not reused");
        let fresh = groups.iter().find(|g| g.id != "parallel:1").unwrap();
        assert_eq!(
            fresh.children.iter().map(|c| c.id.as_str()).collect::<Vec<_>>(),
            vec!["g-entry"]
        );

        let bg_clock = FakeClock::new(1_000);
        let mut bg_tracker = tracker_with(bg_clock.clone());
        let _ = step(&bg_clock, &mut bg_tracker, 0, bg_tool_running("c-bg", "b-grp"));
        bg_tracker.observe(&AgentStreamEvent::ToolGroup(vec![ToolGroupEntry {
            call_id: "c-bg".into(),
            name: "ExecCommand".into(),
            status: ToolGroupStatus::Executing,
            description: None,
            progress: None,
            file_changes: None,
        }]));
        let snap = bg_tracker.snapshot();
        assert!(
            parallel_groups(&snap).is_empty(),
            "an all-background ToolGroup event must not create a parallel group"
        );
        assert_eq!(block_by_id(&snap, "c-bg").parent_id, None);
    }

    // P5-1458 replay fixture: SCALED, desensitized shape of turn
    // 811124ce/turn_cba899a9 (not the full snapshot).
    // Real snapshot: 27 tools collapsed into one parallel group (26 done +
    // 1 failed), background child 319899ms (5m19.9s), same-batch +482/+666ms,
    // first later serial tool +12468ms, failed step 4.7s, ~23 later serial
    // steps.
    // This fixture (scaled): 18 blocks = 17 tool calls + 1 parallel group
    // container; 1 background shell (ends at +289656ms = ~4m49.7s) + 2
    // same-batch tools (+482/+666ms) + 14 later serial tools (c-4, c-5 and the
    // trailing run c-s0..c-s11 = 12 steps); first later serial tool at
    // +12366ms (~11884ms after the group starts); one failed step after 4.7s.
    // Expected after the fix: only the same-batch pair forms a parallel group;
    // the failed serial step stays on its own row and never fails a group.
    #[test]
    fn replayed_turn_with_long_background_task_does_not_form_one_parallel_group() {
        let clock = FakeClock::new(10_000);
        let mut tracker = tracker_with(clock.clone());
        // Launch frame (progress unknown) then the background card updates it.
        let _ = step(&clock, &mut tracker, 0, tool_running("c-bg", "ExecCommand", None));
        let _ = step(
            &clock,
            &mut tracker,
            1,
            bg_workflow_card("c-bg", "b91plkzo", ToolCallStatus::Running),
        );
        let _ = step(&clock, &mut tracker, 481, tool_running("c-2", "Bash", None));
        let _ = step(&clock, &mut tracker, 184, tool_running("c-3", "Read", None));
        let _ = step(&clock, &mut tracker, 1_400, tool_done("c-2", ToolCallStatus::Completed));
        let _ = step(&clock, &mut tracker, 2_300, tool_done("c-3", ToolCallStatus::Completed));
        // First later serial tool at +12366ms (c-4); c-5 fails after 4.7s.
        let _ = step(&clock, &mut tracker, 8_000, tool_running("c-4", "Bash", None));
        let _ = step(&clock, &mut tracker, 500, tool_done("c-4", ToolCallStatus::Completed));
        let _ = step(&clock, &mut tracker, 90, tool_running("c-5", "Bash", None));
        let _ = step(&clock, &mut tracker, 4_700, tool_done("c-5", ToolCallStatus::Error));
        for index in 0..12 {
            let id = format!("c-s{index}");
            let _ = step(&clock, &mut tracker, 5_000, tool_running(&id, "Bash", None));
            let _ = step(&clock, &mut tracker, 1_000, tool_done(&id, ToolCallStatus::Completed));
        }
        // Background task settles at +289656ms (scaled from 319899ms).
        let _ = step(
            &clock,
            &mut tracker,
            200_000,
            bg_workflow_card("c-bg", "b91plkzo", ToolCallStatus::Completed),
        );
        let snap = tracker.snapshot();
        let groups = parallel_groups(&snap);
        assert_eq!(
            groups.len(),
            1,
            "only the same-batch pair forms a parallel group: {:?}",
            groups
                .iter()
                .map(|g| (g.id.clone(), g.children.len()))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            groups[0].children.iter().map(|c| c.id.as_str()).collect::<Vec<_>>(),
            vec!["c-2", "c-3"]
        );
        assert_eq!(
            groups[0].status,
            TurnActivityBlockStatus::Done,
            "the failed serial step must not fail the group"
        );
        assert_eq!(block_by_id(&snap, "c-bg").parent_id, None);
        assert_eq!(block_by_id(&snap, "c-bg").status, TurnActivityBlockStatus::Done);
        assert_eq!(block_by_id(&snap, "c-5").parent_id, None);
        assert_eq!(block_by_id(&snap, "c-5").status, TurnActivityBlockStatus::Failed);
        for index in 0..12 {
            let id = format!("c-s{index}");
            assert_eq!(block_by_id(&snap, &id).parent_id, None, "{id} must stay top-level");
        }
        assert!(groups.iter().all(|g| g.children.len() == 2));
    }

    #[test]
    fn canceled_tool_maps_to_stopped() {
        let mut tracker = new_tracker();
        observe_and_poll(&mut tracker, tool_running("c1", "Bash", None));
        let snap = observe_and_poll(&mut tracker, tool_done("c1", ToolCallStatus::Canceled)).unwrap();
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Stopped);
        assert_eq!(snap.blocks[0].ended_at_ms, Some(1_000));
    }

    /// REQ-035 low items 3/4: the activity DTO phase keeps optional `index` /
    /// `title` instead of fabricating values during source→wire conversion.
    #[test]
    fn convert_phase_preserves_optional_index_and_title() {
        let phase = SrcPhase {
            index: None,
            title: Some("Adhoc".into()),
            done: 0,
            known: 1,
        };
        let wire = convert_phase(&phase);
        assert_eq!(wire.index, None);
        assert_eq!(wire.title.as_deref(), Some("Adhoc"));

        let missing = SrcPhase {
            index: None,
            title: None,
            done: 0,
            known: 1,
        };
        let wire = convert_phase(&missing);
        let value = serde_json::to_value(&wire).unwrap();
        assert!(value.get("index").is_none(), "absent index omitted: {value}");
        assert!(value.get("title").is_none(), "absent title omitted: {value}");
    }

    #[test]
    fn plan_subagent_background_permission_blocks() {
        let mut tracker = new_tracker();
        let snap = observe_and_poll(
            &mut tracker,
            AgentStreamEvent::Permission(serde_json::json!({
                "request_id": "perm-1",
                "title": "Write file"
            })),
        )
        .unwrap();
        assert_eq!(snap.status, TurnActivityStatus::Blocked);
        assert_eq!(snap.header.title_kind, HeaderTitleKind::WaitingApproval);
        assert_eq!(snap.blocks[0].id, "perm:perm-1");
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Blocked);

        // M3: subsequent agent output must NOT fabricate an allow/done state.
        let snap = observe_and_poll(&mut tracker, text("continuing")).unwrap();
        assert_eq!(snap.status, TurnActivityStatus::Blocked);
        assert_eq!(snap.header.title_kind, HeaderTitleKind::WaitingApproval);
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Blocked);
        // An explicit denial resolves it to Denied.
        tracker.resolve_permission("perm-1", false);
        let snap = tracker.poll().unwrap();
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Denied);
        assert_eq!(snap.status, TurnActivityStatus::Running);
        // Terminal Finish while still pending leaves the permission Blocked (not Done).
        let mut unresolved = new_tracker();
        observe_and_poll(
            &mut unresolved,
            AgentStreamEvent::Permission(serde_json::json!({"request_id": "p2"})),
        );
        let snap = observe_and_poll(&mut unresolved, AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Blocked);
        assert_eq!(snap.status, TurnActivityStatus::Done);
        assert_eq!(snap.header.counts.blocked, 1);

        // Background task progress.
        let mut bg = new_tracker();
        let mut event = tool_running("c1", "Bash", None);
        if let AgentStreamEvent::ToolCall(data) = &mut event {
            data.progress = Some(ToolProgress::BackgroundTask {
                task_kind: SourceBgKind::BgTask,
                task_id: "task-9".into(),
                description: Some("Sleep 15".into()),
                elapsed_ms: 900,
                subagent: None,
                note: None,
            });
        }
        let snap = observe_and_poll(&mut bg, event).unwrap();
        let bg_block = snap
            .blocks
            .iter()
            .find(|b| b.id == "bg:task-9")
            .expect("background task block");
        assert_eq!(bg_block.kind, TurnActivityBlockKind::BackgroundTask);
        assert_eq!(bg_block.parent_id.as_deref(), Some("c1"));
        assert!(matches!(
            bg_block.progress,
            Some(ActivityProgress::Tool(ActivityToolProgress::BackgroundTask { .. }))
        ));

        // Workflow group + subagent children.
        let mut wf = new_tracker();
        let card = ToolCallEventData {
            call_id: "wf-1".into(),
            name: "Workflow".into(),
            args: serde_json::Value::Null,
            status: ToolCallStatus::Running,
            input: None,
            output: None,
            description: None,
            parent_call_id: None,
            image: None,
            label: None,
            progress: Some(ToolProgress::Workflow {
                phase: Some(SrcPhase {
                    index: Some(1),
                    title: Some("Run".into()),
                    done: 0,
                    known: 1,
                }),
                agent_label: None,
                agents_count: 1,
                tokens: None,
                elapsed_ms: 100,
                phases: vec![SrcPhase {
                    index: Some(1),
                    title: Some("Run".into()),
                    done: 0,
                    known: 1,
                }],
                agents: vec![SrcAgent {
                    label: Some("run:A".into()),
                    model: Some("opus".into()),
                    done: false,
                    tokens: None,
                    tool_calls: None,
                    last_tool: None,
                    duration_ms: None,
                    phase_index: None,
                    phase_title: None,
                }],
            }),
            file_changes: None,
        };
        let snap = observe_and_poll(
            &mut wf,
            AgentStreamEvent::WorkflowProgress(WorkflowProgressData {
                card,
                agents: vec![],
                settle_only: false,
            }),
        )
        .unwrap();
        let group = &snap.blocks[0];
        assert_eq!(group.id, "wf-1");
        assert_eq!(group.kind, TurnActivityBlockKind::ToolGroup);
        assert_eq!(group.group_kind, Some(ToolGroupKind::Workflow));
        assert_eq!(group.children.len(), 1);
        let child = &group.children[0];
        assert_eq!(child.kind, TurnActivityBlockKind::Subagent);
        assert_eq!(child.id, "subagent:wf-1:0");
        assert_eq!(child.title_text.as_deref(), Some("run:A"));
        assert_eq!(child.status, TurnActivityBlockStatus::Running);
        assert!(
            child.subagent.is_none(),
            "legacy workflow-roster subagent blocks stay without metadata"
        );
        assert!(
            bg_block.subagent.is_none(),
            "ordinary background tasks never carry subagent metadata"
        );
    }

    // REQ-049 2a: aionrs sub-agent metadata riding WorkflowProgress.card's
    // BackgroundTask progress lands on TurnActivityBlock.subagent, updates on
    // the terminal frame, and bounds excerpts to 1000 plain-text chars.
    #[test]
    fn subagent_progress_metadata_flows_to_turn_activity_block() {
        let mut tracker = new_tracker();
        let running_meta = TurnActivitySubagent {
            status: aionui_api_types::TurnActivitySubagentStatus::Running,
            turns: Some(1),
            tokens_in: Some(50),
            tokens_out: Some(10),
            elapsed_ms: Some(900),
            result_excerpt: None,
            error_excerpt: None,
            steps_total: None,
            parent_call_id: Some("call_spawn".into()),
            agent_type: None,
        };
        let card = |status: ToolCallStatus, elapsed_ms: u64, subagent: TurnActivitySubagent| ToolCallEventData {
            call_id: "sa_1".into(),
            name: "Spawn".into(),
            args: serde_json::json!({"name": "worker", "description": "summarize"}),
            status,
            input: None,
            output: None,
            description: Some("worker · subagent sa_1".into()),
            parent_call_id: None,
            image: None,
            label: None,
            progress: Some(ToolProgress::BackgroundTask {
                task_kind: SourceBgKind::Subagent,
                task_id: "sa_1".into(),
                description: Some("worker".into()),
                elapsed_ms,
                subagent: Some(subagent),
                note: None,
            }),
            file_changes: None,
        };
        let snap = observe_and_poll(
            &mut tracker,
            AgentStreamEvent::WorkflowProgress(WorkflowProgressData {
                card: card(ToolCallStatus::Running, 900, running_meta.clone()),
                agents: Vec::new(),
                settle_only: false,
            }),
        )
        .unwrap();
        let block = snap
            .blocks
            .iter()
            .find(|b| b.id == "sa_1")
            .expect("subagent card block");
        let meta = block.subagent.as_ref().expect("running metadata attached");
        assert_eq!(meta.status, aionui_api_types::TurnActivitySubagentStatus::Running);
        assert_eq!(meta.turns, Some(1));
        assert_eq!(meta.tokens_in, Some(50));
        assert_eq!(meta.tokens_out, Some(10));
        assert_eq!(meta.elapsed_ms, Some(900));
        assert_eq!(meta.parent_call_id.as_deref(), Some("call_spawn"));

        let long_error = "错".repeat(1_500);
        let terminal_meta = TurnActivitySubagent {
            status: aionui_api_types::TurnActivitySubagentStatus::Failed,
            turns: Some(2),
            tokens_in: Some(120),
            tokens_out: Some(48),
            elapsed_ms: Some(2_500),
            result_excerpt: None,
            error_excerpt: Some(long_error.clone()),
            steps_total: Some(7),
            parent_call_id: Some("call_spawn".into()),
            agent_type: None,
        };
        let snap = observe_and_poll(
            &mut tracker,
            AgentStreamEvent::WorkflowProgress(WorkflowProgressData {
                card: card(ToolCallStatus::Error, 2_500, terminal_meta),
                agents: Vec::new(),
                settle_only: false,
            }),
        )
        .unwrap();
        let block = snap
            .blocks
            .iter()
            .find(|b| b.id == "sa_1")
            .expect("subagent card block");
        assert_eq!(block.status, TurnActivityBlockStatus::Failed);
        assert!(block.ended_at_ms.is_some());
        let meta = block.subagent.as_ref().expect("terminal metadata attached");
        assert_eq!(meta.status, aionui_api_types::TurnActivitySubagentStatus::Failed);
        assert_eq!(meta.turns, Some(2));
        assert_eq!(meta.tokens_in, Some(120));
        assert_eq!(meta.tokens_out, Some(48));
        assert_eq!(meta.elapsed_ms, Some(2_500));
        assert_eq!(meta.steps_total, Some(7));
        let excerpt = meta.error_excerpt.as_deref().expect("error excerpt");
        assert_eq!(excerpt.chars().count(), aionui_api_types::SUBAGENT_EXCERPT_MAX_CHARS);
        assert!(excerpt.ends_with('…'));
        assert!(meta.result_excerpt.is_none());
    }

    #[test]
    fn background_task_subagent_metadata_via_tool_call_path() {
        let mut tracker = new_tracker();
        let mut event = tool_running("spawn-call", "Spawn", None);
        if let AgentStreamEvent::ToolCall(data) = &mut event {
            data.progress = Some(ToolProgress::BackgroundTask {
                task_kind: SourceBgKind::Subagent,
                task_id: "sa_bg".into(),
                description: Some("worker".into()),
                elapsed_ms: 300,
                note: None,
                subagent: Some(TurnActivitySubagent {
                    status: aionui_api_types::TurnActivitySubagentStatus::Completed,
                    turns: Some(1),
                    tokens_in: Some(5),
                    tokens_out: Some(2),
                    elapsed_ms: Some(300),
                    result_excerpt: Some("done".into()),
                    error_excerpt: None,
                    steps_total: None,
                    parent_call_id: Some("spawn-call".into()),
                    agent_type: None,
                }),
            });
        }
        let snap = observe_and_poll(&mut tracker, event).unwrap();
        let block = snap
            .blocks
            .iter()
            .find(|b| b.id == "bg:sa_bg")
            .expect("background task block");
        let meta = block
            .subagent
            .as_ref()
            .expect("metadata attached via background task path");
        assert_eq!(meta.status, aionui_api_types::TurnActivitySubagentStatus::Completed);
        assert_eq!(meta.result_excerpt.as_deref(), Some("done"));
    }

    #[test]
    fn subagent_block_keeps_agent_type_from_background_update() {
        let mut tracker = new_tracker();
        let card = ToolCallEventData {
            call_id: "sa_fork".into(),
            name: "Spawn".into(),
            args: serde_json::json!({"name": "worker", "description": "fork task"}),
            status: ToolCallStatus::Running,
            input: None,
            output: None,
            description: Some("worker · subagent sa_fork".into()),
            parent_call_id: None,
            image: None,
            label: None,
            progress: Some(ToolProgress::BackgroundTask {
                task_kind: SourceBgKind::Subagent,
                task_id: "sa_fork".into(),
                description: Some("worker".into()),
                elapsed_ms: 10,
                note: None,
                subagent: Some(TurnActivitySubagent {
                    status: aionui_api_types::TurnActivitySubagentStatus::Running,
                    turns: Some(1),
                    tokens_in: None,
                    tokens_out: None,
                    elapsed_ms: None,
                    result_excerpt: None,
                    error_excerpt: None,
                    steps_total: None,
                    parent_call_id: Some("call_spawn".into()),
                    agent_type: Some("fork".into()),
                }),
            }),
            file_changes: None,
        };
        let snap = observe_and_poll(
            &mut tracker,
            AgentStreamEvent::WorkflowProgress(WorkflowProgressData {
                card,
                agents: Vec::new(),
                settle_only: false,
            }),
        )
        .unwrap();
        let block = snap.blocks.iter().find(|b| b.id == "sa_fork").expect("subagent block");
        let meta = block.subagent.as_ref().expect("subagent metadata");
        assert_eq!(meta.agent_type.as_deref(), Some("fork"));
        let value = serde_json::to_value(block.subagent.as_ref().unwrap()).unwrap();
        assert_eq!(value["agent_type"], "fork");
    }

    #[test]
    fn subagent_block_keeps_agent_type_from_tool_call_progress() {
        let mut tracker = new_tracker();
        let mut event = tool_running("spawn-fork", "Spawn", None);
        if let AgentStreamEvent::ToolCall(data) = &mut event {
            data.progress = Some(ToolProgress::BackgroundTask {
                task_kind: SourceBgKind::Subagent,
                task_id: "sa_fork_bg".into(),
                description: Some("worker".into()),
                elapsed_ms: 50,
                note: None,
                subagent: Some(TurnActivitySubagent {
                    status: aionui_api_types::TurnActivitySubagentStatus::Running,
                    turns: None,
                    tokens_in: None,
                    tokens_out: None,
                    elapsed_ms: Some(50),
                    result_excerpt: None,
                    error_excerpt: None,
                    steps_total: None,
                    parent_call_id: Some("spawn-fork".into()),
                    agent_type: Some("  fork  ".into()),
                }),
            });
        }
        let snap = observe_and_poll(&mut tracker, event).unwrap();
        let block = snap
            .blocks
            .iter()
            .find(|b| b.id == "bg:sa_fork_bg")
            .expect("background task block");
        let meta = block.subagent.as_ref().expect("subagent metadata");
        assert_eq!(meta.agent_type.as_deref(), Some("fork"));
    }

    #[test]
    fn subagent_without_agent_type_serializes_without_field() {
        let mut tracker = new_tracker();
        let mut event = tool_running("spawn-plain", "Spawn", None);
        if let AgentStreamEvent::ToolCall(data) = &mut event {
            data.progress = Some(ToolProgress::BackgroundTask {
                task_kind: SourceBgKind::Subagent,
                task_id: "sa_plain".into(),
                description: Some("worker".into()),
                elapsed_ms: 20,
                note: None,
                subagent: Some(TurnActivitySubagent {
                    status: aionui_api_types::TurnActivitySubagentStatus::Completed,
                    turns: None,
                    tokens_in: None,
                    tokens_out: None,
                    elapsed_ms: Some(20),
                    result_excerpt: None,
                    error_excerpt: None,
                    steps_total: None,
                    parent_call_id: None,
                    agent_type: None,
                }),
            });
        }
        let snap = observe_and_poll(&mut tracker, event).unwrap();
        let block = snap
            .blocks
            .iter()
            .find(|b| b.id == "bg:sa_plain")
            .expect("background task block");
        let value = serde_json::to_value(&block.subagent).unwrap();
        assert!(
            value.get("agent_type").is_none(),
            "None agent_type must be omitted from snapshots: {value}"
        );
        // Legacy snapshot payload without the field deserializes to None.
        let old: TurnActivitySubagent = serde_json::from_value(serde_json::json!({"status": "completed"})).unwrap();
        assert_eq!(old.agent_type, None);
    }

    #[test]
    fn confirmation_block_id_aligns_with_call_id() {
        use aionui_ai_agent::protocol::events::AcpPermissionEventData;
        let mut tracker = new_tracker();
        let confirmation = aionui_common::Confirmation {
            id: "conf-random".into(),
            call_id: "call-9".into(),
            title: Some("Bash wants to use: Bash".into()),
            action: Some("Bash".into()),
            description: "run".into(),
            command_type: Some("Bash".into()),
            questions: None,
            plan: None,
            options: Vec::new(),
            elicitation: None,
        };
        let snap = observe_and_poll(
            &mut tracker,
            AgentStreamEvent::AcpPermission(AcpPermissionEventData::Confirmation(confirmation)),
        )
        .unwrap();
        assert_eq!(snap.blocks[0].id, "perm:call-9");
        // confirm(call_id) resolution resolves the block.
        tracker.resolve_permission("call-9", true);
        let snap = tracker.poll().unwrap();
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Done);
        assert_eq!(snap.status, TurnActivityStatus::Running);
    }

    fn permission_confirmation(title: Option<&str>, description: &str) -> aionui_common::Confirmation {
        aionui_common::Confirmation {
            id: "conf-random".into(),
            call_id: "call_1".into(),
            title: title.map(str::to_owned),
            action: Some("Edit".into()),
            description: description.into(),
            command_type: Some("edit".into()),
            questions: None,
            plan: None,
            options: Vec::new(),
            elicitation: None,
        }
    }

    #[test]
    fn acp_permission_confirmation_subagent_prefix_kept_in_title() {
        use aionui_ai_agent::protocol::events::AcpPermissionEventData;
        let mut tracker = new_tracker();
        let confirmation = permission_confirmation(Some("edit wants to use: Edit"), "[subagent worker-a] Edit file x");
        let snap = observe_and_poll(
            &mut tracker,
            AgentStreamEvent::AcpPermission(AcpPermissionEventData::Confirmation(confirmation)),
        )
        .unwrap();
        assert_eq!(snap.blocks[0].id, "perm:call_1");
        assert_eq!(
            snap.blocks[0].title_text.as_deref(),
            Some("[subagent worker-a] edit wants to use: Edit")
        );
    }

    #[test]
    fn acp_permission_confirmation_without_prefix_unchanged() {
        use aionui_ai_agent::protocol::events::AcpPermissionEventData;
        let mut tracker = new_tracker();
        let confirmation = permission_confirmation(Some("edit wants to use: Edit"), "Edit file");
        let snap = observe_and_poll(
            &mut tracker,
            AgentStreamEvent::AcpPermission(AcpPermissionEventData::Confirmation(confirmation)),
        )
        .unwrap();
        assert_eq!(snap.blocks[0].title_text.as_deref(), Some("edit wants to use: Edit"));
    }

    #[test]
    fn acp_permission_confirmation_no_title_uses_description() {
        use aionui_ai_agent::protocol::events::AcpPermissionEventData;
        let mut tracker = new_tracker();
        let confirmation = permission_confirmation(None, "[subagent worker-a] Edit file x");
        let snap = observe_and_poll(
            &mut tracker,
            AgentStreamEvent::AcpPermission(AcpPermissionEventData::Confirmation(confirmation)),
        )
        .unwrap();
        assert_eq!(
            snap.blocks[0].title_text.as_deref(),
            Some("[subagent worker-a] Edit file x"),
            "description already carries the prefix and must not be doubled"
        );
    }

    #[test]
    fn acp_permission_subagent_label_malformed_ignored() {
        use aionui_ai_agent::protocol::events::AcpPermissionEventData;
        for description in ["[subagent", "[subagent a", "[subagent ] x"] {
            let mut tracker = new_tracker();
            let confirmation = permission_confirmation(Some("plain title"), description);
            let snap = observe_and_poll(
                &mut tracker,
                AgentStreamEvent::AcpPermission(AcpPermissionEventData::Confirmation(confirmation)),
            )
            .unwrap();
            assert_eq!(
                snap.blocks[0].title_text.as_deref(),
                Some("plain title"),
                "{description}"
            );
        }
    }

    #[test]
    fn acp_permission_confirmation_subagent_title_truncated_to_max() {
        use aionui_ai_agent::protocol::events::AcpPermissionEventData;
        let long_title = format!("edit wants to use: {}", "x".repeat(300));
        let mut tracker = new_tracker();
        let confirmation = permission_confirmation(Some(&long_title), "[subagent worker-a] Edit file x");
        let snap = observe_and_poll(
            &mut tracker,
            AgentStreamEvent::AcpPermission(AcpPermissionEventData::Confirmation(confirmation)),
        )
        .unwrap();
        let title = snap.blocks[0].title_text.as_deref().unwrap_or_default();
        assert!(
            title.chars().count() <= MAX_HEADER_TITLE_TEXT,
            "title must be bounded to {MAX_HEADER_TITLE_TEXT} chars, got {}",
            title.chars().count()
        );
        assert!(title.starts_with("[subagent worker-a] edit wants to use:"));
    }

    #[test]
    fn resolve_permission_after_terminal_or_duplicate_is_noop() {
        let mut tracker = new_tracker();
        observe_and_poll(
            &mut tracker,
            AgentStreamEvent::Permission(serde_json::json!({"request_id": "p-late"})),
        );
        let done = observe_and_poll(&mut tracker, AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        assert_eq!(done.blocks[0].status, TurnActivityBlockStatus::Blocked);
        let revision_before = done.revision;
        let snapshot_before = done.clone();
        // Late decision after terminal: must not flip block/counts or bump revision.
        tracker.resolve_permission("p-late", false);
        assert!(tracker.poll().is_none());
        let after = tracker.snapshot();
        assert_eq!(after.revision, snapshot_before.revision);
        assert_eq!(after.revision, revision_before);
        assert_eq!(after.blocks[0].status, TurnActivityBlockStatus::Blocked);
        assert_eq!(after.header.counts.blocked, 1);

        // Duplicate resolution before terminal: allow then deny stays Done.
        let mut dup = new_tracker();
        observe_and_poll(
            &mut dup,
            AgentStreamEvent::Permission(serde_json::json!({"request_id": "p-dup"})),
        );
        dup.resolve_permission("p-dup", true);
        let snap = dup.poll().unwrap();
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Done);
        let rev = snap.revision;
        dup.resolve_permission("p-dup", false);
        assert!(dup.poll().is_none(), "duplicate resolution must not emit");
        assert_eq!(dup.snapshot().blocks[0].status, TurnActivityBlockStatus::Done);
        assert_eq!(dup.revision(), rev);
    }

    #[test]
    fn cancel_permission_marks_stopped_and_restores_running() {
        let mut tracker = new_tracker();
        observe_and_poll(
            &mut tracker,
            AgentStreamEvent::Permission(serde_json::json!({"request_id": "p-cancel"})),
        );
        assert_eq!(tracker.snapshot().status, TurnActivityStatus::Blocked);

        tracker.cancel_permission("p-cancel");
        let snap = tracker.poll().unwrap();
        assert_eq!(snap.blocks[0].id, "perm:p-cancel");
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Stopped);
        assert!(snap.blocks[0].ended_at_ms.is_some());
        assert_eq!(snap.status, TurnActivityStatus::Running);
        assert_ne!(snap.header.title_kind, HeaderTitleKind::WaitingApproval);
        assert_eq!(snap.header.counts.stopped, 1);
        assert_eq!(snap.header.counts.blocked, 0);
        assert!(
            !tracker.pending_permissions.iter().any(|p| p == "p-cancel"),
            "cancelled permission must leave pending_permissions"
        );
    }

    #[test]
    fn cancel_permission_keeps_blocked_while_another_permission_is_pending() {
        let mut tracker = new_tracker();
        observe_and_poll(
            &mut tracker,
            AgentStreamEvent::Permission(serde_json::json!({"request_id": "p-first"})),
        );
        observe_and_poll(
            &mut tracker,
            AgentStreamEvent::Permission(serde_json::json!({"request_id": "p-second"})),
        );

        tracker.cancel_permission("p-first");
        let snap = tracker.poll().unwrap();
        let first = snap.blocks.iter().find(|b| b.id == "perm:p-first").unwrap();
        let second = snap.blocks.iter().find(|b| b.id == "perm:p-second").unwrap();
        assert_eq!(first.status, TurnActivityBlockStatus::Stopped);
        assert_eq!(second.status, TurnActivityBlockStatus::Blocked);
        assert_eq!(snap.status, TurnActivityStatus::Blocked);
        assert_eq!(snap.header.counts.stopped, 1);
        assert_eq!(snap.header.counts.blocked, 1);
    }

    #[test]
    fn cancel_permission_after_terminal_or_duplicate_is_noop() {
        let mut tracker = new_tracker();
        observe_and_poll(
            &mut tracker,
            AgentStreamEvent::Permission(serde_json::json!({"request_id": "p-late"})),
        );
        let done = observe_and_poll(&mut tracker, AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        let rev = done.revision;
        tracker.cancel_permission("p-late");
        assert!(tracker.poll().is_none());
        let after = tracker.snapshot();
        assert_eq!(after.revision, rev);
        assert_eq!(after.blocks[0].status, TurnActivityBlockStatus::Blocked);
        assert_eq!(after.header.counts.blocked, 1);

        let mut dup = new_tracker();
        observe_and_poll(
            &mut dup,
            AgentStreamEvent::Permission(serde_json::json!({"request_id": "p-dup"})),
        );
        dup.resolve_permission("p-dup", true);
        let snap = dup.poll().unwrap();
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Done);
        let rev = snap.revision;
        dup.cancel_permission("p-dup");
        assert!(dup.poll().is_none(), "cancel after allow must not emit");
        assert_eq!(dup.snapshot().blocks[0].status, TurnActivityBlockStatus::Done);
        assert_eq!(dup.revision(), rev);
    }

    #[test]
    fn cancel_permission_missing_block_clears_pending() {
        let mut tracker = new_tracker();
        tracker.pending_permissions.push("ghost".to_owned());
        tracker.status = TurnActivityStatus::Blocked;

        tracker.cancel_permission("ghost");
        assert!(tracker.pending_permissions.is_empty());
        assert_eq!(tracker.status, TurnActivityStatus::Running);
    }

    #[test]
    fn permission_resolution_and_ask_and_error() {
        let mut tracker = new_tracker();
        let snap = observe_and_poll(
            &mut tracker,
            AgentStreamEvent::Ask(serde_json::json!({
                "request_id": "ask-1",
                "questions": [{"question": "Which one?", "options": []}]
            })),
        )
        .unwrap();
        assert_eq!(snap.blocks[0].id, "perm:ask-1");
        assert_eq!(snap.blocks[0].title_text.as_deref(), Some("Which one?"));
        assert_eq!(snap.header.title_kind, HeaderTitleKind::WaitingApproval);
        tracker.resolve_permission("ask-1", false);
        let snap = tracker.poll().unwrap();
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Denied);
        assert_eq!(snap.header.counts.denied, 1);

        let mut allowed = new_tracker();
        observe_and_poll(
            &mut allowed,
            AgentStreamEvent::Permission(serde_json::json!({"request_id": "allow-1"})),
        );
        allowed.resolve_permission("allow-1", true);
        let snap = allowed.poll().unwrap();
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Done);
        assert_eq!(snap.status, TurnActivityStatus::Running);

        let mut failing = new_tracker();
        observe_and_poll(&mut failing, thinking("hmm"));
        let snap = observe_and_poll(
            &mut failing,
            AgentStreamEvent::Error(AgentStreamErrorData::legacy("boom", None)),
        )
        .unwrap();
        assert_eq!(snap.status, TurnActivityStatus::Failed);
        assert_eq!(snap.header.title_kind, HeaderTitleKind::Failed);
        assert_eq!(snap.blocks.last().unwrap().kind, TurnActivityBlockKind::Error);
        assert_eq!(snap.blocks.last().unwrap().description.as_deref(), Some("boom"));
    }

    #[test]
    fn plan_approval_block_is_keyed_like_permission_and_resolves() {
        let mut tracker = new_tracker();
        let snap = observe_and_poll(
            &mut tracker,
            AgentStreamEvent::PlanApproval(serde_json::json!({
                "request_id": "plan-1",
                "plan": "# Implementation plan\n- step 1",
                "plan_path": "/plan.md"
            })),
        )
        .unwrap();
        assert_eq!(snap.blocks[0].id, "perm:plan-1");
        assert_eq!(snap.blocks[0].kind, TurnActivityBlockKind::Permission);
        assert_eq!(snap.blocks[0].title_text.as_deref(), Some("# Implementation plan"));
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Blocked);
        assert_eq!(snap.status, TurnActivityStatus::Blocked);
        assert_eq!(snap.header.counts.blocked, 1);

        tracker.resolve_permission("plan-1", true);
        let snap = tracker.poll().unwrap();
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Done);
        assert_eq!(snap.status, TurnActivityStatus::Running);

        let mut rejected = new_tracker();
        observe_and_poll(
            &mut rejected,
            AgentStreamEvent::PlanApproval(serde_json::json!({
                "request_id": "plan-2",
                "plan": "second plan"
            })),
        );
        rejected.resolve_permission("plan-2", false);
        let snap = rejected.poll().unwrap();
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Denied);
        assert_eq!(snap.header.counts.denied, 1);
    }

    #[test]
    fn done_header_worked_for_and_completed_steps() {
        let mut no_steps = new_tracker();
        observe_and_poll(&mut no_steps, text("hello"));
        assert_eq!(no_steps.snapshot().started_at_ms, 1_000);
        let snap = observe_and_poll(&mut no_steps, AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        assert_eq!(snap.status, TurnActivityStatus::Done);
        assert_eq!(snap.header.title_kind, HeaderTitleKind::WorkedFor);
        assert_eq!(snap.header.title_source, TitleSource::Completed);
        assert_eq!(snap.ended_at_ms, Some(1_000));
        assert_eq!(snap.header.elapsed_ms, Some(0));

        let clock = FakeClock::new(1_000);
        let mut tracker2 = tracker_with(clock.clone());
        clock.advance(500);
        observe_and_poll(&mut tracker2, tool_running("c1", "Read", None));
        let snap = observe_and_poll(&mut tracker2, AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        assert_eq!(snap.header.title_kind, HeaderTitleKind::CompletedSteps);
        assert_eq!(snap.header.step_count, 1);
        assert_eq!(snap.header.elapsed_ms, Some(500));
    }

    #[test]
    fn finish_closes_open_thinking_block_into_snapshot() {
        let mut tracker = new_tracker();
        observe_and_poll(&mut tracker, thinking("still thinking"));
        let snap = observe_and_poll(&mut tracker, AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        assert_eq!(snap.status, TurnActivityStatus::Done);
        let thinking_block = snap
            .blocks
            .iter()
            .find(|b| b.kind == TurnActivityBlockKind::Thinking)
            .expect("thinking block");
        assert_eq!(thinking_block.status, TurnActivityBlockStatus::Done);
        assert_eq!(thinking_block.title_text.as_deref(), Some("still thinking"));
    }

    #[test]
    fn stopped_finish_closes_blocked_permission_and_running_group() {
        let mut tracker = new_tracker();
        observe_and_poll(
            &mut tracker,
            AgentStreamEvent::Permission(serde_json::json!({"request_id": "p1"})),
        );
        observe_and_poll(&mut tracker, tool_running("c1", "Bash", None));
        tracker.finish(TurnActivityStatus::Stopped);
        let snap = tracker.poll().unwrap();
        assert_eq!(snap.status, TurnActivityStatus::Stopped);
        assert_eq!(snap.header.title_kind, HeaderTitleKind::Stopped);
        assert_eq!(snap.header.counts.blocked, 0);
        assert_eq!(snap.header.counts.running, 0);
        assert!(snap.blocks.iter().all(|b| b.status == TurnActivityBlockStatus::Stopped));
        assert_eq!(snap.header.counts.stopped, 2);
    }

    #[test]
    fn stopped_finish_and_channel_closed() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock.clone());
        observe_and_poll(&mut tracker, tool_running("c1", "Bash", None));
        clock.advance(250);
        tracker.finish(TurnActivityStatus::Stopped);
        let snap = tracker.poll().unwrap();
        assert_eq!(snap.status, TurnActivityStatus::Stopped);
        assert_eq!(snap.header.title_kind, HeaderTitleKind::Stopped);
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Stopped);
        assert_eq!(snap.header.elapsed_ms, Some(250));
    }

    #[test]
    fn revision_is_monotonic_and_idempotent_for_duplicate_events() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock.clone());
        let first = observe_and_poll(&mut tracker, tool_running("c1", "Read", None)).unwrap();
        assert_eq!(first.revision, 1);
        assert_eq!(observe_and_poll(&mut tracker, tool_running("c1", "Read", None)), None);
        // Duplicate across throttle windows must stay idempotent (M2).
        clock.advance(1_000);
        assert_eq!(observe_and_poll(&mut tracker, tool_running("c1", "Read", None)), None);
        assert_eq!(tracker.revision(), 1);
        assert!(tracker.next_deadline_ms().is_none());

        let clock2 = FakeClock::new(1_000);
        let mut t2 = tracker_with(clock2.clone());
        let a = observe_and_poll(&mut t2, thinking("abc")).unwrap();
        assert_eq!(a.revision, 1);
        clock2.advance(250);
        let b = observe_and_poll(&mut t2, thinking("abc more")).unwrap();
        assert_eq!(b.revision, 2);
        assert!(b.revision > a.revision);
    }

    #[test]
    fn streaming_text_note_is_idempotent_across_throttle_windows() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock.clone());
        let first = observe_and_poll(&mut tracker, text("a")).unwrap();
        assert_eq!(first.revision, 1);
        assert_eq!(first.blocks[0].kind, TurnActivityBlockKind::TextNote);
        for chunk in ["b", "c", "d"] {
            clock.advance(300);
            assert!(observe_and_poll(&mut tracker, text(chunk)).is_none());
            assert_eq!(tracker.revision(), 1);
            assert!(tracker.next_deadline_ms().is_none());
        }
        // Content becomes visible only when the segment closes.
        let snap = observe_and_poll(&mut tracker, AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        assert_eq!(snap.revision, 2);
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Done);
        assert_eq!(snap.blocks[0].description.as_deref(), Some("abcd"));
    }

    #[test]
    fn empty_text_does_not_close_thinking_or_permission() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock);
        observe_and_poll(
            &mut tracker,
            AgentStreamEvent::Permission(serde_json::json!({"request_id": "p1"})),
        );
        let snap = observe_and_poll(&mut tracker, thinking("waiting")).unwrap();
        assert_eq!(snap.status, TurnActivityStatus::Blocked);
        tracker.observe(&text(""));
        assert!(tracker.poll().is_none());
        let snap = tracker.snapshot();
        assert_eq!(snap.status, TurnActivityStatus::Blocked);
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Blocked);
        let thinking_block = snap
            .blocks
            .iter()
            .find(|b| b.kind == TurnActivityBlockKind::Thinking)
            .expect("thinking block");
        assert_eq!(thinking_block.status, TurnActivityBlockStatus::Running);
    }

    #[test]
    fn revision_base_continues_across_tracker_instances() {
        let clock = FakeClock::new(1_000);
        let mut first = tracker_with(clock.clone());
        let a = observe_and_poll(&mut first, thinking("attempt one")).unwrap();
        assert_eq!(a.revision, 1);
        let last_first = first.revision();
        assert_eq!(last_first, 1);

        let mut second = tracker_with(clock).with_revision_base(last_first);
        let b = observe_and_poll(&mut second, text("attempt two")).unwrap();
        assert_eq!(b.revision, last_first + 1);
    }

    #[test]
    fn throttle_merges_content_updates_and_flushes_at_window_tail() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock.clone());
        let first = observe_and_poll(&mut tracker, thinking("alpha")).unwrap();
        assert_eq!(first.revision, 1);
        assert_eq!(first.header.title_text.as_deref(), Some("alpha"));

        // Title text change only: throttled (same thinking block).
        clock.advance(50);
        assert!(observe_and_poll(&mut tracker, thinking(" more")).is_none());
        let deadline = tracker.next_deadline_ms().expect("pending deadline");
        assert_eq!(deadline, 1_250);
        assert!(observe_and_poll(&mut tracker, thinking(" again")).is_none());

        clock.advance(200); // now 1_250
        let snap = tracker.poll().unwrap();
        assert_eq!(snap.revision, 2);
        assert!(snap.header.title_text.as_deref().unwrap().starts_with("alpha more"));
        assert!(tracker.next_deadline_ms().is_none());
    }

    #[test]
    fn structural_title_and_terminal_changes_are_immediate() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock.clone());
        observe_and_poll(&mut tracker, text("hello"));
        // Tool call adds a block + changes title kind immediately within window.
        clock.advance(10);
        let snap = observe_and_poll(&mut tracker, tool_running("c1", "Read", Some(read_label("a.rs")))).unwrap();
        assert_eq!(snap.header.title_kind, HeaderTitleKind::ToolStep);
        // Terminal immediate.
        clock.advance(10);
        let snap = observe_and_poll(&mut tracker, AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        assert_eq!(snap.status, TurnActivityStatus::Done);
        assert_eq!(snap.header.title_kind, HeaderTitleKind::CompletedSteps);
    }

    #[test]
    fn hidden_turn_emits_nothing() {
        let clock = FakeClock::new(1_000);
        let mut tracker = TurnActivityTracker::new(TurnActivitySeed {
            conversation_id: "c".into(),
            turn_id: "t".into(),
            assistant_msg_id: None,
            started_at_ms: Some(1_000),
            hidden: true,
        })
        .with_clock(clock);
        tracker.observe(&thinking("secret"));
        assert!(tracker.poll().is_none());
        tracker.observe(&AgentStreamEvent::Finish(FinishEventData::default()));
        assert!(tracker.poll().is_none());
        assert_eq!(tracker.revision(), 0);
    }

    #[test]
    fn started_at_defaults_to_start_event_time_when_absent() {
        let clock = FakeClock::new(5_000);
        let mut tracker = TurnActivityTracker::new(TurnActivitySeed {
            conversation_id: "c".into(),
            turn_id: "t".into(),
            assistant_msg_id: None,
            started_at_ms: None,
            hidden: false,
        })
        .with_clock(clock.clone());
        let snap = observe_and_poll(&mut tracker, AgentStreamEvent::Start(Default::default())).unwrap();
        assert_eq!(snap.started_at_ms, 5_000);
        assert_eq!(snap.assistant_msg_id, None);
        assert!(!serde_json::to_string(&snap).unwrap().contains(":null"));
    }

    #[test]
    fn block_limit_truncates_without_dropping_existing_blocks() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock);
        for i in 0..(MAX_BLOCKS + 5) {
            tracker.observe(&tool_running(&format!("c{i}"), "Read", None));
        }
        let snap = tracker.snapshot();
        assert!(snap.truncated);
        assert!(snap.blocks.len() <= MAX_BLOCKS);
    }

    /// (top-level blocks, nested children, ToolCall blocks incl. children)
    fn count_snapshot_blocks(blocks: &[TurnActivityBlock]) -> (usize, usize, u32) {
        fn walk(block: &TurnActivityBlock, children: &mut usize, tool_calls: &mut u32) {
            if block.kind == TurnActivityBlockKind::ToolCall {
                *tool_calls += 1;
            }
            for child in &block.children {
                *children += 1;
                walk(child, children, tool_calls);
            }
        }
        let mut children = 0;
        let mut tool_calls = 0;
        for block in blocks {
            walk(block, &mut children, &mut tool_calls);
        }
        (blocks.len(), children, tool_calls)
    }

    /// BUG-163 repro shape: 148 top-level + 52 tool_group children = 200
    /// internal blocks used to trip the old cap of 200. The raised cap must
    /// keep every block without setting `truncated` and keep counts coherent.
    #[test]
    fn long_turn_with_148_top_level_and_52_children_is_not_truncated() {
        fn replay(tracker: &mut TurnActivityTracker) {
            for i in 0..64 {
                tracker.observe(&thinking(&format!("step {i}")));
                tracker.observe(&tool_running(&format!("c{i}"), "Read", None));
                tracker.observe(&tool_done(&format!("c{i}"), ToolCallStatus::Completed));
            }
            let child_counts = [3usize; 10].into_iter().chain([2usize; 11]);
            for (round, n) in child_counts.enumerate() {
                let ids: Vec<String> = (0..n).map(|i| format!("g{round}-c{i}")).collect();
                tracker.observe(&AgentStreamEvent::ToolGroup(
                    ids.iter()
                        .map(|id| ToolGroupEntry {
                            call_id: id.clone(),
                            name: "run".into(),
                            status: ToolGroupStatus::Executing,
                            description: None,
                            progress: None,
                            file_changes: None,
                        })
                        .collect(),
                ));
                tracker.observe(&AgentStreamEvent::ToolGroup(
                    ids.iter()
                        .map(|id| ToolGroupEntry {
                            call_id: id.clone(),
                            name: "run".into(),
                            status: ToolGroupStatus::Success,
                            description: None,
                            progress: None,
                            file_changes: None,
                        })
                        .collect(),
                ));
            }
        }

        // Old cap reproduced the BUG-163 failure on this exact shape.
        let mut legacy = new_tracker().with_max_blocks(200);
        replay(&mut legacy);
        let legacy_snap = legacy.snapshot();
        assert!(legacy_snap.truncated, "old 200-internal-block cap must trip");
        assert!(legacy.dropped_blocks > 0);

        let mut tracker = new_tracker();
        replay(&mut tracker);
        let snap = tracker.snapshot();
        assert!(
            !snap.truncated,
            "raised cap must not truncate a 201-internal-block turn"
        );
        let (top, children, tool_calls) = count_snapshot_blocks(&snap.blocks);
        assert_eq!(top, 149, "64 thinking + 64 tool calls + 21 tool_group containers");
        assert_eq!(children, 52);
        assert_eq!(top + children, 201);
        assert_eq!(tool_calls, 116, "64 top-level + 52 child tool calls");
        assert_eq!(snap.header.step_count, tool_calls);
        assert_eq!(snap.header.counts.done, tool_calls);
        assert_eq!(snap.header.counts.failed, 0);

        // Global seq stays contiguous 1..=201.
        fn collect_seqs(block: &TurnActivityBlock, out: &mut Vec<u64>) {
            out.push(block.seq);
            for child in &block.children {
                collect_seqs(child, out);
            }
        }
        let mut seqs = Vec::new();
        for block in &snap.blocks {
            collect_seqs(block, &mut seqs);
        }
        seqs.sort_unstable();
        assert_eq!(seqs, (1..=201).collect::<Vec<u64>>());
        assert!(serde_json::to_string(&snap).unwrap().len() <= MAX_ACTIVITY_JSON_BYTES);
    }

    /// REQ-037 L7: a BackgroundTask block is serialized both top-level and as a
    /// child of its parent ToolCall; normalization must count it once so the
    /// restored header matches the live tracker counts.
    #[test]
    fn recount_counts_duplicate_nested_background_task_once() {
        let mut tracker = new_tracker();
        let mut event = tool_running("c1", "Bash", None);
        if let AgentStreamEvent::ToolCall(data) = &mut event {
            data.progress = Some(ToolProgress::BackgroundTask {
                task_kind: SourceBgKind::BgTask,
                task_id: "task-9".into(),
                description: Some("Sleep 15".into()),
                elapsed_ms: 900,
                subagent: None,
                note: None,
            });
        }
        let snapshot = observe_and_poll(&mut tracker, event).unwrap();
        let top_level_bg = snapshot.blocks.iter().filter(|b| b.id == "bg:task-9").count();
        let nested_bg = snapshot
            .blocks
            .iter()
            .flat_map(|block| &block.children)
            .filter(|child| child.id == "bg:task-9")
            .count();
        assert_eq!(top_level_bg, 1, "legacy snapshot keeps the top-level copy");
        assert_eq!(nested_bg, 1, "legacy snapshot keeps the nested copy");
        assert_eq!(snapshot.header.counts.running, 2, "c1 + bg:task-9 once");
        assert_eq!(snapshot.header.step_count, 1);

        let mut normalized = snapshot.clone();
        normalized.header.counts = TurnActivityCounts::default();
        normalized.header.step_count = 0;
        recount_snapshot_counts(&mut normalized);

        assert_eq!(normalized.header.counts, snapshot.header.counts);
        assert_eq!(normalized.header.step_count, snapshot.header.step_count);
    }

    // BUG-210: the terminal note on ToolProgress::BackgroundTask is mirrored
    // into the V2 ActivityToolProgress so the V2 snapshot carries it too.
    #[test]
    fn background_task_terminal_note_flows_to_v2_progress() {
        let progress = ToolProgress::BackgroundTask {
            task_kind: SourceBgKind::BgTask,
            task_id: "b0000001".into(),
            description: Some("sleep 30".into()),
            elapsed_ms: 5_000,
            subagent: None,
            note: Some("exit 0".into()),
        };
        match convert_progress(&progress) {
            ActivityProgress::Tool(ActivityToolProgress::BackgroundTask { note, .. }) => {
                assert_eq!(note.as_deref(), Some("exit 0"));
            }
            other => panic!("expected BackgroundTask progress, got {other:?}"),
        }

        let mut tracker = new_tracker();
        let mut event = tool_running("c1", "ExecCommand", None);
        if let AgentStreamEvent::ToolCall(data) = &mut event {
            data.status = ToolCallStatus::Completed;
            data.description = Some("bg task b0000001 · 00:05 · exit 0".into());
            data.progress = Some(progress);
        }
        let snap = observe_and_poll(&mut tracker, event).unwrap();
        let bg = snap
            .blocks
            .iter()
            .find(|b| b.id == "bg:b0000001")
            .expect("background task block");
        match &bg.progress {
            Some(ActivityProgress::Tool(ActivityToolProgress::BackgroundTask { note, .. })) => {
                assert_eq!(note.as_deref(), Some("exit 0"), "bg block carries the note");
            }
            other => panic!("expected BackgroundTask progress, got {other:?}"),
        }
        let v = serde_json::to_value(&snap).unwrap();
        let bg_json = v["blocks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|b| b["id"] == "bg:b0000001")
            .unwrap();
        assert_eq!(bg_json["progress"]["note"], "exit 0");

        // Overlong notes are capped defensively; absent notes stay absent.
        let long = ToolProgress::BackgroundTask {
            task_kind: SourceBgKind::BgTask,
            task_id: "b0000001".into(),
            description: None,
            elapsed_ms: 0,
            subagent: None,
            note: Some("x".repeat(100)),
        };
        match convert_progress(&long) {
            ActivityProgress::Tool(ActivityToolProgress::BackgroundTask { note, .. }) => {
                let note = note.expect("note present");
                assert_eq!(note.chars().count(), MAX_BG_NOTE_CHARS);
                assert!(note.ends_with('…'));
            }
            other => panic!("expected BackgroundTask progress, got {other:?}"),
        }
        let none = ToolProgress::BackgroundTask {
            task_kind: SourceBgKind::BgTask,
            task_id: "b0000001".into(),
            description: None,
            elapsed_ms: 0,
            subagent: None,
            note: None,
        };
        match convert_progress(&none) {
            ActivityProgress::Tool(ActivityToolProgress::BackgroundTask { note, .. }) => {
                assert_eq!(note, None);
            }
            other => panic!("expected BackgroundTask progress, got {other:?}"),
        }
    }

    /// REQ-037 L7: nested child blocks (e.g. parallel group tool calls) are
    /// still counted once each after normalization — de-duplication must not
    /// drop legitimate children.
    #[test]
    fn recount_counts_nested_group_children_once() {
        let mut tracker = new_tracker();
        observe_and_poll(&mut tracker, tool_running("c1", "Read", None));
        let snapshot = observe_and_poll(&mut tracker, tool_running("c2", "Bash", None)).unwrap();
        assert_eq!(snapshot.blocks.len(), 1, "two running tools nest in one group");
        assert_eq!(snapshot.blocks[0].children.len(), 2);
        assert_eq!(snapshot.header.counts.running, 2);
        assert_eq!(snapshot.header.step_count, 2);

        let mut normalized = snapshot.clone();
        normalized.header.counts = TurnActivityCounts::default();
        normalized.header.step_count = 0;
        recount_snapshot_counts(&mut normalized);

        assert_eq!(normalized.header.counts.running, 2);
        assert_eq!(normalized.header.step_count, 2);
        assert_eq!(normalized.header.counts, snapshot.header.counts);
    }

    /// Several hundred ordinary steps (thinking + tool call) stay well under
    /// the 256 KiB byte budget and are no longer cut at 200 blocks.
    #[test]
    fn long_turn_hundreds_of_blocks_stays_untruncated_under_byte_budget() {
        let mut tracker = new_tracker();
        for i in 0..300 {
            tracker.observe(&thinking(&format!("thinking step {i}")));
            tracker.observe(&tool_running(&format!("c{i}"), "Read", None));
            tracker.observe(&tool_done(&format!("c{i}"), ToolCallStatus::Completed));
        }
        let snap = tracker.snapshot();
        assert!(!snap.truncated);
        let (top, children, tool_calls) = count_snapshot_blocks(&snap.blocks);
        assert_eq!(top, 600);
        assert_eq!(children, 0);
        assert_eq!(tool_calls, 300);
        assert_eq!(snap.header.step_count, 300);
        assert_eq!(snap.header.counts.done, 300);
        let len = serde_json::to_string(&snap).unwrap().len();
        assert!(len <= MAX_ACTIVITY_JSON_BYTES, "len={len} exceeds budget");
    }

    /// Low block threshold: truncation flag/counters are set, and counts /
    /// step_count only reflect blocks still in the snapshot. The warn-log
    /// output is pinned by `tests/turn_activity_truncation_log.rs` (a
    /// single-test binary so a thread-local tracing subscriber is reliable).
    #[test]
    fn block_limit_truncates_at_threshold_and_keeps_counts_consistent() {
        let mut tracker = new_tracker().with_max_blocks(5);
        for i in 0..8 {
            tracker.observe(&tool_done(&format!("c{i}"), ToolCallStatus::Completed));
        }
        tracker.finish(TurnActivityStatus::Done);
        let snap = tracker.snapshot();
        assert!(snap.truncated);
        assert!(tracker.block_limit_logged);
        assert_eq!(snap.blocks.len(), 5);
        assert_eq!(tracker.dropped_blocks, 3);
        let (top, children, tool_calls) = count_snapshot_blocks(&snap.blocks);
        assert_eq!((top, children, tool_calls), (5, 0, 5));
        assert_eq!(snap.header.step_count, 5, "dropped blocks must not inflate step_count");
        assert_eq!(snap.header.counts.done, 5);
        let json = serde_json::to_string(&snap).unwrap();
        assert!(!json.contains("c7"), "dropped block must not be serialized");
    }

    /// A single huge tool_group cannot stay over budget just because dropping
    /// top-level blocks is not possible: oldest children are dropped and
    /// counts are recomputed (warn-log pinned by the integration test).
    #[test]
    fn byte_budget_drops_oldest_children_and_recounts_header() {
        let mut tracker = new_tracker();
        for i in 0..1_400 {
            tracker.observe(&tool_running(&format!("c{i}"), "Read", None));
        }
        let snap = tracker.snapshot();
        assert!(tracker.byte_trim_logged);
        assert!(snap.truncated);
        let len = serde_json::to_string(&snap).unwrap().len();
        assert!(len <= MAX_ACTIVITY_JSON_BYTES, "len={len} exceeds budget");
        assert_eq!(snap.blocks.len(), 1, "all concurrent tools nest under one group");
        let (top, children, tool_calls) = count_snapshot_blocks(&snap.blocks);
        assert_eq!(top, 1);
        assert!(children > 0 && children < 1_400, "children={children}");
        assert_eq!(snap.header.step_count, tool_calls);
        assert_eq!(snap.header.counts.running, tool_calls);
        assert_eq!(snap.header.counts.done, 0);
    }

    #[test]
    fn oversized_snapshot_clears_details_and_sets_truncated() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock);
        let big = "a".repeat(900);
        for i in 0..MAX_BLOCKS {
            let mut event = tool_running(&format!("c{i}"), "Read", None);
            if let AgentStreamEvent::ToolCall(data) = &mut event {
                data.description = Some(big.clone());
            }
            tracker.observe(&event);
        }
        let snap = tracker.snapshot();
        assert!(snap.truncated);
        assert!(serde_json::to_string(&snap).unwrap().len() <= MAX_ACTIVITY_JSON_BYTES);
    }

    #[test]
    fn oversized_workflow_progress_is_cleared_and_rechecked_under_limit() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock);
        let long = "p".repeat(200);
        let phases: Vec<SrcPhase> = (0..2_500)
            .map(|index| SrcPhase {
                index: Some(index),
                title: Some(long.clone()),
                done: 0,
                known: 1,
            })
            .collect();
        let event = AgentStreamEvent::WorkflowProgress(WorkflowProgressData {
            card: ToolCallEventData {
                call_id: "wf-big".into(),
                name: "Workflow".into(),
                args: serde_json::Value::Null,
                status: ToolCallStatus::Running,
                input: None,
                output: None,
                description: None,
                parent_call_id: None,
                image: None,
                label: None,
                progress: Some(ToolProgress::Workflow {
                    phase: None,
                    agent_label: Some("big".into()),
                    agents_count: 0,
                    tokens: None,
                    elapsed_ms: 1,
                    phases,
                    agents: vec![],
                }),
                file_changes: None,
            },
            agents: vec![],
            settle_only: false,
        });
        tracker.observe(&event);
        let snap = tracker.snapshot();
        assert!(snap.truncated);
        let len = serde_json::to_string(&snap).unwrap().len();
        assert!(len <= MAX_ACTIVITY_JSON_BYTES, "len={len} exceeds limit");
        assert!(snap.blocks[0].progress.is_none(), "oversized progress cleared");
    }

    #[test]
    fn snapshot_under_limit_keeps_details_and_is_not_truncated() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock);
        for i in 0..50 {
            let mut event = tool_running(&format!("c{i}"), "Read", None);
            if let AgentStreamEvent::ToolCall(data) = &mut event {
                data.description = Some("d".repeat(200));
            }
            tracker.observe(&event);
        }
        let snap = tracker.snapshot();
        assert!(!snap.truncated);
        // Concurrent running tools auto-group into one parallel container.
        assert_eq!(snap.blocks.len(), 1);
        assert_eq!(snap.blocks[0].children.len(), 50);
        assert!(snap.blocks[0].children.iter().all(|b| b.description.is_some()));
        assert!(serde_json::to_string(&snap).unwrap().len() <= MAX_ACTIVITY_JSON_BYTES);
    }

    // ── Per-backend fixture-level derivations ────────────────────────

    #[test]
    fn claude_fixture_derives_thinking_tool_plan_blocks() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock);
        observe_and_poll(&mut tracker, thinking("I'll inspect the repo"));
        observe_and_poll(
            &mut tracker,
            tool_running("toolu_1", "Read file", Some(read_label("src/lib.rs"))),
        );
        observe_and_poll(&mut tracker, tool_done("toolu_1", ToolCallStatus::Completed));
        let snap = observe_and_poll(
            &mut tracker,
            AgentStreamEvent::Plan(PlanEventData {
                session_id: Some("s".into()),
                entries: vec![],
            }),
        )
        .unwrap();
        assert_eq!(snap.blocks[0].kind, TurnActivityBlockKind::Thinking);
        assert_eq!(snap.blocks[1].kind, TurnActivityBlockKind::ToolCall);
        assert_eq!(snap.blocks[1].status, TurnActivityBlockStatus::Done);
        assert_eq!(snap.blocks[2].kind, TurnActivityBlockKind::TaskPlan);
        assert_eq!(snap.header.title_kind, HeaderTitleKind::ToolStep);
    }

    #[test]
    fn codex_fixture_derives_thinking_tool_group_and_text_note() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock);
        observe_and_poll(&mut tracker, thinking("Planning changes"));
        observe_and_poll(
            &mut tracker,
            AgentStreamEvent::ToolGroup(vec![ToolGroupEntry {
                call_id: "g1".into(),
                name: "run:A".into(),
                status: ToolGroupStatus::Executing,
                description: Some("working".into()),
                progress: None,
                file_changes: None,
            }]),
        );
        let snap = tracker.snapshot();
        assert!(snap.blocks.iter().any(|b| b.kind == TurnActivityBlockKind::ToolGroup));
        let snap = observe_and_poll(&mut tracker, text("Done")).unwrap();
        assert!(snap.blocks.iter().any(|b| b.kind == TurnActivityBlockKind::TextNote));
    }

    #[test]
    fn aionrs_fixture_uses_raw_tool_name_in_header() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock);
        observe_and_poll(&mut tracker, thinking("thinking"));
        let snap = observe_and_poll(&mut tracker, tool_running("a1", "shell_exec", None)).unwrap();
        assert_eq!(snap.header.title_kind, HeaderTitleKind::ToolStep);
        assert_eq!(snap.header.title_source, TitleSource::ToolName);
        assert_eq!(snap.header.raw_tool_name.as_deref(), Some("shell_exec"));
    }

    #[test]
    fn acp_fixture_uses_acp_title_and_permission_blocks() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock);
        let mut update = aionui_ai_agent::protocol::events::AcpToolCallUpdateData {
            session_update: aionui_ai_agent::protocol::events::AcpToolCallSessionUpdateKind::ToolCall,
            tool_call_id: "acp-1".into(),
            status: Some(AcpToolCallStatus::InProgress),
            title: Some("Terminal: ls".into()),
            kind: None,
            raw_input: None,
            raw_output: None,
            content: None,
            locations: None,
        };
        observe_and_poll(
            &mut tracker,
            AgentStreamEvent::AcpToolCall(AcpToolCallEventData {
                session_id: "s".into(),
                update: update.clone(),
                meta: None,
            }),
        );
        let snap = tracker.snapshot();
        assert_eq!(snap.blocks[0].id, "acp-1");
        assert_eq!(snap.blocks[0].title_text.as_deref(), Some("Terminal: ls"));
        assert_eq!(snap.header.title_kind, HeaderTitleKind::ToolStep);
        assert_eq!(snap.header.title_text.as_deref(), Some("Terminal: ls"));
        assert_eq!(snap.header.title_source, TitleSource::ToolName);

        update.session_update = aionui_ai_agent::protocol::events::AcpToolCallSessionUpdateKind::ToolCallUpdate;
        update.status = Some(AcpToolCallStatus::Completed);
        let snap = observe_and_poll(
            &mut tracker,
            AgentStreamEvent::AcpToolCall(AcpToolCallEventData {
                session_id: "s".into(),
                update,
                meta: None,
            }),
        )
        .unwrap();
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Done);
    }

    #[test]
    fn stopped_text_note_keeps_description_excerpt() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock);
        observe_and_poll(&mut tracker, text("partial answer"));
        let snap = observe_and_poll(
            &mut tracker,
            AgentStreamEvent::Error(AgentStreamErrorData::legacy("boom", None)),
        )
        .unwrap();
        let text_block = snap
            .blocks
            .iter()
            .find(|b| b.kind == TurnActivityBlockKind::TextNote)
            .expect("text_note block");
        assert_eq!(text_block.status, TurnActivityBlockStatus::Stopped);
        assert_eq!(text_block.description.as_deref(), Some("partial answer"));
    }

    #[test]
    fn oversized_single_block_identifiers_are_clipped_to_fit_limit() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock);
        let huge_id = format!("call-{}", "x".repeat(400_000));
        tracker.observe(&tool_running(&huge_id, "Read", None));
        let snap = tracker.snapshot();
        assert!(snap.truncated);
        let len = serde_json::to_string(&snap).unwrap().len();
        assert!(len <= MAX_ACTIVITY_JSON_BYTES, "len={len} exceeds limit");
        assert_eq!(snap.blocks.len(), 1, "single block is preserved");
        assert!(snap.blocks[0].id.chars().count() <= 256);
    }

    #[test]
    fn antigravity_fixture_derives_tool_call_without_thinking() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock);
        observe_and_poll(
            &mut tracker,
            AgentStreamEvent::AgentStatus(AgentStatusEventData {
                backend: "antigravity".into(),
                status: "running".into(),
                agent_name: None,
                session_id: None,
            }),
        );
        let snap = observe_and_poll(&mut tracker, tool_running("agy-1", "edit_file", None)).unwrap();
        let tool = snap
            .blocks
            .iter()
            .find(|b| b.kind == TurnActivityBlockKind::ToolCall)
            .expect("tool_call block");
        assert_eq!(tool.id, "agy-1");
        assert_eq!(snap.header.title_kind, HeaderTitleKind::ToolStep);
        assert_eq!(snap.header.title_source, TitleSource::ToolName);
        assert_eq!(snap.header.raw_tool_name.as_deref(), Some("edit_file"));
        assert!(snap.blocks.iter().all(|b| b.kind != TurnActivityBlockKind::Thinking));
    }

    #[test]
    fn wire_shape_is_snake_case_without_null_fields() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(clock);
        let snap = observe_and_poll(&mut tracker, thinking("hello")).unwrap();
        let value = serde_json::to_value(&snap).unwrap();
        assert_eq!(value["schema_version"], 1);
        assert_eq!(value["status"], "running");
        assert_eq!(value["header"]["title_kind"], "ThinkingText");
        assert_eq!(value["header"]["title_source"], "ThinkingFirstLine");
        assert_eq!(value["blocks"][0]["id"], "think:1");
        assert_eq!(value["blocks"][0]["kind"], "thinking");
        let text = serde_json::to_string(&snap).unwrap();
        assert!(!text.contains(":null"), "snapshot must not serialize null: {text}");
        assert!(!text.contains("raw_tool_name"), "None optionals skipped: {text}");
    }

    #[test]
    fn elicitation_event_opens_permission_block_and_resolves() {
        let mut tracker = new_tracker();
        let snap = observe_and_poll(
            &mut tracker,
            AgentStreamEvent::Elicitation(serde_json::json!({
                "session_id": "conv-1",
                "request_id": "elicit-1",
                "server": "aionui-cua",
                "message": "Allow desktop control?",
                "requested_schema": { "type": "object" }
            })),
        )
        .unwrap();
        assert_eq!(snap.status, TurnActivityStatus::Blocked);
        assert_eq!(snap.blocks[0].id, "perm:elicit-1");
        assert_eq!(snap.blocks[0].kind, TurnActivityBlockKind::Permission);
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Blocked);
        assert_eq!(snap.blocks[0].title_text.as_deref(), Some("Allow desktop control?"));

        tracker.resolve_permission("elicit-1", true);
        let snap = tracker.poll().unwrap();
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Done);
        assert!(snap.blocks[0].ended_at_ms.is_some());
        assert_eq!(snap.status, TurnActivityStatus::Running);

        let mut denied = new_tracker();
        let _ = observe_and_poll(
            &mut denied,
            AgentStreamEvent::Elicitation(serde_json::json!({
                "request_id": "elicit-2",
                "server": "aionui-cua",
                "message": "Allow?"
            })),
        )
        .unwrap();
        denied.resolve_permission("elicit-2", false);
        let snap = denied.poll().unwrap();
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Denied);
    }

    // ── REQ-049 2b: aionrs sub-agent steps ─────────────────────────

    fn subagent_parent_card(status: ToolCallStatus) -> ToolCallEventData {
        let meta_status = match status {
            ToolCallStatus::Running => aionui_api_types::TurnActivitySubagentStatus::Running,
            ToolCallStatus::Completed => aionui_api_types::TurnActivitySubagentStatus::Completed,
            _ => aionui_api_types::TurnActivitySubagentStatus::Failed,
        };
        ToolCallEventData {
            call_id: "sa_1".into(),
            name: "Spawn".into(),
            args: serde_json::json!({"name": "worker"}),
            status,
            input: None,
            output: None,
            description: Some("worker · subagent sa_1".into()),
            parent_call_id: None,
            image: None,
            label: None,
            progress: Some(ToolProgress::BackgroundTask {
                task_kind: SourceBgKind::Subagent,
                task_id: "sa_1".into(),
                description: Some("worker".into()),
                elapsed_ms: 100,
                note: None,
                subagent: Some(TurnActivitySubagent {
                    status: meta_status,
                    turns: Some(1),
                    tokens_in: Some(10),
                    tokens_out: Some(4),
                    elapsed_ms: Some(100),
                    result_excerpt: None,
                    error_excerpt: None,
                    steps_total: Some(2),
                    parent_call_id: Some("call_spawn".into()),
                    agent_type: None,
                }),
            }),
            file_changes: None,
        }
    }

    fn observe_parent(tracker: &mut TurnActivityTracker, status: ToolCallStatus) {
        tracker.observe(&AgentStreamEvent::WorkflowProgress(WorkflowProgressData {
            card: subagent_parent_card(status),
            agents: Vec::new(),
            settle_only: false,
        }));
    }

    fn subagent_step(step_index: u32, status: SubagentStepStatus, elapsed_ms: Option<u64>) -> AgentStreamEvent {
        AgentStreamEvent::SubagentStep(SubagentStepEventData {
            subagent_id: "sa_1".into(),
            run_seq: 1,
            step_index,
            call_id: format!("call_{step_index}"),
            tool_name: "Read".into(),
            status,
            elapsed_ms,
        })
    }

    fn find_child<'a>(snap: &'a TurnActivity, parent_id: &str, child_id: &str) -> &'a TurnActivityBlock {
        let parent = snap
            .blocks
            .iter()
            .find(|b| b.id == parent_id)
            .unwrap_or_else(|| panic!("parent {parent_id} missing: {:?}", snap.blocks));
        parent
            .children
            .iter()
            .find(|c| c.id == child_id)
            .unwrap_or_else(|| panic!("child {child_id} missing under {parent_id}: {:?}", parent.children))
    }

    #[test]
    fn subagent_step_creates_running_child_and_updates_to_done_under_parent() {
        let clock = FakeClock::new(1_000);
        let mut tracker = tracker_with(Arc::clone(&clock));
        observe_parent(&mut tracker, ToolCallStatus::Running);

        clock.advance(100);
        tracker.observe(&subagent_step(0, SubagentStepStatus::Running, None));
        let snap = tracker.snapshot();
        let child = find_child(&snap, "sa_1", "substep:sa_1:0");
        assert_eq!(child.kind, TurnActivityBlockKind::ToolCall);
        assert_eq!(child.status, TurnActivityBlockStatus::Running);
        assert_eq!(child.parent_id.as_deref(), Some("sa_1"));
        assert_eq!(child.raw_name.as_deref(), Some("Read"));
        assert_eq!(child.started_at_ms, 1_100);
        assert!(child.ended_at_ms.is_none());
        assert_eq!(snap.header.step_count, 1, "substep ToolCall counts as a step");

        clock.advance(120);
        tracker.observe(&subagent_step(0, SubagentStepStatus::Done, Some(120)));
        let snap = tracker.snapshot();
        let child = find_child(&snap, "sa_1", "substep:sa_1:0");
        assert_eq!(child.status, TurnActivityBlockStatus::Done);
        assert_eq!(child.ended_at_ms, Some(1_100 + 120));
        assert_eq!(child.started_at_ms, 1_100);
        assert_eq!(snap.header.counts.done, 1);
    }

    #[test]
    fn subagent_step_error_maps_to_failed_and_truncates_tool_name() {
        let clock = FakeClock::new(2_000);
        let mut tracker = tracker_with(Arc::clone(&clock));
        observe_parent(&mut tracker, ToolCallStatus::Running);
        let long_name = "x".repeat(200);
        tracker.observe(&AgentStreamEvent::SubagentStep(SubagentStepEventData {
            subagent_id: "sa_1".into(),
            run_seq: 1,
            step_index: 3,
            call_id: "call_3".into(),
            tool_name: long_name,
            status: SubagentStepStatus::Error,
            elapsed_ms: Some(50),
        }));
        let snap = tracker.snapshot();
        let child = find_child(&snap, "sa_1", "substep:sa_1:3");
        assert_eq!(child.status, TurnActivityBlockStatus::Failed);
        let name = child.raw_name.as_deref().expect("raw_name");
        assert_eq!(name.chars().count(), 120);
        assert_eq!(child.started_at_ms, 2_000 - 50);
        assert_eq!(child.ended_at_ms, Some(2_000));
    }

    #[test]
    fn subagent_step_before_parent_is_buffered_then_flushed() {
        let clock = FakeClock::new(3_000);
        let mut tracker = tracker_with(Arc::clone(&clock));
        tracker.observe(&subagent_step(0, SubagentStepStatus::Running, None));
        tracker.observe(&subagent_step(1, SubagentStepStatus::Done, Some(10)));
        assert!(tracker.snapshot().blocks.is_empty(), "no parent card yet");

        observe_parent(&mut tracker, ToolCallStatus::Running);
        let snap = tracker.snapshot();
        let child0 = find_child(&snap, "sa_1", "substep:sa_1:0");
        let child1 = find_child(&snap, "sa_1", "substep:sa_1:1");
        assert_eq!(child0.status, TurnActivityBlockStatus::Running);
        assert_eq!(child1.status, TurnActivityBlockStatus::Done);
        assert_eq!(child1.ended_at_ms, Some(3_000));
    }

    #[test]
    fn pending_subagent_steps_are_bounded_per_parent() {
        let clock = FakeClock::new(4_000);
        let mut tracker = tracker_with(Arc::clone(&clock));
        for index in 0..35 {
            tracker.observe(&subagent_step(index, SubagentStepStatus::Running, None));
        }
        observe_parent(&mut tracker, ToolCallStatus::Running);
        let snap = tracker.snapshot();
        let parent = snap.blocks.iter().find(|b| b.id == "sa_1").unwrap();
        assert_eq!(parent.children.len(), MAX_SUBAGENT_STEP_CHILDREN);
        assert!(parent.children.iter().any(|c| c.id == "substep:sa_1:0"));
        assert!(parent.children.iter().any(|c| c.id == "substep:sa_1:29"));
        assert!(!parent.children.iter().any(|c| c.id == "substep:sa_1:30"));
    }

    #[test]
    fn substep_children_are_capped_at_30_per_parent() {
        let clock = FakeClock::new(5_000);
        let mut tracker = tracker_with(Arc::clone(&clock));
        observe_parent(&mut tracker, ToolCallStatus::Running);
        for index in 0..35 {
            tracker.observe(&subagent_step(index, SubagentStepStatus::Running, None));
        }
        let snap = tracker.snapshot();
        let parent = snap.blocks.iter().find(|b| b.id == "sa_1").unwrap();
        assert_eq!(parent.children.len(), MAX_SUBAGENT_STEP_CHILDREN);
        assert!(!parent.children.iter().any(|c| c.id == "substep:sa_1:30"));
    }

    #[test]
    fn late_step_after_terminal_parent_only_updates_existing_child() {
        let clock = FakeClock::new(6_000);
        let mut tracker = tracker_with(Arc::clone(&clock));
        observe_parent(&mut tracker, ToolCallStatus::Running);
        tracker.observe(&subagent_step(0, SubagentStepStatus::Running, None));
        observe_parent(&mut tracker, ToolCallStatus::Completed);
        // A new step for the closed card is not appended.
        tracker.observe(&subagent_step(1, SubagentStepStatus::Running, None));
        // But an existing child can still settle.
        tracker.observe(&subagent_step(0, SubagentStepStatus::Done, Some(40)));
        let snap = tracker.snapshot();
        let parent = snap.blocks.iter().find(|b| b.id == "sa_1").unwrap();
        assert_eq!(
            parent.children.len(),
            1,
            "terminal parent must not grow: {:?}",
            parent.children
        );
        assert_eq!(parent.children[0].status, TurnActivityBlockStatus::Done);
    }

    #[test]
    fn substep_children_round_trip_through_snapshot_json_and_recount() {
        let clock = FakeClock::new(7_000);
        let mut tracker = tracker_with(Arc::clone(&clock));
        observe_parent(&mut tracker, ToolCallStatus::Running);
        tracker.observe(&subagent_step(0, SubagentStepStatus::Done, Some(15)));
        tracker.observe(&subagent_step(1, SubagentStepStatus::Error, Some(30)));
        let snap = tracker.snapshot();
        let blocks_json = serde_json::to_string(&snap.blocks).unwrap();
        let reloaded_blocks: Vec<TurnActivityBlock> = serde_json::from_str(&blocks_json).unwrap();
        let mut reloaded = snap.clone();
        reloaded.blocks = reloaded_blocks;
        recount_snapshot_counts(&mut reloaded);
        assert_eq!(reloaded.blocks, snap.blocks);
        assert_eq!(reloaded.header, snap.header);
        let parent = reloaded.blocks.iter().find(|b| b.id == "sa_1").unwrap();
        assert_eq!(parent.children.len(), 2);
        assert_eq!(parent.children[0].id, "substep:sa_1:0");
        assert_eq!(parent.children[1].status, TurnActivityBlockStatus::Failed);
        assert_eq!(reloaded.header.step_count, 2);
    }
}
