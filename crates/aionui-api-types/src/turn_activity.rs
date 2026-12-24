//! Turn Activity wire DTOs (REQ-037, stage 1).
//!
//! A `TurnActivity` is a full snapshot of one turn's header + ordered blocks,
//! produced server-side by `TurnActivityTracker` and pushed over the
//! `message.turnActivity` WebSocket event. Every optional field is omitted
//! when absent (never serialized as `null`).

use serde::{Deserialize, Serialize};

/// Current schema version carried by every [`TurnActivity`].
pub const TURN_ACTIVITY_SCHEMA_VERSION: u32 = 1;

/// WebSocket event name for turn-activity snapshots.
pub const TURN_ACTIVITY_WS_EVENT: &str = "message.turnActivity";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TurnActivity {
    pub schema_version: u32,
    pub conversation_id: String,
    pub turn_id: String,
    /// Primary assistant message id (legacy fallback association).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assistant_msg_id: Option<String>,
    /// User message `created_at` (or the `Start` timestamp when unknown).
    pub started_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at_ms: Option<i64>,
    pub status: TurnActivityStatus,
    /// Monotonic snapshot revision (also the wire sequence number).
    pub revision: u64,
    pub header: TurnActivityHeader,
    /// Ordered by first appearance (`seq`).
    pub blocks: Vec<TurnActivityBlock>,
    pub truncated: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnActivityStatus {
    Running,
    Done,
    Failed,
    Denied,
    Blocked,
    Stopped,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnActivityHeader {
    pub title_kind: HeaderTitleKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title_label: Option<TurnActivityToolLabel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_tool_name: Option<String>,
    pub title_source: TitleSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_ms: Option<i64>,
    pub step_count: u32,
    pub counts: TurnActivityCounts,
    pub title_rev: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnActivityCounts {
    pub running: u32,
    pub done: u32,
    pub failed: u32,
    pub denied: u32,
    pub blocked: u32,
    pub stopped: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HeaderTitleKind {
    Thinking,
    Working,
    ThinkingParallel,
    ParallelTasks,
    Plan,
    ToolStep,
    ToolUseSummary,
    ThinkingText,
    WaitingApproval,
    WorkedFor,
    CompletedSteps,
    Failed,
    Stopped,
    Denied,
    Blocked,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TitleSource {
    ThinkingSummary,
    ThinkingFirstLine,
    ThinkingParallel,
    ToolUseSummary,
    ToolLabel,
    ToolName,
    ToolGroup,
    ParallelTasks,
    Plan,
    TextNote,
    Fallback,
    Completed,
    Status,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnActivityBlock {
    pub id: String,
    pub seq: u64,
    pub kind: TurnActivityBlockKind,
    pub status: TurnActivityBlockStatus,
    pub started_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title_kind: Option<HeaderTitleKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<TurnActivityToolLabel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail_ref: Option<ActivityDetailRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<ActivityProgress>,
    /// Sub-agent metadata (REQ-049 2a). Additive and optional: absent on
    /// non-subagent blocks and on legacy subagent blocks (never `null`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent: Option<TurnActivitySubagent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_kind: Option<ToolGroupKind>,
    #[serde(default)]
    pub children: Vec<TurnActivityBlock>,
}

/// Maximum length (in Unicode scalar values) of a sub-agent result/error
/// excerpt. Longer text is truncated to `999 chars + '…'` (1000 total).
pub const SUBAGENT_EXCERPT_MAX_CHARS: usize = 1000;

/// Maximum length (in Unicode scalar values) of a sub-agent type name.
pub const AGENT_TYPE_MAX_CHARS: usize = 32;

/// Normalize an `agent_type` value from a sub-agent event: trim, drop C0/C1
/// control characters, reject empty, and bound to 32 characters. Mirrors
/// AionUi's `normalizeAgentType` contract; no allowlist so configured
/// `[agents.<name>]` types and future built-ins pass through.
pub fn normalize_agent_type(raw: &str) -> Option<String> {
    let cleaned: String = raw
        .trim()
        .chars()
        .filter(|ch| {
            let code = *ch as u32;
            !(code <= 0x1f || (0x7f..=0x9f).contains(&code))
        })
        .collect();
    let cleaned = cleaned.trim();
    if cleaned.is_empty() {
        return None;
    }
    Some(cleaned.chars().take(AGENT_TYPE_MAX_CHARS).collect())
}

/// Raw lifecycle status of an aionrs sub-agent (REQ-049 2a).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnActivitySubagentStatus {
    Running,
    Completed,
    Failed,
    Interrupted,
    Closed,
}

/// Structured sub-agent metadata carried on a [`TurnActivityBlock`] (REQ-049
/// 2a). Plain text only: excerpts are already bounded by
/// [`truncate_subagent_excerpt`] and must never carry tool arguments or full
/// tool output bodies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnActivitySubagent {
    pub status: TurnActivitySubagentStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turns: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens_in: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens_out: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_ms: Option<u64>,
    /// Result summary for a completed sub-agent (plain text, ≤ 1000 chars).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_excerpt: Option<String>,
    /// Error summary for a failed sub-agent (plain text, ≤ 1000 chars).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_excerpt: Option<String>,
    /// Total tool steps executed by the sub-agent (2b step lists may truncate
    /// `children` to a cap and use this for the hidden remainder).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub steps_total: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_call_id: Option<String>,
    /// Resolved sub-agent type (general/explore/verifier/fork or a configured
    /// agent name, ≤32 chars). Absent on old snapshots/events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_type: Option<String>,
}

impl TurnActivitySubagent {
    /// Enforce the excerpt bounds and drop empty excerpts, and normalize
    /// `agent_type`. Call on every value before it enters a snapshot
    /// (defensive even if the producer forgot).
    pub fn normalized(mut self) -> Self {
        self.result_excerpt = self.result_excerpt.as_deref().and_then(normalize_subagent_excerpt);
        self.error_excerpt = self.error_excerpt.as_deref().and_then(normalize_subagent_excerpt);
        self.agent_type = self.agent_type.as_deref().and_then(normalize_agent_type);
        self
    }
}

/// Bound one plain-text excerpt to [`SUBAGENT_EXCERPT_MAX_CHARS`] characters.
/// The ellipsis is included in the 1000-character limit.
pub fn truncate_subagent_excerpt(raw: &str) -> String {
    let chars: Vec<char> = raw.chars().collect();
    if chars.len() <= SUBAGENT_EXCERPT_MAX_CHARS {
        return raw.to_owned();
    }
    let mut out: String = chars[..SUBAGENT_EXCERPT_MAX_CHARS - 1].iter().collect();
    out.push('…');
    out
}

/// `None` when the excerpt is empty/whitespace-only, otherwise the bounded
/// plain text.
pub fn normalize_subagent_excerpt(raw: &str) -> Option<String> {
    if raw.trim().is_empty() {
        None
    } else {
        Some(truncate_subagent_excerpt(raw))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnActivityBlockKind {
    Thinking,
    TextNote,
    ToolCall,
    ToolGroup,
    TaskPlan,
    Subagent,
    BackgroundTask,
    Permission,
    Status,
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnActivityBlockStatus {
    Pending,
    Running,
    Done,
    Failed,
    Stopped,
    Blocked,
    Denied,
}

impl TurnActivityBlockStatus {
    /// Terminal = the block will not transition again.
    pub fn is_terminal_status(self) -> bool {
        !matches!(self, Self::Pending | Self::Running | Self::Blocked)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolGroupKind {
    ParallelTasks,
    Workflow,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityDetailRef {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

/// Untagged so `Tool` serializes as the REQ-035 `ToolProgress` object itself
/// (`{ "kind": "workflow" | "background_task", ... }`) and `Parallel` as direct
/// `{ total, running, done, failed }` counters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ActivityProgress {
    /// REQ-035 structured tool progress (workflow / background task).
    Tool(ActivityToolProgress),
    Parallel {
        total: u32,
        running: u32,
        done: u32,
        failed: u32,
    },
}

/// Wire-compatible mirror of REQ-035 `ToolProgress` (aionui-ai-agent owns the
/// runtime type; this crate is the foundation layer and cannot depend on it).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ActivityToolProgress {
    BackgroundTask {
        task_kind: BackgroundTaskKind,
        task_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        elapsed_ms: u64,
        /// Terminal detail carried through from `ToolProgress::BackgroundTask`
        /// ("exit 0" / "exit code 2" / "failed" / "killed"); absent while running.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        note: Option<String>,
    },
    Workflow {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        phase: Option<WorkflowPhaseProgress>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_label: Option<String>,
        agents_count: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tokens: Option<u64>,
        elapsed_ms: u64,
        phases: Vec<WorkflowPhaseProgress>,
        agents: Vec<WorkflowAgentProgress>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackgroundTaskKind {
    BgTask,
    Subagent,
}

/// One workflow phase in an activity progress payload. `index`/`title` are
/// optional to mirror the frontend DTO contract (REQ-035 low items 3/4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowPhaseProgress {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub done: usize,
    pub known: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowToolSummary {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowAgentProgress {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub done: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_tool: Option<WorkflowToolSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase_index: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase_title: Option<String>,
}

/// Wire-compatible mirror of REQ-035 `ToolStepLabel` (defined in
/// aionui-session, which this foundation crate cannot depend on).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnActivityToolLabel {
    pub kind: ToolStepKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action_count: Option<u32>,
    /// Number of subagents in a batch dispatch (REQ-035 G1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent_count: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolStepKind {
    Run,
    Read,
    Edit,
    Write,
    Search,
    Glob,
    Fetch,
    Skill,
    ListFiles,
    Agent,
    TaskCreate,
    TaskUpdate,
    StopTask,
    Message,
    Monitor,
    Subagent,
    Raw,
}

/// `message.turnActivity` payload. Always a full snapshot in stage 1; `patch`
/// is reserved and not emitted.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TurnActivityStreamPayload {
    pub conversation_id: String,
    pub turn_id: String,
    pub msg_id: String,
    pub user_id: String,
    pub origin: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend_turn_id: Option<String>,
    pub hidden: bool,
    pub kind: TurnActivityStreamKind,
    pub activity: TurnActivity,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnActivityStreamKind {
    Snapshot,
    Patch,
}

/// Query for `GET /api/conversations/:id/turn-activities`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnActivityListQuery {
    #[serde(default)]
    pub limit: Option<u32>,
    #[serde(default)]
    pub before_started_at_ms: Option<i64>,
    #[serde(default)]
    pub before_turn_id: Option<String>,
}

/// Response for `GET /api/conversations/:id/turn-activities`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TurnActivityListResponse {
    pub items: Vec<TurnActivity>,
    pub has_more: bool,
}

// ── Native signal DTO placeholders (schema only, not emitted in stage 1) ──
// P5-798 captured 0 occurrences of all three frames from Claude CLI 2.1.347;
// no SessionEvent/AgentStreamEvent variants are wired in stage 1.

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolUseSummaryEventData {
    pub tool_use_id: String,
    pub summary: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThinkingSummaryEventData {
    pub item_id: String,
    pub summary: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolProgressEventData {
    pub tool_use_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_tool_use_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_time_seconds: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heartbeat: Option<bool>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WebSocketMessage;
    use serde_json::json;

    #[test]
    fn activity_enums_serialize_snake_case() {
        assert_eq!(
            serde_json::to_value(TurnActivityStatus::Running).unwrap(),
            json!("running")
        );
        assert_eq!(serde_json::to_value(TurnActivityStatus::Done).unwrap(), json!("done"));
        assert_eq!(
            serde_json::to_value(HeaderTitleKind::WaitingApproval).unwrap(),
            json!("WaitingApproval")
        );
        assert_eq!(
            serde_json::to_value(HeaderTitleKind::CompletedSteps).unwrap(),
            json!("CompletedSteps")
        );
        assert_eq!(
            serde_json::to_value(TitleSource::ThinkingFirstLine).unwrap(),
            json!("ThinkingFirstLine")
        );
        assert_eq!(
            serde_json::to_value(TurnActivityBlockKind::ToolCall).unwrap(),
            json!("tool_call")
        );
        assert_eq!(
            serde_json::to_value(TurnActivityBlockKind::BackgroundTask).unwrap(),
            json!("background_task")
        );
        assert_eq!(
            serde_json::to_value(ToolGroupKind::ParallelTasks).unwrap(),
            json!("parallel_tasks")
        );
        assert_eq!(
            serde_json::to_value(ToolStepKind::ListFiles).unwrap(),
            json!("list_files")
        );
        assert_eq!(
            serde_json::to_value(TurnActivityStreamKind::Snapshot).unwrap(),
            json!("snapshot")
        );
    }

    #[test]
    fn turn_activity_omits_absent_optionals_and_never_serializes_null() {
        let activity = TurnActivity {
            schema_version: TURN_ACTIVITY_SCHEMA_VERSION,
            conversation_id: "conv-1".into(),
            turn_id: "turn-1".into(),
            assistant_msg_id: None,
            started_at_ms: 1_000,
            ended_at_ms: None,
            status: TurnActivityStatus::Running,
            revision: 1,
            header: TurnActivityHeader {
                title_kind: HeaderTitleKind::Working,
                title_text: None,
                title_label: None,
                raw_tool_name: None,
                title_source: TitleSource::Fallback,
                elapsed_ms: None,
                step_count: 0,
                counts: TurnActivityCounts::default(),
                title_rev: 1,
            },
            blocks: vec![TurnActivityBlock {
                id: "think:1".into(),
                seq: 1,
                kind: TurnActivityBlockKind::Thinking,
                status: TurnActivityBlockStatus::Running,
                started_at_ms: 1_000,
                ended_at_ms: None,
                parent_id: None,
                title_kind: Some(HeaderTitleKind::ThinkingText),
                title_text: Some("first line".into()),
                label: None,
                raw_name: None,
                description: None,
                detail_ref: None,
                progress: None,
                subagent: None,
                group_kind: None,
                children: Vec::new(),
            }],
            truncated: false,
        };
        let value = serde_json::to_value(&activity).unwrap();
        assert_eq!(value["schema_version"], 1);
        assert_eq!(value["status"], "running");
        assert_eq!(value["header"]["title_kind"], "Working");
        assert_eq!(value["blocks"][0]["id"], "think:1");
        assert_eq!(value["blocks"][0]["children"], json!([]));
        let text = serde_json::to_string(&activity).unwrap();
        assert!(!text.contains(":null"), "must not emit null: {text}");

        let round_trip: TurnActivity = serde_json::from_value(value).unwrap();
        assert_eq!(round_trip, activity);
    }

    #[test]
    fn background_task_progress_note_is_additive_and_optional() {
        let running = ActivityToolProgress::BackgroundTask {
            task_kind: BackgroundTaskKind::BgTask,
            task_id: "b0000001".into(),
            description: Some("sleep 30".into()),
            elapsed_ms: 5_000,
            note: None,
        };
        let value = serde_json::to_value(&running).unwrap();
        assert!(value.get("note").is_none(), "running omits note: {value}");
        assert_eq!(
            value,
            json!({
                "kind": "background_task",
                "task_kind": "bg_task",
                "task_id": "b0000001",
                "description": "sleep 30",
                "elapsed_ms": 5_000,
            })
        );

        let settled = ActivityToolProgress::BackgroundTask {
            task_kind: BackgroundTaskKind::BgTask,
            task_id: "b0000001".into(),
            description: Some("sleep 30".into()),
            elapsed_ms: 5_000,
            note: Some("exit 0".into()),
        };
        let value = serde_json::to_value(&settled).unwrap();
        assert_eq!(value["note"], json!("exit 0"));
        assert_eq!(serde_json::from_value::<ActivityToolProgress>(value).unwrap(), settled);

        // Old snapshots predate the field.
        let legacy: ActivityToolProgress = serde_json::from_value(json!({
            "kind": "background_task",
            "task_kind": "bg_task",
            "task_id": "b0000001",
            "description": "sleep 30",
            "elapsed_ms": 5_000,
        }))
        .unwrap();
        assert_eq!(legacy, running);
    }

    #[test]
    fn turn_activity_subagent_kind_and_label_count_serde() {
        assert_eq!(serde_json::to_value(ToolStepKind::Subagent).unwrap(), json!("subagent"));
        let label = TurnActivityToolLabel {
            kind: ToolStepKind::Subagent,
            detail: Some("File Counter".into()),
            detail_source: None,
            task_id: None,
            status: None,
            action_count: None,
            subagent_count: Some(2),
        };
        let value = serde_json::to_value(&label).unwrap();
        assert_eq!(value["kind"], "subagent");
        assert_eq!(value["subagent_count"], 2);
        assert_eq!(serde_json::from_value::<TurnActivityToolLabel>(value).unwrap(), label);

        let single = TurnActivityToolLabel {
            kind: ToolStepKind::Subagent,
            detail: Some("subagent".into()),
            detail_source: None,
            task_id: None,
            status: None,
            action_count: None,
            subagent_count: None,
        };
        let value = serde_json::to_value(&single).unwrap();
        assert!(value.get("subagent_count").is_none(), "absent count omitted: {value}");
        assert_eq!(value["detail"], "subagent");

        // Old frames without subagent_count still deserialize.
        let old: TurnActivityToolLabel =
            serde_json::from_value(json!({"kind": "subagent", "detail": "subagent"})).unwrap();
        assert_eq!(old.subagent_count, None);
        assert_eq!(old.detail.as_deref(), Some("subagent"));
    }

    #[test]
    fn stream_payload_shape_and_event_name() {
        assert_eq!(TURN_ACTIVITY_WS_EVENT, "message.turnActivity");
        let payload = TurnActivityStreamPayload {
            conversation_id: "conv-1".into(),
            turn_id: "turn-1".into(),
            msg_id: "msg-1".into(),
            user_id: "user-1".into(),
            origin: "rest".into(),
            backend_turn_id: None,
            hidden: false,
            kind: TurnActivityStreamKind::Snapshot,
            activity: TurnActivity {
                schema_version: 1,
                conversation_id: "conv-1".into(),
                turn_id: "turn-1".into(),
                assistant_msg_id: Some("msg-1".into()),
                started_at_ms: 10,
                ended_at_ms: Some(20),
                status: TurnActivityStatus::Done,
                revision: 2,
                header: TurnActivityHeader {
                    title_kind: HeaderTitleKind::WorkedFor,
                    title_text: None,
                    title_label: None,
                    raw_tool_name: None,
                    title_source: TitleSource::Completed,
                    elapsed_ms: Some(10),
                    step_count: 0,
                    counts: TurnActivityCounts::default(),
                    title_rev: 1,
                },
                blocks: Vec::new(),
                truncated: false,
            },
        };
        let value = serde_json::to_value(WebSocketMessage::new(TURN_ACTIVITY_WS_EVENT, payload)).unwrap();
        assert_eq!(value["name"], "message.turnActivity");
        assert_eq!(value["data"]["kind"], "snapshot");
        assert_eq!(value["data"]["hidden"], false);
        assert_eq!(value["data"]["activity"]["revision"], 2);
        assert!(value["data"].get("backend_turn_id").is_none());
    }

    #[test]
    fn native_signal_placeholders_round_trip_without_nulls() {
        let tool_summary = ToolUseSummaryEventData {
            tool_use_id: "t1".into(),
            summary: "Read a file".into(),
        };
        assert_eq!(
            serde_json::to_value(&tool_summary).unwrap(),
            json!({"tool_use_id": "t1", "summary": "Read a file"})
        );
        let thinking_summary = ThinkingSummaryEventData {
            item_id: "i1".into(),
            summary: "Checking".into(),
        };
        assert_eq!(
            serde_json::to_value(&thinking_summary).unwrap(),
            json!({"item_id": "i1", "summary": "Checking"})
        );
        let progress = ToolProgressEventData {
            tool_use_id: "t1".into(),
            tool_name: Some("Bash".into()),
            parent_tool_use_id: None,
            elapsed_time_seconds: Some(1.5),
            heartbeat: None,
        };
        let value = serde_json::to_value(&progress).unwrap();
        assert_eq!(value["elapsed_time_seconds"], 1.5);
        assert!(value.get("parent_tool_use_id").is_none());
        assert!(!serde_json::to_string(&progress).unwrap().contains(":null"));
    }

    // REQ-049 2a: subagent metadata is snake_case, optional, and excerpts are
    // plain text bounded to 1000 chars (ellipsis included).
    #[test]
    fn subagent_excerpt_truncation_is_char_bounded_and_plain_text() {
        let short = "完成：<b>结果原样保留</b> & 不转义";
        assert_eq!(truncate_subagent_excerpt(short), short);

        let long = "字".repeat(1200);
        let bounded = truncate_subagent_excerpt(&long);
        assert_eq!(bounded.chars().count(), SUBAGENT_EXCERPT_MAX_CHARS);
        assert!(bounded.ends_with('…'));
        assert!(normalize_subagent_excerpt("   \n\t").is_none());

        let meta = TurnActivitySubagent {
            status: TurnActivitySubagentStatus::Failed,
            turns: Some(2),
            tokens_in: Some(120),
            tokens_out: Some(48),
            elapsed_ms: Some(1500),
            result_excerpt: Some(long.clone()),
            error_excerpt: Some("  ".into()),
            steps_total: Some(7),
            parent_call_id: Some("call_spawn".into()),
            agent_type: Some("  explore  ".into()),
        }
        .normalized();
        assert_eq!(meta.agent_type.as_deref(), Some("explore"));
        let value = serde_json::to_value(&meta).unwrap();
        assert_eq!(value["status"], "failed");
        assert_eq!(value["turns"], 2);
        assert_eq!(value["tokens_in"], 120);
        assert_eq!(value["tokens_out"], 48);
        assert_eq!(value["elapsed_ms"], 1500);
        assert_eq!(value["steps_total"], 7);
        assert_eq!(value["parent_call_id"], "call_spawn");
        assert_eq!(
            value["result_excerpt"].as_str().unwrap().chars().count(),
            SUBAGENT_EXCERPT_MAX_CHARS
        );
        assert!(value.get("error_excerpt").is_none(), "blank excerpt is dropped");
        assert!(value.get("notified_parent").is_none(), "2a never emits notified_parent");
    }

    #[test]
    fn turn_activity_block_subagent_is_optional_and_backward_compatible() {
        let mut block = TurnActivityBlock {
            id: "sa_1".into(),
            seq: 1,
            kind: TurnActivityBlockKind::Subagent,
            status: TurnActivityBlockStatus::Done,
            started_at_ms: 1_000,
            ended_at_ms: Some(2_500),
            parent_id: Some("wf-1".into()),
            title_kind: None,
            title_text: Some("worker".into()),
            label: None,
            raw_name: None,
            description: None,
            detail_ref: None,
            progress: None,
            subagent: None,
            group_kind: None,
            children: Vec::new(),
        };
        let old = serde_json::to_value(&block).unwrap();
        assert!(old.get("subagent").is_none(), "legacy block omits subagent");
        let from_old: TurnActivityBlock = serde_json::from_value(old).unwrap();
        assert_eq!(from_old.subagent, None);

        block.subagent = Some(TurnActivitySubagent {
            status: TurnActivitySubagentStatus::Completed,
            turns: Some(3),
            tokens_in: Some(1000),
            tokens_out: Some(400),
            elapsed_ms: Some(12_300),
            result_excerpt: Some("done".into()),
            error_excerpt: None,
            steps_total: None,
            parent_call_id: Some("call_spawn".into()),
            agent_type: None,
        });
        let value = serde_json::to_value(&block).unwrap();
        assert_eq!(value["subagent"]["status"], "completed");
        assert_eq!(value["subagent"]["turns"], 3);
        assert_eq!(value["subagent"]["tokens_in"], 1000);
        assert_eq!(value["subagent"]["tokens_out"], 400);
        assert_eq!(value["subagent"]["elapsed_ms"], 12_300);
        assert_eq!(value["subagent"]["result_excerpt"], "done");
        assert_eq!(value["subagent"]["parent_call_id"], "call_spawn");
        assert!(value["subagent"].get("error_excerpt").is_none());
        assert!(value["subagent"].get("steps_total").is_none());
        assert!(value["subagent"].get("notified_parent").is_none());
        let round_trip: TurnActivityBlock = serde_json::from_value(value).unwrap();
        assert_eq!(round_trip, block);
    }

    #[test]
    fn normalize_agent_type_trims_filters_controls_and_bounds_length() {
        assert_eq!(normalize_agent_type("  explore  ").as_deref(), Some("explore"));
        assert_eq!(normalize_agent_type("general").as_deref(), Some("general"));
        assert_eq!(normalize_agent_type("fork").as_deref(), Some("fork"));
        assert_eq!(normalize_agent_type("verifier").as_deref(), Some("verifier"));
        // Custom configured agent names pass through (no allowlist).
        assert_eq!(
            normalize_agent_type("my-custom_agent").as_deref(),
            Some("my-custom_agent")
        );
        assert_eq!(normalize_agent_type("多字节类型").as_deref(), Some("多字节类型"));

        assert_eq!(normalize_agent_type(""), None);
        assert_eq!(normalize_agent_type("   \t\n "), None);
        assert_eq!(normalize_agent_type("\u{0}\u{1f}\u{7f}\u{9f}"), None);
        assert_eq!(normalize_agent_type("fo\u{1}o\u{7f}bar").as_deref(), Some("foobar"));
        assert_eq!(
            normalize_agent_type("\u{80}  ex\u{9f}plore \u{85}").as_deref(),
            Some("explore")
        );

        let long = "x".repeat(40);
        let bounded = normalize_agent_type(&long).expect("long type stays non-empty");
        assert_eq!(bounded.chars().count(), AGENT_TYPE_MAX_CHARS);
        assert_eq!(bounded, "x".repeat(AGENT_TYPE_MAX_CHARS));
        let multi = "类".repeat(40);
        assert_eq!(
            normalize_agent_type(&multi).unwrap().chars().count(),
            AGENT_TYPE_MAX_CHARS
        );
    }

    #[test]
    fn turn_activity_subagent_agent_type_serde_roundtrip_and_legacy_default() {
        // Legacy payload (no agent_type) still deserializes to None.
        let legacy = json!({
            "status": "completed",
            "turns": 2,
            "parent_call_id": "call_spawn"
        });
        let parsed: TurnActivitySubagent = serde_json::from_value(legacy).unwrap();
        assert_eq!(parsed.agent_type, None);

        // Some(agent_type) serializes and round-trips.
        let with_type = TurnActivitySubagent {
            status: TurnActivitySubagentStatus::Running,
            turns: None,
            tokens_in: None,
            tokens_out: None,
            elapsed_ms: None,
            result_excerpt: None,
            error_excerpt: None,
            steps_total: None,
            parent_call_id: Some("call_spawn".into()),
            agent_type: Some("fork".into()),
        }
        .normalized();
        let value = serde_json::to_value(&with_type).unwrap();
        assert_eq!(value["agent_type"], "fork");
        let round_trip: TurnActivitySubagent = serde_json::from_value(value).unwrap();
        assert_eq!(round_trip, with_type);

        // None omits the field entirely (no null in serialized output).
        let without_type = TurnActivitySubagent {
            agent_type: None,
            ..with_type.clone()
        }
        .normalized();
        let value = serde_json::to_value(&without_type).unwrap();
        assert!(value.get("agent_type").is_none(), "None agent_type is omitted: {value}");
        let round_trip: TurnActivitySubagent = serde_json::from_value(value).unwrap();
        assert_eq!(round_trip, without_type);

        // `normalized()` also bounds/normalizes a raw agent_type.
        let bounded = TurnActivitySubagent {
            agent_type: Some("  \u{1}explore  ".into()),
            ..with_type.clone()
        }
        .normalized();
        assert_eq!(bounded.agent_type.as_deref(), Some("explore"));
        let empty = TurnActivitySubagent {
            agent_type: Some("  \u{9f} ".into()),
            ..with_type
        }
        .normalized();
        assert_eq!(empty.agent_type, None);
    }
}
