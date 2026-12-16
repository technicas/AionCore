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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_kind: Option<ToolGroupKind>,
    #[serde(default)]
    pub children: Vec<TurnActivityBlock>,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowPhaseProgress {
    pub index: u32,
    pub title: String,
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
}
