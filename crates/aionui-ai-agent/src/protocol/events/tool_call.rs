use agent_client_protocol::schema::v1::Meta as SdkMeta;
use aionui_api_types::TurnActivitySubagent;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::file_changes::FileChangeSummary;

pub use aionui_session::{ToolStepKind, ToolStepLabel};

/// Data for the `ToolCall` event.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolCallEventData {
    pub call_id: String,
    /// Skipped when empty: downstream storage merges frames with RFC 7396
    /// merge-patch, so an empty name would ERASE the stored one (the terminal
    /// ToolResult and turn-end closes legitimately carry no name).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    /// Skipped when null for the same reason: a null would DELETE the stored
    /// arguments under merge-patch semantics.
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub args: serde_json::Value,
    pub status: ToolCallStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// The `call_id` of the Task/Agent call this call runs INSIDE (claude's
    /// frame-level `parent_tool_use_id`); `None` = the main agent's own call.
    /// Lets the frontend group/indent a subagent's internal steps under its
    /// launching Task row. Skipped when `None` (merge-patch: the terminal
    /// ToolResult frame legitimately repeats the call without it, and a null
    /// would DELETE the stored attribution).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_call_id: Option<String>,
    /// An image returned by the tool (screenshot, chart, generated file),
    /// persisted under the workspace and rendered by path. Skipped when `None`
    /// for the same merge-patch reason as the other optional fields.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<ToolResultImage>,
    /// REQ-035 Part 2 (stage A): structured, language-neutral step label.
    /// Additive — `name` still carries the legacy English rendering for old
    /// clients and stored rows. Only the first (Running) frame of a tool call
    /// carries it; terminal/incremental frames leave it `None`. Skipped when
    /// `None` (merge-patch: a null would DELETE the stored label).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<ToolStepLabel>,
    /// REQ-035 Part 2 (stage B): structured, language-neutral progress for
    /// workflow cards and background tasks. Additive — `description`/`output`
    /// keep the legacy English rendering. Skipped when `None` (merge-patch: a
    /// null would DELETE the stored progress).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<ToolProgress>,
    /// REQ-047 Phase 2: structured file-change summary for ApplyPatch/Write/
    /// Edit results. Only the terminal result frame carries it; skipped when
    /// `None` (merge-patch: a null would DELETE the stored summary).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_changes: Option<FileChangeSummary>,
}

/// Which kind of rosterless background task a card tracks (`task_started`'s
/// `task_type`), so the frontend can localize the headline word.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackgroundTaskKind {
    BgTask,
    Subagent,
}

/// One phase's structured progress. `known` is what has been DISPATCHED so far
/// (it legitimately grows as agents appear).
///
/// `index` and `title` are optional for contract defense (REQ-035 low items
/// 3/4): frames produced here always fill both for declared phases, while a
/// focus phase whose agent has a `phase_title` but no `phase_index` omits
/// `index` instead of fabricating `0`. The frontend DTO already treats both as
/// optional.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowPhaseProgress {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub done: usize,
    pub known: usize,
}

/// The "what is it doing" summary of one agent's last tool call. Kept short:
/// `summary` is elided in the middle at 48 chars.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowToolSummary {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
}

/// One workflow agent's structured roster entry.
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

/// Structured workflow/background progress carried alongside the legacy
/// English `description`/`output` (REQ-035 Part 2, stage B).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ToolProgress {
    /// A rosterless `local_bash` / `local_agent` background card.
    BackgroundTask {
        task_kind: BackgroundTaskKind,
        task_id: String,
        /// Model/argument text; omitted when it duplicates the step label.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        elapsed_ms: u64,
        /// REQ-049 2a: structured sub-agent metadata for `task_kind=subagent`
        /// cards (turns/tokens/status/elapsed). Additive; absent for ordinary
        /// background shell tasks and old clients ignore it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        subagent: Option<TurnActivitySubagent>,
        /// Terminal detail for a background card (e.g. "exit 0", "exit code 2",
        /// "failed", "killed"). Additive; absent while running and for old frames.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        note: Option<String>,
    },
    /// A multi-agent workflow container with its full roster.
    Workflow {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        phase: Option<WorkflowPhaseProgress>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_label: Option<String>,
        agents_count: usize,
        /// Sum of the agents' token counts; omitted when no agent reported any.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tokens: Option<u64>,
        elapsed_ms: u64,
        phases: Vec<WorkflowPhaseProgress>,
        agents: Vec<WorkflowAgentProgress>,
    },
}

/// Structured progress for one `tool_group` entry (a workflow agent row).
/// Mirrors [`WorkflowAgentProgress`] plus the agent's phase.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolGroupEntryProgress {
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

/// A persisted tool-result image. The frontend reads `path` and loads the bytes
/// through the workspace-sandboxed image endpoint.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ToolResultImage {
    pub path: String,
    pub mime_type: String,
    /// Origin marker, matching the ACP lane's `raw_output.image.source`.
    pub source: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AcpToolCallEventData {
    pub session_id: String,
    pub update: AcpToolCallUpdateData,
    #[serde(rename = "_meta", skip_serializing_if = "Option::is_none")]
    pub meta: Option<SdkMeta>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AcpToolCallUpdateData {
    #[serde(rename = "sessionUpdate")]
    pub session_update: AcpToolCallSessionUpdateKind,
    pub tool_call_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<AcpToolCallStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<AcpToolCallKind>,
    #[serde(rename = "rawInput", skip_serializing_if = "Option::is_none")]
    pub raw_input: Option<Value>,
    #[serde(rename = "rawOutput", skip_serializing_if = "Option::is_none")]
    pub raw_output: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content: Option<Vec<AcpToolCallContentItem>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub locations: Option<Vec<AcpToolCallLocationItem>>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AcpToolCallSessionUpdateKind {
    ToolCall,
    ToolCallUpdate,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AcpToolCallStatus {
    Pending,
    InProgress,
    Completed,
    Failed,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AcpToolCallKind {
    Read,
    Edit,
    Execute,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AcpToolCallContentItem {
    Content {
        content: AcpToolCallTextBlock,
    },
    Diff {
        path: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        old_text: Option<String>,
        new_text: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AcpToolCallTextBlock {
    #[serde(rename = "type")]
    pub block_type: AcpToolCallTextBlockType,
    pub text: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AcpToolCallTextBlockType {
    Text,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AcpToolCallLocationItem {
    pub path: String,
}

/// Status of a tool call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolCallStatus {
    Running,
    Completed,
    Error,
    /// The turn ended (cancel/crash) while this call was still open, so no
    /// terminal ToolResult will ever arrive; emitted by the fold layer to
    /// close the call instead of leaving it `Running` forever.
    Canceled,
}

/// Status vocabulary of a `tool_group` ENTRY.
///
/// Deliberately NOT [`ToolCallStatus`]: the two channels have different wire
/// vocabularies on the frontend, and mixing them silently breaks the group.
///
/// - `tool_call` entries go through `normalizeToolCallStatus`, whose arms are
///   lowercase (`running` / `completed` / `error` / `canceled`) — matching
///   `ToolCallStatus`'s `rename_all = "snake_case"`.
/// - `tool_group` entries go through `normalizeToolGroupStatus`, whose arms are
///   the Gemini PascalCase set below, and whose `default:` arm returns
///   **`running`**.
///
/// So a snake_case value here does not merely render oddly — it misses every arm,
/// falls to `default:`, and pins the entry to a permanent spinner. It also keeps
/// `hasRunningToolMessages` true forever, which lights the conversation's running
/// indicator with nothing to ever clear it. (The frontend type is
/// `IMessageToolGroup['content'][number]['status']`.)
///
/// `ToolGroupEntry` previously reused `ToolCallStatus`; that was latent because no
/// production code emitted a `ToolGroup` — only a relay test did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ToolGroupStatus {
    Pending,
    Confirming,
    Executing,
    Success,
    Error,
    Canceled,
}

impl ToolGroupStatus {
    /// Terminal = the entry will not change again (drives the group row's
    /// persisted `finish` status).
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Success | Self::Error | Self::Canceled)
    }
}

/// A single entry in a `ToolGroup` event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolGroupEntry {
    pub call_id: String,
    pub name: String,
    pub status: ToolGroupStatus,
    #[serde(default)]
    pub description: Option<String>,
    /// REQ-035 Part 2 (stage B): structured progress for this entry. Skipped
    /// when `None` so old entries and non-workflow groups stay unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<ToolGroupEntryProgress>,
    /// REQ-047 Phase 2: structured file-change summary for this item, when the
    /// item represents a file-changing tool result. Skipped when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_changes: Option<FileChangeSummary>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn running_frame(label: Option<ToolStepLabel>) -> ToolCallEventData {
        ToolCallEventData {
            call_id: "call-1".into(),
            name: "Read service.rs".into(),
            args: serde_json::json!({"file_path": "/a/service.rs"}),
            status: ToolCallStatus::Running,
            input: Some(serde_json::json!({"file_path": "/a/service.rs"})),
            output: None,
            description: None,
            parent_call_id: None,
            image: None,
            label,
            progress: None,
            file_changes: None,
        }
    }

    #[test]
    fn tool_step_label_serializes_snake_case_and_omits_absent_optionals() {
        let raw = ToolStepLabel {
            kind: ToolStepKind::Raw,
            detail: None,
            detail_source: None,
            task_id: None,
            status: None,
            action_count: None,
            subagent_count: None,
        };
        assert_eq!(serde_json::to_value(&raw).unwrap(), serde_json::json!({"kind": "raw"}));

        let read = ToolStepLabel {
            kind: ToolStepKind::Read,
            detail: Some("service.rs".into()),
            detail_source: None,
            task_id: None,
            status: None,
            action_count: None,
            subagent_count: None,
        };
        assert_eq!(
            serde_json::to_value(&read).unwrap(),
            serde_json::json!({"kind": "read", "detail": "service.rs"})
        );

        let run_desc = ToolStepLabel {
            kind: ToolStepKind::Run,
            detail: Some("cargo test".into()),
            detail_source: Some("description".into()),
            task_id: None,
            status: None,
            action_count: None,
            subagent_count: None,
        };
        assert_eq!(
            serde_json::to_value(&run_desc).unwrap(),
            serde_json::json!({"kind": "run", "detail": "cargo test", "detail_source": "description"})
        );

        let run_empty = ToolStepLabel {
            kind: ToolStepKind::Run,
            detail: None,
            detail_source: None,
            task_id: None,
            status: None,
            action_count: None,
            subagent_count: None,
        };
        assert_eq!(
            serde_json::to_value(&run_empty).unwrap(),
            serde_json::json!({"kind": "run"})
        );

        let task_update = ToolStepLabel {
            kind: ToolStepKind::TaskUpdate,
            detail: None,
            detail_source: None,
            task_id: Some("3".into()),
            status: Some("completed".into()),
            action_count: None,
            subagent_count: None,
        };
        assert_eq!(
            serde_json::to_value(&task_update).unwrap(),
            serde_json::json!({"kind": "task_update", "task_id": "3", "status": "completed"})
        );

        let multi = ToolStepLabel {
            kind: ToolStepKind::Run,
            detail: Some("echo hi".into()),
            detail_source: None,
            task_id: None,
            status: None,
            action_count: Some(2),
            subagent_count: None,
        };
        assert_eq!(
            serde_json::to_value(&multi).unwrap(),
            serde_json::json!({"kind": "run", "detail": "echo hi", "action_count": 2})
        );

        // Every kind value is snake_case on the wire.
        for (kind, wire) in [
            (ToolStepKind::Run, "run"),
            (ToolStepKind::Read, "read"),
            (ToolStepKind::Edit, "edit"),
            (ToolStepKind::Write, "write"),
            (ToolStepKind::Search, "search"),
            (ToolStepKind::Glob, "glob"),
            (ToolStepKind::Fetch, "fetch"),
            (ToolStepKind::Skill, "skill"),
            (ToolStepKind::ListFiles, "list_files"),
            (ToolStepKind::Agent, "agent"),
            (ToolStepKind::TaskCreate, "task_create"),
            (ToolStepKind::TaskUpdate, "task_update"),
            (ToolStepKind::StopTask, "stop_task"),
            (ToolStepKind::Message, "message"),
            (ToolStepKind::Monitor, "monitor"),
            (ToolStepKind::Subagent, "subagent"),
            (ToolStepKind::Raw, "raw"),
        ] {
            assert_eq!(serde_json::to_value(kind).unwrap(), serde_json::json!(wire));
        }
    }

    #[test]
    fn tool_call_event_label_is_additive_and_never_serializes_null() {
        let with_label = running_frame(Some(ToolStepLabel {
            kind: ToolStepKind::Read,
            detail: Some("service.rs".into()),
            detail_source: None,
            task_id: None,
            status: None,
            action_count: None,
            subagent_count: None,
        }));
        let v = serde_json::to_value(&with_label).unwrap();
        assert_eq!(v["label"], serde_json::json!({"kind": "read", "detail": "service.rs"}));
        assert_eq!(v["name"], "Read service.rs", "legacy name stays alongside label");

        let without = running_frame(None);
        let v = serde_json::to_value(&without).unwrap();
        assert!(v.get("label").is_none(), "absent label must be omitted: {v}");

        // Terminal frame shape: empty name + null args + no label skip out.
        let terminal = ToolCallEventData {
            call_id: "call-1".into(),
            name: String::new(),
            args: serde_json::Value::Null,
            status: ToolCallStatus::Completed,
            input: None,
            output: Some("ok".into()),
            description: None,
            parent_call_id: None,
            image: None,
            label: None,
            progress: None,
            file_changes: None,
        };
        let v = serde_json::to_value(&terminal).unwrap();
        assert!(v.get("label").is_none(), "terminal frame must omit label: {v}");
        assert!(v.get("name").is_none(), "empty name skipped: {v}");
        assert!(v.get("args").is_none(), "null args skipped: {v}");
        let text = serde_json::to_string(&terminal).unwrap();
        assert!(
            !text.contains("\"label\""),
            "terminal JSON must not mention label: {text}"
        );
        assert!(
            !text.contains(":null"),
            "terminal JSON must not carry null fields: {text}"
        );

        // Old persisted frame without label deserializes to None; new round-trips.
        let old: ToolCallEventData =
            serde_json::from_str(r#"{"call_id":"c2","name":"Read a","args":{},"status":"running"}"#).unwrap();
        assert_eq!(old.label, None);
        let back: ToolCallEventData = serde_json::from_value(v).unwrap();
        assert_eq!(back.call_id, "call-1");
        assert_eq!(back.label, None);
        let round_trip: ToolCallEventData = serde_json::from_value(serde_json::to_value(&with_label).unwrap()).unwrap();
        assert_eq!(round_trip.label, with_label.label);
    }

    // REQ-035 G1: Subagent kind + subagent_count wire/label/legacy forms, incl.
    // the "subagent: subagent" boundary and old frames without subagent_count.
    #[test]
    fn subagent_label_serializes_wire_and_renders_legacy_forms() {
        let label = |detail: Option<&str>, subagent_count: Option<u32>| ToolStepLabel {
            kind: ToolStepKind::Subagent,
            detail: detail.map(str::to_owned),
            detail_source: None,
            task_id: None,
            status: None,
            action_count: None,
            subagent_count,
        };
        assert_eq!(label(None, None).legacy_name("raw"), "subagent");
        assert_eq!(
            label(Some("File Counter"), None).legacy_name("raw"),
            "subagent: File Counter"
        );
        assert_eq!(label(Some("subagent"), None).legacy_name("raw"), "subagent: subagent");
        assert_eq!(label(None, Some(2)).legacy_name("raw"), "2 subagents");
        assert_eq!(label(None, Some(3)).legacy_name("raw"), "3 subagents");

        let single = label(Some("File Counter"), None);
        let value = serde_json::to_value(&single).unwrap();
        assert_eq!(value, serde_json::json!({"kind": "subagent", "detail": "File Counter"}));
        assert!(value.get("subagent_count").is_none(), "absent count omitted: {value}");
        assert_eq!(serde_json::from_value::<ToolStepLabel>(value).unwrap(), single);

        let batch = label(None, Some(2));
        let value = serde_json::to_value(&batch).unwrap();
        assert_eq!(value, serde_json::json!({"kind": "subagent", "subagent_count": 2}));
        assert_eq!(serde_json::from_value::<ToolStepLabel>(value).unwrap(), batch);

        // Old frames without subagent_count deserialize to None.
        let old: ToolStepLabel = serde_json::from_str(r#"{"kind":"subagent","detail":"research"}"#).unwrap();
        assert_eq!(old.subagent_count, None);
        assert_eq!(old.legacy_name("raw"), "subagent: research");
        let old_read: ToolStepLabel = serde_json::from_str(r#"{"kind":"read","detail":"a.rs"}"#).unwrap();
        assert_eq!(old_read.subagent_count, None);
        assert_eq!(old_read.legacy_name("raw"), "Read a.rs");
    }

    /// REQ-035 low items 3/4: the frontend DTO treats phase `index`/`title` as
    /// optional; a phase payload missing them must still deserialize and
    /// re-serialize without fabricating defaults.
    #[test]
    fn workflow_phase_progress_tolerates_missing_optional_index_and_title() {
        let phase: WorkflowPhaseProgress =
            serde_json::from_value(serde_json::json!({"done": 0, "known": 1})).expect("optional fields");
        assert_eq!(phase.index, None);
        assert_eq!(phase.title, None);

        let value = serde_json::to_value(&phase).unwrap();
        assert!(value.get("index").is_none(), "absent index omitted: {value}");
        assert!(value.get("title").is_none(), "absent title omitted: {value}");
        assert_eq!(value["done"], 0);
        assert_eq!(value["known"], 1);
    }

    fn workflow_progress_sample() -> ToolProgress {
        ToolProgress::Workflow {
            phase: Some(WorkflowPhaseProgress {
                index: Some(1),
                title: Some("Run".into()),
                done: 1,
                known: 2,
            }),
            agent_label: Some("run:A".into()),
            agents_count: 2,
            tokens: Some(2_000),
            elapsed_ms: 9_000,
            phases: vec![WorkflowPhaseProgress {
                index: Some(1),
                title: Some("Run".into()),
                done: 1,
                known: 2,
            }],
            agents: vec![
                WorkflowAgentProgress {
                    label: Some("run:A".into()),
                    model: Some("opus-4-8".into()),
                    done: true,
                    tokens: Some(2_000),
                    tool_calls: Some(3),
                    last_tool: Some(WorkflowToolSummary {
                        name: "Read".into(),
                        summary: Some("/a/b/x.ts".into()),
                    }),
                    duration_ms: Some(1_234),
                    phase_index: Some(1),
                    phase_title: Some("Run".into()),
                },
                WorkflowAgentProgress {
                    label: None,
                    model: None,
                    done: false,
                    tokens: None,
                    tool_calls: None,
                    last_tool: None,
                    duration_ms: None,
                    phase_index: None,
                    phase_title: None,
                },
            ],
        }
    }

    #[test]
    fn tool_progress_serializes_snake_case_and_omits_absent_fields() {
        let bg = ToolProgress::BackgroundTask {
            task_kind: BackgroundTaskKind::BgTask,
            task_id: "bdyspm202".into(),
            description: Some("Sleep 15 seconds".into()),
            elapsed_ms: 9_000,
            subagent: None,
            note: None,
        };
        assert_eq!(
            serde_json::to_value(&bg).unwrap(),
            serde_json::json!({
                "kind": "background_task",
                "task_kind": "bg_task",
                "task_id": "bdyspm202",
                "description": "Sleep 15 seconds",
                "elapsed_ms": 9_000,
            })
        );
        let sub = ToolProgress::BackgroundTask {
            task_kind: BackgroundTaskKind::Subagent,
            task_id: "abc".into(),
            description: None,
            elapsed_ms: 0,
            subagent: None,
            note: None,
        };
        let v = serde_json::to_value(&sub).unwrap();
        assert_eq!(
            v,
            serde_json::json!({
                "kind": "background_task",
                "task_kind": "subagent",
                "task_id": "abc",
                "elapsed_ms": 0,
            })
        );
        assert!(!serde_json::to_string(&sub).unwrap().contains(":null"));

        let wf = workflow_progress_sample();
        let v = serde_json::to_value(&wf).unwrap();
        assert_eq!(
            v,
            serde_json::json!({
                "kind": "workflow",
                "phase": {"index": 1, "title": "Run", "done": 1, "known": 2},
                "agent_label": "run:A",
                "agents_count": 2,
                "tokens": 2_000,
                "elapsed_ms": 9_000,
                "phases": [{"index": 1, "title": "Run", "done": 1, "known": 2}],
                "agents": [
                    {
                        "label": "run:A",
                        "model": "opus-4-8",
                        "done": true,
                        "tokens": 2_000,
                        "tool_calls": 3,
                        "last_tool": {"name": "Read", "summary": "/a/b/x.ts"},
                        "duration_ms": 1_234,
                        "phase_index": 1,
                        "phase_title": "Run",
                    },
                    {"done": false},
                ],
            })
        );
        let text = serde_json::to_string(&wf).unwrap();
        assert!(!text.contains(":null"), "progress never serializes null: {text}");
        // Unknown future fields are additive: absent optionals deserialize to None.
        let sparse: ToolProgress =
            serde_json::from_str(r#"{"kind":"workflow","agents_count":0,"elapsed_ms":0,"phases":[],"agents":[]}"#)
                .unwrap();
        assert_eq!(
            sparse,
            ToolProgress::Workflow {
                phase: None,
                agent_label: None,
                agents_count: 0,
                tokens: None,
                elapsed_ms: 0,
                phases: Vec::new(),
                agents: Vec::new(),
            }
        );
    }

    // BUG-210: the terminal note is additive on BackgroundTask progress; running
    // frames omit it and old frames without it still deserialize.
    #[test]
    fn tool_progress_background_note_is_additive_and_optional() {
        let with_note = ToolProgress::BackgroundTask {
            task_kind: BackgroundTaskKind::BgTask,
            task_id: "b0000001".into(),
            description: Some("sleep 30".into()),
            elapsed_ms: 5_000,
            subagent: None,
            note: Some("exit 0".into()),
        };
        let v = serde_json::to_value(&with_note).unwrap();
        assert_eq!(v.get("note").and_then(|n| n.as_str()), Some("exit 0"), "{v}");

        let without_note = ToolProgress::BackgroundTask {
            task_kind: BackgroundTaskKind::BgTask,
            task_id: "b0000001".into(),
            description: Some("sleep 30".into()),
            elapsed_ms: 5_000,
            subagent: None,
            note: None,
        };
        let v = serde_json::to_value(&without_note).unwrap();
        assert!(v.get("note").is_none(), "running frames omit note: {v}");

        // Old persisted/WS frames predate the field.
        let legacy: ToolProgress = serde_json::from_str(
            r#"{"kind":"background_task","task_kind":"bg_task","task_id":"b0000001","description":"sleep 30","elapsed_ms":5000}"#,
        )
        .unwrap();
        assert_eq!(legacy, without_note);
        assert_eq!(
            serde_json::from_value::<ToolProgress>(v).unwrap(),
            without_note,
            "round-trip"
        );
    }

    #[test]
    fn tool_call_progress_is_additive_and_never_serializes_null() {
        let mut frame = running_frame(None);
        frame.progress = Some(workflow_progress_sample());
        let v = serde_json::to_value(&frame).unwrap();
        assert_eq!(v["progress"]["kind"], "workflow");
        assert_eq!(v["progress"]["agents_count"], 2);
        assert_eq!(v["name"], "Read service.rs", "legacy name stays alongside progress");
        let back: ToolCallEventData = serde_json::from_value(v.clone()).unwrap();
        assert_eq!(back.progress, frame.progress, "progress round-trips");
        assert_eq!(back.label, None);

        // Absent progress is skipped (merge-patch must not delete a stored progress).
        let without = running_frame(None);
        let v = serde_json::to_value(&without).unwrap();
        assert!(v.get("progress").is_none(), "absent progress omitted: {v}");

        // Terminal frame shape carries neither progress nor null.
        let terminal = ToolCallEventData {
            call_id: "call-1".into(),
            name: String::new(),
            args: serde_json::Value::Null,
            status: ToolCallStatus::Completed,
            input: None,
            output: Some("ok".into()),
            description: None,
            parent_call_id: None,
            image: None,
            label: None,
            progress: None,
            file_changes: None,
        };
        let text = serde_json::to_string(&terminal).unwrap();
        assert!(!text.contains("progress"), "terminal frame must omit progress: {text}");
        assert!(!text.contains(":null"), "terminal frame must omit null fields: {text}");

        // Old persisted frame (no progress key) deserializes to None.
        let old: ToolCallEventData =
            serde_json::from_str(r#"{"call_id":"c2","name":"Read a","args":{},"status":"completed","output":"ok"}"#)
                .unwrap();
        assert_eq!(old.progress, None);
    }

    #[test]
    fn tool_group_entry_progress_round_trips_and_is_omitted_when_absent() {
        let entry = ToolGroupEntry {
            call_id: "toolu_wf:1".into(),
            name: "run:A".into(),
            status: ToolGroupStatus::Success,
            description: Some("[P1 Run] · opus-4-8 · 2.0k tok".into()),
            progress: Some(ToolGroupEntryProgress {
                label: Some("run:A".into()),
                model: Some("opus-4-8".into()),
                done: true,
                tokens: Some(2_000),
                tool_calls: Some(3),
                last_tool: None,
                duration_ms: Some(1_234),
                phase_index: Some(1),
                phase_title: Some("Run".into()),
            }),
            file_changes: None,
        };
        let v = serde_json::to_value(&entry).unwrap();
        assert_eq!(v["progress"]["phase_index"], 1);
        assert_eq!(v["progress"]["phase_title"], "Run");
        assert!(v["progress"].get("last_tool").is_none());
        assert!(!serde_json::to_string(&entry).unwrap().contains(":null"));
        let back: ToolGroupEntry = serde_json::from_value(v).unwrap();
        assert_eq!(back, entry, "entry progress round-trips");

        // Old entry without progress deserializes to None and omits the key.
        let old: ToolGroupEntry =
            serde_json::from_str(r#"{"call_id":"c1","name":"run:A","status":"Success","description":"x"}"#).unwrap();
        assert_eq!(old.progress, None);
        let v = serde_json::to_value(&ToolGroupEntry { progress: None, ..old }).unwrap();
        assert!(v.get("progress").is_none(), "absent entry progress omitted: {v}");
        assert!(v.get("description").is_some(), "legacy description stays: {v}");
    }

    fn sample_file_summary() -> FileChangeSummary {
        use super::super::file_changes::{
            FileChangeEntry, FileChangeEntryStatus, FileChangeOp, FileChangeRollback, FileChangeSummaryResult,
        };
        FileChangeSummary::new(
            FileChangeSummaryResult::RolledBack,
            vec![FileChangeEntry {
                path: "to.txt".into(),
                old_path: Some("from.txt".into()),
                op: FileChangeOp::Move,
                status: FileChangeEntryStatus::RolledBack,
                added: None,
                removed: None,
                binary: None,
                diff: None,
                error: None,
            }],
            Some(FileChangeRollback {
                attempted: 1,
                restored: 1,
                failed: 0,
            }),
        )
    }

    #[test]
    fn tool_call_event_file_changes_round_trips_and_omits_when_absent() {
        let mut frame = running_frame(None);
        frame.file_changes = Some(sample_file_summary());
        let value = serde_json::to_value(&frame).unwrap();
        assert_eq!(value["file_changes"]["result"], "rolled_back");
        assert_eq!(value["file_changes"]["files"][0]["op"], "move");
        assert_eq!(value["file_changes"]["files"][0]["old_path"], "from.txt");
        assert_eq!(value["file_changes"]["rollback"]["restored"], 1);
        assert!(!serde_json::to_string(&value).unwrap().contains("null"));
        let back: ToolCallEventData = serde_json::from_value(value).unwrap();
        assert_eq!(back.file_changes, Some(sample_file_summary()));

        let absent = running_frame(None);
        let value = serde_json::to_value(&absent).unwrap();
        assert!(value.get("file_changes").is_none(), "absent field omitted: {value}");
    }

    #[test]
    fn legacy_tool_call_json_without_file_changes_deserializes() {
        let legacy = serde_json::json!({
            "call_id": "c1",
            "name": "Read",
            "args": {"file_path": "a.rs"},
            "status": "completed"
        });
        let frame: ToolCallEventData = serde_json::from_value(legacy).unwrap();
        assert!(frame.file_changes.is_none());
    }

    #[test]
    fn tool_group_entry_file_changes_round_trips_and_omits_when_absent() {
        let entry = ToolGroupEntry {
            call_id: "wf:1".into(),
            name: "run:A".into(),
            status: ToolGroupStatus::Success,
            description: Some("1 file".into()),
            progress: None,
            file_changes: Some(sample_file_summary()),
        };
        let value = serde_json::to_value(&entry).unwrap();
        assert_eq!(value["file_changes"]["result"], "rolled_back");
        assert_eq!(value["file_changes"]["files"][0]["path"], "to.txt");
        let back: ToolGroupEntry = serde_json::from_value(value).unwrap();
        assert_eq!(back, entry);

        let without = ToolGroupEntry {
            file_changes: None,
            ..entry
        };
        let value = serde_json::to_value(&without).unwrap();
        assert!(
            value.get("file_changes").is_none(),
            "absent entry file_changes omitted: {value}"
        );
        let legacy: ToolGroupEntry = serde_json::from_value(serde_json::json!({
            "call_id": "c1",
            "name": "read",
            "status": "Success"
        }))
        .unwrap();
        assert!(legacy.file_changes.is_none());
    }
}
