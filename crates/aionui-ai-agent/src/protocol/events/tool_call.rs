use agent_client_protocol::schema::v1::Meta as SdkMeta;
use serde::{Deserialize, Serialize};
use serde_json::Value;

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
        };
        assert_eq!(serde_json::to_value(&raw).unwrap(), serde_json::json!({"kind": "raw"}));

        let read = ToolStepLabel {
            kind: ToolStepKind::Read,
            detail: Some("service.rs".into()),
            detail_source: None,
            task_id: None,
            status: None,
            action_count: None,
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
}
