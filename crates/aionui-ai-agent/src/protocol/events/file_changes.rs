//! REQ-047 Phase 2: structured file-change summaries.
//!
//! Wire contract (aligned with AionUi `common/chat/chatLib.ts` /
//! `common/chat/fileChanges.ts`): a `ToolCallEventData` result frame or a
//! `ToolGroupEntry` item may carry an optional `file_changes` object. Every
//! optional field is omitted when absent (never serialized as `null`) so the
//! frontend merge-patch never erases stored data, and old payloads decode
//! unchanged.

use serde::{Deserialize, Serialize};

/// Operation performed on one file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileChangeOp {
    Add,
    Update,
    Delete,
    Move,
}

/// Per-file outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileChangeEntryStatus {
    Pending,
    Applied,
    Failed,
    Skipped,
    RolledBack,
    RollbackFailed,
}

/// Overall summary outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileChangeSummaryResult {
    Applied,
    Partial,
    Failed,
    RolledBack,
    RollbackFailed,
    Pending,
}

/// One file's change entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileChangeEntry {
    /// Target path (absolute or workspace-relative).
    pub path: String,
    /// Source path for `op = move`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_path: Option<String>,
    pub op: FileChangeOp,
    pub status: FileChangeEntryStatus,
    /// Insertions; omitted when unknown (binary / delete / move).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub added: Option<u64>,
    /// Deletions; omitted when unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removed: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binary: Option<bool>,
    /// Unified diff text; omitted for tools that only report counts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff: Option<String>,
    /// Raw failure / rollback-failure reason (plain text).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Rollback counters for a failed multi-file patch.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileChangeRollback {
    pub attempted: u32,
    pub restored: u32,
    pub failed: u32,
}

/// Structured file-change summary carried on tool results.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileChangeSummary {
    pub result: FileChangeSummaryResult,
    pub files: Vec<FileChangeEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rollback: Option<FileChangeRollback>,
}

impl FileChangeSummary {
    /// Builder used by the aionrs tool-result mapper.
    pub(crate) fn new(
        result: FileChangeSummaryResult,
        files: Vec<FileChangeEntry>,
        rollback: Option<FileChangeRollback>,
    ) -> Self {
        Self {
            result,
            files,
            rollback,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summary_serializes_snake_case_and_omits_absent_optionals() {
        let summary = FileChangeSummary::new(
            FileChangeSummaryResult::Applied,
            vec![FileChangeEntry {
                path: "src/a.rs".into(),
                old_path: None,
                op: FileChangeOp::Add,
                status: FileChangeEntryStatus::Applied,
                added: Some(3),
                removed: None,
                binary: None,
                diff: None,
                error: None,
            }],
            None,
        );
        let value = serde_json::to_value(&summary).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "result": "applied",
                "files": [{
                    "path": "src/a.rs",
                    "op": "add",
                    "status": "applied",
                    "added": 3
                }]
            })
        );
        assert!(value.get("rollback").is_none(), "absent rollback omitted");
        assert!(value["files"][0].get("old_path").is_none(), "absent old_path omitted");
        assert!(value["files"][0].get("removed").is_none(), "absent removed omitted");
        assert!(value["files"][0].get("diff").is_none(), "absent diff omitted");
        assert!(value["files"][0].get("error").is_none(), "absent error omitted");
        // Never any null value anywhere in the serialized tree.
        assert!(!serde_json::to_string(&summary).unwrap().contains("null"));
    }

    #[test]
    fn move_and_rollback_fields_round_trip() {
        let summary = FileChangeSummary::new(
            FileChangeSummaryResult::RolledBack,
            vec![FileChangeEntry {
                path: "new.rs".into(),
                old_path: Some("old.rs".into()),
                op: FileChangeOp::Move,
                status: FileChangeEntryStatus::RolledBack,
                added: None,
                removed: None,
                binary: None,
                diff: None,
                error: None,
            }],
            Some(FileChangeRollback {
                attempted: 2,
                restored: 1,
                failed: 1,
            }),
        );
        let raw = serde_json::to_string(&summary).unwrap();
        let back: FileChangeSummary = serde_json::from_str(&raw).unwrap();
        assert_eq!(back, summary);
        let value: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(value["files"][0]["old_path"], "old.rs");
        assert_eq!(value["files"][0]["op"], "move");
        assert_eq!(value["rollback"]["attempted"], 2);
        assert_eq!(value["rollback"]["failed"], 1);
    }

    #[test]
    fn partial_result_and_mixed_statuses_round_trip() {
        let summary = FileChangeSummary::new(
            FileChangeSummaryResult::Partial,
            vec![
                FileChangeEntry {
                    path: "a.rs".into(),
                    old_path: None,
                    op: FileChangeOp::Update,
                    status: FileChangeEntryStatus::Applied,
                    added: Some(1),
                    removed: Some(1),
                    binary: None,
                    diff: None,
                    error: None,
                },
                FileChangeEntry {
                    path: "b.rs".into(),
                    old_path: None,
                    op: FileChangeOp::Update,
                    status: FileChangeEntryStatus::Failed,
                    added: None,
                    removed: None,
                    binary: None,
                    diff: None,
                    error: Some("locked".into()),
                },
            ],
            None,
        );
        let raw = serde_json::to_string(&summary).unwrap();
        let back: FileChangeSummary = serde_json::from_str(&raw).unwrap();
        assert_eq!(back, summary);
        assert_eq!(serde_json::to_value(&back).unwrap()["files"][1]["error"], "locked");
    }
}
