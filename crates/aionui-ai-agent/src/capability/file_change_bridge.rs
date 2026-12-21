//! REQ-047 Phase 2: turn aionrs ApplyPatch/Write/Edit tool results into the
//! structured `file_changes` summary carried on the terminal `tool_call`.
//!
//! The mapper only uses structured tool input captured at `emit_tool_call`
//! plus the tool's own result text (the exact formats emitted by aionrs
//! `apply_patch.rs` / `write.rs` / `edit.rs`). Unknown tools or malformed
//! input yield `None` — the frontend then keeps its plain tool row.

use std::collections::HashMap;
use std::sync::Mutex;

use crate::protocol::events::{
    FileChangeEntry, FileChangeEntryStatus, FileChangeOp, FileChangeRollback, FileChangeSummary,
    FileChangeSummaryResult,
};

/// aionrs tool names this bridge maps.
pub(crate) const APPLY_PATCH_TOOL: &str = "ApplyPatch";
pub(crate) const WRITE_TOOL: &str = "Write";
pub(crate) const EDIT_TOOL: &str = "Edit";

pub(crate) fn is_file_change_tool(name: &str) -> bool {
    matches!(name, APPLY_PATCH_TOOL | WRITE_TOOL | EDIT_TOOL)
}

#[derive(Debug, Clone)]
struct PendingFileTool {
    name: String,
    input: serde_json::Value,
}

/// Tracks file-changing tool calls between their `emit_tool_call` (which
/// carries the structured input) and `emit_tool_result` (which carries only
/// the result text).
#[derive(Debug, Default)]
pub(crate) struct FileChangeTracker {
    pending: Mutex<HashMap<String, PendingFileTool>>,
}

impl FileChangeTracker {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn pending(&self) -> std::sync::MutexGuard<'_, HashMap<String, PendingFileTool>> {
        self.pending.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Clear per-turn pending calls (cards/results must pair within a turn).
    pub(crate) fn begin_turn(&self) {
        self.pending().clear();
    }

    /// Remember a folder-changing tool call's input for its later result.
    pub(crate) fn on_tool_call(&self, call_id: &str, name: &str, input: &serde_json::Value) {
        if call_id.trim().is_empty() || !is_file_change_tool(name) {
            return;
        }
        self.pending().insert(
            call_id.to_owned(),
            PendingFileTool {
                name: name.to_owned(),
                input: input.clone(),
            },
        );
    }

    /// Resolve one tool result; consumes the pending call.
    pub(crate) fn on_tool_result(
        &self,
        call_id: &str,
        name: &str,
        is_error: bool,
        content: &str,
    ) -> Option<FileChangeSummary> {
        let pending = self.pending().remove(call_id);
        let (tool_name, input) = match pending {
            Some(entry) => (entry.name, Some(entry.input)),
            None => (name.to_owned(), None),
        };
        file_changes_for_result(&tool_name, input.as_ref(), is_error, content)
    }
}

/// Map one file-changing tool result to its structured summary.
///
/// `input` is the tool call's parsed JSON input (captured at call start).
/// Returns `None` for other tools, for missing/unsupported input, or when no
/// file entry can be derived.
pub(crate) fn file_changes_for_result(
    name: &str,
    input: Option<&serde_json::Value>,
    is_error: bool,
    content: &str,
) -> Option<FileChangeSummary> {
    match name {
        APPLY_PATCH_TOOL => map_apply_patch(input, is_error, content),
        WRITE_TOOL => map_write(input, is_error, content),
        EDIT_TOOL => map_edit(input, is_error, content),
        _ => None,
    }
}

fn entry(path: String, op: FileChangeOp, status: FileChangeEntryStatus) -> FileChangeEntry {
    FileChangeEntry {
        path,
        old_path: None,
        op,
        status,
        added: None,
        removed: None,
        binary: None,
        diff: None,
        error: None,
    }
}

fn clean_error(content: &str) -> Option<String> {
    let trimmed = content.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn input_path(input: Option<&serde_json::Value>, key: &str) -> Option<String> {
    input?
        .get(key)?
        .as_str()
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .map(str::to_owned)
}

// ── ApplyPatch ──────────────────────────────────────────────────────────

/// One input operation, kept with its original `operation[i]` index so the
/// failure report lines map back to the right file.
struct PlannedOp {
    input_index: usize,
    op: FileChangeOp,
    path: String,
    old_path: Option<String>,
}

fn planned_apply_patch_ops(input: Option<&serde_json::Value>) -> Vec<PlannedOp> {
    let Some(operations) = input
        .and_then(|value| value.get("operations"))
        .and_then(serde_json::Value::as_array)
    else {
        return Vec::new();
    };
    operations
        .iter()
        .enumerate()
        .filter_map(|(input_index, raw)| {
            let op = match raw.get("op").and_then(serde_json::Value::as_str)?.trim() {
                "add" => FileChangeOp::Add,
                "update" => FileChangeOp::Update,
                "delete" => FileChangeOp::Delete,
                "move" => FileChangeOp::Move,
                _ => return None,
            };
            let path = raw
                .get("path")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|path| !path.is_empty())?;
            if op == FileChangeOp::Move {
                let new_path = raw
                    .get("new_path")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|path| !path.is_empty());
                Some(PlannedOp {
                    input_index,
                    op,
                    path: new_path.unwrap_or(path).to_owned(),
                    old_path: Some(path.to_owned()),
                })
            } else {
                Some(PlannedOp {
                    input_index,
                    op,
                    path: path.to_owned(),
                    old_path: None,
                })
            }
        })
        .collect()
}

fn planned_entry(planned: &PlannedOp, status: FileChangeEntryStatus) -> FileChangeEntry {
    let mut entry = entry(planned.path.clone(), planned.op, status);
    entry.old_path = planned.old_path.clone();
    entry
}

fn map_apply_patch(input: Option<&serde_json::Value>, is_error: bool, content: &str) -> Option<FileChangeSummary> {
    let planned = planned_apply_patch_ops(input);
    if is_error {
        return map_apply_patch_failure(&planned, content);
    }
    let mut files: Vec<FileChangeEntry> = Vec::new();
    for raw_line in content.lines() {
        let line = raw_line.trim_end_matches('\r');
        if let Some(rest) = line.strip_prefix("added ")
            && let Some((path, tail)) = rest.rsplit_once(" (+")
            && let Some(count) = tail.strip_suffix(" lines)").and_then(|n| n.parse::<u64>().ok())
        {
            let mut e = entry(path.to_owned(), FileChangeOp::Add, FileChangeEntryStatus::Applied);
            e.added = Some(count);
            files.push(e);
        } else if let Some(rest) = line.strip_prefix("updated ")
            && let Some((path, tail)) = rest.rsplit_once(" (+")
            && let Some((added, removed)) = tail
                .strip_suffix(" lines)")
                .and_then(|body| body.split_once("/-"))
                .and_then(|(a, r)| Some((a.parse::<u64>().ok()?, r.parse::<u64>().ok()?)))
        {
            let mut e = entry(path.to_owned(), FileChangeOp::Update, FileChangeEntryStatus::Applied);
            e.added = Some(added);
            e.removed = Some(removed);
            files.push(e);
        } else if let Some(rest) = line.strip_prefix("deleted ")
            && let Some((path, tail)) = rest.rsplit_once(" (-")
            && let Some(count) = tail.strip_suffix(" lines)").and_then(|n| n.parse::<u64>().ok())
        {
            let mut e = entry(path.to_owned(), FileChangeOp::Delete, FileChangeEntryStatus::Applied);
            e.removed = Some(count);
            files.push(e);
        } else if let Some(rest) = line.strip_prefix("moved ")
            && let Some((source, target)) = rest.split_once(" -> ")
            && !source.trim().is_empty()
            && !target.trim().is_empty()
        {
            let mut e = entry(
                target.trim().to_owned(),
                FileChangeOp::Move,
                FileChangeEntryStatus::Applied,
            );
            e.old_path = Some(source.trim().to_owned());
            files.push(e);
        }
    }
    if files.is_empty() {
        // Success with an unexpected/truncated summary: fall back to the
        // structured input operations (every planned operation was applied).
        if planned.is_empty() {
            return None;
        }
        files = planned
            .iter()
            .map(|op| planned_entry(op, FileChangeEntryStatus::Applied))
            .collect();
    }
    Some(FileChangeSummary::new(FileChangeSummaryResult::Applied, files, None))
}

fn map_apply_patch_failure(planned: &[PlannedOp], content: &str) -> Option<FileChangeSummary> {
    if planned.is_empty() {
        return None;
    }
    let trimmed = content.trim();
    let body = trimmed
        .strip_prefix("ApplyPatch failed (no files were changed): ")
        .or_else(|| trimmed.strip_prefix("ApplyPatch failed: "))
        .unwrap_or(trimmed);
    let normalized = body.replace("\r\n", "\n");

    // Commit-time failure with the per-operation rollback report.
    if let Some(first_line_end) = normalized.find('\n') {
        let header = normalized[..first_line_end].trim();
        if header == "commit failed and was rolled back where possible:" {
            return Some(map_apply_patch_rollback(planned, &normalized[first_line_end + 1..]));
        }
    }

    // Validation failure: nothing was changed. The first error line may name
    // the offending operation; otherwise the whole error is attributed to the
    // first planned operation so the UI can show the reason.
    let mut files: Vec<FileChangeEntry> = planned
        .iter()
        .map(|op| planned_entry(op, FileChangeEntryStatus::Skipped))
        .collect();
    let mut marked = false;
    for line in normalized.lines().map(str::trim).filter(|line| !line.is_empty()) {
        if let Some((input_index, message)) = parse_operation_line(line)
            && let Some(pos) = planned.iter().position(|op| op.input_index == input_index)
        {
            files[pos].status = FileChangeEntryStatus::Failed;
            files[pos].error = Some(message.to_owned());
            marked = true;
            break;
        }
    }
    if !marked {
        files[0].status = FileChangeEntryStatus::Failed;
        files[0].error = Some(body.trim().to_owned());
    }
    Some(FileChangeSummary::new(FileChangeSummaryResult::Failed, files, None))
}

/// Parse an `operation[<index>] (<kind>): <message>` report line.
fn parse_operation_line(line: &str) -> Option<(usize, &str)> {
    let rest = line.strip_prefix("operation[")?;
    let (index, after) = rest.split_once("] (")?;
    let (_kind, message) = after.split_once("): ")?;
    let input_index = index.trim().parse::<usize>().ok()?;
    Some((input_index, message.trim()))
}

fn map_apply_patch_rollback(planned: &[PlannedOp], report: &str) -> FileChangeSummary {
    let mut files: Vec<FileChangeEntry> = planned
        .iter()
        .map(|op| planned_entry(op, FileChangeEntryStatus::Skipped))
        .collect();
    let mut attempted = 0u32;
    let mut restored = 0u32;
    let mut failed = 0u32;
    for line in report.lines().map(str::trim).filter(|line| !line.is_empty()) {
        let Some((input_index, message)) = parse_operation_line(line) else {
            continue;
        };
        let Some(pos) = planned.iter().position(|op| op.input_index == input_index) else {
            continue;
        };
        if message == "rolled_back=true" {
            attempted = attempted.saturating_add(1);
            restored = restored.saturating_add(1);
            files[pos].status = FileChangeEntryStatus::RolledBack;
            files[pos].error = None;
        } else if message.starts_with("rolled_back=false") {
            attempted = attempted.saturating_add(1);
            failed = failed.saturating_add(1);
            files[pos].status = FileChangeEntryStatus::RollbackFailed;
            files[pos].error = Some(message.to_owned());
        } else if message == "not_applied" {
            files[pos].status = FileChangeEntryStatus::Skipped;
            files[pos].error = None;
        } else {
            files[pos].status = FileChangeEntryStatus::Failed;
            files[pos].error = Some(message.to_owned());
        }
    }
    let result = if failed > 0 {
        FileChangeSummaryResult::RollbackFailed
    } else if attempted > 0 {
        FileChangeSummaryResult::RolledBack
    } else {
        FileChangeSummaryResult::Failed
    };
    let rollback = (attempted > 0).then_some(FileChangeRollback {
        attempted,
        restored,
        failed,
    });
    FileChangeSummary::new(result, files, rollback)
}

// ── Write ───────────────────────────────────────────────────────────────

fn map_write(input: Option<&serde_json::Value>, is_error: bool, content: &str) -> Option<FileChangeSummary> {
    let path = input_path(input, "file_path")?;
    if is_error {
        let mut e = entry(path, FileChangeOp::Update, FileChangeEntryStatus::Failed);
        e.error = clean_error(content);
        return Some(FileChangeSummary::new(FileChangeSummaryResult::Failed, vec![e], None));
    }
    let first_line = content.lines().next().unwrap_or("").trim_end_matches('\r');
    let op = if first_line.starts_with("Created ") {
        FileChangeOp::Add
    } else {
        FileChangeOp::Update
    };
    let mut e = entry(path, op, FileChangeEntryStatus::Applied);
    if op == FileChangeOp::Add {
        // "Created <path> (<N> lines)" — total lines of the new file.
        e.added = first_line
            .rsplit_once(" (")
            .and_then(|(_, tail)| tail.strip_suffix(" lines)"))
            .and_then(|n| n.parse::<u64>().ok());
    }
    Some(FileChangeSummary::new(FileChangeSummaryResult::Applied, vec![e], None))
}

// ── Edit ────────────────────────────────────────────────────────────────

fn map_edit(input: Option<&serde_json::Value>, is_error: bool, content: &str) -> Option<FileChangeSummary> {
    let path = input_path(input, "file_path")?;
    if is_error {
        let mut e = entry(path, FileChangeOp::Update, FileChangeEntryStatus::Failed);
        e.error = clean_error(content);
        return Some(FileChangeSummary::new(FileChangeSummaryResult::Failed, vec![e], None));
    }
    let first_line = content.lines().next().unwrap_or("").trim_end_matches('\r');
    let occurrences = first_line
        .rsplit_once(": replaced ")
        .and_then(|(_, tail)| tail.strip_suffix(" occurrence(s)"))
        .and_then(|n| n.trim().parse::<u64>().ok());
    let mut e = entry(path, FileChangeOp::Update, FileChangeEntryStatus::Applied);
    if let (Some(old), Some(new), Some(occurrences)) = (
        input
            .and_then(|value| value.get("old_string"))
            .and_then(serde_json::Value::as_str),
        input
            .and_then(|value| value.get("new_string"))
            .and_then(serde_json::Value::as_str),
        occurrences,
    ) {
        let (added, removed) = line_diff_counts(old, new);
        e.added = Some(added.saturating_mul(occurrences));
        e.removed = Some(removed.saturating_mul(occurrences));
    }
    Some(FileChangeSummary::new(FileChangeSummaryResult::Applied, vec![e], None))
}

/// Same prefix/suffix line-count heuristic aionrs uses for ApplyPatch updates.
fn line_diff_counts(old: &str, new: &str) -> (u64, u64) {
    let old_lines: Vec<&str> = old.lines().collect();
    let new_lines: Vec<&str> = new.lines().collect();
    let mut prefix = 0;
    while prefix < old_lines.len() && prefix < new_lines.len() && old_lines[prefix] == new_lines[prefix] {
        prefix += 1;
    }
    let mut suffix = 0;
    while suffix < old_lines.len().saturating_sub(prefix)
        && suffix < new_lines.len().saturating_sub(prefix)
        && old_lines[old_lines.len() - 1 - suffix] == new_lines[new_lines.len() - 1 - suffix]
    {
        suffix += 1;
    }
    let added = new_lines.len().saturating_sub(prefix + suffix) as u64;
    let removed = old_lines.len().saturating_sub(prefix + suffix) as u64;
    (added, removed)
}

#[cfg(test)]
#[path = "file_change_bridge_test.rs"]
mod file_change_bridge_test;
