//! REQ-047 Phase 2: aionrs ApplyPatch/Write/Edit result → file_changes mapping.

use super::*;
use serde_json::json;

fn apply_patch_input() -> serde_json::Value {
    json!({
        "operations": [
            {"op": "add", "path": "notes/a.txt", "content": "a\nb\n"},
            {"op": "update", "path": "src/lib.rs", "edits": [{"old_string": "x", "new_string": "y"}]},
            {"op": "delete", "path": "old.txt"},
            {"op": "move", "path": "from.txt", "new_path": "to.txt"}
        ]
    })
}

fn map(name: &str, input: serde_json::Value, is_error: bool, content: &str) -> Option<FileChangeSummary> {
    file_changes_for_result(name, Some(&input), is_error, content)
}

#[test]
fn apply_patch_success_maps_add_update_delete_and_move() {
    let content = "Patch applied: 4 operation(s)\n\
added notes/a.txt (+2 lines)\n\
updated src/lib.rs (+3/-1 lines)\n\
deleted old.txt (-4 lines)\n\
moved from.txt -> to.txt";
    let summary = map(APPLY_PATCH_TOOL, apply_patch_input(), false, content).expect("summary");
    assert_eq!(summary.result, FileChangeSummaryResult::Applied);
    assert!(summary.rollback.is_none());
    assert_eq!(summary.files.len(), 4);

    let add = &summary.files[0];
    assert_eq!(add.path, "notes/a.txt");
    assert_eq!(add.op, FileChangeOp::Add);
    assert_eq!(add.status, FileChangeEntryStatus::Applied);
    assert_eq!(add.added, Some(2));
    assert_eq!(add.removed, None);
    assert!(add.old_path.is_none());
    assert!(add.error.is_none());

    let update = &summary.files[1];
    assert_eq!(update.path, "src/lib.rs");
    assert_eq!(update.op, FileChangeOp::Update);
    assert_eq!(update.status, FileChangeEntryStatus::Applied);
    assert_eq!(update.added, Some(3));
    assert_eq!(update.removed, Some(1));

    let delete = &summary.files[2];
    assert_eq!(delete.path, "old.txt");
    assert_eq!(delete.op, FileChangeOp::Delete);
    assert_eq!(delete.status, FileChangeEntryStatus::Applied);
    assert_eq!(delete.added, None);
    assert_eq!(delete.removed, Some(4));

    let move_entry = &summary.files[3];
    assert_eq!(move_entry.path, "to.txt");
    assert_eq!(move_entry.old_path.as_deref(), Some("from.txt"));
    assert_eq!(move_entry.op, FileChangeOp::Move);
    assert_eq!(move_entry.status, FileChangeEntryStatus::Applied);
    assert_eq!(move_entry.added, None);
    assert_eq!(move_entry.removed, None);
}

#[test]
fn apply_patch_success_ignores_appended_diagnostics_and_keeps_paths_with_spaces() {
    let input = json!({"operations": [
        {"op": "update", "path": "my dir/file name.rs", "edits": [{"old_string": "a", "new_string": "b"}]}
    ]});
    let content = "Patch applied: 1 operation(s)\n\
updated my dir/file name.rs (+1/-1 lines)\n\
\nLSP diagnostics (rust): 1 warning in my dir/file name.rs";
    let summary = map(APPLY_PATCH_TOOL, input, false, content).expect("summary");
    assert_eq!(summary.files.len(), 1);
    assert_eq!(summary.files[0].path, "my dir/file name.rs");
    assert_eq!(summary.files[0].added, Some(1));
    assert_eq!(summary.files[0].removed, Some(1));
}

#[test]
fn apply_patch_validation_failure_marks_failed_op_and_skips_rest() {
    let input = json!({"operations": [
        {"op": "update", "path": "src/a.rs", "edits": [{"old_string": "x", "new_string": "y"}]},
        {"op": "add", "path": "notes/b.txt", "content": "b"}
    ]});
    let content = "ApplyPatch failed (no files were changed): operation[0] (update): you must Read src/a.rs before editing. Use the Read tool first so the file content is loaded into context.";
    let summary = map(APPLY_PATCH_TOOL, input, true, content).expect("failure summary");
    assert_eq!(summary.result, FileChangeSummaryResult::Failed);
    assert!(summary.rollback.is_none());
    assert_eq!(summary.files.len(), 2);
    assert_eq!(summary.files[0].path, "src/a.rs");
    assert_eq!(summary.files[0].op, FileChangeOp::Update);
    assert_eq!(summary.files[0].status, FileChangeEntryStatus::Failed);
    assert_eq!(
        summary.files[0].error.as_deref(),
        Some(
            "you must Read src/a.rs before editing. Use the Read tool first so the file content is loaded into context."
        )
    );
    assert_eq!(summary.files[1].path, "notes/b.txt");
    assert_eq!(summary.files[1].op, FileChangeOp::Add);
    assert_eq!(summary.files[1].status, FileChangeEntryStatus::Skipped);
    assert!(summary.files[1].error.is_none());
}

#[test]
fn apply_patch_commit_failure_reports_partial_apply_rolled_back_and_skipped() {
    let input = json!({"operations": [
        {"op": "add", "path": "notes/f.txt", "content": "f"},
        {"op": "update", "path": "src/app.ts", "edits": [{"old_string": "a", "new_string": "b"}]},
        {"op": "delete", "path": "notes/e.txt"}
    ]});
    let content = "ApplyPatch failed: commit failed and was rolled back where possible:\n\
operation[1] (update): failed to commit src/app.ts: Access is denied\n\
operation[0] (add): rolled_back=true\n\
operation[2] (delete): not_applied";
    let summary = map(APPLY_PATCH_TOOL, input, true, content).expect("commit failure summary");
    assert_eq!(summary.result, FileChangeSummaryResult::RolledBack);
    assert_eq!(
        summary.rollback,
        Some(FileChangeRollback {
            attempted: 1,
            restored: 1,
            failed: 0,
        })
    );
    assert_eq!(summary.files.len(), 3);
    assert_eq!(summary.files[0].path, "notes/f.txt");
    assert_eq!(summary.files[0].op, FileChangeOp::Add);
    assert_eq!(summary.files[0].status, FileChangeEntryStatus::RolledBack);
    assert!(summary.files[0].error.is_none());

    assert_eq!(summary.files[1].path, "src/app.ts");
    assert_eq!(summary.files[1].status, FileChangeEntryStatus::Failed);
    assert_eq!(
        summary.files[1].error.as_deref(),
        Some("failed to commit src/app.ts: Access is denied")
    );

    assert_eq!(summary.files[2].path, "notes/e.txt");
    assert_eq!(summary.files[2].status, FileChangeEntryStatus::Skipped);
    assert!(summary.files[2].error.is_none());
}

#[test]
fn apply_patch_rollback_failure_sets_rollback_failed() {
    let input = json!({"operations": [
        {"op": "add", "path": "a.txt", "content": "a"},
        {"op": "update", "path": "b.txt", "edits": [{"old_string": "x", "new_string": "y"}]}
    ]});
    let content = "ApplyPatch failed: commit failed and was rolled back where possible:\n\
operation[1] (update): write failed\n\
operation[0] (add): rolled_back=false (manual cleanup may be needed)";
    let summary = map(APPLY_PATCH_TOOL, input, true, content).expect("rollback failure summary");
    assert_eq!(summary.result, FileChangeSummaryResult::RollbackFailed);
    assert_eq!(
        summary.rollback,
        Some(FileChangeRollback {
            attempted: 1,
            restored: 0,
            failed: 1,
        })
    );
    assert_eq!(summary.files[0].status, FileChangeEntryStatus::RollbackFailed);
    assert_eq!(
        summary.files[0].error.as_deref(),
        Some("rolled_back=false (manual cleanup may be needed)")
    );
    assert_eq!(summary.files[1].status, FileChangeEntryStatus::Failed);
    assert_eq!(summary.files[1].error.as_deref(), Some("write failed"));
}

#[test]
fn apply_patch_move_failure_uses_old_path_when_new_path_is_absent() {
    let input = json!({"operations": [{"op": "move", "path": "src/old.rs"}]});
    let content = "ApplyPatch failed (no files were changed): operation[0] (move): `new_path` is required for move";
    let summary = map(APPLY_PATCH_TOOL, input, true, content).expect("summary");
    assert_eq!(summary.result, FileChangeSummaryResult::Failed);
    assert_eq!(summary.files[0].op, FileChangeOp::Move);
    assert_eq!(summary.files[0].old_path.as_deref(), Some("src/old.rs"));
    assert_eq!(summary.files[0].path, "src/old.rs");
    assert_eq!(summary.files[0].status, FileChangeEntryStatus::Failed);
}

#[test]
fn write_created_and_updated_results_map_add_update_counts() {
    let created = map(
        WRITE_TOOL,
        json!({"file_path": "C:\\w\\new.txt", "content": "a\nb\nc\n"}),
        false,
        "Created C:\\w\\new.txt (3 lines)",
    )
    .expect("created summary");
    assert_eq!(created.result, FileChangeSummaryResult::Applied);
    assert_eq!(created.files.len(), 1);
    assert_eq!(created.files[0].path, "C:\\w\\new.txt");
    assert_eq!(created.files[0].op, FileChangeOp::Add);
    assert_eq!(created.files[0].status, FileChangeEntryStatus::Applied);
    assert_eq!(created.files[0].added, Some(3));
    assert_eq!(created.files[0].removed, None);

    let updated = map(
        WRITE_TOOL,
        json!({"file_path": "src/old.rs", "content": "changed"}),
        false,
        "Updated src/old.rs (10 lines)",
    )
    .expect("updated summary");
    assert_eq!(updated.files[0].op, FileChangeOp::Update);
    // Line counts of a full overwrite are total lines, not diff counts: omitted.
    assert_eq!(updated.files[0].added, None);
    assert_eq!(updated.files[0].removed, None);

    let rename_fallback = map(
        WRITE_TOOL,
        json!({"file_path": "src/x.rs", "content": "x"}),
        false,
        "Updated src/x.rs (rename failed: os error, used direct write)",
    )
    .expect("rename fallback summary");
    assert_eq!(rename_fallback.files[0].op, FileChangeOp::Update);
    assert_eq!(rename_fallback.files[0].status, FileChangeEntryStatus::Applied);
}

#[test]
fn edit_success_computes_added_removed_times_occurrences() {
    let input = json!({
        "file_path": "src/lib.rs",
        "old_string": "a\nb",
        "new_string": "a\nc\nd",
        "replace_all": true
    });
    let summary = map(EDIT_TOOL, input, false, "Edited src/lib.rs: replaced 2 occurrence(s)").expect("edit summary");
    assert_eq!(summary.result, FileChangeSummaryResult::Applied);
    assert_eq!(summary.files.len(), 1);
    let entry = &summary.files[0];
    assert_eq!(entry.path, "src/lib.rs");
    assert_eq!(entry.op, FileChangeOp::Update);
    assert_eq!(entry.status, FileChangeEntryStatus::Applied);
    // old "a\nb" vs new "a\nc\nd": prefix "a" (1), suffix 0 => +2/-1 each × 2 occurrences.
    assert_eq!(entry.added, Some(4));
    assert_eq!(entry.removed, Some(2));
}

#[test]
fn write_and_edit_failures_map_failed_with_error() {
    let write_failed = map(
        WRITE_TOOL,
        json!({"file_path": "src/a.rs", "content": "x"}),
        true,
        "Failed to write file: Access is denied",
    )
    .expect("write failure summary");
    assert_eq!(write_failed.result, FileChangeSummaryResult::Failed);
    assert_eq!(write_failed.files[0].path, "src/a.rs");
    assert_eq!(write_failed.files[0].op, FileChangeOp::Update);
    assert_eq!(write_failed.files[0].status, FileChangeEntryStatus::Failed);
    assert_eq!(
        write_failed.files[0].error.as_deref(),
        Some("Failed to write file: Access is denied")
    );

    let edit_failed = map(
        EDIT_TOOL,
        json!({"file_path": "src/b.rs", "old_string": "a", "new_string": "b"}),
        true,
        "old_string not found in file",
    )
    .expect("edit failure summary");
    assert_eq!(edit_failed.result, FileChangeSummaryResult::Failed);
    assert_eq!(edit_failed.files[0].path, "src/b.rs");
    assert_eq!(edit_failed.files[0].status, FileChangeEntryStatus::Failed);
    assert_eq!(
        edit_failed.files[0].error.as_deref(),
        Some("old_string not found in file")
    );
}

#[test]
fn non_file_tools_and_missing_input_return_none() {
    assert!(map("Read", json!({"file_path": "a"}), false, "a").is_none());
    assert!(file_changes_for_result(APPLY_PATCH_TOOL, None, false, "Patch applied: 1 operation(s)").is_none());
    assert!(file_changes_for_result(WRITE_TOOL, None, false, "Created a (1 lines)").is_none());
    assert!(
        map(WRITE_TOOL, json!({"content": "x"}), false, "Created a (1 lines)").is_none(),
        "missing file_path yields no structured summary"
    );
    assert!(
        map(
            APPLY_PATCH_TOOL,
            json!({"operations": []}),
            false,
            "Patch applied: 0 operation(s)"
        )
        .is_none(),
        "empty operations yields no card"
    );
}

#[test]
fn tracker_pairs_call_input_with_result_and_clears_per_turn() {
    let tracker = FileChangeTracker::new();
    let input = json!({"file_path": "src/a.rs", "content": "a\nb\n"});
    tracker.on_tool_call("aionrs-c1", WRITE_TOOL, &input);
    tracker.on_tool_call("aionrs-read", "Read", &json!({"file_path": "x"}));

    let summary = tracker
        .on_tool_result("aionrs-c1", WRITE_TOOL, false, "Created src/a.rs (2 lines)")
        .expect("pending input pairs with the result");
    assert_eq!(summary.result, FileChangeSummaryResult::Applied);
    assert_eq!(summary.files[0].op, FileChangeOp::Add);
    assert!(
        tracker
            .on_tool_result("aionrs-c1", WRITE_TOOL, false, "Created src/a.rs (2 lines)")
            .is_none(),
        "the pending call is consumed once"
    );
    assert!(
        tracker.on_tool_result("aionrs-read", "Read", false, "text").is_none(),
        "non file tools are not tracked"
    );

    tracker.on_tool_call("aionrs-c2", WRITE_TOOL, &input);
    tracker.begin_turn();
    assert!(
        tracker
            .on_tool_result("aionrs-c2", WRITE_TOOL, false, "Created src/a.rs (2 lines)")
            .is_none(),
        "begin_turn drops pending file tools from the previous turn"
    );
}
