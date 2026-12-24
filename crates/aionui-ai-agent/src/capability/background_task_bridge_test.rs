use super::*;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    use crate::protocol::events::tool_call::{BackgroundTaskKind, ToolCallStatus, ToolProgress};
    use crate::workflow_progress::CardStatus;

    const LAUNCH_OK: &str =
        "Command running in background with ID: b0000001\nStatus: running\nOutput file: /tmp/b0000001.log";

    fn background_task_progress(frame: &WorkflowProgressData) -> (String, String) {
        match frame.card.progress.as_ref() {
            Some(ToolProgress::BackgroundTask {
                task_kind,
                task_id,
                description,
                ..
            }) => {
                assert_eq!(*task_kind, BackgroundTaskKind::BgTask);
                (task_id.clone(), description.clone().unwrap_or_default())
            }
            other => panic!("expected BackgroundTask progress, got {other:?}"),
        }
    }

    fn open_one(bridge: &BackgroundTaskBridge, now: i64) -> WorkflowProgressData {
        bridge.on_tool_call(
            "aionrs-tu1",
            "ExecCommand",
            &json!({"cmd": "python -m http.server 8000", "run_in_background": true}),
        );
        let outcome = bridge.on_tool_result("aionrs-tu1", "ExecCommand", false, LAUNCH_OK, now);
        assert!(outcome.keep_result_running);
        outcome.frames.into_iter().next().expect("card frame")
    }

    #[test]
    fn parse_background_task_id_requires_line_prefix_and_ignores_inline_text() {
        assert_eq!(parse_background_task_id(LAUNCH_OK).as_deref(), Some("b0000001"));
        assert_eq!(
            parse_background_task_id("Command running in background with ID:  \nStatus: running"),
            None
        );
        assert_eq!(
            parse_background_task_id("echo Command running in background with ID: b1"),
            None
        );
        // P5-1312: a foreground command promoted to the background has a note
        // line before the launch prefix.
        let promoted = "Command still running after 30000ms; moved to the background automatically (foreground auto-background).\nCommand running in background with ID: b0000002\nStatus: running";
        assert_eq!(parse_background_task_id(promoted).as_deref(), Some("b0000002"));
    }

    #[test]
    fn parse_background_task_id_rejects_later_lines_non_promoted_and_invalid_ids() {
        // Prefix on line 3 (two ordinary lines first) must not match.
        let line_three =
            "exit code: 0\nstdout follows\nCommand running in background with ID: b0000003\nStatus: running";
        assert_eq!(parse_background_task_id(line_three), None);
        // Prefix on line 2 only matches when line 1 is the promotion note.
        let second_line_plain =
            "some ordinary output\nCommand running in background with ID: b0000004\nStatus: running";
        assert_eq!(parse_background_task_id(second_line_plain), None);
        let promoted_wrong_marker =
            "Command still running after 30000ms; something else\nCommand running in background with ID: b0000005";
        assert_eq!(parse_background_task_id(promoted_wrong_marker), None);
        let promoted_wrong_prefix = "ran too long; moved to the background automatically (foreground auto-background).\nCommand running in background with ID: b0000006";
        assert_eq!(parse_background_task_id(promoted_wrong_prefix), None);
        // Prefix on line 1 but an invalid id shape (not `b` + 7 lowercase hex).
        for bad_id in ["not-an-id", "bzzzzzzz", "b123", "b00000001", "B0000001", "b000000g"] {
            let content = format!("Command running in background with ID: {bad_id}\nStatus: running");
            assert_eq!(
                parse_background_task_id(&content),
                None,
                "invalid id must not parse: {bad_id}"
            );
            let promoted = format!(
                "Command still running after 30000ms; moved to the background automatically (foreground auto-background).\nCommand running in background with ID: {bad_id}\nStatus: running"
            );
            assert_eq!(
                parse_background_task_id(&promoted),
                None,
                "invalid promoted id must not parse: {bad_id}"
            );
        }
    }

    #[test]
    fn ordinary_foreground_output_with_embedded_launch_prefix_does_not_open_card() {
        let bridge = BackgroundTaskBridge::new();
        bridge.on_tool_call("aionrs-echo", "ExecCommand", &json!({"cmd": "cat log.txt"}));
        let outcome = bridge.on_tool_result(
            "aionrs-echo",
            "ExecCommand",
            false,
            "log line 1\nCommand running in background with ID: b0000009\nStatus: running",
            1_000,
        );
        assert!(!outcome.keep_result_running);
        assert!(outcome.frames.is_empty());
        assert_eq!(bridge.live_count(), 0);
    }

    #[test]
    fn parse_status_line_covers_all_states() {
        assert_eq!(parse_status_line("Status: running"), Some(ParsedTaskStatus::Running));
        assert_eq!(
            parse_status_line("Status: completed (exit code 0)"),
            Some(ParsedTaskStatus::Completed)
        );
        assert_eq!(
            parse_status_line("Status: failed (exit code 2)"),
            Some(ParsedTaskStatus::Failed)
        );
        assert_eq!(parse_status_line("Status: killed"), Some(ParsedTaskStatus::Killed));
        assert_eq!(parse_status_line("no status here"), None);
    }

    #[test]
    fn open_launch_creates_bg_card_and_shields_result() {
        let bridge = BackgroundTaskBridge::new();
        let frame = open_one(&bridge, 1_000);
        assert_eq!(frame.card.call_id, "aionrs-tu1");
        assert_eq!(frame.card.name, "ExecCommand");
        assert_eq!(frame.card.status, ToolCallStatus::Running);
        assert!(frame.agents.is_empty());
        assert!(!frame.settle_only);
        let (task_id, desc) = background_task_progress(&frame);
        assert_eq!(task_id, "b0000001");
        assert_eq!(desc, "python -m http.server 8000");
        assert!(frame.card.description.as_deref().unwrap().contains("bg task b0000001"));
        assert_eq!(bridge.live_count(), 1);
    }

    #[test]
    fn promoted_foreground_exec_command_opens_background_card() {
        let bridge = BackgroundTaskBridge::new();
        let promoted = "Command still running after 30000ms; moved to the background automatically (foreground auto-background).\nCommand running in background with ID: b0000009\nStatus: running\nOutput file: /tmp/b0000009.log\nUse TaskOutput (task_id=\"b0000009\", wait_ms) to read or wait for output.";
        bridge.on_tool_call(
            "aionrs-promoted",
            "ExecCommand",
            &json!({"cmd": "Start-Sleep 45; Write-Output done"}),
        );
        let outcome = bridge.on_tool_result("aionrs-promoted", "ExecCommand", false, promoted, 2_000);
        assert!(
            outcome.keep_result_running,
            "a promoted foreground command must shield its tool result"
        );
        assert_eq!(outcome.frames.len(), 1);
        let frame = &outcome.frames[0];
        assert_eq!(frame.card.call_id, "aionrs-promoted");
        assert_eq!(frame.card.name, "ExecCommand");
        assert_eq!(frame.card.status, ToolCallStatus::Running);
        let (task_id, desc) = background_task_progress(frame);
        assert_eq!(task_id, "b0000009");
        assert_eq!(desc, "Start-Sleep 45; Write-Output done");
        assert_eq!(bridge.live_count(), 1);
    }

    #[test]
    fn bash_output_completed_failed_and_killed_settle_the_card() {
        for (status_line, expected) in [
            ("Status: completed (exit code 0)", ToolCallStatus::Completed),
            ("Status: failed (exit code 2)", ToolCallStatus::Error),
            ("Status: killed", ToolCallStatus::Canceled),
        ] {
            let bridge = BackgroundTaskBridge::new();
            let _ = open_one(&bridge, 1_000);
            bridge.on_tool_call("aionrs-tu2", "BashOutput", &json!({"bash_id": "b0000001"}));
            let content = format!("Task ID: b0000001\n{status_line}\nOutput file: /tmp/b0000001.log\nOutput:\ndone");
            let outcome = bridge.on_tool_result("aionrs-tu2", "BashOutput", false, &content, 2_000);
            assert!(!outcome.keep_result_running);
            assert_eq!(outcome.frames.len(), 1, "{status_line}");
            let frame = &outcome.frames[0];
            assert_eq!(frame.card.call_id, "aionrs-tu1");
            assert_eq!(frame.card.status, expected, "{status_line}");
            assert_eq!(frame.card.name, "ExecCommand");
            assert!(frame.card.description.as_deref().unwrap().contains("bg task b0000001"));
            assert_eq!(background_task_progress(frame).0, "b0000001");
            assert_eq!(bridge.live_count(), 0, "{status_line}");
        }
    }

    #[test]
    fn bash_output_running_keeps_the_card_open() {
        let bridge = BackgroundTaskBridge::new();
        let _ = open_one(&bridge, 1_000);
        bridge.on_tool_call("aionrs-tu2", "BashOutput", &json!({"bash_id": "b0000001"}));
        let content = "Task ID: b0000001\nStatus: running\nOutput file: /tmp/b0000001.log\nOutput:\n(no new output)";
        let outcome = bridge.on_tool_result("aionrs-tu2", "BashOutput", false, content, 2_000);
        assert!(!outcome.keep_result_running);
        assert_eq!(bridge.live_count(), 1);
        // The running refresh is throttled; any emitted frame must stay Running.
        for frame in &outcome.frames {
            assert_eq!(frame.card.status, ToolCallStatus::Running);
        }
    }

    #[test]
    fn kill_shell_result_settles_and_already_finished_noop_parses() {
        let bridge = BackgroundTaskBridge::new();
        let _ = open_one(&bridge, 1_000);
        bridge.on_tool_call("aionrs-tu3", "KillShell", &json!({"shell_id": "b0000001"}));
        let content = "Killed background task b0000001.\nStatus: killed\nOutput file: /tmp/b0000001.log";
        let outcome = bridge.on_tool_result("aionrs-tu3", "KillShell", false, content, 3_000);
        assert_eq!(outcome.frames.len(), 1);
        assert_eq!(outcome.frames[0].card.status, ToolCallStatus::Canceled);
        assert_eq!(bridge.live_count(), 0);

        let (task_id, status) = parse_kill_result(
            "Background task b0000002 is not running: completed (exit code 0).\nOutput file: x",
            None,
        )
        .unwrap();
        assert_eq!(task_id, "b0000002");
        assert_eq!(status, ParsedTaskStatus::Completed);
    }

    #[test]
    fn task_output_command_reuses_bash_output_branch() {
        let bridge = BackgroundTaskBridge::new();
        let _ = open_one(&bridge, 1_000);

        bridge.on_tool_call(
            "aionrs-tu5",
            "TaskOutput",
            &json!({"task_id": "b0000001", "wait_ms": 0}),
        );
        let running = "Task ID: b0000001\nStatus: running\nOutput file: /tmp/b0000001.log\nOutput:\n(no new output)";
        let outcome = bridge.on_tool_result("aionrs-tu5", "TaskOutput", false, running, 3_000);
        assert!(!outcome.keep_result_running);
        assert_eq!(bridge.live_count(), 1, "running TaskOutput keeps the card open");
        for frame in &outcome.frames {
            assert_eq!(frame.card.status, ToolCallStatus::Running);
        }

        // Terminal result without pending input falls back to the `Task ID:`
        // line (same text as render_read_output / BashOutput).
        let completed =
            "Task ID: b0000001\nStatus: completed (exit code 0)\nOutput file: /tmp/b0000001.log\nOutput:\ndone";
        let outcome = bridge.on_tool_result("aionrs-tu6", "TaskOutput", false, completed, 5_000);
        assert_eq!(outcome.frames.len(), 1);
        assert_eq!(outcome.frames[0].card.call_id, "aionrs-tu1");
        assert_eq!(outcome.frames[0].card.status, ToolCallStatus::Completed);
        assert_eq!(background_task_progress(&outcome.frames[0]).0, "b0000001");
        assert_eq!(bridge.live_count(), 0);

        // Killed / failed statuses settle the same way as BashOutput.
        let bridge = BackgroundTaskBridge::new();
        let _ = open_one(&bridge, 1_000);
        bridge.on_tool_call("aionrs-tu7", "TaskOutput", &json!({"task_id": "b0000001"}));
        let failed = "Task ID: b0000001\nStatus: failed (exit code 2)\nOutput file: /tmp/b0000001.log\nOutput:\nboom";
        let outcome = bridge.on_tool_result("aionrs-tu7", "TaskOutput", false, failed, 2_000);
        assert_eq!(outcome.frames.len(), 1);
        assert_eq!(outcome.frames[0].card.status, ToolCallStatus::Error);
        assert_eq!(bridge.live_count(), 0);
    }

    #[test]
    fn task_stop_command_reuses_kill_shell_branch() {
        let bridge = BackgroundTaskBridge::new();
        let _ = open_one(&bridge, 1_000);
        bridge.on_tool_call("aionrs-tu8", "TaskStop", &json!({"task_id": "b0000001"}));
        let killed = "Killed background task b0000001.\nStatus: killed\nOutput file: /tmp/b0000001.log";
        let outcome = bridge.on_tool_result("aionrs-tu8", "TaskStop", false, killed, 4_000);
        assert_eq!(outcome.frames.len(), 1);
        assert_eq!(outcome.frames[0].card.status, ToolCallStatus::Canceled);
        assert_eq!(background_task_progress(&outcome.frames[0]).0, "b0000001");
        assert_eq!(bridge.live_count(), 0);

        // Already-finished noop text (`render_kill_output` non-killed arm).
        let bridge = BackgroundTaskBridge::new();
        let _ = open_one(&bridge, 1_000);
        bridge.on_tool_call("aionrs-tu9", "TaskStop", &json!({"task_id": "b0000001"}));
        let noop = "Background task b0000001 is not running: completed (exit code 0).\nOutput file: /tmp/b0000001.log";
        let outcome = bridge.on_tool_result("aionrs-tu9", "TaskStop", false, noop, 4_000);
        assert_eq!(outcome.frames.len(), 1);
        assert_eq!(outcome.frames[0].card.status, ToolCallStatus::Completed);
        assert_eq!(bridge.live_count(), 0);
    }

    #[test]
    fn task_output_and_stop_skip_subagent_ids() {
        let bridge = BackgroundTaskBridge::new();
        let _ = open_one(&bridge, 1_000);

        let snapshot = "Task ID: sa_1a2b3c4d\nType: subagent\nName: worker\nStatus: running\nTurns: 1\nTokens: 1 in / 1 out\nElapsed: 5ms\nPrompt: hi";
        bridge.on_tool_call(
            "aionrs-sa1",
            "TaskOutput",
            &json!({"task_id": "sa_1a2b3c4d", "wait_ms": 0}),
        );
        let outcome = bridge.on_tool_result("aionrs-sa1", "TaskOutput", false, snapshot, 3_000);
        assert!(
            outcome.frames.is_empty(),
            "sa_ subagent snapshots must not touch background command cards"
        );
        assert_eq!(bridge.live_count(), 1, "unrelated command card stays open");

        // Even with a result line the command parser would accept, a `sa_` id
        // stays out of the command bridge (SubagentBridge owns sub-agents).
        bridge.on_tool_call("aionrs-sa2", "TaskStop", &json!({"task_id": "sa_1a2b3c4d"}));
        let outcome = bridge.on_tool_result(
            "aionrs-sa2",
            "TaskStop",
            false,
            "Background task sa_1a2b3c4d is not running: completed (exit code 0).\nOutput file: x",
            5_000,
        );
        assert!(outcome.frames.is_empty(), "sa_ TaskStop must be skipped");
        assert_eq!(bridge.live_count(), 1);

        // Missing pending input must not fall back to a `sa_` id either.
        let outcome = bridge.on_tool_result("aionrs-sa3", "TaskOutput", false, snapshot, 5_100);
        assert!(
            outcome.frames.is_empty(),
            "sa_ snapshots without pending input must stay skipped"
        );

        // Error results never emit frames.
        bridge.on_tool_call("aionrs-err", "TaskStop", &json!({"task_id": "b0000001"}));
        let outcome = bridge.on_tool_result("aionrs-err", "TaskStop", true, "not found", 6_000);
        assert!(outcome.frames.is_empty());
        assert_eq!(bridge.live_count(), 1);
    }

    #[test]
    fn list_background_tasks_settles_terminal_cards_only() {
        let bridge = BackgroundTaskBridge::new();
        let _ = open_one(&bridge, 1_000);
        bridge.on_tool_call("aionrs-tu4", "ListBackgroundTasks", &json!({}));
        let content = "Background tasks (2):\n- b0000001 | completed | exit=0 | 12ms | cmd\n- b0000009 | running | exit=- | 3ms | other";
        let outcome = bridge.on_tool_result("aionrs-tu4", "ListBackgroundTasks", false, content, 4_000);
        assert_eq!(outcome.frames.len(), 1);
        assert_eq!(outcome.frames[0].card.status, ToolCallStatus::Completed);
        assert_eq!(bridge.live_count(), 0);
    }

    #[test]
    fn monitor_running_result_refreshes_card_activity() {
        let bridge = BackgroundTaskBridge::new();
        let _ = open_one(&bridge, 1_000);
        assert_eq!(
            bridge.live_count_within_ttl(3_000, 1_000),
            0,
            "card is stale before the Monitor call"
        );
        bridge.on_tool_call(
            "aionrs-mon1",
            "Monitor",
            &json!({"task_id": "b0000001", "until": "READY", "timeout_ms": 30_000}),
        );
        let content = "Task ID: b0000001\nStatus: running\nOutput file: /tmp/b0000001.log\nOutput:\nline 1\n[Monitor: matched \"READY\" after 2.0s]";
        let outcome = bridge.on_tool_result("aionrs-mon1", "Monitor", false, content, 5_000);
        assert!(!outcome.keep_result_running);
        assert_eq!(bridge.live_count(), 1, "Monitor must not open a second card");
        // The running refresh is throttled; any emitted frame must stay Running.
        for frame in &outcome.frames {
            assert_eq!(frame.card.status, ToolCallStatus::Running);
            assert_eq!(background_task_progress(frame).0, "b0000001");
        }
        assert_eq!(
            bridge.live_count_within_ttl(5_500, 1_000),
            1,
            "Monitor activity at 5_000 must refresh the card"
        );
    }

    #[test]
    fn monitor_terminal_result_settles_card() {
        for (status_line, expected) in [
            ("Status: completed (exit code 0)", ToolCallStatus::Completed),
            ("Status: failed (exit code 2)", ToolCallStatus::Error),
            ("Status: killed", ToolCallStatus::Canceled),
        ] {
            let bridge = BackgroundTaskBridge::new();
            let _ = open_one(&bridge, 1_000);
            bridge.on_tool_call("aionrs-mon2", "Monitor", &json!({"task_id": "b0000001"}));
            let content = format!(
                "Task ID: b0000001\n{status_line}\nOutput file: /tmp/b0000001.log\nOutput:\ndone\n[Monitor: task finished]"
            );
            let outcome = bridge.on_tool_result("aionrs-mon2", "Monitor", false, &content, 2_000);
            assert!(!outcome.keep_result_running);
            assert_eq!(outcome.frames.len(), 1, "{status_line}");
            let frame = &outcome.frames[0];
            assert_eq!(frame.card.call_id, "aionrs-tu1");
            assert_eq!(frame.card.status, expected, "{status_line}");
            assert_eq!(background_task_progress(frame).0, "b0000001");
            assert_eq!(bridge.live_count(), 0, "{status_line}");
        }
    }

    #[test]
    fn monitor_falls_back_to_task_id_line_and_ignores_subagent_ids() {
        let bridge = BackgroundTaskBridge::new();
        let _ = open_one(&bridge, 1_000);

        // `sa_...` sub-agent ids are owned by SubagentBridge: ignored here.
        bridge.on_tool_call("aionrs-mon-sa", "Monitor", &json!({"task_id": "sa_1a2b3c4d"}));
        let subagent = "Task ID: sa_1a2b3c4d\nStatus: completed (exit code 0)\nOutput:\n[Monitor: task finished]";
        let outcome = bridge.on_tool_result("aionrs-mon-sa", "Monitor", false, subagent, 2_000);
        assert!(outcome.frames.is_empty());
        assert_eq!(bridge.live_count(), 1, "the command card stays open");

        // A missing input task_id falls back to the `Task ID:` line.
        bridge.on_tool_call("aionrs-mon-fallback", "Monitor", &json!({"until": "READY"}));
        let content = "Task ID: b0000001\nStatus: completed (exit code 0)\nOutput:\ndone\n[Monitor: task finished]";
        let outcome = bridge.on_tool_result("aionrs-mon-fallback", "Monitor", false, content, 3_000);
        assert_eq!(outcome.frames.len(), 1);
        assert_eq!(outcome.frames[0].card.status, ToolCallStatus::Completed);
        assert_eq!(bridge.live_count(), 0);
    }

    #[test]
    fn monitor_without_card_or_unknown_id_is_noop() {
        let bridge = BackgroundTaskBridge::new();
        bridge.on_tool_call("aionrs-mon-missing", "Monitor", &json!({"task_id": "b0000009"}));
        let content = "Task ID: b0000009\nStatus: completed (exit code 0)\nOutput:\ndone\n[Monitor: task finished]";
        let outcome = bridge.on_tool_result("aionrs-mon-missing", "Monitor", false, content, 2_000);
        assert!(outcome.frames.is_empty());
        assert!(!outcome.keep_result_running);
        assert_eq!(bridge.live_count(), 0);

        bridge.on_tool_call("aionrs-mon-empty", "Monitor", &json!({"task_id": "b0000009"}));
        let outcome = bridge.on_tool_result("aionrs-mon-empty", "Monitor", false, "(no new output)", 3_000);
        assert!(outcome.frames.is_empty());
        assert_eq!(bridge.live_count(), 0);
    }

    #[test]
    fn malformed_or_unrelated_results_do_not_open_cards() {
        let bridge = BackgroundTaskBridge::new();
        // Background launch with an error result: no card, result not shielded.
        bridge.on_tool_call(
            "aionrs-t1",
            "ExecCommand",
            &json!({"cmd": "bad", "run_in_background": true}),
        );
        let outcome = bridge.on_tool_result("aionrs-t1", "ExecCommand", true, "Invalid shell", 1_000);
        assert!(!outcome.keep_result_running);
        assert!(outcome.frames.is_empty());
        assert_eq!(bridge.live_count(), 0);

        // Result without the task-id line falls through to the ordinary tool path.
        bridge.on_tool_call(
            "aionrs-t2",
            "ExecCommand",
            &json!({"cmd": "x", "run_in_background": true}),
        );
        let outcome = bridge.on_tool_result("aionrs-t2", "ExecCommand", false, "Exit code: 0", 1_000);
        assert!(!outcome.keep_result_running);
        assert!(outcome.frames.is_empty());
        assert_eq!(bridge.live_count(), 0);

        // An ordinary foreground result has no launch prefix → no card.
        bridge.on_tool_call("aionrs-t3", "ExecCommand", &json!({"cmd": "echo hi"}));
        let outcome = bridge.on_tool_result("aionrs-t3", "ExecCommand", false, "Exit code: 0\nSTDOUT:\nhi", 1_000);
        assert!(
            !outcome.keep_result_running,
            "ordinary foreground results are not background starts"
        );
        assert!(outcome.frames.is_empty());
        assert_eq!(bridge.live_count(), 0);

        // Unknown task ids on management tools produce nothing.
        bridge.on_tool_call("aionrs-t4", "BashOutput", &json!({"bash_id": "bmissing"}));
        let outcome = bridge.on_tool_result(
            "aionrs-t4",
            "BashOutput",
            false,
            "Task ID: bmissing\nStatus: completed (exit code 0)",
            1_000,
        );
        assert!(outcome.frames.is_empty());
    }

    #[test]
    fn settle_all_settles_remaining_cards_and_is_idempotent() {
        let bridge = BackgroundTaskBridge::new();
        let _ = open_one(&bridge, 1_000);
        let frames = bridge.settle_all(CardStatus::Cancelled, 5_000);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].card.status, ToolCallStatus::Canceled);
        assert_eq!(bridge.live_count(), 0);
        assert!(bridge.settle_all(CardStatus::Cancelled, 6_000).is_empty());
    }

    // REQ-044 #1: the pushed terminal update settles the card by task id even
    // with no BashOutput/ListBackgroundTasks/KillShell call, carrying the
    // terminal note (exit code / killed).
    #[test]
    fn settle_task_by_id_settles_card_with_terminal_note() {
        let bridge = BackgroundTaskBridge::new();
        let _ = open_one(&bridge, 1_000);

        let frame = bridge
            .settle_task("b0000001", CardStatus::Completed, Some("exit 0".to_owned()), 2_000)
            .expect("terminal update settles the card");
        assert_eq!(frame.card.call_id, "aionrs-tu1");
        assert_eq!(frame.card.status, ToolCallStatus::Completed);
        let description = frame.card.description.as_deref().unwrap_or_default();
        assert!(
            description.contains("bg task b0000001") && description.ends_with("exit 0"),
            "terminal note must render: {description:?}"
        );
        match frame.card.progress.as_ref() {
            Some(ToolProgress::BackgroundTask { note, .. }) => {
                assert_eq!(note.as_deref(), Some("exit 0"), "BUG-210: note mirrors into progress");
            }
            other => panic!("expected BackgroundTask progress, got {other:?}"),
        }
        assert_eq!(bridge.live_count(), 0);
        assert!(
            bridge
                .settle_task("b0000001", CardStatus::Errored, None, 3_000)
                .is_none(),
            "a second terminal update must not emit twice"
        );
    }

    #[test]
    fn settle_task_without_note_leaves_progress_note_absent() {
        let bridge = BackgroundTaskBridge::new();
        let running = open_one(&bridge, 1_000);
        match running.card.progress.as_ref() {
            Some(ToolProgress::BackgroundTask { note, .. }) => {
                assert_eq!(note.as_deref(), None, "running card has no note");
                let v = serde_json::to_value(&running.card).unwrap();
                assert!(v["progress"].get("note").is_none(), "running frame omits note: {v}");
            }
            other => panic!("expected BackgroundTask progress, got {other:?}"),
        }

        let frame = bridge
            .settle_task("b0000001", CardStatus::Errored, None, 2_000)
            .expect("terminal update settles the card");
        match frame.card.progress.as_ref() {
            Some(ToolProgress::BackgroundTask { note, .. }) => {
                assert_eq!(note.as_deref(), None, "no note supplied leaves note absent");
            }
            other => panic!("expected BackgroundTask progress, got {other:?}"),
        }
        let v = serde_json::to_value(&frame.card).unwrap();
        assert!(
            v["progress"].get("note").is_none(),
            "settled frame omits absent note: {v}"
        );
    }

    #[test]
    fn settle_task_unknown_id_is_noop() {
        let bridge = BackgroundTaskBridge::new();
        let _ = open_one(&bridge, 1_000);
        assert!(
            bridge
                .settle_task("bmissing", CardStatus::Completed, None, 2_000)
                .is_none()
        );
        assert_eq!(bridge.live_count(), 1, "the unrelated live card stays");
    }

    // REQ-044 #2 defense: a card with no activity past TTL stops protecting
    // idle reclaim (logged once) but stays tracked so a late settle still works.
    #[test]
    fn live_count_within_ttl_expires_stale_card_without_dropping_it() {
        let bridge = BackgroundTaskBridge::new();
        let _ = open_one(&bridge, 1_000);

        assert_eq!(bridge.live_count_within_ttl(2_000, 1_000), 1, "at TTL boundary");
        assert_eq!(bridge.live_count_within_ttl(2_001, 1_000), 0, "past TTL");
        assert_eq!(bridge.live_count_within_ttl(3_000, 1_000), 0);
        assert_eq!(bridge.live_count(), 1, "card remains tracked for late settle");
        assert!(
            bridge
                .settle_task("b0000001", CardStatus::Errored, Some("failed".into()), 3_001)
                .is_some(),
            "a stale card can still be settled by a late terminal event"
        );
    }

    #[test]
    fn running_bash_output_refresh_extends_idle_ttl() {
        let bridge = BackgroundTaskBridge::new();
        let _ = open_one(&bridge, 1_000);
        bridge.on_tool_call("aionrs-tu2", "BashOutput", &json!({"bash_id": "b0000001"}));
        let content = "Task ID: b0000001\nStatus: running\nOutput file: /tmp/b0000001.log\nOutput:\nworking";
        let outcome = bridge.on_tool_result("aionrs-tu2", "BashOutput", false, content, 5_000);
        assert!(!outcome.keep_result_running);

        assert_eq!(
            bridge.live_count_within_ttl(5_500, 1_000),
            1,
            "activity at 5_000 keeps the card fresh"
        );
        assert_eq!(
            bridge.live_count_within_ttl(6_001, 1_000),
            0,
            "expires one TTL after the last refresh, not after open"
        );
    }

    #[test]
    fn summarize_command_uses_first_line_and_truncates() {
        assert_eq!(summarize_command("echo hi\necho bye").as_deref(), Some("echo hi"));
        assert_eq!(summarize_command("   \n  "), None);
        let long = "x".repeat(150);
        let summary = summarize_command(&long).unwrap();
        assert_eq!(summary.chars().count(), DESC_MAX_CHARS);
        assert!(summary.ends_with('…'));
    }
}
