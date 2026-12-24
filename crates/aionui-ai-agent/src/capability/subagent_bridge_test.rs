use aion_agent::output::SubagentUpdateEvent;
use aion_protocol::events::SubagentStatus;

use super::*;
use crate::protocol::events::ToolCallStatus;
use crate::protocol::events::tool_call::{BackgroundTaskKind, ToolProgress};

fn update(status: SubagentStatus) -> SubagentUpdateEvent {
    SubagentUpdateEvent {
        subagent_id: "sa_1".to_owned(),
        name: "worker".to_owned(),
        status,
        parent_call_id: Some("call_spawn".to_owned()),
        description: Some("summarize src/a".to_owned()),
        turns: Some(2),
        tokens_in: Some(20),
        tokens_out: Some(8),
        elapsed_ms: Some(1500),
        steps_total: None,
        result_excerpt: None,
        error_excerpt: None,
        agent_type: None,
    }
}

#[test]
fn running_update_opens_subagent_card() {
    let bridge = SubagentBridge::new();
    let frames = bridge.on_update(&update(SubagentStatus::Running), 1_000);

    assert_eq!(frames.len(), 1);
    assert_eq!(bridge.live_count(), 1);
    let frame = &frames[0];
    assert!(!frame.settle_only);
    assert_eq!(frame.card.call_id, "sa_1");
    assert_eq!(frame.card.status, ToolCallStatus::Running);
    let description = frame.card.description.as_deref().unwrap_or_default();
    assert!(
        description.contains("summarize src/a") && description.contains("subagent sa_1"),
        "headline should carry the description and subagent id: {description:?}"
    );
    match &frame.card.progress {
        Some(ToolProgress::BackgroundTask {
            task_kind,
            task_id,
            description: task_description,
            elapsed_ms,
            subagent,
            note,
        }) => {
            assert_eq!(*task_kind, BackgroundTaskKind::Subagent);
            assert_eq!(task_id, "sa_1");
            assert_eq!(task_description.as_deref(), Some("summarize src/a"));
            assert_eq!(*elapsed_ms, 0);
            assert_eq!(note, &None, "subagent cards carry no terminal note");
            let meta = subagent.as_ref().expect("subagent metadata");
            assert_eq!(meta.status, aionui_api_types::TurnActivitySubagentStatus::Running);
            assert_eq!(meta.turns, Some(2));
            assert_eq!(meta.tokens_in, Some(20));
            assert_eq!(meta.tokens_out, Some(8));
            assert_eq!(meta.elapsed_ms, Some(1_500));
            assert_eq!(meta.parent_call_id.as_deref(), Some("call_spawn"));
        }
        other => panic!("expected BackgroundTask progress, got {other:?}"),
    }
}

#[test]
fn repeated_running_update_reuses_same_card() {
    let bridge = SubagentBridge::new();
    let first = bridge.on_update(&update(SubagentStatus::Running), 1_000);
    assert_eq!(first.len(), 1);
    let second = bridge.on_update(&update(SubagentStatus::Running), 2_500);
    assert_eq!(second.len(), 1, "a resumed running update refreshes the existing card");
    assert_eq!(second[0].card.call_id, "sa_1");
    assert_eq!(bridge.live_count(), 1);
    match &second[0].card.progress {
        Some(ToolProgress::BackgroundTask { elapsed_ms, .. }) => assert_eq!(*elapsed_ms, 1_500),
        other => panic!("expected BackgroundTask progress, got {other:?}"),
    }
}

#[test]
fn terminal_updates_settle_the_card_with_mapped_status() {
    let cases = [
        (SubagentStatus::Completed, ToolCallStatus::Completed),
        (SubagentStatus::Failed, ToolCallStatus::Error),
        (SubagentStatus::Interrupted, ToolCallStatus::Canceled),
        (SubagentStatus::Closed, ToolCallStatus::Canceled),
    ];
    for (subagent_status, expected) in cases {
        let bridge = SubagentBridge::new();
        bridge.on_update(&update(SubagentStatus::Running), 1_000);
        let frames = bridge.on_update(&update(subagent_status), 2_000);
        assert_eq!(frames.len(), 1, "status {subagent_status:?}");
        assert!(!frames[0].settle_only);
        assert_eq!(frames[0].card.call_id, "sa_1");
        assert_eq!(
            frames[0].card.status, expected,
            "status {subagent_status:?} must map to {expected:?}"
        );
        assert_eq!(bridge.live_count(), 0);
    }
}

#[test]
fn unknown_terminal_update_emits_settle_only_frame() {
    let bridge = SubagentBridge::new();
    let frames = bridge.on_update(&update(SubagentStatus::Completed), 2_000);

    assert_eq!(frames.len(), 1);
    assert!(frames[0].settle_only, "never opened here → settle existing rows only");
    assert_eq!(frames[0].card.call_id, "sa_1");
    assert_eq!(frames[0].card.status, ToolCallStatus::Completed);
    assert_eq!(bridge.live_count(), 0, "settle-only must not insert a live card");
}

#[test]
fn settle_all_closes_every_live_card() {
    let bridge = SubagentBridge::new();
    bridge.on_update(&update(SubagentStatus::Running), 1_000);
    let mut other = update(SubagentStatus::Running);
    other.subagent_id = "sa_2".to_owned();
    other.name = "second".to_owned();
    other.description = None;
    bridge.on_update(&other, 1_000);
    assert_eq!(bridge.live_count(), 2);

    let frames = bridge.settle_all(CardStatus::Cancelled, 3_000);

    assert_eq!(frames.len(), 2);
    assert!(frames.iter().all(|frame| !frame.settle_only));
    assert!(frames.iter().all(|frame| frame.card.status == ToolCallStatus::Canceled));
    assert_eq!(bridge.live_count(), 0);
    assert!(bridge.settle_all(CardStatus::Cancelled, 3_000).is_empty());
}

#[test]
fn missing_description_falls_back_to_subagent_name() {
    let bridge = SubagentBridge::new();
    let mut event = update(SubagentStatus::Running);
    event.description = None;
    let frames = bridge.on_update(&event, 1_000);
    let description = frames[0].card.description.as_deref().unwrap_or_default();
    assert!(
        description.contains("worker") && description.contains("subagent sa_1"),
        "headline should fall back to the subagent name: {description:?}"
    );
    match &frames[0].card.progress {
        Some(ToolProgress::BackgroundTask { description, .. }) => {
            assert_eq!(description.as_deref(), Some("worker"));
        }
        other => panic!("expected BackgroundTask progress, got {other:?}"),
    }
}

#[test]
fn subagent_live_count_within_ttl_expires_and_running_refreshes() {
    let bridge = SubagentBridge::new();
    bridge.on_update(&update(SubagentStatus::Running), 1_000);
    assert_eq!(bridge.live_count_within_ttl(2_000, 1_000), 1, "at TTL boundary");
    assert_eq!(bridge.live_count_within_ttl(2_001, 1_000), 0, "past TTL");
    bridge.on_update(&update(SubagentStatus::Running), 5_000);
    assert_eq!(
        bridge.live_count_within_ttl(5_500, 1_000),
        1,
        "a running update refreshes the TTL clock"
    );
    assert_eq!(bridge.live_count(), 1, "TTL expiration keeps the card tracked");
    let frames = bridge.on_update(&update(SubagentStatus::Completed), 6_000);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].card.status, ToolCallStatus::Completed);
}

#[test]
fn terminal_updates_carry_mapped_subagent_metadata() {
    use aionui_api_types::TurnActivitySubagentStatus;
    for (input, expected) in [
        (SubagentStatus::Completed, TurnActivitySubagentStatus::Completed),
        (SubagentStatus::Failed, TurnActivitySubagentStatus::Failed),
        (SubagentStatus::Interrupted, TurnActivitySubagentStatus::Interrupted),
        (SubagentStatus::Closed, TurnActivitySubagentStatus::Closed),
    ] {
        let bridge = SubagentBridge::new();
        bridge.on_update(&update(SubagentStatus::Running), 1_000);
        let frames = bridge.on_update(&update(input), 2_000);
        assert_eq!(frames.len(), 1, "{input:?}");
        let Some(ToolProgress::BackgroundTask { subagent, .. }) = frames[0].card.progress.as_ref() else {
            panic!("expected BackgroundTask progress");
        };
        let meta = subagent.as_ref().expect("terminal frame carries subagent metadata");
        assert_eq!(meta.status, expected, "{input:?}");
        assert_eq!(meta.turns, Some(2));
        assert_eq!(meta.tokens_in, Some(20));
        assert_eq!(meta.tokens_out, Some(8));
        assert_eq!(meta.elapsed_ms, Some(1_500));
        assert_eq!(meta.parent_call_id.as_deref(), Some("call_spawn"));
        assert!(meta.result_excerpt.is_none(), "absent source excerpt maps to None");
        assert!(meta.error_excerpt.is_none(), "absent source excerpt maps to None");
        assert!(meta.steps_total.is_none(), "absent source steps_total maps to None");
    }
}

#[test]
fn unknown_terminal_settle_only_frame_also_carries_metadata() {
    let bridge = SubagentBridge::new();
    let frames = bridge.on_update(&update(SubagentStatus::Failed), 2_000);
    assert_eq!(frames.len(), 1);
    assert!(frames[0].settle_only);
    let Some(ToolProgress::BackgroundTask { subagent, .. }) = frames[0].card.progress.as_ref() else {
        panic!("expected BackgroundTask progress");
    };
    let meta = subagent.as_ref().expect("settle-only carries metadata");
    assert_eq!(meta.status, aionui_api_types::TurnActivitySubagentStatus::Failed);
    assert_eq!(meta.turns, Some(2));
}

#[test]
fn terminal_update_maps_result_error_excerpts_and_steps_total() {
    let bridge = SubagentBridge::new();
    bridge.on_update(&update(SubagentStatus::Running), 1_000);
    let mut done = update(SubagentStatus::Completed);
    done.result_excerpt = Some("finished the job".into());
    done.error_excerpt = Some("   ".into());
    done.steps_total = Some(11);
    let frames = bridge.on_update(&done, 2_000);
    assert_eq!(frames.len(), 1);
    let Some(ToolProgress::BackgroundTask { subagent, .. }) = frames[0].card.progress.as_ref() else {
        panic!("expected BackgroundTask progress");
    };
    let meta = subagent.as_ref().expect("subagent metadata");
    assert_eq!(meta.result_excerpt.as_deref(), Some("finished the job"));
    assert!(meta.error_excerpt.is_none(), "blank excerpt is normalized away");
    assert_eq!(meta.steps_total, Some(11));
}

#[test]
fn terminal_update_bounds_long_excerpts_to_1000_chars() {
    let bridge = SubagentBridge::new();
    let mut failed = update(SubagentStatus::Failed);
    failed.error_excerpt = Some("x".repeat(2_000));
    let frames = bridge.on_update(&failed, 2_000);
    let Some(ToolProgress::BackgroundTask { subagent, .. }) = frames[0].card.progress.as_ref() else {
        panic!("expected BackgroundTask progress");
    };
    let excerpt = subagent
        .as_ref()
        .and_then(|meta| meta.error_excerpt.as_deref())
        .expect("error excerpt");
    assert_eq!(excerpt.chars().count(), aionui_api_types::SUBAGENT_EXCERPT_MAX_CHARS);
    assert!(excerpt.ends_with('…'));
}

fn subagent_meta_of(frames: &[WorkflowProgressData]) -> &aionui_api_types::TurnActivitySubagent {
    let Some(ToolProgress::BackgroundTask { subagent, .. }) = frames[0].card.progress.as_ref() else {
        panic!("expected BackgroundTask progress");
    };
    subagent.as_ref().expect("subagent metadata")
}

#[test]
fn agent_type_propagates_to_turn_activity_subagent() {
    let bridge = SubagentBridge::new();
    let mut running = update(SubagentStatus::Running);
    running.agent_type = Some("fork".into());
    let frames = bridge.on_update(&running, 1_000);
    assert_eq!(subagent_meta_of(&frames).agent_type.as_deref(), Some("fork"));

    let mut completed = update(SubagentStatus::Completed);
    completed.agent_type = Some("fork".into());
    let frames = bridge.on_update(&completed, 2_000);
    assert_eq!(
        subagent_meta_of(&frames).agent_type.as_deref(),
        Some("fork"),
        "terminal frames keep the resolved agent_type"
    );
}

#[test]
fn absent_agent_type_stays_none() {
    let bridge = SubagentBridge::new();
    let frames = bridge.on_update(&update(SubagentStatus::Running), 1_000);
    assert_eq!(subagent_meta_of(&frames).agent_type, None);
}

#[test]
fn agent_type_is_normalized_in_bridge() {
    let long = "x".repeat(40);
    let cases: [(&str, Option<String>); 5] = [
        ("general", Some("general".to_owned())),
        ("  explore  ", Some("explore".to_owned())),
        (long.as_str(), Some("x".repeat(32))),
        ("fo\u{1}o\u{7f}bar", Some("foobar".to_owned())),
        ("  ", None),
    ];
    for (raw, expected) in cases {
        let bridge = SubagentBridge::new();
        let mut event = update(SubagentStatus::Running);
        event.agent_type = Some(raw.to_owned());
        let frames = bridge.on_update(&event, 1_000);
        assert_eq!(subagent_meta_of(&frames).agent_type, expected, "raw={raw:?}");
    }
}
