//! E2E tests for the REQ-037 TurnActivity history API (stage 2).

mod common;

use aionui_api_types::{
    HeaderTitleKind, TitleSource, TurnActivity, TurnActivityBlock, TurnActivityBlockKind, TurnActivityBlockStatus,
    TurnActivityCounts, TurnActivityHeader, TurnActivityStatus,
};
use aionui_db::{ITurnActivityRepository, SqliteTurnActivityRepository, TurnActivityRow};
use axum::http::StatusCode;
use serde_json::json;
use tower::ServiceExt;

use common::{body_json, build_app, get_with_token, json_with_token, setup_and_login};

fn snapshot(conversation_id: &str, turn_id: &str, started_at_ms: i64, status: TurnActivityStatus) -> TurnActivity {
    TurnActivity {
        schema_version: 1,
        conversation_id: conversation_id.into(),
        turn_id: turn_id.into(),
        assistant_msg_id: Some(format!("msg-{turn_id}")),
        started_at_ms,
        ended_at_ms: match status {
            TurnActivityStatus::Running | TurnActivityStatus::Blocked => None,
            _ => Some(started_at_ms + 50),
        },
        status,
        revision: 3,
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
            id: "text:1".into(),
            seq: 1,
            kind: TurnActivityBlockKind::TextNote,
            status: TurnActivityBlockStatus::Done,
            started_at_ms,
            ended_at_ms: Some(started_at_ms + 10),
            parent_id: None,
            title_kind: None,
            title_text: None,
            label: None,
            raw_name: None,
            description: Some("summary".into()),
            detail_ref: None,
            progress: None,
            group_kind: None,
            subagent: None,
            children: Vec::new(),
        }],
        truncated: false,
    }
}

async fn insert_activity(
    services: &aionui_app::AppServices,
    user_id: &str,
    conversation_id: &str,
    turn_id: &str,
    started_at_ms: i64,
) {
    let repo = SqliteTurnActivityRepository::new(services.database.pool().clone());
    let snap = snapshot(conversation_id, turn_id, started_at_ms, TurnActivityStatus::Done);
    let row = TurnActivityRow {
        conversation_id: conversation_id.into(),
        turn_id: turn_id.into(),
        assistant_msg_id: snap.assistant_msg_id.clone(),
        schema_version: 1,
        status: "done".into(),
        started_at_ms,
        ended_at_ms: snap.ended_at_ms,
        revision: 3,
        header_json: serde_json::to_string(&snap.header).unwrap(),
        blocks_json: serde_json::to_string(&snap.blocks).unwrap(),
        truncated: false,
        created_at_ms: started_at_ms,
        updated_at_ms: started_at_ms,
    };
    assert!(repo.upsert(user_id, &row).await.unwrap());
}

#[tokio::test]
async fn turn_activities_history_api_paging_single_and_empty() {
    let (mut app, services) = build_app().await;
    let (token, csrf) = setup_and_login(&mut app, &services, "admin", "StrongP@ss1").await;

    // Create a conversation through the API.
    let req = json_with_token(
        "POST",
        "/api/conversations",
        json!({"type": "acp", "name": "Activity History", "extra": {}}),
        &token,
        &csrf,
    );
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let conv_id = body_json(resp).await["data"]["id"].as_str().unwrap().to_owned();
    let user_id = services
        .conversation_repo
        .owner_user_id(&conv_id)
        .await
        .unwrap()
        .unwrap();

    // Empty list.
    let resp = app
        .clone()
        .oneshot(get_with_token(
            &format!("/api/conversations/{conv_id}/turn-activities"),
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["success"], true);
    assert_eq!(json["data"]["items"], json!([]));
    assert_eq!(json["data"]["has_more"], false);

    // Insert three activities at distinct times.
    insert_activity(&services, &user_id, &conv_id, "turn-1", 1_000).await;
    insert_activity(&services, &user_id, &conv_id, "turn-2", 2_000).await;
    insert_activity(&services, &user_id, &conv_id, "turn-3", 3_000).await;

    // Page 1 (limit=2): newest first, has_more=true, no null fields.
    let resp = app
        .clone()
        .oneshot(get_with_token(
            &format!("/api/conversations/{conv_id}/turn-activities?limit=2"),
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let raw = body_json(resp).await;
    let text = serde_json::to_string(&raw).unwrap();
    assert!(!text.contains(":null"), "history response must not emit null: {text}");
    assert_eq!(raw["data"]["items"].as_array().unwrap().len(), 2);
    assert_eq!(raw["data"]["items"][0]["turn_id"], "turn-3");
    assert_eq!(raw["data"]["items"][1]["turn_id"], "turn-2");
    assert_eq!(raw["data"]["items"][0]["status"], "done");
    assert_eq!(raw["data"]["items"][0]["blocks"][0]["kind"], "text_note");
    assert_eq!(raw["data"]["items"][0]["revision"], 3);
    assert_eq!(raw["data"]["has_more"], true);

    // Page 2 via keyset cursor.
    let resp = app
        .clone()
        .oneshot(get_with_token(
            &format!(
                "/api/conversations/{conv_id}/turn-activities?limit=2&before_started_at_ms=2000&before_turn_id=turn-2"
            ),
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let raw = body_json(resp).await;
    assert_eq!(raw["data"]["items"].as_array().unwrap().len(), 1);
    assert_eq!(raw["data"]["items"][0]["turn_id"], "turn-1");
    assert_eq!(raw["data"]["has_more"], false);

    // Single snapshot (resync).
    let resp = app
        .clone()
        .oneshot(get_with_token(
            &format!("/api/conversations/{conv_id}/turn-activities/turn-2"),
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let raw = body_json(resp).await;
    assert_eq!(raw["data"]["turn_id"], "turn-2");
    assert_eq!(raw["data"]["schema_version"], 1);
    assert_eq!(raw["data"]["blocks"][0]["id"], "text:1");

    // Missing turn → 404.
    let resp = app
        .clone()
        .oneshot(get_with_token(
            &format!("/api/conversations/{conv_id}/turn-activities/turn-missing"),
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    // Unknown conversation → 404.
    let resp = app
        .clone()
        .oneshot(get_with_token(
            "/api/conversations/conv_missing/turn-activities",
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    // Cross-user access: another logged-in user cannot read this conversation → 404.
    let (other_token, _) = setup_and_login(&mut app, &services, "other_user", "StrongP@ss1").await;
    let resp = app
        .clone()
        .oneshot(get_with_token(
            &format!("/api/conversations/{conv_id}/turn-activities"),
            &other_token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    let resp = app
        .oneshot(get_with_token(
            &format!("/api/conversations/{conv_id}/turn-activities/turn-2"),
            &other_token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn startup_recovery_rewrites_stopped_header_blocks_and_is_idempotent() {
    use aionui_api_types::{
        ActivityDetailRef, HeaderTitleKind, TitleSource, ToolGroupKind, TurnActivityBlock, TurnActivityBlockKind,
        TurnActivityBlockStatus, TurnActivityCounts, TurnActivityHeader,
    };
    let (mut app, services) = build_app().await;
    let (token, csrf) = setup_and_login(&mut app, &services, "admin", "StrongP@ss1").await;
    let req = json_with_token(
        "POST",
        "/api/conversations",
        json!({"type": "acp", "name": "Recovery", "extra": {}}),
        &token,
        &csrf,
    );
    let resp = app.clone().oneshot(req).await.unwrap();
    let conv_id = body_json(resp).await["data"]["id"].as_str().unwrap().to_owned();
    let user_id = services
        .conversation_repo
        .owner_user_id(&conv_id)
        .await
        .unwrap()
        .unwrap();

    // Seed a legacy interrupted row: running/blocked with WaitingApproval header,
    // an open tool_call inside a running parallel group, and a blocked permission.
    let header = TurnActivityHeader {
        title_kind: HeaderTitleKind::WaitingApproval,
        title_text: Some("Write file".into()),
        title_label: None,
        raw_tool_name: None,
        title_source: TitleSource::Status,
        elapsed_ms: None,
        step_count: 1,
        counts: TurnActivityCounts {
            running: 1,
            blocked: 1,
            ..Default::default()
        },
        title_rev: 2,
    };
    let blocks = vec![
        TurnActivityBlock {
            id: "perm:req-1".into(),
            seq: 1,
            kind: TurnActivityBlockKind::Permission,
            status: TurnActivityBlockStatus::Blocked,
            started_at_ms: 1_000,
            ended_at_ms: None,
            parent_id: None,
            title_kind: Some(HeaderTitleKind::WaitingApproval),
            title_text: Some("Write file".into()),
            label: None,
            raw_name: None,
            description: None,
            detail_ref: Some(ActivityDetailRef {
                message_id: None,
                call_id: Some("req-1".into()),
                source: Some("permission".into()),
            }),
            progress: None,
            group_kind: None,
            subagent: None,
            children: Vec::new(),
        },
        TurnActivityBlock {
            id: "parallel:1".into(),
            seq: 2,
            kind: TurnActivityBlockKind::ToolGroup,
            status: TurnActivityBlockStatus::Running,
            started_at_ms: 1_000,
            ended_at_ms: None,
            parent_id: None,
            title_kind: Some(HeaderTitleKind::ParallelTasks),
            title_text: None,
            label: None,
            raw_name: None,
            description: None,
            detail_ref: None,
            progress: None,
            subagent: None,
            group_kind: Some(ToolGroupKind::ParallelTasks),
            children: vec![TurnActivityBlock {
                id: "call-1".into(),
                seq: 3,
                kind: TurnActivityBlockKind::ToolCall,
                status: TurnActivityBlockStatus::Running,
                started_at_ms: 1_000,
                ended_at_ms: None,
                parent_id: Some("parallel:1".into()),
                title_kind: Some(HeaderTitleKind::ToolStep),
                title_text: None,
                label: None,
                raw_name: Some("Bash".into()),
                description: None,
                detail_ref: None,
                progress: None,
                group_kind: None,
                subagent: None,
                children: Vec::new(),
            }],
        },
    ];
    let repo = SqliteTurnActivityRepository::new(services.database.pool().clone());
    let row = TurnActivityRow {
        conversation_id: conv_id.clone(),
        turn_id: "turn-crash".into(),
        assistant_msg_id: Some("msg-crash".into()),
        schema_version: 1,
        status: "blocked".into(),
        started_at_ms: 1_000,
        ended_at_ms: None,
        revision: 5,
        header_json: serde_json::to_string(&header).unwrap(),
        blocks_json: serde_json::to_string(&blocks).unwrap(),
        truncated: false,
        created_at_ms: 1_000,
        updated_at_ms: 1_000,
    };
    assert!(repo.upsert(&user_id, &row).await.unwrap());

    let before = aionui_common::now_ms();
    services
        .conversation_service
        .recover_stale_runtime_state_on_startup()
        .await;

    // Read through the history API.
    let resp = app
        .clone()
        .oneshot(get_with_token(
            &format!("/api/conversations/{conv_id}/turn-activities/turn-crash"),
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let raw = body_json(resp).await;
    let data = &raw["data"];
    assert_eq!(data["status"], "stopped");
    let ended = data["ended_at_ms"].as_i64().expect("ended_at_ms closed");
    assert!(ended >= before);
    assert_eq!(data["revision"], 6, "revision incremented");
    assert_eq!(data["header"]["title_kind"], "Stopped");
    assert_eq!(data["header"]["title_source"], "Status");
    assert!(data["header"].get("title_text").is_none(), "stale title_text cleared");
    assert_eq!(data["header"]["elapsed_ms"], ended - 1_000);
    assert_eq!(data["header"]["counts"]["running"], 0);
    assert_eq!(data["header"]["counts"]["blocked"], 0);
    assert_eq!(data["header"]["counts"]["stopped"], 2);
    assert_eq!(data["header"]["step_count"], 1);
    assert_eq!(data["header"]["title_rev"], 3);
    let api_blocks = data["blocks"].as_array().unwrap();
    assert_eq!(api_blocks.len(), 2);
    assert_eq!(api_blocks[0]["status"], "stopped");
    assert_eq!(api_blocks[1]["status"], "stopped");
    assert_eq!(api_blocks[1]["children"][0]["status"], "stopped");
    assert!(api_blocks[1]["children"][0]["ended_at_ms"].is_i64());
    let text = serde_json::to_string(data).unwrap();
    assert!(!text.contains(":null"), "recovered response must not emit null: {text}");

    // DB row itself was rewritten (not just read-path normalized).
    let stored = repo.get(&user_id, &conv_id, "turn-crash").await.unwrap().unwrap();
    assert_eq!(stored.status, "stopped");
    assert_eq!(stored.revision, 6);
    let stored_header: serde_json::Value = serde_json::from_str(&stored.header_json).unwrap();
    assert_eq!(stored_header["title_kind"], "Stopped");
    let stored_blocks: serde_json::Value = serde_json::from_str(&stored.blocks_json).unwrap();
    assert!(
        stored_blocks
            .as_array()
            .unwrap()
            .iter()
            .all(|b| b["status"] == "stopped")
    );

    // Idempotent second startup sweep: no unfinished rows left, revision stays.
    services
        .conversation_service
        .recover_stale_runtime_state_on_startup()
        .await;
    let stored = repo.get(&user_id, &conv_id, "turn-crash").await.unwrap().unwrap();
    assert_eq!(stored.revision, 6, "second recovery must not bump revision again");
    assert_eq!(stored.status, "stopped");
}
