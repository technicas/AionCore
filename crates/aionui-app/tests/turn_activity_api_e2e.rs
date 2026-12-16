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
