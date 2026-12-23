use aionui_db::models::{ConversationGoalRow, ConversationRow, MessageRow};
use aionui_db::{
    IConversationGoalRepository, IConversationRepository, SqliteConversationGoalRepository,
    SqliteConversationRepository, init_database_memory,
};

const USER_ID: &str = "system_default_user";

async fn setup() -> (
    SqliteConversationGoalRepository,
    SqliteConversationRepository,
    aionui_db::Database,
) {
    let db = init_database_memory().await.unwrap();
    let goals = SqliteConversationGoalRepository::new(db.pool().clone());
    let conversations = SqliteConversationRepository::new(db.pool().clone());
    (goals, conversations, db)
}

fn conversation(id: &str, user_id: &str) -> ConversationRow {
    ConversationRow {
        id: id.to_owned(),
        user_id: user_id.to_owned(),
        name: "Goal conversation".to_owned(),
        r#type: "acp".to_owned(),
        extra: r#"{"workspace":"/tmp/goal"}"#.to_owned(),
        model: None,
        status: Some("finished".to_owned()),
        source: Some("aionui".to_owned()),
        channel_chat_id: None,
        pinned: false,
        pinned_at: None,
        created_at: 1,
        updated_at: 1,
        project_id: None,
        folder_id: None,
        name_source: None,
    }
}

fn goal(conversation_id: &str, user_id: &str, status: &str) -> ConversationGoalRow {
    ConversationGoalRow {
        conversation_id: conversation_id.to_owned(),
        user_id: user_id.to_owned(),
        text: "Ship the feature".to_owned(),
        done_criteria: Some("tests pass".to_owned()),
        status: status.to_owned(),
        pause_reason: None,
        epoch: 1,
        turns_used: 0,
        wall_clock_started_at: None,
        no_progress_count: 0,
        last_progress_fingerprint: None,
        last_continue_at: None,
        pending_auto_turn_id: None,
        last_terminal_turn_id: None,
        last_stop_reason: None,
        created_at: 10,
        updated_at: 10,
        completed_at: None,
    }
}

fn message(
    id: &str,
    conversation_id: &str,
    msg_type: &str,
    position: &str,
    content: &str,
    hidden: bool,
    created_at: i64,
) -> MessageRow {
    MessageRow {
        id: id.to_owned(),
        conversation_id: conversation_id.to_owned(),
        msg_id: Some(id.to_owned()),
        r#type: msg_type.to_owned(),
        content: content.to_owned(),
        position: Some(position.to_owned()),
        status: Some("finish".to_owned()),
        hidden,
        created_at,
        backend_turn_id: None,
    }
}

#[tokio::test]
async fn goal_crud_upsert_delete_and_owner_isolation() {
    let (goals, conversations, _db) = setup().await;
    sqlx::query(
        "INSERT INTO users (id, username, password_hash, created_at, updated_at) \
         VALUES ('other_user', 'other', 'hash', 1, 1)",
    )
    .execute(_db.pool())
    .await
    .unwrap();
    conversations.create(&conversation("conv-a", USER_ID)).await.unwrap();
    conversations
        .create(&conversation("conv-b", "other_user"))
        .await
        .unwrap();

    assert!(goals.get(USER_ID, "conv-a").await.unwrap().is_none());
    assert!(!goals.upsert(USER_ID, &goal("conv-b", USER_ID, "active")).await.unwrap());
    assert!(goals.get("other_user", "conv-b").await.unwrap().is_none());

    assert!(goals.upsert(USER_ID, &goal("conv-a", USER_ID, "active")).await.unwrap());
    let stored = goals.get(USER_ID, "conv-a").await.unwrap().unwrap();
    assert_eq!(stored.text, "Ship the feature");
    assert_eq!(stored.done_criteria.as_deref(), Some("tests pass"));
    assert!(goals.get("other_user", "conv-a").await.unwrap().is_none());

    let mut updated = stored.clone();
    updated.status = "paused".to_owned();
    updated.pause_reason = Some("user_stop".to_owned());
    updated.turns_used = 3;
    updated.last_stop_reason = Some("user_stop".to_owned());
    updated.updated_at = 99;
    assert!(goals.upsert(USER_ID, &updated).await.unwrap());
    let stored = goals.get(USER_ID, "conv-a").await.unwrap().unwrap();
    assert_eq!(stored.status, "paused");
    assert_eq!(stored.pause_reason.as_deref(), Some("user_stop"));
    assert_eq!(stored.turns_used, 3);

    assert!(!goals.delete("other_user", "conv-a").await.unwrap());
    assert!(goals.get(USER_ID, "conv-a").await.unwrap().is_some());
    assert!(goals.delete(USER_ID, "conv-a").await.unwrap());
    assert!(!goals.delete(USER_ID, "conv-a").await.unwrap());
}

#[tokio::test]
async fn active_goal_lists_and_conversation_delete_cascade() {
    let (goals, conversations, db) = setup().await;
    conversations
        .create(&conversation("conv-active", USER_ID))
        .await
        .unwrap();
    conversations
        .create(&conversation("conv-paused", USER_ID))
        .await
        .unwrap();
    conversations.create(&conversation("conv-done", USER_ID)).await.unwrap();
    goals
        .upsert(USER_ID, &goal("conv-active", USER_ID, "active"))
        .await
        .unwrap();
    goals
        .upsert(USER_ID, &goal("conv-paused", USER_ID, "paused"))
        .await
        .unwrap();
    goals
        .upsert(USER_ID, &goal("conv-done", USER_ID, "completed"))
        .await
        .unwrap();

    assert_eq!(
        goals.list_active_ids().await.unwrap(),
        vec![(USER_ID.to_owned(), "conv-active".to_owned())]
    );
    assert_eq!(
        goals.list_active_conversation_ids().await.unwrap(),
        vec!["conv-active".to_owned()]
    );

    conversations.delete(USER_ID, "conv-active").await.unwrap();
    assert!(goals.get(USER_ID, "conv-active").await.unwrap().is_none());
    assert!(goals.list_active_conversation_ids().await.unwrap().is_empty());
    db.close().await;
}

#[tokio::test]
async fn goal_evidence_uses_only_visible_tool_messages_and_artifacts() {
    let (goals, conversations, db) = setup().await;
    let conv = conversation("conv-evidence", USER_ID);
    conversations.create(&conv).await.unwrap();
    goals.upsert(USER_ID, &goal(&conv.id, USER_ID, "active")).await.unwrap();

    // Only visible left text and visible tool rows count; hidden rows,
    // right-side prompts and other types are ignored.
    conversations
        .insert_message(
            USER_ID,
            &message("m1", &conv.id, "text", "left", r#"{"content":"old answer"}"#, false, 10),
        )
        .await
        .unwrap();
    conversations
        .insert_message(
            USER_ID,
            &message(
                "m2",
                &conv.id,
                "text",
                "left",
                r#"{"content":"final answer"}"#,
                false,
                20,
            ),
        )
        .await
        .unwrap();
    conversations
        .insert_message(
            USER_ID,
            &message("m3", &conv.id, "text", "left", r#"{"content":"hidden"}"#, true, 30),
        )
        .await
        .unwrap();
    conversations
        .insert_message(
            USER_ID,
            &message("m4", &conv.id, "text", "right", r#"{"content":"prompt"}"#, false, 40),
        )
        .await
        .unwrap();
    conversations
        .insert_message(
            USER_ID,
            &message("t1", &conv.id, "tool_call", "left", r#"{"name":"Read"}"#, false, 50),
        )
        .await
        .unwrap();
    conversations
        .insert_message(
            USER_ID,
            &message(
                "t2",
                &conv.id,
                "acp_tool_call",
                "left",
                r#"{"name":"Write"}"#,
                false,
                60,
            ),
        )
        .await
        .unwrap();
    conversations
        .insert_message(
            USER_ID,
            &message("t3", &conv.id, "tool_call", "left", r#"{"name":"hidden"}"#, true, 70),
        )
        .await
        .unwrap();

    let latest = conversations
        .goal_latest_assistant_text(USER_ID, &conv.id)
        .await
        .unwrap();
    assert_eq!(latest.as_deref(), Some(r#"{"content":"final answer"}"#));
    assert!(
        conversations
            .goal_latest_assistant_text("other", &conv.id)
            .await
            .unwrap()
            .is_none()
    );

    let evidence = conversations.goal_progress_evidence(USER_ID, &conv.id).await.unwrap();
    assert_eq!(evidence.tool_count, 2);
    assert_eq!(evidence.tool_latest_id.as_deref(), Some("t2"));
    assert_eq!(evidence.tool_latest_content.as_deref(), Some(r#"{"name":"Write"}"#));
    assert_eq!(evidence.artifact_count, 0);
    assert!(evidence.artifact_latest_id.is_none());

    sqlx::query(
        "INSERT INTO conversation_artifacts \
            (id, conversation_id, kind, status, payload, created_at, updated_at) \
         VALUES ('a1', ?, 'skill_suggest', 'pending', '{}', 100, 100)",
    )
    .bind(&conv.id)
    .execute(db.pool())
    .await
    .unwrap();
    let evidence = conversations.goal_progress_evidence(USER_ID, &conv.id).await.unwrap();
    assert_eq!(evidence.artifact_count, 1);
    assert_eq!(evidence.artifact_latest_id.as_deref(), Some("a1"));
    assert_eq!(evidence.artifact_latest_created_at, Some(100));
    assert!(
        conversations
            .goal_progress_evidence("other", &conv.id)
            .await
            .unwrap()
            .artifact_count
            == 0
    );
    db.close().await;
}
