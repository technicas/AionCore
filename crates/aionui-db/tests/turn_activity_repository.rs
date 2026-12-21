//! Black-box tests for the REQ-037 TurnActivity repository + migration 046.

use aionui_db::models::{ConversationRow, TurnActivityRow};
use aionui_db::{
    ConversationRowUpdate, IConversationRepository, ITurnActivityRepository, SqliteConversationRepository,
    SqliteTurnActivityRepository, TurnActivityPageParams, init_database_memory,
};

const USER_ID: &str = "system_default_user";
const OTHER_USER: &str = "other_user";

async fn setup() -> (
    SqliteConversationRepository,
    SqliteTurnActivityRepository,
    aionui_db::Database,
) {
    let db = init_database_memory().await.unwrap();
    let conv = SqliteConversationRepository::new(db.pool().clone());
    let activities = SqliteTurnActivityRepository::new(db.pool().clone());
    (conv, activities, db)
}

fn conversation(id: &str, user_id: &str) -> ConversationRow {
    ConversationRow {
        id: id.into(),
        user_id: user_id.into(),
        name: format!("Conv {id}"),
        r#type: "acp".into(),
        extra: "{}".into(),
        model: None,
        status: Some("pending".into()),
        source: Some("aionui".into()),
        channel_chat_id: None,
        pinned: false,
        pinned_at: None,
        created_at: 1_000,
        updated_at: 1_000,
        project_id: None,
        folder_id: None,
        name_source: None,
    }
}

fn activity(conv: &str, turn: &str, started: i64, status: &str, revision: i64) -> TurnActivityRow {
    TurnActivityRow {
        conversation_id: conv.into(),
        turn_id: turn.into(),
        assistant_msg_id: Some(format!("msg-{turn}")),
        schema_version: 1,
        status: status.into(),
        started_at_ms: started,
        ended_at_ms: (status != "running").then_some(started + 10),
        revision,
        header_json: r#"{"title_kind":"Working","title_source":"Fallback","step_count":0,"counts":{"running":0,"done":0,"failed":0,"denied":0,"blocked":0,"stopped":0},"title_rev":1}"#.into(),
        blocks_json: "[]".into(),
        truncated: false,
        created_at_ms: started,
        updated_at_ms: started,
    }
}

#[tokio::test]
async fn migration_046_is_additive_and_idempotent() {
    let db = init_database_memory().await.unwrap();
    let latest = aionui_db::latest_known_migration_version().unwrap();
    assert!(latest >= 46, "latest migration should include 046, got {latest}");
    let sql = include_str!("../migrations/046_turn_activity.sql");
    sqlx::raw_sql(sql).execute(db.pool()).await.unwrap();
    sqlx::raw_sql(sql).execute(db.pool()).await.unwrap();
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'turn_activities'")
            .fetch_one(db.pool())
            .await
            .unwrap();
    assert_eq!(count, 1);
}

#[tokio::test]
async fn upsert_rejects_stale_revision_and_applies_newer() {
    let (conv, repo, _db) = setup().await;
    conv.create(&conversation("conv-1", USER_ID)).await.unwrap();

    assert!(
        repo.upsert(USER_ID, &activity("conv-1", "turn-1", 100, "running", 2))
            .await
            .unwrap()
    );
    // Stale revision must not overwrite.
    assert!(
        !repo
            .upsert(USER_ID, &activity("conv-1", "turn-1", 100, "stopped", 1))
            .await
            .unwrap()
    );
    let row = repo.get(USER_ID, "conv-1", "turn-1").await.unwrap().unwrap();
    assert_eq!(row.revision, 2);
    assert_eq!(row.status, "running");

    // Equal revision also rejected (strictly greater required).
    assert!(
        !repo
            .upsert(USER_ID, &activity("conv-1", "turn-1", 100, "done", 2))
            .await
            .unwrap()
    );

    // Newer revision applies.
    assert!(
        repo.upsert(USER_ID, &activity("conv-1", "turn-1", 100, "done", 3))
            .await
            .unwrap()
    );
    let row = repo.get(USER_ID, "conv-1", "turn-1").await.unwrap().unwrap();
    assert_eq!(row.revision, 3);
    assert_eq!(row.status, "done");
    assert_eq!(row.created_at_ms, 100, "created_at stays from first insert");
}

#[tokio::test]
async fn owner_isolation_blocks_cross_user_read_write() {
    let (conv, repo, _db) = setup().await;
    conv.create(&conversation("conv-a", USER_ID)).await.unwrap();

    // Wrong owner cannot upsert.
    assert!(
        !repo
            .upsert(OTHER_USER, &activity("conv-a", "turn-1", 100, "running", 1))
            .await
            .unwrap()
    );
    assert!(repo.get(USER_ID, "conv-a", "turn-1").await.unwrap().is_none());

    assert!(
        repo.upsert(USER_ID, &activity("conv-a", "turn-1", 100, "running", 1))
            .await
            .unwrap()
    );
    assert!(repo.get(OTHER_USER, "conv-a", "turn-1").await.unwrap().is_none());
    let page = repo
        .list_page(
            OTHER_USER,
            "conv-a",
            &TurnActivityPageParams {
                limit: 20,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(page.items.is_empty());
    assert!(!page.has_more);
    // Owner sees own row.
    assert!(repo.get(USER_ID, "conv-a", "turn-1").await.unwrap().is_some());
}

#[tokio::test]
async fn list_page_orders_desc_and_paginates_with_keyset() {
    let (conv, repo, _db) = setup().await;
    conv.create(&conversation("conv-1", USER_ID)).await.unwrap();
    for (turn, started) in [("turn-a", 100), ("turn-b", 200), ("turn-c", 300), ("turn-d", 200)] {
        assert!(
            repo.upsert(USER_ID, &activity("conv-1", turn, started, "done", 1))
                .await
                .unwrap()
        );
    }
    let first = repo
        .list_page(
            USER_ID,
            "conv-1",
            &TurnActivityPageParams {
                limit: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(first.items.len(), 2);
    assert!(first.has_more);
    // started DESC, turn_id DESC on ties.
    assert_eq!(first.items[0].turn_id, "turn-c");
    assert_eq!(first.items[1].turn_id, "turn-d");

    let last = first.items.last().unwrap();
    let second = repo
        .list_page(
            USER_ID,
            "conv-1",
            &TurnActivityPageParams {
                limit: 2,
                before_started_at_ms: Some(last.started_at_ms),
                before_turn_id: Some(last.turn_id.clone()),
            },
        )
        .await
        .unwrap();
    assert_eq!(second.items.len(), 2);
    assert!(!second.has_more);
    assert_eq!(second.items[0].turn_id, "turn-b");
    assert_eq!(second.items[1].turn_id, "turn-a");
    // Unrelated conversation sees nothing.
    let other = repo
        .list_page(
            USER_ID,
            "conv-unknown",
            &TurnActivityPageParams {
                limit: 20,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(other.items.is_empty());
}

#[tokio::test]
async fn deleting_conversation_cascades_turn_activities() {
    let (conv, repo, _db) = setup().await;
    conv.create(&conversation("conv-del", USER_ID)).await.unwrap();
    repo.upsert(USER_ID, &activity("conv-del", "turn-1", 100, "done", 1))
        .await
        .unwrap();
    assert!(repo.get(USER_ID, "conv-del", "turn-1").await.unwrap().is_some());

    conv.delete(USER_ID, "conv-del").await.unwrap();
    assert!(repo.get(USER_ID, "conv-del", "turn-1").await.unwrap().is_none());
    let _ = ConversationRowUpdate::default();
}

#[tokio::test]
async fn list_unfinished_returns_running_and_blocked_with_owner() {
    let (conv, repo, _db) = setup().await;
    sqlx::query(
        "INSERT INTO users (id, username, password_hash, created_at, updated_at) \
         VALUES ('other_user', 'other', 'hash', 1000, 1000)",
    )
    .execute(_db.pool())
    .await
    .unwrap();
    conv.create(&conversation("conv-1", USER_ID)).await.unwrap();
    conv.create(&conversation("conv-2", OTHER_USER)).await.unwrap();
    repo.upsert(USER_ID, &activity("conv-1", "turn-run", 100, "running", 3))
        .await
        .unwrap();
    repo.upsert(USER_ID, &activity("conv-1", "turn-blocked", 200, "blocked", 1))
        .await
        .unwrap();
    repo.upsert(USER_ID, &activity("conv-1", "turn-done", 300, "done", 1))
        .await
        .unwrap();
    repo.upsert(OTHER_USER, &activity("conv-2", "turn-other", 50, "running", 1))
        .await
        .unwrap();

    let rows = repo.list_unfinished().await.unwrap();
    assert_eq!(rows.len(), 3, "only running/blocked rows are returned");
    assert!(
        rows.iter()
            .all(|r| r.row.status == "running" || r.row.status == "blocked")
    );
    assert!(rows.iter().any(|r| r.user_id == USER_ID && r.row.turn_id == "turn-run"));
    assert!(
        rows.iter()
            .any(|r| r.user_id == OTHER_USER && r.row.turn_id == "turn-other")
    );
    assert!(rows.iter().all(|r| r.row.turn_id != "turn-done"));
    // Ordered by started_at_ms ASC for deterministic recovery.
    assert_eq!(rows[0].row.turn_id, "turn-other");
    assert_eq!(rows[1].row.turn_id, "turn-run");
    assert_eq!(rows[2].row.turn_id, "turn-blocked");
}

async fn seed_user(db: &aionui_db::Database, id: &str, username: &str) {
    sqlx::query(
        "INSERT INTO users (id, username, password_hash, created_at, updated_at) VALUES (?, ?, 'hash', 1000, 1000)",
    )
    .bind(id)
    .bind(username)
    .execute(db.pool())
    .await
    .unwrap();
}

fn activity_with_blocks(conv: &str, turn: &str, started: i64, revision: i64, blocks_json: &str) -> TurnActivityRow {
    let mut row = activity(conv, turn, started, "done", revision);
    row.blocks_json = blocks_json.into();
    row
}

#[tokio::test]
async fn find_by_block_ref_locates_top_level_and_nested_blocks_owner_scoped() {
    let (conv, repo, db) = setup().await;
    seed_user(&db, OTHER_USER, "other").await;
    conv.create(&conversation("conv-1", USER_ID)).await.unwrap();
    conv.create(&conversation("conv-2", OTHER_USER)).await.unwrap();

    let top = r#"[{"id":"call-bg","seq":1,"kind":"tool_call","status":"done","started_at_ms":100,"children":[]}]"#;
    let nested = r#"[{"id":"group-1","seq":1,"kind":"tool_group","status":"done","started_at_ms":200,"children":[{"id":"child-bg","seq":2,"kind":"tool_call","status":"running","started_at_ms":200,"parent_id":"group-1","children":[]}]}]"#;
    assert!(
        repo.upsert(USER_ID, &activity_with_blocks("conv-1", "turn-top", 100, 1, top))
            .await
            .unwrap()
    );
    assert!(
        repo.upsert(USER_ID, &activity_with_blocks("conv-1", "turn-nested", 200, 1, nested))
            .await
            .unwrap()
    );
    assert!(
        repo.upsert(OTHER_USER, &activity_with_blocks("conv-2", "turn-other", 300, 1, top))
            .await
            .unwrap()
    );

    let found = repo
        .find_by_block_ref(USER_ID, "conv-1", "call-bg")
        .await
        .unwrap()
        .expect("top-level block ref must match");
    assert_eq!(found.turn_id, "turn-top");

    let nested_found = repo
        .find_by_block_ref(USER_ID, "conv-1", "child-bg")
        .await
        .unwrap()
        .expect("nested child block ref must match");
    assert_eq!(nested_found.turn_id, "turn-nested");

    // Exact id match only — no substring/wildcard hits.
    assert!(
        repo.find_by_block_ref(USER_ID, "conv-1", "call-b")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        repo.find_by_block_ref(USER_ID, "conv-1", "group")
            .await
            .unwrap()
            .is_none()
    );
    assert!(repo.find_by_block_ref(USER_ID, "conv-1", "%").await.unwrap().is_none());
    // Absent ref, wrong owner, wrong conversation: all None.
    assert!(
        repo.find_by_block_ref(USER_ID, "conv-1", "nope")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        repo.find_by_block_ref(OTHER_USER, "conv-1", "call-bg")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        repo.find_by_block_ref(USER_ID, "conv-2", "call-bg")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn find_by_block_ref_returns_newest_turn_when_several_match() {
    let (conv, repo, _db) = setup().await;
    conv.create(&conversation("conv-1", USER_ID)).await.unwrap();
    let blocks =
        r#"[{"id":"shared-call","seq":1,"kind":"tool_call","status":"running","started_at_ms":100,"children":[]}]"#;
    assert!(
        repo.upsert(USER_ID, &activity_with_blocks("conv-1", "turn-old", 100, 1, blocks))
            .await
            .unwrap()
    );
    assert!(
        repo.upsert(USER_ID, &activity_with_blocks("conv-1", "turn-new", 200, 1, blocks))
            .await
            .unwrap()
    );
    let found = repo
        .find_by_block_ref(USER_ID, "conv-1", "shared-call")
        .await
        .unwrap()
        .expect("must match");
    assert_eq!(found.turn_id, "turn-new", "newest started_at_ms wins");
}
