//! P5-1646 (REQ-066): migration 054 partial index for the startup
//! stale-runtime recovery scan (`list_stale_runtime_messages`).

use aionui_db::init_database_memory;

const RECOVERY_QUERY: &str = "SELECT c.user_id, m.* FROM messages m \
     INDEXED BY idx_messages_stale_runtime \
     INNER JOIN conversations c ON c.id = m.conversation_id \
     WHERE m.position = 'left' \
       AND m.status IN ('work', 'pending') \
       AND m.type IN ('text', 'thinking', 'tool_call', 'tool_group') \
     ORDER BY m.created_at ASC";

#[tokio::test]
async fn migration_054_creates_partial_index_for_stale_runtime_scan() {
    let db = init_database_memory().await.unwrap();
    let row: Option<(String,)> =
        sqlx::query_as("SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'idx_messages_stale_runtime'")
            .fetch_optional(db.pool())
            .await
            .unwrap();
    let sql = row
        .expect("migration 054 must create idx_messages_stale_runtime")
        .0
        .to_lowercase();
    assert!(sql.contains("where"), "the index must be partial: {sql}");
    assert!(sql.contains("position = 'left'"), "unexpected index predicate: {sql}");
    assert!(
        sql.contains("status in ('work', 'pending')"),
        "unexpected index predicate: {sql}"
    );
    assert!(
        sql.contains("type in ('text', 'thinking', 'tool_call', 'tool_group')"),
        "unexpected index predicate: {sql}"
    );
}

#[tokio::test]
async fn stale_runtime_recovery_query_uses_the_partial_index() {
    let db = init_database_memory().await.unwrap();
    // EXPLAIN QUERY PLAN columns: (id, parent, notused, detail).
    let plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(&format!("EXPLAIN QUERY PLAN {RECOVERY_QUERY}"))
        .fetch_all(db.pool())
        .await
        .unwrap();
    let details: Vec<String> = plan.into_iter().map(|row| row.3).collect();
    assert!(
        details
            .iter()
            .any(|detail| detail.contains("idx_messages_stale_runtime")),
        "plan must use the partial index, got: {details:?}"
    );
    assert!(
        !details
            .iter()
            .any(|detail| detail.to_uppercase().contains("TEMP B-TREE")),
        "the index must also provide the ORDER BY order, got: {details:?}"
    );
}

#[tokio::test]
async fn stale_runtime_recovery_query_runs_against_the_migrated_schema() {
    let db = init_database_memory().await.unwrap();
    let rows = sqlx::query(RECOVERY_QUERY).fetch_all(db.pool()).await.unwrap();
    assert!(rows.is_empty(), "a fresh database has no stale runtime messages");
}
