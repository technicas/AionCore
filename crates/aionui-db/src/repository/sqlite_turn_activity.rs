use async_trait::async_trait;
use sqlx::SqlitePool;

use crate::error::DbError;
use crate::models::TurnActivityRow;
use crate::repository::turn_activity::{
    ITurnActivityRepository, TurnActivityPageParams, TurnActivityPageResult, UnfinishedTurnActivityRow,
};

/// SQLite-backed implementation of [`ITurnActivityRepository`].
#[derive(Clone, Debug)]
pub struct SqliteTurnActivityRepository {
    pool: SqlitePool,
}

impl SqliteTurnActivityRepository {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl ITurnActivityRepository for SqliteTurnActivityRepository {
    async fn upsert(&self, user_id: &str, row: &TurnActivityRow) -> Result<bool, DbError> {
        // Owner check via `SELECT ... FROM conversations WHERE id = ? AND
        // user_id = ?`; stale revisions lose the ON CONFLICT WHERE guard.
        let result = sqlx::query(
            "INSERT INTO turn_activities \
                (conversation_id, turn_id, assistant_msg_id, schema_version, status, \
                 started_at_ms, ended_at_ms, revision, header_json, blocks_json, \
                 truncated, created_at_ms, updated_at_ms) \
             SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ? \
             FROM conversations WHERE id = ? AND user_id = ? \
             ON CONFLICT(conversation_id, turn_id) DO UPDATE SET \
                assistant_msg_id = excluded.assistant_msg_id, \
                schema_version = excluded.schema_version, \
                status = excluded.status, \
                started_at_ms = excluded.started_at_ms, \
                ended_at_ms = excluded.ended_at_ms, \
                revision = excluded.revision, \
                header_json = excluded.header_json, \
                blocks_json = excluded.blocks_json, \
                truncated = excluded.truncated, \
                updated_at_ms = excluded.updated_at_ms \
             WHERE excluded.revision > turn_activities.revision",
        )
        .bind(&row.conversation_id)
        .bind(&row.turn_id)
        .bind(&row.assistant_msg_id)
        .bind(row.schema_version)
        .bind(&row.status)
        .bind(row.started_at_ms)
        .bind(row.ended_at_ms)
        .bind(row.revision)
        .bind(&row.header_json)
        .bind(&row.blocks_json)
        .bind(row.truncated)
        .bind(row.created_at_ms)
        .bind(row.updated_at_ms)
        .bind(&row.conversation_id)
        .bind(user_id)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() > 0)
    }

    async fn get(
        &self,
        user_id: &str,
        conversation_id: &str,
        turn_id: &str,
    ) -> Result<Option<TurnActivityRow>, DbError> {
        let row = sqlx::query_as::<_, TurnActivityRow>(
            "SELECT ta.conversation_id, ta.turn_id, ta.assistant_msg_id, ta.schema_version, \
                    ta.status, ta.started_at_ms, ta.ended_at_ms, ta.revision, \
                    ta.header_json, ta.blocks_json, ta.truncated, \
                    ta.created_at_ms, ta.updated_at_ms \
             FROM turn_activities ta \
             JOIN conversations c ON c.id = ta.conversation_id \
             WHERE ta.conversation_id = ? AND ta.turn_id = ? AND c.user_id = ?",
        )
        .bind(conversation_id)
        .bind(turn_id)
        .bind(user_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    async fn list_page(
        &self,
        user_id: &str,
        conversation_id: &str,
        params: &TurnActivityPageParams,
    ) -> Result<TurnActivityPageResult, DbError> {
        let limit = params.limit.clamp(1, 200);
        // Fetch one extra row to compute has_more without a COUNT query.
        let fetch = limit + 1;
        let rows = if let Some(before_started) = params.before_started_at_ms {
            let before_turn = params.before_turn_id.clone().unwrap_or_default();
            sqlx::query_as::<_, TurnActivityRow>(
                "SELECT ta.conversation_id, ta.turn_id, ta.assistant_msg_id, ta.schema_version, \
                        ta.status, ta.started_at_ms, ta.ended_at_ms, ta.revision, \
                        ta.header_json, ta.blocks_json, ta.truncated, \
                        ta.created_at_ms, ta.updated_at_ms \
                 FROM turn_activities ta \
                 JOIN conversations c ON c.id = ta.conversation_id \
                 WHERE ta.conversation_id = ? AND c.user_id = ? \
                   AND (ta.started_at_ms < ? OR (ta.started_at_ms = ? AND ta.turn_id < ?)) \
                 ORDER BY ta.started_at_ms DESC, ta.turn_id DESC \
                 LIMIT ?",
            )
            .bind(conversation_id)
            .bind(user_id)
            .bind(before_started)
            .bind(before_started)
            .bind(before_turn)
            .bind(fetch)
            .fetch_all(&self.pool)
            .await?
        } else {
            sqlx::query_as::<_, TurnActivityRow>(
                "SELECT ta.conversation_id, ta.turn_id, ta.assistant_msg_id, ta.schema_version, \
                        ta.status, ta.started_at_ms, ta.ended_at_ms, ta.revision, \
                        ta.header_json, ta.blocks_json, ta.truncated, \
                        ta.created_at_ms, ta.updated_at_ms \
                 FROM turn_activities ta \
                 JOIN conversations c ON c.id = ta.conversation_id \
                 WHERE ta.conversation_id = ? AND c.user_id = ? \
                 ORDER BY ta.started_at_ms DESC, ta.turn_id DESC \
                 LIMIT ?",
            )
            .bind(conversation_id)
            .bind(user_id)
            .bind(fetch)
            .fetch_all(&self.pool)
            .await?
        };
        let has_more = rows.len() as i64 > limit;
        let mut items = rows;
        items.truncate(limit as usize);
        Ok(TurnActivityPageResult { items, has_more })
    }

    async fn list_unfinished(&self) -> Result<Vec<UnfinishedTurnActivityRow>, DbError> {
        #[derive(sqlx::FromRow)]
        struct Row {
            user_id: String,
            conversation_id: String,
            turn_id: String,
            assistant_msg_id: Option<String>,
            schema_version: i64,
            status: String,
            started_at_ms: i64,
            ended_at_ms: Option<i64>,
            revision: i64,
            header_json: String,
            blocks_json: String,
            truncated: bool,
            created_at_ms: i64,
            updated_at_ms: i64,
        }
        let rows = sqlx::query_as::<_, Row>(
            "SELECT c.user_id, ta.conversation_id, ta.turn_id, ta.assistant_msg_id, \
                    ta.schema_version, ta.status, ta.started_at_ms, ta.ended_at_ms, \
                    ta.revision, ta.header_json, ta.blocks_json, ta.truncated, \
                    ta.created_at_ms, ta.updated_at_ms \
             FROM turn_activities ta \
             JOIN conversations c ON c.id = ta.conversation_id \
             WHERE ta.status IN ('running', 'blocked') \
             ORDER BY ta.started_at_ms ASC, ta.turn_id ASC",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| UnfinishedTurnActivityRow {
                user_id: r.user_id,
                row: TurnActivityRow {
                    conversation_id: r.conversation_id,
                    turn_id: r.turn_id,
                    assistant_msg_id: r.assistant_msg_id,
                    schema_version: r.schema_version,
                    status: r.status,
                    started_at_ms: r.started_at_ms,
                    ended_at_ms: r.ended_at_ms,
                    revision: r.revision,
                    header_json: r.header_json,
                    blocks_json: r.blocks_json,
                    truncated: r.truncated,
                    created_at_ms: r.created_at_ms,
                    updated_at_ms: r.updated_at_ms,
                },
            })
            .collect())
    }

    async fn find_by_block_ref(
        &self,
        user_id: &str,
        conversation_id: &str,
        block_ref: &str,
    ) -> Result<Option<TurnActivityRow>, DbError> {
        // `blocks_json` is written by `serde_json::to_string` over the nested
        // block tree, so a block id appears as the exact compact token
        // `"id":"<json-escaped ref>"` (top-level or child). `instr` keeps the
        // match literal — unlike LIKE it needs no wildcard escaping for refs
        // containing `_` or `%`.
        let encoded_ref = serde_json::to_string(block_ref)
            .map_err(|error| DbError::Init(format!("turn activity block ref serialization failed: {error}")))?;
        let needle = format!("\"id\":{encoded_ref}");
        let row = sqlx::query_as::<_, TurnActivityRow>(
            "SELECT ta.conversation_id, ta.turn_id, ta.assistant_msg_id, ta.schema_version, \
                    ta.status, ta.started_at_ms, ta.ended_at_ms, ta.revision, \
                    ta.header_json, ta.blocks_json, ta.truncated, \
                    ta.created_at_ms, ta.updated_at_ms \
             FROM turn_activities ta \
             JOIN conversations c ON c.id = ta.conversation_id \
             WHERE ta.conversation_id = ? AND c.user_id = ? AND instr(ta.blocks_json, ?) > 0 \
             ORDER BY ta.started_at_ms DESC, ta.turn_id DESC \
             LIMIT 1",
        )
        .bind(conversation_id)
        .bind(user_id)
        .bind(needle)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }
}
