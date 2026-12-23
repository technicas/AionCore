use crate::error::DbError;
use crate::models::ConversationGoalRow;
use crate::repository::conversation_goal::IConversationGoalRepository;

/// SQLite-backed implementation of [`IConversationGoalRepository`].
pub struct SqliteConversationGoalRepository {
    pool: sqlx::SqlitePool,
}

impl SqliteConversationGoalRepository {
    pub fn new(pool: sqlx::SqlitePool) -> Self {
        Self { pool }
    }
}

#[async_trait::async_trait]
impl IConversationGoalRepository for SqliteConversationGoalRepository {
    async fn get(&self, user_id: &str, conversation_id: &str) -> Result<Option<ConversationGoalRow>, DbError> {
        let row = sqlx::query_as::<_, ConversationGoalRow>(
            "SELECT g.* FROM conversation_goals g \
             INNER JOIN conversations c ON c.id = g.conversation_id \
             WHERE c.user_id = ? AND g.conversation_id = ? AND g.user_id = ?",
        )
        .bind(user_id)
        .bind(conversation_id)
        .bind(user_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    async fn upsert(&self, user_id: &str, row: &ConversationGoalRow) -> Result<bool, DbError> {
        let owned: i64 = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM conversations WHERE user_id = ? AND id = ?)")
            .bind(user_id)
            .bind(&row.conversation_id)
            .fetch_one(&self.pool)
            .await?;
        if owned == 0 {
            return Ok(false);
        }
        sqlx::query(
            "INSERT INTO conversation_goals \
                (conversation_id, user_id, text, done_criteria, status, pause_reason, epoch, \
                 turns_used, wall_clock_started_at, no_progress_count, last_progress_fingerprint, \
                 last_continue_at, pending_auto_turn_id, last_terminal_turn_id, last_stop_reason, \
                 created_at, updated_at, completed_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
             ON CONFLICT(conversation_id) DO UPDATE SET \
                user_id = excluded.user_id, \
                text = excluded.text, \
                done_criteria = excluded.done_criteria, \
                status = excluded.status, \
                pause_reason = excluded.pause_reason, \
                epoch = excluded.epoch, \
                turns_used = excluded.turns_used, \
                wall_clock_started_at = excluded.wall_clock_started_at, \
                no_progress_count = excluded.no_progress_count, \
                last_progress_fingerprint = excluded.last_progress_fingerprint, \
                last_continue_at = excluded.last_continue_at, \
                pending_auto_turn_id = excluded.pending_auto_turn_id, \
                last_terminal_turn_id = excluded.last_terminal_turn_id, \
                last_stop_reason = excluded.last_stop_reason, \
                updated_at = excluded.updated_at, \
                completed_at = excluded.completed_at",
        )
        .bind(&row.conversation_id)
        .bind(user_id)
        .bind(&row.text)
        .bind(&row.done_criteria)
        .bind(&row.status)
        .bind(&row.pause_reason)
        .bind(row.epoch)
        .bind(row.turns_used)
        .bind(row.wall_clock_started_at)
        .bind(row.no_progress_count)
        .bind(&row.last_progress_fingerprint)
        .bind(row.last_continue_at)
        .bind(&row.pending_auto_turn_id)
        .bind(&row.last_terminal_turn_id)
        .bind(&row.last_stop_reason)
        .bind(row.created_at)
        .bind(row.updated_at)
        .bind(row.completed_at)
        .execute(&self.pool)
        .await?;
        Ok(true)
    }

    async fn delete(&self, user_id: &str, conversation_id: &str) -> Result<bool, DbError> {
        let result = sqlx::query(
            "DELETE FROM conversation_goals \
             WHERE conversation_id = ? AND user_id = ? \
               AND EXISTS(SELECT 1 FROM conversations WHERE user_id = ? AND id = ?)",
        )
        .bind(conversation_id)
        .bind(user_id)
        .bind(user_id)
        .bind(conversation_id)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() > 0)
    }

    async fn list_active_ids(&self) -> Result<Vec<(String, String)>, DbError> {
        let rows = sqlx::query_as::<_, (String, String)>(
            "SELECT user_id, conversation_id FROM conversation_goals \
             WHERE status = 'active' ORDER BY conversation_id ASC",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    async fn list_active_conversation_ids(&self) -> Result<Vec<String>, DbError> {
        let rows = sqlx::query_scalar::<_, String>(
            "SELECT conversation_id FROM conversation_goals WHERE status = 'active' ORDER BY conversation_id ASC",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }
}
