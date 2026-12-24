use crate::error::DbError;
use crate::models::TeamAutonomyStateRow;
use crate::repository::team_autonomy::ITeamAutonomyRepository;

/// SQLite-backed implementation of [`ITeamAutonomyRepository`].
pub struct SqliteTeamAutonomyRepository {
    pool: sqlx::SqlitePool,
}

impl SqliteTeamAutonomyRepository {
    pub fn new(pool: sqlx::SqlitePool) -> Self {
        Self { pool }
    }
}

#[async_trait::async_trait]
impl ITeamAutonomyRepository for SqliteTeamAutonomyRepository {
    async fn get_state(&self, team_id: &str) -> Result<Option<TeamAutonomyStateRow>, DbError> {
        let row = sqlx::query_as::<_, TeamAutonomyStateRow>("SELECT * FROM team_autonomy_state WHERE team_id = ?")
            .bind(team_id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row)
    }

    async fn upsert_state(&self, row: &TeamAutonomyStateRow) -> Result<(), DbError> {
        sqlx::query(
            "INSERT INTO team_autonomy_state \
                (team_id, enabled, paused, pause_reason, long_running_mode, \
                 pending_long_running_request_id, pending_long_running_reason, pending_long_running_requested_at, \
                 turns_used, wall_clock_started_at, no_progress_count, last_progress_fingerprint, \
                 last_continue_at, last_stop_reason, updated_at, empty_board_backoff_level) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
             ON CONFLICT(team_id) DO UPDATE SET \
                enabled = excluded.enabled, \
                paused = excluded.paused, \
                pause_reason = excluded.pause_reason, \
                long_running_mode = excluded.long_running_mode, \
                pending_long_running_request_id = excluded.pending_long_running_request_id, \
                pending_long_running_reason = excluded.pending_long_running_reason, \
                pending_long_running_requested_at = excluded.pending_long_running_requested_at, \
                turns_used = excluded.turns_used, \
                wall_clock_started_at = excluded.wall_clock_started_at, \
                no_progress_count = excluded.no_progress_count, \
                last_progress_fingerprint = excluded.last_progress_fingerprint, \
                last_continue_at = excluded.last_continue_at, \
                last_stop_reason = excluded.last_stop_reason, \
                updated_at = excluded.updated_at, \
                empty_board_backoff_level = excluded.empty_board_backoff_level",
        )
        .bind(&row.team_id)
        .bind(row.enabled)
        .bind(row.paused)
        .bind(&row.pause_reason)
        .bind(row.long_running_mode)
        .bind(&row.pending_long_running_request_id)
        .bind(&row.pending_long_running_reason)
        .bind(row.pending_long_running_requested_at)
        .bind(row.turns_used)
        .bind(row.wall_clock_started_at)
        .bind(row.no_progress_count)
        .bind(&row.last_progress_fingerprint)
        .bind(row.last_continue_at)
        .bind(&row.last_stop_reason)
        .bind(row.updated_at)
        .bind(row.empty_board_backoff_level)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn delete_state_by_team(&self, team_id: &str) -> Result<(), DbError> {
        sqlx::query("DELETE FROM team_autonomy_state WHERE team_id = ?")
            .bind(team_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}
