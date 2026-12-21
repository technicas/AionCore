use crate::error::DbError;
use crate::models::TeamSkillRequestRow;
use crate::repository::team_skill_request::{DecideTeamSkillRequestParams, ITeamSkillRequestRepository};

/// SQLite-backed implementation of [`ITeamSkillRequestRepository`].
pub struct SqliteTeamSkillRequestRepository {
    pool: sqlx::SqlitePool,
}

impl SqliteTeamSkillRequestRepository {
    pub fn new(pool: sqlx::SqlitePool) -> Self {
        Self { pool }
    }
}

#[async_trait::async_trait]
impl ITeamSkillRequestRepository for SqliteTeamSkillRequestRepository {
    async fn create_skill_request(&self, row: &TeamSkillRequestRow) -> Result<(), DbError> {
        sqlx::query(
            "INSERT INTO team_skill_requests \
                (id, team_id, requester_slot_id, requester_conversation_id, skills, reason, status, \
                 decided_by_kind, decided_by_slot_id, decision_reason, applied_skills, \
                 already_present_skills, created_at, updated_at, decided_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&row.id)
        .bind(&row.team_id)
        .bind(&row.requester_slot_id)
        .bind(&row.requester_conversation_id)
        .bind(&row.skills)
        .bind(&row.reason)
        .bind(&row.status)
        .bind(&row.decided_by_kind)
        .bind(&row.decided_by_slot_id)
        .bind(&row.decision_reason)
        .bind(&row.applied_skills)
        .bind(&row.already_present_skills)
        .bind(row.created_at)
        .bind(row.updated_at)
        .bind(row.decided_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn get_skill_request(&self, team_id: &str, request_id: &str) -> Result<Option<TeamSkillRequestRow>, DbError> {
        let row =
            sqlx::query_as::<_, TeamSkillRequestRow>("SELECT * FROM team_skill_requests WHERE team_id = ? AND id = ?")
                .bind(team_id)
                .bind(request_id)
                .fetch_optional(&self.pool)
                .await?;
        Ok(row)
    }

    async fn decide_pending_skill_request(&self, params: &DecideTeamSkillRequestParams<'_>) -> Result<bool, DbError> {
        let result = sqlx::query(
            "UPDATE team_skill_requests \
             SET status = ?, decided_by_kind = ?, decided_by_slot_id = ?, decision_reason = ?, \
                 applied_skills = ?, already_present_skills = ?, decided_at = ?, updated_at = ? \
             WHERE id = ? AND team_id = ? AND status = 'pending'",
        )
        .bind(params.status)
        .bind(params.decided_by_kind)
        .bind(params.decided_by_slot_id)
        .bind(params.decision_reason)
        .bind(params.applied_skills)
        .bind(params.already_present_skills)
        .bind(params.decided_at)
        .bind(params.updated_at)
        .bind(params.request_id)
        .bind(params.team_id)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn list_skill_requests(
        &self,
        team_id: &str,
        status: Option<&str>,
        limit: i64,
    ) -> Result<Vec<TeamSkillRequestRow>, DbError> {
        let rows = match status {
            Some(status) => {
                sqlx::query_as::<_, TeamSkillRequestRow>(
                    "SELECT * FROM team_skill_requests \
                     WHERE team_id = ? AND status = ? \
                     ORDER BY created_at DESC, id DESC LIMIT ?",
                )
                .bind(team_id)
                .bind(status)
                .bind(limit.clamp(1, 200))
                .fetch_all(&self.pool)
                .await?
            }
            None => {
                sqlx::query_as::<_, TeamSkillRequestRow>(
                    "SELECT * FROM team_skill_requests \
                     WHERE team_id = ? \
                     ORDER BY created_at DESC, id DESC LIMIT ?",
                )
                .bind(team_id)
                .bind(limit.clamp(1, 200))
                .fetch_all(&self.pool)
                .await?
            }
        };
        Ok(rows)
    }

    async fn count_pending_skill_requests(&self, team_id: &str) -> Result<i64, DbError> {
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM team_skill_requests WHERE team_id = ? AND status = 'pending'")
                .bind(team_id)
                .fetch_one(&self.pool)
                .await?;
        Ok(count)
    }

    async fn count_pending_skill_requests_for_slot(
        &self,
        team_id: &str,
        requester_slot_id: &str,
    ) -> Result<i64, DbError> {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM team_skill_requests \
             WHERE team_id = ? AND requester_slot_id = ? AND status = 'pending'",
        )
        .bind(team_id)
        .bind(requester_slot_id)
        .fetch_one(&self.pool)
        .await?;
        Ok(count)
    }

    async fn count_skill_requests_created_since(
        &self,
        team_id: &str,
        requester_slot_id: &str,
        since_ms: i64,
    ) -> Result<i64, DbError> {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM team_skill_requests \
             WHERE team_id = ? AND requester_slot_id = ? AND created_at >= ?",
        )
        .bind(team_id)
        .bind(requester_slot_id)
        .bind(since_ms)
        .fetch_one(&self.pool)
        .await?;
        Ok(count)
    }

    async fn find_pending_skill_request_by_skills(
        &self,
        team_id: &str,
        requester_slot_id: &str,
        skills_json: &str,
    ) -> Result<Option<TeamSkillRequestRow>, DbError> {
        let row = sqlx::query_as::<_, TeamSkillRequestRow>(
            "SELECT * FROM team_skill_requests \
             WHERE team_id = ? AND requester_slot_id = ? AND status = 'pending' AND skills = ? \
             ORDER BY created_at ASC, id ASC LIMIT 1",
        )
        .bind(team_id)
        .bind(requester_slot_id)
        .bind(skills_json)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    async fn cancel_pending_skill_requests_for_slot(
        &self,
        team_id: &str,
        requester_slot_id: &str,
        now_ms: i64,
    ) -> Result<Vec<TeamSkillRequestRow>, DbError> {
        let mut tx = self.pool.begin().await?;
        let pending = sqlx::query_as::<_, TeamSkillRequestRow>(
            "SELECT * FROM team_skill_requests \
             WHERE team_id = ? AND requester_slot_id = ? AND status = 'pending' \
             ORDER BY created_at DESC, id DESC",
        )
        .bind(team_id)
        .bind(requester_slot_id)
        .fetch_all(&mut *tx)
        .await?;
        if pending.is_empty() {
            tx.commit().await?;
            return Ok(Vec::new());
        }
        sqlx::query(
            "UPDATE team_skill_requests \
             SET status = 'cancelled', decided_at = ?, updated_at = ? \
             WHERE team_id = ? AND requester_slot_id = ? AND status = 'pending'",
        )
        .bind(now_ms)
        .bind(now_ms)
        .bind(team_id)
        .bind(requester_slot_id)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;

        let cancelled = pending
            .into_iter()
            .map(|mut row| {
                row.status = "cancelled".to_owned();
                row.decided_at = Some(now_ms);
                row.updated_at = now_ms;
                row
            })
            .collect();
        Ok(cancelled)
    }

    async fn delete_skill_requests_by_team(&self, team_id: &str) -> Result<(), DbError> {
        sqlx::query("DELETE FROM team_skill_requests WHERE team_id = ?")
            .bind(team_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}
