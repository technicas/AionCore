use crate::error::DbError;
use crate::models::TeamAutonomyStateRow;

/// Data access abstraction for the `team_autonomy_state` table (REQ-055).
///
/// One row per team; `get_state` returning `None` means "use defaults". Team
/// ownership is enforced by the service layer before any method is called.
#[async_trait::async_trait]
pub trait ITeamAutonomyRepository: Send + Sync {
    async fn get_state(&self, team_id: &str) -> Result<Option<TeamAutonomyStateRow>, DbError>;

    /// Inserts or replaces the full row for `row.team_id`.
    async fn upsert_state(&self, row: &TeamAutonomyStateRow) -> Result<(), DbError>;

    /// Deletes the row for a team (team deletion cascade).
    async fn delete_state_by_team(&self, team_id: &str) -> Result<(), DbError>;
}
