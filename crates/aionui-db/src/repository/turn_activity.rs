use async_trait::async_trait;

use crate::error::DbError;
use crate::models::TurnActivityRow;

/// Keyset pagination params for one conversation's turn activities.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TurnActivityPageParams {
    pub limit: i64,
    pub before_started_at_ms: Option<i64>,
    pub before_turn_id: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TurnActivityPageResult {
    pub items: Vec<TurnActivityRow>,
    pub has_more: bool,
}

/// One unfinished row plus the owning user id, used by startup recovery to
/// rewrite the snapshot JSON into stopped semantics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnfinishedTurnActivityRow {
    pub user_id: String,
    pub row: TurnActivityRow,
}

/// Repository for persisted TurnActivity snapshots (REQ-037 stage 2).
///
/// Every read/write is scoped by `user_id` through the owning `conversations`
/// row, so a user can never read or write another user's activity.
#[async_trait]
pub trait ITurnActivityRepository: Send + Sync {
    /// Upsert one snapshot. Only writes when the incoming revision is strictly
    /// greater than the stored one (stale/replayed frames never overwrite a
    /// newer snapshot). Returns `true` when a row was inserted or updated;
    /// `false` when the conversation is not owned by `user_id` or the incoming
    /// revision is stale.
    async fn upsert(&self, user_id: &str, row: &TurnActivityRow) -> Result<bool, DbError>;

    /// Single turn snapshot, owner-scoped.
    async fn get(
        &self,
        user_id: &str,
        conversation_id: &str,
        turn_id: &str,
    ) -> Result<Option<TurnActivityRow>, DbError>;

    /// Keyset page ordered by `started_at_ms DESC, turn_id DESC`, owner-scoped.
    async fn list_page(
        &self,
        user_id: &str,
        conversation_id: &str,
        params: &TurnActivityPageParams,
    ) -> Result<TurnActivityPageResult, DbError>;

    /// Startup recovery: list rows left running/blocked by a previous process
    /// (with their owning user id) so the caller can normalize the snapshot
    /// header/blocks into stopped semantics and write them back via `upsert`.
    async fn list_unfinished(&self) -> Result<Vec<UnfinishedTurnActivityRow>, DbError>;
}
