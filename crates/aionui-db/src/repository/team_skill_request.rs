use crate::error::DbError;
use crate::models::TeamSkillRequestRow;

/// Parameters for the conditional `pending -> decided` transition of a team
/// skill request (REQ-036).
///
/// The repository only flips rows that are still `pending`, so two concurrent
/// deciders (user UI + Lead tool) cannot both win: the second call observes
/// `false` and the service re-reads the row to return the winning decision or
/// a conflict.
#[derive(Debug, Clone)]
pub struct DecideTeamSkillRequestParams<'a> {
    pub team_id: &'a str,
    pub request_id: &'a str,
    /// Target status (`approved` / `rejected` / `cancelled`).
    pub status: &'a str,
    pub decided_by_kind: Option<&'a str>,
    pub decided_by_slot_id: Option<&'a str>,
    pub decision_reason: Option<&'a str>,
    /// JSON array of skills actually added (approve only).
    pub applied_skills: Option<&'a str>,
    /// JSON array of skills already present (approve only).
    pub already_present_skills: Option<&'a str>,
    pub decided_at: Option<i64>,
    pub updated_at: i64,
}

/// Data access abstraction for the `team_skill_requests` table (REQ-036).
///
/// Object-safe via `async_trait` to support
/// `Arc<dyn ITeamSkillRequestRepository>`. Team ownership is enforced by the
/// service layer (`load_owned_team`) before any method here is called.
#[async_trait::async_trait]
pub trait ITeamSkillRequestRepository: Send + Sync {
    /// Inserts a new skill request row.
    async fn create_skill_request(&self, row: &TeamSkillRequestRow) -> Result<(), DbError>;

    /// Returns one request by id within a team, or `None` when absent.
    async fn get_skill_request(&self, team_id: &str, request_id: &str) -> Result<Option<TeamSkillRequestRow>, DbError>;

    /// Conditionally transitions a `pending` request to a terminal status.
    /// Returns `true` when this call won (the row was `pending`); `false` when
    /// the row was already decided, cancelled, or missing.
    async fn decide_pending_skill_request(&self, params: &DecideTeamSkillRequestParams<'_>) -> Result<bool, DbError>;

    /// Lists requests for a team, newest first (`created_at DESC, id DESC`).
    /// `status = None` lists every status.
    async fn list_skill_requests(
        &self,
        team_id: &str,
        status: Option<&str>,
        limit: i64,
    ) -> Result<Vec<TeamSkillRequestRow>, DbError>;

    /// Counts all `pending` requests in a team.
    async fn count_pending_skill_requests(&self, team_id: &str) -> Result<i64, DbError>;

    /// Counts `pending` requests owned by one requester slot.
    async fn count_pending_skill_requests_for_slot(
        &self,
        team_id: &str,
        requester_slot_id: &str,
    ) -> Result<i64, DbError>;

    /// Counts requests (any status) created by a slot at or after `since_ms`.
    async fn count_skill_requests_created_since(
        &self,
        team_id: &str,
        requester_slot_id: &str,
        since_ms: i64,
    ) -> Result<i64, DbError>;

    /// Finds a `pending` request from the same requester whose canonical skills
    /// JSON (`skills_json`) matches exactly. Used for idempotent duplicates.
    async fn find_pending_skill_request_by_skills(
        &self,
        team_id: &str,
        requester_slot_id: &str,
        skills_json: &str,
    ) -> Result<Option<TeamSkillRequestRow>, DbError>;

    /// Cancels every `pending` request from a requester slot (member removed
    /// from the team). Returns the rows that flipped to `cancelled` so the
    /// caller can broadcast them.
    async fn cancel_pending_skill_requests_for_slot(
        &self,
        team_id: &str,
        requester_slot_id: &str,
        now_ms: i64,
    ) -> Result<Vec<TeamSkillRequestRow>, DbError>;

    /// Deletes every request belonging to a team (team deletion cascade).
    async fn delete_skill_requests_by_team(&self, team_id: &str) -> Result<(), DbError>;
}
