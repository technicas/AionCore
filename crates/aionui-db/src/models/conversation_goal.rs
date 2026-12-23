use aionui_common::TimestampMs;
use serde::{Deserialize, Serialize};

/// Row mapping for the `conversation_goals` table (REQ-055 Phase 2 2A).
#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow)]
pub struct ConversationGoalRow {
    pub conversation_id: String,
    pub user_id: String,
    pub text: String,
    pub done_criteria: Option<String>,
    /// One of `active`, `paused`, `completed`, `stopped`.
    pub status: String,
    /// `user_stop` / `user_cancel` while `status = paused`.
    pub pause_reason: Option<String>,
    pub epoch: i64,
    pub turns_used: i64,
    pub wall_clock_started_at: Option<TimestampMs>,
    pub no_progress_count: i64,
    pub last_progress_fingerprint: Option<String>,
    pub last_continue_at: Option<TimestampMs>,
    pub pending_auto_turn_id: Option<String>,
    pub last_terminal_turn_id: Option<String>,
    /// `AutonomyStopReason` wire value.
    pub last_stop_reason: Option<String>,
    pub created_at: TimestampMs,
    pub updated_at: TimestampMs,
    pub completed_at: Option<TimestampMs>,
}
