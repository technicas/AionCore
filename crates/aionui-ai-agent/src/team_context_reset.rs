//! REQ-034: host port used by the consultation pump to ask whether a team
//! member conversation may be offered `[CLEAR_NOW]`, and to execute an
//! automatic team context reset when the model chooses it.
//!
//! Defined here (not in `aionui-team`) because `aionui-team` depends on this
//! crate, never the reverse. The app composes a bridge to `TeamSessionService`.

use async_trait::async_trait;

/// Result of an automatic team-context clear attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TeamContextResetOutcome {
    /// The reset completed (anchor + usage cleared, runtime rebuilt).
    Completed,
    /// A precondition was not met; the caller only logs and never retries.
    Skipped { reason: String },
}

#[async_trait]
pub trait TeamContextResetPort: Send + Sync {
    /// Whether this conversation is a non-lead ACP team member eligible to be
    /// offered `[CLEAR_NOW]`. Errors/missing bindings must fail closed (`false`).
    async fn offer_clear_for_conversation(&self, user_id: &str, conversation_id: &str) -> bool;

    /// Execute the existing team context-reset semantics for the conversation's
    /// current team member. Precondition failures return `Skipped`; unexpected
    /// failures return `Err(reason)`. Never notifies the lead.
    async fn reset_team_member_context(
        &self,
        user_id: &str,
        conversation_id: &str,
    ) -> Result<TeamContextResetOutcome, String>;
}
