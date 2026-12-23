use crate::error::DbError;
use crate::models::ConversationGoalRow;

/// Data access abstraction for the `conversation_goals` table (REQ-055 2A).
///
/// One row per conversation. Every method is owner-scoped: rows belonging to
/// another user's conversation are invisible to reads and refused on writes.
#[async_trait::async_trait]
pub trait IConversationGoalRepository: Send + Sync {
    /// Reads the Goal for a conversation owned by `user_id`.
    async fn get(&self, user_id: &str, conversation_id: &str) -> Result<Option<ConversationGoalRow>, DbError>;

    /// Inserts or replaces the full row. Returns `false` when the conversation
    /// does not exist for `user_id` (no row written).
    async fn upsert(&self, user_id: &str, row: &ConversationGoalRow) -> Result<bool, DbError>;

    /// Deletes the Goal for a conversation owned by `user_id`.
    async fn delete(&self, user_id: &str, conversation_id: &str) -> Result<bool, DbError>;

    /// Active Goals to rehydrate on startup.
    async fn list_active_ids(&self) -> Result<Vec<(String, String)>, DbError>;

    /// Conversation ids with an active Goal (idle protection filter).
    async fn list_active_conversation_ids(&self) -> Result<Vec<String>, DbError>;
}
