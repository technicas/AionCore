use aionui_common::TimestampMs;

/// Row mapping for the `turn_activities` table (REQ-037).
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct TurnActivityRow {
    pub conversation_id: String,
    pub turn_id: String,
    pub assistant_msg_id: Option<String>,
    pub schema_version: i64,
    pub status: String,
    pub started_at_ms: TimestampMs,
    pub ended_at_ms: Option<TimestampMs>,
    pub revision: i64,
    pub header_json: String,
    pub blocks_json: String,
    /// SQLite INTEGER 0/1.
    pub truncated: bool,
    pub created_at_ms: TimestampMs,
    pub updated_at_ms: TimestampMs,
}
