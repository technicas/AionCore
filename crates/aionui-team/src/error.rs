use serde_json::{Value, json};

use aionui_api_types::TeamContextResetAvailability;

#[derive(Debug, thiserror::Error)]
pub enum TeamError {
    #[error("Team not found: {0}")]
    TeamNotFound(String),

    #[error("Agent not found: {0}")]
    AgentNotFound(String),

    #[error("Task not found: {0}")]
    TaskNotFound(String),

    /// P5-1379: a conditional task update matched no row because the task's
    /// current owner/status no longer satisfied the caller's guard.
    #[error(
        "task_conflict: current owner={} status={}",
        current_owner.as_deref().unwrap_or("none"),
        current_status
    )]
    TaskConflict {
        current_owner: Option<String>,
        current_status: String,
    },

    #[error("Invalid request: {0}")]
    InvalidRequest(String),

    #[error("Leader-only action: {0}")]
    LeaderOnly(String),

    #[error("Forbidden: {0}")]
    Forbidden(String),

    #[error("Session not found: {0}")]
    SessionNotFound(String),

    #[error("Blocked task not found: {0}")]
    BlockedTaskNotFound(String),

    #[error("Backend not allowed: {0}")]
    BackendNotAllowed(String),

    #[error("Agent name already taken: {0}")]
    DuplicateAgentName(String),

    #[error("Team agent runtime is not ready for conversation: {conversation_id}")]
    RuntimeNotReady { conversation_id: String },

    #[error("Team member runtime failed: {slot_id}")]
    MemberRuntimeFailed {
        team_id: String,
        slot_id: String,
        conversation_id: String,
        public_reason: String,
    },

    #[error("Team member is busy: {slot_id}")]
    MemberBusy {
        team_id: String,
        slot_id: String,
        conversation_id: String,
    },

    #[error("Team member runtime is starting: {slot_id}")]
    MemberRuntimeStarting {
        team_id: String,
        slot_id: String,
        conversation_id: String,
    },

    #[error("Team member does not support context reset: {slot_id}")]
    MemberUnsupported {
        team_id: String,
        slot_id: String,
        conversation_id: String,
        backend: String,
    },

    #[error("Team leader context cannot be reset: {slot_id}")]
    ContextResetLeaderNotTargetable {
        team_id: String,
        slot_id: String,
        conversation_id: String,
    },

    #[error("Team member context reset is unavailable ({availability:?}): {slot_id}")]
    ContextResetUnavailable {
        team_id: String,
        slot_id: String,
        conversation_id: String,
        availability: TeamContextResetAvailability,
    },

    #[error("Workspace path is unavailable: {0}")]
    WorkspacePathUnavailable(String),

    /// #4269: the requested role change is a no-op because the target already
    /// holds that role.
    #[error("Team member is already the leader: {slot_id}")]
    AlreadyLeader { slot_id: String },

    /// #4269: the target is mid-removal, so its role must not change.
    #[error("Team member is being removed: {slot_id}")]
    MemberRemoving { slot_id: String },

    #[error("Workspace path is unavailable during execution: {0}")]
    WorkspacePathRuntimeUnavailable(String),

    /// REQ-036: one or more requested skill names are not in the user's skill
    /// catalog.
    #[error("Unknown skills: {}", unknown.join(", "))]
    SkillUnknown {
        unknown: Vec<String>,
        available: Vec<String>,
    },

    /// REQ-036: removal targets that are not team-assigned (assistant defaults,
    /// auto-inject skills, or never-assigned names).
    #[error("Skills are not removable: {}", skills.join(", "))]
    SkillNotRemovable { skills: Vec<String> },

    #[error("Skill request not found: {0}")]
    SkillRequestNotFound(String),

    #[error("Skill request already decided: {0}")]
    SkillRequestAlreadyDecided(String),

    #[error("Skill request expired: {0}")]
    SkillRequestExpired(String),

    #[error("Skill request limit exceeded: {0}")]
    SkillRequestLimit(String),

    #[error("Team skill operation is unsupported: {0}")]
    SkillUnsupported(String),

    #[error("Internal error: {0}")]
    Internal(String),

    #[error("{0}")]
    Database(#[from] aionui_db::DbError),

    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Debug, Clone, PartialEq)]
pub struct TeamPublicError {
    pub code: &'static str,
    pub details: Option<Value>,
}

impl TeamPublicError {
    fn new(code: &'static str, details: Option<Value>) -> Self {
        Self { code, details }
    }
}

pub fn classify_public_error(message: &str) -> Option<TeamPublicError> {
    if matches!(
        message,
        "Missing required field: assistant_id"
            | "spawn_agent.assistant_id is required"
            | "assistant_id is required when the caller conversation is not assistant-backed"
    ) {
        return Some(TeamPublicError::new(
            "TEAM_ASSISTANT_ID_REQUIRED",
            Some(json!({ "field": "assistant_id" })),
        ));
    }

    if let Some(assistant_id) = message.strip_prefix("Preset assistant not found: ") {
        return Some(TeamPublicError::new(
            "TEAM_ASSISTANT_NOT_FOUND",
            Some(json!({ "assistant_id": assistant_id })),
        ));
    }

    for field in ["backend", "agent_type", "custom_agent_id"] {
        if message == format!("{field} is no longer accepted; use assistant_id") {
            return Some(TeamPublicError::new(
                "TEAM_ASSISTANT_FIELD_UNSUPPORTED",
                Some(json!({
                    "field": field,
                    "required_field": "assistant_id",
                })),
            ));
        }
    }

    if message == "model is no longer accepted; use the assistant configuration or UI model selector" {
        return Some(TeamPublicError::new(
            "TEAM_ASSISTANT_FIELD_UNSUPPORTED",
            Some(json!({
                "field": "model",
                "required_field": "assistant_id",
            })),
        ));
    }

    if message == "team_list_assistants does not accept arguments" {
        return Some(TeamPublicError::new(
            "TEAM_TOOL_ARGUMENTS_NOT_ALLOWED",
            Some(json!({
                "tool": "team_list_assistants",
            })),
        ));
    }

    if message == "Team service not available" {
        return Some(TeamPublicError::new("TEAM_SERVICE_UNAVAILABLE", None));
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_messages() {
        assert_eq!(TeamError::TeamNotFound("t1".into()).to_string(), "Team not found: t1");
        assert_eq!(TeamError::AgentNotFound("s1".into()).to_string(), "Agent not found: s1");
        assert_eq!(TeamError::TaskNotFound("tk1".into()).to_string(), "Task not found: tk1");
    }

    #[test]
    fn classify_public_error_recognizes_branch_assistant_first_failures() {
        let required = classify_public_error("Missing required field: assistant_id").expect("classified");
        assert_eq!(required.code, "TEAM_ASSISTANT_ID_REQUIRED");
        assert_eq!(required.details, Some(json!({ "field": "assistant_id" })));

        let assistant = classify_public_error("Preset assistant not found: bare:abcd1234").expect("assistant lookup");
        assert_eq!(assistant.code, "TEAM_ASSISTANT_NOT_FOUND");
        assert_eq!(assistant.details, Some(json!({ "assistant_id": "bare:abcd1234" })));

        let legacy = classify_public_error("backend is no longer accepted; use assistant_id").expect("legacy field");
        assert_eq!(legacy.code, "TEAM_ASSISTANT_FIELD_UNSUPPORTED");
        assert_eq!(
            legacy.details,
            Some(json!({
                "field": "backend",
                "required_field": "assistant_id",
            }))
        );

        let model =
            classify_public_error("model is no longer accepted; use the assistant configuration or UI model selector")
                .expect("model field");
        assert_eq!(model.code, "TEAM_ASSISTANT_FIELD_UNSUPPORTED");
        assert_eq!(
            model.details,
            Some(json!({
                "field": "model",
                "required_field": "assistant_id",
            }))
        );
    }
}
