use aionui_common::TimestampMs;
use serde::{Deserialize, Serialize};

use crate::team::{AutonomyStopReason, TeamAutonomyBudget};

/// Stable error codes for the conversation Goal API (REQ-055 2A).
pub const GOAL_ERROR_UNSUPPORTED_CONVERSATION: &str = "GOAL_UNSUPPORTED_CONVERSATION";
pub const GOAL_ERROR_NOT_FOUND: &str = "GOAL_NOT_FOUND";
pub const GOAL_ERROR_INVALID_STATE: &str = "GOAL_INVALID_STATE";
pub const GOAL_ERROR_INVALID_INPUT: &str = "GOAL_INVALID_INPUT";

/// WebSocket event names for solo Goal state.
pub const GOAL_EVENT_STATE_CHANGED: &str = "goal.stateChanged";
pub const GOAL_EVENT_CONTINUED: &str = "goal.continued";
pub const GOAL_EVENT_STOPPED: &str = "goal.stopped";

/// Lifecycle status of a solo conversation Goal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConversationGoalStatus {
    Active,
    Paused,
    Completed,
    Stopped,
}

impl ConversationGoalStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Paused => "paused",
            Self::Completed => "completed",
            Self::Stopped => "stopped",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        Some(match raw {
            "active" => Self::Active,
            "paused" => Self::Paused,
            "completed" => Self::Completed,
            "stopped" => Self::Stopped,
            _ => return None,
        })
    }
}

/// Public Goal state returned by the HTTP API and `goal.stateChanged`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationGoalDto {
    pub conversation_id: String,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub done_criteria: Option<String>,
    pub status: ConversationGoalStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_stop_reason: Option<AutonomyStopReason>,
    pub turns_used: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wall_clock_started_at: Option<TimestampMs>,
    pub no_progress_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_continue_at: Option<TimestampMs>,
    pub budget: TeamAutonomyBudget,
    pub epoch: u64,
    pub created_at: TimestampMs,
    pub updated_at: TimestampMs,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<TimestampMs>,
}

/// `GET/PUT /api/conversations/{id}/goal` response. `goal: None` = no Goal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationGoalStateResponse {
    pub conversation_id: String,
    pub goal: Option<ConversationGoalDto>,
}

/// `PUT /api/conversations/{id}/goal` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateOrUpdateConversationGoalRequest {
    pub text: String,
    #[serde(default)]
    pub done_criteria: Option<String>,
}

/// `DELETE /api/conversations/{id}/goal` response.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteConversationGoalResponse {
    pub deleted: bool,
}

/// Payload for `goal.stateChanged`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GoalStateChangedPayload {
    pub user_id: String,
    pub conversation_id: String,
    pub goal: Option<ConversationGoalDto>,
}

/// Payload for `goal.continued`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GoalContinuedPayload {
    pub user_id: String,
    pub conversation_id: String,
    /// Budget epoch this frame belongs to, matching `ConversationGoalDto.epoch`.
    /// Pre-epoch frames omit the field and deserialize as `0` (unknown).
    #[serde(default)]
    pub epoch: u64,
    /// `None` at scheduling time; the turn id is correlated by the
    /// `auto_continue` origin on `message.stream` / `turn.completed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub turns_used: u32,
    pub max_turns: u32,
    pub origin: String,
    pub continued_at: TimestampMs,
}

/// Payload for `goal.stopped`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GoalStoppedPayload {
    pub user_id: String,
    pub conversation_id: String,
    /// Budget epoch this frame belongs to, matching `ConversationGoalDto.epoch`.
    /// Pre-epoch frames omit the field and deserialize as `0` (unknown).
    #[serde(default)]
    pub epoch: u64,
    pub reason: AutonomyStopReason,
    pub turns_used: u32,
    pub max_turns: u32,
    pub stopped_at: TimestampMs,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn goal_status_wire_values_roundtrip() {
        for status in [
            ConversationGoalStatus::Active,
            ConversationGoalStatus::Paused,
            ConversationGoalStatus::Completed,
            ConversationGoalStatus::Stopped,
        ] {
            assert_eq!(ConversationGoalStatus::parse(status.as_str()), Some(status));
        }
        assert_eq!(
            serde_json::to_value(ConversationGoalStatus::Paused).unwrap(),
            json!("paused")
        );
        assert_eq!(ConversationGoalStatus::parse("bogus"), None);
    }

    #[test]
    fn state_changed_serializes_null_goal_for_delete() {
        let payload = GoalStateChangedPayload {
            user_id: "u1".to_owned(),
            conversation_id: "c1".to_owned(),
            goal: None,
        };
        let value = serde_json::to_value(&payload).unwrap();
        assert_eq!(value["goal"], serde_json::Value::Null);
        assert_eq!(value["conversation_id"], json!("c1"));
    }

    #[test]
    fn continued_payload_allows_null_turn_id_and_fixed_origin() {
        let payload = GoalContinuedPayload {
            user_id: "u1".to_owned(),
            conversation_id: "c1".to_owned(),
            epoch: 2,
            turn_id: None,
            turns_used: 2,
            max_turns: 50,
            origin: "auto_continue".to_owned(),
            continued_at: 123,
        };
        let value = serde_json::to_value(&payload).unwrap();
        assert!(value.get("turn_id").is_none());
        assert_eq!(value["origin"], json!("auto_continue"));
        assert_eq!(value["turns_used"], json!(2));
        assert_eq!(value["epoch"], json!(2));
    }

    #[test]
    fn continued_payload_without_epoch_deserializes_as_zero() {
        // Frames emitted before `epoch` existed must still parse (0 = unknown).
        let legacy = json!({
            "user_id": "u1",
            "conversation_id": "c1",
            "turns_used": 2,
            "max_turns": 50,
            "origin": "auto_continue",
            "continued_at": 123,
        });
        let back: GoalContinuedPayload = serde_json::from_value(legacy).unwrap();
        assert_eq!(back.epoch, 0);
        assert_eq!(back.turn_id, None);
    }

    #[test]
    fn stopped_payload_serializes_epoch_and_tolerates_missing_epoch() {
        let payload = GoalStoppedPayload {
            user_id: "u1".to_owned(),
            conversation_id: "c1".to_owned(),
            epoch: 3,
            reason: AutonomyStopReason::NoProgress,
            turns_used: 3,
            max_turns: 50,
            stopped_at: 456,
        };
        let value = serde_json::to_value(&payload).unwrap();
        assert_eq!(value["epoch"], json!(3));
        assert_eq!(value["reason"], json!("no_progress"));

        let legacy = json!({
            "user_id": "u1",
            "conversation_id": "c1",
            "reason": "no_progress",
            "turns_used": 3,
            "max_turns": 50,
            "stopped_at": 456,
        });
        let back: GoalStoppedPayload = serde_json::from_value(legacy).unwrap();
        assert_eq!(back.epoch, 0);
    }

    #[test]
    fn goal_dto_roundtrips_with_stop_reason_and_budget() {
        let dto = ConversationGoalDto {
            conversation_id: "c1".to_owned(),
            text: "Ship it".to_owned(),
            done_criteria: None,
            status: ConversationGoalStatus::Stopped,
            pause_reason: None,
            last_stop_reason: Some(AutonomyStopReason::MaxTurns),
            turns_used: 50,
            wall_clock_started_at: Some(1),
            no_progress_count: 0,
            last_continue_at: Some(2),
            budget: TeamAutonomyBudget {
                max_turns: TeamAutonomyBudget::DEFAULT_MAX_TURNS,
                max_wall_clock_hours: TeamAutonomyBudget::DEFAULT_MAX_WALL_CLOCK_HOURS,
                max_no_progress: TeamAutonomyBudget::DEFAULT_MAX_NO_PROGRESS,
            },
            epoch: 3,
            created_at: 1,
            updated_at: 2,
            completed_at: None,
        };
        let value = serde_json::to_value(&dto).unwrap();
        assert_eq!(value["status"], json!("stopped"));
        assert_eq!(value["last_stop_reason"], json!("max_turns"));
        assert_eq!(value["budget"]["max_turns"], json!(50));
        let back: ConversationGoalDto = serde_json::from_value(value).unwrap();
        assert_eq!(back, dto);
    }
}
