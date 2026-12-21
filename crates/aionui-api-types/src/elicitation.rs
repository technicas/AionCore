//! REQ-052 Phase B: MCP elicitation host-answer DTOs.
//!
//! The wire contract matches AionUi `common/chat/elicitation.ts` /
//! `ipcBridge.ts`: `POST /api/conversations/:id/elicitations/:requestId/answer`
//! with `{action: 'accept', content: {...}}` or `{action: 'decline'|'cancel'}`
//! (decline/cancel never carry content; any content sent is ignored).

use serde::{Deserialize, Serialize};

/// Answer action for a pending MCP elicitation request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ElicitationAction {
    Accept,
    Decline,
    Cancel,
}

/// Body for `POST /api/conversations/:id/elicitations/:requestId/answer`.
#[derive(Debug, Deserialize)]
pub struct ElicitationAnswerRequest {
    pub action: ElicitationAction,
    /// Submitted form content for `accept` (must be a JSON object when
    /// present). Ignored for `decline`/`cancel`.
    #[serde(default)]
    pub content: Option<serde_json::Value>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn deserialize_accept_with_object_content() {
        let req: ElicitationAnswerRequest = serde_json::from_value(json!({
            "action": "accept",
            "content": { "allow": true }
        }))
        .unwrap();
        assert_eq!(req.action, ElicitationAction::Accept);
        assert_eq!(req.content, Some(json!({ "allow": true })));
    }

    #[test]
    fn deserialize_decline_without_content() {
        let req: ElicitationAnswerRequest = serde_json::from_value(json!({ "action": "decline" })).unwrap();
        assert_eq!(req.action, ElicitationAction::Decline);
        assert!(req.content.is_none());
    }

    #[test]
    fn deserialize_cancel_and_ignore_extra_content() {
        let req: ElicitationAnswerRequest = serde_json::from_value(json!({
            "action": "cancel",
            "content": { "ignored": true }
        }))
        .unwrap();
        assert_eq!(req.action, ElicitationAction::Cancel);
        assert!(req.content.is_some(), "route ignores content for decline/cancel");
    }

    #[test]
    fn unknown_action_is_rejected() {
        let err = serde_json::from_value::<ElicitationAnswerRequest>(json!({ "action": "approve" })).unwrap_err();
        assert!(err.to_string().contains("unknown variant"), "{err}");
    }
}
