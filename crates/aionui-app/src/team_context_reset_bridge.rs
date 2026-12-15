//! REQ-034: late-bound bridge from the consultation pump's
//! [`TeamContextResetPort`] to the app's `TeamSessionService`.
//!
//! `AgentFactoryDeps` is built before `TeamSessionService`; the factory holds
//! this bridge immediately and `build_team_state` binds the service weakness
//! once it exists. An unbound bridge fails closed (no offer, no reset).

use std::sync::{Arc, OnceLock, Weak};

use aionui_ai_agent::team_context_reset::{TeamContextResetOutcome, TeamContextResetPort};
use aionui_api_types::{TeamContextResetResponse, TeamContextResetStatus};
use aionui_team::{TeamError, TeamSessionService};
use async_trait::async_trait;

pub(crate) struct TeamContextResetBridge {
    service: OnceLock<Weak<TeamSessionService>>,
}

impl TeamContextResetBridge {
    pub(crate) fn new() -> Self {
        Self {
            service: OnceLock::new(),
        }
    }

    pub(crate) fn bind(&self, service: &Arc<TeamSessionService>) {
        if self.service.set(Arc::downgrade(service)).is_err() {
            tracing::debug!("team context reset bridge already bound; keeping the first binding");
        }
    }

    fn bound_service(&self) -> Option<Arc<TeamSessionService>> {
        self.service.get().and_then(Weak::upgrade)
    }
}

#[async_trait]
impl TeamContextResetPort for TeamContextResetBridge {
    async fn offer_clear_for_conversation(&self, user_id: &str, conversation_id: &str) -> bool {
        let Some(service) = self.bound_service() else {
            return false;
        };
        service
            .context_reset_offer_for_conversation(user_id, conversation_id)
            .await
    }

    async fn reset_team_member_context(
        &self,
        user_id: &str,
        conversation_id: &str,
    ) -> Result<TeamContextResetOutcome, String> {
        let Some(service) = self.bound_service() else {
            return Err("team service is not bound or has shut down".to_owned());
        };
        let result = service
            .clear_agent_context_for_conversation(user_id, conversation_id)
            .await;
        map_team_reset_result(result)
    }
}

/// Map the team service's reset result onto the port outcome. Precondition
/// rejections become `Skipped` (warn, never retried); unexpected errors stay
/// `Err` so the pump logs `team context auto clear failed`.
pub(crate) fn map_team_reset_result(
    result: Result<TeamContextResetResponse, TeamError>,
) -> Result<TeamContextResetOutcome, String> {
    match result {
        Ok(response) => match response.reset_status {
            TeamContextResetStatus::Completed => Ok(TeamContextResetOutcome::Completed),
            TeamContextResetStatus::NotApplied => Ok(TeamContextResetOutcome::Skipped {
                reason: "NotApplied".to_owned(),
            }),
        },
        Err(TeamError::MemberBusy { .. }) => Ok(TeamContextResetOutcome::Skipped {
            reason: "Busy".to_owned(),
        }),
        Err(TeamError::MemberRemoving { .. }) => Ok(TeamContextResetOutcome::Skipped {
            reason: "Removing".to_owned(),
        }),
        Err(TeamError::MemberUnsupported { .. }) => Ok(TeamContextResetOutcome::Skipped {
            reason: "Unsupported".to_owned(),
        }),
        Err(TeamError::ContextResetLeaderNotTargetable { .. }) => Ok(TeamContextResetOutcome::Skipped {
            reason: "LeaderNotTargetable".to_owned(),
        }),
        Err(TeamError::ContextResetUnavailable { availability, .. }) => Ok(TeamContextResetOutcome::Skipped {
            reason: format!("{availability:?}"),
        }),
        Err(TeamError::SessionNotFound(_)) => Ok(TeamContextResetOutcome::Skipped {
            reason: "SessionStopped".to_owned(),
        }),
        Err(TeamError::AgentNotFound(_)) => Ok(TeamContextResetOutcome::Skipped {
            reason: "NotFound".to_owned(),
        }),
        Err(other) => Err(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aionui_api_types::{
        TeamContextResetAvailability, TeamContextResetResponse, TeamContextResetRuntimeStatus, TeamContextResetStatus,
    };

    fn response(status: TeamContextResetStatus) -> TeamContextResetResponse {
        TeamContextResetResponse {
            reset_status: status,
            runtime_status: TeamContextResetRuntimeStatus::Ready,
            preserved_unread_count: 0,
        }
    }

    #[test]
    fn bridge_maps_completed_not_applied_and_precondition_errors() {
        assert_eq!(
            map_team_reset_result(Ok(response(TeamContextResetStatus::Completed))),
            Ok(TeamContextResetOutcome::Completed)
        );
        assert_eq!(
            map_team_reset_result(Ok(response(TeamContextResetStatus::NotApplied))),
            Ok(TeamContextResetOutcome::Skipped {
                reason: "NotApplied".into()
            })
        );
        let busy = TeamError::MemberBusy {
            team_id: "t".into(),
            slot_id: "s".into(),
            conversation_id: "c".into(),
        };
        assert_eq!(
            map_team_reset_result(Err(busy)),
            Ok(TeamContextResetOutcome::Skipped { reason: "Busy".into() })
        );
        let unavailable = TeamError::ContextResetUnavailable {
            team_id: "t".into(),
            slot_id: "s".into(),
            conversation_id: "c".into(),
            availability: TeamContextResetAvailability::SessionStopped,
        };
        assert_eq!(
            map_team_reset_result(Err(unavailable)),
            Ok(TeamContextResetOutcome::Skipped {
                reason: "SessionStopped".into()
            })
        );
        let unsupported = TeamError::MemberUnsupported {
            team_id: "t".into(),
            slot_id: "s".into(),
            conversation_id: "c".into(),
            backend: "aionrs".into(),
        };
        assert_eq!(
            map_team_reset_result(Err(unsupported)),
            Ok(TeamContextResetOutcome::Skipped {
                reason: "Unsupported".into()
            })
        );
        let leader = TeamError::ContextResetLeaderNotTargetable {
            team_id: "t".into(),
            slot_id: "s".into(),
            conversation_id: "c".into(),
        };
        assert_eq!(
            map_team_reset_result(Err(leader)),
            Ok(TeamContextResetOutcome::Skipped {
                reason: "LeaderNotTargetable".into()
            })
        );
        let db = TeamError::Database(aionui_db::DbError::Init("boom".into()));
        assert!(map_team_reset_result(Err(db)).is_err());
    }

    #[tokio::test]
    async fn unbound_bridge_fails_closed() {
        let bridge = TeamContextResetBridge::new();
        assert!(!bridge.offer_clear_for_conversation("u", "c").await);
        assert!(bridge.reset_team_member_context("u", "c").await.is_err());
    }
}
