//! REQ-025: assistant-rule edits propagate to running conversations.
//!
//! A rule edit does not touch a running agent: it bumps the conversation's
//! `assistant_rules_revision` in `extra`, which the next `build_task_options`
//! call turns into a capability mismatch and a build-first rebuild at the next
//! turn boundary. This listener is the composition-layer half:
//!
//! * `on_rules_changed` (extension save hook) — rewrite every bound
//!   conversation's `extra` and announce `team.assistantRulesUpdated`;
//! * `on_rules_rebuild` (agent manager port) — persist `applied_at` / clear the
//!   pending flag and broadcast the conversation-level result event.

use std::collections::BTreeMap;
use std::sync::Arc;

use aionui_ai_agent::task_manager::{AssistantRulesRebuildOutcome, AssistantRulesRebuildPort};
use aionui_api_types::{
    AssistantRulesMemberStatus, CONVERSATION_ASSISTANT_RULES_APPLIED_EVENT,
    CONVERSATION_ASSISTANT_RULES_REBUILD_FAILED_EVENT, ConversationAssistantRulesAppliedPayload,
    ConversationAssistantRulesRebuildFailedPayload, TEAM_ASSISTANT_RULES_UPDATED_EVENT,
    TeamAssistantRulesUpdatedPayload, WebSocketMessage,
};
use aionui_common::now_ms;
use aionui_db::{ConversationRowUpdate, IConversationRepository};
use aionui_extension::AssistantRulesUpdateListener;
use aionui_realtime::EventBroadcaster;
use async_trait::async_trait;
use serde_json::Value;
use tracing::{info, warn};

pub(crate) struct AssistantRulesListener {
    repository: Arc<dyn IConversationRepository>,
    broadcaster: Arc<dyn EventBroadcaster>,
}

impl AssistantRulesListener {
    pub(crate) fn new(repository: Arc<dyn IConversationRepository>, broadcaster: Arc<dyn EventBroadcaster>) -> Self {
        Self {
            repository,
            broadcaster,
        }
    }

    fn broadcast<T: serde::Serialize>(&self, event: &'static str, payload: T) {
        match serde_json::to_value(payload) {
            Ok(value) => self.broadcaster.broadcast(WebSocketMessage::new(event, value)),
            Err(error) => warn!(event, error = %error, "failed to serialize assistant-rules event"),
        }
    }
}

#[async_trait]
impl AssistantRulesUpdateListener for AssistantRulesListener {
    async fn on_rules_changed(&self, user_id: &str, assistant_id: &str, _locale: Option<&str>, content: String) {
        let rows = match self
            .repository
            .list_conversations_by_assistant(user_id, assistant_id)
            .await
        {
            Ok(rows) => rows,
            Err(error) => {
                warn!(
                    user_id,
                    assistant_id,
                    error = %error,
                    "assistant rules: cannot list bound conversations; running sessions keep old rules"
                );
                return;
            }
        };

        let updated_at = now_ms();
        let mut teams: BTreeMap<String, Vec<AssistantRulesMemberStatus>> = BTreeMap::new();
        for row in rows {
            let mut extra: Value = match serde_json::from_str(&row.extra) {
                Ok(value) => value,
                Err(error) => {
                    warn!(
                        conversation_id = %row.id,
                        error = %error,
                        "assistant rules: conversation extra is not JSON; skipping"
                    );
                    continue;
                }
            };
            let Some(object) = extra.as_object_mut() else {
                warn!(conversation_id = %row.id, "assistant rules: extra is not an object; skipping");
                continue;
            };
            let revision = object
                .get("assistant_rules_revision")
                .and_then(Value::as_u64)
                .unwrap_or(0)
                .saturating_add(1);
            object.insert("preset_rules".into(), Value::String(content.clone()));
            // Legacy key read by some session paths; keep both in sync.
            object.insert("preset_context".into(), Value::String(content.clone()));
            object.insert("assistant_rules_revision".into(), Value::from(revision));
            object.insert("assistant_rules_pending".into(), Value::Bool(true));

            // Capture the team correlation before the mutable borrow ends.
            let team_member = object.get("teamId").and_then(Value::as_str).map(|team_id| {
                let slot_id = object
                    .get("slot_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                (team_id.to_owned(), slot_id)
            });
            let extra_json = extra.to_string();
            let update = ConversationRowUpdate {
                extra: Some(extra_json),
                updated_at: Some(updated_at),
                ..Default::default()
            };
            if let Err(error) = self.repository.update(user_id, &row.id, &update).await {
                warn!(
                    conversation_id = %row.id,
                    assistant_id,
                    revision,
                    error = %error,
                    "assistant rules: failed to persist the pending revision"
                );
                continue;
            }
            info!(
                conversation_id = %row.id,
                assistant_id,
                revision,
                "assistant rules: marked pending for the next turn"
            );

            if let Some((team_id, slot_id)) = team_member {
                teams.entry(team_id).or_default().push(AssistantRulesMemberStatus {
                    slot_id,
                    conversation_id: row.id.clone(),
                    status: "pending_next_turn".to_owned(),
                });
            }
        }

        for (team_id, members) in teams {
            info!(
                team_id,
                assistant_id,
                members = members.len(),
                "assistant rules: team notified of pending rules"
            );
            self.broadcast(
                TEAM_ASSISTANT_RULES_UPDATED_EVENT,
                TeamAssistantRulesUpdatedPayload {
                    team_id,
                    assistant_id: assistant_id.to_owned(),
                    updated_at,
                    members,
                },
            );
        }
    }
}

#[async_trait]
impl AssistantRulesRebuildPort for AssistantRulesListener {
    async fn on_rules_rebuild(&self, outcome: AssistantRulesRebuildOutcome) {
        let assistant_id = match self
            .repository
            .get_assistant_snapshot(&outcome.user_id, &outcome.conversation_id)
            .await
        {
            Ok(Some(snapshot)) => snapshot.assistant_id,
            Ok(None) => {
                warn!(
                    conversation_id = %outcome.conversation_id,
                    revision = outcome.revision,
                    "assistant rules rebuild finished but the conversation has no assistant snapshot"
                );
                return;
            }
            Err(error) => {
                warn!(
                    conversation_id = %outcome.conversation_id,
                    revision = outcome.revision,
                    error = %error,
                    "assistant rules rebuild: cannot read the assistant snapshot"
                );
                return;
            }
        };

        if outcome.success {
            let applied_at = now_ms();
            self.mark_applied(&outcome, applied_at).await;
            info!(
                conversation_id = %outcome.conversation_id,
                assistant_id,
                revision = outcome.revision,
                "assistant rules: applied on the rebuilt runtime"
            );
            self.broadcast(
                CONVERSATION_ASSISTANT_RULES_APPLIED_EVENT,
                ConversationAssistantRulesAppliedPayload {
                    conversation_id: outcome.conversation_id,
                    assistant_id,
                    revision: outcome.revision,
                    applied_at,
                },
            );
        } else {
            let error = outcome.error.unwrap_or_else(|| "unknown build error".to_owned());
            warn!(
                conversation_id = %outcome.conversation_id,
                assistant_id,
                revision = outcome.revision,
                kept = "previous_rules",
                error = %error,
                "assistant rules: rebuild failed; previous runtime and rules retained"
            );
            self.broadcast(
                CONVERSATION_ASSISTANT_RULES_REBUILD_FAILED_EVENT,
                ConversationAssistantRulesRebuildFailedPayload {
                    conversation_id: outcome.conversation_id,
                    assistant_id,
                    revision: outcome.revision,
                    error,
                    kept: "previous_rules".to_owned(),
                },
            );
        }
    }
}

impl AssistantRulesListener {
    async fn mark_applied(&self, outcome: &AssistantRulesRebuildOutcome, applied_at: i64) {
        let row = match self.repository.get(&outcome.user_id, &outcome.conversation_id).await {
            Ok(Some(row)) => row,
            Ok(None) => return,
            Err(error) => {
                warn!(
                    conversation_id = %outcome.conversation_id,
                    error = %error,
                    "assistant rules: cannot read the conversation to persist applied_at"
                );
                return;
            }
        };
        let Ok(mut extra) = serde_json::from_str::<Value>(&row.extra) else {
            return;
        };
        let Some(object) = extra.as_object_mut() else {
            return;
        };
        object.remove("assistant_rules_pending");
        object.insert("assistant_rules_applied_at".into(), Value::from(applied_at));
        let update = ConversationRowUpdate {
            extra: Some(extra.to_string()),
            updated_at: Some(applied_at),
            ..Default::default()
        };
        if let Err(error) = self
            .repository
            .update(&outcome.user_id, &outcome.conversation_id, &update)
            .await
        {
            warn!(
                conversation_id = %outcome.conversation_id,
                error = %error,
                "assistant rules: failed to persist applied_at"
            );
        }
    }
}
