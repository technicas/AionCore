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

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use aionui_ai_agent::task_manager::{AssistantRulesRebuildOutcome, AssistantRulesRebuildPort};
use aionui_api_types::{
    AssistantRulesMemberStatus, CONVERSATION_ASSISTANT_RULES_APPLIED_EVENT,
    CONVERSATION_ASSISTANT_RULES_REBUILD_FAILED_EVENT, ConversationAssistantRulesAppliedPayload,
    ConversationAssistantRulesRebuildFailedPayload, TEAM_ASSISTANT_RULES_UPDATED_EVENT,
    TeamAssistantRulesUpdatedPayload, WebSocketMessage,
};
use aionui_common::now_ms;
use aionui_db::{
    ConversationAssistantSnapshotRow, ConversationRowUpdate, IConversationRepository,
    UpsertConversationAssistantSnapshotParams,
};
use aionui_extension::AssistantRulesUpdateListener;
use aionui_realtime::EventBroadcaster;
use async_trait::async_trait;
use serde_json::Value;
use tracing::{info, warn};

pub(crate) struct AssistantRulesListener {
    repository: Arc<dyn IConversationRepository>,
    broadcaster: Arc<dyn EventBroadcaster>,
    /// REQ-030: one serialization lock per (user, assistant). Two rapid saves
    /// each spawn a listener task; without this they can interleave and write a
    /// lower revision after a higher one. Single-process is sufficient (the
    /// product runs one AionCore per machine).
    save_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

impl AssistantRulesListener {
    pub(crate) fn new(repository: Arc<dyn IConversationRepository>, broadcaster: Arc<dyn EventBroadcaster>) -> Self {
        Self {
            repository,
            broadcaster,
            save_locks: Mutex::new(HashMap::new()),
        }
    }

    /// Serializes listeners for the same (user, assistant) pair.
    fn save_lock(&self, user_id: &str, assistant_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let key = format!("{user_id}:{assistant_id}");
        let mut locks = self.save_locks.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        locks.entry(key).or_default().clone()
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
        // REQ-030: two rapid saves each spawn this listener. Serialize them per
        // (user, assistant) so a stale save can never write its revision after
        // the newer one ("last content wins", monotonic revisions).
        let serial = self.save_lock(user_id, assistant_id);
        let _serial = serial.lock().await;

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

            // REQ-030: content first, revision second. Update the persisted
            // snapshot BEFORE the extra (which carries the revision), so a
            // crash between the two can only leave the revision behind the
            // content — and the next save re-runs this idempotently.
            let snapshot = match self.repository.get_assistant_snapshot(user_id, &row.id).await {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    warn!(
                        conversation_id = %row.id,
                        assistant_id,
                        error = %error,
                        "assistant rules: cannot read the assistant snapshot; keeping extra unchanged"
                    );
                    continue;
                }
            };
            if let Some(snapshot) = snapshot
                && let Err(error) = self.upsert_snapshot_rules(user_id, &snapshot, &content).await
            {
                warn!(
                    conversation_id = %row.id,
                    assistant_id,
                    revision,
                    error = %error,
                    "assistant rules: failed to sync the snapshot; keeping extra unchanged so the revision cannot lead the content"
                );
                continue;
            }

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
    /// REQ-030: write the new rule text into the persisted snapshot. Retried
    /// once immediately; a caller's next save would retry idempotently anyway,
    /// because the upsert only ever writes the full current snapshot.
    async fn upsert_snapshot_rules(
        &self,
        user_id: &str,
        snapshot: &ConversationAssistantSnapshotRow,
        content: &str,
    ) -> Result<(), aionui_db::DbError> {
        let params = UpsertConversationAssistantSnapshotParams {
            conversation_id: &snapshot.conversation_id,
            assistant_definition_id: &snapshot.assistant_definition_id,
            assistant_id: &snapshot.assistant_id,
            assistant_source: &snapshot.assistant_source,
            agent_id: &snapshot.agent_id,
            rules_content: content,
            default_model_mode: &snapshot.default_model_mode,
            resolved_model_id: snapshot.resolved_model_id.as_deref(),
            default_permission_mode: &snapshot.default_permission_mode,
            resolved_permission_value: snapshot.resolved_permission_value.as_deref(),
            default_thought_level_mode: &snapshot.default_thought_level_mode,
            resolved_thought_level_value: snapshot.resolved_thought_level_value.as_deref(),
            default_skills_mode: &snapshot.default_skills_mode,
            resolved_skill_ids: &snapshot.resolved_skill_ids,
            resolved_disabled_builtin_skill_ids: &snapshot.resolved_disabled_builtin_skill_ids,
            default_mcps_mode: &snapshot.default_mcps_mode,
            resolved_mcp_ids: &snapshot.resolved_mcp_ids,
        };
        let mut attempt = 0;
        loop {
            match self.repository.upsert_assistant_snapshot(user_id, &params).await {
                Ok(_) => return Ok(()),
                Err(error) if attempt == 0 => {
                    attempt = 1;
                    warn!(
                        conversation_id = %snapshot.conversation_id,
                        error = %error,
                        "assistant rules: snapshot upsert failed; retrying once"
                    );
                }
                Err(error) => return Err(error),
            }
        }
    }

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

#[cfg(test)]
mod tests {
    use super::*;
    use aionui_db::models::ConversationRow;
    use aionui_db::{
        IAssistantDefinitionRepository, SqliteAssistantDefinitionRepository, SqliteConversationRepository,
        UpsertAssistantDefinitionParams,
    };
    use aionui_realtime::BroadcastEventBus;

    const USER: &str = "system_default_user";

    async fn listener_with_repo() -> (
        AssistantRulesListener,
        Arc<dyn IConversationRepository>,
        aionui_db::Database,
    ) {
        let db = aionui_db::init_database_memory().await.unwrap();
        let repo: Arc<dyn IConversationRepository> = Arc::new(SqliteConversationRepository::new(db.pool().clone()));
        let bus: Arc<dyn EventBroadcaster> = Arc::new(BroadcastEventBus::new(32));
        (AssistantRulesListener::new(repo.clone(), bus), repo, db)
    }

    /// The snapshot has a FK to `assistant_definitions`; seed the row the test
    /// snapshots point at. Idempotent, so every seed call is safe.
    async fn seed_definition(db: &aionui_db::Database, definition_id: &str) {
        let repo = SqliteAssistantDefinitionRepository::new(db.pool().clone());
        repo.upsert(&UpsertAssistantDefinitionParams {
            id: definition_id,
            assistant_id: definition_id,
            source: "user",
            owner_type: "user",
            source_ref: None,
            name: "Test Assistant",
            name_i18n: "{}",
            description: None,
            description_i18n: "{}",
            avatar_type: "none",
            avatar_value: None,
            agent_id: "acp",
            rule_resource_type: "none",
            rule_resource_ref: None,
            recommended_prompts: "[]",
            recommended_prompts_i18n: "{}",
            default_model_mode: "auto",
            default_model_value: None,
            default_permission_mode: "auto",
            default_permission_value: None,
            default_thought_level_mode: "auto",
            default_thought_level_value: None,
            default_skills_mode: "auto",
            default_skill_ids: "[]",
            custom_skill_names: "[]",
            default_disabled_builtin_skill_ids: "[]",
            default_mcps_mode: "auto",
            default_mcp_ids: "[]",
        })
        .await
        .unwrap();
    }

    async fn seed_conversation(
        repo: &Arc<dyn IConversationRepository>,
        db: &aionui_db::Database,
        id: &str,
        assistant_id: &str,
    ) {
        seed_definition(db, "def-1").await;
        repo.create(&ConversationRow {
            id: id.to_owned(),
            user_id: USER.to_owned(),
            name: id.to_owned(),
            r#type: "acp".to_owned(),
            extra: "{}".to_owned(),
            model: None,
            status: Some("pending".to_owned()),
            source: Some("aionui".to_owned()),
            channel_chat_id: None,
            pinned: false,
            pinned_at: None,
            created_at: 1,
            updated_at: 1,
            project_id: None,
            folder_id: None,
            name_source: None,
        })
        .await
        .unwrap();
        repo.upsert_assistant_snapshot(
            USER,
            &UpsertConversationAssistantSnapshotParams {
                conversation_id: id,
                assistant_definition_id: "def-1",
                assistant_id,
                assistant_source: "user",
                agent_id: "acp",
                rules_content: "old rules",
                default_model_mode: "auto",
                resolved_model_id: None,
                default_permission_mode: "auto",
                resolved_permission_value: None,
                default_thought_level_mode: "auto",
                resolved_thought_level_value: None,
                default_skills_mode: "auto",
                resolved_skill_ids: "[]",
                resolved_disabled_builtin_skill_ids: "[]",
                default_mcps_mode: "auto",
                resolved_mcp_ids: "[]",
            },
        )
        .await
        .unwrap();
    }

    async fn extra_of(repo: &Arc<dyn IConversationRepository>, id: &str) -> Value {
        let row = repo.get(USER, id).await.unwrap().unwrap();
        serde_json::from_str(&row.extra).unwrap()
    }

    async fn snapshot_rules(repo: &Arc<dyn IConversationRepository>, id: &str) -> String {
        repo.get_assistant_snapshot(USER, id)
            .await
            .unwrap()
            .unwrap()
            .rules_content
    }

    /// REQ-030: a save updates `extra` AND the persisted snapshot for every
    /// conversation bound to that assistant; other assistants stay untouched.
    #[tokio::test]
    async fn rules_change_syncs_extra_and_snapshot_for_bound_conversations() {
        let (listener, repo, db) = listener_with_repo().await;
        seed_conversation(&repo, &db, "conv-1", "assistant-a").await;
        seed_conversation(&repo, &db, "conv-2", "assistant-a").await;
        seed_conversation(&repo, &db, "conv-other", "assistant-b").await;

        listener
            .on_rules_changed(USER, "assistant-a", None, "new rules v1".into())
            .await;

        for id in ["conv-1", "conv-2"] {
            let extra = extra_of(&repo, id).await;
            assert_eq!(extra["assistant_rules_revision"], 1);
            assert_eq!(extra["assistant_rules_pending"], true);
            assert_eq!(extra["preset_rules"], "new rules v1");
            assert_eq!(snapshot_rules(&repo, id).await, "new rules v1");
        }
        let other = extra_of(&repo, "conv-other").await;
        assert_eq!(other.get("assistant_rules_revision"), None);
        assert_eq!(snapshot_rules(&repo, "conv-other").await, "old rules");
    }

    /// REQ-030: consecutive saves bump the revision monotonically and the last
    /// content wins in both copies.
    #[tokio::test]
    async fn consecutive_saves_bump_revision_and_keep_the_last_content() {
        let (listener, repo, db) = listener_with_repo().await;
        seed_conversation(&repo, &db, "conv-1", "assistant-a").await;

        listener
            .on_rules_changed(USER, "assistant-a", None, "first".into())
            .await;
        listener
            .on_rules_changed(USER, "assistant-a", None, "second".into())
            .await;

        let extra = extra_of(&repo, "conv-1").await;
        assert_eq!(extra["assistant_rules_revision"], 2);
        assert_eq!(extra["preset_rules"], "second");
        assert_eq!(snapshot_rules(&repo, "conv-1").await, "second");
    }

    /// REQ-030: two concurrent saves are serialized per (user, assistant):
    /// both revisions land, no interleaved stale write survives.
    #[tokio::test]
    async fn concurrent_saves_are_serialized() {
        let (listener, repo, db) = listener_with_repo().await;
        seed_conversation(&repo, &db, "conv-1", "assistant-a").await;
        let listener = Arc::new(listener);

        let first = {
            let listener = listener.clone();
            tokio::spawn(async move {
                listener
                    .on_rules_changed(USER, "assistant-a", None, "concurrent-a".into())
                    .await;
            })
        };
        let second = {
            let listener = listener.clone();
            tokio::spawn(async move {
                listener
                    .on_rules_changed(USER, "assistant-a", None, "concurrent-b".into())
                    .await;
            })
        };
        first.await.unwrap();
        second.await.unwrap();

        let extra = extra_of(&repo, "conv-1").await;
        assert_eq!(extra["assistant_rules_revision"], 2);
        let content = extra["preset_rules"].as_str().unwrap();
        assert!(matches!(content, "concurrent-a" | "concurrent-b"));
        assert_eq!(snapshot_rules(&repo, "conv-1").await, content);
    }

    /// REQ-030: no bound conversation is a quiet no-op, not a panic.
    #[tokio::test]
    async fn no_bound_conversations_is_a_noop() {
        let (listener, _repo, _db) = listener_with_repo().await;
        listener
            .on_rules_changed(USER, "assistant-missing", None, "ignored".into())
            .await;
    }

    /// REQ-030: clearing a rule clears both copies.
    #[tokio::test]
    async fn empty_rules_clear_both_copies() {
        let (listener, repo, db) = listener_with_repo().await;
        seed_conversation(&repo, &db, "conv-1", "assistant-a").await;

        listener
            .on_rules_changed(USER, "assistant-a", None, String::new())
            .await;

        let extra = extra_of(&repo, "conv-1").await;
        assert_eq!(extra["preset_rules"], "");
        assert_eq!(extra["assistant_rules_revision"], 1);
        assert_eq!(snapshot_rules(&repo, "conv-1").await, "");
    }
}
