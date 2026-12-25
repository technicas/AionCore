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
    TeamAssistantRulesUpdatedPayload, WebSocketMessage, compose_effective_rules,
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

    /// Broadcast one assistant-rules event addressed to its owning user.
    ///
    /// P5-1612: the WebSocket bridge routes an event by its top-level
    /// `data.user_id` and drops anything without it, so the owning user is
    /// injected here (same shape as `TeamEventEmitter::scoped_payload`). The
    /// user id always comes from server-side ownership, never from a client
    /// field, so routing can only target that user.
    fn broadcast<T: serde::Serialize>(&self, user_id: &str, event: &'static str, payload: T) {
        match serde_json::to_value(payload) {
            Ok(mut value) => {
                if let Some(object) = value.as_object_mut() {
                    object.insert("user_id".into(), Value::String(user_id.to_owned()));
                }
                self.broadcaster.broadcast(WebSocketMessage::new(event, value));
            }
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
            // P5-1572/P5-1579: only member conversations carrying non-blank
            // member rules compose an effective text and record the assistant
            // baseline. Every other conversation (solo chats / members without
            // rules) keeps `content` verbatim — no trim, no new extra key.
            let member_rules = object
                .get("member_rules")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|rules| !rules.is_empty())
                .map(str::to_owned);
            let effective = match member_rules.as_deref() {
                Some(member_rules) => {
                    object.insert("assistant_rules_base".into(), Value::String(content.clone()));
                    compose_effective_rules(&content, Some(member_rules))
                }
                None => {
                    // P5-1581: a member conversation with no/blank member rules
                    // may still carry `assistant_rules_base` (cleared via
                    // apply_member_rules). Keep that baseline in sync with the
                    // new assistant rules so a later member-rules set composes
                    // against the latest assistant text instead of a stale one.
                    // Conversations without the key stay untouched (no new key).
                    if object.contains_key("assistant_rules_base") {
                        object.insert("assistant_rules_base".into(), Value::String(content.clone()));
                    }
                    content.clone()
                }
            };
            object.insert("preset_rules".into(), Value::String(effective.clone()));
            // Legacy key read by some session paths; keep both in sync.
            object.insert("preset_context".into(), Value::String(effective.clone()));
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
                && let Err(error) = self.upsert_snapshot_rules(user_id, &snapshot, &effective).await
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
                user_id,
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

impl AssistantRulesListener {
    /// P5-1572: apply a member's own rules to its conversation.
    ///
    /// Write order is crash/retry safe: (1) extra `assistant_rules_base` +
    /// `member_rules` (no revision/pending yet); (2) snapshot `rules_content` =
    /// effective; (3) extra `preset_rules`/`preset_context` = effective,
    /// `assistant_rules_revision += 1`, `assistant_rules_pending = true`; then
    /// broadcast `team.assistantRulesUpdated`. Sharing the per-(user, assistant)
    /// lock with `on_rules_changed` keeps the two writers serialized.
    pub(crate) async fn apply_member_rules(
        &self,
        user_id: &str,
        conversation_id: &str,
        member_rules: Option<&str>,
    ) -> Result<(), String> {
        let normalized = member_rules
            .map(str::trim)
            .filter(|rules| !rules.is_empty())
            .map(str::to_owned);

        let row = self
            .repository
            .get(user_id, conversation_id)
            .await
            .map_err(|error| format!("load conversation: {error}"))?
            .ok_or_else(|| format!("conversation not found: {conversation_id}"))?;
        let initial_extra: Value =
            serde_json::from_str(&row.extra).map_err(|error| format!("conversation extra is not JSON: {error}"))?;
        if !initial_extra.is_object() {
            return Err("conversation extra is not an object".to_owned());
        }
        let initial_snapshot = self
            .repository
            .get_assistant_snapshot(user_id, conversation_id)
            .await
            .map_err(|error| format!("load assistant snapshot: {error}"))?;
        let assistant_id = initial_snapshot
            .as_ref()
            .map(|snapshot| snapshot.assistant_id.clone())
            .or_else(|| {
                initial_extra
                    .get("assistant_id")
                    .or_else(|| initial_extra.get("assistantId"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| "conversation has no assistant bound".to_owned())?;

        let serial = self.save_lock(user_id, &assistant_id);
        let _serial = serial.lock().await;

        // Re-read under the lock so base/member/revision reflect the latest save.
        let row = self
            .repository
            .get(user_id, conversation_id)
            .await
            .map_err(|error| format!("load conversation: {error}"))?
            .ok_or_else(|| format!("conversation not found: {conversation_id}"))?;
        let snapshot = self
            .repository
            .get_assistant_snapshot(user_id, conversation_id)
            .await
            .map_err(|error| format!("load assistant snapshot: {error}"))?
            .ok_or_else(|| "conversation has no assistant snapshot".to_owned())?;
        let mut extra: Value =
            serde_json::from_str(&row.extra).map_err(|error| format!("conversation extra is not JSON: {error}"))?;
        let Some(object) = extra.as_object_mut() else {
            return Err("conversation extra is not an object".to_owned());
        };
        let base = object
            .get("assistant_rules_base")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| snapshot.rules_content.clone());
        let effective = compose_effective_rules(&base, normalized.as_deref());
        let updated_at = now_ms();

        // Step 1: persist the baseline + requested member rules only.
        object.insert("assistant_rules_base".into(), Value::String(base));
        match &normalized {
            Some(rules) => {
                object.insert("member_rules".into(), Value::String(rules.clone()));
            }
            None => {
                object.remove("member_rules");
            }
        }
        let step1_extra = extra.to_string();
        self.repository
            .update(
                user_id,
                conversation_id,
                &ConversationRowUpdate {
                    extra: Some(step1_extra),
                    updated_at: Some(updated_at),
                    ..Default::default()
                },
            )
            .await
            .map_err(|error| format!("persist member rules base: {error}"))?;

        // Step 2: snapshot content before the revision bump (REQ-030 invariant).
        self.upsert_snapshot_rules(user_id, &snapshot, &effective)
            .await
            .map_err(|error| format!("sync assistant snapshot: {error}"))?;

        // Step 3: effective rules + revision + pending flag.
        let revision = extra
            .as_object()
            .and_then(|object| object.get("assistant_rules_revision"))
            .and_then(Value::as_u64)
            .unwrap_or(0)
            .saturating_add(1);
        if let Some(object) = extra.as_object_mut() {
            object.insert("preset_rules".into(), Value::String(effective.clone()));
            object.insert("preset_context".into(), Value::String(effective.clone()));
            object.insert("assistant_rules_revision".into(), Value::from(revision));
            object.insert("assistant_rules_pending".into(), Value::Bool(true));
        }
        let step3_extra = extra.to_string();
        self.repository
            .update(
                user_id,
                conversation_id,
                &ConversationRowUpdate {
                    extra: Some(step3_extra),
                    updated_at: Some(updated_at),
                    ..Default::default()
                },
            )
            .await
            .map_err(|error| format!("persist member rules revision: {error}"))?;
        info!(
            conversation_id,
            assistant_id = %snapshot.assistant_id,
            revision,
            "member rules: marked pending for the next turn"
        );

        if let Some(team_id) = extra.get("teamId").and_then(Value::as_str) {
            let slot_id = extra
                .get("slot_id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            self.broadcast(
                user_id,
                TEAM_ASSISTANT_RULES_UPDATED_EVENT,
                TeamAssistantRulesUpdatedPayload {
                    team_id: team_id.to_owned(),
                    assistant_id: snapshot.assistant_id.clone(),
                    updated_at,
                    members: vec![AssistantRulesMemberStatus {
                        slot_id,
                        conversation_id: conversation_id.to_owned(),
                        status: "pending_next_turn".to_owned(),
                    }],
                },
            );
        }
        Ok(())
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
            // P5-1617: only announce an applied revision that was actually
            // persisted; a stale rebuild outcome keeps the newer pending flag
            // and must not emit an applied event the frontend would trust.
            if self.mark_applied(&outcome, applied_at).await {
                info!(
                    conversation_id = %outcome.conversation_id,
                    assistant_id,
                    revision = outcome.revision,
                    "assistant rules: applied on the rebuilt runtime"
                );
                self.broadcast(
                    &outcome.user_id,
                    CONVERSATION_ASSISTANT_RULES_APPLIED_EVENT,
                    ConversationAssistantRulesAppliedPayload {
                        conversation_id: outcome.conversation_id,
                        assistant_id,
                        revision: outcome.revision,
                        applied_at,
                    },
                );
            }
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
                &outcome.user_id,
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

    /// Returns `true` only when the outcome's revision matches the persisted
    /// revision and the applied state was written; a stale outcome, a missing
    /// conversation or a repository error returns `false` so the caller does
    /// not log/announce an applied event the persisted state does not reflect.
    async fn mark_applied(&self, outcome: &AssistantRulesRebuildOutcome, applied_at: i64) -> bool {
        let row = match self.repository.get(&outcome.user_id, &outcome.conversation_id).await {
            Ok(Some(row)) => row,
            Ok(None) => return false,
            Err(error) => {
                warn!(
                    conversation_id = %outcome.conversation_id,
                    error = %error,
                    "assistant rules: cannot read the conversation to persist applied_at"
                );
                return false;
            }
        };
        let Ok(mut extra) = serde_json::from_str::<Value>(&row.extra) else {
            return false;
        };
        let Some(object) = extra.as_object_mut() else {
            return false;
        };
        // P5-1612: a slow rebuild callback for an older revision must not clear
        // the pending flag of a newer revision saved while it was in flight.
        let current_revision = object.get("assistant_rules_revision").and_then(Value::as_u64);
        if current_revision != Some(outcome.revision) {
            warn!(
                conversation_id = %outcome.conversation_id,
                revision = outcome.revision,
                current_revision = ?current_revision,
                "assistant rules: stale rebuild outcome ignored; newer pending revision kept"
            );
            return false;
        }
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
            return false;
        }
        true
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

    async fn listener_with_repo_and_bus() -> (
        AssistantRulesListener,
        Arc<dyn IConversationRepository>,
        aionui_db::Database,
        Arc<BroadcastEventBus>,
    ) {
        let db = aionui_db::init_database_memory().await.unwrap();
        let repo: Arc<dyn IConversationRepository> = Arc::new(SqliteConversationRepository::new(db.pool().clone()));
        let bus = Arc::new(BroadcastEventBus::new(32));
        let listener = AssistantRulesListener::new(repo.clone(), bus.clone());
        (listener, repo, db, bus)
    }

    async fn seed_conversation_with_extra(
        repo: &Arc<dyn IConversationRepository>,
        db: &aionui_db::Database,
        id: &str,
        assistant_id: &str,
        extra: Value,
    ) {
        seed_conversation(repo, db, id, assistant_id).await;
        repo.update(
            USER,
            id,
            &ConversationRowUpdate {
                extra: Some(extra.to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }

    /// P5-1572: applying member rules writes base + member first, the snapshot
    /// effective text, then effective presets + revision/pending and broadcasts.
    #[tokio::test]
    async fn apply_member_rules_writes_base_member_snapshot_and_bumps_revision() {
        let (listener, repo, db, bus) = listener_with_repo_and_bus().await;
        seed_conversation_with_extra(
            &repo,
            &db,
            "conv-m1",
            "assistant-a",
            serde_json::json!({"teamId": "team-1", "slot_id": "slot-1"}),
        )
        .await;
        let mut rx = bus.subscribe();

        listener.apply_member_rules(USER, "conv-m1", Some("M")).await.unwrap();

        let extra = extra_of(&repo, "conv-m1").await;
        assert_eq!(extra["assistant_rules_base"], "old rules");
        assert_eq!(extra["member_rules"], "M");
        assert_eq!(extra["preset_rules"], "old rules\n\nM");
        assert_eq!(extra["preset_context"], "old rules\n\nM");
        assert_eq!(extra["assistant_rules_revision"], 1);
        assert_eq!(extra["assistant_rules_pending"], true);
        assert_eq!(snapshot_rules(&repo, "conv-m1").await, "old rules\n\nM");

        let event = rx.try_recv().expect("team.assistantRulesUpdated broadcast");
        assert_eq!(event.name, TEAM_ASSISTANT_RULES_UPDATED_EVENT);
        assert_eq!(event.data["user_id"], USER, "WS bridge routes events by data.user_id");
        assert_eq!(event.data["team_id"], "team-1");
        assert_eq!(event.data["assistant_id"], "assistant-a");
        assert_eq!(event.data["members"][0]["slot_id"], "slot-1");
        assert_eq!(event.data["members"][0]["conversation_id"], "conv-m1");
        assert_eq!(event.data["members"][0]["status"], "pending_next_turn");
    }

    #[tokio::test]
    async fn apply_member_rules_clears_member_rules() {
        let (listener, repo, db, _bus) = listener_with_repo_and_bus().await;
        seed_conversation(&repo, &db, "conv-clear", "assistant-a").await;
        listener
            .apply_member_rules(USER, "conv-clear", Some("M"))
            .await
            .unwrap();
        listener.apply_member_rules(USER, "conv-clear", None).await.unwrap();

        let extra = extra_of(&repo, "conv-clear").await;
        assert!(
            extra.get("member_rules").is_none(),
            "clearing removes member_rules: {extra}"
        );
        assert_eq!(extra["assistant_rules_base"], "old rules");
        assert_eq!(extra["preset_rules"], "old rules");
        assert_eq!(extra["preset_context"], "old rules");
        assert_eq!(extra["assistant_rules_revision"], 2);
        assert_eq!(extra["assistant_rules_pending"], true);
        assert_eq!(snapshot_rules(&repo, "conv-clear").await, "old rules");
    }

    /// Crash/retry: retrying after step 1 and after step 2 never duplicates M.
    #[tokio::test]
    async fn apply_member_rules_retry_after_crash_is_idempotent() {
        let (listener, repo, db, _bus) = listener_with_repo_and_bus().await;
        // State left behind after step 1 only: base + member already stored,
        // snapshot and revision still the pre-edit values.
        seed_conversation_with_extra(
            &repo,
            &db,
            "conv-retry",
            "assistant-a",
            serde_json::json!({"assistant_rules_base": "old rules", "member_rules": "M"}),
        )
        .await;
        listener
            .apply_member_rules(USER, "conv-retry", Some("M"))
            .await
            .unwrap();
        assert_eq!(snapshot_rules(&repo, "conv-retry").await, "old rules\n\nM");
        // Retry after the full sequence (snapshot already contains effective).
        listener
            .apply_member_rules(USER, "conv-retry", Some("M"))
            .await
            .unwrap();
        assert_eq!(snapshot_rules(&repo, "conv-retry").await, "old rules\n\nM");
        let extra = extra_of(&repo, "conv-retry").await;
        assert_eq!(extra["assistant_rules_base"], "old rules");
        assert_eq!(extra["member_rules"], "M");
        assert_eq!(extra["preset_rules"], "old rules\n\nM");
        assert_eq!(extra["assistant_rules_revision"], 2);
        assert_eq!(extra["assistant_rules_pending"], true);
    }

    #[tokio::test]
    async fn assistant_rule_change_preserves_member_rules() {
        let (listener, repo, db, _bus) = listener_with_repo_and_bus().await;
        seed_conversation(&repo, &db, "conv-keep", "assistant-a").await;
        listener.apply_member_rules(USER, "conv-keep", Some("M")).await.unwrap();

        listener.on_rules_changed(USER, "assistant-a", None, "A2".into()).await;

        let extra = extra_of(&repo, "conv-keep").await;
        assert_eq!(extra["assistant_rules_base"], "A2");
        assert_eq!(extra["member_rules"], "M");
        assert_eq!(extra["preset_rules"], "A2\n\nM");
        assert_eq!(extra["preset_context"], "A2\n\nM");
        assert_eq!(extra["assistant_rules_revision"], 2);
        assert_eq!(snapshot_rules(&repo, "conv-keep").await, "A2\n\nM");
    }

    #[tokio::test]
    async fn assistant_rule_change_with_empty_rules_keeps_member_rules() {
        let (listener, repo, db, _bus) = listener_with_repo_and_bus().await;
        seed_conversation(&repo, &db, "conv-empty", "assistant-a").await;
        listener
            .apply_member_rules(USER, "conv-empty", Some("M"))
            .await
            .unwrap();

        listener
            .on_rules_changed(USER, "assistant-a", None, String::new())
            .await;

        let extra = extra_of(&repo, "conv-empty").await;
        assert_eq!(extra["assistant_rules_base"], "");
        assert_eq!(extra["member_rules"], "M");
        assert_eq!(extra["preset_rules"], "M");
        assert_eq!(extra["preset_context"], "M");
        assert_eq!(extra["assistant_rules_revision"], 2);
        assert_eq!(snapshot_rules(&repo, "conv-empty").await, "M");
    }

    #[tokio::test]
    async fn assistant_rule_change_non_member_keeps_content_verbatim() {
        let (listener, repo, db, _bus) = listener_with_repo_and_bus().await;
        seed_conversation(&repo, &db, "conv-plain", "assistant-a").await;
        let content = "  padded rules  \n\n";

        listener
            .on_rules_changed(USER, "assistant-a", None, content.into())
            .await;

        let extra = extra_of(&repo, "conv-plain").await;
        assert_eq!(extra["preset_rules"], content, "non-member rules must stay verbatim");
        assert_eq!(extra["preset_context"], content, "non-member rules must stay verbatim");
        assert!(
            extra.get("assistant_rules_base").is_none(),
            "non-member conversations must not gain assistant_rules_base: {extra}"
        );
        assert_eq!(snapshot_rules(&repo, "conv-plain").await, content);
    }

    #[tokio::test]
    async fn assistant_rule_change_blank_member_rules_keeps_content_verbatim() {
        let (listener, repo, db, _bus) = listener_with_repo_and_bus().await;
        seed_conversation_with_extra(
            &repo,
            &db,
            "conv-blank-member",
            "assistant-a",
            serde_json::json!({"teamId": "team-1", "slot_id": "slot-1", "member_rules": "  \n"}),
        )
        .await;
        let content = "A  ";

        listener
            .on_rules_changed(USER, "assistant-a", None, content.into())
            .await;

        let extra = extra_of(&repo, "conv-blank-member").await;
        assert_eq!(
            extra["preset_rules"], content,
            "blank member rules keep content verbatim"
        );
        assert_eq!(
            extra["preset_context"], content,
            "blank member rules keep content verbatim"
        );
        assert!(
            extra.get("assistant_rules_base").is_none(),
            "blank member rules must not write assistant_rules_base: {extra}"
        );
        assert_eq!(snapshot_rules(&repo, "conv-blank-member").await, content);
    }

    /// P5-1581: set M -> clear -> assistant rules change to A2 -> set M2 must
    /// compose against the latest assistant text (A2), not the stale base A1.
    #[tokio::test]
    async fn member_rules_clear_then_assistant_change_then_set_uses_latest_assistant_base() {
        let (listener, repo, db, _bus) = listener_with_repo_and_bus().await;
        seed_conversation_with_extra(
            &repo,
            &db,
            "conv-seq",
            "assistant-a",
            serde_json::json!({"teamId": "team-1", "slot_id": "slot-1"}),
        )
        .await;

        listener.apply_member_rules(USER, "conv-seq", Some("M")).await.unwrap();
        assert_eq!(snapshot_rules(&repo, "conv-seq").await, "old rules\n\nM");
        listener.apply_member_rules(USER, "conv-seq", None).await.unwrap();
        assert_eq!(extra_of(&repo, "conv-seq").await["assistant_rules_base"], "old rules");

        listener.on_rules_changed(USER, "assistant-a", None, "A2".into()).await;
        let extra = extra_of(&repo, "conv-seq").await;
        assert_eq!(
            extra["assistant_rules_base"], "A2",
            "assistant rule edit with no member rules must refresh the existing base: {extra}"
        );
        assert!(
            extra.get("member_rules").is_none(),
            "member rules stay cleared: {extra}"
        );
        assert_eq!(extra["preset_rules"], "A2");
        assert_eq!(extra["preset_context"], "A2");
        assert_eq!(snapshot_rules(&repo, "conv-seq").await, "A2");

        listener.apply_member_rules(USER, "conv-seq", Some("M2")).await.unwrap();
        let extra = extra_of(&repo, "conv-seq").await;
        assert_eq!(extra["assistant_rules_base"], "A2");
        assert_eq!(extra["member_rules"], "M2");
        assert_eq!(extra["preset_rules"], "A2\n\nM2");
        assert_eq!(extra["preset_context"], "A2\n\nM2");
        assert_eq!(snapshot_rules(&repo, "conv-seq").await, "A2\n\nM2");
    }

    #[tokio::test]
    async fn assistant_rule_change_empty_member_rules_with_existing_base_updates_base_verbatim() {
        let (listener, repo, db, _bus) = listener_with_repo_and_bus().await;
        seed_conversation_with_extra(
            &repo,
            &db,
            "conv-base-none",
            "assistant-a",
            serde_json::json!({"assistant_rules_base": "A1"}),
        )
        .await;
        seed_conversation_with_extra(
            &repo,
            &db,
            "conv-base-blank",
            "assistant-a",
            serde_json::json!({"assistant_rules_base": "A1", "member_rules": "   "}),
        )
        .await;
        let content = "A2  ";

        listener
            .on_rules_changed(USER, "assistant-a", None, content.into())
            .await;

        for id in ["conv-base-none", "conv-base-blank"] {
            let extra = extra_of(&repo, id).await;
            assert_eq!(extra["assistant_rules_base"], content, "{id}: {extra}");
            assert_eq!(extra["preset_rules"], content, "{id}: {extra}");
            assert_eq!(extra["preset_context"], content, "{id}: {extra}");
            assert_eq!(
                snapshot_rules(&repo, id).await,
                content,
                "{id}: content must stay verbatim"
            );
        }
    }

    fn outcome(
        user_id: &str,
        conversation_id: &str,
        revision: u64,
        success: bool,
        error: Option<&str>,
    ) -> AssistantRulesRebuildOutcome {
        AssistantRulesRebuildOutcome {
            user_id: user_id.to_owned(),
            conversation_id: conversation_id.to_owned(),
            revision,
            success,
            error: error.map(ToOwned::to_owned),
        }
    }

    // P5-1612: the WebSocket bridge routes an event only when its payload
    // carries the owning `user_id`; every assistant-rules broadcast must embed it.
    #[tokio::test]
    async fn on_rules_changed_team_broadcast_contains_user_id() {
        let (listener, repo, db, bus) = listener_with_repo_and_bus().await;
        seed_conversation_with_extra(
            &repo,
            &db,
            "conv-change-team",
            "assistant-a",
            serde_json::json!({"teamId": "team-1", "slot_id": "slot-1"}),
        )
        .await;
        let mut rx = bus.subscribe();

        listener
            .on_rules_changed(USER, "assistant-a", None, "new rules".into())
            .await;

        let event = rx.try_recv().expect("team.assistantRulesUpdated broadcast");
        assert_eq!(event.name, TEAM_ASSISTANT_RULES_UPDATED_EVENT);
        assert_eq!(event.data["user_id"], USER, "WS bridge routes events by data.user_id");
        assert_eq!(event.data["team_id"], "team-1");
        assert_eq!(event.data["assistant_id"], "assistant-a");
        assert_eq!(event.data["members"][0]["slot_id"], "slot-1");
        assert_eq!(event.data["members"][0]["conversation_id"], "conv-change-team");
        assert_eq!(event.data["members"][0]["status"], "pending_next_turn");
    }

    #[tokio::test]
    async fn on_rules_rebuild_applied_broadcast_contains_user_id() {
        let (listener, repo, db, bus) = listener_with_repo_and_bus().await;
        seed_conversation_with_extra(
            &repo,
            &db,
            "conv-rebuild-ok",
            "assistant-a",
            serde_json::json!({"assistant_rules_revision": 1, "assistant_rules_pending": true}),
        )
        .await;
        let mut rx = bus.subscribe();

        listener
            .on_rules_rebuild(outcome(USER, "conv-rebuild-ok", 1, true, None))
            .await;

        let event = rx.try_recv().expect("conversation.assistantRulesApplied broadcast");
        assert_eq!(event.name, CONVERSATION_ASSISTANT_RULES_APPLIED_EVENT);
        assert_eq!(event.data["user_id"], USER, "WS bridge routes events by data.user_id");
        assert_eq!(event.data["conversation_id"], "conv-rebuild-ok");
        assert_eq!(event.data["assistant_id"], "assistant-a");
        assert_eq!(event.data["revision"], 1);
        assert!(event.data["applied_at"].is_i64());
        let extra = extra_of(&repo, "conv-rebuild-ok").await;
        assert!(
            extra.get("assistant_rules_pending").is_none(),
            "matching revision clears pending: {extra}"
        );
        assert!(extra["assistant_rules_applied_at"].is_i64(), "{extra}");
    }

    #[tokio::test]
    async fn on_rules_rebuild_failed_broadcast_contains_user_id() {
        let (listener, repo, db, bus) = listener_with_repo_and_bus().await;
        seed_conversation_with_extra(
            &repo,
            &db,
            "conv-rebuild-fail",
            "assistant-a",
            serde_json::json!({"assistant_rules_revision": 1, "assistant_rules_pending": true}),
        )
        .await;
        let mut rx = bus.subscribe();

        listener
            .on_rules_rebuild(outcome(USER, "conv-rebuild-fail", 1, false, Some("build failed")))
            .await;

        let event = rx
            .try_recv()
            .expect("conversation.assistantRulesRebuildFailed broadcast");
        assert_eq!(event.name, CONVERSATION_ASSISTANT_RULES_REBUILD_FAILED_EVENT);
        assert_eq!(event.data["user_id"], USER, "WS bridge routes events by data.user_id");
        assert_eq!(event.data["conversation_id"], "conv-rebuild-fail");
        assert_eq!(event.data["assistant_id"], "assistant-a");
        assert_eq!(event.data["revision"], 1);
        assert_eq!(event.data["error"], "build failed");
        assert_eq!(event.data["kept"], "previous_rules");
        let extra = extra_of(&repo, "conv-rebuild-fail").await;
        assert_eq!(
            extra["assistant_rules_pending"], true,
            "a failed rebuild keeps pending: {extra}"
        );
    }

    // P5-1612 / P5-1617: a slow rebuild for an older revision must not clear
    // the pending flag of a newer revision saved while it was in flight, and
    // must not announce an `assistantRulesApplied` for the stale revision.
    #[tokio::test]
    async fn slow_rebuild_for_stale_revision_keeps_newer_pending() {
        let (listener, repo, db, bus) = listener_with_repo_and_bus().await;
        seed_conversation_with_extra(
            &repo,
            &db,
            "conv-stale-rev",
            "assistant-a",
            serde_json::json!({"assistant_rules_revision": 2, "assistant_rules_pending": true}),
        )
        .await;
        let mut rx = bus.subscribe();

        listener
            .on_rules_rebuild(outcome(USER, "conv-stale-rev", 1, true, None))
            .await;

        assert!(
            rx.try_recv().is_err(),
            "a stale rebuild must not broadcast conversation.assistantRulesApplied"
        );
        let extra = extra_of(&repo, "conv-stale-rev").await;
        assert_eq!(extra["assistant_rules_revision"], 2);
        assert_eq!(
            extra["assistant_rules_pending"], true,
            "a stale rebuild must keep the newer pending flag: {extra}"
        );
        assert!(
            extra.get("assistant_rules_applied_at").is_none(),
            "a stale rebuild must not write applied_at: {extra}"
        );
    }

    /// Thread-local log capture for current-thread async tests (same two
    /// dispatch trick as `task_manager::tests::capture_logs`).
    struct CapturedLogs {
        buffer: Arc<Mutex<Vec<u8>>>,
        _capture: tracing::subscriber::DefaultGuard,
        _second: tracing::dispatcher::DefaultGuard,
    }

    impl CapturedLogs {
        fn start() -> Self {
            use std::io::Write;
            use tracing_subscriber::fmt;

            #[derive(Clone)]
            struct SharedBuf(Arc<Mutex<Vec<u8>>>);

            impl Write for SharedBuf {
                fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                    self.0.lock().unwrap().extend_from_slice(buf);
                    Ok(buf.len())
                }

                fn flush(&mut self) -> std::io::Result<()> {
                    Ok(())
                }
            }

            let buffer = Arc::new(Mutex::new(Vec::<u8>::new()));
            let make_writer = {
                let buffer = Arc::clone(&buffer);
                move || SharedBuf(Arc::clone(&buffer))
            };
            let second = tracing::Dispatch::new(
                fmt::Subscriber::builder()
                    .with_max_level(tracing::Level::TRACE)
                    .with_writer(std::io::sink)
                    .with_ansi(false)
                    .finish(),
            );
            let _second = tracing::dispatcher::set_default(&second);
            let subscriber = fmt::Subscriber::builder()
                .with_max_level(tracing::Level::INFO)
                .with_writer(make_writer)
                .with_ansi(false)
                .finish();
            let _capture = tracing::subscriber::set_default(subscriber);
            tracing::callsite::rebuild_interest_cache();
            Self {
                buffer,
                _capture,
                _second,
            }
        }

        fn text(&self) -> String {
            String::from_utf8(self.buffer.lock().unwrap().clone()).unwrap()
        }
    }

    // P5-1617: mark_applied returns false without writing state, logging the
    // applied info or broadcasting when the revision is stale or the
    // conversation is missing.
    #[tokio::test]
    async fn mark_applied_returns_false_without_info_or_broadcast_for_stale_or_missing_outcomes() {
        let (listener, repo, db, bus) = listener_with_repo_and_bus().await;
        seed_conversation_with_extra(
            &repo,
            &db,
            "conv-mark-stale",
            "assistant-a",
            serde_json::json!({"assistant_rules_revision": 2, "assistant_rules_pending": true}),
        )
        .await;
        let mut rx = bus.subscribe();
        let logs = CapturedLogs::start();

        assert!(
            !listener
                .mark_applied(&outcome(USER, "conv-mark-stale", 1, true, None), 123)
                .await,
            "a stale revision must return false"
        );
        assert!(
            !listener
                .mark_applied(&outcome(USER, "conv-missing", 1, true, None), 123)
                .await,
            "a missing conversation must return false"
        );
        // The same stale outcome through the port must not log the applied info.
        listener
            .on_rules_rebuild(outcome(USER, "conv-mark-stale", 1, true, None))
            .await;

        let text = logs.text();
        assert!(
            text.contains("assistant rules: stale rebuild outcome ignored; newer pending revision kept"),
            "the stale warn must be emitted: {text}"
        );
        assert!(
            !text.contains("assistant rules: applied on the rebuilt runtime"),
            "a stale mark_applied must not log the applied info: {text}"
        );
        assert!(
            rx.try_recv().is_err(),
            "a stale mark_applied must not broadcast an applied event"
        );
        let extra = extra_of(&repo, "conv-mark-stale").await;
        assert_eq!(extra["assistant_rules_revision"], 2);
        assert_eq!(extra["assistant_rules_pending"], true);
        assert!(extra.get("assistant_rules_applied_at").is_none());
    }
}
