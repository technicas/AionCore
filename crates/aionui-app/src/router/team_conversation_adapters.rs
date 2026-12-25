use std::sync::Arc;

use aionui_ai_agent::{AcpError, IWorkerTaskManager};
use aionui_api_types::{
    AssistantConversationRequest, CreateConversationRequest, GetConfigOptionsResponse, McpRuntimeSnapshot,
    SetConfigOptionRequest, SetConfigOptionResponse, TeamMcpSelection, TeamRunTargetRole, TeamSkillCatalogEntry,
};
use aionui_common::{AgentType, constants::is_channel_conversation};
use aionui_conversation::{
    ConversationAgentTurnRequest, ConversationAgentTurnStarted, ConversationAgentTurnStatus, ConversationError,
    ConversationService, ConversationSteerOutcome, SendOrigin, SteerAckKind, TeamSkillActorKind, TeamSkillChangeError,
    TeamSkillChangeRequest,
};
use aionui_db::models::{AgentMetadataRow, MessageRow};
use aionui_db::{IAgentMetadataRepository, IConversationRepository};
use aionui_team::{
    AgentTurnCancellationPort, AgentTurnExecutionError, AgentTurnExecutionPort, AgentTurnOutcome, AgentTurnRequest,
    AgentTurnSource, AgentTurnStarted, AgentTurnStatus, NativeSlashCommandPort, SlashCatalogSource,
    SlashCommandRecognition, SteerAck, SteerTurnOutcome, TeamConversationBindingLookup, TeamConversationCreateRequest,
    TeamConversationCreateResult, TeamConversationLookupPort, TeamConversationModelFacts,
    TeamConversationProvisioningPort, TeamConversationSkills, TeamError, TeamMcpSnapshotResolution,
    TeamProjectionMessageStore, TeamSkillChangeInput, TeamSkillChangeOutput,
};
use async_trait::async_trait;
use tracing::{debug, info, warn};

/// Vendor label of the codex builtin backend (its `agent_metadata.backend`), used
/// to decide when the static codex command catalog is the right fallback source.
const CODEX_BACKEND: &str = "codex";

pub struct TeamConversationAdapters {
    conversation_service: ConversationService,
    conversation_repo: Arc<dyn IConversationRepository>,
    agent_metadata_repo: Arc<dyn IAgentMetadataRepository>,
    task_manager: Arc<dyn IWorkerTaskManager>,
    assistant_rules_listener: Arc<crate::assistant_rules_listener::AssistantRulesListener>,
}

impl TeamConversationAdapters {
    pub fn new(
        conversation_service: ConversationService,
        conversation_repo: Arc<dyn IConversationRepository>,
        agent_metadata_repo: Arc<dyn IAgentMetadataRepository>,
        task_manager: Arc<dyn IWorkerTaskManager>,
        assistant_rules_listener: Arc<crate::assistant_rules_listener::AssistantRulesListener>,
    ) -> Self {
        Self {
            conversation_service,
            conversation_repo,
            agent_metadata_repo,
            task_manager,
            assistant_rules_listener,
        }
    }

    async fn owner_user_id(&self, conversation_id: &str) -> Result<Option<String>, TeamError> {
        Ok(self.conversation_repo.owner_user_id(conversation_id).await?)
    }

    async fn require_owner_user_id(&self, conversation_id: &str) -> Result<String, TeamError> {
        self.owner_user_id(conversation_id)
            .await?
            .ok_or_else(|| TeamError::InvalidRequest(format!("conversation {conversation_id} not found")))
    }

    /// Persisted-snapshot fallback (no assistant binding, or the assistant no
    /// longer resolves) reconciled with the team CUA rule: `aionui-cua` is
    /// appended when enabled and stripped when disabled/absent or when the
    /// conversation is an excluded IM channel row. The fingerprint stays `None`.
    async fn reconciled_persisted_mcp_snapshot(
        &self,
        user_id: &str,
        agent_type: &AgentType,
        extra: &serde_json::Value,
        exclude_cua: bool,
    ) -> Result<TeamMcpSnapshotResolution, TeamError> {
        let mut resolution = persisted_mcp_snapshot_resolution(extra);
        self.conversation_service
            .reconcile_team_cua_snapshot(user_id, agent_type, extra, exclude_cua, &mut resolution.snapshot)
            .await
            .map_err(map_conversation_update_error)?;
        Ok(resolution)
    }
}

#[async_trait]
impl AgentTurnExecutionPort for TeamConversationAdapters {
    async fn run_agent_turn(&self, request: AgentTurnRequest) -> Result<AgentTurnOutcome, AgentTurnExecutionError> {
        let team_started = request.on_started.clone();
        let team_run_id = request.team_run_id.clone();
        let slot_id = request.slot_id.clone();
        let role = request.role.clone();
        let on_started = team_started.map(|callback| {
            Arc::new(move |started: ConversationAgentTurnStarted| {
                let callback = callback.clone();
                let team_run_id = team_run_id.clone();
                let slot_id = slot_id.clone();
                let role = role.clone();
                Box::pin(async move {
                    callback(AgentTurnStarted {
                        team_run_id,
                        slot_id,
                        role,
                        conversation_id: started.conversation_id,
                        turn_id: started.turn_id,
                    })
                    .await;
                }) as std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
            })
                as Arc<
                    dyn Fn(
                            ConversationAgentTurnStarted,
                        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
                        + Send
                        + Sync,
                >
        });

        let conversation_id = request.conversation_id.clone();
        // BUG-044: a mailbox wake-up is not a user turn. Carry that fact into
        // the stream frames and `turn.completed` so the client does not raise a
        // desktop notification. The team page's own user message uses the same
        // origin by design (no split).
        let origin = match &request.source {
            AgentTurnSource::Mailbox { .. } => SendOrigin::TeamMailbox,
            AgentTurnSource::AutoContinue => SendOrigin::AutoContinue,
        };
        let outcome = loop {
            match self
                .conversation_service
                .run_agent_turn(ConversationAgentTurnRequest {
                    user_id: request.user_id.clone(),
                    conversation_id: conversation_id.clone(),
                    content: request.content.clone(),
                    files: request.files.clone(),
                    inject_skills: Vec::new(),
                    required_runtime_mode: None,
                    persist_user_message: false,
                    user_message_hidden: false,
                    on_started: on_started.clone(),
                    origin,
                })
                .await
            {
                Ok(outcome) => break outcome,
                Err(error) if is_retryable_conversation_busy(&error) => {
                    info!(
                        conversation_id = %conversation_id,
                        team_run_id = ?request.team_run_id,
                        slot_id = %request.slot_id,
                        "team conversation turn waiting for active conversation turn to release"
                    );
                    self.conversation_service
                        .runtime_state()
                        .wait_until_unclaimed(&conversation_id)
                        .await;
                    info!(
                        conversation_id = %conversation_id,
                        team_run_id = ?request.team_run_id,
                        slot_id = %request.slot_id,
                        "team conversation turn retrying after active conversation turn released"
                    );
                }
                Err(error) => return Err(map_conversation_turn_error(error)),
            }
        };

        Ok(AgentTurnOutcome {
            conversation_id: outcome.conversation_id,
            turn_id: outcome.turn_id,
            status: match outcome.status {
                ConversationAgentTurnStatus::Completed => AgentTurnStatus::Completed,
                ConversationAgentTurnStatus::Failed => AgentTurnStatus::Failed,
            },
            runtime: Some(outcome.runtime),
            saw_tool_or_side_effect: outcome.saw_tool_or_side_effect,
        })
    }

    /// BUG-046: fold a mailbox batch into the teammate conversation's running
    /// turn. v1 is teammate-only — the Lead's own conversation keeps the queued
    /// delivery because its turns interleave user work.
    async fn try_steer_turn(&self, request: &AgentTurnRequest) -> Result<SteerTurnOutcome, AgentTurnExecutionError> {
        if request.role != TeamRunTargetRole::Teammate {
            return Ok(SteerTurnOutcome::Unsupported);
        }
        let AgentTurnSource::Mailbox { unread_message_ids, .. } = &request.source else {
            return Ok(SteerTurnOutcome::Unsupported);
        };
        let client_msg_id = steer_client_msg_id(&request.conversation_id, unread_message_ids);
        let outcome = self
            .conversation_service
            .try_steer_team_turn(
                &request.conversation_id,
                request.content.clone(),
                request.files.clone(),
                client_msg_id,
            )
            .await
            .map_err(map_conversation_turn_error)?;
        Ok(match outcome {
            ConversationSteerOutcome::Steered { active_turn_id, ack } => SteerTurnOutcome::Steered {
                active_turn_id,
                ack: match ack {
                    SteerAckKind::Queued => SteerAck::Queued,
                },
            },
            ConversationSteerOutcome::NoActiveTurn => SteerTurnOutcome::NoActiveTurn,
            ConversationSteerOutcome::Unsupported => SteerTurnOutcome::Unsupported,
            ConversationSteerOutcome::RequiresAction => SteerTurnOutcome::RequiresAction,
            ConversationSteerOutcome::TurnEnded => SteerTurnOutcome::TurnEnded,
            ConversationSteerOutcome::Unconfirmed => SteerTurnOutcome::Unconfirmed,
        })
    }
}

/// BUG-046: deterministic correlation id for a steered mailbox batch.
///
/// Same conversation + same mailbox ids always produce the same id, so a retried
/// attempt, the CLI's `command_lifecycle` echo and the receipt waiter all agree.
/// FNV-1a is used deliberately: `std`'s `DefaultHasher` makes no cross-release
/// stability promise.
fn steer_client_msg_id(conversation_id: &str, mailbox_message_ids: &[String]) -> String {
    let mut ids: Vec<&str> = mailbox_message_ids.iter().map(String::as_str).collect();
    ids.sort_unstable();
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    fnv1a_feed(&mut hash, conversation_id.as_bytes());
    fnv1a_feed(&mut hash, &[0]);
    fnv1a_feed(&mut hash, ids.join("\n").as_bytes());
    format!("team-steer-{hash:016x}")
}

fn fnv1a_feed(hash: &mut u64, bytes: &[u8]) {
    for byte in bytes {
        *hash ^= u64::from(*byte);
        *hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
}

#[async_trait]
impl AgentTurnCancellationPort for TeamConversationAdapters {
    async fn cancel_agent_turn(
        &self,
        user_id: &str,
        conversation_id: &str,
        turn_id: &str,
    ) -> Result<(), AgentTurnExecutionError> {
        self.conversation_service
            .cancel(user_id, conversation_id, turn_id, &self.task_manager)
            .await
            .map(|_| ())
            .map_err(map_conversation_turn_error)
    }
}

#[async_trait]
impl NativeSlashCommandPort for TeamConversationAdapters {
    /// ELECTRON-3RN recognition predicate. Splits the leading command name with
    /// the SHARED grammar owner (`aionui_session::slash_command_name`, same
    /// function codex's `route_slash_command` uses) then tests membership against
    /// the backend's self-advertised catalog via a live→cached→static degradation
    /// chain. Never asserts anything about an external CLI's behaviour; a name the
    /// backend does not advertise (or an unresolvable catalog) falls back to the
    /// ordinary wrapped wake (zero regression).
    async fn recognize(&self, conversation_id: &str, content: &str) -> SlashCommandRecognition {
        let Some(name) = aionui_session::slash_command_name(content) else {
            return SlashCommandRecognition::NotCommand;
        };
        let name = name.to_owned();
        match self.resolve_slash_catalog(conversation_id).await {
            // A resolved-but-EMPTY catalog is an anomaly (e.g. a live backend
            // returned no commands): it silently disables every team command, so
            // surface it distinctly from a populated catalog that merely lacks
            // this name (NotInCatalog). The team layer logs it at `warn`.
            Some((catalog, _)) if catalog.is_empty() => SlashCommandRecognition::CatalogEmpty { name },
            Some((catalog, source)) => {
                if catalog.iter().any(|command| command == &name) {
                    SlashCommandRecognition::Recognized { command: name, source }
                } else {
                    SlashCommandRecognition::NotInCatalog { name }
                }
            }
            None => SlashCommandRecognition::CatalogUnavailable { name },
        }
    }
}

impl TeamConversationAdapters {
    /// Resolve the native slash-command NAME catalog for a conversation via the
    /// degradation chain (spec §8-1): (a) live backend session capabilities,
    /// (b) the persisted `agent_metadata.available_commands` snapshot, (c) the
    /// static codex builtin catalog. Returns `None` when none resolve (chain (d)).
    async fn resolve_slash_catalog(&self, conversation_id: &str) -> Option<(Vec<String>, SlashCatalogSource)> {
        // (a) live: a running backend session's current capabilities are the
        // freshest, authoritative source (even if the list happens to be empty).
        if let Some(task) = self.task_manager.get_task(conversation_id) {
            match task.get_slash_commands().await {
                Ok(items) => {
                    let names = items.into_iter().map(|item| item.command).collect();
                    return Some((names, SlashCatalogSource::Live));
                }
                // A live fetch fault is caught only here (composition layer); the
                // raw error exists nowhere else, so log it at `warn` before
                // falling through to cached/static. Only `conversation_id` is
                // available at this seam (no team_id/slot_id).
                Err(error) => warn!(
                    conversation_id = %conversation_id,
                    %error,
                    reason = "live_catalog_fetch_failed",
                    "live slash-command catalog fetch failed; falling through to cached/static"
                ),
            }
        }

        // (b)/(c) require the conversation's agent_metadata row.
        let row = self.resolve_agent_metadata(conversation_id).await;

        // (b) cached: a persisted discovery snapshot.
        if let Some(row) = &row
            && let Some(raw) = row.available_commands.as_deref()
        {
            match parse_available_command_names(raw) {
                // Non-empty snapshot → use it.
                Some(names) if !names.is_empty() => return Some((names, SlashCatalogSource::Cached)),
                // Genuinely empty snapshot (`[]`) → fall through quietly; an empty
                // array is a legitimate "discovered, no commands" state, not a fault.
                Some(_) => {}
                // Malformed / unexpected-shape snapshot → safely handled bad data;
                // log at `warn` (§14) before falling through.
                None => warn!(
                    conversation_id = %conversation_id,
                    reason = "available_commands_malformed",
                    "persisted available_commands snapshot is malformed; falling through to static/none"
                ),
            }
        }

        // (c) static: codex has a builtin catalog even before any discovery.
        if let Some(row) = &row
            && row.backend.as_deref() == Some(CODEX_BACKEND)
        {
            let names = aionui_session::codex_capabilities()
                .slash_commands
                .into_iter()
                .map(|command| command.name)
                .collect();
            return Some((names, SlashCatalogSource::Static));
        }

        // (d) nothing resolvable → caller falls back to the wrapped wake.
        None
    }

    /// Best-effort resolution of a conversation's `agent_metadata` row, reusing
    /// the same identity sources the conversation layer uses: the persisted
    /// assistant snapshot's `agent_id`, then `extra.agent_id`, then the builtin
    /// row for `extra.backend`. Any failure yields `None` (→ catalog unavailable).
    async fn resolve_agent_metadata(&self, conversation_id: &str) -> Option<AgentMetadataRow> {
        // User-scoped repo reads need the conversation's owner; best-effort like
        // the rest of this path — an unresolvable owner yields `None`.
        let user_id = match self.owner_user_id(conversation_id).await {
            Ok(Some(user_id)) => user_id,
            Ok(None) => return None,
            Err(error) => {
                debug!(
                    conversation_id = %conversation_id, %error,
                    reason = "owner_lookup_failed",
                    "conversation owner lookup failed while resolving agent_metadata"
                );
                return None;
            }
        };
        // A genuine repo `Err` (not `Ok(None)` — "not found" is the normal case
        // for many conversations and must stay silent) is logged at `debug`: it is
        // a development-detail fault on a best-effort path, not a production signal.
        match self
            .conversation_repo
            .get_assistant_snapshot(&user_id, conversation_id)
            .await
        {
            Ok(Some(snapshot)) => {
                let agent_id = snapshot.agent_id.trim();
                if !agent_id.is_empty() {
                    match self.agent_metadata_repo.get(agent_id).await {
                        Ok(Some(row)) => return Some(row),
                        Ok(None) => {}
                        Err(error) => debug!(
                            conversation_id = %conversation_id, %error,
                            reason = "agent_metadata_lookup_failed",
                            "agent_metadata lookup by assistant agent_id failed"
                        ),
                    }
                }
            }
            Ok(None) => {}
            Err(error) => debug!(
                conversation_id = %conversation_id, %error,
                reason = "assistant_snapshot_lookup_failed",
                "assistant snapshot lookup failed while resolving agent_metadata"
            ),
        }

        let row = match self.conversation_repo.get(&user_id, conversation_id).await {
            Ok(Some(row)) => row,
            Ok(None) => return None,
            Err(error) => {
                debug!(
                    conversation_id = %conversation_id, %error,
                    reason = "conversation_lookup_failed",
                    "conversation lookup failed while resolving agent_metadata"
                );
                return None;
            }
        };
        let extra: serde_json::Value = serde_json::from_str(&row.extra).unwrap_or(serde_json::Value::Null);

        if let Some(agent_id) = extra
            .get("agent_id")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            match self.agent_metadata_repo.get(agent_id).await {
                Ok(Some(row)) => return Some(row),
                Ok(None) => {}
                Err(error) => debug!(
                    conversation_id = %conversation_id, %error,
                    reason = "agent_metadata_lookup_failed",
                    "agent_metadata lookup by extra.agent_id failed"
                ),
            }
        }

        if let Some(backend) = extra
            .get("backend")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            match self.agent_metadata_repo.find_builtin_by_backend(backend).await {
                Ok(Some(row)) => return Some(row),
                Ok(None) => {}
                Err(error) => debug!(
                    conversation_id = %conversation_id, %error,
                    reason = "agent_metadata_builtin_lookup_failed",
                    "builtin agent_metadata lookup by backend failed"
                ),
            }
        }

        None
    }
}

/// Extract the command NAMEs from a persisted `available_commands` snapshot
/// (a JSON array of `{ "name", "description" }` objects).
///
/// - `Some(names)` — the snapshot parsed as a JSON array (`names` may be empty
///   for `[]`, a legitimate "discovered, no commands" state).
/// - `None` — the snapshot is not valid JSON, or is valid JSON of an unexpected
///   shape (not an array). The caller treats this as malformed data, logs a
///   `warn`, and falls through to the next catalog source.
fn parse_available_command_names(raw: &str) -> Option<Vec<String>> {
    let value = serde_json::from_str::<serde_json::Value>(raw).ok()?;
    let entries = value.as_array()?;
    Some(
        entries
            .iter()
            .filter_map(|entry| entry.get("name").and_then(serde_json::Value::as_str).map(str::to_owned))
            .collect(),
    )
}

/// Read back the MCP snapshot already persisted in a conversation's `extra`.
///
/// Used when no assistant binding can be resolved (the member carries no
/// assistant, or its assistant no longer exists). The fingerprint is `None`:
/// there is no assistant binding to compare against, so callers must not treat
/// the result as an up-to-date binding — only as "keep what is already there".
fn persisted_mcp_snapshot_resolution(extra: &serde_json::Value) -> TeamMcpSnapshotResolution {
    fn field<T: serde::de::DeserializeOwned + Default>(extra: &serde_json::Value, key: &str) -> T {
        extra
            .get(key)
            .cloned()
            .and_then(|value| serde_json::from_value(value).ok())
            .unwrap_or_default()
    }
    TeamMcpSnapshotResolution {
        snapshot: McpRuntimeSnapshot {
            mcp_server_ids: field(extra, "mcp_server_ids"),
            session_mcp_servers: field(extra, "session_mcp_servers"),
            mcp_servers: field(extra, "mcp_servers"),
            mcp_statuses: field(extra, "mcp_statuses"),
        },
        fingerprint: None,
    }
}

#[async_trait]
impl TeamProjectionMessageStore for TeamConversationAdapters {
    fn mint_message_id(&self) -> String {
        ConversationService::mint_msg_id()
    }

    async fn find_projected_message(
        &self,
        conversation_id: &str,
        msg_id: &str,
        msg_type: &str,
    ) -> Result<Option<MessageRow>, TeamError> {
        Ok(self
            .conversation_repo
            .get_message_by_msg_id(
                &self.require_owner_user_id(conversation_id).await?,
                conversation_id,
                msg_id,
                msg_type,
            )
            .await?)
    }

    async fn insert_projected_message(&self, row: &MessageRow) -> Result<(), TeamError> {
        self.conversation_service
            .insert_raw_message(&self.require_owner_user_id(&row.conversation_id).await?, row)
            .await
            .map_err(map_conversation_update_error)
    }
}

#[async_trait]
impl TeamConversationProvisioningPort for TeamConversationAdapters {
    async fn list_team_skill_catalog(&self, user_id: &str) -> Result<Vec<TeamSkillCatalogEntry>, TeamError> {
        Ok(self
            .conversation_service
            .list_team_skill_catalog(user_id)
            .await
            .into_iter()
            .map(|item| TeamSkillCatalogEntry {
                name: item.name,
                description: item.description,
                source: item.source,
                auto_inject: item.auto_inject,
            })
            .collect())
    }

    async fn normalize_team_skill_names(&self, user_id: &str, names: &[String]) -> Result<Vec<String>, TeamError> {
        self.conversation_service
            .normalize_team_skill_names(user_id, names)
            .await
            .map_err(map_team_skill_change_error)
    }

    async fn apply_team_skill_change(&self, input: TeamSkillChangeInput) -> Result<TeamSkillChangeOutput, TeamError> {
        let actor_kind = match input.actor_kind.as_str() {
            "lead" => TeamSkillActorKind::Lead,
            "user" => TeamSkillActorKind::User,
            "member_request" => TeamSkillActorKind::MemberRequest,
            other => {
                return Err(TeamError::InvalidRequest(format!(
                    "unsupported team skill actor kind: {other}"
                )));
            }
        };
        let outcome = self
            .conversation_service
            .apply_team_skill_change(TeamSkillChangeRequest {
                user_id: input.user_id,
                conversation_id: input.conversation_id,
                add: input.add,
                remove: input.remove,
                actor_kind,
                actor_slot_id: input.actor_slot_id,
                request_id: input.request_id,
                source: input.source,
            })
            .await
            .map_err(map_team_skill_change_error)?;
        Ok(TeamSkillChangeOutput {
            skills: outcome.skills,
            assigned_skills: outcome.assigned_skills,
            added: outcome.added,
            already_present: outcome.already_present,
            removed: outcome.removed,
            changed: outcome.changed,
        })
    }

    async fn conversation_team_skills(
        &self,
        user_id: &str,
        conversation_id: &str,
    ) -> Result<Option<TeamConversationSkills>, TeamError> {
        match self
            .conversation_service
            .conversation_team_skill_snapshot(user_id, conversation_id)
            .await
        {
            Ok(Some(snapshot)) => Ok(Some(TeamConversationSkills {
                skills: snapshot.skills,
                assigned_skills: snapshot.assigned_skills,
            })),
            Ok(None) => Ok(None),
            Err(ConversationError::NotFound { .. }) => Ok(None),
            Err(error) => Err(map_conversation_update_error(error)),
        }
    }

    async fn create_team_conversation(
        &self,
        request: TeamConversationCreateRequest,
    ) -> Result<TeamConversationCreateResult, TeamError> {
        let response = self
            .conversation_service
            .create(
                &request.user_id,
                CreateConversationRequest {
                    r#type: request.agent_type,
                    name: Some(request.name),
                    model: request.top_level_model,
                    assistant: request.assistant_id.map(|assistant_id| AssistantConversationRequest {
                        id: assistant_id,
                        locale: None,
                        conversation_overrides: None,
                    }),
                    source: None,
                    channel_chat_id: None,
                    extra: request.extra,
                    project_id: None,
                },
            )
            .await
            .map_err(map_conversation_create_error)?;
        let workspace = response
            .extra
            .get("workspace")
            .and_then(serde_json::Value::as_str)
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| TeamError::InvalidRequest("created team conversation did not resolve a workspace".into()))?
            .to_owned();
        Ok(TeamConversationCreateResult {
            conversation_id: response.id,
            workspace,
        })
    }

    async fn conversation_workspace(&self, conversation_id: &str) -> Result<Option<String>, TeamError> {
        let Some(user_id) = self.owner_user_id(conversation_id).await? else {
            return Ok(None);
        };
        let Some(row) = self.conversation_repo.get(&user_id, conversation_id).await? else {
            return Ok(None);
        };
        let extra: serde_json::Value = serde_json::from_str(&row.extra).unwrap_or(serde_json::Value::Null);
        Ok(extra
            .get("workspace")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned))
    }

    async fn conversation_assistant_id(&self, conversation_id: &str) -> Result<Option<String>, TeamError> {
        let Some(user_id) = self.owner_user_id(conversation_id).await? else {
            return Ok(None);
        };
        if let Some(snapshot) = self
            .conversation_repo
            .get_assistant_snapshot(&user_id, conversation_id)
            .await?
        {
            let assistant_id = snapshot.assistant_id.trim();
            if !assistant_id.is_empty() {
                return Ok(Some(assistant_id.to_owned()));
            }
        }

        let Some(row) = self.conversation_repo.get(&user_id, conversation_id).await? else {
            return Ok(None);
        };

        let extra: serde_json::Value = serde_json::from_str(&row.extra).unwrap_or(serde_json::Value::Null);
        Ok(extra
            .get("assistant_id")
            .or_else(|| extra.get("preset_assistant_id"))
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned))
    }

    async fn conversation_agent_id(&self, conversation_id: &str) -> Result<Option<String>, TeamError> {
        let Some(user_id) = self.owner_user_id(conversation_id).await? else {
            return Ok(None);
        };
        let Some(row) = self.conversation_repo.get(&user_id, conversation_id).await? else {
            return Ok(None);
        };
        let extra: serde_json::Value = serde_json::from_str(&row.extra).unwrap_or(serde_json::Value::Null);
        if let Some(agent_id) = extra
            .get("agent_id")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            return Ok(Some(agent_id.to_owned()));
        }

        // Older rows may only carry the agent id in the assistant snapshot.
        if let Some(snapshot) = self
            .conversation_repo
            .get_assistant_snapshot(&user_id, conversation_id)
            .await?
        {
            let agent_id = snapshot.agent_id.trim();
            if !agent_id.is_empty() {
                return Ok(Some(agent_id.to_owned()));
            }
        }
        Ok(None)
    }

    async fn create_team_temp_workspace(&self, user_id: &str, team_id: &str) -> Result<String, TeamError> {
        self.conversation_service
            .create_team_temp_workspace(user_id, team_id)
            .map_err(map_conversation_update_error)
    }

    async fn resolve_assistant_mcp_selection(
        &self,
        user_id: &str,
        assistant_id: &str,
    ) -> Result<Option<TeamMcpSelection>, TeamError> {
        self.conversation_service
            .resolve_assistant_mcp_selection(user_id, assistant_id)
            .await
            .map_err(map_conversation_update_error)
    }

    async fn resolve_conversation_mcp_snapshot(
        &self,
        user_id: &str,
        conversation_id: &str,
        assistant_id: Option<&str>,
    ) -> Result<TeamMcpSnapshotResolution, TeamError> {
        let Some(row) = self.conversation_repo.get(user_id, conversation_id).await? else {
            return Err(TeamError::InvalidRequest(format!(
                "conversation {conversation_id} not found"
            )));
        };
        let agent_type: AgentType =
            serde_json::from_value(serde_json::Value::String(row.r#type.clone())).map_err(|e| {
                TeamError::InvalidRequest(format!(
                    "conversation {conversation_id} has unparseable type {}: {e}",
                    row.r#type
                ))
            })?;
        let extra: serde_json::Value = serde_json::from_str(&row.extra).unwrap_or(serde_json::Value::Null);
        // P5-1325: IM channel conversations (source or channel_chat_id) never
        // mount aionui-cua, including team conversations.
        let exclude_cua = is_channel_conversation(row.source.as_deref(), row.channel_chat_id.as_deref());
        let Some(assistant_id) = assistant_id else {
            return self
                .reconciled_persisted_mcp_snapshot(user_id, &agent_type, &extra, exclude_cua)
                .await;
        };
        // An assistant that no longer resolves (deleted, or soft-deleted while a
        // team still references it) must NOT fail the attach: the member would
        // become permanently unstartable. Fall back to the snapshot already
        // persisted on the conversation, exactly like the no-assistant path.
        let Some(resolved) = self
            .conversation_service
            .resolve_assistant_mcp_snapshot(user_id, assistant_id, &agent_type, &extra, exclude_cua)
            .await
            .map_err(map_conversation_update_error)?
        else {
            warn!(
                user_id,
                conversation_id, assistant_id, "assistant MCP binding unavailable; reusing persisted MCP snapshot"
            );
            return self
                .reconciled_persisted_mcp_snapshot(user_id, &agent_type, &extra, exclude_cua)
                .await;
        };
        Ok(TeamMcpSnapshotResolution {
            snapshot: resolved.0,
            fingerprint: Some(resolved.1),
        })
    }

    async fn patch_runtime_config(&self, conversation_id: &str, patch: serde_json::Value) -> Result<(), TeamError> {
        self.conversation_service
            .update_extra(
                &self.require_owner_user_id(conversation_id).await?,
                conversation_id,
                patch,
            )
            .await
            .map_err(map_conversation_update_error)
    }
    async fn apply_member_rules(
        &self,
        user_id: &str,
        conversation_id: &str,
        member_rules: Option<&str>,
    ) -> Result<(), TeamError> {
        self.assistant_rules_listener
            .apply_member_rules(user_id, conversation_id, member_rules)
            .await
            .map_err(TeamError::Internal)
    }

    async fn persist_confirmed_model(&self, conversation_id: &str, model: &str) -> Result<(), TeamError> {
        let user_id = self.require_owner_user_id(conversation_id).await?;
        self.conversation_service
            .persist_confirmed_model(&user_id, conversation_id, model)
            .await
            .map_err(map_conversation_update_error)
    }

    async fn conversation_model_facts(&self, conversation_id: &str) -> Result<TeamConversationModelFacts, TeamError> {
        let user_id = self.require_owner_user_id(conversation_id).await?;
        let row = self
            .conversation_repo
            .get(&user_id, conversation_id)
            .await?
            .ok_or_else(|| TeamError::AgentNotFound(conversation_id.to_owned()))?;
        let extra: serde_json::Value = serde_json::from_str(&row.extra).unwrap_or(serde_json::Value::Null);
        let runtime_seed_model_id = extra
            .get("current_model_id")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned);
        let confirmed_model_id = self
            .conversation_service
            .confirmed_model_id(&user_id, conversation_id)
            .await
            .map_err(map_conversation_update_error)?;
        Ok(TeamConversationModelFacts {
            confirmed_model_id,
            runtime_seed_model_id,
        })
    }

    async fn save_acp_runtime_mode(&self, conversation_id: &str, mode: &str) -> Result<(), TeamError> {
        let user_id = self.require_owner_user_id(conversation_id).await?;
        self.conversation_service
            .save_acp_runtime_mode(&user_id, conversation_id, mode)
            .await
            .map_err(map_conversation_update_error)
    }

    async fn get_config_options(&self, conversation_id: &str) -> Result<GetConfigOptionsResponse, TeamError> {
        let user_id = self.require_owner_user_id(conversation_id).await?;
        self.conversation_service
            .get_config_options(&user_id, conversation_id)
            .await
            .map_err(map_conversation_update_error)
    }

    async fn set_config_option(
        &self,
        conversation_id: &str,
        option_id: &str,
        request: SetConfigOptionRequest,
    ) -> Result<SetConfigOptionResponse, TeamError> {
        let user_id = self.require_owner_user_id(conversation_id).await?;
        self.conversation_service
            .set_config_option(&user_id, conversation_id, option_id, request)
            .await
            .map_err(|error| map_conversation_config_set_error(error, conversation_id))
    }

    async fn supports_context_reset(&self, user_id: &str, conversation_id: &str) -> Result<bool, TeamError> {
        self.conversation_service
            .supports_acp_context_reset(user_id, conversation_id)
            .await
            .map_err(map_conversation_update_error)
    }

    async fn clear_context_anchor(&self, user_id: &str, conversation_id: &str) -> Result<bool, TeamError> {
        self.conversation_service
            .clear_acp_context_anchor(user_id, conversation_id)
            .await
            .map_err(map_conversation_update_error)
    }

    async fn warmup_agent_process(
        &self,
        user_id: &str,
        conversation_id: &str,
        task_manager: &Arc<dyn IWorkerTaskManager>,
    ) -> Result<(), TeamError> {
        self.conversation_service
            .warmup(user_id, conversation_id, task_manager)
            .await
            .map_err(map_conversation_update_error)
    }

    async fn delete_team_conversation(&self, user_id: &str, conversation_id: &str) -> Result<(), TeamError> {
        self.conversation_service
            .delete(user_id, conversation_id)
            .await
            .map_err(map_conversation_update_error)
    }

    async fn lookup_team_binding_by_conversation(
        &self,
        conversation_id: &str,
    ) -> Result<Option<TeamConversationBindingLookup>, TeamError> {
        let Some(user_id) = self.owner_user_id(conversation_id).await? else {
            return Ok(None);
        };
        let Some(row) = self.conversation_repo.get(&user_id, conversation_id).await? else {
            return Ok(None);
        };
        let extra: serde_json::Value = serde_json::from_str(&row.extra).unwrap_or(serde_json::Value::Null);
        Ok(Some(TeamConversationBindingLookup {
            conversation_id: row.id,
            user_id: row.user_id,
            team_id: extra
                .get("teamId")
                .and_then(serde_json::Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            slot_id: extra
                .get("slot_id")
                .and_then(serde_json::Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            role: extra
                .get("role")
                .and_then(serde_json::Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
        }))
    }
}

#[async_trait]
impl TeamConversationLookupPort for TeamConversationAdapters {
    async fn lookup_team_binding_by_conversation(
        &self,
        conversation_id: &str,
    ) -> Result<Option<TeamConversationBindingLookup>, TeamError> {
        <Self as TeamConversationProvisioningPort>::lookup_team_binding_by_conversation(self, conversation_id).await
    }
}

fn is_retryable_conversation_busy(error: &ConversationError) -> bool {
    matches!(error, ConversationError::Busy { reason } if reason.contains("already running"))
}

fn map_conversation_create_error(error: ConversationError) -> TeamError {
    match error {
        ConversationError::WorkspacePathUnavailable { path } => TeamError::WorkspacePathUnavailable(path),
        ConversationError::WorkspacePathRuntimeUnavailable { path } => TeamError::WorkspacePathRuntimeUnavailable(path),
        other => TeamError::InvalidRequest(format!("failed to create conversation: {other}")),
    }
}

fn map_team_skill_change_error(error: TeamSkillChangeError) -> TeamError {
    match error {
        TeamSkillChangeError::ConversationNotFound { conversation_id } => {
            TeamError::SkillUnsupported(format!("conversation {conversation_id} not found"))
        }
        TeamSkillChangeError::UnknownSkills { unknown, available } => TeamError::SkillUnknown { unknown, available },
        TeamSkillChangeError::NotRemovable { skills } => TeamError::SkillNotRemovable { skills },
        TeamSkillChangeError::InvalidRequest(reason) => TeamError::InvalidRequest(reason),
        TeamSkillChangeError::Internal(reason) => TeamError::Internal(reason),
    }
}

fn map_conversation_update_error(error: ConversationError) -> TeamError {
    match error {
        ConversationError::WorkspacePathUnavailable { path } => TeamError::WorkspacePathUnavailable(path),
        ConversationError::WorkspacePathRuntimeUnavailable { path } => TeamError::WorkspacePathRuntimeUnavailable(path),
        ConversationError::Forbidden { reason } => TeamError::Forbidden(reason),
        ConversationError::ActiveAgentNotFound { conversation_id } => TeamError::RuntimeNotReady { conversation_id },
        ConversationError::NotFound { id } => TeamError::InvalidRequest(format!("conversation not found: {id}")),
        ConversationError::NotFoundReason { reason } => TeamError::InvalidRequest(reason),
        other => TeamError::InvalidRequest(other.to_string()),
    }
}

/// BUG-074 F1: the conversation layer evicts the ACP task when
/// `set_config_option` fails with `NotConnected` and returns the raw ACP error.
/// Map that evict-class failure to `RuntimeNotReady` so the team config path
/// runs its TOCTOU repair recheck in the same request instead of surfacing a
/// generic invalid-request error.
fn map_conversation_config_set_error(error: ConversationError, conversation_id: &str) -> TeamError {
    match error {
        ConversationError::Acp(AcpError::NotConnected) => TeamError::RuntimeNotReady {
            conversation_id: conversation_id.to_owned(),
        },
        other => map_conversation_update_error(other),
    }
}

fn map_conversation_turn_error(error: ConversationError) -> AgentTurnExecutionError {
    match error {
        ConversationError::Busy { reason } => AgentTurnExecutionError::Skipped { reason },
        other => AgentTurnExecutionError::Failed {
            reason: other.to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_available_command_names_extracts_names() {
        // The persisted snapshot shape written by the registry:
        // a JSON array of `{ "name", "description" }` objects.
        let raw = r#"[{"name":"compact","description":"summarize"},{"name":"init","description":"agents.md"}]"#;
        assert_eq!(
            parse_available_command_names(raw),
            Some(vec!["compact".to_owned(), "init".to_owned()])
        );
        // Empty array → parsed, empty list (a legitimate "no commands" snapshot;
        // caller falls through QUIETLY, no warn).
        assert_eq!(parse_available_command_names("[]"), Some(Vec::<String>::new()));
        // Malformed JSON, or valid JSON of an unexpected (non-array) shape → `None`
        // (caller logs a `warn` and falls through to the next catalog source).
        assert_eq!(parse_available_command_names("not json"), None);
        assert_eq!(parse_available_command_names("{}"), None);
    }

    #[test]
    fn persisted_snapshot_fallback_preserves_every_stored_mcp_field() {
        // The fallback used when an assistant binding cannot be resolved: it must
        // hand back exactly what the conversation already carries, so a member
        // whose assistant was deleted keeps its working MCP set instead of being
        // downgraded to "no MCP".
        let extra = serde_json::json!({
            "mcp_server_ids": ["mcp-a", "mcp-b"],
            "session_mcp_servers": [{
                "id": "mcp-builtin",
                "name": "chrome-devtools",
                "transport": { "type": "stdio", "command": "node", "args": [], "env": {} }
            }],
            "mcp_servers": ["mcp-a", "chrome-devtools"],
            "mcp_statuses": [{ "id": "mcp-c", "name": "broken", "status": "failed", "reason": "boom" }],
        });

        let resolution = persisted_mcp_snapshot_resolution(&extra);

        assert_eq!(resolution.snapshot.mcp_server_ids, vec!["mcp-a", "mcp-b"]);
        assert_eq!(resolution.snapshot.session_mcp_servers.len(), 1);
        assert_eq!(resolution.snapshot.session_mcp_servers[0].name, "chrome-devtools");
        assert_eq!(resolution.snapshot.mcp_servers, vec!["mcp-a", "chrome-devtools"]);
        assert_eq!(resolution.snapshot.mcp_statuses.len(), 1);
        // No assistant binding was resolved, so there is no fingerprint to
        // compare against — callers must not record one.
        assert_eq!(resolution.fingerprint, None);
    }

    #[test]
    fn persisted_snapshot_fallback_tolerates_absent_and_malformed_fields() {
        let resolution = persisted_mcp_snapshot_resolution(&serde_json::json!({ "mcp_server_ids": "not-a-list" }));

        assert!(resolution.snapshot.mcp_server_ids.is_empty());
        assert!(resolution.snapshot.session_mcp_servers.is_empty());
        assert!(resolution.snapshot.mcp_servers.is_empty());
        assert!(resolution.snapshot.mcp_statuses.is_empty());
        assert_eq!(resolution.fingerprint, None);
    }

    #[test]
    fn active_agent_missing_maps_to_team_runtime_not_ready() {
        let err = map_conversation_update_error(ConversationError::ActiveAgentNotFound {
            conversation_id: "conv-1".into(),
        });

        assert!(matches!(
            err,
            TeamError::RuntimeNotReady {
                conversation_id: ref id
            } if id == "conv-1"
        ));
    }

    #[test]
    fn acp_not_connected_config_set_maps_to_team_runtime_not_ready() {
        let err = map_conversation_config_set_error(ConversationError::Acp(AcpError::NotConnected), "conv-1");

        assert!(matches!(
            err,
            TeamError::RuntimeNotReady {
                conversation_id: ref id
            } if id == "conv-1"
        ));
    }

    #[test]
    fn other_config_set_errors_keep_the_generic_update_mapping() {
        let err = map_conversation_config_set_error(
            ConversationError::BadRequest {
                reason: "value must not be empty".into(),
            },
            "conv-1",
        );

        assert!(matches!(err, TeamError::InvalidRequest(_)));
    }

    /// BUG-046: the steer correlation id must be stable across retries and
    /// independent of mailbox-id order, or a retried batch would look like a
    /// different message to the CLI echo and the receipt waiter.
    #[test]
    fn steer_client_msg_id_is_stable_and_order_independent() {
        let a = steer_client_msg_id("conv-1", &["m1".to_owned(), "m2".to_owned()]);
        let b = steer_client_msg_id("conv-1", &["m2".to_owned(), "m1".to_owned()]);
        let c = steer_client_msg_id("conv-2", &["m1".to_owned(), "m2".to_owned()]);
        assert_eq!(a, b);
        assert_ne!(a, c);
        assert!(a.starts_with("team-steer-"), "got {a}");
        assert_eq!(a.len(), "team-steer-".len() + 16);
    }

    /// BUG-071: every Busy reason (not just "already running") must map to
    /// Skipped so the event loop routes it through the Busy retry/backoff path
    /// instead of treating it as a failed turn that burns the delivery budget.
    #[test]
    fn map_conversation_turn_error_maps_all_busy_reasons_to_skipped() {
        for reason in [
            "conversation c1 is already running",
            "conversation runtime is shutting down",
            "conversation c2 is being deleted",
        ] {
            let mapped = map_conversation_turn_error(ConversationError::Busy {
                reason: reason.to_owned(),
            });
            match mapped {
                AgentTurnExecutionError::Skipped { reason: mapped_reason } => {
                    assert_eq!(mapped_reason, reason);
                }
                other => panic!("Busy must map to Skipped, got {other:?}"),
            }
        }
        let failed = map_conversation_turn_error(ConversationError::NotFound { id: "c1".into() });
        assert!(
            matches!(failed, AgentTurnExecutionError::Failed { .. }),
            "non-Busy errors must remain Failed: {failed:?}"
        );
    }
}
