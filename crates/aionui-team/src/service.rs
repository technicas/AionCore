mod autonomy;
mod describe_support;
mod response_builder;
pub(crate) mod spawn_support;
mod team_skills;

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock, Weak};

use aionui_ai_agent::{ActiveLeaseRegistry, AgentError, AgentInstance, IWorkerTaskManager, IdleCleanupCoordinator};
use aionui_api_types::ChatFileRef;
use aionui_api_types::{
    AddAgentRequest, AssistantMcpBindingChanged, CreateTeamRequest, GetConfigOptionsResponse,
    InterruptTeamAgentRequest, SetConfigOptionRequest, SetConfigOptionResponse, TeamActivityCursor,
    TeamActivityPageResponse, TeamAgentResponse, TeamAgentRuntimeStatus, TeamContextResetAvailability,
    TeamContextResetResponse, TeamContextResetRuntimeStatus, TeamContextResetStatus, TeamInterruptAgentResponse,
    TeamMailboxMessageResponse, TeamResponse, TeamRunAckResponse, TeamRunStateResponse, TeamSessionBinding,
    TeamSessionPhase, TeamSessionStatus, TeamSessionStatusPayload, TeamTaskResponse, TeamToolCall,
    TeamToolContextResponse, TeamToolErrorCode, TeamToolErrorPayload, TeamToolTransport, WebSocketMessage,
};
use aionui_common::{AgentKillReason, ConversationStatus, TimestampMs, generate_id, now_ms};
use aionui_db::models::TeamRow;
use aionui_db::{
    ActivityCursor, IAgentMetadataRepository, IAssistantDefinitionRepository, IAssistantOverlayRepository,
    IClientPreferenceRepository, IProviderRepository, ITeamAutonomyRepository, ITeamRepository,
    ITeamSkillRequestRepository, IUserOrderStore, OrderItemRef, OrderItemType, PageDirection, UpdateTeamParams,
};
use aionui_project::{ProjectService, canonical};
use aionui_realtime::EventBroadcaster;
use dashmap::DashMap;
use tracing::{debug, info, warn};

use crate::activity_mapping::{
    mailbox_row_to_response, message_row_to_activity_item, sort_activity_items, task_row_to_activity_item,
    task_to_response,
};
use crate::error::TeamError;
use crate::event_loop::{AgentLoopContext, EventLoopRegistrationError};
use crate::events::{
    TEAM_CREATED_EVENT, TEAM_REMOVED_EVENT, TEAM_RENAMED_EVENT, TEAM_SESSION_STATUS_CHANGED_EVENT, TeamEventEmitter,
};
use crate::member_runtime::{
    AttachLease, AttachOutcome, AttachWaiter, BeginRemove, MemberRuntimeFailure, MemberRuntimeSnapshot, ReserveAttach,
};
use crate::message_projection::TeamProjectionMessageStore;
use crate::ports::{
    AgentTurnCancellationPort, AgentTurnExecutionPort, NativeSlashCommandPort, NoopNativeSlashCommandPort,
    TeamAssistantCatalogPort, TeamToolCapabilityPort, UnknownTeamToolCapabilityPort,
};
use crate::prompt_dump::TeamPromptDumpConfig;
use crate::provisioning::{TeamAgentProvisioner, TeamConversationProvisioningPort};
use crate::runtime_tools::{
    ResolvedTeamToolContext, agent_for_conversation, error_payload, execute_with_scheduler, role_to_tool_role,
};
use crate::session::{
    AgentMessageQueueResult, TeamSession, attach_member_runtime, attach_member_runtime_after_kill,
    attach_member_runtime_restart, spawn_attach_agent_process_bg,
};
use crate::team_run::TeamRunManager;
use crate::types::{Team, TeamAgent, TeamTask, TeammateRole};
use crate::work_coordinator::{
    McpRefreshDisposition, ObserveMessagesResult, RuntimeConstraint, RuntimeRestartRejection,
};
use crate::work_source::WorkSource;

/// BUG-193: default display-status reconcile tick.
const STATUS_RECONCILE_DEFAULT_MS: u64 = 500;

/// P5-1152: default minimum spacing between auto-continue schedules (B).
/// Aligns with the 30s autonomy watchdog tick; tests inject 0 to disable pacing.
pub(crate) const AUTONOMY_MIN_CONTINUE_INTERVAL_DEFAULT_MS: u64 = 30_000;
use crate::workspace::validate_create_workspace_path;

/// Default number of activity items returned when the client omits `limit`.
pub const DEFAULT_ACTIVITY_LIMIT: i64 = 500;
/// Hard upper bound for the activity `limit` query parameter.
pub const MAX_ACTIVITY_LIMIT: i64 = 1000;
/// Upper bound on how many task ids one dependency-resolution request may
/// look up, to bound query size regardless of client input.
pub const MAX_TASK_ID_LOOKUP: usize = 200;

/// Which item kinds the unified activity feed returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivityKind {
    /// Merged messages and tasks.
    All,
    /// Messages only.
    Message,
    /// Tasks only.
    Task,
}

pub(crate) fn inherit_team_workspace(extra: &mut serde_json::Value, workspace: &str) {
    if !workspace.trim().is_empty() {
        extra["workspace"] = serde_json::Value::String(workspace.to_owned());
    }
}

/// Why a member's model selection is being persisted. Decides whether a runtime
/// that is mid-start may block the write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ModelPersistTrigger {
    /// A direct preference update from the model endpoint. Nothing has been
    /// applied yet, so a runtime that is mid-start is a legitimate reason to
    /// refuse — the caller can retry once it settles.
    ExplicitRequest,
    /// The member's runtime has already accepted the switch through the generic
    /// config-option path. Persistence must go through regardless of runtime
    /// state: refusing would leave the roster disagreeing with a live runtime.
    RuntimeConfirmed,
}

impl ModelPersistTrigger {
    fn as_str(self) -> &'static str {
        match self {
            Self::ExplicitRequest => "explicit_request",
            Self::RuntimeConfirmed => "runtime_confirmed",
        }
    }
}

struct SessionEntry {
    session: Arc<TeamSession>,
    slow_monitor_handle: tokio::task::JoinHandle<()>,
    autonomy_handle: Option<tokio::task::JoinHandle<()>>,
    /// BUG-193: periodic display-status reconcile for CLI-initiated turns and
    /// live background work.
    status_reconcile_handle: tokio::task::JoinHandle<()>,
}

/// Dropping an entry (explicit stop, failed startup, reconciliation removal)
/// must also abort the monitors — a detached `JoinHandle` would keep ticking.
impl Drop for SessionEntry {
    fn drop(&mut self) {
        self.slow_monitor_handle.abort();
        self.status_reconcile_handle.abort();
        if let Some(handle) = &self.autonomy_handle {
            handle.abort();
        }
    }
}

pub struct TeamIdleCleanupCoordinator {
    service: Arc<TeamSessionService>,
    active_leases: Arc<ActiveLeaseRegistry>,
}

impl TeamIdleCleanupCoordinator {
    pub fn new(service: Arc<TeamSessionService>, active_leases: Arc<ActiveLeaseRegistry>) -> Self {
        Self { service, active_leases }
    }
}

#[async_trait::async_trait]
impl IdleCleanupCoordinator for TeamIdleCleanupCoordinator {
    async fn cleanup_idle_conversations(
        &self,
        idle_conversation_ids: Vec<String>,
        idle_threshold_ms: TimestampMs,
    ) -> Vec<String> {
        self.service
            .cleanup_idle_team_runtime_tasks(idle_conversation_ids, &self.active_leases, idle_threshold_ms)
            .await
    }
}

struct MemberRuntimeReconcileWork {
    agent: TeamAgent,
    waiter: AttachWaiter,
    owner: Option<AttachLease>,
}

/// BUG-074: outcome of the config-options preflight consistency check for one
/// team member.
enum ConfigMemberRuntimePreflight {
    Ready,
    Repairing,
    RuntimeNotReady,
}

pub struct TeamSessionService {
    repo: Arc<dyn ITeamRepository>,
    agent_metadata_repo: Arc<dyn IAgentMetadataRepository>,
    assistant_catalog: Arc<dyn TeamAssistantCatalogPort>,
    assistant_definition_repo: Arc<dyn IAssistantDefinitionRepository>,
    assistant_overlay_repo: Arc<dyn IAssistantOverlayRepository>,
    provider_repo: Arc<dyn IProviderRepository>,
    conversation_port: Arc<dyn TeamConversationProvisioningPort>,
    projection_store: Arc<dyn TeamProjectionMessageStore>,
    broadcaster: Arc<dyn EventBroadcaster>,
    task_manager: Arc<dyn IWorkerTaskManager>,
    turn_port: Arc<dyn AgentTurnExecutionPort>,
    cancellation_port: Arc<dyn AgentTurnCancellationPort>,
    capability_port: Arc<dyn TeamToolCapabilityPort>,
    /// Native slash-command recognizer injected into each `TeamSession`
    /// (ELECTRON-3RN). No-op by default (see `NoopNativeSlashCommandPort`).
    slash_command_port: Arc<dyn NativeSlashCommandPort>,
    backend_binary_path: Arc<PathBuf>,
    prompt_dump: TeamPromptDumpConfig,
    sessions: Arc<DashMap<String, SessionEntry>>,
    /// Per-team mutex serializing membership mutations with session startup so
    /// callers cannot read-modify-write the `agents` JSON or rebuild a runtime
    /// session from a stale roster snapshot.
    add_agent_locks: Arc<DashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Per-team mutex serializing `ensure_session` so concurrent callers cannot
    /// race and start two sessions for the same team.
    ensure_session_locks: Arc<DashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Project-bind side branch (optional). `None` → team binding is a no-op,
    /// so team create/read behaves exactly as before.
    project_service: Arc<RwLock<Option<Arc<ProjectService>>>>,
    /// Sidebar ordering store (optional). Set → `remove_team` cascade-deletes the
    /// team's `user_order` rows (design §4.3, path 2). `None` → no-op, so team
    /// deletion behaves exactly as before.
    user_order: Arc<RwLock<Option<Arc<dyn IUserOrderStore>>>>,
    /// REQ-036 team skill request store (optional). `None` → request tools
    /// report the store as unavailable; production wires
    /// `SqliteTeamSkillRequestRepository` in `build_team_state`.
    skill_request_repo: Arc<RwLock<Option<Arc<dyn ITeamSkillRequestRepository>>>>,
    /// REQ-055 team autonomy state store (optional). `None` disables the
    /// watchdog and treats state as defaults.
    autonomy_repo: Arc<RwLock<Option<Arc<dyn ITeamAutonomyRepository>>>>,
    /// REQ-055 client preferences (budget settings + global enable switch).
    client_pref_repo: Arc<RwLock<Option<Arc<dyn IClientPreferenceRepository>>>>,
    /// REQ-055 watchdog tick interval in milliseconds (default 30s; tests shrink).
    autonomy_tick_interval_ms: Arc<AtomicU64>,
    /// P5-1152: minimum spacing between auto-continue schedules (default 30s;
    /// tests inject 0 to disable pacing and keep the suite fast).
    autonomy_min_continue_interval_ms: Arc<AtomicU64>,
    /// BUG-193: display-status reconcile tick in milliseconds (default 500ms).
    status_reconcile_tick_ms: Arc<AtomicU64>,
    /// Back-pointer used by [`TeamSession::spawn_agent`] to reach DB-facing
    /// orchestration without threading the service through every session method.
    /// Stored as `Weak` so the session map does not create a strong cycle with
    /// the service that owns it. Set once during [`TeamSessionService::new`]
    /// via [`Arc::new_cyclic`].
    self_ref: Weak<TeamSessionService>,
}

impl TeamSessionService {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        repo: Arc<dyn ITeamRepository>,
        agent_metadata_repo: Arc<dyn IAgentMetadataRepository>,
        assistant_catalog: Arc<dyn TeamAssistantCatalogPort>,
        assistant_definition_repo: Arc<dyn IAssistantDefinitionRepository>,
        assistant_overlay_repo: Arc<dyn IAssistantOverlayRepository>,
        provider_repo: Arc<dyn IProviderRepository>,
        conversation_port: Arc<dyn TeamConversationProvisioningPort>,
        projection_store: Arc<dyn TeamProjectionMessageStore>,
        broadcaster: Arc<dyn EventBroadcaster>,
        task_manager: Arc<dyn IWorkerTaskManager>,
        turn_port: Arc<dyn AgentTurnExecutionPort>,
        cancellation_port: Arc<dyn AgentTurnCancellationPort>,
        backend_binary_path: Arc<PathBuf>,
    ) -> Arc<Self> {
        Self::new_with_prompt_dump(
            repo,
            agent_metadata_repo,
            assistant_catalog,
            assistant_definition_repo,
            assistant_overlay_repo,
            provider_repo,
            conversation_port,
            projection_store,
            broadcaster,
            task_manager,
            turn_port,
            cancellation_port,
            Arc::new(NoopNativeSlashCommandPort),
            Arc::new(UnknownTeamToolCapabilityPort),
            backend_binary_path,
            TeamPromptDumpConfig::disabled(),
        )
    }

    /// Construct with an explicit backend-capability resolver while keeping
    /// the default no-op slash catalog and disabled prompt dump.
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_capability_port(
        repo: Arc<dyn ITeamRepository>,
        agent_metadata_repo: Arc<dyn IAgentMetadataRepository>,
        assistant_catalog: Arc<dyn TeamAssistantCatalogPort>,
        assistant_definition_repo: Arc<dyn IAssistantDefinitionRepository>,
        assistant_overlay_repo: Arc<dyn IAssistantOverlayRepository>,
        provider_repo: Arc<dyn IProviderRepository>,
        conversation_port: Arc<dyn TeamConversationProvisioningPort>,
        projection_store: Arc<dyn TeamProjectionMessageStore>,
        broadcaster: Arc<dyn EventBroadcaster>,
        task_manager: Arc<dyn IWorkerTaskManager>,
        turn_port: Arc<dyn AgentTurnExecutionPort>,
        cancellation_port: Arc<dyn AgentTurnCancellationPort>,
        capability_port: Arc<dyn TeamToolCapabilityPort>,
        backend_binary_path: Arc<PathBuf>,
    ) -> Arc<Self> {
        Self::new_with_prompt_dump(
            repo,
            agent_metadata_repo,
            assistant_catalog,
            assistant_definition_repo,
            assistant_overlay_repo,
            provider_repo,
            conversation_port,
            projection_store,
            broadcaster,
            task_manager,
            turn_port,
            cancellation_port,
            Arc::new(NoopNativeSlashCommandPort),
            capability_port,
            backend_binary_path,
            TeamPromptDumpConfig::disabled(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_prompt_dump(
        repo: Arc<dyn ITeamRepository>,
        agent_metadata_repo: Arc<dyn IAgentMetadataRepository>,
        assistant_catalog: Arc<dyn TeamAssistantCatalogPort>,
        assistant_definition_repo: Arc<dyn IAssistantDefinitionRepository>,
        assistant_overlay_repo: Arc<dyn IAssistantOverlayRepository>,
        provider_repo: Arc<dyn IProviderRepository>,
        conversation_port: Arc<dyn TeamConversationProvisioningPort>,
        projection_store: Arc<dyn TeamProjectionMessageStore>,
        broadcaster: Arc<dyn EventBroadcaster>,
        task_manager: Arc<dyn IWorkerTaskManager>,
        turn_port: Arc<dyn AgentTurnExecutionPort>,
        cancellation_port: Arc<dyn AgentTurnCancellationPort>,
        slash_command_port: Arc<dyn NativeSlashCommandPort>,
        capability_port: Arc<dyn TeamToolCapabilityPort>,
        backend_binary_path: Arc<PathBuf>,
        prompt_dump: TeamPromptDumpConfig,
    ) -> Arc<Self> {
        Arc::new_cyclic(|weak| Self {
            repo,
            agent_metadata_repo,
            assistant_catalog,
            assistant_definition_repo,
            assistant_overlay_repo,
            provider_repo,
            conversation_port,
            projection_store,
            broadcaster,
            task_manager,
            turn_port,
            cancellation_port,
            slash_command_port,
            capability_port,
            backend_binary_path,
            prompt_dump,
            sessions: Arc::new(DashMap::new()),
            add_agent_locks: Arc::new(DashMap::new()),
            ensure_session_locks: Arc::new(DashMap::new()),
            project_service: Arc::new(RwLock::new(None)),
            user_order: Arc::new(RwLock::new(None)),
            skill_request_repo: Arc::new(RwLock::new(None)),
            autonomy_repo: Arc::new(RwLock::new(None)),
            client_pref_repo: Arc::new(RwLock::new(None)),
            autonomy_tick_interval_ms: Arc::new(AtomicU64::new(30_000)),
            autonomy_min_continue_interval_ms: Arc::new(AtomicU64::new(AUTONOMY_MIN_CONTINUE_INTERVAL_DEFAULT_MS)),
            status_reconcile_tick_ms: Arc::new(AtomicU64::new(STATUS_RECONCILE_DEFAULT_MS)),
            self_ref: weak.clone(),
        })
    }

    pub(crate) fn provisioner(&self) -> TeamAgentProvisioner {
        TeamAgentProvisioner::new(
            self.repo.clone(),
            self.agent_metadata_repo.clone(),
            self.assistant_catalog.clone(),
            self.provider_repo.clone(),
            self.conversation_port.clone(),
            self.capability_port.clone(),
            self.assistant_definition_repo.clone(),
        )
    }

    /// Apply an assistant MCP binding event to matching members in active team
    /// sessions. Persisted snapshots update immediately; ready idle runtimes are
    /// rebuilt now, while active work records a deferred refresh.
    pub async fn handle_assistant_mcp_binding_changed(&self, event: AssistantMcpBindingChanged) {
        let sessions = self
            .sessions
            .iter()
            .filter(|entry| entry.session.user_id() == event.user_id)
            .map(|entry| Arc::clone(&entry.session))
            .collect::<Vec<_>>();
        for session in sessions {
            let agents = session.scheduler().list_agents().await;
            for agent in agents
                .into_iter()
                .filter(|agent| agent.assistant_id.as_deref() == Some(event.assistant_id.as_str()))
            {
                self.refresh_member_mcp_binding(&session, &event.user_id, &agent).await;
            }
        }
    }

    /// Re-resolve the MCP binding of EVERY member in EVERY active session.
    ///
    /// Recovery path for when binding-change events were missed rather than
    /// observed — the shared event bus can drop events under load, and a dropped
    /// event would otherwise leave a member running a stale MCP set until its
    /// next attach. Idempotent: members whose fingerprint already matches take
    /// the `Unchanged` branch and are left alone.
    pub async fn reconcile_all_assistant_mcp_bindings(&self) {
        let sessions = self
            .sessions
            .iter()
            .map(|entry| Arc::clone(&entry.session))
            .collect::<Vec<_>>();
        let session_count = sessions.len();
        let mut member_count = 0usize;
        for session in sessions {
            let user_id = session.user_id().to_owned();
            for agent in session.scheduler().list_agents().await {
                member_count += 1;
                self.refresh_member_mcp_binding(&session, &user_id, &agent).await;
            }
        }
        info!(
            session_count,
            member_count, "reconciled assistant MCP bindings across active team sessions"
        );
    }

    /// Refresh one member's persisted MCP snapshot and decide what to do with its
    /// runtime: leave dormant/failed slots alone, defer while attaching or
    /// removing, and restart a ready idle runtime so it picks the new set up.
    async fn refresh_member_mcp_binding(&self, session: &Arc<TeamSession>, user_id: &str, agent: &TeamAgent) {
        let fingerprint = match self.provisioner().refresh_agent_mcp_snapshot(user_id, agent).await {
            Ok(Some(fingerprint)) => fingerprint,
            Ok(None) => return,
            Err(error) => {
                warn!(
                    team_id = session.team_id(),
                    slot_id = agent.slot_id,
                    assistant_id = agent.assistant_id.as_deref().unwrap_or_default(),
                    error = %error,
                    "assistant MCP snapshot refresh failed"
                );
                return;
            }
        };
        match session.member_runtimes().snapshot(&agent.slot_id) {
            MemberRuntimeSnapshot::Absent
            | MemberRuntimeSnapshot::Failed { .. }
            | MemberRuntimeSnapshot::SessionStopped => {}
            MemberRuntimeSnapshot::Attaching { .. } | MemberRuntimeSnapshot::Removing { .. } => {
                session
                    .work_coordinator()
                    .defer_mcp_refresh(&agent.slot_id, &fingerprint);
            }
            MemberRuntimeSnapshot::Ready => {
                match session
                    .work_coordinator()
                    .request_mcp_refresh(&agent.slot_id, &fingerprint)
                {
                    McpRefreshDisposition::Unchanged | McpRefreshDisposition::Deferred => {}
                    McpRefreshDisposition::RestartNow => {
                        if let Err(error) = self
                            .restart_agent_runtime_for_mcp_refresh(user_id, session.team_id(), &agent.slot_id)
                            .await
                        {
                            session
                                .work_coordinator()
                                .defer_mcp_refresh(&agent.slot_id, &fingerprint);
                            warn!(
                                team_id = session.team_id(),
                                slot_id = agent.slot_id,
                                error = %error,
                                "assistant MCP runtime refresh deferred after restart race"
                            );
                        }
                    }
                }
            }
        }
    }

    /// Inject the project-bind service (project-bind side branch). When unset,
    /// binding/backfill are no-ops.
    pub fn with_project_service(&self, project_service: Arc<ProjectService>) {
        if let Ok(mut guard) = self.project_service.write() {
            *guard = Some(project_service);
        }
    }

    /// Inject the sidebar ordering store so `remove_team` cascade-deletes the
    /// team's `user_order` rows (design §4.3, path 2). When unset, the cascade is
    /// a no-op. Member conversations are handled separately by the conversation
    /// delete hook (they route through `ConversationService::delete`).
    pub fn with_user_order_store(&self, user_order: Arc<dyn IUserOrderStore>) {
        if let Ok(mut guard) = self.user_order.write() {
            *guard = Some(user_order);
        }
    }

    /// Inject the REQ-036 team skill request store. When unset, request tools
    /// report the store as unavailable.
    pub fn with_skill_request_repo(&self, repo: Arc<dyn ITeamSkillRequestRepository>) {
        if let Ok(mut guard) = self.skill_request_repo.write() {
            *guard = Some(repo);
        }
    }

    /// Inject the REQ-055 team autonomy state store. When unset the autonomy
    /// watchdog is not spawned and state reads return defaults.
    pub fn with_autonomy_repo(&self, repo: Arc<dyn ITeamAutonomyRepository>) {
        if let Ok(mut guard) = self.autonomy_repo.write() {
            *guard = Some(repo);
        }
    }

    /// Inject client preferences used for REQ-055 budget/global settings.
    pub fn with_client_preference_repo(&self, repo: Arc<dyn IClientPreferenceRepository>) {
        if let Ok(mut guard) = self.client_pref_repo.write() {
            *guard = Some(repo);
        }
    }

    /// Override the REQ-055 watchdog tick interval (tests use a short value;
    /// production keeps the default 30s, inside the 30-60s window).
    pub fn with_autonomy_tick_interval_ms(&self, interval_ms: u64) {
        self.autonomy_tick_interval_ms
            .store(interval_ms.max(20), Ordering::SeqCst);
    }

    /// Override the P5-1152 minimum spacing between auto-continue schedules
    /// (production default 30s; tests inject 0 to disable pacing).
    pub fn with_autonomy_min_continue_interval_ms(&self, interval_ms: u64) {
        self.autonomy_min_continue_interval_ms
            .store(interval_ms, Ordering::SeqCst);
    }

    /// Override the BUG-193 status reconcile tick (tests shrink it; production
    /// default is 500ms).
    pub fn with_status_reconcile_tick_interval_ms(&self, interval_ms: u64) {
        self.status_reconcile_tick_ms
            .store(interval_ms.max(20), Ordering::SeqCst);
    }

    /// Best-effort cascade of a removed team's `user_order` row (design §4.3,
    /// path 2). Store unset → no-op. An error is logged, not propagated: an
    /// orphan `team` row self-heals on read (the pinned group only emits teams
    /// present in the live aggregate), so it must never block team deletion.
    async fn remove_team_order_row(&self, user_id: &str, team_id: &str) {
        let store = self.user_order.read().ok().and_then(|guard| guard.clone());
        let Some(store) = store else { return };
        let item = OrderItemRef::new(OrderItemType::Team, team_id);
        if let Err(err) = store.remove_item(user_id, &item).await {
            warn!(
                user_id = %user_id,
                team_id = %team_id,
                error = %err,
                "sidebar: failed to cascade-delete user_order row for removed team"
            );
        }
    }

    /// Resolve a team workspace into `(project_id, folder_id)`. Best-effort:
    /// missing service / empty workspace / bad URI / resolve error → `(None, None)`,
    /// logged at `warn`. Never affects team create/read.
    async fn resolve_binding_best_effort(&self, user_id: &str, workspace: &str) -> (Option<String>, Option<String>) {
        let project_service = self.project_service.read().ok().and_then(|guard| guard.clone());
        let Some(project_service) = project_service else {
            return (None, None);
        };
        if workspace.trim().is_empty() {
            return (None, None);
        }
        let uri = match canonical::to_file_uri(Path::new(workspace)) {
            Ok(uri) => uri,
            Err(err) => {
                warn!(error = err.code(), "team project bind skipped: bad workspace uri");
                return (None, None);
            }
        };
        match project_service.resolve_existing(user_id, uri).await {
            Ok(out) => (Some(out.project.project_id), Some(out.folder.folder_id)),
            Err(err) => {
                warn!(error = err.code(), "team project bind skipped");
                (None, None)
            }
        }
    }

    /// Lazily backfill `teams.project_id`/`folder_id` on read. Best-effort;
    /// no-op when already bound, workspace empty, or service unset.
    async fn backfill_team_binding_best_effort(&self, row: &TeamRow) {
        if row.project_id.is_some() || row.workspace.trim().is_empty() {
            return;
        }
        let (Some(project_id), Some(folder_id)) = self.resolve_binding_best_effort(&row.user_id, &row.workspace).await
        else {
            return;
        };
        let params = UpdateTeamParams {
            project_id: Some(project_id),
            folder_id: Some(folder_id),
            ..Default::default()
        };
        if let Err(err) = self.repo.update_team(&row.user_id, &row.id, &params).await {
            warn!(team_id = %row.id, error = %err, "team project bind: backfill update failed");
        }
    }

    async fn load_owned_team(&self, user_id: &str, team_id: &str) -> Result<Team, TeamError> {
        let row = self.load_owned_team_row(user_id, team_id).await?;
        Ok(Team::from_row(&row)?)
    }

    async fn load_owned_team_row(&self, user_id: &str, team_id: &str) -> Result<TeamRow, TeamError> {
        self.repo
            .get_team(user_id, team_id)
            .await?
            .ok_or_else(|| TeamError::TeamNotFound(team_id.into()))
    }

    pub(crate) async fn team_owner_user_id(&self, team_id: &str) -> Result<String, TeamError> {
        let row = self
            .repo
            .get_team_for_restore(team_id)
            .await?
            .ok_or_else(|| TeamError::TeamNotFound(team_id.into()))?;
        Ok(row.user_id)
    }

    /// Returns the most recent team-wide mailbox messages (all recipients),
    /// newest first, for the read-only activity view. `limit` is clamped to
    /// `[1, MAX_ACTIVITY_LIMIT]`. Ownership is enforced first via a scoped
    /// lookup: a missing team and another user's team both surface as
    /// `TeamNotFound`, so team existence is never leaked across users.
    pub async fn list_team_mailbox(
        &self,
        user_id: &str,
        team_id: &str,
        limit: i64,
    ) -> Result<Vec<TeamMailboxMessageResponse>, TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        let clamped = limit.clamp(1, MAX_ACTIVITY_LIMIT);
        let rows = self.repo.list_messages_by_team(team_id, clamped).await?;
        let responses: Vec<TeamMailboxMessageResponse> = rows.iter().map(mailbox_row_to_response).collect();
        info!(kind = "team", team_id, count = responses.len(), "team mailbox listed");
        Ok(responses)
    }

    /// Returns the team's tasks, newest first (`created_at` DESC, `id` as a
    /// stable secondary key), truncated to a clamped `limit`, for the
    /// read-only activity view. Reuses the existing ASC `list_tasks` and sorts
    /// in the service. Ownership is enforced first.
    pub async fn list_team_tasks(
        &self,
        user_id: &str,
        team_id: &str,
        limit: i64,
    ) -> Result<Vec<TeamTaskResponse>, TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        let clamped = limit.clamp(1, MAX_ACTIVITY_LIMIT);
        let rows = self.repo.list_tasks(user_id, team_id).await?;
        let mut tasks: Vec<TeamTask> = rows.iter().filter_map(|r| TeamTask::from_row(r).ok()).collect();
        tasks.sort_by(|a, b| b.created_at.cmp(&a.created_at).then_with(|| b.id.cmp(&a.id)));
        tasks.truncate(clamped as usize);
        let responses: Vec<TeamTaskResponse> = tasks.iter().map(task_to_response).collect();
        info!(kind = "team", team_id, count = responses.len(), "team tasks listed");
        Ok(responses)
    }

    /// Returns the team's tasks matching `ids` (newest first), for resolving
    /// dependency (`blocked_by`) subjects that may lie outside the loaded
    /// activity page. Ownership is enforced first; `ids` is clamped to
    /// `MAX_TASK_ID_LOOKUP`. An empty `ids` yields an empty result.
    pub async fn list_team_tasks_by_ids(
        &self,
        user_id: &str,
        team_id: &str,
        ids: &[String],
    ) -> Result<Vec<TeamTaskResponse>, TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let capped = &ids[..ids.len().min(MAX_TASK_ID_LOOKUP)];
        let rows = self.repo.list_tasks_by_ids(user_id, team_id, capped).await?;
        let tasks: Vec<TeamTask> = rows.iter().filter_map(|r| TeamTask::from_row(r).ok()).collect();
        let responses: Vec<TeamTaskResponse> = tasks.iter().map(task_to_response).collect();
        info!(
            kind = "team",
            team_id,
            count = responses.len(),
            "team tasks resolved by ids"
        );
        Ok(responses)
    }

    /// Returns one keyset-paginated page of the unified activity feed (messages
    /// and/or tasks per `kind`), ordered by `(created_at, id)` in `direction`.
    /// Ownership is enforced first, so another user's team is indistinguishable
    /// from a missing one (`TeamNotFound`). For `kind = All`, each stream is
    /// fetched up to `limit` rows and merged; the global top-`limit` is
    /// mathematically complete (any item newer/older than the cursor is within
    /// its own stream's top-`limit`). `has_more` is conservative: a full sub-
    /// query or a post-merge truncation both flag "possibly more".
    pub async fn list_team_activity(
        &self,
        user_id: &str,
        team_id: &str,
        cursor: Option<ActivityCursor>,
        direction: PageDirection,
        kind: ActivityKind,
        limit: i64,
    ) -> Result<TeamActivityPageResponse, TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        let limit = limit.clamp(1, MAX_ACTIVITY_LIMIT);

        let (mut items, mailbox_full, tasks_full) = match kind {
            ActivityKind::Message => {
                let rows = self
                    .repo
                    .list_messages_by_team_paged(team_id, cursor.clone(), direction, limit)
                    .await?;
                let full = rows.len() as i64 == limit;
                (
                    rows.iter().map(message_row_to_activity_item).collect::<Vec<_>>(),
                    full,
                    false,
                )
            }
            ActivityKind::Task => {
                let rows = self
                    .repo
                    .list_tasks_paged(user_id, team_id, cursor.clone(), direction, limit)
                    .await?;
                let full = rows.len() as i64 == limit;
                (
                    rows.iter().filter_map(task_row_to_activity_item).collect::<Vec<_>>(),
                    false,
                    full,
                )
            }
            ActivityKind::All => {
                let msgs = self
                    .repo
                    .list_messages_by_team_paged(team_id, cursor.clone(), direction, limit)
                    .await?;
                let tasks = self
                    .repo
                    .list_tasks_paged(user_id, team_id, cursor.clone(), direction, limit)
                    .await?;
                let mailbox_full = msgs.len() as i64 == limit;
                let tasks_full = tasks.len() as i64 == limit;
                let mut merged: Vec<_> = msgs
                    .iter()
                    .map(message_row_to_activity_item)
                    .chain(tasks.iter().filter_map(task_row_to_activity_item))
                    .collect();
                sort_activity_items(&mut merged, direction);
                (merged, mailbox_full, tasks_full)
            }
        };

        // Truncate to the top `limit`; whether we cut anything feeds `has_more`.
        let truncated = items.len() as i64 > limit;
        items.truncate(limit as usize);

        let has_more = mailbox_full || tasks_full || truncated;
        let next_cursor = if has_more {
            items.last().map(|i| TeamActivityCursor {
                ts: i.created_at,
                id: i.id.clone(),
            })
        } else {
            None
        };

        info!(
            kind = "team",
            team_id,
            count = items.len(),
            first_page = cursor.is_none(),
            "team activity listed"
        );

        Ok(TeamActivityPageResponse {
            items,
            next_cursor,
            has_more,
        })
    }

    pub async fn renew_active_lease(
        &self,
        user_id: &str,
        team_id: &str,
        active_leases: &ActiveLeaseRegistry,
    ) -> Result<(), TeamError> {
        let team = match self.repo.get_team(user_id, team_id).await {
            Ok(Some(row)) => Team::from_row(&row).map_err(TeamError::from),
            Ok(None) => Err(TeamError::TeamNotFound(team_id.to_owned())),
            Err(error) => Err(TeamError::Database(error)),
        };
        let team = match team {
            Ok(team) => team,
            Err(error @ TeamError::TeamNotFound(_)) => {
                debug!(
                    kind = "team",
                    team_id,
                    user_id,
                    error = %error,
                    "Team active lease renew rejected"
                );
                return Err(error);
            }
            Err(error) => {
                warn!(
                    kind = "team",
                    team_id,
                    user_id,
                    error = %error,
                    "Team active lease renew failed"
                );
                return Err(error);
            }
        };

        let conversation_ids = team
            .agents
            .iter()
            .map(|agent| agent.conversation_id.as_str())
            .filter(|conversation_id| !conversation_id.trim().is_empty());
        let (covered_count, expires_at) = active_leases.renew_many(conversation_ids);

        debug!(
            kind = "team",
            team_id, covered_count, expires_at, "Team active lease renewed"
        );
        Ok(())
    }

    /// Restore sessions for all existing teams. Called once at app startup
    /// so that MCP servers are available before any user sends a message.
    pub async fn restore_all_sessions(&self) {
        let teams = match self.repo.list_teams_for_restore().await {
            Ok(t) => t,
            Err(e) => {
                tracing::warn!(error = %e, "failed to list teams for session restore");
                return;
            }
        };
        for team in &teams {
            if let Err(e) = self.ensure_session_inner(&team.id, None).await {
                tracing::warn!(team_id = %team.id, error = %e, "failed to restore session on startup");
                continue;
            }
        }
        if !teams.is_empty() {
            tracing::info!(count = teams.len(), "team sessions restored on startup");
        }
    }

    pub async fn create_team(&self, user_id: &str, req: CreateTeamRequest) -> Result<TeamResponse, TeamError> {
        let mut req = req;
        for agent in &mut req.agents {
            agent.member_rules =
                crate::member_rules::normalize_member_rules(agent.member_rules.as_deref().unwrap_or(""))
                    .map_err(|error| TeamError::InvalidRequest(error.to_owned()))?;
        }
        if req.agents.is_empty() {
            return Err(TeamError::InvalidRequest("at least one agent is required".into()));
        }
        if req
            .agents
            .iter()
            .any(|agent| agent.conversation_id.as_deref().is_some_and(|id| !id.trim().is_empty()))
        {
            return Err(TeamError::InvalidRequest(
                "creating Team agents from existing conversations are no longer supported; omit agents[].conversation_id"
                    .into(),
            ));
        }

        let shared_workspace = match req.workspace.as_deref() {
            Some(workspace) if !workspace.is_empty() => Some(validate_create_workspace_path(workspace)?),
            _ => None,
        };

        let team_id = generate_id();
        let now = now_ms();

        let provisioned = self
            .provisioner()
            .provision_initial_agents(user_id, &team_id, &req.agents, shared_workspace.as_deref())
            .await?;
        let agents = provisioned.agents;
        let lead_agent_id = provisioned.lead_agent_id;
        let team_workspace = provisioned.team_workspace;
        let agents_json = serde_json::to_string(&agents)?;

        // Project-bind side branch (best-effort; never affects team creation).
        let (project_id, folder_id) = self.resolve_binding_best_effort(user_id, &team_workspace).await;

        let row = TeamRow {
            id: team_id.clone(),
            user_id: user_id.to_owned(),
            name: req.name.clone(),
            workspace: team_workspace.clone(),
            workspace_mode: "shared".into(),
            agents: agents_json,
            lead_agent_id: lead_agent_id.clone(),
            session_mode: None,
            agents_version: "1.0.1".into(),
            created_at: now,
            updated_at: now,
            project_id,
            folder_id,
        };
        self.repo.create_team(&row).await?;

        let team = Team {
            id: team_id,
            name: req.name,
            workspace: team_workspace,
            agents,
            lead_agent_id,
            created_at: now,
            updated_at: now,
        };

        info!(
            team_id = %team.id,
            workspace_source = if shared_workspace.is_some() {
                "user_supplied"
            } else {
                "auto_from_leader"
            },
            agent_count = team.agents.len(),
            "Team created"
        );

        self.broadcast_team_created(user_id, &team.id, &team.name);

        self.build_team_response(user_id, &team).await
    }

    pub async fn list_teams(&self, user_id: &str) -> Result<Vec<TeamResponse>, TeamError> {
        let rows = self.repo.list_teams_by_user(user_id).await?;
        let mut teams = Vec::with_capacity(rows.len());
        for row in &rows {
            match Team::from_row(row) {
                Ok(team) => match self.build_team_response(user_id, &team).await {
                    Ok(resp) => teams.push(resp),
                    Err(e) => {
                        tracing::warn!(team_id = %row.id, error = %e, "skipping team with build error");
                    }
                },
                Err(e) => {
                    tracing::warn!(team_id = %row.id, error = %e, "skipping team with invalid agents JSON");
                }
            }
        }
        Ok(teams)
    }

    pub async fn get_team(&self, user_id: &str, team_id: &str) -> Result<TeamResponse, TeamError> {
        let lock = self
            .add_agent_locks
            .entry(team_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _guard = lock.lock().await;
        let row = self.load_owned_team_row(user_id, team_id).await?;
        // Project-bind side branch: lazily backfill binding only when a single
        // team is opened (never during list_teams / lease renew).
        self.backfill_team_binding_best_effort(&row).await;
        let team = Team::from_row(&row)?;
        // Deliberately does NOT reconcile legacy model facts. That repair reads
        // three extra tables PER MEMBER, and this is a plain read endpoint the
        // frontend hits whenever a team is opened. Session start owns the repair
        // (`ensure_session`), which is the point where a stale roster would
        // actually feed a rebuilt runtime.
        self.build_team_response(user_id, &team).await
    }

    pub async fn remove_team(&self, user_id: &str, team_id: &str) -> Result<(), TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;

        // P5-255 (#4250): serialize the whole teardown with ensure_session /
        // member reconciliation. Without this, an ensure already in flight can
        // attach (warm up) members AFTER the stop below, leaving live processes
        // behind a deleted team row — invisible in the UI and never reaped.
        let lock = self
            .add_agent_locks
            .entry(team_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _membership_guard = lock.lock().await;

        self.stop_team_runtime_and_agents(team_id, &team, AgentKillReason::TeamDeleted)
            .await;

        for agent in &team.agents {
            match self
                .conversation_port
                .delete_team_conversation(user_id, &agent.conversation_id)
                .await
            {
                Ok(()) => {}
                Err(error) => {
                    // The delete hook is the second (and normally only
                    // remaining) kill on this path. If the row delete failed,
                    // make sure the process is still torn down rather than
                    // leaked behind a row we could not remove.
                    warn!(
                        team_id,
                        slot_id = %agent.slot_id,
                        conversation_id = %agent.conversation_id,
                        error = %error,
                        "team removal: member conversation delete failed; forcing a process kill"
                    );
                    self.task_manager
                        .kill_and_wait(&agent.conversation_id, Some(AgentKillReason::TeamDeleted))
                        .await;
                }
            }
        }

        // P5-255 (#4250): an attach that was already in flight when the
        // membership lock was taken can still finish its warmup after the stop
        // above. Sweep once more: any member runtime that (re)appeared during
        // the conversation deletes is killed now instead of leaking behind the
        // deleted team row.
        for agent in &team.agents {
            if self.task_manager.get_task(&agent.conversation_id).is_some() {
                warn!(
                    team_id,
                    slot_id = %agent.slot_id,
                    conversation_id = %agent.conversation_id,
                    "team removal: member runtime re-appeared during teardown; killing it"
                );
                self.task_manager
                    .kill_and_wait(&agent.conversation_id, Some(AgentKillReason::TeamDeleted))
                    .await;
            }
        }

        self.repo.delete_mailbox_by_team(user_id, team_id).await?;
        self.repo.delete_tasks_by_team(user_id, team_id).await?;
        self.delete_skill_requests_for_team(team_id).await?;
        self.delete_autonomy_state_for_team(team_id).await?;
        self.repo.delete_team(user_id, team_id).await?;

        // Cascade the team's sidebar ordering row (design §4.3, path 2). Members'
        // conversation rows are dropped by the conversation delete hook via the
        // `delete_team_conversation` calls above. Best-effort: an orphan `team`
        // row self-heals on read (the pinned group only emits teams present in
        // the live aggregate), so it never blocks deletion.
        self.remove_team_order_row(user_id, team_id).await;

        self.add_agent_locks.remove(team_id);

        info!(team_id = %team_id, "Team removed");
        self.broadcast_team_removed(user_id, team_id);
        Ok(())
    }

    /// Tear down a team's live runtime and every member agent process WITHOUT
    /// deleting any data. Shared by `remove_team` (which then drops the rows)
    /// and `stop_team_processes` (archive, which keeps them). Best-effort: a
    /// stuck kill is bounded by a 3s timeout, mirroring the delete path.
    async fn stop_team_runtime_and_agents(&self, team_id: &str, team: &Team, reason: AgentKillReason) {
        self.stop_session_unchecked(team_id);

        let kill_futures: Vec<_> = team
            .agents
            .iter()
            .map(|agent| self.task_manager.kill_and_wait(&agent.conversation_id, Some(reason)))
            .collect();

        let killed = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            futures_util::future::join_all(kill_futures),
        )
        .await;
        if killed.is_err() {
            warn!(
                team_id,
                "team teardown: member kills exceeded 3s; conversation deletes still force-kill each member"
            );
        }
    }

    /// Archive-time teardown: stop the team runtime and kill every member agent
    /// process, but keep all rows intact (the archive flip lives in the sidebar
    /// service). Mirrors the process-stopping half of `remove_team` so an
    /// archived team stops streaming just like a deleted one; unarchiving
    /// cold-starts a fresh runtime.
    pub async fn stop_team_processes(&self, user_id: &str, team_id: &str) -> Result<(), TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;
        self.stop_team_runtime_and_agents(team_id, &team, AgentKillReason::Archived)
            .await;
        Ok(())
    }

    pub async fn rename_team(&self, user_id: &str, team_id: &str, name: &str) -> Result<(), TeamError> {
        self.load_owned_team(user_id, team_id).await?;

        self.repo
            .update_team(
                user_id,
                team_id,
                &UpdateTeamParams {
                    name: Some(name.to_owned()),
                    ..Default::default()
                },
            )
            .await?;
        self.broadcast_team_renamed(user_id, team_id, name);
        Ok(())
    }

    pub async fn add_agent(
        &self,
        user_id: &str,
        team_id: &str,
        req: AddAgentRequest,
    ) -> Result<TeamAgentResponse, TeamError> {
        let mut req = req;
        req.member_rules = crate::member_rules::normalize_member_rules(req.member_rules.as_deref().unwrap_or(""))
            .map_err(|error| TeamError::InvalidRequest(error.to_owned()))?;
        let lock = self
            .add_agent_locks
            .entry(team_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _guard = lock.lock().await;

        let row = self.load_owned_team_row(user_id, team_id).await?;
        let mut team = Team::from_row(&row)?;
        let agent = self.provisioner().add_agent(user_id, &row, &mut team, req).await?;

        if let Some(session) = self.sessions.get(team_id).map(|e| Arc::clone(&e.session)) {
            let reservation = session.reserve_dynamic_member_attach(&agent);
            session.add_manual_agent(&agent).await?;
            let service = self
                .self_ref
                .upgrade()
                .ok_or_else(|| TeamError::InvalidRequest("add_agent requires a live TeamSessionService".into()))?;
            self.broadcast_agent_runtime_status(user_id, team_id, &agent, TeamAgentRuntimeStatus::Pending, None);
            spawn_attach_agent_process_bg(
                service,
                session,
                user_id.to_owned(),
                agent.clone(),
                self.task_manager.clone(),
                reservation,
                // User-initiated add: failures surface inline, do not wake leader.
                false,
            );
            info!(
                team_id = %team_id,
                slot_id = %agent.slot_id,
                assistant_id = %agent.assistant_id.as_deref().unwrap_or(""),
                role = %agent.role,
                notification_written = true,
                wake_requested = true,
                "manual teammate added"
            );
        } else {
            TeamEventEmitter::new(team_id.to_owned(), user_id.to_owned(), self.broadcaster.clone())
                .broadcast_agent_spawned(&agent);
            info!(
                team_id = %team_id,
                slot_id = %agent.slot_id,
                assistant_id = %agent.assistant_id.as_deref().unwrap_or(""),
                role = %agent.role,
                notification_written = false,
                wake_requested = false,
                "manual teammate added"
            );
        }

        self.build_agent_response(user_id, team_id, &agent).await
    }

    pub async fn remove_agent(&self, user_id: &str, team_id: &str, slot_id: &str) -> Result<(), TeamError> {
        let lock = self
            .add_agent_locks
            .entry(team_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let (removed, session, removal_lease) = {
            let _guard = lock.lock().await;
            let team = self.load_owned_team(user_id, team_id).await?;
            let removed = team
                .agents
                .iter()
                .find(|agent| agent.slot_id == slot_id)
                .cloned()
                .ok_or_else(|| TeamError::AgentNotFound(slot_id.into()))?;
            if removed.role == crate::types::TeammateRole::Lead {
                return Err(TeamError::InvalidRequest("cannot remove the team lead".into()));
            }
            let session = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session));
            let removal = session
                .as_ref()
                .map(|session| session.member_runtimes().begin_remove(slot_id));
            let removal_lease = match removal {
                Some(BeginRemove::Start(lease)) => Some(lease),
                Some(BeginRemove::Join(waiter)) => {
                    drop(_guard);
                    return match waiter.wait().await {
                        AttachOutcome::Removed => Ok(()),
                        AttachOutcome::Failed(failure) => Err(TeamError::MemberRuntimeFailed {
                            team_id: team_id.to_owned(),
                            slot_id: removed.slot_id,
                            conversation_id: removed.conversation_id,
                            public_reason: failure.public_reason,
                        }),
                        AttachOutcome::Ready | AttachOutcome::SessionStopped => {
                            Err(TeamError::SessionNotFound(team_id.to_owned()))
                        }
                    };
                }
                Some(BeginRemove::Absent | BeginRemove::SessionStopped) | None => None,
            };
            (removed, session, removal_lease)
        };

        // Upstream #4279: terminalize the slot's in-flight work before the
        // process dies, so the run summary can leave Running. Gated so the old
        // removal behaviour stays available for rollback.
        if let Some(session) = &session
            && aionui_common::feature_flags::team_remove_slot_reconcile_enabled()
        {
            session.cancel_work_for_removed_slot(slot_id).await?;
            info!(
                team_id = %team_id,
                slot_id,
                "removed member's in-flight work terminalized via session reconcile"
            );
        }

        // Cancellation and process cleanup intentionally happen without the
        // membership lock. Concurrent ensure calls observe Removing and join
        // the same registry operation instead of starting a replacement.
        if let Some(session) = &session {
            session.event_loops().remove(slot_id);
        }
        self.task_manager
            .kill_and_wait(&removed.conversation_id, Some(AgentKillReason::TeamDeleted))
            .await;

        let persist_result = {
            let _guard = lock.lock().await;
            let mut current = self.load_owned_team(user_id, team_id).await?;
            current.agents.retain(|agent| agent.slot_id != slot_id);
            let agents_json = serde_json::to_string(&current.agents)?;
            self.repo
                .update_team(
                    user_id,
                    team_id,
                    &UpdateTeamParams {
                        agents: Some(agents_json),
                        ..Default::default()
                    },
                )
                .await
        };

        if let Err(error) = persist_result {
            if let (Some(session), Some(lease)) = (&session, removal_lease.as_ref()) {
                session
                    .member_runtimes()
                    .restore_attach_required_after_remove_persist_error(
                        lease,
                        MemberRuntimeFailure {
                            classification: "membership_persist_failed",
                            public_reason: "Agent runtime needs to restart after membership update failed".to_owned(),
                        },
                    );
                self.refresh_member_runtime_status(session).await;
            }
            return Err(error.into());
        }

        let published_session = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session));
        let active_session = if let Some(current) = published_session {
            let current_removal_lease = if session.as_ref().is_some_and(|captured| Arc::ptr_eq(captured, &current)) {
                removal_lease
            } else {
                match current.member_runtimes().begin_remove(slot_id) {
                    BeginRemove::Start(lease) => Some(lease),
                    BeginRemove::Join(waiter) => {
                        let _ = waiter.wait().await;
                        None
                    }
                    BeginRemove::Absent | BeginRemove::SessionStopped => None,
                }
            };
            current.event_loops().remove(slot_id);
            self.task_manager
                .kill_and_wait(&removed.conversation_id, Some(AgentKillReason::TeamDeleted))
                .await;
            match current.scheduler().remove_agent(slot_id).await {
                Ok(_) | Err(TeamError::AgentNotFound(_)) => {}
                Err(error) => return Err(error),
            }
            if let Some(lease) = current_removal_lease.as_ref() {
                current.member_runtimes().finish_remove(lease);
            }
            Some(current)
        } else {
            None
        };

        // REQ-036: a removed requester's pending skill requests are cancelled
        // and broadcast so they leave every approval queue.
        self.cancel_skill_requests_for_removed_member(team_id, slot_id).await;

        if let Err(error) = self
            .conversation_port
            .delete_team_conversation(user_id, &removed.conversation_id)
            .await
        {
            warn!(
                team_id,
                slot_id,
                conversation_id = %removed.conversation_id,
                error = %error,
                "removed team member conversation cleanup failed"
            );
        }

        if let Some(session) = active_session.filter(|session| self.capture_published_session(session).is_some()) {
            session.notify_leader_membership_removed(&removed).await?;
            self.refresh_member_runtime_status(&session).await;
            info!(
                team_id = %team_id,
                slot_id = %removed.slot_id,
                assistant_id = %removed.assistant_id.as_deref().unwrap_or(""),
                role = %removed.role,
                notification_written = true,
                wake_requested = true,
                "manual teammate removed"
            );
        } else {
            TeamEventEmitter::new(team_id.to_owned(), user_id.to_owned(), self.broadcaster.clone())
                .broadcast_agent_removed(slot_id);
            info!(
                team_id = %team_id,
                slot_id = %removed.slot_id,
                assistant_id = %removed.assistant_id.as_deref().unwrap_or(""),
                role = %removed.role,
                notification_written = false,
                wake_requested = false,
                "manual teammate removed"
            );
        }

        Ok(())
    }

    /// #4269: promote `slot_id` to leader; the current leader becomes a
    /// teammate.
    ///
    /// Serialized with the other membership mutations. Rejected while a team
    /// run or the target's own attach is live, so the roster cannot change
    /// under an in-flight run. The DB write persists the full roster and
    /// `lead_agent_id` together, and the live session updates its slots and
    /// leaves both leaders a mailbox note.
    pub async fn change_leader(&self, user_id: &str, team_id: &str, slot_id: &str) -> Result<TeamResponse, TeamError> {
        let lock = self
            .add_agent_locks
            .entry(team_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _guard = lock.lock().await;

        let mut team = self.load_owned_team(user_id, team_id).await?;
        let target = team
            .agents
            .iter()
            .find(|agent| agent.slot_id == slot_id)
            .cloned()
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.into()))?;
        if target.role == crate::types::TeammateRole::Lead {
            return Err(TeamError::AlreadyLeader {
                slot_id: slot_id.to_owned(),
            });
        }

        let old_leads: Vec<crate::types::TeamAgent> = team
            .agents
            .iter()
            .filter(|agent| agent.role == crate::types::TeammateRole::Lead)
            .cloned()
            .collect();
        let old_lead_slot = old_leads.first().map(|agent| agent.slot_id.clone());
        let demoted_leader_count = old_leads.len();

        let session = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session));
        if let Some(session) = &session {
            let snapshot = session.member_runtimes().snapshot(slot_id);
            if matches!(snapshot, MemberRuntimeSnapshot::Removing { .. }) {
                return Err(TeamError::MemberRemoving {
                    slot_id: slot_id.to_owned(),
                });
            }
            if session.team_run_manager().current_active_run_id().is_some()
                || matches!(snapshot, MemberRuntimeSnapshot::Attaching { .. })
            {
                return Err(TeamError::MemberBusy {
                    team_id: team_id.to_owned(),
                    slot_id: slot_id.to_owned(),
                    conversation_id: target.conversation_id.clone(),
                });
            }
            // P5-724 M2a: a paused (BUG-071 delivery-exhaustion) slot serves
            // Quiescent from the coordinator, so promoting it would silently
            // stall the team.
            if session.work_coordinator().is_slot_paused(slot_id) {
                return Err(TeamError::MemberBusy {
                    team_id: team_id.to_owned(),
                    slot_id: slot_id.to_owned(),
                    conversation_id: target.conversation_id.clone(),
                });
            }
            // L-d (BUG-099): a paused old leader would never consume its
            // demotion notice (background membership work does not resume a
            // paused slot), so reject the swap instead of stranding it.
            for old_lead in &old_leads {
                if session.work_coordinator().is_slot_paused(&old_lead.slot_id) {
                    return Err(TeamError::MemberBusy {
                        team_id: team_id.to_owned(),
                        slot_id: old_lead.slot_id.clone(),
                        conversation_id: old_lead.conversation_id.clone(),
                    });
                }
            }
        }

        // P5-724 M2b: reject while the target or the old leader has a running
        // conversation turn — including single-chat / orphan turns that never
        // entered the team-run queues (same Running probe used to protect
        // running turns from runtime rebuilds).
        if crate::session::conversation_turn_active(self.task_manager.as_ref(), &target.conversation_id) {
            return Err(TeamError::MemberBusy {
                team_id: team_id.to_owned(),
                slot_id: slot_id.to_owned(),
                conversation_id: target.conversation_id.clone(),
            });
        }
        for old_lead in &old_leads {
            if crate::session::conversation_turn_active(self.task_manager.as_ref(), &old_lead.conversation_id) {
                return Err(TeamError::MemberBusy {
                    team_id: team_id.to_owned(),
                    slot_id: old_lead.slot_id.clone(),
                    conversation_id: old_lead.conversation_id.clone(),
                });
            }
        }

        let previous_agents_json = serde_json::to_string(&team.agents)?;
        let previous_lead_agent_id = team.lead_agent_id.clone();
        for agent in &mut team.agents {
            if agent.slot_id == slot_id {
                agent.role = crate::types::TeammateRole::Lead;
            } else if agent.role == crate::types::TeammateRole::Lead {
                agent.role = crate::types::TeammateRole::Teammate;
            }
        }
        team.lead_agent_id = Some(slot_id.to_owned());

        let agents_json = serde_json::to_string(&team.agents)?;
        self.repo
            .update_team(
                user_id,
                team_id,
                &UpdateTeamParams {
                    agents: Some(agents_json),
                    lead_agent_id: Some(slot_id.to_owned()),
                    ..Default::default()
                },
            )
            .await?;

        if let Some(session) = &session
            && let Err(error) = session.set_leader(slot_id).await
        {
            // P5-724 L1: the live session rejected the swap after the DB update.
            // Compensate the persisted roster/lead so DB and memory stay on the
            // old leader and the request can be retried; never swallow the error.
            warn!(
                team_id,
                slot_id,
                previous_leader = old_lead_slot.as_deref().unwrap_or(""),
                demoted_leader_count,
                error = %error,
                "team leader change failed after persistence; rolling back team row"
            );
            let rollback_lead_agent_id = previous_lead_agent_id.or_else(|| old_lead_slot.clone());
            let rollback = UpdateTeamParams {
                agents: Some(previous_agents_json),
                lead_agent_id: rollback_lead_agent_id,
                ..Default::default()
            };
            if let Err(rollback_error) = self.repo.update_team(user_id, team_id, &rollback).await {
                warn!(
                    team_id,
                    slot_id,
                    previous_leader = old_lead_slot.as_deref().unwrap_or(""),
                    demoted_leader_count,
                    error = %rollback_error,
                    "team leader rollback failed after set_leader error"
                );
            }
            return Err(error);
        }

        // Reuse the agent-upsert event so the frontend replaces both changed
        // rows (the payload carries the full agent, role included).
        let emitter = TeamEventEmitter::new(team_id.to_owned(), user_id.to_owned(), self.broadcaster.clone());
        for agent in &team.agents {
            if agent.slot_id == slot_id || old_leads.iter().any(|old| old.slot_id == agent.slot_id) {
                emitter.broadcast_agent_spawned(agent);
            }
        }

        info!(
            team_id,
            slot_id,
            previous_leader = old_lead_slot.as_deref().unwrap_or(""),
            demoted_leader_count,
            "team leader changed"
        );
        self.build_team_response(user_id, &team).await
    }

    pub async fn rename_agent(&self, user_id: &str, team_id: &str, slot_id: &str, name: &str) -> Result<(), TeamError> {
        let lock = self
            .add_agent_locks
            .entry(team_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _guard = lock.lock().await;

        let mut team = self.load_owned_team(user_id, team_id).await?;

        let normalized = crate::scheduler::normalize_name(name);
        if normalized.is_empty() {
            return Err(TeamError::InvalidRequest(
                "rename_agent.name is empty after normalization".into(),
            ));
        }

        // Uniqueness check against all other agents in the team.
        let has_conflict = team
            .agents
            .iter()
            .any(|a| a.slot_id != slot_id && crate::scheduler::normalize_name(&a.name) == normalized);
        if has_conflict {
            return Err(TeamError::DuplicateAgentName(name.to_owned()));
        }

        let agent = team
            .agents
            .iter_mut()
            .find(|a| a.slot_id == slot_id)
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.into()))?;
        agent.name = name.to_owned();

        let agents_json = serde_json::to_string(&team.agents)?;
        self.repo
            .update_team(
                user_id,
                team_id,
                &UpdateTeamParams {
                    agents: Some(agents_json),
                    ..Default::default()
                },
            )
            .await?;

        if let Some(session) = self.sessions.get(team_id).map(|e| Arc::clone(&e.session)) {
            let _ = session.rename_agent(slot_id, name).await;
        }

        Ok(())
    }

    /// P5-1572: save a team member's own rules text (empty/blank clears it),
    /// then push the effective-rules sync to that member's conversation.
    pub async fn update_agent_member_rules(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
        rules: &str,
    ) -> Result<(), TeamError> {
        let lock = self
            .add_agent_locks
            .entry(team_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _guard = lock.lock().await;

        let mut team = self.load_owned_team(user_id, team_id).await?;
        let target = team
            .agents
            .iter()
            .find(|agent| agent.slot_id == slot_id)
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        if target
            .assistant_id
            .as_deref()
            .is_none_or(|assistant_id| assistant_id.trim().is_empty())
        {
            return Err(TeamError::InvalidRequest("member has no assistant bound".into()));
        }
        let normalized = crate::member_rules::normalize_member_rules(rules)
            .map_err(|error| TeamError::InvalidRequest(error.to_owned()))?;
        let conversation_id = target.conversation_id.clone();

        for agent in &mut team.agents {
            if agent.slot_id == slot_id {
                agent.member_rules = normalized.clone();
            }
        }
        let agents_json = serde_json::to_string(&team.agents)?;
        self.repo
            .update_team(
                user_id,
                team_id,
                &UpdateTeamParams {
                    agents: Some(agents_json),
                    ..Default::default()
                },
            )
            .await?;

        if let Some(session) = self.sessions.get(team_id).map(|e| Arc::clone(&e.session))
            && let Err(error) = session.set_member_rules(slot_id, normalized.clone()).await
        {
            warn!(
                team_id,
                slot_id,
                error = %error,
                "team member rules live roster sync failed"
            );
            return Err(TeamError::Internal(format!(
                "team member rules live roster sync failed: {error}"
            )));
        }

        if let Err(error) = self
            .conversation_port
            .apply_member_rules(user_id, &conversation_id, normalized.as_deref())
            .await
        {
            warn!(
                team_id,
                slot_id,
                conversation_id = %conversation_id,
                error = %error,
                "team member rules conversation sync failed"
            );
            return Err(error);
        }

        Ok(())
    }

    pub async fn update_agent_model(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
        model: &str,
    ) -> Result<(), TeamError> {
        let model = model.trim();
        if model.is_empty() {
            return Err(TeamError::InvalidRequest("model must not be empty".into()));
        }
        self.persist_member_model_selection(user_id, team_id, slot_id, model, ModelPersistTrigger::ExplicitRequest)
            .await
    }

    /// Record that a team member's model is now `model`, in every place a rebuilt
    /// member runtime reads it from.
    ///
    /// Sole implementation on purpose. A model switch has to land in three places
    /// — the conversation's persisted runtime state, the team roster, and the live
    /// session's in-memory agent — and both entry points (the explicit model
    /// endpoint and the generic config-option path) must update all three.
    /// Previously each did half and the frontend chained them, so a failure
    /// between the two calls left the runtime switched and the roster stale.
    async fn persist_member_model_selection(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
        model: &str,
        trigger: ModelPersistTrigger,
    ) -> Result<(), TeamError> {
        let lock = self
            .add_agent_locks
            .entry(team_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _guard = lock.lock().await;
        let mut team = self.load_owned_team(user_id, team_id).await?;
        let target = team
            .agents
            .iter()
            .find(|agent| agent.slot_id == slot_id)
            .cloned()
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        // Only an explicit preference update is refused mid-start. When the
        // runtime has ALREADY accepted the switch, refusing here would drop the
        // persistence and silently revert the member on its next rebuild.
        if trigger == ModelPersistTrigger::ExplicitRequest && self.member_runtime_is_starting(team_id, &target.slot_id)
        {
            return Err(Self::member_runtime_starting_error(team_id, &target));
        }
        let agent = team
            .agents
            .iter_mut()
            .find(|agent| agent.slot_id == slot_id)
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        let conversation_id = agent.conversation_id.clone();

        self.conversation_port
            .persist_confirmed_model(&conversation_id, model)
            .await?;
        agent.model = model.to_owned();
        self.repo
            .update_team(
                user_id,
                team_id,
                &UpdateTeamParams {
                    agents: Some(serde_json::to_string(&team.agents)?),
                    ..Default::default()
                },
            )
            .await?;

        if let Some(session) = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session)) {
            session.update_agent_model(slot_id, model).await?;
        }
        info!(
            team_id,
            slot_id,
            conversation_id,
            model,
            trigger = trigger.as_str(),
            "team agent model preference persisted"
        );
        Ok(())
    }

    async fn reconcile_legacy_team_models(
        &self,
        user_id: &str,
        team_id: &str,
        team: &mut Team,
    ) -> Result<(), TeamError> {
        let mut roster_changed = false;
        let mut repaired = Vec::new();

        for agent in &mut team.agents {
            let facts = self
                .conversation_port
                .conversation_model_facts(&agent.conversation_id)
                .await?;
            let Some(model) = facts
                .confirmed_model_id
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
            else {
                continue;
            };
            let seed_changed = facts.runtime_seed_model_id.as_deref() != Some(model.as_str());
            if seed_changed {
                self.conversation_port
                    .patch_runtime_config(&agent.conversation_id, serde_json::json!({ "current_model_id": model }))
                    .await?;
            }
            let agent_changed = agent.model != model;
            if agent_changed {
                agent.model.clone_from(&model);
                roster_changed = true;
            }
            if seed_changed || agent_changed {
                repaired.push((agent.slot_id.clone(), model));
            }
        }

        if roster_changed {
            self.repo
                .update_team(
                    user_id,
                    team_id,
                    &UpdateTeamParams {
                        agents: Some(serde_json::to_string(&team.agents)?),
                        ..Default::default()
                    },
                )
                .await?;
        }
        if let Some(session) = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session)) {
            for (slot_id, model) in &repaired {
                session.update_agent_model(slot_id, model).await?;
            }
        }
        if !repaired.is_empty() {
            info!(
                team_id,
                repaired_agent_count = repaired.len(),
                "reconciled legacy team model facts"
            );
        }
        Ok(())
    }

    /// Start the team's MCP server and rebuild every agent process so it
    /// carries a fresh `team_mcp_stdio_config` pointing at the new server.
    ///
    /// Flow (mcp.md §4.3):
    /// 1. Start `TeamSession` (opens the MCP TCP server).
    /// 2. For each agent: persist `team_mcp_stdio_config` into
    ///    `conversation.extra` → `task_manager.kill_and_wait(conv_id, TeamMcpRebuild)`
    ///    → `TeamConversationProvisioningPort::warmup_agent_process(...)`
    ///    rebuilds the ACP process with
    ///    the new extra.
    /// 3. Spawn per-agent event loops that drain the mailbox whenever notified.
    /// 4. Only insert into `sessions` after every step above succeeds — on
    ///    any failure, stop the session and leave the map untouched so a
    ///    retry can start cleanly.
    pub async fn ensure_session(&self, user_id: &str, team_id: &str) -> Result<(), TeamError> {
        self.load_owned_team_row(user_id, team_id).await?;
        self.ensure_session_inner(team_id, Some(user_id)).await
    }

    async fn ensure_session_inner(&self, team_id: &str, requested_user_id: Option<&str>) -> Result<(), TeamError> {
        let membership_lock = self
            .add_agent_locks
            .entry(team_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let membership_guard = membership_lock.lock().await;

        let row = match self.repo.get_team_for_restore(team_id).await {
            Ok(Some(row)) => row,
            Ok(None) => {
                if let Some(user_id) = requested_user_id {
                    self.broadcast_session_status(
                        user_id,
                        team_id,
                        TeamSessionStatus::Failed,
                        Some(TeamSessionPhase::LoadingTeam),
                        |p| {
                            p.error = Some(format!("team not found: {team_id}"));
                        },
                    );
                }
                return Err(TeamError::TeamNotFound(team_id.into()));
            }
            Err(e) => {
                if let Some(user_id) = requested_user_id {
                    self.broadcast_session_status(
                        user_id,
                        team_id,
                        TeamSessionStatus::Failed,
                        Some(TeamSessionPhase::LoadingTeam),
                        |p| {
                            p.error = Some(e.to_string());
                        },
                    );
                }
                return Err(e.into());
            }
        };
        let user_id = row.user_id.clone();
        let mut team = Team::from_row(&row)?;
        self.reconcile_legacy_team_models(&user_id, team_id, &mut team).await?;
        let agents_snapshot: Vec<TeamAgent> = team.agents.clone();

        if let Some(session) = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session)) {
            let work = self
                .reserve_member_runtime_reconciliation(&session, &agents_snapshot)
                .await?;
            drop(membership_guard);
            return self
                .complete_member_runtime_reconciliation(team_id, &user_id, session, work)
                .await;
        }

        let lock = self
            .ensure_session_locks
            .entry(team_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let ensure_guard = lock.lock().await;

        if let Some(session) = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session)) {
            let work = self
                .reserve_member_runtime_reconciliation(&session, &agents_snapshot)
                .await?;
            drop(membership_guard);
            drop(ensure_guard);
            return self
                .complete_member_runtime_reconciliation(team_id, &user_id, session, work)
                .await;
        }

        self.broadcast_session_status(
            &user_id,
            team_id,
            TeamSessionStatus::Starting,
            Some(TeamSessionPhase::LoadingTeam),
            |_| {},
        );

        self.broadcast_session_status(
            &user_id,
            team_id,
            TeamSessionStatus::Starting,
            Some(TeamSessionPhase::StartingBridge),
            |_| {},
        );

        let session = match TeamSession::start_with_prompt_dump(
            team,
            self.repo.clone(),
            self.broadcaster.clone(),
            self.backend_binary_path.clone(),
            self.task_manager.clone(),
            self.turn_port.clone(),
            self.cancellation_port.clone(),
            self.projection_store.clone(),
            user_id.clone(),
            self.self_ref.clone(),
            self.prompt_dump.clone(),
        )
        .await
        {
            Ok(session) => Arc::new(session.with_slash_command_port(self.slash_command_port.clone())),
            Err(e) => {
                self.broadcast_session_status(
                    &user_id,
                    team_id,
                    TeamSessionStatus::Failed,
                    Some(TeamSessionPhase::StartingBridge),
                    |p| {
                        p.error = Some(e.to_string());
                    },
                );
                return Err(e);
            }
        };

        self.broadcast_session_status(
            &user_id,
            team_id,
            TeamSessionStatus::Starting,
            Some(TeamSessionPhase::AttachingAgents),
            |_| {},
        );

        let service = self
            .self_ref
            .upgrade()
            .ok_or_else(|| TeamError::InvalidRequest("team service is shutting down".to_owned()))?;

        // Leader-only warmup: only the lead slot is attached at first start.
        // Teammates stay dormant (Absent in the registry) until a delivery
        // lazily wakes them (spec 5.1).
        let Some(leader) = agents_snapshot
            .iter()
            .find(|agent| agent.role == TeammateRole::Lead)
            .cloned()
        else {
            let error = TeamError::InvalidRequest("team has no lead agent".to_owned());
            self.broadcast_session_status(
                &user_id,
                team_id,
                TeamSessionStatus::Failed,
                Some(TeamSessionPhase::AttachingAgents),
                |p| p.error = Some(error.to_string()),
            );
            session.stop();
            return Err(error);
        };

        // Publish the session BEFORE attaching so the single attach path
        // (`attach_member_runtime`) observes it as the current published
        // session. Drop the startup guards before awaiting the attach: that
        // path re-acquires the membership lock (via `refresh_member_runtime_status`)
        // and the ensure lock (via `cleanup_stale_member_runtime_task` on
        // failure), so holding them here would deadlock. Concurrent ensures
        // that were blocked on membership_guard now observe the published
        // session and take the reconciliation path instead of cold-starting.
        let slow_monitor_handle = Self::spawn_slow_monitor(session.clone());
        let autonomy_handle = self.spawn_autonomy_watchdog(team_id.to_owned(), session.clone());
        let status_reconcile_handle = Self::spawn_status_reconcile(
            session.clone(),
            self.status_reconcile_tick_ms.load(Ordering::SeqCst).max(20),
        );
        let entry = SessionEntry {
            session: session.clone(),
            slow_monitor_handle,
            autonomy_handle,
            status_reconcile_handle,
        };
        self.sessions.insert(team_id.to_owned(), entry);
        drop(membership_guard);
        drop(ensure_guard);

        self.broadcast_agent_runtime_status(&user_id, team_id, &leader, TeamAgentRuntimeStatus::Pending, None);
        let leader_outcome = match session.member_runtimes().reserve_attach(&leader.slot_id, false) {
            ReserveAttach::Start(lease) => {
                attach_member_runtime(
                    Arc::clone(&service),
                    session.clone(),
                    user_id.clone(),
                    leader.clone(),
                    self.task_manager.clone(),
                    lease,
                    // Leader cold-start failure bubbles to a session-level Failed
                    // (full-screen card), not an inline per-member notice.
                    false,
                )
                .await
            }
            ReserveAttach::Join(waiter) | ReserveAttach::Removing(waiter) => waiter.wait().await,
            ReserveAttach::AlreadyReady => AttachOutcome::Ready,
            ReserveAttach::SessionStopped => AttachOutcome::SessionStopped,
        };

        match leader_outcome {
            AttachOutcome::Ready | AttachOutcome::Removed => {}
            AttachOutcome::Failed(failure) => {
                self.broadcast_session_status(
                    &user_id,
                    team_id,
                    TeamSessionStatus::Failed,
                    Some(TeamSessionPhase::AttachingAgents),
                    |p| p.error = Some(failure.public_reason.clone()),
                );
                session.stop();
                self.sessions.remove(team_id);
                return Err(TeamError::MemberRuntimeFailed {
                    team_id: team_id.to_owned(),
                    slot_id: leader.slot_id.clone(),
                    conversation_id: leader.conversation_id.clone(),
                    public_reason: failure.public_reason,
                });
            }
            AttachOutcome::SessionStopped => {
                session.stop();
                self.sessions.remove(team_id);
                return Err(TeamError::InvalidRequest(
                    "team session stopped during leader warmup".to_owned(),
                ));
            }
        }

        // Teammates start dormant; the leader's Ready was already broadcast by
        // its successful attach.
        for agent in agents_snapshot.iter().filter(|a| a.role != TeammateRole::Lead) {
            self.broadcast_agent_runtime_status(&user_id, team_id, agent, TeamAgentRuntimeStatus::Dormant, None);
        }

        self.broadcast_session_status(
            &user_id,
            team_id,
            TeamSessionStatus::Starting,
            Some(TeamSessionPhase::Recovering),
            |_| {},
        );

        if let Err(err) = session.try_start_recovery_drain("ensure_session_ready").await {
            warn!(
                team_id,
                error = %err,
                "team recovery scan failed after session ensure"
            );
        }

        self.broadcast_session_status(&user_id, team_id, TeamSessionStatus::Ready, None, |p| {
            p.server_count = Some(agents_snapshot.len());
        });

        Ok(())
    }

    async fn reserve_member_runtime_reconciliation(
        &self,
        session: &Arc<TeamSession>,
        agents: &[TeamAgent],
    ) -> Result<Vec<MemberRuntimeReconcileWork>, TeamError> {
        let scheduler_slots = session
            .scheduler()
            .list_agents()
            .await
            .into_iter()
            .map(|agent| agent.slot_id)
            .collect::<HashSet<_>>();
        let mut work = Vec::new();

        for agent in agents {
            if !scheduler_slots.contains(&agent.slot_id) {
                session.scheduler().add_agent(agent).await;
            }
            // P5-253 (#4352): never reconcile (and therefore never rebuild) a
            // runtime whose conversation turn is executing — the rebuild kills
            // that turn with `TeamMcpRebuild`. An ensure storm is a no-op for
            // busy members; the next ensure after the turn reconciles normally.
            if crate::session::conversation_turn_active(self.task_manager.as_ref(), &agent.conversation_id) {
                info!(
                    team_id = session.team_id(),
                    slot_id = agent.slot_id,
                    conversation_id = agent.conversation_id,
                    "team member runtime reconciliation skipped: conversation turn is active"
                );
                continue;
            }
            let snapshot = session.member_runtimes().snapshot(&agent.slot_id);
            // Skip dormant teammates: an Absent non-lead member was never
            // triggered, so a re-ensure (second warmupSession, model switch,
            // retry) must NOT wake it, or it would punch through lazy warmup
            // (spec 5.1). The leader, Ready-repair, Failed-retry, and in-flight
            // members still reconcile.
            if matches!(snapshot, MemberRuntimeSnapshot::Absent) && agent.role != TeammateRole::Lead {
                continue;
            }
            let reservation = match snapshot {
                MemberRuntimeSnapshot::Ready if self.task_manager.get_task(&agent.conversation_id).is_none() => {
                    session.member_runtimes().reserve_repair(&agent.slot_id)
                }
                MemberRuntimeSnapshot::Ready => ReserveAttach::AlreadyReady,
                _ => session.member_runtimes().reserve_attach(&agent.slot_id, true),
            };

            match reservation {
                ReserveAttach::Start(owner) => {
                    self.broadcast_agent_runtime_status(
                        session.user_id(),
                        session.team_id(),
                        agent,
                        TeamAgentRuntimeStatus::Pending,
                        None,
                    );
                    work.push(MemberRuntimeReconcileWork {
                        agent: agent.clone(),
                        waiter: owner.waiter(),
                        owner: Some(owner),
                    });
                }
                ReserveAttach::Join(waiter) | ReserveAttach::Removing(waiter) => {
                    info!(
                        team_id = session.team_id(),
                        slot_id = agent.slot_id,
                        conversation_id = agent.conversation_id,
                        operation_id = waiter.operation_id(),
                        generation = session.generation(),
                        duration_ms = 0,
                        error_classification = "none",
                        "team member runtime reconciliation waiting"
                    );
                    work.push(MemberRuntimeReconcileWork {
                        agent: agent.clone(),
                        waiter,
                        owner: None,
                    });
                }
                ReserveAttach::AlreadyReady => {}
                ReserveAttach::SessionStopped => {
                    return Err(TeamError::InvalidRequest(
                        "team session stopped during reconciliation reservation".to_owned(),
                    ));
                }
            }
        }
        Ok(work)
    }

    async fn complete_member_runtime_reconciliation(
        &self,
        team_id: &str,
        user_id: &str,
        session: Arc<TeamSession>,
        work: Vec<MemberRuntimeReconcileWork>,
    ) -> Result<(), TeamError> {
        // Session-level `Starting` is leader-scoped (spec 5.4/5.5): only a
        // leader (re)attach may raise the overlay. Reconciliation that touches
        // only teammates (Ready-repair, Failed-retry of a non-lead member) keeps
        // its progress inline via `agentRuntimeStatusChanged`.
        if work.iter().any(|item| item.agent.role == TeammateRole::Lead) {
            self.publish_member_runtime_starting_if_current(&session);
        }
        let mut waiters = Vec::with_capacity(work.len());
        for item in work {
            let waiter = item.waiter;
            if let Some(owner) = item.owner {
                tokio::spawn(attach_member_runtime(
                    self.self_ref
                        .upgrade()
                        .ok_or_else(|| TeamError::InvalidRequest("team service is shutting down".to_owned()))?,
                    Arc::clone(&session),
                    user_id.to_owned(),
                    item.agent.clone(),
                    self.task_manager.clone(),
                    owner,
                    // Reconciliation repairs runtimes without a fresh delivery to
                    // re-delegate; failures surface via runtime status only.
                    false,
                ));
            }
            waiters.push((item.agent, waiter));
        }

        let outcomes = futures_util::future::join_all(
            waiters
                .into_iter()
                .map(|(agent, waiter)| async move { (agent, waiter.wait().await) }),
        )
        .await;

        let membership_lock = self
            .add_agent_locks
            .entry(team_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _membership_guard = membership_lock.lock().await;
        let current_agents = match self.repo.get_team(user_id, team_id).await? {
            Some(row) => Team::from_row(&row)?.agents,
            None => return Err(TeamError::TeamNotFound(team_id.to_owned())),
        };
        let current_slots = current_agents
            .iter()
            .map(|agent| agent.slot_id.as_str())
            .collect::<HashSet<_>>();
        let current_session = self
            .sessions
            .get(team_id)
            .ok_or_else(|| TeamError::SessionNotFound(team_id.to_owned()))?;
        if !Arc::ptr_eq(&current_session.session, &session) {
            return Err(TeamError::SessionNotFound(team_id.to_owned()));
        }

        for (agent, outcome) in outcomes {
            if !current_slots.contains(agent.slot_id.as_str()) {
                continue;
            }
            match outcome {
                AttachOutcome::Ready | AttachOutcome::Removed => {}
                AttachOutcome::Failed(failure) => {
                    // Session-level Failed / the whole-team error are leader-scoped
                    // (spec 5.4/5.5): only a leader failure raises the full-screen
                    // failure card and blocks the team. A teammate reconciliation
                    // failure stays inline — its `agentRuntimeStatusChanged=failed`
                    // already fired in `attach_member_runtime` — and the team stays
                    // usable because the leader is ready. `ensure_session` (invoked
                    // on mount, model switches, and before sends via warmupSession)
                    // must not fail just because an unrelated teammate is broken.
                    if agent.role == TeammateRole::Lead {
                        self.broadcast_session_status(
                            user_id,
                            team_id,
                            TeamSessionStatus::Failed,
                            Some(TeamSessionPhase::AttachingAgents),
                            |payload| payload.error = Some(failure.public_reason.clone()),
                        );
                        return Err(TeamError::MemberRuntimeFailed {
                            team_id: team_id.to_owned(),
                            slot_id: agent.slot_id,
                            conversation_id: agent.conversation_id,
                            public_reason: failure.public_reason,
                        });
                    }
                }
                AttachOutcome::SessionStopped => {
                    return Err(TeamError::InvalidRequest(
                        "team session stopped during reconciliation".to_owned(),
                    ));
                }
            }
        }

        self.broadcast_session_status(user_id, team_id, TeamSessionStatus::Ready, None, |payload| {
            payload.server_count = Some(current_agents.len());
        });
        Ok(())
    }

    pub(crate) async fn cleanup_stale_member_runtime_task(
        &self,
        captured_session: &TeamSession,
        conversation_id: &str,
    ) {
        let lock = self
            .ensure_session_locks
            .entry(captured_session.team_id().to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _guard = lock.lock().await;
        if self
            .sessions
            .get(captured_session.team_id())
            .is_some_and(|entry| !std::ptr::eq(entry.session.as_ref(), captured_session))
        {
            return;
        }
        // P5-253 (#4352): a failed/stale attach must not tear down a runtime
        // that is currently executing a turn. Leave it live; the next attach
        // (or ensure) after the turn applies the config.
        if crate::session::conversation_turn_active(self.task_manager.as_ref(), conversation_id) {
            warn!(
                team_id = captured_session.team_id(),
                conversation_id, "stale member runtime cleanup skipped: conversation turn is active"
            );
            return;
        }
        self.task_manager
            .kill_and_wait(conversation_id, Some(AgentKillReason::TeamMcpRebuild))
            .await;
    }

    pub async fn get_conversation_config_options(
        &self,
        user_id: &str,
        team_id: &str,
        conversation_id: &str,
    ) -> Result<GetConfigOptionsResponse, TeamError> {
        let row = self.load_owned_team_row(user_id, team_id).await?;

        let team = Team::from_row(&row)?;
        let member = team
            .agents
            .iter()
            .find(|agent| agent.conversation_id == conversation_id)
            .ok_or_else(|| TeamError::AgentNotFound(conversation_id.to_owned()))?;
        self.config_preflight_gate(user_id, team_id, member)?;

        match self.conversation_port.get_config_options(conversation_id).await {
            Ok(response) => Ok(response),
            Err(TeamError::RuntimeNotReady { conversation_id }) => {
                Err(self.config_runtime_not_ready_recheck(user_id, team_id, member, conversation_id))
            }
            Err(error) => Err(error),
        }
    }

    pub async fn set_conversation_config_option(
        &self,
        user_id: &str,
        team_id: &str,
        conversation_id: &str,
        option_id: &str,
        request: SetConfigOptionRequest,
    ) -> Result<SetConfigOptionResponse, TeamError> {
        let row = self.load_owned_team_row(user_id, team_id).await?;
        let team = Team::from_row(&row)?;
        let member = team
            .agents
            .iter()
            .find(|agent| agent.conversation_id == conversation_id)
            .ok_or_else(|| TeamError::AgentNotFound(conversation_id.to_owned()))?;
        self.config_preflight_gate(user_id, team_id, member)?;

        let options = match self.conversation_port.get_config_options(conversation_id).await {
            Ok(options) => options,
            Err(TeamError::RuntimeNotReady { conversation_id }) => {
                return Err(self.config_runtime_not_ready_recheck(user_id, team_id, member, conversation_id));
            }
            Err(error) => return Err(error),
        };
        let is_global_mode = member.role == TeammateRole::Lead
            && options.config_options.iter().any(|option| {
                option.id == option_id && (option.category.as_deref() == Some("mode") || option.id == "mode")
            });
        if is_global_mode
            && let Some(starting_member) = team
                .agents
                .iter()
                .find(|agent| self.member_runtime_blocks_config_readonly(team_id, &agent.slot_id))
        {
            return Err(Self::member_runtime_starting_error(team_id, starting_member));
        }
        // Matches the frontend's own model-option lookup (category first, then a
        // literal `model` id), so both sides agree on which option is the model.
        let is_model_option = options.config_options.iter().any(|option| {
            option.id == option_id && (option.category.as_deref() == Some("model") || option.id == "model")
        });
        let slot_id = member.slot_id.clone();
        // Captured before the call moves `request`. This is the value to persist,
        // NOT the option's `current_value` in the response: a `PendingNextTurn`
        // confirmation deliberately still reads back the OLD value, so echoing the
        // readback would persist the model the user just switched away from.
        let requested_model = is_model_option.then(|| request.value.trim().to_owned());

        let response = match self
            .conversation_port
            .set_config_option(conversation_id, option_id, request)
            .await
        {
            Ok(response) => response,
            Err(TeamError::RuntimeNotReady { conversation_id }) => {
                return Err(self.config_runtime_not_ready_recheck(user_id, team_id, member, conversation_id));
            }
            Err(error) => return Err(error),
        };

        // The runtime accepted the switch, so the roster and the persisted
        // conversation state must follow — including for `PendingNextTurn`, where
        // the value governs from the next turn and would otherwise be lost on the
        // next rebuild. A persistence failure must NOT be reported as a failed
        // switch, because the switch already happened; log it and let the
        // session-start reconcile repair the roster.
        if let Some(model) = requested_model.filter(|value| !value.is_empty())
            && let Err(error) = self
                .persist_member_model_selection(
                    user_id,
                    team_id,
                    &slot_id,
                    &model,
                    ModelPersistTrigger::RuntimeConfirmed,
                )
                .await
        {
            warn!(
                team_id,
                slot_id,
                conversation_id,
                model,
                error = %error,
                "team member model switch applied but could not be persisted"
            );
        }

        Ok(response)
    }

    /// BUG-074: config-options preflight consistency check. The team-level
    /// `Ready` status only covers the leader; a member runtime whose task was
    /// evicted after a terminal ACP error stays `Ready` in the registry while
    /// `task_manager` no longer has its task, so config-options GET/PUT used
    /// to pass straight through to `ActiveAgentNotFound` (`TEAM_RUNTIME_NOT_READY`).
    /// This check repairs only a `Ready` member whose task is missing and leaves
    /// every other state with its existing behavior.
    fn ensure_member_runtime_consistent_for_config(
        &self,
        user_id: &str,
        team_id: &str,
        member: &TeamAgent,
    ) -> ConfigMemberRuntimePreflight {
        let Some(session) = self.get_published_session(team_id) else {
            return ConfigMemberRuntimePreflight::Ready;
        };
        // Keep the published-session map guard alive across the snapshot,
        // reservation, Pending broadcast and attach spawn. That serializes the
        // repair with session removal/replacement (`stop_session_unchecked`
        // removes from `sessions` first), so a stopped or replaced session is
        // never repaired after the fact.
        self.with_published_session(&session, |published_session| {
            self.config_preflight_in_published_session(user_id, team_id, member, published_session, &session)
        })
        .unwrap_or(ConfigMemberRuntimePreflight::RuntimeNotReady)
    }

    fn config_preflight_in_published_session(
        &self,
        user_id: &str,
        team_id: &str,
        member: &TeamAgent,
        published_session: &TeamSession,
        session: &Arc<TeamSession>,
    ) -> ConfigMemberRuntimePreflight {
        let slot_id = &member.slot_id;
        let snapshot = published_session.member_runtimes().snapshot(slot_id);
        match snapshot {
            MemberRuntimeSnapshot::SessionStopped => return ConfigMemberRuntimePreflight::RuntimeNotReady,
            MemberRuntimeSnapshot::Attaching { .. } | MemberRuntimeSnapshot::Removing { .. } => {
                return ConfigMemberRuntimePreflight::Repairing;
            }
            MemberRuntimeSnapshot::Ready => {
                if Self::runtime_constraint_is_starting(published_session, slot_id) {
                    return ConfigMemberRuntimePreflight::Repairing;
                }
                if self.task_manager.get_task(&member.conversation_id).is_some() {
                    return ConfigMemberRuntimePreflight::Ready;
                }
            }
            MemberRuntimeSnapshot::Absent | MemberRuntimeSnapshot::Failed { .. } => {
                if Self::runtime_constraint_is_starting(published_session, slot_id) {
                    return ConfigMemberRuntimePreflight::Repairing;
                }
                return ConfigMemberRuntimePreflight::Ready;
            }
        }

        let Some(service) = self.self_ref.upgrade() else {
            return ConfigMemberRuntimePreflight::RuntimeNotReady;
        };
        // Config preflight must never resurrect a member removed while the
        // request was in flight: only a still-Ready slot may start a repair.
        match published_session.member_runtimes().reserve_repair_ready_only(slot_id) {
            ReserveAttach::Start(lease) => {
                self.broadcast_agent_runtime_status(user_id, team_id, member, TeamAgentRuntimeStatus::Pending, None);
                spawn_attach_agent_process_bg(
                    service,
                    Arc::clone(session),
                    user_id.to_owned(),
                    member.clone(),
                    self.task_manager.clone(),
                    ReserveAttach::Start(lease),
                    false,
                );
                ConfigMemberRuntimePreflight::Repairing
            }
            ReserveAttach::Join(_) | ReserveAttach::Removing(_) => ConfigMemberRuntimePreflight::Repairing,
            ReserveAttach::AlreadyReady => ConfigMemberRuntimePreflight::Ready,
            ReserveAttach::SessionStopped => ConfigMemberRuntimePreflight::RuntimeNotReady,
        }
    }

    fn config_preflight_gate(&self, user_id: &str, team_id: &str, member: &TeamAgent) -> Result<(), TeamError> {
        match self.ensure_member_runtime_consistent_for_config(user_id, team_id, member) {
            ConfigMemberRuntimePreflight::Ready => Ok(()),
            ConfigMemberRuntimePreflight::Repairing => Err(Self::member_runtime_starting_error(team_id, member)),
            ConfigMemberRuntimePreflight::RuntimeNotReady => Err(TeamError::RuntimeNotReady {
                conversation_id: member.conversation_id.clone(),
            }),
        }
    }

    fn config_runtime_not_ready_recheck(
        &self,
        user_id: &str,
        team_id: &str,
        member: &TeamAgent,
        conversation_id: String,
    ) -> TeamError {
        match self.ensure_member_runtime_consistent_for_config(user_id, team_id, member) {
            ConfigMemberRuntimePreflight::Repairing => Self::member_runtime_starting_error(team_id, member),
            ConfigMemberRuntimePreflight::Ready | ConfigMemberRuntimePreflight::RuntimeNotReady => {
                TeamError::RuntimeNotReady { conversation_id }
            }
        }
    }

    /// Read-only variant used by the leader global-mode gate: it must not start
    /// a repair for unrelated members.
    fn member_runtime_blocks_config_readonly(&self, team_id: &str, slot_id: &str) -> bool {
        if self.member_runtime_is_starting(team_id, slot_id) {
            return true;
        }
        self.sessions.get(team_id).is_some_and(|entry| {
            matches!(
                entry.session.member_runtimes().snapshot(slot_id),
                MemberRuntimeSnapshot::Attaching { .. } | MemberRuntimeSnapshot::Removing { .. }
            )
        })
    }

    fn member_runtime_is_starting(&self, team_id: &str, slot_id: &str) -> bool {
        self.sessions
            .get(team_id)
            .is_some_and(|entry| Self::runtime_constraint_is_starting(&entry.session, slot_id))
    }

    fn runtime_constraint_is_starting(session: &TeamSession, slot_id: &str) -> bool {
        session
            .work_coordinator()
            .slot_snapshot(slot_id)
            .is_some_and(|snapshot| matches!(snapshot.runtime_constraint, RuntimeConstraint::Starting { .. }))
    }

    fn member_runtime_starting_error(team_id: &str, member: &TeamAgent) -> TeamError {
        TeamError::MemberRuntimeStarting {
            team_id: team_id.to_owned(),
            slot_id: member.slot_id.clone(),
            conversation_id: member.conversation_id.clone(),
        }
    }

    fn broadcast_session_status<F>(
        &self,
        user_id: &str,
        team_id: &str,
        status: TeamSessionStatus,
        phase: Option<TeamSessionPhase>,
        customize: F,
    ) where
        F: FnOnce(&mut TeamSessionStatusPayload),
    {
        let mut payload = TeamSessionStatusPayload {
            team_id: team_id.to_owned(),
            status,
            phase,
            server_count: None,
            error: None,
        };
        customize(&mut payload);
        // Session-level status drives the full-screen warmup overlay (leader-only,
        // spec 5.4/5.5). This is a low-volume lifecycle boundary per team, so log
        // at info for production diagnosability — the reason is already the
        // sanitized public failure text, never a raw payload.
        info!(
            team_id = %payload.team_id,
            status = ?payload.status,
            phase = ?payload.phase,
            server_count = ?payload.server_count,
            error = payload.error.as_deref().unwrap_or(""),
            "team session status broadcast"
        );
        // Keep per-user scoping so the overlay event reaches only the owning
        // user's WebSocket subscribers.
        let mut value = serde_json::to_value(payload).expect("serialize team session status payload");
        value["user_id"] = serde_json::Value::String(user_id.to_owned());
        let event = WebSocketMessage::new(TEAM_SESSION_STATUS_CHANGED_EVENT, value);
        self.broadcaster.broadcast(event);
    }

    /// BUG-193: periodically reconcile each slot's display status against the
    /// live conversation probe (CLI-initiated turns and live background work).
    fn spawn_status_reconcile(session: Arc<TeamSession>, interval_ms: u64) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(interval_ms.max(20)));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                session.scheduler().reconcile_turn_activity_statuses().await;
            }
        })
    }

    fn spawn_slow_monitor(session: Arc<TeamSession>) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let snapshot = session.work_coordinator().snapshot();
                session.team_run_manager().publish_snapshot_update(&snapshot);
            }
        })
    }

    fn broadcast_team_created(&self, user_id: &str, team_id: &str, team_name: &str) {
        info!(team_id = %team_id, event_name = TEAM_CREATED_EVENT, "team event broadcast");
        self.broadcaster.broadcast(WebSocketMessage::new(
            TEAM_CREATED_EVENT,
            serde_json::json!({ "user_id": user_id, "team_id": team_id, "team_name": team_name }),
        ));
        self.broadcast_team_list_changed(user_id, team_id, "created");
    }

    fn broadcast_team_removed(&self, user_id: &str, team_id: &str) {
        info!(team_id = %team_id, event_name = TEAM_REMOVED_EVENT, "team event broadcast");
        self.broadcaster.broadcast(WebSocketMessage::new(
            TEAM_REMOVED_EVENT,
            serde_json::json!({ "user_id": user_id, "team_id": team_id }),
        ));
        self.broadcast_team_list_changed(user_id, team_id, "removed");
    }

    fn broadcast_team_renamed(&self, user_id: &str, team_id: &str, team_name: &str) {
        info!(team_id = %team_id, event_name = TEAM_RENAMED_EVENT, "team event broadcast");
        self.broadcaster.broadcast(WebSocketMessage::new(
            TEAM_RENAMED_EVENT,
            serde_json::json!({ "user_id": user_id, "team_id": team_id, "team_name": team_name }),
        ));
        self.broadcast_team_list_changed(user_id, team_id, "renamed");
    }

    fn broadcast_team_list_changed(&self, user_id: &str, team_id: &str, action: &str) {
        info!(team_id = %team_id, event_name = crate::events::TEAM_LIST_CHANGED_EVENT, action, "team event broadcast");
        self.broadcaster.broadcast(WebSocketMessage::new(
            crate::events::TEAM_LIST_CHANGED_EVENT,
            serde_json::json!({ "user_id": user_id, "team_id": team_id, "action": action }),
        ));
    }

    pub(crate) fn broadcast_agent_runtime_status(
        &self,
        user_id: &str,
        team_id: &str,
        agent: &TeamAgent,
        status: TeamAgentRuntimeStatus,
        error: Option<String>,
    ) {
        TeamEventEmitter::new(team_id.to_owned(), user_id.to_owned(), self.broadcaster.clone())
            .broadcast_agent_runtime_status(agent, status, error);
    }

    /// Register an event loop for an attaching agent.
    ///
    /// Called from `attach_member_runtime` (the single attach path used by
    /// leader cold-start, reconciliation, `add_agent`, `spawn_agent`, and lazy
    /// wakeup) after the agent process warms up, so it gets its own drain loop.
    pub(crate) fn register_event_loop(
        &self,
        session: &Arc<TeamSession>,
        slot_id: &str,
    ) -> Result<bool, EventLoopRegistrationError> {
        let registry = session.event_loops();

        let ctx = AgentLoopContext {
            team_id: session.team_id().to_owned(),
            slot_id: slot_id.to_owned(),
            user_id: session.user_id().to_owned(),
            session: session.clone(),
            scheduler: session.scheduler().clone(),
            mailbox: session.mailbox().clone(),
            turn_port: self.turn_port.clone(),
            registry: registry.clone(),
        };
        match registry.spawn(slot_id, ctx) {
            Ok(()) => {
                info!(
                    team_id = session.team_id(),
                    slot_id,
                    generation = session.generation(),
                    "agent event loop registered"
                );
                Ok(true)
            }
            Err(EventLoopRegistrationError::Duplicate) => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub async fn get_session_user_id(&self, team_id: &str) -> Option<String> {
        self.sessions.get(team_id).map(|e| e.session.user_id().to_owned())
    }

    /// REQ-026: the currently published session for a team, used by the
    /// acceptance watchdog to reach the session's own wake/notify helpers.
    pub(crate) fn get_published_session(&self, team_id: &str) -> Option<Arc<TeamSession>> {
        self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session))
    }

    pub(crate) fn capture_published_session(&self, expected: &TeamSession) -> Option<Arc<TeamSession>> {
        self.sessions
            .get(expected.team_id())
            .and_then(|entry| std::ptr::eq(entry.session.as_ref(), expected).then(|| Arc::clone(&entry.session)))
    }

    /// Run a synchronous side effect only while `expected` is still the
    /// published session. Keeping the map guard alive through `action`
    /// serializes the effect with session removal/replacement.
    pub(crate) fn with_published_session<R>(
        &self,
        expected: &TeamSession,
        action: impl FnOnce(&TeamSession) -> R,
    ) -> Option<R> {
        let entry = self.sessions.get(expected.team_id())?;
        std::ptr::eq(entry.session.as_ref(), expected).then(|| action(&entry.session))
    }

    pub(crate) fn publish_member_runtime_ready_if_current(&self, expected: &TeamSession, agent: &TeamAgent) -> bool {
        self.with_published_session(expected, |_| {
            self.broadcast_agent_runtime_status(
                expected.user_id(),
                expected.team_id(),
                agent,
                TeamAgentRuntimeStatus::Ready,
                None,
            );
        })
        .is_some()
    }

    pub(crate) fn publish_member_runtime_starting_if_current(&self, expected: &TeamSession) -> bool {
        self.with_published_session(expected, |_| {
            self.broadcast_session_status(
                expected.user_id(),
                expected.team_id(),
                TeamSessionStatus::Starting,
                Some(TeamSessionPhase::AttachingAgents),
                |_| {},
            );
        })
        .is_some()
    }

    pub(crate) fn publish_member_runtime_failed_if_current(&self, expected: &TeamSession, reason: &str) -> bool {
        self.with_published_session(expected, |_| {
            self.broadcast_session_status(
                expected.user_id(),
                expected.team_id(),
                TeamSessionStatus::Failed,
                Some(TeamSessionPhase::AttachingAgents),
                |payload| payload.error = Some(reason.to_owned()),
            );
        })
        .is_some()
    }

    pub(crate) async fn refresh_member_runtime_status(&self, expected: &TeamSession) {
        let membership_lock = self
            .add_agent_locks
            .entry(expected.team_id().to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _membership_guard = membership_lock.lock().await;
        let Ok(Some(row)) = self.repo.get_team(expected.user_id(), expected.team_id()).await else {
            return;
        };
        let Ok(team) = Team::from_row(&row) else {
            return;
        };

        // Session-level status is leader-scoped: "Ready = leader ready = team
        // usable" (spec 5.2). It drives the full-screen warmup overlay, which
        // must reflect the leader only (spec 5.4/5.5). Teammate runtimes
        // (dormant/pending/ready/failed) are surfaced per-member via
        // `agentRuntimeStatusChanged` and must NOT flip the session status, or
        // the overlay would resurface on lazy wakeup / add-member and a teammate
        // failure would raise the full-screen failure card.
        let Some(leader) = team.agents.iter().find(|agent| agent.role == TeammateRole::Lead) else {
            // No lead in the roster is a malformed team; bootstrap already
            // reports it. Nothing to publish here.
            return;
        };

        match expected.member_runtimes().snapshot(&leader.slot_id) {
            MemberRuntimeSnapshot::Ready => {
                let _ = self.with_published_session(expected, |_| {
                    self.broadcast_session_status(
                        expected.user_id(),
                        expected.team_id(),
                        TeamSessionStatus::Ready,
                        None,
                        |payload| {
                            payload.server_count = Some(team.agents.len());
                        },
                    );
                });
            }
            MemberRuntimeSnapshot::Failed { failure, .. } => {
                self.publish_member_runtime_failed_if_current(expected, &failure.public_reason);
            }
            // An in-flight leader attach/remove (cold start, repair, retry) is
            // the only case that legitimately raises the overlay again. The lead
            // cannot be removed, so `Removing` is defensive.
            MemberRuntimeSnapshot::Attaching { .. } | MemberRuntimeSnapshot::Removing { .. } => {
                self.publish_member_runtime_starting_if_current(expected);
            }
            // The leader is attached at bootstrap and never dormant in steady
            // state; treat a stray Absent defensively as in-flight rather than
            // prematurely declaring Ready.
            MemberRuntimeSnapshot::Absent => {
                self.publish_member_runtime_starting_if_current(expected);
            }
            MemberRuntimeSnapshot::SessionStopped => {}
        }
    }

    pub async fn get_run_state(&self, user_id: &str, team_id: &str) -> Result<TeamRunStateResponse, TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        let session = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session));
        let Some(session) = session else {
            return Ok(TeamRunStateResponse {
                session_generation: None,
                active_run: None,
                slot_work: Vec::new(),
            });
        };
        let snapshot = session.work_coordinator().snapshot();
        let active_run = session.team_run_manager().current_payload(&snapshot).filter(|run| {
            matches!(
                run.status,
                aionui_api_types::TeamRunStatus::Accepted
                    | aionui_api_types::TeamRunStatus::Running
                    | aionui_api_types::TeamRunStatus::Cancelling
            )
        });
        let slot_work = snapshot.slots.iter().map(TeamRunManager::slot_payload).collect();
        Ok(TeamRunStateResponse {
            session_generation: Some(snapshot.session_generation),
            active_run,
            slot_work,
        })
    }

    pub fn get_session_scheduler(&self, team_id: &str) -> Option<Arc<crate::scheduler::TeammateManager>> {
        self.sessions.get(team_id).map(|e| e.session.scheduler().clone())
    }

    pub async fn resolve_team_tool_context(
        &self,
        user_id: &str,
        conversation_id: &str,
    ) -> Result<ResolvedTeamToolContext, TeamToolErrorPayload> {
        let Some(binding_lookup) = self
            .conversation_port
            .lookup_team_binding_by_conversation(conversation_id)
            .await
            .map_err(|error| error_payload(TeamToolErrorCode::RuntimeContextMissing, error.to_string()))?
        else {
            return Err(error_payload(
                TeamToolErrorCode::ConversationNotFound,
                "conversation not found",
            ));
        };

        if binding_lookup.user_id != user_id {
            return Err(error_payload(
                TeamToolErrorCode::PermissionDenied,
                "conversation does not belong to user",
            ));
        }

        let Some(team_id) = binding_lookup.team_id.clone() else {
            return Ok(ResolvedTeamToolContext {
                response: TeamToolContextResponse {
                    in_team: false,
                    conversation_id: conversation_id.to_owned(),
                    team_id: None,
                    team_name: None,
                    slot_id: None,
                    role: None,
                    agent_name: None,
                    transport: None,
                    allowed_tools: Vec::new(),
                },
                context: None,
            });
        };

        let team_row = self
            .repo
            .get_team(user_id, &team_id)
            .await
            .map_err(|error| error_payload(TeamToolErrorCode::RuntimeContextMissing, error.to_string()))?
            .ok_or_else(|| error_payload(TeamToolErrorCode::TeamNotFound, "team not found"))?;

        let binding = TeamSessionBinding {
            team_id: team_id.clone(),
            slot_id: binding_lookup.slot_id,
            role: binding_lookup.role,
            runtime_seed: Default::default(),
            mcp: None,
        };
        let agents: Vec<crate::types::TeamAgent> = serde_json::from_str(&team_row.agents)
            .map_err(|error| error_payload(TeamToolErrorCode::RuntimeContextMissing, error.to_string()))?;
        let agent = agent_for_conversation(&agents, conversation_id, &binding)?;
        let context = crate::tool_executor::TeamToolContext {
            team_id: team_id.clone(),
            caller_slot_id: agent.slot_id.clone(),
            caller_role: agent.role,
            user_id: Some(user_id.to_owned()),
            conversation_id: Some(conversation_id.to_owned()),
            transport: TeamToolTransport::CliAssumed,
        };
        let allowed_tools = aionui_api_types::team_tool_descriptors_for_role(role_to_tool_role(agent.role))
            .into_iter()
            .map(|descriptor| descriptor.name)
            .collect::<Vec<_>>();
        Ok(ResolvedTeamToolContext {
            response: TeamToolContextResponse {
                in_team: true,
                conversation_id: conversation_id.to_owned(),
                team_id: Some(team_id),
                team_name: Some(team_row.name),
                slot_id: Some(agent.slot_id.clone()),
                role: Some(role_to_tool_role(agent.role)),
                agent_name: Some(agent.name.clone()),
                transport: Some(TeamToolTransport::CliAssumed),
                allowed_tools,
            },
            context: Some(context),
        })
    }

    pub async fn execute_team_tool(
        &self,
        context: &crate::tool_executor::TeamToolContext,
        call: TeamToolCall,
    ) -> Result<serde_json::Value, TeamToolErrorPayload> {
        let scheduler = self
            .get_session_scheduler(&context.team_id)
            .ok_or_else(|| error_payload(TeamToolErrorCode::TeamNotFound, "active team session not found"))?;
        execute_with_scheduler(&scheduler, &self.self_ref, context, call).await
    }

    #[cfg(test)]
    fn session_has_slow_monitor(&self, team_id: &str) -> bool {
        self.sessions
            .get(team_id)
            .map(|entry| !entry.slow_monitor_handle.is_finished())
            .unwrap_or(false)
    }

    #[cfg(test)]
    fn session_count_for_test(&self) -> usize {
        self.sessions.len()
    }

    pub async fn stop_session(&self, user_id: &str, team_id: &str) -> Result<(), TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        self.stop_session_unchecked(team_id);
        Ok(())
    }

    pub fn stop_sessions_for_user(&self, user_id: &str) -> usize {
        let team_ids: Vec<String> = self
            .sessions
            .iter()
            .filter(|entry| entry.session.user_id() == user_id)
            .map(|entry| entry.key().clone())
            .collect();
        let stopped = team_ids.len();
        for team_id in team_ids {
            self.stop_session_unchecked(&team_id);
        }
        stopped
    }

    fn stop_session_unchecked(&self, team_id: &str) {
        if let Some((_, entry)) = self.sessions.remove(team_id) {
            // Dropping the entry aborts the slow + autonomy monitors.
            entry.session.stop();
        }
    }

    pub async fn cleanup_idle_team_runtime_tasks(
        &self,
        idle_conversation_ids: Vec<String>,
        active_leases: &ActiveLeaseRegistry,
        idle_threshold_ms: TimestampMs,
    ) -> Vec<String> {
        if idle_conversation_ids.is_empty() {
            return Vec::new();
        }

        let idle_conversation_set: HashSet<String> = idle_conversation_ids.iter().cloned().collect();
        let now = now_ms();
        let mut handled_conversations = HashSet::new();
        let mut cleanup_teams = Vec::new();

        for entry in self.sessions.iter() {
            let team_id = entry.key().clone();
            let session = Arc::clone(&entry.session);
            let agents = session.scheduler().list_agents().await;
            let matched_idle_count = agents
                .iter()
                .filter(|agent| idle_conversation_set.contains(&agent.conversation_id))
                .count();
            if matched_idle_count == 0 {
                continue;
            }

            for agent in &agents {
                handled_conversations.insert(agent.conversation_id.clone());
            }

            if self.autonomy_protects_team_from_idle_cleanup(&session).await {
                debug!(
                    team_id,
                    matched_idle_count, "team idle cleanup skipped because auto-continue is pending"
                );
                continue;
            }

            if session.team_run_manager().current_active_run_id().is_some() {
                debug!(
                    team_id,
                    matched_idle_count, "team idle cleanup skipped because team run is active"
                );
                continue;
            }

            if agents
                .iter()
                .any(|agent| active_leases.active_until(&agent.conversation_id).is_some())
            {
                debug!(
                    team_id,
                    matched_idle_count, "team idle cleanup skipped because at least one member has an active lease"
                );
                continue;
            }

            if !agents.iter().all(|agent| {
                self.task_manager
                    .get_task(&agent.conversation_id)
                    .map(|task| is_idle_collectable_team_member(&task, now, idle_threshold_ms))
                    .unwrap_or(true)
            }) {
                debug!(
                    team_id,
                    matched_idle_count, "team idle cleanup skipped because at least one member runtime task is active"
                );
                continue;
            }

            cleanup_teams.push((team_id, agents, matched_idle_count));
        }

        for (team_id, agents, matched_idle_count) in cleanup_teams {
            info!(
                team_id,
                matched_idle_count,
                member_count = agents.len(),
                "team idle cleanup stopping idle team session"
            );
            info!(team_id, reason = "idle_cleanup", "broadcasting team session stopped");
            if let Some(entry) = self.sessions.get(&team_id) {
                self.broadcast_session_status(
                    entry.session.user_id(),
                    &team_id,
                    TeamSessionStatus::Stopped,
                    None,
                    |_| {},
                );
            }
            self.stop_session_unchecked(&team_id);
            for agent in agents {
                self.task_manager
                    .kill_and_wait(&agent.conversation_id, Some(AgentKillReason::IdleTimeout))
                    .await;
            }
        }

        idle_conversation_ids
            .into_iter()
            .filter(|conversation_id| !handled_conversations.contains(conversation_id))
            .collect()
    }

    pub async fn send_message(
        &self,
        user_id: &str,
        team_id: &str,
        content: &str,
        files: Option<Vec<ChatFileRef>>,
    ) -> Result<TeamRunAckResponse, TeamError> {
        self.send_message_with_mentions(user_id, team_id, content, files, &[])
            .await
    }

    /// Send a user message to the team lead's mailbox with an optional list of
    /// mentioned team-member slot ids (REQ-027 option A). Invalid mentions fail
    /// the whole send before anything is written (atomic, HTTP 400).
    pub async fn send_message_with_mentions(
        &self,
        user_id: &str,
        team_id: &str,
        content: &str,
        files: Option<Vec<ChatFileRef>>,
        mentions: &[String],
    ) -> Result<TeamRunAckResponse, TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        self.ensure_session_inner(team_id, Some(user_id)).await?;
        self.resume_autonomy_for_user_message(user_id, team_id).await;
        let (content, files) = self.resolve_message_attachments(user_id, content, files).await?;
        let session = self.published_session(team_id)?;
        session.send_message_with_mentions(&content, files, mentions).await
    }

    pub async fn send_message_to_agent(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
        content: &str,
        files: Option<Vec<ChatFileRef>>,
    ) -> Result<TeamRunAckResponse, TeamError> {
        self.send_message_to_agent_with_mentions(user_id, team_id, slot_id, content, files, &[])
            .await
    }

    /// Send a user message directly to a specific agent's mailbox with an
    /// optional list of mentioned team-member slot ids (REQ-027 option A).
    pub async fn send_message_to_agent_with_mentions(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
        content: &str,
        files: Option<Vec<ChatFileRef>>,
        mentions: &[String],
    ) -> Result<TeamRunAckResponse, TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        self.ensure_session_inner(team_id, Some(user_id)).await?;
        self.resume_autonomy_for_user_message(user_id, team_id).await;
        let (content, files) = self.resolve_message_attachments(user_id, content, files).await?;
        let session = self.published_session(team_id)?;
        session
            .send_message_to_agent_with_mentions(slot_id, &content, files, mentions)
            .await
    }

    pub async fn interrupt_agent(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
        request: InterruptTeamAgentRequest,
    ) -> Result<TeamInterruptAgentResponse, TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        self.ensure_session_inner(team_id, Some(user_id)).await?;
        let (message, files) = self
            .resolve_message_attachments(user_id, &request.message, request.files)
            .await?;
        self.published_session(team_id)?
            .interrupt_agent_from_user(slot_id, &message, files, request.reason, request.queued_policy)
            .await
    }

    fn published_session(&self, team_id: &str) -> Result<Arc<TeamSession>, TeamError> {
        self.sessions
            .get(team_id)
            .map(|entry| Arc::clone(&entry.session))
            .ok_or_else(|| TeamError::SessionNotFound(team_id.to_owned()))
    }

    pub(crate) async fn peek_agent_messages(
        &self,
        team_id: &str,
        slot_id: &str,
    ) -> Result<crate::session::AgentInboxPeek, TeamError> {
        self.published_session(team_id)?.peek_agent_messages(slot_id).await
    }

    pub(crate) async fn observe_agent_messages(
        &self,
        team_id: &str,
        slot_id: &str,
        expected_batch_id: &str,
        message_ids: &[String],
    ) -> Result<ObserveMessagesResult, TeamError> {
        self.published_session(team_id)?
            .observe_agent_messages(slot_id, expected_batch_id, message_ids)
            .await
    }

    /// Resolve a send's attachments to absolute paths and re-inline them into
    /// the content (`[[AION_FILES]]` form) at the team send boundary. Atomic;
    /// empty/absent `files` is a no-op needing no project service.
    async fn resolve_message_attachments(
        &self,
        user_id: &str,
        content: &str,
        files: Option<Vec<ChatFileRef>>,
    ) -> Result<(String, Option<Vec<String>>), TeamError> {
        let files = match files {
            Some(files) if !files.is_empty() => files,
            _ => return Ok((content.to_owned(), None)),
        };
        let project = self
            .project_service
            .read()
            .ok()
            .and_then(|guard| guard.clone())
            .ok_or_else(|| {
                TeamError::InvalidRequest("project service unavailable; cannot resolve file attachments".into())
            })?;
        let upload_root = std::env::temp_dir().join("aionui");
        let resolved = project
            .resolve_chat_message(user_id, content, &files, &upload_root)
            .await
            .map_err(|err| TeamError::InvalidRequest(err.to_string()))?;
        Ok((resolved.content, Some(resolved.files)))
    }

    /// Directed retry/wakeup for a single member runtime (dormant or failed),
    /// reusing the one attach path. Backs the send-box "retry start" entry.
    /// `reserve_attach(slot, true)` retries a `Failed` member; a dormant
    /// (`Absent`) member is attached fresh. Non-blocking: the attach runs in
    /// the background and any preserved unread mailbox rows are re-drained by
    /// the member's event loop via `reconcile_mailbox`.
    pub async fn attach_agent_runtime(&self, user_id: &str, team_id: &str, slot_id: &str) -> Result<(), TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        self.ensure_session_inner(team_id, Some(user_id)).await?;
        let session = {
            let entry = self
                .sessions
                .get(team_id)
                .ok_or_else(|| TeamError::SessionNotFound(team_id.into()))?;
            Arc::clone(&entry.session)
        };
        let agent = session.scheduler().get_agent(slot_id).await?;
        let service = self
            .self_ref
            .upgrade()
            .ok_or_else(|| TeamError::InvalidRequest("team service is shutting down".to_owned()))?;
        let reservation = session.member_runtimes().reserve_attach(slot_id, true);
        self.broadcast_agent_runtime_status(user_id, team_id, &agent, TeamAgentRuntimeStatus::Pending, None);
        spawn_attach_agent_process_bg(
            service,
            Arc::clone(&session),
            user_id.to_owned(),
            agent,
            self.task_manager.clone(),
            reservation,
            // Directed user retry: failures surface inline, do not wake the leader.
            false,
        );
        Ok(())
    }

    /// Force-rebuild one team member runtime while preserving its conversation
    /// and resume anchor. This waits for the shared attach path to reach a
    /// terminal outcome so callers only receive success once the runtime is
    /// ready.
    pub async fn restart_agent_runtime(&self, user_id: &str, team_id: &str, slot_id: &str) -> Result<(), TeamError> {
        self.restart_agent_runtime_inner(user_id, team_id, slot_id, false).await
    }

    pub(crate) async fn restart_agent_runtime_for_mcp_refresh(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
    ) -> Result<(), TeamError> {
        self.restart_agent_runtime_inner(user_id, team_id, slot_id, true).await
    }

    async fn restart_agent_runtime_inner(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
        allow_queued: bool,
    ) -> Result<(), TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;
        let requested_agent = team
            .agents
            .iter()
            .find(|agent| agent.slot_id == slot_id)
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        if allow_queued {
            self.ensure_session_inner(team_id, Some(user_id)).await?;
        }
        let session = {
            let entry = self.sessions.get(team_id).ok_or_else(|| TeamError::RuntimeNotReady {
                conversation_id: requested_agent.conversation_id.clone(),
            })?;
            Arc::clone(&entry.session)
        };
        let agent = session.scheduler().get_agent(slot_id).await?;
        let service = self
            .self_ref
            .upgrade()
            .ok_or_else(|| TeamError::InvalidRequest("team service is shutting down".to_owned()))?;
        let busy_error = || TeamError::MemberBusy {
            team_id: team_id.to_owned(),
            slot_id: slot_id.to_owned(),
            conversation_id: agent.conversation_id.clone(),
        };
        if !allow_queued {
            match session.member_runtimes().snapshot(slot_id) {
                MemberRuntimeSnapshot::Ready => {}
                MemberRuntimeSnapshot::Attaching { .. } => {
                    return Err(TeamError::MemberRuntimeStarting {
                        team_id: team_id.to_owned(),
                        slot_id: slot_id.to_owned(),
                        conversation_id: agent.conversation_id.clone(),
                    });
                }
                MemberRuntimeSnapshot::Removing { .. } => {
                    return Err(TeamError::InvalidRequest(format!(
                        "team member runtime is being removed: {slot_id}"
                    )));
                }
                MemberRuntimeSnapshot::Absent
                | MemberRuntimeSnapshot::Failed { .. }
                | MemberRuntimeSnapshot::SessionStopped => {
                    return Err(TeamError::RuntimeNotReady {
                        conversation_id: agent.conversation_id.clone(),
                    });
                }
            }
        }
        let restart_gate = if allow_queued {
            session.work_coordinator().begin_mcp_runtime_restart(slot_id)
        } else {
            session.work_coordinator().begin_runtime_restart(slot_id)
        }
        .map_err(|rejection| match rejection {
            RuntimeRestartRejection::Busy => busy_error(),
            RuntimeRestartRejection::Removing => {
                TeamError::InvalidRequest(format!("team member runtime is being removed: {slot_id}"))
            }
            RuntimeRestartRejection::SessionStopped => TeamError::SessionNotFound(team_id.to_owned()),
        })?;

        let lease = match session.member_runtimes().reserve_restart(slot_id) {
            ReserveAttach::Start(lease) => lease,
            ReserveAttach::Join(_) | ReserveAttach::AlreadyReady => {
                session.work_coordinator().abort_runtime_restart(slot_id, &restart_gate);
                return Err(busy_error());
            }
            ReserveAttach::Removing(_) => {
                session.work_coordinator().abort_runtime_restart(slot_id, &restart_gate);
                return Err(TeamError::InvalidRequest(format!(
                    "team member runtime is being removed: {slot_id}"
                )));
            }
            ReserveAttach::SessionStopped => {
                session.work_coordinator().abort_runtime_restart(slot_id, &restart_gate);
                return Err(TeamError::SessionNotFound(team_id.to_owned()));
            }
        };

        self.broadcast_agent_runtime_status(user_id, team_id, &agent, TeamAgentRuntimeStatus::Pending, None);
        info!(
            team_id,
            slot_id,
            conversation_id = agent.conversation_id,
            "team member runtime restart requested"
        );
        match attach_member_runtime_restart(
            service,
            Arc::clone(&session),
            user_id.to_owned(),
            agent.clone(),
            self.task_manager.clone(),
            lease,
            false,
        )
        .await
        {
            AttachOutcome::Ready => Ok(()),
            AttachOutcome::Failed(failure) => Err(TeamError::MemberRuntimeFailed {
                team_id: team_id.to_owned(),
                slot_id: slot_id.to_owned(),
                conversation_id: agent.conversation_id,
                public_reason: failure.public_reason,
            }),
            AttachOutcome::Removed => Err(TeamError::AgentNotFound(slot_id.to_owned())),
            AttachOutcome::SessionStopped => Err(TeamError::SessionNotFound(team_id.to_owned())),
        }
    }

    /// Reset one team member's ACP resume anchor and synchronously rebuild its
    /// runtime. Conversation metadata and visible history are deliberately
    /// retained; only the backend thread identity is cleared.
    pub async fn clear_agent_context(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
    ) -> Result<TeamContextResetResponse, TeamError> {
        self.clear_agent_context_inner(user_id, team_id, slot_id).await
    }

    /// MCP calls originate from an already-running team session. Keeping this
    /// variant free of `ensure_session` avoids a recursive async type through
    /// `TeamMcpServer::start` while retaining the same reset orchestration.
    pub(crate) async fn clear_agent_context_in_session(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
    ) -> Result<TeamContextResetResponse, TeamError> {
        self.clear_agent_context_inner(user_id, team_id, slot_id).await
    }

    /// REQ-034: whether a conversation is a live non-lead ACP team member that
    /// may be offered `[CLEAR_NOW]`. Resolves the team through the persisted
    /// binding and reads the CURRENT roster (never the stale extra role). Any
    /// lookup/capability error fails closed.
    pub async fn context_reset_offer_for_conversation(&self, user_id: &str, conversation_id: &str) -> bool {
        let binding = match self
            .conversation_port
            .lookup_team_binding_by_conversation(conversation_id)
            .await
        {
            Ok(Some(binding)) => binding,
            Ok(None) => return false,
            Err(error) => {
                debug!(
                    user_id,
                    conversation_id,
                    error = %error,
                    "team context clear offer lookup failed; failing closed"
                );
                return false;
            }
        };
        if binding.user_id != user_id {
            return false;
        }
        let Some(team_id) = binding.team_id.as_deref() else {
            return false;
        };
        let team = match self.load_owned_team(user_id, team_id).await {
            Ok(team) => team,
            Err(error) => {
                debug!(
                    user_id,
                    conversation_id,
                    team_id,
                    error = %error,
                    "team context clear offer roster lookup failed; failing closed"
                );
                return false;
            }
        };
        let Some(agent) = team
            .agents
            .iter()
            .find(|agent| agent.conversation_id == conversation_id)
        else {
            return false;
        };
        if agent.role == TeammateRole::Lead {
            return false;
        }
        let session = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session));
        match self
            .context_reset_capability_for_session(user_id, agent, session.as_deref())
            .await
        {
            Ok(capability) => capability.supported && capability.availability == TeamContextResetAvailability::Ready,
            Err(error) => {
                debug!(
                    user_id,
                    conversation_id,
                    team_id,
                    error = %error,
                    "team context clear offer capability check failed; failing closed"
                );
                false
            }
        }
    }

    /// REQ-034: execute the existing team context-reset semantics for the
    /// conversation's current team member. Reuses every capability/availability
    /// check in [`Self::clear_agent_context_inner`]; never notifies the lead.
    pub async fn clear_agent_context_for_conversation(
        &self,
        user_id: &str,
        conversation_id: &str,
    ) -> Result<TeamContextResetResponse, TeamError> {
        let binding = self
            .conversation_port
            .lookup_team_binding_by_conversation(conversation_id)
            .await?
            .ok_or_else(|| TeamError::AgentNotFound(conversation_id.to_owned()))?;
        if binding.user_id != user_id {
            return Err(TeamError::AgentNotFound(conversation_id.to_owned()));
        }
        let team_id = binding
            .team_id
            .ok_or_else(|| TeamError::AgentNotFound(conversation_id.to_owned()))?;
        let team = self.load_owned_team(user_id, &team_id).await?;
        let agent = team
            .agents
            .iter()
            .find(|agent| agent.conversation_id == conversation_id)
            .cloned()
            .ok_or_else(|| TeamError::AgentNotFound(conversation_id.to_owned()))?;
        self.clear_agent_context_inner(user_id, &team_id, &agent.slot_id).await
    }

    async fn clear_agent_context_inner(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
    ) -> Result<TeamContextResetResponse, TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;
        let agent = team
            .agents
            .iter()
            .find(|agent| agent.slot_id == slot_id)
            .cloned()
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        let session = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session));
        let capability = self
            .context_reset_capability_for_session(user_id, &agent, session.as_deref())
            .await?;
        match capability.availability {
            TeamContextResetAvailability::Ready => {}
            TeamContextResetAvailability::LeaderNotTargetable => {
                return Err(TeamError::ContextResetLeaderNotTargetable {
                    team_id: team_id.to_owned(),
                    slot_id: slot_id.to_owned(),
                    conversation_id: agent.conversation_id,
                });
            }
            TeamContextResetAvailability::Unsupported => {
                return Err(TeamError::MemberUnsupported {
                    team_id: team_id.to_owned(),
                    slot_id: slot_id.to_owned(),
                    conversation_id: agent.conversation_id,
                    backend: agent.backend,
                });
            }
            availability => {
                return Err(TeamError::ContextResetUnavailable {
                    team_id: team_id.to_owned(),
                    slot_id: slot_id.to_owned(),
                    conversation_id: agent.conversation_id,
                    availability,
                });
            }
        }
        let session = session.ok_or_else(|| TeamError::ContextResetUnavailable {
            team_id: team_id.to_owned(),
            slot_id: slot_id.to_owned(),
            conversation_id: agent.conversation_id.clone(),
            availability: TeamContextResetAvailability::SessionStopped,
        })?;
        let service = self
            .self_ref
            .upgrade()
            .ok_or_else(|| TeamError::InvalidRequest("team service is shutting down".to_owned()))?;
        let busy_error = || TeamError::MemberBusy {
            team_id: team_id.to_owned(),
            slot_id: slot_id.to_owned(),
            conversation_id: agent.conversation_id.clone(),
        };
        let restart_gate = session
            .work_coordinator()
            .begin_runtime_restart(slot_id)
            .map_err(|rejection| match rejection {
                RuntimeRestartRejection::Busy => busy_error(),
                RuntimeRestartRejection::Removing => TeamError::ContextResetUnavailable {
                    team_id: team_id.to_owned(),
                    slot_id: slot_id.to_owned(),
                    conversation_id: agent.conversation_id.clone(),
                    availability: TeamContextResetAvailability::Removing,
                },
                RuntimeRestartRejection::SessionStopped => TeamError::ContextResetUnavailable {
                    team_id: team_id.to_owned(),
                    slot_id: slot_id.to_owned(),
                    conversation_id: agent.conversation_id.clone(),
                    availability: TeamContextResetAvailability::SessionStopped,
                },
            })?;

        let preserved_unread_count = match session.mailbox().peek_unread(team_id, slot_id).await {
            Ok(messages) => messages.len(),
            Err(error) => {
                session.work_coordinator().abort_runtime_restart(slot_id, &restart_gate);
                return Err(error);
            }
        };

        let lease = match session.member_runtimes().reserve_restart(slot_id) {
            ReserveAttach::Start(lease) => lease,
            ReserveAttach::Join(_) | ReserveAttach::AlreadyReady => {
                session.work_coordinator().abort_runtime_restart(slot_id, &restart_gate);
                return Err(busy_error());
            }
            ReserveAttach::Removing(_) => {
                session.work_coordinator().abort_runtime_restart(slot_id, &restart_gate);
                return Err(TeamError::ContextResetUnavailable {
                    team_id: team_id.to_owned(),
                    slot_id: slot_id.to_owned(),
                    conversation_id: agent.conversation_id.clone(),
                    availability: TeamContextResetAvailability::Removing,
                });
            }
            ReserveAttach::SessionStopped => {
                session.work_coordinator().abort_runtime_restart(slot_id, &restart_gate);
                return Err(TeamError::ContextResetUnavailable {
                    team_id: team_id.to_owned(),
                    slot_id: slot_id.to_owned(),
                    conversation_id: agent.conversation_id.clone(),
                    availability: TeamContextResetAvailability::SessionStopped,
                });
            }
        };
        let operation_id = lease.operation_id();

        self.broadcast_agent_runtime_status(user_id, team_id, &agent, TeamAgentRuntimeStatus::Pending, None);
        info!(
            team_id,
            slot_id,
            conversation_id = agent.conversation_id,
            operation_id,
            preserved_unread_count,
            "team member context reset requested"
        );
        self.task_manager
            .kill_and_wait(&agent.conversation_id, Some(AgentKillReason::TeamContextReset))
            .await;
        let cleared = match self
            .conversation_port
            .clear_context_anchor(user_id, &agent.conversation_id)
            .await
        {
            Ok(cleared) => cleared,
            Err(error) => {
                let recovery = attach_member_runtime_after_kill(
                    Arc::clone(&service),
                    Arc::clone(&session),
                    user_id.to_owned(),
                    agent.clone(),
                    self.task_manager.clone(),
                    lease,
                    false,
                )
                .await;
                warn!(
                    team_id,
                    slot_id,
                    conversation_id = agent.conversation_id,
                    operation_id,
                    recovery_ready = matches!(recovery, AttachOutcome::Ready),
                    error = %error,
                    "team member context reset failed before anchor clear"
                );
                return Err(error);
            }
        };
        if !cleared {
            let recovery = attach_member_runtime_after_kill(
                Arc::clone(&service),
                Arc::clone(&session),
                user_id.to_owned(),
                agent.clone(),
                self.task_manager.clone(),
                lease,
                false,
            )
            .await;
            let runtime_status = if matches!(recovery, AttachOutcome::Ready) {
                TeamContextResetRuntimeStatus::Ready
            } else {
                TeamContextResetRuntimeStatus::Failed
            };
            warn!(
                team_id,
                slot_id,
                conversation_id = agent.conversation_id,
                operation_id,
                preserved_unread_count,
                runtime_ready = runtime_status == TeamContextResetRuntimeStatus::Ready,
                "team member context reset was not applied"
            );
            return Ok(TeamContextResetResponse {
                reset_status: TeamContextResetStatus::NotApplied,
                runtime_status,
                preserved_unread_count,
            });
        }

        info!(
            team_id,
            slot_id,
            conversation_id = agent.conversation_id,
            operation_id,
            preserved_unread_count,
            "team member context reset anchor cleared"
        );
        let role_prompt_error = session.scheduler().require_role_prompt(slot_id).await.err();
        if let Some(error) = &role_prompt_error {
            warn!(
                team_id,
                slot_id,
                conversation_id = agent.conversation_id,
                operation_id,
                error = %error,
                "team member context reset could not schedule role prompt reinjection"
            );
        }

        let attach_outcome = attach_member_runtime_after_kill(
            service,
            Arc::clone(&session),
            user_id.to_owned(),
            agent.clone(),
            self.task_manager.clone(),
            lease,
            false,
        )
        .await;
        let runtime_status = if role_prompt_error.is_none() && matches!(attach_outcome, AttachOutcome::Ready) {
            TeamContextResetRuntimeStatus::Ready
        } else {
            TeamContextResetRuntimeStatus::Failed
        };
        if let Err(error) = session.project_context_reset_notice(slot_id, runtime_status).await {
            warn!(
                team_id,
                slot_id,
                conversation_id = agent.conversation_id,
                operation_id,
                error = %error,
                "team member context reset notice projection failed"
            );
        }
        if runtime_status == TeamContextResetRuntimeStatus::Ready {
            info!(
                team_id,
                slot_id,
                conversation_id = agent.conversation_id,
                operation_id,
                preserved_unread_count,
                "team member context reset completed"
            );
        } else {
            warn!(
                team_id,
                slot_id,
                conversation_id = agent.conversation_id,
                operation_id,
                preserved_unread_count,
                "team member context reset completed but runtime attach failed"
            );
        }
        Ok(TeamContextResetResponse {
            reset_status: TeamContextResetStatus::Completed,
            runtime_status,
            preserved_unread_count,
        })
    }

    pub async fn cancel_run(
        &self,
        user_id: &str,
        team_id: &str,
        team_run_id: &str,
        target_slot_id: Option<String>,
        reason: Option<String>,
    ) -> Result<(), TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        self.ensure_session_inner(team_id, Some(user_id)).await?;
        let session = {
            let entry = self
                .sessions
                .get(team_id)
                .ok_or_else(|| TeamError::SessionNotFound(team_id.into()))?;
            Arc::clone(&entry.session)
        };
        session.cancel_run(team_run_id, target_slot_id, reason).await?;
        self.pause_autonomy_for_cancel(user_id, team_id).await;
        Ok(())
    }

    pub async fn cancel_child_turn(
        &self,
        user_id: &str,
        team_id: &str,
        team_run_id: &str,
        slot_id: &str,
        reason: Option<String>,
    ) -> Result<(), TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        self.ensure_session_inner(team_id, Some(user_id)).await?;
        let session = {
            let entry = self
                .sessions
                .get(team_id)
                .ok_or_else(|| TeamError::SessionNotFound(team_id.into()))?;
            Arc::clone(&entry.session)
        };
        session.cancel_child_turn(team_run_id, slot_id, reason).await
    }

    pub async fn pause_slot_work(
        &self,
        user_id: &str,
        team_id: &str,
        team_run_id: &str,
        slot_id: &str,
        reason: Option<String>,
    ) -> Result<(), TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        self.ensure_session_inner(team_id, Some(user_id)).await?;
        let session = {
            let entry = self
                .sessions
                .get(team_id)
                .ok_or_else(|| TeamError::SessionNotFound(team_id.into()))?;
            Arc::clone(&entry.session)
        };
        session.pause_slot_work(team_run_id, slot_id, reason).await
    }

    pub async fn set_session_mode(&self, user_id: &str, team_id: &str, mode: &str) -> Result<(), TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;
        if let Some(starting_member) = team
            .agents
            .iter()
            .find(|agent| self.member_runtime_is_starting(team_id, &agent.slot_id))
        {
            return Err(Self::member_runtime_starting_error(team_id, starting_member));
        }
        let provisioner = self.provisioner();
        self.repo
            .update_team(
                user_id,
                team_id,
                &UpdateTeamParams {
                    session_mode: Some(mode.to_owned()),
                    ..Default::default()
                },
            )
            .await?;

        for agent in &team.agents {
            let mode_applied = match self.task_manager.get_task(&agent.conversation_id) {
                Some(instance) => match set_active_agent_session_mode(&instance, mode).await {
                    Ok(()) => true,
                    Err(e) => {
                        warn!(
                            team_id,
                            slot_id = %agent.slot_id,
                            conversation_id = %agent.conversation_id,
                            error = %e,
                            "failed to set session mode on agent"
                        );
                        false
                    }
                },
                None => true,
            };
            if mode_applied && let Err(e) = provisioner.update_session_mode_seed(agent, mode).await {
                warn!(
                    team_id,
                    slot_id = %agent.slot_id,
                    conversation_id = %agent.conversation_id,
                    error = %e,
                    "failed to persist team session mode seed"
                );
            }
        }

        Ok(())
    }

    pub async fn send_agent_message_from_agent(
        &self,
        team_id: &str,
        from_slot_id: &str,
        to_slot_id: &str,
        content: &str,
        files: Option<Vec<String>>,
        task_id: Option<&str>,
    ) -> Result<AgentMessageQueueResult, TeamError> {
        let session = {
            let entry = self
                .sessions
                .get(team_id)
                .ok_or_else(|| TeamError::SessionNotFound(team_id.into()))?;
            Arc::clone(&entry.session)
        };
        let result = session
            .send_agent_message_from_agent(from_slot_id, to_slot_id, content, files, task_id)
            .await?;
        // REQ-058 b (Q4): a fresh member report / mailbox message clears the
        // long-running empty-board backoff without touching the budget.
        self.reset_autonomy_empty_board_backoff(team_id).await;
        Ok(result)
    }

    /// Current slot work payload for the bounded-start wait in `team_send_message`.
    pub async fn slot_work_payload(
        &self,
        team_id: &str,
        slot_id: &str,
    ) -> Option<aionui_api_types::TeamSlotWorkPayload> {
        let session = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session))?;
        session.slot_work_payload(slot_id)
    }

    pub async fn interrupt_agent_from_agent(
        &self,
        team_id: &str,
        from_slot_id: &str,
        to_slot_id: &str,
        message: &str,
        files: Option<Vec<String>>,
        reason: Option<String>,
    ) -> Result<TeamInterruptAgentResponse, TeamError> {
        self.published_session(team_id)?
            .interrupt_agent_from_agent(from_slot_id, to_slot_id, message, files, reason)
            .await
    }

    pub async fn shutdown_agent_in_session(
        &self,
        team_id: &str,
        caller_slot_id: &str,
        target_slot_id: &str,
        reason: Option<String>,
    ) -> Result<(), TeamError> {
        let session = {
            let entry = self
                .sessions
                .get(team_id)
                .ok_or_else(|| TeamError::SessionNotFound(team_id.into()))?;
            Arc::clone(&entry.session)
        };
        session.shutdown_agent(caller_slot_id, target_slot_id, reason).await
    }

    pub(crate) async fn wake_leader_after_recovery_message(
        &self,
        team_id: &str,
        source_slot_id: &str,
        source: WorkSource,
    ) -> Result<(), TeamError> {
        let entry = self
            .sessions
            .get(team_id)
            .ok_or_else(|| TeamError::SessionNotFound(team_id.into()))?;
        entry
            .session
            .wake_leader_after_recovery_message(source_slot_id, source)
            .await
    }
}

async fn set_active_agent_session_mode(instance: &AgentInstance, mode: &str) -> Result<(), AgentError> {
    #[allow(unreachable_patterns)]
    match instance {
        AgentInstance::Acp(_) => instance.set_config_option("mode", mode).await.map(|_| ()),
        AgentInstance::Aionrs(manager) => manager.set_mode(mode).await,
        _ => instance.set_config_option("mode", mode).await.map(|_| ()),
    }
}

fn is_idle_collectable_team_member(task: &AgentInstance, now: TimestampMs, idle_threshold_ms: TimestampMs) -> bool {
    if !matches!(
        task.status(),
        None | Some(ConversationStatus::Pending | ConversationStatus::Finished)
    ) {
        return false;
    }
    now.saturating_sub(task.last_activity_at()) > idle_threshold_ms
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use aionui_ai_agent::types::{BuildTaskOptions, SendMessageData};
    use aionui_ai_agent::{
        ActiveLeaseRegistry, AgentError, AgentInstance, AgentSendError, AgentStreamEvent, IAgentTask, IMockAgent,
        IWorkerTaskManager, IdleCleanupCoordinator,
    };
    use aionui_api_types::{
        AddAgentRequest, ConfigOptionConfirmation, SetConfigOptionRequest, SetConfigOptionResponse,
        TeamContextResetAvailability, TeamContextResetRuntimeStatus, TeamContextResetStatus, TeamRunTargetRole,
    };
    use aionui_common::{AgentKillReason, AgentType, ConversationStatus, TimestampMs, now_ms};
    use aionui_db::{IConversationRepository, ITeamRepository};
    use tokio::sync::broadcast;

    use super::TeamIdleCleanupCoordinator;
    use crate::member_runtime::{BeginRemove, MemberRuntimeFailure, MemberRuntimeSnapshot, ReserveAttach};
    use crate::test_utils::workspace_harness::{
        setup_with_factory_metadata_team_repo_and_conversation_repo,
        setup_with_factory_metadata_team_repo_conversation_repo_and_broadcaster,
        setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager,
        setup_with_member_rules_probe, single_agent_team_request,
    };
    use crate::types::{MailboxMessageType, TeammateStatus};
    use crate::work_coordinator::{CausalBinding, EnqueueRequest, ReconcileDecision, RuntimeConstraint};
    use crate::work_source::WorkSource;
    use crate::{TeamError, TeamSession};

    mod team_skills_test;

    struct ModeSettingAgent {
        conversation_id: String,
        agent_type: AgentType,
        mode_result: Mutex<Result<(), String>>,
        event_tx: broadcast::Sender<AgentStreamEvent>,
        status: Option<ConversationStatus>,
        last_activity_at: TimestampMs,
        live_background_tasks: usize,
    }

    impl ModeSettingAgent {
        fn accepts_mode(conversation_id: &str) -> Self {
            Self::new(conversation_id, Ok(()))
        }

        fn rejects_mode(conversation_id: &str, message: &str) -> Self {
            Self::new(conversation_id, Err(message.to_owned()))
        }

        fn new(conversation_id: &str, mode_result: Result<(), String>) -> Self {
            let (event_tx, _) = broadcast::channel(1);
            Self {
                conversation_id: conversation_id.to_owned(),
                agent_type: AgentType::Acp,
                mode_result: Mutex::new(mode_result),
                event_tx,
                status: None,
                last_activity_at: now_ms(),
                live_background_tasks: 0,
            }
        }

        fn idle_finished(conversation_id: &str) -> Self {
            Self::accepts_mode(conversation_id)
                .with_status(Some(ConversationStatus::Finished))
                .with_last_activity(now_ms() - 600_000)
        }

        fn idle_pending_aionrs(conversation_id: &str) -> Self {
            Self::accepts_mode(conversation_id)
                .with_agent_type(AgentType::Aionrs)
                .with_status(Some(ConversationStatus::Pending))
                .with_last_activity(now_ms() - 600_000)
        }

        fn with_agent_type(mut self, agent_type: AgentType) -> Self {
            self.agent_type = agent_type;
            self
        }

        fn with_status(mut self, status: Option<ConversationStatus>) -> Self {
            self.status = status;
            self
        }

        fn with_last_activity(mut self, last_activity_at: TimestampMs) -> Self {
            self.last_activity_at = last_activity_at;
            self
        }

        fn with_live_background_tasks(mut self, count: usize) -> Self {
            self.live_background_tasks = count;
            self
        }
    }

    #[async_trait::async_trait]
    impl IAgentTask for ModeSettingAgent {
        fn agent_type(&self) -> AgentType {
            self.agent_type
        }

        fn conversation_id(&self) -> &str {
            &self.conversation_id
        }

        fn workspace(&self) -> &str {
            "/tmp/aioncore-team-mode-test"
        }

        fn status(&self) -> Option<ConversationStatus> {
            self.status
        }

        fn last_activity_at(&self) -> TimestampMs {
            self.last_activity_at
        }

        fn live_background_tasks(&self) -> usize {
            self.live_background_tasks
        }

        fn subscribe(&self) -> broadcast::Receiver<AgentStreamEvent> {
            self.event_tx.subscribe()
        }

        async fn send_message(&self, _data: SendMessageData) -> Result<(), AgentSendError> {
            Ok(())
        }

        async fn cancel(&self) -> Result<(), AgentError> {
            Ok(())
        }

        fn kill(&self, _reason: Option<AgentKillReason>) -> Result<(), AgentError> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl IMockAgent for ModeSettingAgent {
        async fn set_config_option(&self, option_id: &str, value: &str) -> Result<SetConfigOptionResponse, AgentError> {
            assert_eq!(option_id, "mode");
            assert_eq!(value, "read-only");
            match self.mode_result.lock().unwrap().clone() {
                Ok(()) => Ok(SetConfigOptionResponse {
                    confirmation: ConfigOptionConfirmation::Observed,
                    config_options: None,
                }),
                Err(message) => Err(AgentError::bad_request(message)),
            }
        }
    }

    struct StaticTaskManager {
        tasks: HashMap<String, AgentInstance>,
    }

    impl StaticTaskManager {
        fn new(tasks: HashMap<String, AgentInstance>) -> Self {
            Self { tasks }
        }
    }

    #[async_trait::async_trait]
    impl IWorkerTaskManager for StaticTaskManager {
        fn get_task(&self, conversation_id: &str) -> Option<AgentInstance> {
            self.tasks.get(conversation_id).cloned()
        }

        async fn get_or_build_task(
            &self,
            _conversation_id: &str,
            _options: BuildTaskOptions,
        ) -> Result<AgentInstance, AgentError> {
            Err(AgentError::internal("static task manager does not build tasks"))
        }

        fn kill(&self, _conversation_id: &str, _reason: Option<AgentKillReason>) -> Result<(), AgentError> {
            Ok(())
        }

        fn kill_and_wait(
            &self,
            _conversation_id: &str,
            _reason: Option<AgentKillReason>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
            Box::pin(std::future::ready(()))
        }

        async fn clear(&self) {}

        fn active_count(&self) -> usize {
            self.tasks.len()
        }

        fn collect_idle(&self, _idle_threshold_ms: TimestampMs) -> Vec<String> {
            Vec::new()
        }
    }

    struct MutableTaskManager {
        tasks: Mutex<HashMap<String, AgentInstance>>,
        kills: Mutex<Vec<String>>,
        /// P5-255 test seam: record kills but leave the task registered, so a
        /// test can simulate a process that survives the first teardown kill
        /// and prove the removal sweep kills it again.
        kill_keeps_task: std::sync::atomic::AtomicBool,
        /// BUG-074 test seam: the next non-empty `get_task` read returns the
        /// task and immediately removes it, modelling an eviction between the
        /// preflight check and the downstream config-options call.
        evict_on_read: std::sync::atomic::AtomicBool,
    }

    impl MutableTaskManager {
        fn new() -> Self {
            Self {
                tasks: Mutex::new(HashMap::new()),
                kills: Mutex::new(Vec::new()),
                kill_keeps_task: std::sync::atomic::AtomicBool::new(false),
                evict_on_read: std::sync::atomic::AtomicBool::new(false),
            }
        }

        fn arm_evict_on_next_read(&self) {
            self.evict_on_read.store(true, std::sync::atomic::Ordering::SeqCst);
        }

        fn set_kill_keeps_task(&self, keeps: bool) {
            self.kill_keeps_task.store(keeps, std::sync::atomic::Ordering::SeqCst);
        }

        fn insert_mode_agent(&self, conversation_id: &str) {
            self.tasks.lock().unwrap().insert(
                conversation_id.to_owned(),
                AgentInstance::Mock(Arc::new(ModeSettingAgent::accepts_mode(conversation_id))),
            );
        }

        fn insert_idle_finished_agent(&self, conversation_id: &str) {
            self.tasks.lock().unwrap().insert(
                conversation_id.to_owned(),
                AgentInstance::Mock(Arc::new(ModeSettingAgent::idle_finished(conversation_id))),
            );
        }

        fn insert_idle_pending_aionrs_agent(&self, conversation_id: &str) {
            self.tasks.lock().unwrap().insert(
                conversation_id.to_owned(),
                AgentInstance::Mock(Arc::new(ModeSettingAgent::idle_pending_aionrs(conversation_id))),
            );
        }

        /// BUG-193: insert an agent with an explicit coarse status and live
        /// background-task count (used by the status-probe/reconcile tests).
        fn insert_status_and_background(
            &self,
            conversation_id: &str,
            status: Option<ConversationStatus>,
            live_background_tasks: usize,
        ) {
            self.tasks.lock().unwrap().insert(
                conversation_id.to_owned(),
                AgentInstance::Mock(Arc::new(
                    ModeSettingAgent::accepts_mode(conversation_id)
                        .with_status(status)
                        .with_live_background_tasks(live_background_tasks),
                )),
            );
        }

        /// P5-251 (BUG-086): an agent whose conversation turn is running right
        /// now — the state the scheduler cannot see for CLI-initiated turns.
        fn insert_running_agent(&self, conversation_id: &str) {
            self.tasks.lock().unwrap().insert(
                conversation_id.to_owned(),
                AgentInstance::Mock(Arc::new(
                    ModeSettingAgent::accepts_mode(conversation_id).with_status(Some(ConversationStatus::Running)),
                )),
            );
        }

        fn remove(&self, conversation_id: &str) {
            self.tasks.lock().unwrap().remove(conversation_id);
        }

        fn reset_kills(&self) {
            self.kills.lock().unwrap().clear();
        }

        fn kills(&self) -> Vec<String> {
            self.kills.lock().unwrap().clone()
        }
    }

    fn two_agent_team_request(name: &str) -> aionui_api_types::CreateTeamRequest {
        aionui_api_types::CreateTeamRequest {
            name: name.into(),
            agents: vec![
                aionui_api_types::TeamAgentInput {
                    name: "Lead".into(),
                    role: "lead".into(),
                    backend: Some("acp".into()),
                    model: "claude".into(),
                    assistant_id: None,
                    conversation_id: None,
                    member_rules: None,
                },
                aionui_api_types::TeamAgentInput {
                    name: "Worker".into(),
                    role: "teammate".into(),
                    backend: Some("acp".into()),
                    model: "claude".into(),
                    assistant_id: None,
                    conversation_id: None,
                    member_rules: None,
                },
            ],
            workspace: None,
        }
    }

    fn member_rules_team_request(name: &str) -> aionui_api_types::CreateTeamRequest {
        let mut request = two_agent_team_request(name);
        for agent in &mut request.agents {
            agent.assistant_id = Some("assistant-x".into());
        }
        request
    }

    fn team_with_aionrs_worker_request(name: &str) -> aionui_api_types::CreateTeamRequest {
        let mut request = two_agent_team_request(name);
        request.agents.push(aionui_api_types::TeamAgentInput {
            name: "Butler".into(),
            role: "teammate".into(),
            backend: Some("aionrs".into()),
            model: "claude-sonnet".into(),
            assistant_id: None,
            conversation_id: None,
            member_rules: None,
        });
        request
    }

    fn mark_member_runtime_ready(session: &TeamSession, slot_id: &str) {
        let lease = match session.member_runtimes().reserve_attach(slot_id, false) {
            ReserveAttach::Start(lease) => lease,
            other => panic!("ready-state seed must start, got {other:?}"),
        };
        assert!(session.member_runtimes().commit_ready(&lease));
        session
            .work_coordinator()
            .set_runtime_constraint(slot_id, RuntimeConstraint::Ready);
    }

    /// Seed a `Failed` member runtime (the state a prior attach failure leaves
    /// behind), which reconciliation retries.
    fn mark_member_runtime_failed(session: &TeamSession, slot_id: &str) {
        let lease = match session.member_runtimes().reserve_restart(slot_id) {
            ReserveAttach::Start(lease) => lease,
            other => panic!("failed-state seed must start, got {other:?}"),
        };
        assert!(session.member_runtimes().commit_failed(
            &lease,
            MemberRuntimeFailure {
                classification: "test",
                public_reason: "seeded failure".into(),
            },
        ));
    }

    #[async_trait::async_trait]
    impl IWorkerTaskManager for MutableTaskManager {
        fn get_task(&self, conversation_id: &str) -> Option<AgentInstance> {
            let task = self.tasks.lock().unwrap().get(conversation_id).cloned();
            if task.is_some() && self.evict_on_read.swap(false, std::sync::atomic::Ordering::SeqCst) {
                self.tasks.lock().unwrap().remove(conversation_id);
            }
            task
        }

        async fn get_or_build_task(
            &self,
            _conversation_id: &str,
            _options: BuildTaskOptions,
        ) -> Result<AgentInstance, AgentError> {
            Err(AgentError::internal("mutable task manager does not build tasks"))
        }

        fn kill(&self, conversation_id: &str, _reason: Option<AgentKillReason>) -> Result<(), AgentError> {
            self.kills.lock().unwrap().push(conversation_id.to_owned());
            if !self.kill_keeps_task.load(std::sync::atomic::Ordering::SeqCst) {
                self.remove(conversation_id);
            }
            Ok(())
        }

        fn kill_and_wait(
            &self,
            conversation_id: &str,
            reason: Option<AgentKillReason>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
            let _ = self.kill(conversation_id, reason);
            Box::pin(std::future::ready(()))
        }

        async fn clear(&self) {
            self.tasks.lock().unwrap().clear();
        }

        fn active_count(&self) -> usize {
            self.tasks.lock().unwrap().len()
        }

        fn collect_idle(&self, _idle_threshold_ms: TimestampMs) -> Vec<String> {
            Vec::new()
        }
    }

    #[tokio::test]
    async fn session_has_slow_monitor() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Slow Monitor"))
            .await
            .unwrap();

        svc.ensure_session("user-test", &created.id).await.unwrap();

        assert!(svc.session_has_slow_monitor(&created.id));
        svc.stop_session("user-test", &created.id).await.unwrap();
    }

    #[tokio::test]
    async fn stop_sessions_for_user_keeps_other_user_sessions() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let owned = svc
            .create_team("user-test", single_agent_team_request("Owned Session"))
            .await
            .unwrap();
        let other = svc
            .create_team("user-other", single_agent_team_request("Other Session"))
            .await
            .unwrap();

        svc.ensure_session("user-test", &owned.id).await.unwrap();
        svc.ensure_session("user-other", &other.id).await.unwrap();

        assert_eq!(svc.stop_sessions_for_user("user-test"), 1);
        assert_eq!(svc.session_count_for_test(), 1);
        assert!(!svc.session_has_slow_monitor(&owned.id));
        assert!(svc.session_has_slow_monitor(&other.id));

        svc.stop_session("user-other", &other.id).await.unwrap();
    }

    #[tokio::test]
    async fn ensure_session_emits_agent_runtime_ready_after_member_warmup() {
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_and_broadcaster();
        let created = svc
            .create_team("user-test", single_agent_team_request("Runtime Events"))
            .await
            .unwrap();
        let assistant = created.assistants.first().expect("team assistant");

        svc.ensure_session("user-test", &created.id).await.unwrap();

        let events = broadcaster.events_by_name("team.agentRuntimeStatusChanged");
        let statuses: Vec<&str> = events
            .iter()
            .map(|event| event.data.get("status").and_then(serde_json::Value::as_str).unwrap())
            .collect();

        assert_eq!(statuses, vec!["pending", "ready"]);
        assert_eq!(
            events[0].data.get("team_id").and_then(serde_json::Value::as_str),
            Some(created.id.as_str())
        );
        assert_eq!(
            events[0].data.get("slot_id").and_then(serde_json::Value::as_str),
            Some(assistant.slot_id.as_str())
        );
        assert_eq!(
            events[0]
                .data
                .get("conversation_id")
                .and_then(serde_json::Value::as_str),
            Some(assistant.conversation_id.as_str())
        );
    }

    #[tokio::test]
    async fn ensure_session_repairs_only_missing_member_runtime_in_place() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Runtime Repair"))
            .await
            .unwrap();
        let lead = created.assistants.iter().find(|agent| agent.role == "lead").unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();

        svc.ensure_session("user-test", &created.id).await.unwrap();
        // Leader-only warmup: only the lead runtime exists after first start;
        // the worker stays dormant (spec 5.1), so repair now targets the lead.
        task_manager.insert_mode_agent(&lead.conversation_id);
        task_manager.reset_kills();
        let original_session = Arc::clone(&svc.sessions.get(&created.id).expect("session").session);
        let original_generation = original_session.generation();
        // Simulate the lead runtime disappearing so reconciliation repairs it in place.
        task_manager.remove(&lead.conversation_id);

        svc.ensure_session("user-test", &created.id).await.unwrap();

        let current_session = Arc::clone(&svc.sessions.get(&created.id).expect("session").session);
        assert!(Arc::ptr_eq(&original_session, &current_session));
        assert_eq!(current_session.generation(), original_generation);
        assert_eq!(task_manager.kills(), vec![lead.conversation_id.clone()]);
        assert!(current_session.event_loops().has(&lead.slot_id));
        // The dormant worker is never woken by reconciliation (spec 5.1).
        assert!(!current_session.event_loops().has(&worker.slot_id));

        let events = broadcaster.events_by_name("team.agentRuntimeStatusChanged");
        let lead_statuses: Vec<&str> = events
            .iter()
            .filter(|event| {
                event.data.get("slot_id").and_then(serde_json::Value::as_str) == Some(lead.slot_id.as_str())
            })
            .map(|event| event.data.get("status").and_then(serde_json::Value::as_str).unwrap())
            .collect();
        assert_eq!(lead_statuses, vec!["pending", "ready", "pending", "ready"]);

        let worker_statuses: Vec<&str> = events
            .iter()
            .filter(|event| {
                event.data.get("slot_id").and_then(serde_json::Value::as_str) == Some(worker.slot_id.as_str())
            })
            .map(|event| event.data.get("status").and_then(serde_json::Value::as_str).unwrap())
            .collect();
        assert_eq!(worker_statuses, vec!["dormant"]);
    }

    // P5-255 (#4250): a remove_team racing an in-flight ensure must not leave
    // members behind. The teardown takes the same per-team membership lock that
    // ensure_session/member reconciliation hold, so an attach can only complete
    // BEFORE the stop (and is then killed) — never after it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn remove_team_serializes_with_a_concurrent_ensure() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Remove vs Ensure"))
            .await
            .unwrap();
        let lock = svc
            .add_agent_locks
            .entry(created.id.clone())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let guard = lock.lock().await;

        // An ensure/reconcile holds this lock while it attaches members. The
        // teardown must wait instead of deleting rows under it.
        let timed_out = tokio::time::timeout(
            std::time::Duration::from_millis(150),
            svc.remove_team("user-test", &created.id),
        )
        .await
        .is_err();
        assert!(
            timed_out,
            "remove_team must wait for the per-team membership lock held by an in-flight ensure"
        );

        drop(guard);
        svc.remove_team("user-test", &created.id).await.unwrap();
    }

    #[tokio::test]
    async fn remove_team_terminates_every_member_runtime() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Remove Terminalize"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        for agent in &created.assistants {
            task_manager.insert_mode_agent(&agent.conversation_id);
        }

        svc.remove_team("user-test", &created.id).await.unwrap();

        for agent in &created.assistants {
            assert!(
                task_manager.get_task(&agent.conversation_id).is_none(),
                "member runtime {} must be torn down and untracked after remove_team",
                agent.slot_id
            );
        }
        assert!(!svc.sessions.contains_key(&created.id), "the team session must be gone");
    }

    // P5-255: a member runtime that (re)appeared during the teardown (an
    // attach that was already in flight when the membership lock was taken)
    // must be killed by the removal sweep, not left behind the deleted rows.
    #[tokio::test]
    async fn remove_team_kills_a_runtime_that_reappeared_during_teardown() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Remove Reappeared Runtime"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap()
            .clone();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        // Simulate the late attach: the task exists when teardown starts, and
        // the first kill does not actually remove it.
        task_manager.insert_mode_agent(&worker.conversation_id);
        task_manager.set_kill_keeps_task(true);
        task_manager.reset_kills();

        svc.remove_team("user-test", &created.id).await.unwrap();

        let killed = task_manager
            .kills()
            .iter()
            .filter(|conversation_id| **conversation_id == worker.conversation_id)
            .count();
        assert!(
            killed >= 2,
            "the removal sweep must kill a runtime that survived the first teardown kill, kills: {:?}",
            task_manager.kills()
        );
    }

    #[tokio::test]
    async fn ensure_after_remove_does_not_rebuild_members() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Remove No Rebuild"))
            .await
            .unwrap();
        svc.remove_team("user-test", &created.id).await.unwrap();

        let error = svc
            .ensure_session("user-test", &created.id)
            .await
            .expect_err("deleted team");
        assert!(
            matches!(error, TeamError::TeamNotFound(_)),
            "ensure after delete must fail with TeamNotFound, got {error:?}"
        );
        for agent in &created.assistants {
            assert!(
                task_manager.get_task(&agent.conversation_id).is_none(),
                "a deleted team's member {} must never be rebuilt",
                agent.slot_id
            );
        }
    }

    // P5-253 (#4352): an ensure storm must not rebuild a member runtime whose
    // conversation turn is running — the rebuild kills that turn with
    // `TeamMcpRebuild`. A `Failed` member forces the old code straight into
    // `reserve_attach` → attach(kill_existing=true).
    #[tokio::test]
    async fn ensure_does_not_kill_a_member_whose_turn_is_running() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Ensure Storm Active"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap()
            .clone();
        let lead = created
            .assistants
            .iter()
            .find(|agent| agent.role == "lead")
            .unwrap()
            .clone();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        mark_member_runtime_failed(&session, &worker.slot_id);
        // The lead's runtime is healthy and idle; only the worker's turn is live.
        task_manager.insert_idle_finished_agent(&lead.conversation_id);
        task_manager.insert_running_agent(&worker.conversation_id);
        task_manager.reset_kills();

        svc.ensure_session("user-test", &created.id).await.unwrap();

        assert!(
            task_manager.kills().is_empty(),
            "a repeated ensure must not TeamMcpRebuild a member with a running turn: {:?}",
            task_manager.kills()
        );
    }

    #[tokio::test]
    async fn ensure_still_reconciles_a_ready_idle_member() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Ensure Idle Member"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap()
            .clone();
        let lead = created
            .assistants
            .iter()
            .find(|agent| agent.role == "lead")
            .unwrap()
            .clone();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        mark_member_runtime_ready(&session, &worker.slot_id);
        task_manager.insert_idle_finished_agent(&lead.conversation_id);
        task_manager.insert_idle_finished_agent(&worker.conversation_id);
        task_manager.reset_kills();

        svc.ensure_session("user-test", &created.id).await.unwrap();

        assert!(
            task_manager.kills().is_empty(),
            "a ready idle member needs no rebuild: {:?}",
            task_manager.kills()
        );
        let snapshot = svc.get_team("user-test", &created.id).await.unwrap();
        let status = snapshot
            .assistants
            .iter()
            .find(|agent| agent.slot_id == worker.slot_id)
            .and_then(|agent| agent.status.clone());
        assert_eq!(status, Some("idle".to_owned()));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_ensures_do_not_double_attach_or_kill_a_running_turn() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Ensure Storm Concurrent"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap()
            .clone();
        let lead = created
            .assistants
            .iter()
            .find(|agent| agent.role == "lead")
            .unwrap()
            .clone();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        mark_member_runtime_failed(&session, &worker.slot_id);
        task_manager.insert_idle_finished_agent(&lead.conversation_id);
        task_manager.insert_running_agent(&worker.conversation_id);
        task_manager.reset_kills();

        let (first, second) = tokio::join!(
            svc.ensure_session("user-test", &created.id),
            svc.ensure_session("user-test", &created.id)
        );
        first.unwrap();
        second.unwrap();

        assert!(
            task_manager.kills().is_empty(),
            "two concurrent ensures must not attach/kill a member twice: {:?}",
            task_manager.kills()
        );
    }

    #[tokio::test]
    async fn restart_agent_runtime_forces_a_ready_member_through_the_attach_chain() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", single_agent_team_request("Runtime Restart Ready"))
            .await
            .unwrap();
        let lead = created.assistants.first().unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        task_manager.insert_mode_agent(&lead.conversation_id);
        task_manager.reset_kills();

        svc.restart_agent_runtime("user-test", &created.id, &lead.slot_id)
            .await
            .unwrap();

        assert_eq!(task_manager.kills(), vec![lead.conversation_id.clone()]);
        let statuses = broadcaster
            .events_by_name("team.agentRuntimeStatusChanged")
            .into_iter()
            .filter(|event| {
                event.data.get("slot_id").and_then(serde_json::Value::as_str) == Some(lead.slot_id.as_str())
            })
            .filter_map(|event| {
                event
                    .data
                    .get("status")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned)
            })
            .collect::<Vec<_>>();
        assert_eq!(statuses, vec!["pending", "ready", "pending", "ready"]);
    }

    #[tokio::test]
    async fn restart_agent_runtime_rejects_absent_and_failed_members() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Runtime Restart Dormant"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        task_manager.reset_kills();

        let absent_error = svc
            .restart_agent_runtime("user-test", &created.id, &worker.slot_id)
            .await
            .unwrap_err();
        assert!(matches!(
            absent_error,
            TeamError::RuntimeNotReady { conversation_id }
                if conversation_id == worker.conversation_id
        ));
        assert!(task_manager.kills().is_empty());

        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        let failed_lease = match session.member_runtimes().reserve_restart(&worker.slot_id) {
            ReserveAttach::Start(lease) => lease,
            other => panic!("failed state seed must start, got {other:?}"),
        };
        let attaching_error = svc
            .restart_agent_runtime("user-test", &created.id, &worker.slot_id)
            .await
            .unwrap_err();
        assert!(matches!(
            attaching_error,
            TeamError::MemberRuntimeStarting {
                team_id,
                slot_id,
                conversation_id,
            } if team_id == created.id
                && slot_id == worker.slot_id
                && conversation_id == worker.conversation_id
        ));
        assert!(task_manager.kills().is_empty());

        assert!(session.member_runtimes().commit_failed(
            &failed_lease,
            MemberRuntimeFailure {
                classification: "transport",
                public_reason: "Agent runtime failed to start".to_owned(),
            },
        ));
        session.work_coordinator().set_runtime_constraint(
            &worker.slot_id,
            RuntimeConstraint::Failed {
                operation_id: failed_lease.operation_id(),
                classification: "transport",
            },
        );
        task_manager.reset_kills();

        let failed_error = svc
            .restart_agent_runtime("user-test", &created.id, &worker.slot_id)
            .await
            .unwrap_err();
        assert!(matches!(
            failed_error,
            TeamError::RuntimeNotReady { conversation_id }
                if conversation_id == worker.conversation_id
        ));
        assert!(task_manager.kills().is_empty());
    }

    #[tokio::test]
    async fn restart_agent_runtime_does_not_start_an_unpublished_team_session() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", single_agent_team_request("Runtime Restart Starting"))
            .await
            .unwrap();
        let lead = created.assistants.first().unwrap();

        let error = svc
            .restart_agent_runtime("user-test", &created.id, &lead.slot_id)
            .await
            .unwrap_err();

        assert!(matches!(
            error,
            TeamError::RuntimeNotReady { conversation_id }
                if conversation_id == lead.conversation_id
        ));
        assert!(!svc.sessions.contains_key(&created.id));
        assert!(task_manager.kills().is_empty());
    }

    #[tokio::test]
    async fn restart_agent_runtime_rejects_active_work_without_killing_the_runtime() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", single_agent_team_request("Runtime Restart Busy"))
            .await
            .unwrap();
        let lead = created.assistants.first().unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        task_manager.insert_mode_agent(&lead.conversation_id);
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        let lease = session
            .work_coordinator()
            .acquire_enqueue(EnqueueRequest {
                slot_id: lead.slot_id.clone(),
                role: TeamRunTargetRole::Lead,
                source: WorkSource::UserMessage,
                binding: CausalBinding::UserVisible,
            })
            .unwrap();
        session
            .work_coordinator()
            .commit_enqueue(&lease, Some("message-1".to_owned()))
            .unwrap();
        assert!(matches!(
            session.work_coordinator().next(&lead.slot_id),
            ReconcileDecision::Claim(_)
        ));
        task_manager.reset_kills();

        let error = svc
            .restart_agent_runtime("user-test", &created.id, &lead.slot_id)
            .await
            .unwrap_err();

        assert!(matches!(
            error,
            TeamError::MemberBusy {
                team_id,
                slot_id,
                conversation_id,
            } if team_id == created.id
                && slot_id == lead.slot_id
                && conversation_id == lead.conversation_id
        ));
        assert!(task_manager.kills().is_empty());
    }

    #[tokio::test]
    async fn restart_agent_runtime_rejects_a_stopped_member_registry() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", single_agent_team_request("Runtime Restart Stopped"))
            .await
            .unwrap();
        let lead = created.assistants.first().unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        task_manager.insert_mode_agent(&lead.conversation_id);
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        assert!(session.member_runtimes().stop());
        task_manager.reset_kills();

        let error = svc
            .restart_agent_runtime("user-test", &created.id, &lead.slot_id)
            .await
            .unwrap_err();

        assert!(matches!(
            error,
            TeamError::RuntimeNotReady { conversation_id }
                if conversation_id == lead.conversation_id
        ));
        assert!(task_manager.kills().is_empty());
    }

    #[tokio::test]
    async fn starting_member_blocks_only_its_config_and_model_updates() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Starting Config Gate"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let lead = created.assistants.iter().find(|agent| agent.role == "lead").unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        // BUG-074: a Ready member must have a live task; otherwise config-options
        // preflight treats the runtime as evicted and starts a repair.
        task_manager.insert_mode_agent(&lead.conversation_id);
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        session
            .work_coordinator()
            .set_runtime_constraint(&lead.slot_id, RuntimeConstraint::Ready);
        session
            .work_coordinator()
            .set_runtime_constraint(&worker.slot_id, RuntimeConstraint::Starting { operation_id: 42 });

        let lead_result = svc
            .set_conversation_config_option(
                "user-test",
                &created.id,
                &lead.conversation_id,
                "model",
                SetConfigOptionRequest {
                    value: "ready-slot-model".to_owned(),
                },
            )
            .await
            .expect("a Ready slot remains configurable");
        assert_eq!(lead_result.confirmation, ConfigOptionConfirmation::Observed);

        let global_mode_error = svc
            .set_conversation_config_option(
                "user-test",
                &created.id,
                &lead.conversation_id,
                "mode",
                SetConfigOptionRequest {
                    value: "full_auto".to_owned(),
                },
            )
            .await
            .expect_err("leader mode must not partially update while another member is Starting");
        assert!(matches!(
            global_mode_error,
            TeamError::MemberRuntimeStarting { ref slot_id, .. } if slot_id == &worker.slot_id
        ));

        let config_error = svc
            .set_conversation_config_option(
                "user-test",
                &created.id,
                &worker.conversation_id,
                "model",
                SetConfigOptionRequest {
                    value: "blocked-model".to_owned(),
                },
            )
            .await
            .expect_err("a Starting slot must reject config changes");
        assert!(matches!(
            config_error,
            TeamError::MemberRuntimeStarting { ref slot_id, .. } if slot_id == &worker.slot_id
        ));

        let model_error = svc
            .update_agent_model("user-test", &created.id, &worker.slot_id, "blocked-model")
            .await
            .expect_err("the model endpoint must share the Starting gate");
        assert!(matches!(
            model_error,
            TeamError::MemberRuntimeStarting { ref slot_id, .. } if slot_id == &worker.slot_id
        ));
    }

    /// Seed one started (Running) batch for a slot on an ensured session.
    fn seed_running_batch(session: &Arc<TeamSession>, slot_id: &str) {
        let coordinator = session.work_coordinator();
        coordinator.set_runtime_constraint(slot_id, RuntimeConstraint::Ready);
        let lease = coordinator
            .acquire_enqueue(EnqueueRequest {
                slot_id: slot_id.to_owned(),
                role: TeamRunTargetRole::Teammate,
                source: WorkSource::McpSendMessage,
                binding: CausalBinding::UserVisible,
            })
            .expect("enqueue lease");
        coordinator
            .commit_enqueue(&lease, Some("msg-remove-1".into()))
            .expect("commit enqueue");
        let ReconcileDecision::Claim(batch) = coordinator.next(slot_id) else {
            panic!("seed batch must be claimable");
        };
        coordinator.mark_started(&batch, "turn-remove-1");
        assert!(
            coordinator.active_batch_id(slot_id).is_some(),
            "seed must leave a running batch"
        );
    }

    /// Seed a BUG-071 paused slot (delivery failure budget exhausted) without
    /// creating an active team run, so M2 can reject it for the paused reason.
    fn seed_paused_slot(session: &Arc<TeamSession>, slot_id: &str) {
        let coordinator = session.work_coordinator();
        coordinator.set_runtime_constraint(slot_id, RuntimeConstraint::Ready);
        for attempt in 1..=crate::work_coordinator::MAX_MESSAGE_DELIVERY_FAILURES {
            let lease = coordinator
                .acquire_enqueue(EnqueueRequest {
                    slot_id: slot_id.to_owned(),
                    role: TeamRunTargetRole::Teammate,
                    source: WorkSource::TeamMembershipChanged,
                    binding: CausalBinding::Background,
                })
                .expect("paused seed enqueue lease");
            coordinator
                .commit_enqueue(&lease, Some(format!("msg-paused-{slot_id}")))
                .expect("paused seed commit enqueue");
            let ReconcileDecision::Claim(batch) = coordinator.next(slot_id) else {
                panic!("paused seed attempt {attempt} must be claimable");
            };
            let failure = coordinator.fail_batch(&batch, "turn_failed");
            assert_eq!(failure.commit_result, crate::work_coordinator::CommitResult::Committed);
        }
        assert_eq!(
            coordinator.slot_snapshot(slot_id).unwrap().state,
            crate::work_coordinator::SlotPhase::Paused
        );
    }

    #[tokio::test]
    async fn update_agent_member_rules_persists_clears_and_syncs() {
        let (svc, _repo, _conv_repo, probe) = setup_with_member_rules_probe();
        let created = svc
            .create_team("user-test", member_rules_team_request("Member Rules"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap()
            .clone();

        svc.update_agent_member_rules("user-test", &created.id, &worker.slot_id, "  Rule X  ")
            .await
            .unwrap();
        let team = svc.load_owned_team("user-test", &created.id).await.unwrap();
        let saved = team.agents.iter().find(|a| a.slot_id == worker.slot_id).unwrap();
        assert_eq!(saved.member_rules.as_deref(), Some("Rule X"));
        assert_eq!(
            probe.calls(),
            vec![(
                "user-test".to_string(),
                worker.conversation_id.clone(),
                Some("Rule X".to_string())
            )]
        );
        let response = svc.get_team("user-test", &created.id).await.unwrap();
        assert_eq!(
            response
                .assistants
                .iter()
                .find(|a| a.slot_id == worker.slot_id)
                .unwrap()
                .member_rules
                .as_deref(),
            Some("Rule X")
        );
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        assert_eq!(
            session
                .scheduler()
                .get_agent(&worker.slot_id)
                .await
                .unwrap()
                .member_rules
                .as_deref(),
            Some("Rule X")
        );

        svc.update_agent_member_rules("user-test", &created.id, &worker.slot_id, "  \n ")
            .await
            .unwrap();
        let team = svc.load_owned_team("user-test", &created.id).await.unwrap();
        let saved = team.agents.iter().find(|a| a.slot_id == worker.slot_id).unwrap();
        assert_eq!(saved.member_rules, None);
        assert_eq!(probe.calls().len(), 2);
        assert_eq!(probe.calls()[1].2, None);
        assert_eq!(
            session
                .scheduler()
                .get_agent(&worker.slot_id)
                .await
                .unwrap()
                .member_rules,
            None
        );
        svc.stop_session("user-test", &created.id).await.unwrap();
    }

    #[tokio::test]
    async fn update_agent_member_rules_rejects_invalid_and_has_no_side_effects() {
        let (svc, _repo, _conv_repo, probe) = setup_with_member_rules_probe();
        let created = svc
            .create_team("user-test", member_rules_team_request("Member Rules Invalid"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap()
            .clone();

        let err = svc
            .update_agent_member_rules("user-test", &created.id, "ghost", "X")
            .await
            .unwrap_err();
        assert!(
            matches!(err, TeamError::AgentNotFound(ref id) if id == "ghost"),
            "{err:?}"
        );

        let too_long = "x".repeat(crate::member_rules::MEMBER_RULES_MAX_CHARS + 1);
        let err = svc
            .update_agent_member_rules("user-test", &created.id, &worker.slot_id, &too_long)
            .await
            .unwrap_err();
        assert!(matches!(err, TeamError::InvalidRequest(_)), "{err:?}");
        let team = svc.load_owned_team("user-test", &created.id).await.unwrap();
        assert!(
            team.agents
                .iter()
                .find(|a| a.slot_id == worker.slot_id)
                .unwrap()
                .member_rules
                .is_none()
        );
        assert!(probe.calls().is_empty());

        // Unbound member: zero side effects.
        let unbound = svc
            .create_team("user-test", two_agent_team_request("Member Rules Unbound"))
            .await
            .unwrap();
        let unbound_worker = unbound
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap()
            .clone();
        let err = svc
            .update_agent_member_rules("user-test", &unbound.id, &unbound_worker.slot_id, "Rule U")
            .await
            .unwrap_err();
        assert!(
            matches!(err, TeamError::InvalidRequest(ref msg) if msg == "member has no assistant bound"),
            "{err:?}"
        );
        let team = svc.load_owned_team("user-test", &unbound.id).await.unwrap();
        assert!(
            team.agents
                .iter()
                .find(|a| a.slot_id == unbound_worker.slot_id)
                .unwrap()
                .member_rules
                .is_none()
        );
        assert!(probe.calls().is_empty());
    }

    #[tokio::test]
    async fn update_agent_member_rules_sync_failure_returns_error_and_retry_is_idempotent() {
        let (svc, _repo, _conv_repo, probe) = setup_with_member_rules_probe();
        let created = svc
            .create_team("user-test", member_rules_team_request("Member Rules Failure"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap()
            .clone();
        probe.set_fail(true);
        let err = svc
            .update_agent_member_rules("user-test", &created.id, &worker.slot_id, "Rule F")
            .await
            .unwrap_err();
        assert!(matches!(err, TeamError::InvalidRequest(_)), "{err:?}");
        let team = svc.load_owned_team("user-test", &created.id).await.unwrap();
        assert_eq!(
            team.agents
                .iter()
                .find(|a| a.slot_id == worker.slot_id)
                .unwrap()
                .member_rules
                .as_deref(),
            Some("Rule F")
        );
        probe.set_fail(false);
        svc.update_agent_member_rules("user-test", &created.id, &worker.slot_id, "Rule F")
            .await
            .unwrap();
        assert_eq!(probe.calls().len(), 2);
        assert_eq!(probe.calls()[1].2.as_deref(), Some("Rule F"));
        let team = svc.load_owned_team("user-test", &created.id).await.unwrap();
        assert_eq!(
            team.agents
                .iter()
                .find(|a| a.slot_id == worker.slot_id)
                .unwrap()
                .member_rules
                .as_deref(),
            Some("Rule F")
        );
    }

    #[tokio::test]
    async fn update_agent_member_rules_returns_error_when_live_roster_sync_fails() {
        let (svc, _repo, _conv_repo, probe) = setup_with_member_rules_probe();
        let created = svc
            .create_team("user-test", member_rules_team_request("Member Rules Roster Failure"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap()
            .clone();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        // Simulate a stale roster missing the slot: DB row exists, scheduler does not.
        session.scheduler().slots.lock().await.remove(&worker.slot_id);

        let err = svc
            .update_agent_member_rules("user-test", &created.id, &worker.slot_id, "Rule X")
            .await
            .expect_err("live roster sync failure must not be swallowed");
        assert!(
            matches!(err, TeamError::Internal(ref message) if message.contains("team member rules live roster sync failed")),
            "{err:?}"
        );
        assert!(
            probe.calls().is_empty(),
            "conversation sync must not run after roster sync failed: {:?}",
            probe.calls()
        );
        let team = svc.load_owned_team("user-test", &created.id).await.unwrap();
        assert_eq!(
            team.agents
                .iter()
                .find(|agent| agent.slot_id == worker.slot_id)
                .unwrap()
                .member_rules
                .as_deref(),
            Some("Rule X"),
            "the agents JSON write already happened before the roster sync failed"
        );
        svc.stop_session("user-test", &created.id).await.unwrap();
    }

    #[tokio::test]
    async fn member_rules_prefill_create_team_normalizes_and_writes_extra() {
        let (svc, _repo, conv_repo, _probe) = setup_with_member_rules_probe();
        let mut request = member_rules_team_request("Member Rules Prefill");
        request.agents[0].member_rules = Some("  Lead rule  ".into());
        request.agents[1].member_rules = Some("  M  ".into());
        let created = svc.create_team("user-test", request).await.unwrap();
        let lead = created.assistants.iter().find(|a| a.role == "lead").unwrap();
        let worker = created.assistants.iter().find(|a| a.role == "teammate").unwrap();
        assert_eq!(lead.member_rules.as_deref(), Some("Lead rule"));
        assert_eq!(worker.member_rules.as_deref(), Some("M"));
        let team = svc.load_owned_team("user-test", &created.id).await.unwrap();
        assert_eq!(
            team.agents
                .iter()
                .find(|a| a.slot_id == worker.slot_id)
                .unwrap()
                .member_rules
                .as_deref(),
            Some("M")
        );
        assert_eq!(
            conv_repo.get_extra(&worker.conversation_id).unwrap()["member_rules"],
            "M"
        );
        assert_eq!(
            conv_repo.get_extra(&lead.conversation_id).unwrap()["member_rules"],
            "Lead rule"
        );
    }

    #[tokio::test]
    async fn member_rules_prefill_blank_is_none_and_add_agent_normalizes() {
        let (svc, _repo, conv_repo, _probe) = setup_with_member_rules_probe();
        let mut request = member_rules_team_request("Member Rules Blank");
        request.agents[1].member_rules = Some("  \n ".into());
        let created = svc.create_team("user-test", request).await.unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|a| a.role == "teammate")
            .unwrap()
            .clone();
        assert_eq!(worker.member_rules, None);
        let extra = conv_repo.get_extra(&worker.conversation_id).unwrap();
        assert!(
            extra.get("member_rules").is_none(),
            "blank must not be written: {extra}"
        );

        let added = svc
            .add_agent(
                "user-test",
                &created.id,
                aionui_api_types::AddAgentRequest {
                    name: "Added".into(),
                    role: "teammate".into(),
                    backend: Some("acp".into()),
                    model: "claude".into(),
                    assistant_id: Some("assistant-x".into()),
                    member_rules: Some("  M  ".into()),
                },
            )
            .await
            .unwrap();
        assert_eq!(added.member_rules.as_deref(), Some("M"));
        let team = svc.load_owned_team("user-test", &created.id).await.unwrap();
        assert_eq!(
            team.agents
                .iter()
                .find(|a| a.slot_id == added.slot_id)
                .unwrap()
                .member_rules
                .as_deref(),
            Some("M")
        );
        assert_eq!(
            conv_repo.get_extra(&added.conversation_id).unwrap()["member_rules"],
            "M"
        );

        let blank = svc
            .add_agent(
                "user-test",
                &created.id,
                aionui_api_types::AddAgentRequest {
                    name: "Blank".into(),
                    role: "teammate".into(),
                    backend: Some("acp".into()),
                    model: "claude".into(),
                    assistant_id: Some("assistant-x".into()),
                    member_rules: Some("   ".into()),
                },
            )
            .await
            .unwrap();
        assert_eq!(blank.member_rules, None);
        let extra = conv_repo.get_extra(&blank.conversation_id).unwrap();
        assert!(extra.get("member_rules").is_none(), "blank add must not write: {extra}");
    }

    #[tokio::test]
    async fn member_rules_prefill_rejects_overlong_on_create_and_add() {
        let (svc, _repo, _conv_repo, _probe) = setup_with_member_rules_probe();
        let too_long = "x".repeat(crate::member_rules::MEMBER_RULES_MAX_CHARS + 1);
        let mut request = member_rules_team_request("Member Rules Too Long");
        request.agents[1].member_rules = Some(too_long.clone());
        let err = svc.create_team("user-test", request).await.unwrap_err();
        assert!(matches!(err, TeamError::InvalidRequest(_)), "{err:?}");
        assert!(
            svc.list_teams("user-test").await.unwrap().is_empty(),
            "overlong create must not persist a team"
        );

        let created = svc
            .create_team("user-test", member_rules_team_request("Member Rules Add Too Long"))
            .await
            .unwrap();
        let err = svc
            .add_agent(
                "user-test",
                &created.id,
                aionui_api_types::AddAgentRequest {
                    name: "TooLong".into(),
                    role: "teammate".into(),
                    backend: Some("acp".into()),
                    model: "claude".into(),
                    assistant_id: Some("assistant-x".into()),
                    member_rules: Some(too_long),
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, TeamError::InvalidRequest(_)), "{err:?}");
        let team = svc.load_owned_team("user-test", &created.id).await.unwrap();
        assert_eq!(team.agents.len(), 2, "overlong add must not add an agent");
    }

    // #4269: the leader is a role marker; the runtime derives permissions from
    // `find_lead_slot_id`, so swapping the role is enough to move authority.
    #[tokio::test]
    async fn change_leader_promotes_the_target_and_demotes_the_old_lead() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", two_agent_team_request("Leader Swap"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let lead = created
            .assistants
            .iter()
            .find(|agent| agent.role == "lead")
            .unwrap()
            .slot_id
            .clone();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap()
            .slot_id
            .clone();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);

        let updated = svc.change_leader("user-test", &created.id, &worker).await.unwrap();

        let role_of = |slot: &str| {
            updated
                .assistants
                .iter()
                .find(|agent| agent.slot_id == slot)
                .unwrap()
                .role
                .clone()
        };
        assert_eq!(role_of(&worker), "lead");
        assert_eq!(role_of(&lead), "teammate");
        assert_eq!(updated.leader_assistant_id.as_deref(), Some(worker.as_str()));
        assert_eq!(
            session.scheduler().find_lead_slot_id().await.as_deref(),
            Some(worker.as_str()),
            "the live scheduler must report the new leader"
        );

        // Persisted roster and lead id must agree with the response.
        let persisted = svc.load_owned_team("user-test", &created.id).await.unwrap();
        assert_eq!(persisted.lead_agent_id.as_deref(), Some(worker.as_str()));
        assert_eq!(
            persisted
                .agents
                .iter()
                .find(|agent| agent.slot_id == worker)
                .unwrap()
                .role,
            crate::types::TeammateRole::Lead
        );
        assert_eq!(
            persisted
                .agents
                .iter()
                .find(|agent| agent.slot_id == lead)
                .unwrap()
                .role,
            crate::types::TeammateRole::Teammate
        );
    }

    #[tokio::test]
    async fn change_leader_rejects_a_team_with_an_active_run() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", two_agent_team_request("Leader Swap Busy"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap()
            .slot_id
            .clone();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        seed_running_batch(&session, &worker);

        let err = svc
            .change_leader("user-test", &created.id, &worker)
            .await
            .expect_err("a live run must reject the swap");
        assert!(matches!(err, TeamError::MemberBusy { .. }), "{err:?}");
    }

    #[tokio::test]
    async fn change_leader_rejects_the_current_leader_and_unknown_slots() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", two_agent_team_request("Leader Swap Invalid"))
            .await
            .unwrap();
        let lead = created
            .assistants
            .iter()
            .find(|agent| agent.role == "lead")
            .unwrap()
            .slot_id
            .clone();

        let err = svc
            .change_leader("user-test", &created.id, &lead)
            .await
            .expect_err("the current leader cannot be promoted again");
        assert!(matches!(err, TeamError::AlreadyLeader { .. }), "{err:?}");

        let err = svc
            .change_leader("user-test", &created.id, "missing-slot")
            .await
            .expect_err("an unknown slot must be a 404");
        assert!(matches!(err, TeamError::AgentNotFound(_)), "{err:?}");
    }

    /// P5-724 M1: swapping in a dormant leader must attach/wake it and let both
    /// leaders consume their role notices.
    #[tokio::test]
    async fn change_leader_attaches_dormant_new_leader_and_consumes_notices() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", two_agent_team_request("Leader Swap Wake"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let lead = created
            .assistants
            .iter()
            .find(|agent| agent.role == "lead")
            .unwrap()
            .slot_id
            .clone();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap()
            .slot_id
            .clone();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        assert!(
            !session.event_loops().has(&worker),
            "the promoted teammate must start dormant in this harness"
        );

        svc.change_leader("user-test", &created.id, &worker).await.unwrap();

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
        loop {
            let attached = session.event_loops().has(&worker);
            let worker_unread = session.mailbox().peek_unread(&created.id, &worker).await.unwrap();
            let lead_unread = session.mailbox().peek_unread(&created.id, &lead).await.unwrap();
            if attached && worker_unread.is_empty() && lead_unread.is_empty() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "dormant leader must be attached/woken: attached={attached}, worker_unread={}, lead_unread={}",
                worker_unread.len(),
                lead_unread.len()
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(
            session.scheduler().find_lead_slot_id().await.as_deref(),
            Some(worker.as_str())
        );
    }

    /// P5-724 M2a: a BUG-071 paused target cannot lead (its next() is Quiescent,
    /// so the team would stall silently).
    #[tokio::test]
    async fn change_leader_rejects_a_paused_target_slot() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", two_agent_team_request("Leader Swap Paused"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let lead = created
            .assistants
            .iter()
            .find(|agent| agent.role == "lead")
            .unwrap()
            .slot_id
            .clone();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap()
            .slot_id
            .clone();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        seed_paused_slot(&session, &worker);

        let err = svc
            .change_leader("user-test", &created.id, &worker)
            .await
            .expect_err("a paused target must not become leader");
        assert!(matches!(err, TeamError::MemberBusy { .. }), "{err:?}");
        assert_eq!(
            session.scheduler().find_lead_slot_id().await.as_deref(),
            Some(lead.as_str())
        );
        let persisted = svc.load_owned_team("user-test", &created.id).await.unwrap();
        assert_eq!(persisted.lead_agent_id.as_deref(), Some(lead.as_str()));
    }

    /// L-d (BUG-099): a paused old leader cannot be demoted — its demotion
    /// notice would sit undelivered (background membership work does not resume
    /// a paused slot), so the swap is rejected with 409 MemberBusy naming the
    /// old leader.
    #[tokio::test]
    async fn change_leader_rejects_a_paused_old_lead_slot() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", two_agent_team_request("Leader Swap Paused Old Lead"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let lead = created
            .assistants
            .iter()
            .find(|agent| agent.role == "lead")
            .unwrap()
            .clone();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap()
            .clone();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        seed_paused_slot(&session, &lead.slot_id);

        let err = svc
            .change_leader("user-test", &created.id, &worker.slot_id)
            .await
            .expect_err("a paused old leader must reject the swap");
        assert!(
            matches!(err, TeamError::MemberBusy { ref slot_id, .. } if slot_id == &lead.slot_id),
            "MemberBusy must name the paused old lead, got {err:?}"
        );
        let mut leads = session.scheduler().find_lead_slot_ids().await;
        leads.sort();
        assert_eq!(leads, vec![lead.slot_id.clone()]);
        let persisted = svc.load_owned_team("user-test", &created.id).await.unwrap();
        assert_eq!(persisted.lead_agent_id.as_deref(), Some(lead.slot_id.as_str()));
    }

    /// P5-724 M2b: a running conversation turn (including a non-team-run single
    /// chat turn) on the target or the old leader rejects the swap with 409
    /// MemberBusy.
    #[tokio::test]
    async fn change_leader_rejects_active_conversation_turns() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Leader Swap Turn Busy"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let lead = created
            .assistants
            .iter()
            .find(|agent| agent.role == "lead")
            .unwrap()
            .clone();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap()
            .clone();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);

        task_manager.insert_running_agent(&worker.conversation_id);
        let err = svc
            .change_leader("user-test", &created.id, &worker.slot_id)
            .await
            .expect_err("a running target turn must reject the swap");
        assert!(matches!(err, TeamError::MemberBusy { .. }), "{err:?}");
        assert_eq!(
            session.scheduler().find_lead_slot_id().await.as_deref(),
            Some(lead.slot_id.as_str())
        );

        task_manager.insert_idle_finished_agent(&worker.conversation_id);
        task_manager.insert_running_agent(&lead.conversation_id);
        let err = svc
            .change_leader("user-test", &created.id, &worker.slot_id)
            .await
            .expect_err("a running old-leader turn must reject the swap");
        assert!(matches!(err, TeamError::MemberBusy { .. }), "{err:?}");
        assert_eq!(
            session.scheduler().find_lead_slot_id().await.as_deref(),
            Some(lead.slot_id.as_str())
        );

        // Both idle → the swap goes through.
        task_manager.insert_idle_finished_agent(&lead.conversation_id);
        let updated = svc
            .change_leader("user-test", &created.id, &worker.slot_id)
            .await
            .unwrap();
        assert_eq!(updated.leader_assistant_id.as_deref(), Some(worker.slot_id.as_str()));
    }

    /// P5-724 L1: if the live session rejects the swap after the DB write, the
    /// team row is rolled back so DB and memory keep the old leader and a retry
    /// succeeds.
    #[tokio::test]
    async fn change_leader_rolls_back_db_on_set_leader_failure_and_retry_succeeds() {
        let (svc, repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", two_agent_team_request("Leader Swap Rollback"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let lead = created
            .assistants
            .iter()
            .find(|agent| agent.role == "lead")
            .unwrap()
            .slot_id
            .clone();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap()
            .slot_id
            .clone();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);

        repo.arm_message_write_failure();
        let err = svc
            .change_leader("user-test", &created.id, &worker)
            .await
            .expect_err("a set_leader failure must surface");
        assert!(
            matches!(err, TeamError::Database(_)) || err.to_string().contains("mailbox"),
            "unexpected error: {err:?}"
        );

        let persisted = svc.load_owned_team("user-test", &created.id).await.unwrap();
        assert_eq!(
            persisted.lead_agent_id.as_deref(),
            Some(lead.as_str()),
            "failed swap must roll the DB lead_agent_id back"
        );
        let role_in_db = |slot: &str| {
            persisted
                .agents
                .iter()
                .find(|agent| agent.slot_id == slot)
                .unwrap()
                .role
        };
        assert_eq!(role_in_db(&lead), crate::types::TeammateRole::Lead);
        assert_eq!(role_in_db(&worker), crate::types::TeammateRole::Teammate);
        assert_eq!(
            session.scheduler().find_lead_slot_id().await.as_deref(),
            Some(lead.as_str()),
            "failed swap must leave the live scheduler on the old leader"
        );
        assert_eq!(
            session.scheduler().get_agent(&lead).await.unwrap().role,
            crate::types::TeammateRole::Lead
        );
        assert_eq!(
            session.scheduler().get_agent(&worker).await.unwrap().role,
            crate::types::TeammateRole::Teammate
        );

        let updated = svc
            .change_leader("user-test", &created.id, &worker)
            .await
            .expect("retry after rollback must succeed");
        assert_eq!(updated.leader_assistant_id.as_deref(), Some(worker.as_str()));
        let persisted = svc.load_owned_team("user-test", &created.id).await.unwrap();
        assert_eq!(persisted.lead_agent_id.as_deref(), Some(worker.as_str()));
    }

    /// Upstream #4279: removing a member mid-batch must terminalize its work
    /// (Cancelled(slot_removed)) so the run summary can stop reporting Running.
    /// Enabled by default (BUG-060); `=0` restores the historical behaviour.
    #[tokio::test]
    async fn remove_agent_terminalizes_running_work_when_reconcile_switch_is_on() {
        // Explicitly off so the control phase sees the historical behaviour.
        unsafe {
            std::env::set_var("AIONUI_TEAM_REMOVE_SLOT_RECONCILE", "0");
        }
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();

        // Control: switch off → the coordinator keeps the running batch.
        let control = svc
            .create_team("user-test", two_agent_team_request("Remove Control"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &control.id).await.unwrap();
        let control_worker = control
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        let control_session = Arc::clone(&svc.sessions.get(&control.id).unwrap().session);
        seed_running_batch(&control_session, &control_worker.slot_id);
        svc.remove_agent("user-test", &control.id, &control_worker.slot_id)
            .await
            .unwrap();
        assert!(
            control_session
                .work_coordinator()
                .active_batch_id(&control_worker.slot_id)
                .is_some(),
            "switch off keeps the historical behaviour (work left running)"
        );

        // Switch on → removal cancels the in-flight batch.
        unsafe {
            std::env::set_var("AIONUI_TEAM_REMOVE_SLOT_RECONCILE", "1");
        }
        let enabled = svc
            .create_team("user-test", two_agent_team_request("Remove Enabled"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &enabled.id).await.unwrap();
        let worker = enabled
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        let session = Arc::clone(&svc.sessions.get(&enabled.id).unwrap().session);
        seed_running_batch(&session, &worker.slot_id);

        svc.remove_agent("user-test", &enabled.id, &worker.slot_id)
            .await
            .unwrap();
        unsafe {
            std::env::remove_var("AIONUI_TEAM_REMOVE_SLOT_RECONCILE");
        }
        assert!(
            session.work_coordinator().active_batch_id(&worker.slot_id).is_none(),
            "switch on must cancel the running batch before the process dies"
        );
    }

    #[tokio::test]
    async fn get_team_reports_live_scheduler_status_for_each_member() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", two_agent_team_request("Live Status"))
            .await
            .unwrap();
        let lead = created.assistants.iter().find(|agent| agent.role == "lead").unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();

        svc.ensure_session("user-test", &created.id).await.unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        session
            .scheduler()
            .set_status(&worker.slot_id, TeammateStatus::Working)
            .await
            .unwrap();

        let refreshed = svc.get_team("user-test", &created.id).await.unwrap();
        let status_of = |slot_id: &str| {
            refreshed
                .assistants
                .iter()
                .find(|agent| agent.slot_id == slot_id)
                .and_then(|agent| agent.status.clone())
        };
        assert_eq!(status_of(&worker.slot_id), Some("working".to_owned()));
        assert_eq!(status_of(&lead.slot_id), Some("idle".to_owned()));
    }

    // BUG-086 / P5-251: the scheduler only knows the turns IT started. A
    // CLI-initiated (orphan) turn or a user turn leaves the stored status Idle
    // while the agent is visibly executing. The snapshot outlet must merge the
    // conversation's live turn state so the member reads as working.
    #[tokio::test]
    async fn get_team_reports_working_while_the_conversation_turn_is_active() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Orphan Turn"))
            .await
            .unwrap();
        let lead = created.assistants.iter().find(|agent| agent.role == "lead").unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();

        svc.ensure_session("user-test", &created.id).await.unwrap();
        // The scheduler never started this turn (orphan / user turn): its stored
        // status stays Idle while the conversation reports a running turn.
        task_manager.insert_running_agent(&worker.conversation_id);

        let refreshed = svc.get_team("user-test", &created.id).await.unwrap();
        let status_of = |slot_id: &str| {
            refreshed
                .assistants
                .iter()
                .find(|agent| agent.slot_id == slot_id)
                .and_then(|agent| agent.status.clone())
        };
        assert_eq!(
            status_of(&worker.slot_id),
            Some("working".to_owned()),
            "an active conversation turn must report working even though the scheduler never started it"
        );
        assert_eq!(
            status_of(&lead.slot_id),
            Some("idle".to_owned()),
            "a member whose conversation has no active turn stays idle"
        );

        // Storage stays authoritative — only the outlet merged.
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        assert_eq!(
            session.scheduler().get_status(&worker.slot_id).await.unwrap(),
            TeammateStatus::Idle,
            "the stored scheduler status must not be rewritten by the read path"
        );
    }

    #[tokio::test]
    async fn get_team_keeps_idle_when_no_conversation_turn_is_active() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Quiet Turn"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();

        svc.ensure_session("user-test", &created.id).await.unwrap();
        task_manager.insert_idle_finished_agent(&worker.conversation_id);

        let refreshed = svc.get_team("user-test", &created.id).await.unwrap();
        let status = refreshed
            .assistants
            .iter()
            .find(|agent| agent.slot_id == worker.slot_id)
            .and_then(|agent| agent.status.clone());
        assert_eq!(status, Some("idle".to_owned()));
    }

    // ---------------------------------------------------------------------
    // BUG-193: live background tasks / CLI-initiated turn status sync
    // ---------------------------------------------------------------------

    async fn wait_for_slot_status(
        broadcaster: &crate::test_utils::workspace_harness::RecordingBroadcaster,
        slot_id: &str,
        want_status: &str,
        min_count: usize,
    ) -> Vec<String> {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
        loop {
            let statuses: Vec<String> = broadcaster
                .events_by_name("team.agentStatusChanged")
                .into_iter()
                .filter(|event| event.data["slot_id"].as_str() == Some(slot_id))
                .filter_map(|event| event.data["status"].as_str().map(str::to_owned))
                .collect();
            if statuses.iter().filter(|status| status.as_str() == want_status).count() >= min_count {
                return statuses;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {want_status} #{min_count} on {slot_id}; got {statuses:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn task_status_probe_reports_running_or_live_background_tasks_as_busy() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Busy Probe"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        let scheduler = session.scheduler();
        let conv = worker.conversation_id.clone();

        task_manager.insert_status_and_background(&conv, Some(ConversationStatus::Finished), 0);
        assert!(!scheduler.is_turn_active(&conv));
        assert!(!scheduler.is_conversation_busy(&conv));

        task_manager.insert_status_and_background(&conv, Some(ConversationStatus::Finished), 1);
        assert!(!scheduler.is_turn_active(&conv));
        assert!(
            scheduler.is_conversation_busy(&conv),
            "live background tasks make the conversation busy for status outlets"
        );

        task_manager.insert_status_and_background(&conv, Some(ConversationStatus::Running), 0);
        assert!(scheduler.is_turn_active(&conv));
        assert!(scheduler.is_conversation_busy(&conv));

        task_manager.remove(&conv);
        assert!(!scheduler.is_conversation_busy(&conv));
    }

    #[tokio::test]
    async fn status_reconcile_loop_broadcasts_cli_turn_and_background_busy_and_aborts_with_session() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        svc.with_status_reconcile_tick_interval_ms(20);
        let created = svc
            .create_team("user-test", two_agent_team_request("Reconcile Loop"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        let slot = worker.slot_id.clone();
        let conv = worker.conversation_id.clone();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);

        // Idle + no background work: the loop stays quiet.
        task_manager.insert_status_and_background(&conv, Some(ConversationStatus::Finished), 0);
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        let statuses: Vec<String> = broadcaster
            .events_by_name("team.agentStatusChanged")
            .into_iter()
            .filter(|event| event.data["slot_id"].as_str() == Some(slot.as_str()))
            .filter_map(|event| event.data["status"].as_str().map(str::to_owned))
            .collect();
        assert!(statuses.is_empty(), "quiet slot must not broadcast: {statuses:?}");

        // BUG-193: live background task after the turn finished → working.
        task_manager.insert_status_and_background(&conv, Some(ConversationStatus::Finished), 1);
        let statuses = wait_for_slot_status(&broadcaster, &slot, "working", 1).await;
        assert_eq!(statuses, vec!["working".to_owned()]);
        assert_eq!(
            session.scheduler().get_status(&slot).await.unwrap(),
            TeammateStatus::Idle,
            "reconcile broadcasts only; stored status stays authoritative"
        );

        // A running CLI-initiated turn while already announced working adds
        // no duplicate event.
        task_manager.insert_status_and_background(&conv, Some(ConversationStatus::Running), 0);
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        let statuses: Vec<String> = broadcaster
            .events_by_name("team.agentStatusChanged")
            .into_iter()
            .filter(|event| event.data["slot_id"].as_str() == Some(slot.as_str()))
            .filter_map(|event| event.data["status"].as_str().map(str::to_owned))
            .collect();
        assert_eq!(statuses, vec!["working".to_owned()], "no duplicate working event");

        // Busy clears → idle once.
        task_manager.insert_status_and_background(&conv, Some(ConversationStatus::Finished), 0);
        let statuses = wait_for_slot_status(&broadcaster, &slot, "idle", 1).await;
        assert_eq!(statuses, vec!["working".to_owned(), "idle".to_owned()]);

        // Dropping the session entry aborts the reconcile loop.
        let entry = svc.sessions.remove(&created.id).expect("session entry");
        drop(entry);
        task_manager.insert_status_and_background(&conv, Some(ConversationStatus::Running), 0);
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let statuses: Vec<String> = broadcaster
            .events_by_name("team.agentStatusChanged")
            .into_iter()
            .filter(|event| event.data["slot_id"].as_str() == Some(slot.as_str()))
            .filter_map(|event| event.data["status"].as_str().map(str::to_owned))
            .collect();
        assert_eq!(
            statuses,
            vec!["working".to_owned(), "idle".to_owned()],
            "reconcile loop must stop when the session entry is dropped"
        );
    }

    #[tokio::test]
    async fn get_team_without_runtime_session_succeeds_without_status() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", two_agent_team_request("No Runtime Status"))
            .await
            .unwrap();

        // No scheduler means no live state. The read must still succeed and
        // leave status absent rather than failing the whole request.
        assert!(!svc.sessions.contains_key(&created.id));
        let snapshot = svc.get_team("user-test", &created.id).await.unwrap();
        assert!(!snapshot.assistants.is_empty());
        assert!(snapshot.assistants.iter().all(|agent| agent.status.is_none()));
    }

    #[tokio::test]
    async fn session_mode_update_is_rejected_before_persistence_when_any_member_is_starting() {
        let (svc, repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", two_agent_team_request("Starting Mode Gate"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        session
            .work_coordinator()
            .set_runtime_constraint(&worker.slot_id, RuntimeConstraint::Starting { operation_id: 42 });
        let before = repo
            .get_team("user-test", &created.id)
            .await
            .unwrap()
            .expect("team row")
            .session_mode;

        let error = svc
            .set_session_mode("user-test", &created.id, "full_auto")
            .await
            .expect_err("global mode must wait for every member runtime");

        assert!(matches!(
            error,
            TeamError::MemberRuntimeStarting { ref slot_id, .. } if slot_id == &worker.slot_id
        ));
        let after = repo
            .get_team("user-test", &created.id)
            .await
            .unwrap()
            .expect("team row")
            .session_mode;
        assert_eq!(after, before);
    }

    #[tokio::test]
    async fn clear_agent_context_resets_anchor_and_runtime_state_without_membership_noise() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Clear Context"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        mark_member_runtime_ready(&session, &worker.slot_id);
        assert!(session.scheduler().take_needs_role_prompt(&worker.slot_id).await);
        session
            .mailbox()
            .write(
                &created.id,
                &worker.slot_id,
                "lead",
                MailboxMessageType::Message,
                "stale unread",
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            session
                .mailbox()
                .peek_unread(&created.id, &worker.slot_id)
                .await
                .unwrap()
                .len(),
            1
        );
        svc.set_session_mode("user-test", &created.id, "full_auto")
            .await
            .unwrap();
        let original_mode = conv_repo.get_extra(&worker.conversation_id).unwrap()["session_mode"].clone();
        let original_model = worker.model.clone();
        task_manager.insert_mode_agent(&worker.conversation_id);
        task_manager.reset_kills();
        let spawned_before = broadcaster.events_by_name("team.agentSpawned").len();
        let removed_before = broadcaster.events_by_name("team.agentRemoved").len();
        let notices_before = broadcaster.events_by_name("team.teammateMessage").len();

        let outcome = svc
            .clear_agent_context_in_session("user-test", &created.id, &worker.slot_id)
            .await
            .unwrap();

        assert_eq!(outcome.reset_status, TeamContextResetStatus::Completed);
        assert_eq!(outcome.runtime_status, TeamContextResetRuntimeStatus::Ready);
        assert_eq!(outcome.preserved_unread_count, 1);
        assert_eq!(task_manager.kills(), vec![worker.conversation_id.clone()]);
        let extra = conv_repo.get_extra(&worker.conversation_id).unwrap();
        assert_eq!(extra["mock_acp_session_id"], serde_json::Value::Null);
        assert_eq!(extra["session_mode"], original_mode);
        assert_eq!(
            svc.get_team("user-test", &created.id)
                .await
                .unwrap()
                .assistants
                .into_iter()
                .find(|agent| agent.slot_id == worker.slot_id)
                .unwrap()
                .model,
            original_model
        );
        let unread = session
            .mailbox()
            .peek_unread(&created.id, &worker.slot_id)
            .await
            .unwrap();
        assert_eq!(unread.len(), 1);
        assert_eq!(unread[0].content, "stale unread");
        assert!(session.scheduler().take_needs_role_prompt(&worker.slot_id).await);
        assert_eq!(broadcaster.events_by_name("team.agentSpawned").len(), spawned_before);
        assert_eq!(broadcaster.events_by_name("team.agentRemoved").len(), removed_before);
        let notices = broadcaster.events_by_name("team.teammateMessage");
        assert_eq!(notices.len(), notices_before + 1);
        let notice: aionui_api_types::TeamContextResetNotice = serde_json::from_str(
            notices
                .last()
                .and_then(|event| event.data.get("content"))
                .and_then(serde_json::Value::as_str)
                .expect("semantic reset notice"),
        )
        .unwrap();
        assert_eq!(notice.kind, "context_reset");
        assert_eq!(notice.member_name, worker.name);
        assert_eq!(notice.runtime_status, TeamContextResetRuntimeStatus::Ready);
    }

    #[tokio::test]
    async fn clear_agent_context_rejects_queued_work_without_kill_or_anchor_change() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Clear Busy"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        mark_member_runtime_ready(&session, &worker.slot_id);
        let lease = session
            .work_coordinator()
            .acquire_enqueue(EnqueueRequest {
                slot_id: worker.slot_id.clone(),
                role: TeamRunTargetRole::Teammate,
                source: WorkSource::UserMessage,
                binding: CausalBinding::UserVisible,
            })
            .unwrap();
        session
            .work_coordinator()
            .commit_enqueue(&lease, Some("queued-message".to_owned()))
            .unwrap();
        task_manager.reset_kills();

        let error = svc
            .clear_agent_context_in_session("user-test", &created.id, &worker.slot_id)
            .await
            .unwrap_err();

        assert!(matches!(
            error,
            TeamError::ContextResetUnavailable {
                availability: TeamContextResetAvailability::Busy,
                ..
            }
        ));
        assert!(task_manager.kills().is_empty());
        assert_eq!(
            conv_repo.get_extra(&worker.conversation_id).unwrap()["mock_acp_session_id"],
            "anchor"
        );
    }

    #[tokio::test]
    async fn clear_agent_context_rejects_stopped_session_without_starting_or_mutating_it() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Clear Stopped"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();

        let error = svc
            .clear_agent_context("user-test", &created.id, &worker.slot_id)
            .await
            .unwrap_err();

        assert!(matches!(
            error,
            TeamError::ContextResetUnavailable {
                availability: TeamContextResetAvailability::SessionStopped,
                ..
            }
        ));
        assert!(!svc.sessions.contains_key(&created.id));
        assert!(task_manager.kills().is_empty());
        assert_eq!(
            conv_repo.get_extra(&worker.conversation_id).unwrap()["mock_acp_session_id"],
            "anchor"
        );
    }

    #[tokio::test]
    async fn clear_agent_context_reports_completed_when_fresh_runtime_attach_fails() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Clear Partial"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        mark_member_runtime_ready(&session, &worker.slot_id);
        task_manager.insert_mode_agent(&worker.conversation_id);
        conv_repo.mark_runtime_attach_failed(&worker.conversation_id);

        let outcome = svc
            .clear_agent_context("user-test", &created.id, &worker.slot_id)
            .await
            .unwrap();

        assert_eq!(outcome.reset_status, TeamContextResetStatus::Completed);
        assert_eq!(outcome.runtime_status, TeamContextResetRuntimeStatus::Failed);
        assert_eq!(
            conv_repo.get_extra(&worker.conversation_id).unwrap()["mock_acp_session_id"],
            serde_json::Value::Null
        );
        let notices = broadcaster.events_by_name("team.teammateMessage");
        let notice: aionui_api_types::TeamContextResetNotice = serde_json::from_str(
            notices
                .last()
                .and_then(|event| event.data.get("content"))
                .and_then(serde_json::Value::as_str)
                .expect("partial-success semantic reset notice"),
        )
        .unwrap();
        assert_eq!(notice.runtime_status, TeamContextResetRuntimeStatus::Failed);
    }

    #[tokio::test]
    async fn clear_agent_context_rejects_wrong_owner_and_resets_aionrs_member() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", team_with_aionrs_worker_request("Clear Aionrs"))
            .await
            .unwrap();
        let butler = created.assistants.iter().find(|agent| agent.name == "Butler").unwrap();
        let lead = created.assistants.iter().find(|agent| agent.role == "lead").unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        mark_member_runtime_ready(&session, &butler.slot_id);
        task_manager.insert_mode_agent(&lead.conversation_id);
        task_manager.reset_kills();

        let ownership_error = svc
            .clear_agent_context("other-user", &created.id, &butler.slot_id)
            .await
            .unwrap_err();
        assert!(matches!(ownership_error, TeamError::TeamNotFound(_)));
        assert!(task_manager.kills().is_empty());

        let refreshed = svc.get_team("user-test", &created.id).await.unwrap();
        let leader_capability = &refreshed
            .assistants
            .iter()
            .find(|agent| agent.slot_id == lead.slot_id)
            .unwrap()
            .context_reset;
        assert!(!leader_capability.supported);
        assert_eq!(
            leader_capability.availability,
            TeamContextResetAvailability::LeaderNotTargetable
        );
        // BUG-169: aionrs teammates are resettable (no longer Unsupported).
        let aionrs_capability = &refreshed
            .assistants
            .iter()
            .find(|agent| agent.slot_id == butler.slot_id)
            .unwrap()
            .context_reset;
        assert!(aionrs_capability.supported, "{aionrs_capability:?}");
        assert_eq!(aionrs_capability.availability, TeamContextResetAvailability::Ready);

        let leader_error = svc
            .clear_agent_context("user-test", &created.id, &lead.slot_id)
            .await
            .unwrap_err();
        assert!(matches!(
            leader_error,
            TeamError::ContextResetLeaderNotTargetable { .. }
        ));
        assert!(task_manager.kills().is_empty());

        task_manager.insert_mode_agent(&butler.conversation_id);
        let outcome = svc
            .clear_agent_context("user-test", &created.id, &butler.slot_id)
            .await
            .unwrap();
        assert_eq!(outcome.reset_status, TeamContextResetStatus::Completed);
        assert_eq!(outcome.runtime_status, TeamContextResetRuntimeStatus::Ready);
        assert_eq!(task_manager.kills(), vec![butler.conversation_id.clone()]);
        assert_eq!(
            conv_repo.get_extra(&butler.conversation_id).unwrap()["mock_aionrs_session_cleared"],
            serde_json::Value::Bool(true)
        );
    }

    #[tokio::test]
    async fn clear_messages_follow_normal_team_send_paths_without_resetting_context() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, repo, _task_manager, conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let mut request = two_agent_team_request("Clear Slash");
        request.agents[1].name = "My Worker".into();
        let created = svc.create_team("user-test", request).await.unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        let lead = created.assistants.iter().find(|agent| agent.role == "lead").unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        task_manager.insert_mode_agent(&lead.conversation_id);
        task_manager.insert_mode_agent(&worker.conversation_id);
        task_manager.reset_kills();

        let leader_ack = svc
            .send_message("user-test", &created.id, "/clear", None)
            .await
            .unwrap();
        let member_ack = svc
            .send_message_to_agent("user-test", &created.id, &worker.slot_id, "/clear", None)
            .await
            .unwrap();
        let named_ack = svc
            .send_message("user-test", &created.id, " \t/clear\t  My Worker \t", None)
            .await
            .unwrap();

        assert_eq!(leader_ack.run.target_slot_id, lead.slot_id);
        assert_eq!(named_ack.run.target_slot_id, lead.slot_id);
        let worker_messages = repo
            .list_messages_by_ids(std::slice::from_ref(&member_ack.message_id))
            .await
            .unwrap();
        assert!(
            worker_messages
                .iter()
                .any(|message| { message.id == member_ack.message_id && message.content == "/clear" })
        );
        assert_eq!(
            conv_repo.get_extra(&lead.conversation_id).unwrap()["mock_acp_session_id"],
            "anchor"
        );
        assert_eq!(
            conv_repo.get_extra(&worker.conversation_id).unwrap()["mock_acp_session_id"],
            "anchor"
        );
        assert!(broadcaster.events_by_name("team.teammateMessage").is_empty());
    }

    #[tokio::test]
    async fn no_work_reconciliation_rejects_replaced_session() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("No work replacement"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let old = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        svc.stop_session("user-test", &created.id).await.unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();

        let result = svc
            .complete_member_runtime_reconciliation(&created.id, "user-test", old, Vec::new())
            .await;
        assert!(matches!(result, Err(crate::TeamError::SessionNotFound(_))));
    }

    #[tokio::test]
    async fn replaced_session_cannot_publish_dynamic_runtime_ready() {
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_and_broadcaster();
        let created = svc
            .create_team("user-test", single_agent_team_request("Runtime ready generation fence"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let old = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        let agent = old.scheduler().list_agents().await.remove(0);

        svc.stop_session("user-test", &created.id).await.unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let ready_before = broadcaster
            .events_by_name("team.agentRuntimeStatusChanged")
            .into_iter()
            .filter(|event| event.data.get("status").and_then(serde_json::Value::as_str) == Some("ready"))
            .count();

        assert!(!svc.publish_member_runtime_ready_if_current(&old, &agent));
        let ready_after = broadcaster
            .events_by_name("team.agentRuntimeStatusChanged")
            .into_iter()
            .filter(|event| event.data.get("status").and_then(serde_json::Value::as_str) == Some("ready"))
            .count();
        assert_eq!(ready_after, ready_before, "old generations must not publish Ready");
    }

    #[tokio::test]
    async fn stale_cleanup_does_not_kill_replacement_runtime() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", single_agent_team_request("Cleanup fence"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let old = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        svc.stop_session("user-test", &created.id).await.unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let conversation_id = created.assistants[0].conversation_id.clone();
        task_manager.insert_mode_agent(&conversation_id);

        svc.cleanup_stale_member_runtime_task(&old, &conversation_id).await;

        assert!(task_manager.get_task(&conversation_id).is_some());
    }

    #[tokio::test]
    async fn idle_cleanup_stops_team_session_and_kills_all_members_when_team_is_collectable() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Idle Cleanup"))
            .await
            .unwrap();
        let lead = created.assistants.iter().find(|agent| agent.role == "lead").unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        task_manager.insert_idle_finished_agent(&lead.conversation_id);
        task_manager.insert_idle_finished_agent(&worker.conversation_id);

        svc.ensure_session("user-test", &created.id).await.unwrap();

        let unhandled = svc
            .cleanup_idle_team_runtime_tasks(vec![lead.conversation_id.clone()], &ActiveLeaseRegistry::new(), 300_000)
            .await;

        assert!(unhandled.is_empty());
        assert_eq!(svc.session_count_for_test(), 0);
        assert_eq!(task_manager.active_count(), 0);
    }

    #[tokio::test]
    async fn idle_cleanup_broadcasts_team_session_stopped() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Idle Cleanup Stopped Broadcast"))
            .await
            .unwrap();
        let lead = created.assistants.iter().find(|agent| agent.role == "lead").unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        task_manager.insert_idle_finished_agent(&lead.conversation_id);
        task_manager.insert_idle_finished_agent(&worker.conversation_id);

        svc.ensure_session("user-test", &created.id).await.unwrap();

        let unhandled = svc
            .cleanup_idle_team_runtime_tasks(vec![lead.conversation_id.clone()], &ActiveLeaseRegistry::new(), 300_000)
            .await;

        assert!(unhandled.is_empty());
        assert_eq!(svc.session_count_for_test(), 0);
        assert_eq!(task_manager.active_count(), 0);

        let stopped_events: Vec<_> = broadcaster
            .events_by_name("team.sessionStatusChanged")
            .into_iter()
            .filter(|event| event.data.get("status").and_then(serde_json::Value::as_str) == Some("stopped"))
            .collect();
        assert_eq!(
            stopped_events.len(),
            1,
            "idle cleanup must broadcast exactly one stopped status"
        );
        assert_eq!(
            stopped_events[0]
                .data
                .get("team_id")
                .and_then(serde_json::Value::as_str),
            Some(created.id.as_str())
        );
    }

    #[tokio::test]
    async fn explicit_stop_session_does_not_broadcast_team_session_stopped() {
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_and_broadcaster();
        let created = svc
            .create_team(
                "user-test",
                single_agent_team_request("Explicit Stop No Stopped Broadcast"),
            )
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();

        svc.stop_session("user-test", &created.id).await.unwrap();

        let stopped_count = broadcaster
            .events_by_name("team.sessionStatusChanged")
            .into_iter()
            .filter(|event| event.data.get("status").and_then(serde_json::Value::as_str) == Some("stopped"))
            .count();
        assert_eq!(stopped_count, 0, "explicit stop must not broadcast a stopped status");
    }

    #[test]
    fn idle_collectable_team_member_accepts_idle_pending_aionrs_runtime() {
        let task = AgentInstance::Mock(Arc::new(ModeSettingAgent::idle_pending_aionrs("aionrs-idle")));

        assert!(super::is_idle_collectable_team_member(&task, now_ms(), 300_000));
    }

    #[test]
    fn idle_collectable_team_member_rejects_running_aionrs_runtime() {
        let task = AgentInstance::Mock(Arc::new(
            ModeSettingAgent::accepts_mode("aionrs-running")
                .with_agent_type(AgentType::Aionrs)
                .with_status(Some(ConversationStatus::Running))
                .with_last_activity(now_ms() - 600_000),
        ));

        assert!(!super::is_idle_collectable_team_member(&task, now_ms(), 300_000));
    }

    #[tokio::test]
    async fn idle_cleanup_stops_team_session_when_aionrs_member_is_idle_pending() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", team_with_aionrs_worker_request("Idle Aionrs Cleanup"))
            .await
            .unwrap();
        let lead = created.assistants.iter().find(|agent| agent.role == "lead").unwrap();
        let acp_worker = created.assistants.iter().find(|agent| agent.name == "Worker").unwrap();
        let aionrs_worker = created.assistants.iter().find(|agent| agent.name == "Butler").unwrap();
        task_manager.insert_idle_finished_agent(&lead.conversation_id);
        task_manager.insert_idle_finished_agent(&acp_worker.conversation_id);
        task_manager.insert_idle_pending_aionrs_agent(&aionrs_worker.conversation_id);

        svc.ensure_session("user-test", &created.id).await.unwrap();

        let unhandled = svc
            .cleanup_idle_team_runtime_tasks(
                vec![lead.conversation_id.clone(), acp_worker.conversation_id.clone()],
                &ActiveLeaseRegistry::new(),
                300_000,
            )
            .await;

        assert!(unhandled.is_empty());
        assert_eq!(svc.session_count_for_test(), 0);
        assert_eq!(task_manager.active_count(), 0);
    }

    #[tokio::test]
    async fn team_idle_cleanup_coordinator_delegates_to_team_service() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Idle Coordinator"))
            .await
            .unwrap();
        for agent in &created.assistants {
            task_manager.insert_idle_finished_agent(&agent.conversation_id);
        }

        svc.ensure_session("user-test", &created.id).await.unwrap();
        let coordinator = TeamIdleCleanupCoordinator::new(svc.clone(), Arc::new(ActiveLeaseRegistry::new()));

        let unhandled = coordinator
            .cleanup_idle_conversations(vec![created.assistants[0].conversation_id.clone()], 300_000)
            .await;

        assert!(unhandled.is_empty());
        assert_eq!(svc.session_count_for_test(), 0);
        assert_eq!(task_manager.active_count(), 0);
    }

    #[tokio::test]
    async fn manual_add_agent_in_active_session_emits_runtime_ready_after_background_attach() {
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_and_broadcaster();
        let created = svc
            .create_team("user-test", single_agent_team_request("Manual Runtime Events"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();

        let added = svc
            .add_agent(
                "user-test",
                &created.id,
                AddAgentRequest {
                    name: "Worker".to_owned(),
                    role: "teammate".to_owned(),
                    backend: Some("acp".to_owned()),
                    model: "claude".to_owned(),
                    assistant_id: None,
                    member_rules: None,
                },
            )
            .await
            .unwrap();

        let events = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                let events = broadcaster.events_by_name("team.agentRuntimeStatusChanged");
                let added_events: Vec<_> = events
                    .into_iter()
                    .filter(|event| {
                        event.data.get("slot_id").and_then(serde_json::Value::as_str) == Some(added.slot_id.as_str())
                    })
                    .collect();
                if added_events
                    .iter()
                    .any(|event| event.data.get("status").and_then(serde_json::Value::as_str) == Some("ready"))
                {
                    break added_events;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("runtime ready event should be emitted");
        let statuses: Vec<&str> = events
            .iter()
            .map(|event| event.data.get("status").and_then(serde_json::Value::as_str).unwrap())
            .collect();

        assert_eq!(statuses, vec!["pending", "ready"]);
        let session = Arc::clone(&svc.sessions.get(&created.id).expect("session").session);
        assert_eq!(session.event_loops().len(), 2, "new slot must own one event loop");
        assert!(session.event_loops().has(&added.slot_id));
        assert_eq!(
            session.member_runtimes().snapshot(&added.slot_id),
            crate::member_runtime::MemberRuntimeSnapshot::Ready
        );
    }

    #[tokio::test]
    async fn dynamic_member_is_reserved_before_membership_event() {
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_and_broadcaster();
        let created = svc
            .create_team("user-test", single_agent_team_request("Reservation ordering"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        let observed = Arc::new(std::sync::Mutex::new(None));
        let observed_for_event = Arc::clone(&observed);
        broadcaster.set_observer(Arc::new(move |event| {
            if event.name != crate::events::TEAM_AGENT_SPAWNED_EVENT {
                return;
            }
            let slot_id = event
                .data
                .get("assistant")
                .and_then(|assistant| assistant.get("slot_id"))
                .and_then(serde_json::Value::as_str);
            if let Some(slot_id) = slot_id {
                *observed_for_event.lock().unwrap() = Some(session.member_runtimes().snapshot(slot_id));
            }
        }));

        svc.add_agent(
            "user-test",
            &created.id,
            AddAgentRequest {
                name: "Worker".to_owned(),
                role: "teammate".to_owned(),
                backend: Some("acp".to_owned()),
                model: "claude".to_owned(),
                assistant_id: None,
                member_rules: None,
            },
        )
        .await
        .unwrap();

        assert!(matches!(
            observed.lock().unwrap().as_ref(),
            Some(
                crate::member_runtime::MemberRuntimeSnapshot::Attaching { .. }
                    | crate::member_runtime::MemberRuntimeSnapshot::Ready
            )
        ));
    }

    #[tokio::test]
    async fn set_session_mode_persists_team_mode_and_new_agents_inherit_it() {
        let (svc, repo, _task_manager, conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Team Mode Seed"))
            .await
            .unwrap();

        svc.set_session_mode("user-test", &created.id, "full_auto")
            .await
            .unwrap();

        let row = repo
            .get_team("user-test", &created.id)
            .await
            .unwrap()
            .expect("team row");
        assert_eq!(row.session_mode.as_deref(), Some("full_auto"));

        let added = svc
            .add_agent(
                "user-test",
                &created.id,
                AddAgentRequest {
                    name: "Worker".to_owned(),
                    role: "teammate".to_owned(),
                    backend: Some("acp".to_owned()),
                    model: "claude".to_owned(),
                    assistant_id: None,
                    member_rules: None,
                },
            )
            .await
            .unwrap();
        let extra = conv_repo
            .get_extra(&added.conversation_id)
            .expect("added conversation extra");

        assert_eq!(
            extra.get("session_mode").and_then(serde_json::Value::as_str),
            Some("full_auto")
        );
    }

    #[tokio::test]
    async fn set_session_mode_does_not_persist_agent_seed_when_active_runtime_rejects_mode() {
        let accepting_conversation_id = "conv-accepts";
        let rejecting_conversation_id = "conv-rejects";
        let task_manager = Arc::new(StaticTaskManager::new(HashMap::from([
            (
                accepting_conversation_id.to_owned(),
                AgentInstance::Mock(Arc::new(ModeSettingAgent::accepts_mode(accepting_conversation_id))),
            ),
            (
                rejecting_conversation_id.to_owned(),
                AgentInstance::Mock(Arc::new(ModeSettingAgent::rejects_mode(
                    rejecting_conversation_id,
                    "Value 'read-only' is not selectable for config option 'mode'",
                ))),
            ),
        ])));
        let (svc, repo, _task_manager, conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager);
        let created = svc
            .create_team("user-test", single_agent_team_request("Partial Mode Seed"))
            .await
            .unwrap();
        let mut row = repo
            .get_team("user-test", &created.id)
            .await
            .unwrap()
            .expect("team row");
        row.agents = serde_json::json!([
            {
                "slot_id": "slot-accepts",
                "name": "Codex CLI",
                "role": "lead",
                "conversation_id": accepting_conversation_id,
                "backend": "codex",
                "model": "openai.gpt-5.5",
                "assistant_id": "bare:codex"
            },
            {
                "slot_id": "slot-rejects",
                "name": "Claude Code",
                "role": "teammate",
                "conversation_id": rejecting_conversation_id,
                "backend": "claude",
                "model": "global.anthropic.claude-opus-4-8",
                "assistant_id": "bare:claude"
            }
        ])
        .to_string();
        repo.update_team(
            "user-test",
            &created.id,
            &aionui_db::UpdateTeamParams {
                agents: Some(row.agents),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        conv_repo
            .create(&aionui_db::models::ConversationRow {
                id: accepting_conversation_id.to_owned(),
                user_id: "user-test".to_owned(),
                name: "Codex CLI".to_owned(),
                r#type: AgentType::Acp.serde_name().to_owned(),
                extra: serde_json::json!({
                    "current_mode_id": "default",
                    "session_mode": "default"
                })
                .to_string(),
                model: None,
                status: Some("pending".to_owned()),
                source: None,
                channel_chat_id: None,
                pinned: false,
                pinned_at: None,
                created_at: now_ms(),
                updated_at: now_ms(),
                project_id: None,
                folder_id: None,
                name_source: None,
            })
            .await
            .unwrap();
        conv_repo
            .create(&aionui_db::models::ConversationRow {
                id: rejecting_conversation_id.to_owned(),
                user_id: "user-test".to_owned(),
                name: "Claude Code".to_owned(),
                r#type: AgentType::Acp.serde_name().to_owned(),
                extra: serde_json::json!({
                    "current_mode_id": "default",
                    "session_mode": "default"
                })
                .to_string(),
                model: None,
                status: Some("pending".to_owned()),
                source: None,
                channel_chat_id: None,
                pinned: false,
                pinned_at: None,
                created_at: now_ms(),
                updated_at: now_ms(),
                project_id: None,
                folder_id: None,
                name_source: None,
            })
            .await
            .unwrap();

        svc.set_session_mode("user-test", &created.id, "read-only")
            .await
            .unwrap();

        let team = repo
            .get_team("user-test", &created.id)
            .await
            .unwrap()
            .expect("team row");
        assert_eq!(team.session_mode.as_deref(), Some("read-only"));

        let accepting_extra = conv_repo.get_extra(accepting_conversation_id).unwrap();
        assert_eq!(
            accepting_extra.get("session_mode").and_then(serde_json::Value::as_str),
            Some("read-only")
        );

        let rejecting_extra = conv_repo.get_extra(rejecting_conversation_id).unwrap();
        assert_eq!(
            rejecting_extra.get("session_mode").and_then(serde_json::Value::as_str),
            Some("default")
        );
    }

    #[tokio::test]
    async fn run_state_returns_none_without_session_and_does_not_create_session() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Run State"))
            .await
            .unwrap();
        svc.stop_session("user-test", &created.id).await.unwrap();

        assert_eq!(svc.session_count_for_test(), 0);

        let state = svc.get_run_state("user-test", &created.id).await.unwrap();

        assert!(state.active_run.is_none());
        assert_eq!(svc.session_count_for_test(), 0);
    }

    #[tokio::test]
    async fn config_options_returns_snapshot_without_creating_team_session() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Config Options"))
            .await
            .unwrap();
        let conversation_id = &created.assistants[0].conversation_id;

        assert_eq!(svc.session_count_for_test(), 0);

        let options = svc
            .get_conversation_config_options("user-test", &created.id, conversation_id)
            .await
            .unwrap();

        assert_eq!(options.config_options[0].id, "model");
        assert_eq!(svc.session_count_for_test(), 0);
    }

    #[tokio::test]
    async fn run_state_returns_current_active_payload() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Active Run State"))
            .await
            .unwrap();

        let ack = svc.send_message("user-test", &created.id, "hello", None).await.unwrap();
        let state = svc.get_run_state("user-test", &created.id).await.unwrap();
        let active_run = state.active_run.expect("active run state");

        assert_eq!(active_run.team_id, created.id);
        assert_eq!(active_run.team_run_id, ack.run.team_run_id);
        assert_eq!(active_run.status, ack.run.status);
        assert_eq!(active_run.target_slot_id, ack.run.target_slot_id);
        assert_eq!(active_run.target_role, ack.run.target_role);
        assert_eq!(active_run.queued_intent_count, 1);
        assert_eq!(active_run.slot_work.len(), 1);
        assert_eq!(active_run.slot_work[0].slot_id, ack.run.slot_work[0].slot_id);
    }

    #[tokio::test]
    async fn config_options_return_member_runtime_snapshot() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Team Config"))
            .await
            .unwrap();
        let conversation_id = created.assistants[0].conversation_id.clone();

        let response = svc
            .get_conversation_config_options("user-test", &created.id, &conversation_id)
            .await
            .unwrap();

        let model = response
            .config_options
            .iter()
            .find(|option| option.id == "model")
            .expect("model config option");
        assert_eq!(model.current_value.as_deref(), Some("claude"));
    }

    #[tokio::test]
    async fn config_options_reports_runtime_not_ready_for_member_conversation() {
        let (svc, _repo, _task_manager, conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Team Config Pending"))
            .await
            .unwrap();
        let conversation_id = created.assistants[0].conversation_id.clone();
        conv_repo.mark_runtime_not_ready(&conversation_id);

        let err = svc
            .get_conversation_config_options("user-test", &created.id, &conversation_id)
            .await
            .expect_err("member runtime readiness should be reported distinctly");

        assert!(matches!(
            err,
            crate::error::TeamError::RuntimeNotReady {
                conversation_id: ref id
            } if id == &conversation_id
        ));
    }

    #[tokio::test]
    async fn config_options_reject_non_member_conversation() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Team Config Reject"))
            .await
            .unwrap();

        let err = svc
            .get_conversation_config_options("user-test", &created.id, "other-conversation")
            .await
            .expect_err("non-member conversation must be rejected");

        assert!(matches!(err, crate::error::TeamError::AgentNotFound(_)));
    }

    #[tokio::test]
    async fn config_options_reject_cross_user_access() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Team Config Owner"))
            .await
            .unwrap();
        let conversation_id = created.assistants[0].conversation_id.clone();

        let err = svc
            .get_conversation_config_options("other-user", &created.id, &conversation_id)
            .await
            .expect_err("team config options must reject cross-user access");

        assert!(matches!(err, crate::error::TeamError::TeamNotFound(_)));
    }

    fn runtime_status_count(
        broadcaster: &crate::test_utils::workspace_harness::RecordingBroadcaster,
        slot_id: &str,
        status: &str,
    ) -> usize {
        broadcaster
            .events_by_name("team.agentRuntimeStatusChanged")
            .into_iter()
            .filter(|event| {
                event.data.get("slot_id").and_then(serde_json::Value::as_str) == Some(slot_id)
                    && event.data.get("status").and_then(serde_json::Value::as_str) == Some(status)
            })
            .count()
    }

    #[tokio::test]
    async fn config_options_repairs_evicted_ready_member() {
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_and_broadcaster();
        let created = svc
            .create_team("user-test", two_agent_team_request("Config Repair"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).expect("session").session);
        mark_member_runtime_ready(&session, &worker.slot_id);

        let err = svc
            .get_conversation_config_options("user-test", &created.id, &worker.conversation_id)
            .await
            .expect_err("an evicted Ready member must be repaired before config options are read");

        assert!(matches!(
            err,
            TeamError::MemberRuntimeStarting {
                ref team_id,
                ref slot_id,
                ref conversation_id
            } if team_id == &created.id
                && slot_id == &worker.slot_id
                && conversation_id == &worker.conversation_id
        ));
        assert_eq!(
            runtime_status_count(broadcaster.as_ref(), &worker.slot_id, "pending"),
            1,
            "repair must broadcast Pending exactly once"
        );
    }

    #[tokio::test]
    async fn config_options_passes_when_ready_member_has_task() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Config Has Task"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).expect("session").session);
        mark_member_runtime_ready(&session, &worker.slot_id);
        task_manager.insert_mode_agent(&worker.conversation_id);

        let options = svc
            .get_conversation_config_options("user-test", &created.id, &worker.conversation_id)
            .await
            .expect("a Ready member with a live task remains configurable");

        assert!(options.config_options.iter().any(|option| option.id == "model"));
        assert_eq!(
            session.member_runtimes().snapshot(&worker.slot_id),
            MemberRuntimeSnapshot::Ready
        );
        assert_eq!(
            runtime_status_count(broadcaster.as_ref(), &worker.slot_id, "pending"),
            0,
            "a ready member with a task must not trigger a repair"
        );
    }

    #[tokio::test]
    async fn set_model_repairs_evicted_member_without_early_persist() {
        let (svc, _repo, _task_manager, conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_and_broadcaster();
        let created = svc
            .create_team("user-test", two_agent_team_request("Config Set Repair"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).expect("session").session);
        mark_member_runtime_ready(&session, &worker.slot_id);
        let team_before = svc.get_team("user-test", &created.id).await.unwrap();
        let model_before = team_before
            .assistants
            .iter()
            .find(|agent| agent.slot_id == worker.slot_id)
            .unwrap()
            .model
            .clone();
        let extra_before = conv_repo.get_extra(&worker.conversation_id).unwrap();
        let current_model_before = extra_before.get("current_model_id").cloned();

        let err = svc
            .set_conversation_config_option(
                "user-test",
                &created.id,
                &worker.conversation_id,
                "model",
                SetConfigOptionRequest {
                    value: "gpt-5.9-switched".to_owned(),
                },
            )
            .await
            .expect_err("an evicted Ready member must be repaired before a model switch");

        assert!(matches!(
            err,
            TeamError::MemberRuntimeStarting { ref slot_id, .. } if slot_id == &worker.slot_id
        ));
        let team_after = svc.get_team("user-test", &created.id).await.unwrap();
        let model_after = team_after
            .assistants
            .iter()
            .find(|agent| agent.slot_id == worker.slot_id)
            .unwrap()
            .model
            .clone();
        assert_eq!(model_after, model_before, "roster model must not be persisted early");
        let extra_after = conv_repo.get_extra(&worker.conversation_id).unwrap();
        assert_eq!(
            extra_after.get("current_model_id").cloned(),
            current_model_before,
            "conversation model must not be persisted early"
        );
        assert_eq!(
            runtime_status_count(broadcaster.as_ref(), &worker.slot_id, "pending"),
            1
        );
    }

    #[tokio::test]
    async fn config_options_keeps_dormant_member_behavior() {
        let (svc, _repo, _task_manager, conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_and_broadcaster();
        let created = svc
            .create_team("user-test", two_agent_team_request("Config Dormant"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).expect("session").session);
        conv_repo.mark_runtime_not_ready(&worker.conversation_id);

        let dormant_err = svc
            .get_conversation_config_options("user-test", &created.id, &worker.conversation_id)
            .await
            .expect_err("a dormant member must still report runtime not ready");
        assert!(matches!(
            dormant_err,
            TeamError::RuntimeNotReady { ref conversation_id }
                if conversation_id == &worker.conversation_id
        ));
        assert_eq!(
            session.member_runtimes().snapshot(&worker.slot_id),
            MemberRuntimeSnapshot::Absent,
            "a dormant member must not be woken by config options"
        );
        assert_eq!(
            runtime_status_count(broadcaster.as_ref(), &worker.slot_id, "pending"),
            0
        );

        mark_member_runtime_failed(&session, &worker.slot_id);
        let failed_err = svc
            .get_conversation_config_options("user-test", &created.id, &worker.conversation_id)
            .await
            .expect_err("a failed member must not be auto-attached by config options");
        assert!(matches!(
            failed_err,
            TeamError::RuntimeNotReady { ref conversation_id }
                if conversation_id == &worker.conversation_id
        ));
        assert!(matches!(
            session.member_runtimes().snapshot(&worker.slot_id),
            MemberRuntimeSnapshot::Failed { .. }
        ));
        assert_eq!(
            runtime_status_count(broadcaster.as_ref(), &worker.slot_id, "pending"),
            0
        );
    }

    #[tokio::test]
    async fn config_options_toctou_rechecks_once() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Config TOCTOU"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).expect("session").session);
        mark_member_runtime_ready(&session, &worker.slot_id);
        task_manager.insert_mode_agent(&worker.conversation_id);
        conv_repo.mark_runtime_not_ready(&worker.conversation_id);
        task_manager.arm_evict_on_next_read();

        let err = svc
            .get_conversation_config_options("user-test", &created.id, &worker.conversation_id)
            .await
            .expect_err("a task evicted between preflight and call must be repaired once");

        assert!(matches!(
            err,
            TeamError::MemberRuntimeStarting { ref slot_id, .. } if slot_id == &worker.slot_id
        ));
        assert!(
            task_manager.get_task(&worker.conversation_id).is_none(),
            "the downstream failure must have been preceded by the task eviction"
        );
        assert_eq!(
            runtime_status_count(broadcaster.as_ref(), &worker.slot_id, "pending"),
            1
        );
    }

    #[tokio::test]
    async fn set_model_toctou_repairs_before_persist() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Config Set TOCTOU"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).expect("session").session);
        mark_member_runtime_ready(&session, &worker.slot_id);
        task_manager.insert_mode_agent(&worker.conversation_id);
        conv_repo.mark_runtime_not_ready(&worker.conversation_id);
        task_manager.arm_evict_on_next_read();
        let team_before = svc.get_team("user-test", &created.id).await.unwrap();
        let model_before = team_before
            .assistants
            .iter()
            .find(|agent| agent.slot_id == worker.slot_id)
            .unwrap()
            .model
            .clone();

        let err = svc
            .set_conversation_config_option(
                "user-test",
                &created.id,
                &worker.conversation_id,
                "model",
                SetConfigOptionRequest {
                    value: "gpt-5.9-switched".to_owned(),
                },
            )
            .await
            .expect_err("a model switch racing an eviction must repair and return Starting");

        assert!(matches!(
            err,
            TeamError::MemberRuntimeStarting { ref slot_id, .. } if slot_id == &worker.slot_id
        ));
        let team_after = svc.get_team("user-test", &created.id).await.unwrap();
        let model_after = team_after
            .assistants
            .iter()
            .find(|agent| agent.slot_id == worker.slot_id)
            .unwrap()
            .model
            .clone();
        assert_eq!(model_after, model_before, "roster model must not be persisted early");
        assert_eq!(
            runtime_status_count(broadcaster.as_ref(), &worker.slot_id, "pending"),
            1
        );
    }

    #[tokio::test]
    async fn set_config_option_toctou_repairs_before_persist() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Config Set TOCTOU After Get"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).expect("session").session);
        mark_member_runtime_ready(&session, &worker.slot_id);
        task_manager.insert_mode_agent(&worker.conversation_id);
        // get_config_options keeps succeeding; only the set call reports
        // RuntimeNotReady after the preflight read evicted the task.
        conv_repo.mark_runtime_not_ready_on_set(&worker.conversation_id);
        task_manager.arm_evict_on_next_read();
        let team_before = svc.get_team("user-test", &created.id).await.unwrap();
        let model_before = team_before
            .assistants
            .iter()
            .find(|agent| agent.slot_id == worker.slot_id)
            .unwrap()
            .model
            .clone();
        let current_model_before = conv_repo
            .get_extra(&worker.conversation_id)
            .and_then(|extra| extra.get("current_model_id").cloned());

        let err = svc
            .set_conversation_config_option(
                "user-test",
                &created.id,
                &worker.conversation_id,
                "model",
                SetConfigOptionRequest {
                    value: "gpt-5.9-switched".to_owned(),
                },
            )
            .await
            .expect_err("a set-stage eviction must repair and return Starting");

        assert!(matches!(
            err,
            TeamError::MemberRuntimeStarting { ref slot_id, .. } if slot_id == &worker.slot_id
        ));
        let team_after = svc.get_team("user-test", &created.id).await.unwrap();
        let model_after = team_after
            .assistants
            .iter()
            .find(|agent| agent.slot_id == worker.slot_id)
            .unwrap()
            .model
            .clone();
        assert_eq!(model_after, model_before, "roster model must not be persisted early");
        assert_eq!(
            conv_repo
                .get_extra(&worker.conversation_id)
                .and_then(|extra| extra.get("current_model_id").cloned()),
            current_model_before,
            "conversation model must not be persisted early"
        );
        assert!(
            task_manager.get_task(&worker.conversation_id).is_none(),
            "the preflight read must have evicted the task before the set call"
        );
        assert_eq!(
            runtime_status_count(broadcaster.as_ref(), &worker.slot_id, "pending"),
            1
        );
    }

    #[tokio::test]
    async fn config_options_removing_and_absent_member_never_trigger_repair() {
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_and_broadcaster();
        let created = svc
            .create_team("user-test", two_agent_team_request("Config Removed Member"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).expect("session").session);
        mark_member_runtime_ready(&session, &worker.slot_id);

        let remove = match session.member_runtimes().begin_remove(&worker.slot_id) {
            BeginRemove::Start(lease) => lease,
            other => panic!("removal setup must start, got {other:?}"),
        };
        let removing_err = svc
            .get_conversation_config_options("user-test", &created.id, &worker.conversation_id)
            .await
            .expect_err("a removing member must report starting, not pass through");
        assert!(matches!(
            removing_err,
            TeamError::MemberRuntimeStarting { ref slot_id, .. } if slot_id == &worker.slot_id
        ));
        assert_eq!(
            runtime_status_count(broadcaster.as_ref(), &worker.slot_id, "pending"),
            0,
            "a removing member must not broadcast Pending or spawn a repair"
        );

        assert!(session.member_runtimes().finish_remove(&remove));
        assert_eq!(
            session.member_runtimes().snapshot(&worker.slot_id),
            MemberRuntimeSnapshot::Absent
        );
        // With the member entry gone, the preflight must not start an attach;
        // the request passes through to the conversation port (the fake port
        // reports its snapshot options).
        let _ = svc
            .get_conversation_config_options("user-test", &created.id, &worker.conversation_id)
            .await;
        assert_eq!(
            session.member_runtimes().snapshot(&worker.slot_id),
            MemberRuntimeSnapshot::Absent,
            "a removed member must not be re-attached by config options"
        );
        assert_eq!(
            runtime_status_count(broadcaster.as_ref(), &worker.slot_id, "pending"),
            0
        );
    }

    #[tokio::test]
    async fn config_options_concurrent_get_repairs_once() {
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_and_broadcaster();
        let created = svc
            .create_team("user-test", two_agent_team_request("Config Concurrent"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).expect("session").session);
        mark_member_runtime_ready(&session, &worker.slot_id);

        let (first, second) = tokio::join!(
            svc.get_conversation_config_options("user-test", &created.id, &worker.conversation_id),
            svc.get_conversation_config_options("user-test", &created.id, &worker.conversation_id),
        );

        assert!(matches!(
            first,
            Err(TeamError::MemberRuntimeStarting { ref slot_id, .. }) if slot_id == &worker.slot_id
        ));
        assert!(matches!(
            second,
            Err(TeamError::MemberRuntimeStarting { ref slot_id, .. }) if slot_id == &worker.slot_id
        ));
        assert_eq!(
            runtime_status_count(broadcaster.as_ref(), &worker.slot_id, "pending"),
            1,
            "concurrent GETs must start at most one repair attach"
        );
    }

    #[tokio::test]
    async fn config_options_reports_runtime_not_ready_when_registry_stopped() {
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_and_broadcaster();
        let created = svc
            .create_team("user-test", two_agent_team_request("Config Stopped"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).expect("session").session);
        mark_member_runtime_ready(&session, &worker.slot_id);
        assert!(session.member_runtimes().stop());

        let err = svc
            .get_conversation_config_options("user-test", &created.id, &worker.conversation_id)
            .await
            .expect_err("a stopped runtime registry must report runtime not ready");

        assert!(matches!(
            err,
            TeamError::RuntimeNotReady { ref conversation_id }
                if conversation_id == &worker.conversation_id
        ));
        assert_eq!(
            runtime_status_count(broadcaster.as_ref(), &worker.slot_id, "pending"),
            0
        );
    }

    // -- REQ-034: conversation-scoped team context clear -----------------------

    #[tokio::test]
    async fn context_reset_offer_uses_live_roster_and_excludes_lead_and_non_team() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", two_agent_team_request("Offer Roster"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let lead = created.assistants.iter().find(|a| a.role == "lead").unwrap().clone();
        let worker = created
            .assistants
            .iter()
            .find(|a| a.role == "teammate")
            .unwrap()
            .clone();
        let session = Arc::clone(&svc.sessions.get(&created.id).expect("session").session);

        assert!(
            !svc.context_reset_offer_for_conversation("user-test", &worker.conversation_id)
                .await,
            "a dormant member (runtime not ready) must not be offered CLEAR"
        );
        mark_member_runtime_ready(&session, &worker.slot_id);
        assert!(
            svc.context_reset_offer_for_conversation("user-test", &worker.conversation_id)
                .await,
            "ready non-lead ACP member must be offered CLEAR"
        );
        assert!(
            !svc.context_reset_offer_for_conversation("user-test", &lead.conversation_id)
                .await,
            "the lead is never offered CLEAR"
        );
        assert!(
            !svc.context_reset_offer_for_conversation("user-test", "no-such-conversation")
                .await,
            "unknown/non-team conversations must fail closed"
        );
        assert!(
            !svc.context_reset_offer_for_conversation("other-user", &worker.conversation_id)
                .await,
            "a foreign user must not get an offer"
        );

        // Live roster flip: after change_leader the old lead becomes a non-lead
        // member, but both slots get a queued membership-change notice, so
        // availability is Busy (not Ready) and CLEAR is not offered yet.
        svc.change_leader("user-test", &created.id, &worker.slot_id)
            .await
            .unwrap();
        assert!(
            !svc.context_reset_offer_for_conversation("user-test", &worker.conversation_id)
                .await,
            "the new lead must not be offered CLEAR"
        );
        assert!(
            !svc.context_reset_offer_for_conversation("user-test", &lead.conversation_id)
                .await,
            "a Busy demoted member must not be offered CLEAR"
        );
        let team = svc.load_owned_team("user-test", &created.id).await.unwrap();
        let demoted = team
            .agents
            .iter()
            .find(|a| a.conversation_id == lead.conversation_id)
            .unwrap();
        let demoted_capability = svc
            .context_reset_capability_for_session("user-test", demoted, Some(session.as_ref()))
            .await
            .unwrap();
        assert!(
            demoted_capability.supported,
            "the demoted former lead is now a non-lead reset-capable member"
        );
        assert_eq!(
            demoted_capability.availability,
            TeamContextResetAvailability::Busy,
            "queued membership notice keeps the demoted slot Busy until drained"
        );
        let promoted = team
            .agents
            .iter()
            .find(|a| a.conversation_id == worker.conversation_id)
            .unwrap();
        let promoted_capability = svc
            .context_reset_capability_for_session("user-test", promoted, Some(session.as_ref()))
            .await
            .unwrap();
        assert_eq!(
            promoted_capability.availability,
            TeamContextResetAvailability::LeaderNotTargetable,
            "the roster flip marks the promoted slot as lead"
        );

        // BUG-169: aionrs non-lead members are eligible for CLEAR too.
        let aionrs_team = svc
            .create_team("user-test", team_with_aionrs_worker_request("Offer Aionrs"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &aionrs_team.id).await.unwrap();
        let butler = aionrs_team.assistants.iter().find(|a| a.name == "Butler").unwrap();
        let aionrs_lead = aionrs_team.assistants.iter().find(|a| a.role == "lead").unwrap();
        let aionrs_session = Arc::clone(&svc.sessions.get(&aionrs_team.id).expect("session").session);
        mark_member_runtime_ready(&aionrs_session, &butler.slot_id);
        assert!(
            svc.context_reset_offer_for_conversation("user-test", &butler.conversation_id)
                .await,
            "aionrs non-lead member must be offered CLEAR"
        );
        assert!(
            !svc.context_reset_offer_for_conversation("user-test", &aionrs_lead.conversation_id)
                .await,
            "the aionrs team lead is never offered CLEAR"
        );
    }

    #[tokio::test]
    async fn context_reset_offer_requires_ready_availability() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", two_agent_team_request("Offer Availability"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|a| a.role == "teammate")
            .unwrap()
            .clone();

        // No live session → SessionStopped (supported but not Ready).
        assert!(
            !svc.context_reset_offer_for_conversation("user-test", &worker.conversation_id)
                .await,
            "SessionStopped member must not be offered CLEAR"
        );

        svc.ensure_session("user-test", &created.id).await.unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).expect("session").session);
        // Live session, member runtime absent → Dormant.
        assert!(
            !svc.context_reset_offer_for_conversation("user-test", &worker.conversation_id)
                .await,
            "Dormant member must not be offered CLEAR"
        );

        mark_member_runtime_ready(&session, &worker.slot_id);
        assert!(
            svc.context_reset_offer_for_conversation("user-test", &worker.conversation_id)
                .await,
            "Ready member must be offered CLEAR"
        );

        // Active/queued work flips availability to Busy → no offer.
        let lease = session
            .work_coordinator()
            .acquire_enqueue(EnqueueRequest {
                slot_id: worker.slot_id.clone(),
                role: TeamRunTargetRole::Teammate,
                source: WorkSource::UserMessage,
                binding: CausalBinding::UserVisible,
            })
            .unwrap();
        session
            .work_coordinator()
            .commit_enqueue(&lease, Some("queued-message".to_owned()))
            .unwrap();
        assert!(
            !svc.context_reset_offer_for_conversation("user-test", &worker.conversation_id)
                .await,
            "Busy member must not be offered CLEAR"
        );
    }

    #[tokio::test]
    async fn clear_agent_context_for_conversation_completes_and_preserves_state() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Conversation Clear"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap()
            .clone();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        mark_member_runtime_ready(&session, &worker.slot_id);
        task_manager.insert_mode_agent(&worker.conversation_id);
        task_manager.reset_kills();
        let _ = session.scheduler().take_needs_role_prompt(&worker.slot_id).await;
        session
            .mailbox()
            .write(
                &created.id,
                &worker.slot_id,
                "lead",
                MailboxMessageType::Message,
                "keep me unread",
                None,
            )
            .await
            .unwrap();
        let notices_before = broadcaster.events_by_name("team.teammateMessage").len();

        let outcome = svc
            .clear_agent_context_for_conversation("user-test", &worker.conversation_id)
            .await
            .unwrap();

        assert_eq!(outcome.reset_status, TeamContextResetStatus::Completed);
        assert_eq!(outcome.runtime_status, TeamContextResetRuntimeStatus::Ready);
        assert_eq!(outcome.preserved_unread_count, 1);
        assert_eq!(task_manager.kills(), vec![worker.conversation_id.clone()]);
        assert_eq!(
            conv_repo.get_extra(&worker.conversation_id).unwrap()["mock_acp_session_id"],
            serde_json::Value::Null
        );
        assert_eq!(
            session
                .mailbox()
                .peek_unread(&created.id, &worker.slot_id)
                .await
                .unwrap()
                .len(),
            1,
            "visible unread rows are preserved"
        );
        assert!(session.scheduler().take_needs_role_prompt(&worker.slot_id).await);
        assert_eq!(
            broadcaster.events_by_name("team.teammateMessage").len(),
            notices_before + 1,
            "the existing context-reset notice is projected"
        );
    }

    #[tokio::test]
    async fn clear_agent_context_for_conversation_rejects_busy_stopped_unsupported_leader() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Conversation Clear Preconditions"))
            .await
            .unwrap();
        let lead = created.assistants.iter().find(|a| a.role == "lead").unwrap().clone();
        let worker = created
            .assistants
            .iter()
            .find(|a| a.role == "teammate")
            .unwrap()
            .clone();

        // SessionStopped: no live session → reject before killing/mutating.
        let stopped = svc
            .clear_agent_context_for_conversation("user-test", &worker.conversation_id)
            .await
            .unwrap_err();
        assert!(
            matches!(
                stopped,
                TeamError::ContextResetUnavailable {
                    availability: TeamContextResetAvailability::SessionStopped,
                    ..
                }
            ),
            "{stopped:?}"
        );
        assert_eq!(
            conv_repo.get_extra(&worker.conversation_id).unwrap()["mock_acp_session_id"],
            "anchor"
        );
        assert!(task_manager.kills().is_empty());

        svc.ensure_session("user-test", &created.id).await.unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        mark_member_runtime_ready(&session, &worker.slot_id);
        task_manager.insert_mode_agent(&lead.conversation_id);
        task_manager.reset_kills();

        // Busy: active batch on the target.
        seed_running_batch(&session, &worker.slot_id);
        let busy = svc
            .clear_agent_context_for_conversation("user-test", &worker.conversation_id)
            .await
            .unwrap_err();
        assert!(
            matches!(
                busy,
                TeamError::ContextResetUnavailable {
                    availability: TeamContextResetAvailability::Busy,
                    ..
                }
            ),
            "{busy:?}"
        );
        assert_eq!(
            conv_repo.get_extra(&worker.conversation_id).unwrap()["mock_acp_session_id"],
            "anchor"
        );
        assert!(task_manager.kills().is_empty());

        let leader = svc
            .clear_agent_context_for_conversation("user-test", &lead.conversation_id)
            .await
            .unwrap_err();
        assert!(
            matches!(leader, TeamError::ContextResetLeaderNotTargetable { .. }),
            "{leader:?}"
        );

        let aionrs_team = svc
            .create_team(
                "user-test",
                team_with_aionrs_worker_request("Conversation Clear Aionrs"),
            )
            .await
            .unwrap();
        let butler = aionrs_team
            .assistants
            .iter()
            .find(|a| a.name == "Butler")
            .unwrap()
            .clone();
        // BUG-169: aionrs is supported now; without a live session the reset
        // is rejected as SessionStopped (not MemberUnsupported) before kill.
        let stopped_aionrs = svc
            .clear_agent_context_for_conversation("user-test", &butler.conversation_id)
            .await
            .unwrap_err();
        assert!(
            matches!(
                stopped_aionrs,
                TeamError::ContextResetUnavailable {
                    availability: TeamContextResetAvailability::SessionStopped,
                    ..
                }
            ),
            "{stopped_aionrs:?}"
        );
        assert!(task_manager.kills().is_empty());
    }
}
