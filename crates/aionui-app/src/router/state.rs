//! Module-level router states + their builders.
//!
//! `ModuleStates` is the bundle returned by `build_module_states`; each
//! `build_*_state` constructs one `*RouterState` from `AppServices`.

use std::sync::Arc;
use std::time::Instant;

use aionui_ai_agent::{AgentRouterState, AgentService, IWorkerTaskManager, RemoteAgentRouterState, RemoteAgentService};
use aionui_assistant::{
    AssistantAgentCatalogPort, AssistantError, AssistantRouterState, AssistantService, BuiltinAssistantRegistry,
};
use aionui_auth::extract_token_from_ws_headers;
use aionui_channel::ChannelRouterState;
use aionui_common::AgentKillReason;
use aionui_conversation::{ConversationRouterState, ConversationService};
use aionui_cron::{CronEventEmitter, CronRouterState, service::CronServiceDeps};
use aionui_db::{
    IAgentMetadataRepository, IAssistantDefinitionRepository, IAssistantOverlayRepository,
    IAssistantOverrideRepository, IAssistantPreferenceRepository, IAssistantRepository, IConversationRepository,
    IProviderRepository, SqliteAgentMetadataRepository, SqliteAssistantDefinitionRepository,
    SqliteAssistantOverlayRepository, SqliteAssistantOverrideRepository, SqliteAssistantPreferenceRepository,
    SqliteAssistantRepository, SqliteClientPreferenceRepository, SqliteConversationRepository,
    SqliteFeedbackDiagnosticsRepository, SqliteProviderRepository, SqliteRemoteAgentRepository,
    SqliteSettingsRepository,
};
use aionui_extension::{
    AssistantRuleDispatcher, ExtensionRegistry, ExtensionRouterState, ExtensionStateStore, ExternalPathsManager,
    HubIndexManager, HubInstaller, HubRouterState, SkillRouterState, resolve_install_target_dir_for_data_dir,
    resolve_scan_paths_for_data_dir, resolve_state_file_path,
};
use aionui_file::{FileRouterState, FileService, SnapshotService};
use aionui_mcp::{
    AionrsAdapter, AionuiAdapter, ClaudeAdapter, CodeBuddyAdapter, CodexAdapter, GeminiAdapter, McpAgentAdapter,
    McpConfigService, McpConnectionTestService, McpRouterState, McpSyncService, OpencodeAdapter, QwenAdapter,
};
use aionui_office::{ConversionService, OfficeRouterState, OfficecliWatchManager, ProxyService};
use aionui_project::{ProjectRouterState, ProjectService};
use aionui_realtime::{MessageRouter, SessionCheck, SessionRevalidator, TokenUserResolver, WsHandlerState};
use aionui_session_message::drainer::Drainer;
use aionui_session_message::state::SessionMessageRouterState;
use aionui_session_message::targets::MentionableTargets;
use aionui_shell::ShellRouterState;
use aionui_sidebar::{ArchiveTeardownPorts, SidebarRouterState, SidebarService};
use aionui_skill_runtime::{SkillRuntimeRouterState, SkillRuntimeService};
use aionui_system::{
    ClientPrefService, ConnectionTestRouterState, ConnectionTestService, FeedbackDiagnosticsService, ModelFetchService,
    ProtocolDetectionService, ProviderService, RuntimePrepareService, SettingsService, SystemRouterState,
    VersionCheckService,
};
use aionui_team::{
    AgentTurnCancellationPort, AgentTurnExecutionPort, NativeSlashCommandPort, TeamAssistantCatalogEntry,
    TeamAssistantCatalogPort, TeamConversationProvisioningPort, TeamProjectionMessageStore, TeamRouterState,
    TeamSessionService,
};

use crate::config::{IdentityMode, derive_encryption_key};
use crate::router::channel_restore::{ChannelOwnerResolution, resolve_channel_owner};
use crate::router::team_capability_resolver::TeamCapabilityResolver;
use crate::router::team_conversation_adapters::TeamConversationAdapters;
use crate::services::AppServices;

#[derive(Debug)]
pub struct RouterBuildError {
    stage: &'static str,
    message: &'static str,
    source: Option<anyhow::Error>,
}

impl RouterBuildError {
    pub fn new(stage: &'static str, message: &'static str) -> Self {
        Self {
            stage,
            message,
            source: None,
        }
    }

    pub fn with_source(mut self, source: impl Into<anyhow::Error>) -> Self {
        self.source = Some(source.into());
        self
    }

    pub fn stage(&self) -> &'static str {
        self.stage
    }

    pub fn message(&self) -> &'static str {
        self.message
    }
}

/// Map an assistant bootstrap failure to a router build error.
///
/// A [`AssistantError::ConcurrentBootstrapContention`] is benign and recoverable
/// (a transient concurrent-startup race), so it gets a distinct boundary stage
/// (`router.assistant.bootstrap.concurrency_contended`) that AionUi maps to a
/// gentle "retry/restart" message instead of the "local data corruption" false
/// alarm. The boundary code stays `BOOTSTRAP_SERVER_FAILED`; only the stage
/// differs (Sentry 135525166). All other errors keep the original stage.
fn assistant_bootstrap_build_error(error: AssistantError) -> RouterBuildError {
    if matches!(error, AssistantError::ConcurrentBootstrapContention(_)) {
        RouterBuildError::new(
            "router.assistant.bootstrap.concurrency_contended",
            "assistant storage bootstrap contended under concurrent startup",
        )
        .with_source(error)
    } else {
        RouterBuildError::new("router.assistant.bootstrap", "failed to bootstrap assistant storage").with_source(error)
    }
}

impl std::fmt::Display for RouterBuildError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.stage, self.message)
    }
}

impl std::error::Error for RouterBuildError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_ref()
            .map(|source| source.as_ref() as &(dyn std::error::Error + 'static))
    }
}

/// All module-level router states bundled into a single struct.
///
/// Reduces parameter bloat on router constructors and makes it easy for
/// tests to override individual modules.
pub struct ModuleStates {
    pub system: SystemRouterState,
    pub conversation: ConversationRouterState,
    pub remote_agent: RemoteAgentRouterState,
    pub agent: AgentRouterState,

    pub connection_test: ConnectionTestRouterState,
    pub file: FileRouterState,
    pub project: ProjectRouterState,
    pub sidebar: SidebarRouterState,
    pub mcp: McpRouterState,
    pub extension: ExtensionRouterState,
    pub hub: HubRouterState,
    pub skill: SkillRouterState,
    pub channel: ChannelRouterState,
    pub team: TeamRouterState,
    pub session_message: SessionMessageRouterState,
    pub skill_runtime: SkillRuntimeRouterState,
    pub cron: CronRouterState,
    pub office: OfficeRouterState,
    pub shell: ShellRouterState,
    pub assistant: AssistantRouterState,
}

fn build_module_state_phase<T>(boot: &Instant, phase: &'static str, build: impl FnOnce() -> T) -> T {
    tracing::info!(
        elapsed_ms = boot.elapsed().as_millis(),
        phase,
        "startup: module state phase started"
    );
    let value = build();
    tracing::info!(
        elapsed_ms = boot.elapsed().as_millis(),
        phase,
        "startup: module state phase completed"
    );
    value
}

/// Components needed to start the channel orchestrator.
///
/// Returned alongside `ChannelRouterState` by `build_channel_state`.
/// The caller must spawn the orchestrator as a background task.
pub struct ChannelOrchestratorComponents {
    pub orchestrator: aionui_channel::orchestrator::ChannelOrchestrator,
    pub message_rx: tokio::sync::mpsc::Receiver<aionui_channel::types::UnifiedIncomingMessage>,
    pub confirm_rx: tokio::sync::mpsc::Receiver<(String, String)>,
    pub manager: Arc<aionui_channel::manager::ChannelManager>,
    pub plugin_factory: Arc<aionui_channel::manager::PluginFactory>,
    pub owner_user_id: Option<String>,
    /// Four-state owner resolution for the channel restore coordinator (BUG-121).
    pub owner_resolution: ChannelOwnerResolution,
}

/// Build all default `ModuleStates` from application services.
pub async fn build_module_states(
    services: &AppServices,
) -> Result<(ModuleStates, ChannelOrchestratorComponents), RouterBuildError> {
    let boot = Instant::now();
    tracing::info!("startup: module state build started");

    let (ext_state, hub_state, mut skill_state) = build_extension_states(services).await;
    tracing::info!(
        elapsed_ms = boot.elapsed().as_millis(),
        "startup: extension states built"
    );

    let scan_paths = resolve_scan_paths_for_data_dir(&services.data_dir);
    if let Err(error) = ext_state.registry.initialize_with_scan_paths(scan_paths).await {
        tracing::warn!(
            code = "BOOTSTRAP_DEGRADED_EXTENSION_REGISTRY",
            stage = "extension.registry.initialize",
            error = %error,
            "extension registry initialize failed"
        );
    }
    tracing::info!(
        elapsed_ms = boot.elapsed().as_millis(),
        "startup: extension registry initialized"
    );

    let assistant = build_assistant_state(services);
    if services.identity_mode.is_local() {
        assistant
            .service
            .bootstrap_assistant_storage()
            .await
            .map_err(assistant_bootstrap_build_error)?;
    } else {
        assistant
            .service
            .bootstrap_assistant_storage_external()
            .await
            .map_err(assistant_bootstrap_build_error)?;
    }
    let cron = build_cron_state(services);
    // Cron builds its own ConversationService (not a clone of the shared one),
    // so wire the assistant rule dispatcher here — otherwise scheduled runs
    // resolve empty rules. Mirrors the interactive path in build_conversation_state.
    cron.conversation_service
        .with_assistant_dispatcher(assistant.service.clone() as Arc<dyn AssistantRuleDispatcher>);
    cron.cron_service.init().await;
    tracing::info!(
        elapsed_ms = boot.elapsed().as_millis(),
        "startup: cron state initialized"
    );

    // The agent catalog already hydrated at startup (see `lib.rs`).
    // Extension-contributed rows will land in `agent_metadata` in a
    // later step; for now we rely on the builtin + internal seed rows.

    let dispatcher: Arc<dyn AssistantRuleDispatcher> = assistant.service.clone();
    skill_state.assistant_dispatcher = Some(dispatcher);
    // REQ-025: a rule save refreshes every bound conversation's pending
    // revision in the background; the save response never waits on it.
    let assistant_rules_listener = Arc::new(crate::assistant_rules_listener::AssistantRulesListener::new(
        services.conversation_repo.clone(),
        services.event_bus.clone(),
    ));
    skill_state.assistant_rules_listener = Some(assistant_rules_listener.clone());

    let generated_assistant_materializer: Arc<
        dyn aionui_channel::channel_settings::ChannelGeneratedAssistantMaterializer,
    > = Arc::new(GeneratedAssistantMaterializerAdapter {
        assistant: assistant.service.clone(),
    });
    let (channel_state, channel_components) = build_channel_state(
        services,
        ext_state.registry.clone(),
        Some(generated_assistant_materializer),
    )
    .await;
    tracing::info!(elapsed_ms = boot.elapsed().as_millis(), "startup: channel state built");

    let backend_binary_path = services.backend_binary_path();
    tracing::info!(
        elapsed_ms = boot.elapsed().as_millis(),
        "startup: backend binary path resolved"
    );

    let pool = services.database.pool().clone();
    let provider_repo: Arc<dyn IProviderRepository> = Arc::new(SqliteProviderRepository::new(pool.clone()));
    let encryption_key = derive_encryption_key(&services.encryption_secret_raw);
    let agent_service = AgentService::new(
        services.agent_registry.clone(),
        services.event_bus.clone(),
        provider_repo,
        encryption_key,
        services.data_dir.clone(),
    );
    services
        .conversation_service
        .with_agent_availability_feedback(agent_service.availability_feedback_port());
    tracing::info!(elapsed_ms = boot.elapsed().as_millis(), "startup: agent service built");

    tracing::info!(
        elapsed_ms = boot.elapsed().as_millis(),
        "startup: module states bundle started"
    );
    let states = ModuleStates {
        system: build_module_state_phase(&boot, "system", || build_system_state(services)),
        conversation: build_module_state_phase(&boot, "conversation", || {
            build_conversation_state(
                services,
                Some(cron.cron_service.clone()),
                Some(assistant.service.clone() as Arc<dyn AssistantRuleDispatcher>),
            )
        }),
        remote_agent: build_module_state_phase(&boot, "remote_agent", || build_remote_agent_state(services)),
        agent: build_module_state_phase(&boot, "agent", || AgentRouterState {
            agent_registry: services.agent_registry.clone(),
            service: agent_service,
        }),
        connection_test: build_module_state_phase(&boot, "connection_test", build_connection_test_state),
        file: build_module_state_phase(&boot, "file", || build_file_state(services))?,
        project: build_module_state_phase(&boot, "project", || build_project_state(services)),
        sidebar: build_module_state_phase(&boot, "sidebar", || build_sidebar_state(services)),
        mcp: build_module_state_phase(&boot, "mcp", || build_mcp_state(services)),
        extension: ext_state,
        hub: hub_state,
        skill: skill_state,
        channel: channel_state,
        team: build_module_state_phase(&boot, "team", || {
            build_team_state(
                services,
                Some(cron.cron_service.clone()),
                backend_binary_path.clone(),
                assistant.service.clone(),
                assistant_rules_listener.clone(),
            )
        }),
        session_message: build_module_state_phase(&boot, "session_message", || build_session_message_state(services)),
        skill_runtime: build_module_state_phase(&boot, "skill_runtime", || build_skill_runtime_state(services)),
        cron,
        office: build_module_state_phase(&boot, "office", || build_office_state(services)),
        shell: build_module_state_phase(&boot, "shell", || build_shell_state(services)),
        assistant,
    };
    tracing::info!(
        elapsed_ms = boot.elapsed().as_millis(),
        "startup: module state build completed"
    );
    // Late-inject the sidebar's remove-project ports: the team service is built
    // after the sidebar state above, so the wiring cannot happen inside
    // `build_sidebar_state`. `set_remove_project_ports` is set-once.
    states
        .sidebar
        .service
        .set_remove_project_ports(Arc::new(RemoveProjectAdapter {
            conversation: services.conversation_service.clone(),
            team: states.team.service.clone(),
            project: services.project_service.clone(),
        }));
    // Same late-injection as above: the archive paths release the agent runtime
    // via the worker task manager (per-conversation kill) and the team service
    // (team runtime + member kills), neither of which exists when the sidebar
    // state is built. `set_archive_teardown_ports` is set-once.
    states
        .sidebar
        .service
        .set_archive_teardown_ports(Arc::new(ArchiveTeardownAdapter {
            task_manager: services.worker_task_manager.clone(),
            team: states.team.service.clone(),
        }));
    states
        .conversation
        .service
        .recover_stale_runtime_state_on_startup()
        .await;
    // REQ-055 2A: settle Goals left active by the previous process, then start
    // the solo Goal auto-continue watchdog.
    states.conversation.service.recover_goals_on_startup().await;
    states.conversation.service.start_goal_watchdog();

    Ok((states, channel_components))
}

/// Cross-session messaging state, plus the process's single drainer.
///
/// The drainer is spawned here rather than in `routes.rs` because this is where
/// this crate already starts background work — see
/// `spawn_assistant_mcp_binding_watcher`, called from `build_assistant_state`.
/// Channel A's state. Read-only, so it takes the conversation repo (for the
/// snapshot allow-list), the skill paths + repo (to resolve and read), and the
/// runtime token service (to authenticate). Deliberately NOT the skill WRITE
/// surface's state: this domain can never import, delete, or enable a skill.
pub fn build_skill_runtime_state(services: &AppServices) -> SkillRuntimeRouterState {
    SkillRuntimeRouterState {
        service: Arc::new(SkillRuntimeService::new(
            services.conversation_repo.clone(),
            services.skill_paths.clone(),
            services.skill_repo.clone(),
        )),
        runtime_token_service: services.runtime_token_service.clone(),
    }
}

pub fn build_session_message_state(services: &AppServices) -> SessionMessageRouterState {
    let state = SessionMessageRouterState {
        service: services.session_message_service.clone(),
        targets: Arc::new(MentionableTargets::new(
            services.conversation_repo.clone(),
            // `ProjectService` is `#[derive(Clone)]` and cheap to clone.
            Arc::new(services.project_service.clone()),
        )),
        runtime_token_service: services.runtime_token_service.clone(),
    };

    // ONE drainer for the whole process — not one per target, not one per
    // message. Both `DeliverySink` and `DrainGate` are implemented by the same
    // service, hence the same Arc twice.
    Arc::new(Drainer::new(
        services.session_message_queue.clone(),
        services.session_message_service.clone(),
        services.session_message_service.clone(),
    ))
    .spawn(services.session_message_notify.clone());

    state
}

/// Build the default `AssistantRouterState` from application services.
pub fn build_assistant_state(services: &AppServices) -> AssistantRouterState {
    #[derive(Clone)]
    struct RegistryAssistantAgentCatalog {
        registry: Arc<aionui_ai_agent::AgentRegistry>,
    }

    #[async_trait::async_trait]
    impl AssistantAgentCatalogPort for RegistryAssistantAgentCatalog {
        async fn list_management_agents(
            &self,
            user_id: &str,
        ) -> Result<Vec<aionui_api_types::AgentManagementRow>, AssistantError> {
            self.registry
                .list_management_rows_for_user(user_id)
                .await
                .map_err(|error| AssistantError::Internal(format!("agent catalog unavailable: {error}")))
        }
    }

    let pool = services.database.pool().clone();
    let definition_repo: Arc<dyn IAssistantDefinitionRepository> =
        Arc::new(SqliteAssistantDefinitionRepository::new(pool.clone()));
    let state_repo: Arc<dyn IAssistantOverlayRepository> =
        Arc::new(SqliteAssistantOverlayRepository::new(pool.clone()));
    let preference_repo: Arc<dyn IAssistantPreferenceRepository> =
        Arc::new(SqliteAssistantPreferenceRepository::new(pool.clone()));
    let repo: Arc<dyn IAssistantRepository> = Arc::new(SqliteAssistantRepository::new(pool.clone()));
    let override_repo: Arc<dyn IAssistantOverrideRepository> =
        Arc::new(SqliteAssistantOverrideRepository::new(pool.clone()));
    // Used by `AssistantService::resolve_default_agent_type` to infer a
    // working `agent_id` from the configured provider list when
    // the caller does not supply one (ELECTRON-1J1 / 1KV).
    let provider_repo: Arc<dyn IProviderRepository> = Arc::new(SqliteProviderRepository::new(pool.clone()));
    let builtin = Arc::new(BuiltinAssistantRegistry::load());
    // Pin user_data_dir to the runtime-resolved data directory so dev /
    // packaged / multi-instance launches all keep their assistant rule files
    // alongside the matching SQLite database (avoiding the historical bug
    // where dev wrote rules to the release `~/.aionui/` while the db lived
    // under `~/.aionui-dev/`).
    let service = Arc::new(AssistantService::new(
        pool,
        aionui_assistant::service::AssistantServiceDeps {
            definition_repo,
            state_repo,
            preference_repo,
            repo,
            override_repo,
            provider_repo,
            builtin,
            agent_catalog: Some(Arc::new(RegistryAssistantAgentCatalog {
                registry: services.agent_registry.clone(),
            })),
        },
        services.data_dir.clone(),
    ));
    service.with_event_broadcaster(services.event_bus.clone());
    AssistantRouterState { service }
}

/// Build the default `SystemRouterState` from application services.
pub fn build_system_state(services: &AppServices) -> SystemRouterState {
    let encryption_key = derive_encryption_key(&services.encryption_secret_raw);
    let pool = services.database.pool().clone();
    let provider_repo = Arc::new(SqliteProviderRepository::new(pool.clone()));
    let http_client = reqwest::Client::new();

    let client_pref_repo = Arc::new(SqliteClientPreferenceRepository::new(pool.clone()));
    let keep_awake_controller = Arc::new(aionui_system::SystemKeepAwakeController::new());
    let client_pref_service = if services.identity_mode.is_local() {
        ClientPrefService::with_keep_awake_controller(client_pref_repo, keep_awake_controller, "system_default_user")
    } else {
        ClientPrefService::with_keep_awake_controller_without_restore(client_pref_repo, keep_awake_controller)
    };

    SystemRouterState {
        settings_service: SettingsService::new(Arc::new(SqliteSettingsRepository::new(pool.clone()))),
        client_pref_service,
        provider_service: ProviderService::new(provider_repo.clone(), encryption_key),
        model_fetch_service: ModelFetchService::new(provider_repo, encryption_key, http_client.clone()),
        protocol_detection_service: ProtocolDetectionService::new(http_client.clone()),
        version_check_service: VersionCheckService::new(http_client, env!("CARGO_PKG_VERSION").to_owned()),
        runtime_prepare_service: RuntimePrepareService::new(services.event_bus.clone()),
        feedback_diagnostics_service: FeedbackDiagnosticsService::new(Arc::new(
            SqliteFeedbackDiagnosticsRepository::new(pool),
        )),
    }
}

/// Build the default `ConversationRouterState` from application services.
pub fn build_conversation_state(
    services: &AppServices,
    cron_service: Option<Arc<aionui_cron::service::CronService>>,
    assistant_dispatcher: Option<Arc<dyn AssistantRuleDispatcher>>,
) -> ConversationRouterState {
    let conversation_service = services.conversation_service.clone();
    if let Some(dispatcher) = assistant_dispatcher {
        conversation_service.with_assistant_dispatcher(dispatcher);
    }
    if let Some(cron_service) = cron_service {
        conversation_service.with_delete_hook(cron_service.clone());
    }
    ConversationRouterState {
        service: conversation_service,
        task_manager: services.worker_task_manager.clone(),
        active_leases: services.active_lease_registry.clone(),
    }
}

/// Build the default `RemoteAgentRouterState` from application services.
pub fn build_remote_agent_state(services: &AppServices) -> RemoteAgentRouterState {
    let encryption_key = derive_encryption_key(&services.encryption_secret_raw);
    let pool = services.database.pool().clone();
    let repo = Arc::new(SqliteRemoteAgentRepository::new(pool));
    RemoteAgentRouterState {
        service: Arc::new(RemoteAgentService::new(repo, encryption_key)),
    }
}

/// Build the default `ConnectionTestRouterState`.
pub fn build_connection_test_state() -> ConnectionTestRouterState {
    ConnectionTestRouterState {
        service: ConnectionTestService::new(reqwest::Client::new()),
    }
}

/// Build the default `FileRouterState` from application services.
pub fn build_file_state(services: &AppServices) -> Result<FileRouterState, RouterBuildError> {
    let broadcaster = services.event_bus.clone();
    let allowed_roots = crate::fs_sandbox::allowed_roots(Some(services.work_dir.as_path()));
    let file_service = Arc::new(
        FileService::new(broadcaster.clone(), allowed_roots.clone())
            .with_client_roots_trusted(crate::fs_sandbox::trust_client_roots()),
    );
    let snapshot_service = Arc::new(SnapshotService::new());
    // Shell-backed capabilities for `/api/fs/reveal` (open enclosing folder) and
    // `/api/fs/open-system` (open with the default application): adapters over one
    // shared shell service, injected as the file crate's ports so aionui-file stays
    // free of a shell dependency.
    let shell = Arc::new(aionui_shell::ShellService::new(Arc::new(
        aionui_shell::DefaultSystemOpener,
    )));
    let revealer: aionui_file::ItemRevealerRef = Arc::new(super::item_revealer::ShellItemRevealer::new(shell.clone()));
    let system_opener: aionui_file::SystemFileOpenerRef =
        Arc::new(super::system_file_opener::ShellSystemFileOpener::new(shell.clone()));
    // Clipboard capability for `/api/fs/copy-absolute-path`: the backend resolves
    // the path and writes it to the clipboard itself, so the abs never returns.
    let clipboard: aionui_file::ClipboardWriterRef =
        Arc::new(super::clipboard_writer::ShellClipboardWriter::new(shell));
    Ok(FileRouterState {
        file_service,
        snapshot_service,
        project: Arc::new(services.project_service.clone()),
        revealer,
        system_opener,
        clipboard,
        allowed_roots,
    })
}

/// Build the project control-plane router state from application services.
pub fn build_project_state(services: &AppServices) -> ProjectRouterState {
    ProjectRouterState {
        project: Arc::new(services.project_service.clone()),
    }
}

/// Build the sidebar read/ordering router state from application services.
/// The sidebar store and ordering store share the app-wide pool; `work_dir` is
/// the conversation temp-workspace root used for path classification (must match
/// `ProjectService`'s temp root).
pub fn build_sidebar_state(services: &AppServices) -> SidebarRouterState {
    let sidebar_store: Arc<dyn aionui_db::ISidebarStore> =
        Arc::new(aionui_db::SqliteSidebarStore::new(services.database.pool().clone()));
    let service = SidebarService::new(
        sidebar_store,
        services.user_order_store.clone(),
        services.work_dir.join("conversations"),
    );
    SidebarRouterState {
        service: Arc::new(service),
    }
}

/// Adapts the concrete conversation / team / project services to the sidebar's
/// [`aionui_sidebar::RemoveProjectPorts`] trait so `remove_project` (BR-19) can
/// reuse the existing per-unit delete paths (`ConversationService::delete`,
/// `TeamSessionService::remove_team`, `ProjectService::delete_project`) without
/// the sidebar crate depending on any of them.
struct RemoveProjectAdapter {
    conversation: ConversationService,
    team: Arc<TeamSessionService>,
    project: ProjectService,
}

#[async_trait::async_trait]
impl aionui_sidebar::RemoveProjectPorts for RemoveProjectAdapter {
    async fn delete_conversation(&self, user_id: &str, conversation_id: &str) -> Result<(), String> {
        self.conversation
            .delete(user_id, conversation_id)
            .await
            .map_err(|err| err.to_string())
    }

    async fn remove_team(&self, user_id: &str, team_id: &str) -> Result<(), String> {
        self.team
            .remove_team(user_id, team_id)
            .await
            .map_err(|err| err.to_string())
    }

    async fn delete_project_record(&self, user_id: &str, project_id: &str) -> Result<(), String> {
        self.project
            .delete_project(user_id, project_id)
            .await
            .map_err(|err| err.to_string())
    }
}

/// Adapts the process-teardown paths to the sidebar's
/// [`aionui_sidebar::ArchiveTeardownPorts`] trait so the archive flip can
/// release the agent runtime the same way delete does — kill the conversation's
/// agent process, tear down the team runtime — without deleting any data and
/// without the sidebar crate depending on the ai-agent / team crates.
struct ArchiveTeardownAdapter {
    task_manager: Arc<dyn IWorkerTaskManager>,
    team: Arc<TeamSessionService>,
}

#[async_trait::async_trait]
impl ArchiveTeardownPorts for ArchiveTeardownAdapter {
    async fn stop_conversation(&self, _user_id: &str, conversation_id: &str) -> Result<(), String> {
        // Ownership was already verified by the owner-scoped archive flip; this
        // is a pure process kill (no DB write). `kill_and_wait` is a no-op for a
        // conversation with no live runtime, so an already-idle agent is fine.
        self.task_manager
            .kill_and_wait(conversation_id, Some(AgentKillReason::Archived))
            .await;
        Ok(())
    }

    async fn stop_team(&self, user_id: &str, team_id: &str) -> Result<(), String> {
        self.team
            .stop_team_processes(user_id, team_id)
            .await
            .map_err(|err| err.to_string())
    }
}

/// Build the default `McpRouterState` from application services.
pub fn build_mcp_state(services: &AppServices) -> McpRouterState {
    let pool = services.database.pool().clone();
    let repo: Arc<dyn aionui_db::IMcpServerRepository> = Arc::new(aionui_db::SqliteMcpServerRepository::new(pool));

    let adapters: Vec<Arc<dyn McpAgentAdapter>> = vec![
        Arc::new(ClaudeAdapter),
        Arc::new(GeminiAdapter),
        Arc::new(QwenAdapter),
        Arc::new(CodexAdapter),
        Arc::new(CodeBuddyAdapter),
        Arc::new(OpencodeAdapter),
        Arc::new(AionrsAdapter),
        Arc::new(AionuiAdapter::new(repo.clone())),
    ];

    let oauth_token_repo: Arc<dyn aionui_db::IOAuthTokenRepository> = Arc::new(
        aionui_db::SqliteOAuthTokenRepository::new(services.database.pool().clone()),
    );
    let http_client = reqwest::Client::new();

    McpRouterState {
        config_service: McpConfigService::new(repo.clone()),
        sync_service: McpSyncService::new(repo, adapters),
        connection_test_service: McpConnectionTestService::new(http_client.clone(), services.event_bus.clone()),
        oauth_service: aionui_mcp::McpOAuthService::new(oauth_token_repo, http_client),
    }
}

/// Adapter exposing the assistant service's lazy generated-assistant
/// materialization to the channel settings service (avoids a channel→assistant
/// crate dependency; the binding happens here in the composition layer).
struct GeneratedAssistantMaterializerAdapter {
    assistant: Arc<aionui_assistant::AssistantService>,
}

#[async_trait::async_trait]
impl aionui_channel::channel_settings::ChannelGeneratedAssistantMaterializer for GeneratedAssistantMaterializerAdapter {
    async fn ensure_generated_assistants(&self, user_id: &str) {
        // list_for_user runs the per-user generated reconcile as a side effect.
        if let Err(error) = self.assistant.list_for_user(user_id).await {
            tracing::warn!(user_id, error = %error, "channel default: generated assistant materialization failed");
        }
    }
}

fn build_channel_settings_service(
    services: &AppServices,
    generated_assistant_materializer: Option<
        Arc<dyn aionui_channel::channel_settings::ChannelGeneratedAssistantMaterializer>,
    >,
) -> Arc<aionui_channel::channel_settings::ChannelSettingsService> {
    let pref_repo: Arc<dyn aionui_db::IClientPreferenceRepository> =
        Arc::new(SqliteClientPreferenceRepository::new(services.database.pool().clone()));

    let mut service = aionui_channel::channel_settings::ChannelSettingsService::new(pref_repo)
        .with_agent_metadata_repo(Arc::new(SqliteAgentMetadataRepository::new(
            services.database.pool().clone(),
        )))
        .with_assistant_repos(
            Arc::new(SqliteAssistantDefinitionRepository::new(
                services.database.pool().clone(),
            )),
            Arc::new(SqliteAssistantOverlayRepository::new(services.database.pool().clone())),
        );
    if let Some(materializer) = generated_assistant_materializer {
        service = service.with_generated_assistant_materializer(materializer);
    }
    Arc::new(service)
}

async fn build_channel_message_service(
    services: &AppServices,
    channel_settings: Arc<aionui_channel::channel_settings::ChannelSettingsService>,
) -> Arc<aionui_channel::message_service::ChannelMessageService> {
    Arc::new(aionui_channel::message_service::ChannelMessageService::new(
        Arc::new(services.conversation_service.clone()),
        services.worker_task_manager.clone(),
        channel_settings,
    ))
}

/// Build the default `ChannelRouterState` and orchestrator components.
pub async fn build_channel_state(
    services: &AppServices,
    extension_registry: ExtensionRegistry,
    generated_assistant_materializer: Option<
        Arc<dyn aionui_channel::channel_settings::ChannelGeneratedAssistantMaterializer>,
    >,
) -> (ChannelRouterState, ChannelOrchestratorComponents) {
    let pool = services.database.pool().clone();
    let repo: Arc<dyn aionui_db::IChannelRepository> = Arc::new(aionui_db::SqliteChannelRepository::new(pool));
    let encryption_key = derive_encryption_key(&services.encryption_secret_raw);

    let (message_tx, message_rx) = tokio::sync::mpsc::channel(256);
    let (confirm_tx, confirm_rx) = tokio::sync::mpsc::channel(256);

    let manager = Arc::new(aionui_channel::manager::ChannelManager::new(
        repo.clone(),
        services.event_bus.clone(),
        encryption_key,
        message_tx,
        confirm_tx,
    ));

    let pairing_service = Arc::new(aionui_channel::pairing::PairingService::new(
        repo.clone(),
        services.event_bus.clone(),
    ));

    let session_manager = Arc::new(aionui_channel::session::SessionManager::new(repo.clone()));

    let plugin_factory: Arc<aionui_channel::manager::PluginFactory> =
        Arc::new(Box::new(aionui_channel::plugins::create_plugin));

    // Build channel settings service for per-plugin agent/model configuration.
    let channel_settings = build_channel_settings_service(services, generated_assistant_materializer);
    let owner_resolution = resolve_channel_owner(&services.user_repo, services.identity_mode).await;
    let startup_owner_user_id = owner_resolution.owner_user_id().map(str::to_owned);

    // Build orchestrator dependencies
    let action_executor = Arc::new(aionui_channel::action::ActionExecutor::new(
        Arc::clone(&pairing_service),
        Arc::clone(&session_manager),
        Arc::clone(&channel_settings),
        startup_owner_user_id.clone(),
    ));

    let message_service = build_channel_message_service(services, Arc::clone(&channel_settings)).await;

    // BUG-152: app-layer path policy for channel attachments. Shares the same
    // pref repo / project service / conversation repo as the rest of the app.
    let attachment_pref_repo: Arc<dyn aionui_db::IClientPreferenceRepository> = Arc::new(
        aionui_db::SqliteClientPreferenceRepository::new(services.database.pool().clone()),
    );
    let attachment_policy: Arc<dyn aionui_channel::attachment::AttachmentResolver> =
        Arc::new(crate::channel_attachment_policy::ChannelAttachmentPolicy::new(
            services.conversation_repo.clone(),
            services.project_service.clone(),
            attachment_pref_repo,
            services.data_dir.clone(),
            services.work_dir.clone(),
        ));

    let outbound = Arc::new(aionui_channel::outbound::OutboundRegistry::default());
    let orchestrator = aionui_channel::orchestrator::ChannelOrchestrator::new(
        action_executor,
        message_service,
        Arc::clone(&session_manager),
        manager.clone() as Arc<dyn aionui_channel::stream_relay::ChannelSender>,
        Arc::clone(&outbound),
    )
    .with_attachment_resolver(Some(Arc::clone(&attachment_policy)))
    // BUG-189: inbound media (Lark images) are downloaded by the active plugin.
    .with_inbound_attachment_resolver(Some(
        manager.clone() as Arc<dyn aionui_channel::inbound::InboundAttachmentResolver>
    ));

    // BUG-040: give the conversation layer a channel-side outlet for turns that
    // no inbound relay watched (cross-session reports). The port is a trait in
    // `aionui-conversation`, so the dependency direction stays channel →
    // conversation; both paths share the same per-chat registry.
    let turn_delivery = Arc::new(
        aionui_channel::outbound::ChannelTurnDelivery::new(
            services.conversation_repo.clone(),
            manager.clone() as Arc<dyn aionui_channel::stream_relay::ChannelSender>,
            // Shares the same inner map as the orchestrator's registry.
            (*outbound).clone(),
        )
        .with_attachment_resolver(Some(attachment_policy))
        // BUG-023 P2: re-validate session ownership before delivering to a chat.
        .with_channel_repo(Arc::clone(&repo)),
    );
    services.conversation_service.set_turn_delivery_port(turn_delivery);

    let state = ChannelRouterState {
        manager: Arc::clone(&manager),
        pairing_service,
        session_manager,
        repo,
        plugin_factory: Arc::clone(&plugin_factory),
        settings_service: channel_settings,
        extension_registry,
    };

    let components = ChannelOrchestratorComponents {
        orchestrator,
        message_rx,
        confirm_rx,
        manager,
        plugin_factory,
        owner_user_id: startup_owner_user_id,
        owner_resolution,
    };

    (state, components)
}

/// Backlog of assistant MCP binding changes held between the event bus and the
/// team service. Bounded on purpose: the payload is tiny and a deep queue would
/// only delay work that a single trailing reconcile subsumes anyway.
const ASSISTANT_MCP_EVENT_QUEUE_SIZE: usize = 64;

/// Bridge `assistant.mcpBindingChanged` from the shared event bus into the team
/// service.
///
/// Two tasks rather than one on purpose. The receive loop must stay cheap: the
/// bus is shared with every streaming WebSocket event and has a bounded backlog,
/// so a slow consumer is dropped (`Lagged`) rather than waited for. Applying a
/// binding change is NOT cheap — it re-resolves MCP against the database and can
/// restart a runtime — so it runs on a separate worker and the receive loop only
/// forwards. A `Lagged` gap means binding events were silently discarded, which
/// would leave members on a stale MCP set; it is repaired by asking for a full
/// reconcile instead of being ignored.
fn spawn_assistant_mcp_binding_watcher(
    mut event_rx: tokio::sync::broadcast::Receiver<aionui_api_types::WebSocketMessage<serde_json::Value>>,
    service: Arc<TeamSessionService>,
) {
    enum McpBindingWork {
        Changed(aionui_api_types::AssistantMcpBindingChanged),
        ReconcileAll,
    }

    let (work_tx, mut work_rx) = tokio::sync::mpsc::channel::<McpBindingWork>(ASSISTANT_MCP_EVENT_QUEUE_SIZE);

    tokio::spawn(async move {
        while let Some(work) = work_rx.recv().await {
            match work {
                McpBindingWork::Changed(payload) => service.handle_assistant_mcp_binding_changed(payload).await,
                McpBindingWork::ReconcileAll => service.reconcile_all_assistant_mcp_bindings().await,
            }
        }
    });

    tokio::spawn(async move {
        loop {
            let work = match event_rx.recv().await {
                Ok(event) if event.name == aionui_api_types::ASSISTANT_MCP_BINDING_CHANGED_EVENT => {
                    match serde_json::from_value::<aionui_api_types::AssistantMcpBindingChanged>(event.data) {
                        Ok(payload) => McpBindingWork::Changed(payload),
                        Err(error) => {
                            tracing::warn!(error = %error, "invalid assistant MCP binding event");
                            continue;
                        }
                    }
                }
                Ok(_) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                    tracing::warn!(
                        skipped,
                        "assistant MCP binding watcher lagged; reconciling every active session"
                    );
                    McpBindingWork::ReconcileAll
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            };
            // A full queue means the worker is already behind on the same kind of
            // work; a trailing reconcile will cover whatever we drop here, so
            // degrade to that rather than blocking the bus receiver.
            if work_tx.try_send(work).is_err() {
                tracing::warn!("assistant MCP binding queue is full; requesting a full reconcile");
                if work_tx.send(McpBindingWork::ReconcileAll).await.is_err() {
                    break;
                }
            }
        }
    });
}

/// Build the default `TeamRouterState` from application services.
///
/// `backend_binary_path` is resolved once while constructing `AppServices` and
/// cloned into each builder that needs it, per
/// `docs/teams/phase1/interface-contracts.md` §10.
pub(crate) fn build_team_state(
    services: &AppServices,
    _cron_service: Option<Arc<aionui_cron::service::CronService>>,
    backend_binary_path: Arc<std::path::PathBuf>,
    assistant_service: Arc<AssistantService>,
    assistant_rules_listener: Arc<crate::assistant_rules_listener::AssistantRulesListener>,
) -> TeamRouterState {
    #[derive(Clone)]
    struct AssistantServiceTeamCatalog {
        assistant_service: Arc<AssistantService>,
    }

    #[async_trait::async_trait]
    impl TeamAssistantCatalogPort for AssistantServiceTeamCatalog {
        async fn list_team_selectable_assistants(
            &self,
            user_id: &str,
        ) -> Result<Vec<TeamAssistantCatalogEntry>, aionui_team::TeamError> {
            let assistants = self.assistant_service.list_for_user(user_id).await.map_err(|error| {
                aionui_team::TeamError::InvalidRequest(format!("assistant catalog unavailable: {error}"))
            })?;

            Ok(assistants
                .into_iter()
                .filter(|assistant| assistant.team_selectable)
                .filter_map(|assistant| {
                    let agent = assistant.agent?;
                    let backend = agent
                        .acp_backend
                        .unwrap_or_else(|| agent.r#type.serde_name().to_owned());
                    Some(TeamAssistantCatalogEntry {
                        assistant_id: assistant.id,
                        name: assistant.name,
                        backend,
                        description: assistant.description.unwrap_or_default(),
                        skills: assistant
                            .enabled_skills
                            .into_iter()
                            .chain(assistant.custom_skill_names)
                            .collect(),
                    })
                })
                .collect())
        }
    }

    let pool = services.database.pool().clone();
    let team_repo: Arc<dyn aionui_db::ITeamRepository> = Arc::new(aionui_db::SqliteTeamRepository::new(pool.clone()));
    let conv_service = services.conversation_service.clone();
    let conv_repo: Arc<dyn IConversationRepository> = Arc::new(SqliteConversationRepository::new(pool));
    let adapters = Arc::new(TeamConversationAdapters::new(
        conv_service,
        conv_repo,
        Arc::new(SqliteAgentMetadataRepository::new(services.database.pool().clone())),
        services.worker_task_manager.clone(),
        assistant_rules_listener,
    ));
    let conversation_port: Arc<dyn TeamConversationProvisioningPort> = adapters.clone();
    let projection_store: Arc<dyn TeamProjectionMessageStore> = adapters.clone();
    let turn_port: Arc<dyn AgentTurnExecutionPort> = adapters.clone();
    let slash_command_port: Arc<dyn NativeSlashCommandPort> = adapters.clone();
    let cancellation_port: Arc<dyn AgentTurnCancellationPort> = adapters;
    let capability_port: Arc<dyn aionui_team::TeamToolCapabilityPort> = Arc::new(TeamCapabilityResolver::new(
        Arc::new(SqliteAgentMetadataRepository::new(services.database.pool().clone())),
    ));
    let service = TeamSessionService::new_with_prompt_dump(
        team_repo,
        Arc::new(SqliteAgentMetadataRepository::new(services.database.pool().clone())),
        Arc::new(AssistantServiceTeamCatalog { assistant_service }),
        Arc::new(SqliteAssistantDefinitionRepository::new(
            services.database.pool().clone(),
        )),
        Arc::new(SqliteAssistantOverlayRepository::new(services.database.pool().clone())),
        Arc::new(SqliteProviderRepository::new(services.database.pool().clone())),
        conversation_port,
        projection_store,
        services.event_bus.clone(),
        services.worker_task_manager.clone(),
        turn_port,
        cancellation_port,
        slash_command_port,
        capability_port,
        backend_binary_path,
        aionui_team::TeamPromptDumpConfig::from_data_dir(&services.data_dir, services.dump_prompts),
    );
    // REQ-034: the factory was built before the team service; bind the
    // consultation pump's team context-clear bridge now that it exists.
    services.team_context_reset_bridge.bind(&service);
    spawn_assistant_mcp_binding_watcher(services.event_bus.subscribe(), Arc::clone(&service));
    service.with_project_service(Arc::new(services.project_service.clone()));
    // Path-2 cascade: removing a team drops its `user_order` row (sidebar §4.3).
    service.with_user_order_store(services.user_order_store.clone());
    // REQ-036: persistent team skill request store (Lead + request/approval).
    service.with_skill_request_repo(Arc::new(aionui_db::SqliteTeamSkillRequestRepository::new(
        services.database.pool().clone(),
    )));
    // REQ-055: team auto-continue state store + settings (budget / global switch).
    service.with_autonomy_repo(Arc::new(aionui_db::SqliteTeamAutonomyRepository::new(
        services.database.pool().clone(),
    )));
    service.with_client_preference_repo(Arc::new(SqliteClientPreferenceRepository::new(
        services.database.pool().clone(),
    )));
    TeamRouterState {
        service,
        active_leases: services.active_lease_registry.clone(),
    }
}

/// Build the default `CronRouterState` from application services.
pub fn build_cron_state(services: &AppServices) -> CronRouterState {
    let pool = services.database.pool().clone();
    let cron_repo: Arc<dyn aionui_db::ICronRepository> = Arc::new(aionui_db::SqliteCronRepository::new(pool.clone()));
    let agent_metadata_repo: Arc<dyn IAgentMetadataRepository> = Arc::new(SqliteAgentMetadataRepository::new(pool));

    // Reuse the app-level ConversationService (AppServices is the sole service
    // construction center). A separate instance carries its own
    // background-watcher registry — `ensure_background_watcher` is idempotent
    // only within one instance — so a cron-triggered conversation would get a
    // second BackgroundStreamWatcher on the same agent broadcast channel and
    // every CLI-initiated (orphan) turn would be persisted twice.
    let conv_service = services.conversation_service.clone();

    let executor = Arc::new(aionui_cron::executor::JobExecutor::new(
        services.worker_task_manager.clone(),
        conv_service.conversation_repo().clone(),
        Arc::new(conv_service.clone()),
        services.work_dir.clone(),
        services.data_dir.clone(),
        services.event_bus.clone(),
        services.agent_registry.clone(),
    ));

    let tick_service_ref: Arc<CronServiceTickRef> = Arc::new(CronServiceTickRef::default());
    let tick_ref = tick_service_ref.clone();
    let scheduler = Arc::new(aionui_cron::scheduler::CronScheduler::new(Arc::new(
        move |tick: aionui_cron::scheduler::ScheduledTick| {
            let svc = tick_ref.0.lock().unwrap().clone();
            tokio::spawn(async move {
                if let Some(svc) = svc {
                    svc.tick(&tick.job_id, tick.scheduled_at).await;
                }
            });
        },
    )));

    let emitter = CronEventEmitter::new(services.event_bus.clone());
    let assistant_definition_repo = Arc::new(SqliteAssistantDefinitionRepository::new(
        services.database.pool().clone(),
    ));
    let assistant_overlay_repo = Arc::new(SqliteAssistantOverlayRepository::new(services.database.pool().clone()));
    let cron_service = Arc::new(aionui_cron::service::CronService::new(CronServiceDeps {
        repo: cron_repo,
        agent_metadata_repo,
        assistant_definition_repo,
        assistant_overlay_repo,
        skill_repo: services.skill_repo.clone(),
        scheduler,
        executor,
        emitter,
        data_dir: services.data_dir.clone(),
    }));

    tick_service_ref.0.lock().unwrap().replace(cron_service.clone());

    CronRouterState {
        cron_service,
        conversation_service: conv_service,
    }
}

/// Build the default `OfficeRouterState` from application services.
pub fn build_office_state(services: &AppServices) -> OfficeRouterState {
    let data_dir = services.data_dir.as_path();
    let allowed_roots = crate::fs_sandbox::allowed_roots(Some(services.work_dir.as_path()));

    let spawner: Arc<dyn aionui_office::ProcessSpawner> =
        Arc::new(aionui_office::DefaultProcessSpawner::new(data_dir.to_path_buf()));
    let watch_manager = Arc::new(OfficecliWatchManager::new(spawner, services.event_bus.clone()));

    let conversion_service = Arc::new(ConversionService::with_data_dir(None, data_dir.to_path_buf()));
    let proxy_service = Arc::new(ProxyService::new(watch_manager.clone()));

    OfficeRouterState {
        watch_manager,
        conversion_service,
        proxy_service,
        allowed_roots,
        trust_client_roots: crate::fs_sandbox::trust_client_roots(),
        project: Arc::new(services.project_service.clone()),
    }
}

/// Build the default `ShellRouterState` from application services.
pub fn build_shell_state(services: &AppServices) -> ShellRouterState {
    let pool = services.database.pool().clone();
    let client_pref_repo = Arc::new(SqliteClientPreferenceRepository::new(pool));
    let client_pref_service = ClientPrefService::new(client_pref_repo);

    ShellRouterState {
        shell_service: Arc::new(aionui_shell::ShellService::new(Arc::new(
            aionui_shell::DefaultSystemOpener,
        ))),
        stt_service: Arc::new(aionui_shell::SttService::new(reqwest::Client::new())),
        client_pref_service,
    }
}

/// Helper to break the circular reference between CronScheduler and CronService.
#[derive(Default)]
struct CronServiceTickRef(std::sync::Mutex<Option<Arc<aionui_cron::service::CronService>>>);

/// Build the default extension-related router states.
///
/// Returns `(ExtensionRouterState, HubRouterState, SkillRouterState)`.
pub async fn build_extension_states(
    services: &AppServices,
) -> (ExtensionRouterState, HubRouterState, SkillRouterState) {
    let skill_data_dir = services.data_dir.clone();

    let state_store = ExtensionStateStore::new(resolve_state_file_path(&skill_data_dir));
    let registry = ExtensionRegistry::new(state_store, services.event_bus.clone(), services.app_version.clone());

    let hub_dir = resolve_install_target_dir_for_data_dir(&skill_data_dir);
    let index_manager = HubIndexManager::new(hub_dir, registry.clone());
    let installer = HubInstaller::new(index_manager.clone(), registry.clone());

    let ext_paths_mgr = Arc::new(ExternalPathsManager::new(&skill_data_dir).await);

    let ext_state = ExtensionRouterState {
        registry: registry.clone(),
    };

    let hub_state = HubRouterState {
        index_manager,
        installer,
    };

    let skill_paths = services.skill_paths.as_ref().clone();
    let skill_market = Arc::new(aionui_extension::skill_market::SkillMarketService::new(
        skill_paths.clone(),
    ));
    let skill_state = SkillRouterState {
        skill_paths,
        skill_repo: services.skill_repo.clone(),
        external_paths_manager: ext_paths_mgr,
        assistant_dispatcher: None,
        assistant_rules_listener: None,
        skill_market: Some(skill_market),
    };

    (ext_state, hub_state, skill_state)
}

/// Build the `WsHandlerState` from application services with an explicit inbound
/// `router`. Callers supply the filesystem-monitor router in production and a
/// no-op router for router-only/test assembly.
pub fn build_ws_state(services: &AppServices, router: Arc<dyn MessageRouter>) -> WsHandlerState {
    if services.local {
        return WsHandlerState {
            manager: services.ws_manager.clone(),
            router,
            token_validator: Arc::new(|_| true),
            token_user_resolver: Arc::new(|_| Box::pin(async { Some("system_default_user".to_owned()) })),
            token_extractor: Arc::new(|_| Some("local".into())),
        };
    }

    let jwt_service = services.jwt_service.clone();
    let token_validator = Arc::new(move |token: &str| jwt_service.verify_access(token).is_ok());
    let jwt_service = services.jwt_service.clone();
    let user_repo = services.user_repo.clone();
    let identity_mode = services.identity_mode;
    let token_user_resolver: TokenUserResolver = Arc::new(move |token: String| {
        let jwt_service = jwt_service.clone();
        let user_repo = user_repo.clone();
        Box::pin(async move {
            resolve_ws_token(&jwt_service, &user_repo, identity_mode, &token)
                .await
                .ok()
                .flatten()
        })
    });

    let token_extractor = Arc::new(|headers: &axum::http::HeaderMap| extract_token_from_ws_headers(headers));

    WsHandlerState {
        manager: services.ws_manager.clone(),
        router,
        token_validator,
        token_user_resolver,
        token_extractor,
    }
}

/// Resolve a WebSocket access token to its active Core user id.
///
/// Shared by the connect-time resolver and the periodic session re-validator
/// so both enforce the same checks: access token, active user row, AionPro
/// user type and `session_generation` match. A database error is returned as
/// `Err` so the re-validator can distinguish a transient failure from a
/// revoked session.
async fn resolve_ws_token(
    jwt_service: &aionui_auth::JwtService,
    user_repo: &Arc<dyn aionui_db::IUserRepository>,
    identity_mode: IdentityMode,
    token: &str,
) -> Result<Option<String>, aionui_db::DbError> {
    let Ok(payload) = jwt_service.verify_access(token) else {
        return Ok(None);
    };
    let Some(user) = user_repo.find_active_by_id(&payload.user_id).await? else {
        return Ok(None);
    };
    if identity_mode == IdentityMode::AionPro && user.user_type != aionui_db::UserType::Aionpro {
        return Ok(None);
    }
    Ok((payload.session_generation == user.session_generation).then_some(user.id))
}

/// Build the periodic WS session re-validator for authenticated modes.
/// Returns `None` for `--local` so local desktop connections are never touched.
pub fn build_session_revalidator(services: &AppServices) -> Option<SessionRevalidator> {
    if services.local {
        return None;
    }
    let jwt_service = services.jwt_service.clone();
    let user_repo = services.user_repo.clone();
    let identity_mode = services.identity_mode;
    let revalidator: SessionRevalidator = Arc::new(move |token: String| {
        let jwt_service = jwt_service.clone();
        let user_repo = user_repo.clone();
        Box::pin(async move {
            match resolve_ws_token(&jwt_service, &user_repo, identity_mode, &token).await {
                Ok(Some(_)) => SessionCheck::Valid,
                Ok(None) => SessionCheck::Invalid,
                Err(error) => {
                    tracing::warn!(error = %error, "ws session revalidation database lookup failed");
                    SessionCheck::Unavailable
                }
            }
        })
    });
    Some(revalidator)
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    // T-B4 — concurrent-startup contention gets a distinct boundary stage so it
    // is not misreported as local data corruption (Sentry 135525166).
    #[test]
    fn concurrent_contention_maps_to_distinct_bootstrap_stage() {
        let contended =
            assistant_bootstrap_build_error(AssistantError::ConcurrentBootstrapContention("contended".into()));
        assert_eq!(contended.stage(), "router.assistant.bootstrap.concurrency_contended");

        let other = assistant_bootstrap_build_error(AssistantError::Internal("boom".into()));
        assert_eq!(other.stage(), "router.assistant.bootstrap");
    }

    use crate::AppConfig;
    use aionui_ai_agent::types::{AIONUI_BASE_URL_ENV, AIONUI_HELPER_BIN_ENV, BuildTaskOptions, SendMessageData};
    use aionui_ai_agent::{
        AgentError, AgentInstance, AgentSendError, AgentStreamEvent, IAgentTask, IMockAgent, IWorkerTaskManager,
        WorkerTaskManagerImpl,
    };
    use aionui_api_types::{CreateConversationRequest, SendMessageRequest};
    use aionui_channel::types::PluginType;
    use aionui_common::{AgentKillReason, AgentType, ConversationStatus, TimestampMs};
    use aionui_db::models::{AssistantSessionRow, UpsertAssistantDefinitionParams};
    use aionui_db::{
        IAssistantDefinitionRepository, IClientPreferenceRepository, IConversationRepository,
        SqliteAssistantDefinitionRepository, SqliteClientPreferenceRepository, SqliteConversationRepository,
    };
    use aionui_extension::{ExtensionSource, ScanPath};

    struct ChannelStateNoopAgent {
        conversation_id: String,
        workspace: String,
    }

    #[async_trait::async_trait]
    impl IAgentTask for ChannelStateNoopAgent {
        fn agent_type(&self) -> AgentType {
            AgentType::Aionrs
        }

        fn conversation_id(&self) -> &str {
            &self.conversation_id
        }

        fn workspace(&self) -> &str {
            &self.workspace
        }

        fn status(&self) -> Option<ConversationStatus> {
            Some(ConversationStatus::Finished)
        }

        fn last_activity_at(&self) -> TimestampMs {
            0
        }

        fn subscribe(&self) -> tokio::sync::broadcast::Receiver<AgentStreamEvent> {
            let (tx, _) = tokio::sync::broadcast::channel(1);
            tx.subscribe()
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

    impl IMockAgent for ChannelStateNoopAgent {}

    type CapturedRuntimeEnv = Arc<Mutex<Vec<Vec<(String, String)>>>>;

    fn mock_worker_task_manager() -> Arc<dyn IWorkerTaskManager> {
        let factory = Arc::new(|opts: BuildTaskOptions| {
            Box::pin(async move {
                Ok(AgentInstance::Mock(Arc::new(ChannelStateNoopAgent {
                    conversation_id: opts.conversation_id().to_owned(),
                    workspace: opts.context.workspace.path,
                })))
            }) as futures_util::future::BoxFuture<'static, Result<AgentInstance, AgentError>>
        });

        Arc::new(WorkerTaskManagerImpl::new(factory))
    }

    fn capturing_worker_task_manager(captured_env: CapturedRuntimeEnv) -> Arc<dyn IWorkerTaskManager> {
        let factory = Arc::new(move |opts: BuildTaskOptions| {
            let captured_env = captured_env.clone();
            Box::pin(async move {
                let conversation_id = opts.conversation_id().to_owned();
                let workspace = opts.context.workspace.path.clone();
                captured_env.lock().unwrap().push(opts.context.runtime_env.clone());
                Ok(AgentInstance::Mock(Arc::new(ChannelStateNoopAgent {
                    conversation_id,
                    workspace,
                })))
            }) as futures_util::future::BoxFuture<'static, Result<AgentInstance, AgentError>>
        });

        Arc::new(WorkerTaskManagerImpl::new(factory))
    }

    async fn wait_for_captured_env(captured_env: &CapturedRuntimeEnv) -> Vec<(String, String)> {
        for _ in 0..50 {
            if let Some(env) = captured_env.lock().unwrap().first().cloned() {
                return env;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("expected task options to be captured");
    }

    fn make_send_message_request() -> SendMessageRequest {
        serde_json::from_value(serde_json::json!({
            "content": "Check runtime env"
        }))
        .unwrap()
    }

    fn channel_state_assistant_definition() -> UpsertAssistantDefinitionParams<'static> {
        UpsertAssistantDefinitionParams {
            id: "asstdef-channel-state-aionrs",
            assistant_id: "bare-channel-aionrs",
            source: "generated",
            owner_type: "system",
            source_ref: Some("bare-channel-aionrs"),
            name: "Bare Channel Aionrs",
            name_i18n: "{}",
            description: Some("Channel state regression assistant"),
            description_i18n: "{}",
            avatar_type: "emoji",
            avatar_value: Some("A"),
            agent_id: "632f31d2",
            rule_resource_type: "user_file",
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
        }
    }

    #[tokio::test]
    async fn build_ws_state_rejects_stale_session_generation() {
        let db = aionui_db::init_database_memory().await.unwrap();
        let services = AppServices::from_config_for_tests(db, &AppConfig::default())
            .await
            .unwrap();
        let ws_state = build_ws_state(&services, std::sync::Arc::new(aionui_realtime::NoopMessageRouter));
        let token = services
            .jwt_service
            .sign_with_session_generation("system_default_user", "admin", 0)
            .unwrap();

        let resolved = (ws_state.token_user_resolver)(token.clone()).await;
        assert_eq!(resolved.as_deref(), Some("system_default_user"));

        services
            .user_repo
            .increment_session_generation("system_default_user")
            .await
            .unwrap();

        let resolved = (ws_state.token_user_resolver)(token).await;
        assert_eq!(resolved, None);

        services.database.close().await;
    }

    #[tokio::test]
    async fn build_ws_state_rejects_refresh_tokens_for_ws_auth() {
        let db = aionui_db::init_database_memory().await.unwrap();
        let services = AppServices::from_config_for_tests(db, &AppConfig::default())
            .await
            .unwrap();
        let ws_state = build_ws_state(&services, std::sync::Arc::new(aionui_realtime::NoopMessageRouter));
        let access = services
            .jwt_service
            .sign_with_session_generation("system_default_user", "admin", 0)
            .unwrap();
        let refresh = services
            .jwt_service
            .sign_refresh("system_default_user", "admin", 0)
            .unwrap();

        assert!(
            (ws_state.token_validator)(&access),
            "access tokens must still be accepted"
        );
        assert!(
            !(ws_state.token_validator)(&refresh),
            "refresh tokens must not pass WS token validation"
        );
        assert_eq!(
            (ws_state.token_user_resolver)(refresh).await,
            None,
            "refresh tokens must not resolve a WS user"
        );
        assert_eq!(
            (ws_state.token_user_resolver)(access).await.as_deref(),
            Some("system_default_user")
        );
        services.database.close().await;
    }

    #[tokio::test]
    async fn build_ws_state_aionpro_rejects_local_user_token() {
        let db = aionui_db::init_database_memory().await.unwrap();
        let config = AppConfig {
            identity_mode: IdentityMode::AionPro,
            bootstrap_secret: Some("bootstrap-secret".to_owned()),
            ..AppConfig::default()
        };
        let services = AppServices::from_config_for_tests(db, &config).await.unwrap();
        let ws_state = build_ws_state(&services, std::sync::Arc::new(aionui_realtime::NoopMessageRouter));
        let token = services
            .jwt_service
            .sign_with_session_generation("system_default_user", "admin", 0)
            .unwrap();

        let resolved = (ws_state.token_user_resolver)(token).await;
        assert_eq!(resolved, None);

        services.database.close().await;
    }

    #[tokio::test]
    async fn session_revalidator_valid_then_invalid_after_generation_bump() {
        let db = aionui_db::init_database_memory().await.unwrap();
        let services = AppServices::from_config_for_tests(db, &AppConfig::default())
            .await
            .unwrap();
        let revalidator = build_session_revalidator(&services).expect("non-local builds a revalidator");
        let token = services
            .jwt_service
            .sign_with_session_generation("system_default_user", "admin", 0)
            .unwrap();

        assert_eq!(revalidator(token.clone()).await, SessionCheck::Valid);

        services
            .user_repo
            .increment_session_generation("system_default_user")
            .await
            .unwrap();

        assert_eq!(revalidator(token).await, SessionCheck::Invalid);
        services.database.close().await;
    }

    #[tokio::test]
    async fn session_revalidator_rejects_refresh_token_unknown_user_and_disabled_user() {
        let db = aionui_db::init_database_memory().await.unwrap();
        let services = AppServices::from_config_for_tests(db, &AppConfig::default())
            .await
            .unwrap();
        let revalidator = build_session_revalidator(&services).expect("non-local builds a revalidator");

        let refresh = services
            .jwt_service
            .sign_refresh("system_default_user", "admin", 0)
            .unwrap();
        assert_eq!(
            revalidator(refresh).await,
            SessionCheck::Invalid,
            "refresh tokens must not pass session re-validation"
        );

        let ghost = services
            .jwt_service
            .sign_with_session_generation("ghost-user", "ghost", 0)
            .unwrap();
        assert_eq!(
            revalidator(ghost).await,
            SessionCheck::Invalid,
            "unknown users must be invalid"
        );

        services
            .user_repo
            .set_status("system_default_user", aionui_db::UserStatus::Disabled)
            .await
            .unwrap();
        let disabled_token = services
            .jwt_service
            .sign_with_session_generation("system_default_user", "admin", 0)
            .unwrap();
        assert_eq!(
            revalidator(disabled_token).await,
            SessionCheck::Invalid,
            "disabled users must be invalid"
        );
        services.database.close().await;
    }

    #[tokio::test]
    async fn session_revalidator_reports_unavailable_on_db_error() {
        let db = aionui_db::init_database_memory().await.unwrap();
        let mut services = AppServices::from_config_for_tests(db, &AppConfig::default())
            .await
            .unwrap();
        let inner = services.user_repo.clone();
        services.user_repo = Arc::new(FailingFindRepo { inner });
        let revalidator = build_session_revalidator(&services).expect("non-local builds a revalidator");
        let token = services
            .jwt_service
            .sign_with_session_generation("system_default_user", "admin", 0)
            .unwrap();

        assert_eq!(revalidator(token).await, SessionCheck::Unavailable);
        services.database.close().await;
    }

    #[tokio::test]
    async fn local_mode_builds_no_session_revalidator() {
        let db = aionui_db::init_database_memory().await.unwrap();
        let config = AppConfig {
            local: true,
            ..AppConfig::default()
        };
        let services = AppServices::from_config_for_tests(db, &config).await.unwrap();

        assert!(
            build_session_revalidator(&services).is_none(),
            "--local must not build a session revalidator"
        );
        services.database.close().await;
    }

    struct FailingFindRepo {
        inner: Arc<dyn aionui_db::IUserRepository>,
    }

    #[async_trait::async_trait]
    impl aionui_db::IUserRepository for FailingFindRepo {
        async fn has_users(&self) -> Result<bool, aionui_db::DbError> {
            self.inner.has_users().await
        }

        async fn get_system_user(&self) -> Result<Option<aionui_db::models::User>, aionui_db::DbError> {
            self.inner.get_system_user().await
        }

        async fn get_primary_webui_user(&self) -> Result<Option<aionui_db::models::User>, aionui_db::DbError> {
            self.inner.get_primary_webui_user().await
        }

        async fn set_system_user_credentials(
            &self,
            username: &str,
            password_hash: &str,
        ) -> Result<(), aionui_db::DbError> {
            self.inner.set_system_user_credentials(username, password_hash).await
        }

        async fn create_user(
            &self,
            username: &str,
            password_hash: &str,
        ) -> Result<aionui_db::models::User, aionui_db::DbError> {
            self.inner.create_user(username, password_hash).await
        }

        async fn find_by_username(
            &self,
            username: &str,
        ) -> Result<Option<aionui_db::models::User>, aionui_db::DbError> {
            self.inner.find_by_username(username).await
        }

        async fn ensure_external_user(
            &self,
            user_type: aionui_db::UserType,
            external_user_id: &str,
            projection: aionui_db::models::ExternalUserProjection,
        ) -> Result<aionui_db::models::User, aionui_db::DbError> {
            self.inner
                .ensure_external_user(user_type, external_user_id, projection)
                .await
        }

        async fn find_by_external_user_id(
            &self,
            user_type: aionui_db::UserType,
            external_user_id: &str,
        ) -> Result<Option<aionui_db::models::User>, aionui_db::DbError> {
            self.inner.find_by_external_user_id(user_type, external_user_id).await
        }

        async fn adopt_system_default_data(&self, owner_id: &str) -> Result<u64, aionui_db::DbError> {
            self.inner.adopt_system_default_data(owner_id).await
        }

        async fn is_default_data_adopter(&self, owner_id: &str) -> Result<bool, aionui_db::DbError> {
            self.inner.is_default_data_adopter(owner_id).await
        }

        async fn find_by_id(&self, id: &str) -> Result<Option<aionui_db::models::User>, aionui_db::DbError> {
            self.inner.find_by_id(id).await
        }

        async fn find_active_by_id(&self, _id: &str) -> Result<Option<aionui_db::models::User>, aionui_db::DbError> {
            Err(aionui_db::DbError::Init(
                "injected session revalidation db failure".into(),
            ))
        }

        async fn list_users(&self) -> Result<Vec<aionui_db::models::User>, aionui_db::DbError> {
            self.inner.list_users().await
        }

        async fn count_users(&self) -> Result<i64, aionui_db::DbError> {
            self.inner.count_users().await
        }

        async fn update_password(&self, user_id: &str, password_hash: &str) -> Result<(), aionui_db::DbError> {
            self.inner.update_password(user_id, password_hash).await
        }

        async fn update_username(&self, user_id: &str, username: &str) -> Result<(), aionui_db::DbError> {
            self.inner.update_username(user_id, username).await
        }

        async fn update_last_login(&self, user_id: &str) -> Result<(), aionui_db::DbError> {
            self.inner.update_last_login(user_id).await
        }

        async fn update_jwt_secret(&self, user_id: &str, jwt_secret: &str) -> Result<(), aionui_db::DbError> {
            self.inner.update_jwt_secret(user_id, jwt_secret).await
        }

        async fn update_encryption_secret(
            &self,
            user_id: &str,
            encryption_secret: &str,
        ) -> Result<(), aionui_db::DbError> {
            self.inner.update_encryption_secret(user_id, encryption_secret).await
        }

        async fn set_status(&self, user_id: &str, status: aionui_db::UserStatus) -> Result<(), aionui_db::DbError> {
            self.inner.set_status(user_id, status).await
        }

        async fn increment_session_generation(&self, user_id: &str) -> Result<i64, aionui_db::DbError> {
            self.inner.increment_session_generation(user_id).await
        }
    }

    #[tokio::test]
    async fn build_channel_message_service_uses_app_conversation_service_for_assistant_bindings() {
        let db = aionui_db::init_database_memory().await.unwrap();
        let services = AppServices::from_config_for_tests(db, &AppConfig::default())
            .await
            .unwrap()
            .with_worker_task_manager(mock_worker_task_manager());

        let pool = services.database.pool().clone();
        let definition_repo = SqliteAssistantDefinitionRepository::new(pool.clone());
        definition_repo
            .upsert(&channel_state_assistant_definition())
            .await
            .unwrap();

        let pref_repo = SqliteClientPreferenceRepository::new(pool.clone());
        pref_repo
            .upsert_batch(
                "system_default_user",
                &[(
                    "assistant.weixin.agent",
                    r#"{"assistant_id":"bare-channel-aionrs","name":"Weixin Aionrs"}"#,
                )],
            )
            .await
            .unwrap();

        let settings = build_channel_settings_service(&services, None);
        let message_service = build_channel_message_service(&services, settings).await;
        let session = AssistantSessionRow {
            id: "session-channel-state".to_owned(),
            user_id: "channel-user-state".to_owned(),
            agent_type: "aionrs".to_owned(),
            conversation_id: None,
            workspace: None,
            chat_id: Some("wx-chat-state".to_owned()),
            created_at: 1,
            last_activity: 1,
        };

        let first = message_service
            .send_to_agent("system_default_user", &session, "hello", vec![], PluginType::Weixin)
            .await
            .unwrap();

        let conversation_repo = SqliteConversationRepository::new(pool);
        let user_id = conversation_repo
            .owner_user_id(&first.conversation_id)
            .await
            .unwrap()
            .expect("channel-created conversation should have an owner");
        let snapshot = conversation_repo
            .get_assistant_snapshot(&user_id, &first.conversation_id)
            .await
            .unwrap()
            .expect("channel-created conversation should persist assistant snapshot");
        let conversation = conversation_repo
            .get(&user_id, &first.conversation_id)
            .await
            .unwrap()
            .expect("channel-created conversation should be persisted");

        assert_eq!(snapshot.assistant_id, "bare-channel-aionrs");
        assert_eq!(snapshot.agent_id, "632f31d2");
        assert_eq!(conversation.r#type, AgentType::Aionrs.serde_name());
        assert_eq!(conversation.name, "Weixin Aionrs");
        let weixin_extra: serde_json::Value = serde_json::from_str(&conversation.extra).unwrap();
        // BUG-087: Weixin supports file/image delivery, so a Weixin channel
        // conversation receives `channel-file-send` just like Lark. Text-only
        // platforms (Telegram/Discord/Slack/Dingtalk) stay without it.
        assert!(
            weixin_extra["skills"]
                .as_array()
                .is_some_and(|skills| skills.iter().any(|s| s.as_str() == Some("channel-file-send"))),
            "Weixin channel must receive channel-file-send (BUG-087): {weixin_extra}"
        );

        let second_session = AssistantSessionRow {
            conversation_id: Some(first.conversation_id.clone()),
            ..session.clone()
        };
        let second = message_service
            .send_to_agent(
                "system_default_user",
                &second_session,
                "again",
                vec![],
                PluginType::Weixin,
            )
            .await
            .unwrap();
        assert_eq!(second.conversation_id, first.conversation_id);

        services.database.close().await;
    }

    #[tokio::test]
    async fn lark_channel_conversation_gets_channel_file_send_skill_and_backfills() {
        let tmp = tempfile::TempDir::new().unwrap();
        let config = AppConfig {
            data_dir: tmp.path().join("data"),
            work_dir: tmp.path().join("work"),
            ..Default::default()
        };
        std::fs::create_dir_all(&config.data_dir).unwrap();
        aionui_extension::materialize_if_needed(
            &config.data_dir,
            aionui_extension::builtin_skills_corpus(),
            "test-bug152-l4",
        )
        .await
        .unwrap();
        let db = aionui_db::init_database_memory().await.unwrap();
        // Needs the startup skill catalog sync for the channel-file-send skill.
        let services = AppServices::from_config_for_tests_with_skill_sync(db, &config)
            .await
            .unwrap()
            .with_worker_task_manager(mock_worker_task_manager());

        let pool = services.database.pool().clone();
        let definition_repo = SqliteAssistantDefinitionRepository::new(pool.clone());
        definition_repo
            .upsert(&channel_state_assistant_definition())
            .await
            .unwrap();
        let pref_repo = SqliteClientPreferenceRepository::new(pool.clone());
        pref_repo
            .upsert_batch(
                "system_default_user",
                &[(
                    "assistant.lark.agent",
                    r#"{"assistant_id":"bare-channel-aionrs","name":"Lark Aionrs"}"#,
                )],
            )
            .await
            .unwrap();

        let settings = build_channel_settings_service(&services, None);
        let message_service = build_channel_message_service(&services, settings).await;
        let session = AssistantSessionRow {
            id: "session-channel-lark".to_owned(),
            user_id: "channel-user-lark".to_owned(),
            agent_type: "aionrs".to_owned(),
            conversation_id: None,
            workspace: None,
            chat_id: Some("oc_lark_state".to_owned()),
            created_at: 1,
            last_activity: 1,
        };
        let first = message_service
            .send_to_agent("system_default_user", &session, "hello", vec![], PluginType::Lark)
            .await
            .unwrap();

        let conversation_repo = SqliteConversationRepository::new(pool.clone());
        let user_id = conversation_repo
            .owner_user_id(&first.conversation_id)
            .await
            .unwrap()
            .expect("channel-created conversation should have an owner");
        let conversation = conversation_repo
            .get(&user_id, &first.conversation_id)
            .await
            .unwrap()
            .expect("conversation persisted");
        let extra: serde_json::Value = serde_json::from_str(&conversation.extra).unwrap();
        let initial_extra = extra.clone();
        let skills: Vec<&str> = extra["skills"]
            .as_array()
            .expect("skills snapshot")
            .iter()
            .filter_map(|s| s.as_str())
            .collect();
        assert!(
            skills.contains(&"channel-file-send"),
            "Lark channel conversation must inject channel-file-send: {extra}"
        );

        // Existing conversation missing only the skill gets it backfilled while
        // preserving every other skill (L4).
        let mut stripped = extra.clone();
        let mut existing_skills: Vec<serde_json::Value> = extra["skills"].as_array().unwrap().clone();
        existing_skills.retain(|s| s.as_str() != Some("channel-file-send"));
        existing_skills.push(serde_json::json!("keep-existing-skill"));
        stripped["skills"] = serde_json::Value::Array(existing_skills);
        conversation_repo
            .update(
                &user_id,
                &first.conversation_id,
                &aionui_db::ConversationRowUpdate {
                    extra: Some(stripped.to_string()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let second_session = AssistantSessionRow {
            conversation_id: Some(first.conversation_id.clone()),
            ..session.clone()
        };
        let _second = message_service
            .send_to_agent(
                "system_default_user",
                &second_session,
                "again",
                vec![],
                PluginType::Lark,
            )
            .await
            .unwrap();
        let conversation = conversation_repo
            .get(&user_id, &first.conversation_id)
            .await
            .unwrap()
            .unwrap();
        let extra: serde_json::Value = serde_json::from_str(&conversation.extra).unwrap();
        let skills: Vec<&str> = extra["skills"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|s| s.as_str())
            .collect();
        assert!(
            skills.contains(&"channel-file-send"),
            "missing skill must be backfilled: {extra}"
        );
        assert!(
            skills.contains(&"keep-existing-skill"),
            "existing skills must survive: {extra}"
        );

        // Legacy row without an `skills` key: the production send_to_agent path
        // (ChannelMessageService::ensure_channel_file_send_skill, not a direct
        // helper call) must preserve the auto-inject baseline and append
        // channel-file-send (BUG-152 L4 wiring).
        let baseline_skills: Vec<String> = initial_extra["skills"]
            .as_array()
            .expect("skills array")
            .iter()
            .filter_map(|s| s.as_str())
            .filter(|s| *s != "channel-file-send")
            .map(ToOwned::to_owned)
            .collect();
        assert!(
            !baseline_skills.is_empty(),
            "test setup must materialize a non-empty auto-inject baseline: {initial_extra}"
        );
        let mut legacy_extra = initial_extra.clone();
        legacy_extra.as_object_mut().expect("extra object").remove("skills");
        conversation_repo
            .update(
                &user_id,
                &first.conversation_id,
                &aionui_db::ConversationRowUpdate {
                    extra: Some(legacy_extra.to_string()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let legacy_session = AssistantSessionRow {
            conversation_id: Some(first.conversation_id.clone()),
            ..session.clone()
        };
        message_service
            .send_to_agent(
                "system_default_user",
                &legacy_session,
                "legacy hello",
                vec![],
                PluginType::Lark,
            )
            .await
            .unwrap();
        let legacy_row = conversation_repo
            .get(&user_id, &first.conversation_id)
            .await
            .unwrap()
            .unwrap();
        let legacy_extra: serde_json::Value = serde_json::from_str(&legacy_row.extra).unwrap();
        let legacy_skills: Vec<&str> = legacy_extra["skills"]
            .as_array()
            .expect("skills snapshot")
            .iter()
            .filter_map(|s| s.as_str())
            .collect();
        assert!(
            legacy_skills.contains(&"channel-file-send"),
            "legacy row must receive the skill via send_to_agent: {legacy_extra}"
        );
        for skill in &baseline_skills {
            assert!(
                legacy_skills.contains(&skill.as_str()),
                "auto-inject baseline skill {skill} must be preserved: {legacy_extra}"
            );
        }
        assert_eq!(
            legacy_skills.len(),
            baseline_skills.len() + 1,
            "backfill adds exactly the missing skill: {legacy_extra}"
        );

        services.database.close().await;
    }

    #[tokio::test]
    async fn build_cron_state_conversation_service_injects_runtime_helper_context() {
        let tmp = tempfile::TempDir::new().unwrap();
        let workspace = tmp.path().join("workspace");
        std::fs::create_dir_all(&workspace).unwrap();
        let config = AppConfig {
            data_dir: tmp.path().join("data"),
            work_dir: tmp.path().join("work"),
            ..Default::default()
        };
        let db = aionui_db::init_database_memory().await.unwrap();
        let captured_env = Arc::new(Mutex::new(Vec::new()));
        let task_manager = capturing_worker_task_manager(captured_env.clone());
        let services = AppServices::from_config_for_tests(db, &config)
            .await
            .unwrap()
            .with_worker_task_manager(task_manager.clone());
        let cron = build_cron_state(&services);
        let conversation = cron
            .conversation_service
            .create(
                "system_default_user",
                serde_json::from_value::<CreateConversationRequest>(serde_json::json!({
                    "type": "acp",
                    "extra": {
                        "workspace": workspace,
                        "custom_workspace": true
                    }
                }))
                .unwrap(),
            )
            .await
            .unwrap();

        cron.conversation_service
            .send_message(
                "system_default_user",
                &conversation.id,
                make_send_message_request(),
                &task_manager,
            )
            .await
            .unwrap();

        let env = wait_for_captured_env(&captured_env).await;
        assert!(
            env.iter()
                .any(|(key, value)| key == AIONUI_HELPER_BIN_ENV && !value.is_empty()),
            "cron conversation runtime env should include AIONUI_HELPER_BIN"
        );
        assert!(
            env.contains(&(AIONUI_BASE_URL_ENV.to_owned(), config.local_base_url())),
            "cron conversation runtime env should include AIONUI_BASE_URL"
        );

        services.database.close().await;
    }

    /// The cron path must share the app-level `ConversationService` (a clone,
    /// so all `Arc` internals — including the background-watcher registry —
    /// are shared) rather than construct its own instance. A second instance
    /// carries its own watcher registry: `ensure_background_watcher` is
    /// idempotent only within one instance, so a cron-triggered conversation
    /// got a SECOND `BackgroundStreamWatcher` subscribed to the same agent
    /// broadcast channel and every CLI-initiated (orphan) turn's text and
    /// thinking rows were persisted twice.
    #[tokio::test]
    async fn build_cron_state_reuses_app_conversation_service() {
        let tmp = tempfile::TempDir::new().unwrap();
        let config = AppConfig {
            data_dir: tmp.path().join("data"),
            work_dir: tmp.path().join("work"),
            ..Default::default()
        };
        let db = aionui_db::init_database_memory().await.unwrap();
        let services = AppServices::from_config_for_tests(db, &config).await.unwrap();

        let cron = build_cron_state(&services);

        assert!(
            Arc::ptr_eq(
                cron.conversation_service.conversation_repo(),
                services.conversation_service.conversation_repo(),
            ),
            "cron's ConversationService must be a clone of AppServices' instance, \
             not an independently constructed one"
        );

        services.database.close().await;
    }

    #[tokio::test]
    async fn build_extension_states_uses_host_app_version_for_engine_filtering() {
        let tmp = tempfile::TempDir::new().unwrap();
        let data_dir = tmp.path().join("data");
        let ext_root = tmp.path().join("extensions");
        let ext_dir = ext_root.join("demo-ext");

        std::fs::create_dir_all(&ext_dir).unwrap();
        std::fs::write(
            ext_dir.join("aion-extension.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "name": "demo-ext",
                "version": "1.0.0",
                "engine": {
                    "aionui": "^2.0.0"
                }
            }))
            .unwrap(),
        )
        .unwrap();

        let db = aionui_db::init_database_memory().await.unwrap();
        let config = AppConfig {
            data_dir: data_dir.clone(),
            work_dir: data_dir,
            app_version: "2.1.0".to_string(),
            ..Default::default()
        };
        let services = AppServices::from_config_for_tests(db, &config).await.unwrap();

        let (ext_state, _hub_state, _skill_state) = build_extension_states(&services).await;
        ext_state
            .registry
            .initialize_with_scan_paths(vec![ScanPath {
                path: ext_root,
                source: ExtensionSource::Local,
            }])
            .await
            .unwrap();

        let loaded = ext_state.registry.get_loaded_extensions().await;
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].name, "demo-ext");

        services.database.close().await;
    }
}
