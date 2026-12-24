use std::collections::HashMap;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use aion_agent::bootstrap::AgentBootstrap;
use aion_agent::cancel::CancelFlag;
use aion_agent::context_usage::ContextUsageSource;
use aion_agent::elicitation::EmitterElicitationHandler;
use aion_agent::engine::{AgentEngine, AgentResult, TurnOrigin};
use aion_agent::error::AgentError as AionrsAgentError;
use aion_agent::output::OutputSink;
use aion_agent::session::Session;
use aion_agent::subagent::SubagentManager;
use aion_config::compat::ProviderCompat;
use aion_config::config::{CliArgs, Config, McpServerConfig, ProviderType};
use aion_config::hooks::HooksConfig;
use aion_mcp::elicitation::ElicitationHandler;
use aion_mcp::manager::McpManager;
use aion_protocol::commands::{ApprovalScope, SessionMode};
use aion_protocol::elicitation::{
    ElicitationAction as ProtocolElicitationAction, ElicitationManager, ElicitationOutcome,
};
use aion_protocol::{
    PlanApprovalManager, PlanDecision, QuestionAnswer, QuestionManager, ToolApprovalManager, ToolApprovalResult,
};
use aion_providers::LlmProvider;
use aion_types::message::{ContentBlock, ImageInputCapability};
use aionui_api_types::{
    AcpConfigOptionDto, AcpConfigSelectOptionDto, AgentModeResponse, ConfigOptionConfirmation,
    GetConfigOptionsResponse, SetConfigOptionResponse, SlashCommandItem,
};
use aionui_common::constants::CODE_COMPACTION_COMPLETED;
use aionui_common::{
    AgentKillReason, AgentType, Confirmation, ConversationStatus, ErrorChain, TimestampMs, generate_short_id, now_ms,
};
use serde_json::Value;
use tokio::sync::{Mutex, Notify, broadcast};
use tokio::time::timeout;
use tracing::{debug, error, info, warn};

use crate::agent_runtime::AgentRuntime;
use crate::agent_task::IAgentTask;
use crate::capability::backend_output_sink::BackendOutputSink;
use crate::capability::backend_output_sink::usage_delta_frame;
use crate::capability::backend_protocol_sink::BackendProtocolSink;
use crate::capability::background_task_bridge::BackgroundTaskBridge;
use crate::capability::image_input::resolve_image_input_capability;
use crate::capability::subagent_bridge::SubagentBridge;
use crate::compact_policy::{
    COMPACT_FORCE_PERCENT, ConsultConfig, UsageLatch, answers_compact_now, answers_no_compact, consult_prompt,
    usage_percent,
};
use crate::dev_prompt_dump::{AgentFinalInputDump, dump_agent_final_input};
use crate::error::AgentError;
use crate::protocol::events::{
    AgentStreamEvent, AskResolvedEventData, ConfirmationRemovedData, FinalTextCandidateData,
    PermissionResolvedEventData, TipType, TipsEventData,
};
use crate::protocol::send_error::AgentSendError;
use crate::types::{AionrsResolvedConfig, SendMessageData, SendMessageOrigin};
use crate::workflow_progress::CardStatus;

use super::content::{build_content_blocks, prompt_media_caps_for_image_input};
use super::embedded_tool_policy::aionrs_embedded_tool_policy_for_conversation;
use super::error::{aionrs_engine_error_to_send_error, aionrs_runtime_error_summary};

/// REQ-044 #2 defense: a background card whose task has emitted no activity
/// (open, running refresh, or terminal update) for this long stops protecting
/// the agent from idle reclamation. The card stays tracked and settleable; the
/// TTL only prevents a lost terminal event from pinning the agent forever.
/// Realistic builds can run for hours, so keep this generous (6h).
const LIVE_BACKGROUND_TASK_IDLE_TTL_MS: i64 = 6 * 60 * 60 * 1000;

/// Map the host message origin to the aionrs per-turn origin. Team-injected
/// turns (auto-continue / mailbox wake-ups) are system turns so per-turn side
/// features such as memory recall skip them; everything else stays `User`.
fn turn_origin_for(origin: SendMessageOrigin) -> TurnOrigin {
    match origin {
        SendMessageOrigin::User => TurnOrigin::User,
        SendMessageOrigin::AutoContinue | SendMessageOrigin::TeamMailbox => TurnOrigin::System,
    }
}

/// Merge host-resolved skill names into `config.tools.skills.allow` without
/// dropping user-configured entries (BUG-122 option B). Order is preserved and
/// duplicates are skipped.
fn merge_skill_allow(allow: &mut Vec<String>, extra: &[String]) {
    for skill in extra {
        if !allow.iter().any(|existing| existing == skill) {
            allow.push(skill.clone());
        }
    }
}

fn resolve_aionui_config(cli_args: &CliArgs) -> Result<Config, AgentError> {
    let mut config =
        Config::resolve(cli_args).map_err(|e| AgentError::internal(format!("Config resolve failed: {e}")))?;
    apply_aionui_config_overrides(&mut config);
    Ok(config)
}

/// AionCore-owned overrides applied on top of `Config::resolve`. Hooks are
/// deliberately left untouched so the user-level `config.toml` `[hooks]`
/// configuration inherited through `Config::resolve` stays effective (REQ-050).
fn apply_aionui_config_overrides(config: &mut Config) {
    // AionUi owns the embedded runtime policy. Standalone aionrs max-token
    // settings must not leak in from global or workspace config files.
    config.max_tokens = None;
    let default_transport = match config.provider {
        ProviderType::Anthropic | ProviderType::Vertex => ProviderCompat::anthropic_defaults().transport,
        ProviderType::OpenAI => ProviderCompat::openai_defaults().transport,
        ProviderType::Bedrock => ProviderCompat::bedrock_defaults().transport,
    };
    config.compat.transport.default_max_tokens = default_transport.default_max_tokens;
    config.compat.transport.model_max_tokens = default_transport.model_max_tokens;
}

#[derive(Clone, Debug)]
struct AionrsFinalInputDumpContext {
    dump_dir: PathBuf,
    provider: String,
    model: String,
    base_url: Option<String>,
    system_prompt: Option<String>,
    session_mode: Option<String>,
    skills: Vec<String>,
    mcp_servers: HashMap<String, McpServerConfig>,
    runtime_env: Vec<(String, String)>,
}

fn build_aionrs_final_input_dump_value(
    conversation_id: &str,
    workspace: &str,
    context: &AionrsFinalInputDumpContext,
    data: &SendMessageData,
) -> Value {
    serde_json::json!({
        "kind": "aionrs-final-input",
        "backend": "aionrs",
        "conversation_id": conversation_id,
        "session_id": "none",
        "msg_id": data.msg_id,
        "turn_id": data.turn_id.as_deref().unwrap_or("none"),
        "input": {
            "system_prompt": context.system_prompt.as_deref(),
            "user_content": &data.content,
        },
        "resolved_context": {
            "provider": &context.provider,
            "model": &context.model,
            "base_url": context.base_url.as_deref(),
            "workspace": {
                "path": workspace,
            },
            "session_mode": context.session_mode.as_deref(),
            "skills": &context.skills,
            "mcp_servers": serde_json::to_value(&context.mcp_servers).unwrap_or(Value::Null),
            "runtime_env": &context.runtime_env,
        },
    })
}

/// BUG-037 Phase 2: runtime state for the invisible aionrs compaction
/// consultation worker (REQ-023). Shared via `Arc` so the spawned worker keeps
/// working after `send_message` returns.
struct AionrsConsultState {
    consult: ConsultConfig,
    consult_in_flight: AtomicBool,
    consult_preempted: AtomicBool,
    consult_seq: AtomicU64,
    user_turn_seq: AtomicU64,
    /// User sends waiting for / holding the engine turn. A send increments on
    /// entry and decrements as soon as it owns the engine lock, so a nonzero
    /// value at terminal means another user message is queued behind us.
    pending_user_sends: AtomicUsize,
    last_consult_percent: AtomicU8,
    compact_in_flight: AtomicBool,
    consult_cancel: std::sync::Mutex<Option<Arc<CancelFlag>>>,
    consult_done_notify: Notify,
    /// Effective engine autocompact trigger in tokens (M1 mutual exclusion).
    engine_autocompact_threshold: u64,
}

impl AionrsConsultState {
    fn new(consult: ConsultConfig, engine_autocompact_threshold: u64) -> Self {
        Self {
            consult,
            consult_in_flight: AtomicBool::new(false),
            consult_preempted: AtomicBool::new(false),
            consult_seq: AtomicU64::new(0),
            user_turn_seq: AtomicU64::new(0),
            pending_user_sends: AtomicUsize::new(0),
            last_consult_percent: AtomicU8::new(0),
            compact_in_flight: AtomicBool::new(false),
            consult_cancel: std::sync::Mutex::new(None),
            consult_done_notify: Notify::new(),
            engine_autocompact_threshold,
        }
    }

    fn last_consult_percent(&self) -> Option<u8> {
        match self.last_consult_percent.load(Ordering::SeqCst) {
            0 => None,
            percent => Some(percent),
        }
    }

    /// Cancel an in-flight consultation (user message / stop / kill). Returns
    /// true when a consultation was actually in flight.
    fn preempt_consult(&self) -> bool {
        if !self.consult_in_flight.load(Ordering::SeqCst) {
            return false;
        }
        self.consult_preempted.store(true, Ordering::SeqCst);
        let cancel = self
            .consult_cancel
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        if let Some(cancel) = cancel {
            cancel.cancel();
        }
        true
    }

    fn settle_consult(&self) {
        self.consult_cancel
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        self.consult_in_flight.store(false, Ordering::SeqCst);
        self.consult_done_notify.notify_waiters();
    }
}

/// RAII guard for `pending_user_sends`: counts the send until it owns the
/// engine lock (or returns early on error/cancel).
struct PendingUserSendGuard {
    state: Arc<AionrsConsultState>,
    counted: bool,
}

impl PendingUserSendGuard {
    fn enter(state: Arc<AionrsConsultState>) -> Self {
        state.pending_user_sends.fetch_add(1, Ordering::SeqCst);
        Self { state, counted: true }
    }

    fn mark_acquired(&mut self) {
        if self.counted {
            self.counted = false;
            self.state.pending_user_sends.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

impl Drop for PendingUserSendGuard {
    fn drop(&mut self) {
        if self.counted {
            self.counted = false;
            self.state.pending_user_sends.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

pub struct AionrsAgentManager {
    runtime: AgentRuntime,
    /// BUG-077: resolved image-input capability (provider override or catalog).
    /// Controls whether image attachments are inlined as `ContentBlock::Image`
    /// on send; aionrs still projects/drops image blocks per the same cap.
    image_input_capability: ImageInputCapability,
    /// Shared so the `kill_and_wait` future and background stop-hook task can
    /// call the engine after `send_message` releases it (REQ-050).
    engine: Arc<Mutex<AgentEngine>>,
    /// Static slash command metadata captured at bootstrap so UI lookups do
    /// not wait behind an active `engine.run()` turn.
    slash_commands: Vec<SlashCommandItem>,
    /// Holds `Arc<McpManager>` instances alive for the duration of this agent's
    /// lifetime. The managers are not accessed after construction — they exist
    /// solely so their underlying MCP connections outlive the engine's event
    /// loop. Rust drops them here, in field-declaration order, after `engine`
    /// and `runtime` are dropped. See the explicit `Drop` impl below.
    #[allow(dead_code)] // intentional: lifetime-extension only; see Drop impl
    mcp_managers: Vec<Arc<McpManager>>,
    approval_manager: Arc<ToolApprovalManager>,
    /// REQ-045: host question channel for `AskUserQuestion`.
    ask_manager: Arc<QuestionManager>,
    /// REQ-048: host approval channel for `ExitPlanMode` plan submissions.
    plan_approval_manager: Arc<PlanApprovalManager>,
    /// REQ-052 Phase B: host waiters for MCP elicitation requests.
    elicitation_manager: Arc<ElicitationManager>,
    /// Whether the applied tool policy advertises `AskUserQuestion`
    /// (false for IM channel sessions; the aionrs engine filters the tool
    /// surface by this policy).
    ask_tool_enabled: bool,
    confirmations: Arc<RwLock<Vec<Confirmation>>>,
    final_input_dump: Option<AionrsFinalInputDumpContext>,
    /// Signalled by `cancel()` to abort an in-flight `engine.run()` via
    /// `tokio::select!` in `send_message()`.
    cancel_notify: Arc<Notify>,
    /// Signalled after an in-flight turn emits its terminal event.
    turn_finished_notify: Arc<Notify>,
    /// BUG-037 Phase 1: per-instance context-usage latch fed from the engine's
    /// terminal `context_status()` and shared with the consult worker.
    usage_latch: Arc<UsageLatch>,
    /// BUG-037 Phase 2: invisible compaction-consultation runtime state.
    consult_state: Arc<AionrsConsultState>,
    /// REQ-044: aionrs background-command cards shared with the output sink.
    background_tasks: Arc<BackgroundTaskBridge>,
    /// REQ-049: aionrs sub-agent lifecycle cards shared with the output sink.
    subagent_bridge: Arc<SubagentBridge>,
    /// REQ-049: session-scoped background sub-agent manager from bootstrap.
    subagent_manager: Arc<SubagentManager>,
    /// REQ-050: one-shot `session_start` hooks guard and source
    /// (`startup` | `resume`), fired on the first `send_message`.
    session_start_done: AtomicBool,
    session_start_source: &'static str,
    /// REQ-050: one-shot `stop` hooks guard shared with spawned hook tasks.
    stop_hooks_done: Arc<AtomicBool>,
    /// REQ-052 Phase B: one-shot MCP shutdown guard shared with kill_and_wait's
    /// future and the sync kill/drop background task.
    mcp_shutdown_done: Arc<AtomicBool>,
}

impl Drop for AionrsAgentManager {
    fn drop(&mut self) {
        // REQ-044 #4: Drop cannot await, so broadcast the Cancelled settle
        // frames synchronously (best effort: no subscribers is fine) before
        // the bridges are dropped with the manager. Callers that can await
        // still use cancel()/kill()/kill_and_wait(), which settle first.
        let live_background_tasks = self.background_tasks.live_count() + self.subagent_bridge.live_count();
        if live_background_tasks > 0 {
            warn!(
                conversation_id = %self.runtime.conversation_id(),
                live_background_tasks,
                "AionrsAgentManager dropped with live background cards; broadcasting Cancelled settle frames"
            );
        }
        self.settle_background_tasks(CardStatus::Cancelled);
        // REQ-049: signal every running sub-agent to close even if the manager
        // was not torn down through request_stop/kill_and_wait.
        self.subagent_manager.close_all();
        // REQ-052 Phase B: best-effort graceful MCP shutdown when the manager
        // is dropped without kill/kill_and_wait. The guard makes this a no-op
        // after either explicit path; without a runtime the pinned aionrs
        // containment still kills the process trees on Arc drop.
        self.spawn_shutdown_mcp_managers();
    }
}

impl AionrsAgentManager {
    pub async fn new(
        conversation_id: String,
        workspace: String,
        config_extra: AionrsResolvedConfig,
        resume_session: Option<Session>,
    ) -> Result<Self, AgentError> {
        Self::new_inner(
            conversation_id,
            workspace,
            config_extra,
            resume_session,
            None,
            None,
            None,
        )
        .await
    }

    /// Test-only constructor that overrides the resolved hook configuration
    /// (the user-level config path cannot be redirected safely in tests).
    #[cfg(test)]
    async fn new_with_hooks(
        conversation_id: String,
        workspace: String,
        config_extra: AionrsResolvedConfig,
        resume_session: Option<Session>,
        hooks: HooksConfig,
    ) -> Result<Self, AgentError> {
        Self::new_inner(
            conversation_id,
            workspace,
            config_extra,
            resume_session,
            Some(hooks),
            None,
            None,
        )
        .await
    }

    /// Test-only seams for BUG-037 Phase 2: inject a fake LLM provider and an
    /// explicit `ConsultConfig` so consultation tests stay deterministic and do
    /// not depend on process environment variables or live HTTP.
    #[cfg(test)]
    async fn new_with_test_seams(
        conversation_id: String,
        workspace: String,
        config_extra: AionrsResolvedConfig,
        provider: Option<Arc<dyn LlmProvider>>,
        consult: Option<ConsultConfig>,
    ) -> Result<Self, AgentError> {
        Self::new_inner(conversation_id, workspace, config_extra, None, None, provider, consult).await
    }

    async fn new_inner(
        conversation_id: String,
        workspace: String,
        config_extra: AionrsResolvedConfig,
        resume_session: Option<Session>,
        hooks_override: Option<HooksConfig>,
        provider_override: Option<Arc<dyn LlmProvider>>,
        consult_override: Option<ConsultConfig>,
    ) -> Result<Self, AgentError> {
        // BUG-069 H2: 256 (the runtime's recommended default) lowers the odds
        // of a fast stream overflowing the broadcast buffer. This is only
        // mitigation; the authoritative FinalTextCandidate reconciliation in
        // the relay closes the truncation gap regardless of capacity.
        let runtime = AgentRuntime::new(conversation_id.clone(), workspace.clone(), 256);
        let background_tasks = Arc::new(BackgroundTaskBridge::new());
        let subagent_bridge = Arc::new(SubagentBridge::new());
        let sink: Arc<dyn OutputSink> = Arc::new(
            BackendOutputSink::with_bridges(
                runtime.event_sender(),
                Arc::clone(&background_tasks),
                Arc::clone(&subagent_bridge),
            )
            .with_conversation_id(conversation_id.clone()),
        );
        // REQ-052 Phase B: the protocol sink and elicitation manager must exist
        // BEFORE AgentBootstrap::build(), because build() connects MCP servers
        // and installs the EmitterElicitationHandler on each transport.
        let confirmations: Arc<RwLock<Vec<Confirmation>>> = Arc::new(RwLock::new(Vec::new()));
        let elicitation_manager = Arc::new(ElicitationManager::new());
        let protocol_sink = Arc::new(
            BackendProtocolSink::new(runtime.event_sender(), confirmations.clone(), conversation_id.clone())
                .with_elicitation_manager(Arc::clone(&elicitation_manager)),
        );
        let elicitation_handler: Arc<dyn ElicitationHandler> = Arc::new(EmitterElicitationHandler::new(
            Arc::clone(&elicitation_manager),
            protocol_sink.clone(),
        ));
        let runtime_env = config_extra.runtime_env.clone();
        let image_input_override = config_extra.compat_overrides.image_input;
        let image_input_capability = image_input_override.unwrap_or_else(|| {
            resolve_image_input_capability(
                &config_extra.provider,
                config_extra.base_url.as_deref(),
                &config_extra.model,
            )
        });
        info!(
            conversation_id = %conversation_id,
            provider = %config_extra.provider,
            model = %config_extra.model,
            image_input_capability = ?image_input_capability,
            image_input_source = if image_input_override.is_some() { "provider_settings" } else { "catalog" },
            "Resolved image input capability for Aionrs model"
        );
        let final_input_dump = config_extra
            .prompt_dump_dir
            .clone()
            .map(|dump_dir| AionrsFinalInputDumpContext {
                dump_dir,
                provider: config_extra.provider.clone(),
                model: config_extra.model.clone(),
                base_url: config_extra.base_url.clone(),
                system_prompt: config_extra.system_prompt.clone(),
                session_mode: config_extra.session_mode.clone(),
                skills: config_extra.skills.clone(),
                mcp_servers: config_extra.extra_mcp_servers.clone(),
                runtime_env: config_extra.runtime_env.clone(),
            });

        let cli_args = CliArgs {
            provider: Some(config_extra.provider.clone()),
            api_key: Some(config_extra.api_key.clone()),
            base_url: config_extra.base_url.clone(),
            model: Some(config_extra.model.clone()),
            max_tokens: None,
            max_turns: config_extra.max_turns,
            max_tool_call_malformed_turns: config_extra.max_tool_call_malformed_turns,
            max_tool_call_failure_turns: config_extra.max_tool_call_failure_turns,
            system_prompt: config_extra.system_prompt.clone(),
            profile: None,
            auto_approve: config_extra.session_mode.as_deref() == Some("yolo"),
            thinking: None,
            thinking_budget: None,
            project_dir: Some(PathBuf::from(&workspace)),
        };

        let mut config = resolve_aionui_config(&cli_args)?;
        if let Some(hooks) = hooks_override {
            config.hooks = hooks;
        }
        // BUG-122 option B: the host decides which skills are active for this
        // session, so allow them in aionrs's permission checker without
        // dropping any allow entries from the user's config.toml.
        merge_skill_allow(&mut config.tools.skills.allow, &config_extra.skills);

        // Size the engine's compaction thresholds to the provider row's
        // context window (AionUi #1090); without one the defaults stand.
        if let Some(window) =
            super::compact_window::apply_context_window(&mut config.compact, config_extra.context_limit)
        {
            info!(
                conversation_id = %conversation_id,
                provider = %config_extra.provider,
                window_tokens = window,
                "sized compaction thresholds to the provider context window"
            );
        }
        // BUG-037 Phase 2 (M1): the effective engine autocompact trigger in
        // tokens, from the resolved compact config (provider limit applied
        // above; otherwise aionrs/user config defaults).
        let engine_autocompact_threshold =
            super::compact_window::effective_autocompact_threshold(&config.compact) as u64;

        // Backend-specific overrides
        config.bedrock = config_extra.bedrock_config;
        config.session.enabled = true;
        config.session.directory = config_extra.session_directory.to_string_lossy().into_owned();
        config.compat.image_input = Some(image_input_capability);

        if let Some(mode) = config_extra.compat_overrides.openai_api_mode {
            config.compat.transport.openai_api_mode = Some(mode);
        }
        if let Some(field) = config_extra.compat_overrides.max_tokens_field {
            config.compat.transport.max_tokens_field = Some(field);
        }
        if let Some(path) = config_extra.compat_overrides.api_path {
            config.compat.transport.api_path = Some(path);
        }
        // BUG-094: provider-level custom headers (Anthropic/OpenAI-compatible
        // transports apply them after the default headers; Gemini/Bedrock/
        // Vertex ignore them). `None` keeps any user config.toml value.
        apply_provider_extra_headers(&mut config, config_extra.compat_overrides.extra_headers.as_ref());

        if !config_extra.extra_mcp_servers.is_empty() {
            config.mcp.servers.extend(config_extra.extra_mcp_servers.clone());
        }
        // REQ-046 phase B: stable memory directory resolved by the factory.
        // `None` keeps aionrs's `auto_memory_dir(workspace)` fallback.
        config.memory_dir = config_extra.memory_dir.clone();

        let is_resume = resume_session.is_some();
        let session_start_source = if is_resume { "resume" } else { "startup" };
        let provider_label = config.provider_label.clone();

        // BUG-122: skills reach aionrs through the system-prompt index and the
        // helper CLI, so exclude its native `Skill` tool (it would otherwise be
        // registered with an empty registry and fail every call).
        // REQ-045: IM channel sessions additionally deny AskUserQuestion
        // (no interactive question card there; the turn would wait forever).
        // P5-1071: channel sessions are forced to yolo, so ExecCommand and the
        // background-task tools are denied there as well.
        // Slack/Discord rows keep source=aionui, so the persisted channel chat
        // binding is part of the decision (REQ-045 channel deny boundary).
        let is_channel_session = aionui_common::constants::is_channel_conversation(
            config_extra.conversation_source.as_deref(),
            config_extra.channel_chat_id.as_deref(),
        );
        let skill_tool_enabled = !config_extra.skill_roots.is_empty() && !is_channel_session;
        let tool_policy = aionrs_embedded_tool_policy_for_conversation(
            config_extra.conversation_source.as_deref(),
            config_extra.channel_chat_id.as_deref(),
            skill_tool_enabled,
        );
        let ask_tool_enabled = tool_policy.allows("AskUserQuestion");
        let exec_tool_enabled = tool_policy.allows("ExecCommand");
        info!(
            conversation_id = %conversation_id,
            skill_tool_enabled,
            skill_roots = config_extra.skill_roots.len(),
            skills_prompt_suppressed = skill_tool_enabled,
            skill_index_source = "system_prompt",
            skills = config_extra.skills.len(),
            ask_tool_enabled,
            exec_tool_enabled,
            conversation_source = config_extra.conversation_source.as_deref().unwrap_or("none"),
            "Aionrs bootstrap tool policy applied"
        );
        let ask_manager = Arc::new(QuestionManager::new());
        let plan_approval_manager = Arc::new(PlanApprovalManager::new());
        let mut bootstrap = AgentBootstrap::new(config, &workspace, sink)
            .runtime_env(runtime_env)
            .tool_policy(tool_policy)
            .ask_manager(ask_manager.clone())
            .plan_approval_manager(plan_approval_manager.clone())
            .elicitation_handler(elicitation_handler);
        if let Some(provider) = provider_override {
            bootstrap = bootstrap.provider(provider);
        }
        if !config_extra.skill_roots.is_empty() {
            // BUG-122 option B: native Skill tool backed by the host-owned
            // session skill view; the host keeps its own prompt index.
            bootstrap = bootstrap
                .skill_roots(config_extra.skill_roots.clone())
                .skills_prompt(false);
        }
        if let Some(session) = resume_session {
            info!(
                conversation_id = %conversation_id,
                session_id = %session.id,
                message_count = session.messages.len(),
                "Resuming aionrs session"
            );
            bootstrap = bootstrap.resume(session);
        }

        let result = bootstrap
            .build()
            .await
            .map_err(|e| AgentError::internal(format!("Agent bootstrap failed: {e}")))?;

        let mut engine = result.engine;
        let subagent_manager = result.subagent_manager;
        if !is_resume && let Err(e) = engine.init_session(&provider_label, &workspace, Some(&conversation_id)) {
            error!(
                conversation_id = %conversation_id,
                error = %ErrorChain(&*e),
                "Failed to init session, continuing without persistence"
            );
        }

        let approval_manager = Arc::new(ToolApprovalManager::new());

        if let Some(mode_str) = &config_extra.session_mode {
            let mode = parse_session_mode(mode_str);
            approval_manager.set_mode(mode);
            info!(
                conversation_id = %conversation_id,
                session_mode = mode_str,
                "Aionrs initial session mode applied"
            );
        }

        engine.set_approval_manager(approval_manager.clone());
        engine.set_protocol_writer(protocol_sink);
        let slash_commands = engine
            .slash_command_list()
            .into_iter()
            .map(|(command, description)| SlashCommandItem {
                command,
                description,
                completion_behavior: None,
                empty_turn_tip_code: None,
                empty_turn_tip_params: None,
            })
            .collect();

        runtime.transition_to(ConversationStatus::Pending);

        Ok(Self {
            runtime,
            image_input_capability,
            engine: Arc::new(Mutex::new(engine)),
            slash_commands,
            mcp_managers: result.mcp_managers,
            approval_manager,
            ask_manager,
            plan_approval_manager,
            elicitation_manager,
            ask_tool_enabled,
            confirmations,
            final_input_dump,
            cancel_notify: Arc::new(Notify::new()),
            turn_finished_notify: Arc::new(Notify::new()),
            usage_latch: Arc::new(UsageLatch::new()),
            consult_state: Arc::new(AionrsConsultState::new(
                consult_override.unwrap_or_else(ConsultConfig::from_env),
                engine_autocompact_threshold,
            )),
            background_tasks,
            subagent_bridge,
            subagent_manager,
            session_start_done: AtomicBool::new(false),
            session_start_source,
            stop_hooks_done: Arc::new(AtomicBool::new(false)),
            mcp_shutdown_done: Arc::new(AtomicBool::new(false)),
        })
    }

    /// REQ-050: run `stop` hooks at most once (session stop/kill/delete),
    /// best-effort on a background task (sync `cancel`/`kill` cannot await).
    fn spawn_stop_hooks(&self) {
        if self.stop_hooks_done.load(Ordering::Acquire) {
            return;
        }
        let conversation_id = self.runtime.conversation_id().to_owned();
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            warn!(conversation_id, "No tokio runtime available; aionrs stop hooks skipped");
            return;
        };
        if self.stop_hooks_done.swap(true, Ordering::AcqRel) {
            return;
        }
        let engine = Arc::clone(&self.engine);
        handle.spawn(async move {
            let engine = engine.lock().await;
            engine.run_stop_hooks().await;
            info!(conversation_id = %conversation_id, "Aionrs stop hooks completed");
        });
    }

    /// Settle every still-running background-task / sub-agent card and push
    /// the frames.
    fn settle_background_tasks(&self, status: CardStatus) {
        let now = now_ms();
        let mut frames = self.background_tasks.settle_all(status, now);
        frames.extend(self.subagent_bridge.settle_all(status, now));
        if frames.is_empty() {
            return;
        }
        info!(
            conversation_id = %self.runtime.conversation_id(),
            ?status,
            cards = frames.len(),
            "Settling aionrs background task cards"
        );
        for data in frames {
            let _ = self
                .runtime
                .event_sender()
                .send(AgentStreamEvent::WorkflowProgress(data));
        }
    }

    fn request_stop(&self, reason: Option<AgentKillReason>, operation: &'static str) -> bool {
        let was_running = self.runtime.status() == Some(ConversationStatus::Running);
        // BUG-037 Phase 2: a consultation worker can be in flight after the
        // turn already reached Finished; cancel it independently of
        // `was_running`.
        let consult_preempted = self.consult_state.preempt_consult();

        // REQ-045: collect pending question ids before clearing confirmations,
        // then cancel their host waiters and close their activity blocks.
        let pending_ask_ids: Vec<String> = self
            .confirmations
            .read()
            .map(|confs| {
                confs
                    .iter()
                    .filter(|c| c.questions.is_some() || c.action.as_deref() == Some("AskUserQuestion"))
                    .map(|c| c.call_id.clone())
                    .collect()
            })
            .unwrap_or_default();
        // REQ-048: same teardown for pending plan approvals.
        let pending_plan_ids: Vec<String> = self
            .confirmations
            .read()
            .map(|confs| {
                confs
                    .iter()
                    .filter(|c| c.plan.is_some() || c.action.as_deref() == Some("PlanApproval"))
                    .map(|c| c.call_id.clone())
                    .collect()
            })
            .unwrap_or_default();
        // REQ-052 Phase B: same teardown for pending MCP elicitations.
        let pending_elicitation_ids: Vec<String> = self
            .confirmations
            .read()
            .map(|confs| {
                confs
                    .iter()
                    .filter(|c| c.elicitation.is_some() || c.action.as_deref() == Some("Elicitation"))
                    .map(|c| c.call_id.clone())
                    .collect()
            })
            .unwrap_or_default();
        // Pending ordinary tool permissions are collected inside the same write
        // critical section that clears the map, so only entries actually
        // removed here emit `ConfirmationRemoved` (a concurrent sink
        // ToolCancelled or user confirm that already removed an entry owns its
        // removal and must not be double-emitted). Ask / plan / elicitation
        // cards have their own `*Resolved` events and must not also produce
        // `ConfirmationRemoved` (that would double-remove).
        let pending_permissions: Vec<ConfirmationRemovedData> = match self.confirmations.write() {
            Ok(mut confs) => {
                let removed: Vec<ConfirmationRemovedData> = confs
                    .iter()
                    .filter(|c| {
                        c.questions.is_none()
                            && c.plan.is_none()
                            && c.elicitation.is_none()
                            && !matches!(
                                c.action.as_deref(),
                                Some("AskUserQuestion" | "PlanApproval" | "Elicitation")
                            )
                    })
                    .map(|c| ConfirmationRemovedData {
                        id: c.id.clone(),
                        call_id: c.call_id.clone(),
                    })
                    .collect();
                confs.clear();
                removed
            }
            Err(_) => Vec::new(),
        };

        for data in pending_permissions {
            // The removed plain permission has no user allow/deny decision:
            // resolve its TurnActivity block as cancelled (`Unknown` → stopped)
            // right after the single-owner card removal.
            let request_id = data.activity_request_id().to_owned();
            let _ = self
                .runtime
                .event_sender()
                .send(AgentStreamEvent::ConfirmationRemoved(data));
            let _ =
                self.runtime
                    .event_sender()
                    .send(AgentStreamEvent::PermissionResolved(PermissionResolvedEventData {
                        request_id,
                        decision: aionui_session::ResolutionDecision::Unknown,
                    }));
        }

        if !pending_ask_ids.is_empty() {
            self.ask_manager.cancel_all();
            for request_id in &pending_ask_ids {
                let _ = self
                    .runtime
                    .event_sender()
                    .send(AgentStreamEvent::AskResolved(AskResolvedEventData {
                        request_id: request_id.clone(),
                        decision: aionui_session::ResolutionDecision::Unknown,
                    }));
            }
            info!(
                conversation_id = %self.runtime.conversation_id(),
                pending_asks = pending_ask_ids.len(),
                "Aionrs pending questions cancelled by stop"
            );
        } else {
            // No pending ask reported via confirmations (e.g. registration
            // raced ahead of the confirmation push); still clear the map.
            self.ask_manager.cancel_all();
        }

        if !pending_plan_ids.is_empty() {
            self.plan_approval_manager.cancel_all();
            for request_id in &pending_plan_ids {
                let _ =
                    self.runtime
                        .event_sender()
                        .send(AgentStreamEvent::PlanApprovalResolved(AskResolvedEventData {
                            request_id: request_id.clone(),
                            decision: aionui_session::ResolutionDecision::Unknown,
                        }));
            }
            info!(
                conversation_id = %self.runtime.conversation_id(),
                pending_plan_approvals = pending_plan_ids.len(),
                "Aionrs pending plan approvals cancelled by stop"
            );
        } else {
            self.plan_approval_manager.cancel_all();
        }

        if !pending_elicitation_ids.is_empty() {
            self.elicitation_manager.cancel_all();
            for request_id in &pending_elicitation_ids {
                let _ = self
                    .runtime
                    .event_sender()
                    .send(AgentStreamEvent::ElicitationResolved(AskResolvedEventData {
                        request_id: request_id.clone(),
                        decision: aionui_session::ResolutionDecision::Unknown,
                    }));
            }
            info!(
                conversation_id = %self.runtime.conversation_id(),
                pending_elicitations = pending_elicitation_ids.len(),
                "Aionrs pending elicitations cancelled by stop"
            );
        } else {
            self.elicitation_manager.cancel_all();
        }

        if was_running {
            self.cancel_notify.notify_waiters();
        }

        // REQ-049: signal every running background sub-agent to close. The
        // driver tasks observe the command and exit on their own; kill_and_wait
        // additionally awaits their join.
        self.subagent_manager.close_all();

        info!(
            conversation_id = %self.runtime.conversation_id(),
            ?reason,
            was_running,
            consult_preempted,
            operation,
            "Aionrs stop signal requested"
        );

        was_running
    }

    fn dump_aionrs_final_input(&self, data: &SendMessageData) {
        let Some(context) = self.final_input_dump.as_ref() else {
            return;
        };

        let value = build_aionrs_final_input_dump_value(
            self.runtime.conversation_id(),
            self.runtime.workspace(),
            context,
            data,
        );
        let input = value.get("input").cloned().unwrap_or(Value::Null);
        let resolved_context = value.get("resolved_context").cloned().unwrap_or(Value::Null);

        match dump_agent_final_input(
            &context.dump_dir,
            AgentFinalInputDump {
                kind: "aionrs-final-input",
                backend: "aionrs",
                conversation_id: self.runtime.conversation_id(),
                session_id: None,
                msg_id: Some(data.msg_id.as_str()),
                turn_id: data.turn_id.as_deref(),
                input,
                resolved_context,
            },
        ) {
            Ok(path) => {
                debug!(
                    conversation_id = %self.runtime.conversation_id(),
                    msg_id = %data.msg_id,
                    path = %path.display(),
                    "DEV agent final input dump written"
                );
            }
            Err(error) => {
                warn!(
                    conversation_id = %self.runtime.conversation_id(),
                    msg_id = %data.msg_id,
                    error = %error,
                    "DEV agent final input dump failed"
                );
            }
        }
    }
}

#[async_trait::async_trait]
impl IAgentTask for AionrsAgentManager {
    fn agent_type(&self) -> AgentType {
        AgentType::Aionrs
    }

    fn conversation_id(&self) -> &str {
        self.runtime.conversation_id()
    }

    fn workspace(&self) -> &str {
        self.runtime.workspace()
    }

    fn status(&self) -> Option<ConversationStatus> {
        self.runtime.status()
    }

    fn last_activity_at(&self) -> TimestampMs {
        self.runtime.last_activity_at()
    }

    fn live_background_tasks(&self) -> usize {
        let now = now_ms();
        self.background_tasks
            .live_count_within_ttl(now, LIVE_BACKGROUND_TASK_IDLE_TTL_MS)
            + self
                .subagent_bridge
                .live_count_within_ttl(now, LIVE_BACKGROUND_TASK_IDLE_TTL_MS)
    }

    fn internal_busy(&self) -> bool {
        self.consult_state.consult_in_flight.load(Ordering::SeqCst)
            || self.consult_state.compact_in_flight.load(Ordering::SeqCst)
    }

    fn subscribe(&self) -> broadcast::Receiver<AgentStreamEvent> {
        self.runtime.subscribe()
    }

    async fn send_message(&self, data: SendMessageData) -> Result<(), AgentSendError> {
        let started_at = now_ms();
        // BUG-037 Phase 2: count this user send until we own the engine lock,
        // bump the user-turn epoch, and preempt an in-flight consultation so a
        // user message always wins.
        let mut send_guard = PendingUserSendGuard::enter(Arc::clone(&self.consult_state));
        let my_user_seq = self.consult_state.user_turn_seq.fetch_add(1, Ordering::SeqCst) + 1;
        if self.consult_state.preempt_consult() {
            info!(
                conversation_id = %self.runtime.conversation_id(),
                user_turn_seq = my_user_seq,
                "compact consult: preempted by an incoming user message"
            );
        }
        info!(
            conversation_id = %self.runtime.conversation_id(),
            msg_id = %data.msg_id,
            turn_id = data.turn_id.as_deref().unwrap_or("none"),
            "Aionrs send_message started"
        );
        self.runtime.bump_activity();
        self.runtime.reset_for_new_turn(ConversationStatus::Running);
        self.dump_aionrs_final_input(&data);

        // Keep attachment paths in the provider-independent history. When the
        // model supports vision, image attachments are also inlined as image
        // content blocks; otherwise aionrs's ViewImage tool loads them on demand.
        let media_caps = prompt_media_caps_for_image_input(self.image_input_capability);
        debug!(
            attachment_count = data.files.len(),
            inlines_images = media_caps.image,
            "Building structured Aionrs content blocks"
        );
        let content_blocks = build_content_blocks(&data.content, &data.files, media_caps).await;
        let inlined_images = content_blocks
            .iter()
            .filter(|block| matches!(block, ContentBlock::Image { .. }))
            .count();
        if inlined_images > 0 {
            info!(
                conversation_id = %self.runtime.conversation_id(),
                msg_id = %data.msg_id,
                inlined_images,
                attachment_count = data.files.len(),
                "Aionrs prompt carries inline image content blocks"
            );
        }
        debug!(
            block_count = content_blocks.len(),
            "Built structured Aionrs content blocks"
        );

        // One anchor for both history stores: the conversation-layer turn id
        // is stamped onto this turn's DB message rows (BackendTurnBound →
        // stream persistence, mirroring the codex reader) AND onto the
        // engine's session messages, so an at-turn fork can cut both at the
        // same point.
        let turn_anchor = data
            .turn_id
            .clone()
            .unwrap_or_else(|| format!("turn_{}", generate_short_id()));
        let _ = self
            .runtime
            .event_sender()
            .send(AgentStreamEvent::BackendTurnBound(turn_anchor.clone()));

        let mut engine = self.engine.lock().await;
        // We own the engine turn now; `pending_user_sends` now counts only
        // queued/concurrent user sends behind this one (terminal `user_queued`).
        send_guard.mark_acquired();
        // REQ-050: `session_start` hooks fire once per manager on the first
        // turn (never in `AgentBootstrap::build`, so the provider-health probe
        // never triggers user hooks).
        if !self.session_start_done.swap(true, Ordering::AcqRel) {
            engine.run_session_start_hooks(self.session_start_source).await;
        }
        engine.set_next_turn_id(Some(turn_anchor));
        engine.set_next_turn_origin(turn_origin_for(data.origin));

        let result = tokio::select! {
            res = engine.run_with_blocks(content_blocks, &data.msg_id) => Some(res),
            _ = self.cancel_notify.notified() => {
                info!(
                    conversation_id = %self.runtime.conversation_id(),
                    "Aionrs engine.run() cancelled by stop signal"
                );
                engine.abort_current_turn("Tool execution canceled by user");
                // P5-1470 C-3: when the cancel branch wins the select before
                // `run_with_blocks` is ever polled, the pending origin set by
                // this turn has not been taken yet. Reset it to the default
                // `User` (still under the engine lock) so a canceled team turn
                // cannot leak `System` into an unexpected later run.
                engine.set_next_turn_origin(TurnOrigin::User);
                None
            }
        };

        let elapsed_ms = now_ms() - started_at;
        self.runtime.bump_activity();

        let mut consult_schedule: Option<(u64, u64, u8)> = None;
        let send_result = match result {
            Some(Ok(result)) => {
                // BUG-052: report the engine's *current context occupancy*, not
                // `AgentResult.usage` (which is the session-cumulative total and
                // never drops after a compaction). `context_status()` is the
                // engine's own estimate, refreshed by `/compact`; its window
                // also gives the indicator a percentage.
                let status = engine.context_status();
                latch_terminal_context_usage(
                    &self.usage_latch,
                    self.runtime.conversation_id(),
                    status.context_usage,
                    status.context_window,
                    status.source,
                );
                // BUG-037: emit BEFORE Finish so the usage indicator sees it on
                // this turn. The frame is still emitted when this turn reported
                // zero provider tokens (the compact command), as long as an
                // occupancy estimate exists.
                // BUG-037 Phase 2: after this terminal usage reading the M1
                // decision below runs (force / engine-threshold skip /
                // invisible consultation).
                if let Some(frame) = crate::capability::backend_output_sink::usage_delta_frame(
                    status.context_usage,
                    Some(status.context_window),
                    result.usage.input_tokens,
                    result.usage.output_tokens,
                    result.usage.cache_creation_tokens,
                    result.usage.cache_read_tokens,
                ) {
                    self.runtime.emit(frame);
                }
                let is_fallback = result.finalization_fallback.is_some();
                info!(
                    conversation_id = %self.runtime.conversation_id(),
                    elapsed_ms,
                    context_usage = status.context_usage,
                    context_window = status.context_window,
                    input_tokens = result.usage.input_tokens,
                    output_tokens = result.usage.output_tokens,
                    // Upstream #4314 / BUG-069: the engine returns its final text
                    // here, but AionCore never emits it as a Text frame (the UI
                    // only ever sees streamed deltas). Comparing these bytes with
                    // the relay's `turn_terminal.text_len` shows whether text was
                    // produced but never streamed.
                    text_bytes = result.text.len(),
                    stop_reason = ?result.stop_reason,
                    turns = result.turns,
                    // BUG-069 H1: a synthetic finalization fallback is not a model
                    // answer. Only a non-fallback result may seed reconciliation.
                    is_fallback,
                    finalization_fallback = ?result.finalization_fallback,
                    "Aionrs engine.run() completed, emitting Finish"
                );
                // BUG-037 Phase 2 (M1): force >=75% first (independent of
                // consult.enabled), then skip consultation at/above the engine
                // autocompact trigger, otherwise soft-consult at >=60%.
                let percent = usage_percent(status.context_usage, status.context_window);
                if self.usage_latch.should_force() {
                    let _ = run_internal_compact(
                        InternalCompactContext {
                            engine: &mut engine,
                            msg_id: &data.msg_id,
                            usage_latch: &self.usage_latch,
                            consult_state: &self.consult_state,
                            runtime: &self.runtime,
                            conversation_id: self.runtime.conversation_id(),
                        },
                        "force_threshold",
                        percent,
                        false,
                    )
                    .await;
                } else if status.context_usage >= self.consult_state.engine_autocompact_threshold {
                    info!(
                        conversation_id = %self.runtime.conversation_id(),
                        percent = ?percent,
                        context_usage = status.context_usage,
                        engine_threshold = self.consult_state.engine_autocompact_threshold,
                        "compact consult: skipped: engine autocompact threshold reached"
                    );
                } else {
                    let last_asked_percent = self.consult_state.last_consult_percent();
                    let pending_user_sends = self.consult_state.pending_user_sends.load(Ordering::SeqCst);
                    let user_queued = pending_user_sends > 0;
                    let busy = self.consult_state.consult_in_flight.load(Ordering::SeqCst)
                        || self.consult_state.compact_in_flight.load(Ordering::SeqCst);
                    if let Some(reason) =
                        self.consult_state
                            .consult
                            .consult_skip_reason(percent, last_asked_percent, user_queued, busy)
                    {
                        info!(
                            conversation_id = %self.runtime.conversation_id(),
                            percent = ?percent,
                            last_asked_percent = ?last_asked_percent,
                            pending_user_sends,
                            busy,
                            reason,
                            "compact consult: skipped"
                        );
                    } else if let Some(percent) = percent {
                        self.consult_state.consult_preempted.store(false, Ordering::SeqCst);
                        self.consult_state
                            .consult_cancel
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .take();
                        self.consult_state.consult_in_flight.store(true, Ordering::SeqCst);
                        self.consult_state.last_consult_percent.store(percent, Ordering::SeqCst);
                        let consult_seq = self.consult_state.consult_seq.fetch_add(1, Ordering::SeqCst) + 1;
                        info!(
                            conversation_id = %self.runtime.conversation_id(),
                            percent,
                            last_asked_percent = ?last_asked_percent,
                            consult_seq,
                            "compact consult: scheduling invisible consultation turn"
                        );
                        consult_schedule = Some((my_user_seq, consult_seq, percent));
                    }
                }
                // BUG-069 H1/H2: hand the authoritative answer to the relay just
                // before Finish so dropped text frames (broadcast Lagged) can be
                // reconciled. A finalization fallback is deliberately skipped:
                // the engine already emitted an error tip for it, and treating
                // that synthetic text as the answer is exactly the bug.
                if let Some(candidate) = final_text_candidate_for(&result) {
                    debug!(
                        conversation_id = %self.runtime.conversation_id(),
                        bytes = candidate.text.len(),
                        "Emitting authoritative final text candidate"
                    );
                    self.runtime.emit(AgentStreamEvent::FinalTextCandidate(candidate));
                } else if is_fallback {
                    info!(
                        conversation_id = %self.runtime.conversation_id(),
                        finalization_fallback = ?result.finalization_fallback,
                        "Finalization fallback text is not emitted as an answer"
                    );
                }
                self.runtime.emit_finish(None);
                Ok(())
            }
            Some(Err(e)) => {
                let summary = aionrs_runtime_error_summary(&e);
                error!(
                    conversation_id = %self.runtime.conversation_id(),
                    elapsed_ms,
                    error = %ErrorChain(&e),
                    "Aionrs engine.run() failed, emitting Error"
                );
                error!(
                    target: "aionui_feedback_diagnostics",
                    diagnostic_event = "feedback.runtime.aionrs_error",
                    conversation_id = %self.runtime.conversation_id(),
                    msg_id = %data.msg_id,
                    turn_id = data.turn_id.as_deref().unwrap_or("none"),
                    elapsed_ms,
                    error_kind = summary.kind,
                    provider_error_class = summary.provider_error_class,
                    http_status = summary.http_status,
                    failure_count = summary.failure_count,
                    failure_limit = summary.failure_limit,
                    "feedback.runtime.aionrs_error"
                );
                let send_error = aionrs_engine_error_to_send_error(&e);
                self.settle_background_tasks(CardStatus::Errored);
                self.runtime.emit_error_data(send_error.stream_error().clone());
                Err(send_error)
            }
            None => {
                self.settle_background_tasks(CardStatus::Cancelled);
                self.runtime.emit_finish(None);
                Ok(())
            }
        };
        drop(engine);
        if let Some((user_seq, consult_seq, percent)) = consult_schedule {
            self.spawn_consult_worker(user_seq, consult_seq, percent);
        }
        self.turn_finished_notify.notify_waiters();
        send_result
    }

    async fn cancel(&self) -> Result<(), AgentError> {
        self.settle_background_tasks(CardStatus::Cancelled);
        self.request_stop(None, "cancel");
        self.spawn_stop_hooks();
        Ok(())
    }

    fn kill(&self, reason: Option<AgentKillReason>) -> Result<(), AgentError> {
        self.settle_background_tasks(CardStatus::Cancelled);
        self.request_stop(reason, "kill");
        self.spawn_stop_hooks();
        // REQ-052 Phase B: sync kill (idle eviction / conversation delete)
        // spawns the graceful MCP shutdown; the guard keeps it idempotent.
        self.spawn_shutdown_mcp_managers();
        Ok(())
    }
}

impl AionrsAgentManager {
    /// BUG-037 Phase 2: spawn the invisible consultation worker after a
    /// successful terminal. The worker holds its own `CancelFlag`, re-checks
    /// preemption/staleness under the engine lock, runs one tool-less ephemeral
    /// provider turn, and on `[COMPACT_NOW]` runs `/compact` in the same lock
    /// interval. Never writes DB rows, never broadcasts `message.stream`
    /// frames, and never changes the conversation status.
    fn spawn_consult_worker(&self, captured_user_seq: u64, consult_seq: u64, _percent: u8) {
        let engine = Arc::clone(&self.engine);
        let runtime = self.runtime.clone();
        let latch = Arc::clone(&self.usage_latch);
        let state = Arc::clone(&self.consult_state);
        let conversation_id = self.runtime.conversation_id().to_owned();
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            warn!(
                conversation_id,
                consult_seq, "No tokio runtime available; aionrs consult skipped"
            );
            state.settle_consult();
            return;
        };
        handle.spawn(async move {
            runtime.bump_activity();
            let cancel = Arc::new(CancelFlag::new());
            *state
                .consult_cancel
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Arc::clone(&cancel));
            let mut engine_guard = engine.lock().await;
            // Re-check under the lock: a user message may have arrived, the
            // turn may have moved on, or another user send may be queued.
            if state.pending_user_sends.load(Ordering::SeqCst) > 0
                || state.consult_preempted.load(Ordering::SeqCst)
                || state.user_turn_seq.load(Ordering::SeqCst) != captured_user_seq
            {
                info!(
                    conversation_id = %conversation_id,
                    consult_seq,
                    result = "pending_user_message_or_stale",
                    "compact consult: aborted before dispatch"
                );
                state.settle_consult();
                return;
            }
            let status = engine_guard.context_status();
            let fresh_percent = usage_percent(status.context_usage, status.context_window);
            if status.context_usage >= state.engine_autocompact_threshold {
                info!(
                    conversation_id = %conversation_id,
                    consult_seq,
                    percent = ?fresh_percent,
                    engine_threshold = state.engine_autocompact_threshold,
                    result = "engine_threshold",
                    "compact consult: aborted before dispatch"
                );
                state.settle_consult();
                return;
            }
            let Some(fresh_percent) = fresh_percent.filter(|p| *p >= state.consult.start_percent) else {
                info!(
                    conversation_id = %conversation_id,
                    consult_seq,
                    percent = ?fresh_percent,
                    result = "stale_below_threshold",
                    "compact consult: aborted before dispatch"
                );
                state.settle_consult();
                return;
            };
            info!(
                conversation_id = %conversation_id,
                consult_seq,
                percent = fresh_percent,
                timeout_secs = state.consult.timeout_secs,
                "compact consult: invisible turn dispatched"
            );
            let prompt = consult_prompt(Some(fresh_percent), false);
            let started = Instant::now();
            let mut timed_out = false;
            let result = tokio::select! {
                res = engine_guard.run_ephemeral_prompt_with_cancel(&prompt, cancel.as_ref()) => res,
                _ = tokio::time::sleep(Duration::from_secs(state.consult.timeout_secs)) => {
                    timed_out = true;
                    cancel.cancel();
                    Err(AionrsAgentError::Interrupted)
                }
            };
            let elapsed_ms = started.elapsed().as_millis() as u64;
            let preempted = || {
                state.consult_preempted.load(Ordering::SeqCst)
                    || state.user_turn_seq.load(Ordering::SeqCst) != captured_user_seq
            };
            if preempted() {
                info!(
                    conversation_id = %conversation_id,
                    consult_seq,
                    elapsed_ms,
                    result = "preempted",
                    "compact consult: preempted by a user message"
                );
                state.settle_consult();
                return;
            }
            match result {
                Ok(reply) if reply.is_error => {
                    info!(
                        conversation_id = %conversation_id,
                        consult_seq,
                        reply_len = reply.text.len(),
                        is_error = true,
                        elapsed_ms,
                        result = "no_answer",
                        "compact consult: evaluation returned an error reply; treating as NO_COMPACT"
                    );
                    state.settle_consult();
                    return;
                }
                Ok(reply) => {
                    if !answers_compact_now(&reply.text) {
                        let declined = answers_no_compact(&reply.text);
                        info!(
                            conversation_id = %conversation_id,
                            consult_seq,
                            reply_len = reply.text.len(),
                            elapsed_ms,
                            result = if declined { "model_declined" } else { "no_answer" },
                            "compact consult: not approved; treating as NO_COMPACT"
                        );
                        state.settle_consult();
                        return;
                    }
                    info!(
                        conversation_id = %conversation_id,
                        consult_seq,
                        reply_len = reply.text.len(),
                        percent = fresh_percent,
                        elapsed_ms,
                        "compact consult: model approved compaction"
                    );
                    if preempted() {
                        info!(
                            conversation_id = %conversation_id,
                            consult_seq,
                            result = "preempted",
                            "compact consult: preempted by a user message"
                        );
                        state.settle_consult();
                        return;
                    }
                    let msg_id = format!("consult-compact-{consult_seq}");
                    let outcome = run_internal_compact(
                        InternalCompactContext {
                            engine: &mut engine_guard,
                            msg_id: &msg_id,
                            usage_latch: &latch,
                            consult_state: &state,
                            runtime: &runtime,
                            conversation_id: &conversation_id,
                        },
                        "model_marker",
                        Some(fresh_percent),
                        true,
                    )
                    .await;
                    info!(
                        conversation_id = %conversation_id,
                        consult_seq,
                        ?outcome,
                        elapsed_ms,
                        "compact consult: worker finished"
                    );
                }
                Err(_) if timed_out => {
                    warn!(
                        conversation_id = %conversation_id,
                        consult_seq,
                        elapsed_ms,
                        timeout_secs = state.consult.timeout_secs,
                        result = "timeout",
                        "compact consult: evaluation timed out"
                    );
                }
                Err(error) => {
                    info!(
                        conversation_id = %conversation_id,
                        consult_seq,
                        elapsed_ms,
                        result = "dispatch_failed",
                        error = %error,
                        "compact consult: dispatch failed"
                    );
                }
            }
            state.settle_consult();
        });
    }

    /// REQ-052 Phase B: close every MCP transport in the background (sync kill
    /// cannot await). The shared guard makes this run at most once across
    /// kill/kill_and_wait/Drop.
    fn spawn_shutdown_mcp_managers(&self) {
        if self.mcp_shutdown_done.swap(true, Ordering::AcqRel) {
            return;
        }
        let conversation_id = self.runtime.conversation_id().to_owned();
        let managers = self.mcp_managers.clone();
        if managers.is_empty() {
            debug!(conversation_id, "No aionrs MCP managers to shut down");
            return;
        }
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                info!(
                    conversation_id,
                    mcp_managers = managers.len(),
                    "Shutting down aionrs MCP managers (background)"
                );
                handle.spawn(async move {
                    for manager in managers {
                        manager.shutdown().await;
                    }
                });
            }
            Err(_) => warn!(
                conversation_id,
                "No tokio runtime available; aionrs MCP shutdown skipped (transports still close on drop)"
            ),
        }
    }

    pub fn kill_and_wait(&self, reason: Option<AgentKillReason>) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        self.settle_background_tasks(CardStatus::Cancelled);
        let was_running = self.request_stop(reason, "kill");
        let turn_finished_notify = Arc::clone(&self.turn_finished_notify);
        let runtime = self.runtime.clone();
        let conversation_id = self.runtime.conversation_id().to_owned();
        let subagent_manager = Arc::clone(&self.subagent_manager);
        let consult_state = Arc::clone(&self.consult_state);
        let engine = Arc::clone(&self.engine);
        let stop_hooks_done = Arc::clone(&self.stop_hooks_done);
        let mcp_managers = self.mcp_managers.clone();
        let mcp_shutdown_done = Arc::clone(&self.mcp_shutdown_done);

        Box::pin(async move {
            if was_running
                && timeout(Duration::from_secs(5), async {
                    while runtime.status() == Some(ConversationStatus::Running) {
                        turn_finished_notify.notified().await;
                    }
                })
                .await
                .is_err()
            {
                warn!(
                    conversation_id,
                    "Timed out waiting for aionrs turn to finish after kill"
                );
            }
            // BUG-037 Phase 2: a consultation worker holds the engine lock
            // without a running user turn; wait for it to settle after the
            // preempt signal (polling avoids Notify missed-wakeup races).
            let consult_wait_started = Instant::now();
            while consult_state.consult_in_flight.load(Ordering::SeqCst) {
                if consult_wait_started.elapsed() >= Duration::from_secs(5) {
                    warn!(
                        conversation_id,
                        "Timed out waiting for aionrs consult worker to settle after kill"
                    );
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            // REQ-049: wait for background sub-agent driver tasks to exit so a
            // killed session leaves no orphan tasks behind.
            subagent_manager.close_all_and_wait().await;
            // REQ-050: run `stop` hooks once, awaited here (kill_and_wait can
            // await; cancel/kill use the best-effort background path).
            if !stop_hooks_done.swap(true, Ordering::AcqRel) {
                let engine = engine.lock().await;
                engine.run_stop_hooks().await;
                info!(conversation_id = %conversation_id, "Aionrs stop hooks completed");
            }
            // REQ-052 Phase B: graceful MCP shutdown after the turn stopped and
            // stop hooks finished; idempotent via the shared guard.
            if !mcp_shutdown_done.swap(true, Ordering::AcqRel) {
                if mcp_managers.is_empty() {
                    debug!(conversation_id, "No aionrs MCP managers to shut down");
                } else {
                    info!(
                        conversation_id,
                        mcp_managers = mcp_managers.len(),
                        "Shutting down aionrs MCP managers"
                    );
                    for manager in mcp_managers {
                        manager.shutdown().await;
                    }
                }
            }
        })
    }
}

/// Aionrs-specific operations reached through `AgentInstance::Aionrs(..)`
/// matches in the routes + services.
impl AionrsAgentManager {
    pub fn confirm(
        &self,
        _msg_id: &str,
        call_id: &str,
        data: Value,
        always_allow: bool,
    ) -> Result<Option<Confirmation>, AgentError> {
        // Remove and return the pending confirmation inside one write critical
        // section: only the call that actually removed it owns the
        // `confirmation.remove` broadcast (a concurrent stop/sink removal
        // already emitted its own removal).
        let removed = match self.confirmations.write() {
            Ok(mut confs) => confs
                .iter()
                .position(|c| c.call_id == call_id)
                .map(|index| confs.remove(index)),
            Err(_) => None,
        };

        let value = data.get("value").and_then(|v| v.as_str()).unwrap_or("cancel");

        let is_cancel = value == "cancel";

        debug!(
            conversation_id = %self.runtime.conversation_id(),
            call_id,
            value,
            always_allow,
            "Aionrs confirm"
        );

        let decision = if is_cancel {
            self.approval_manager.resolve(
                call_id,
                ToolApprovalResult::Denied {
                    reason: "User denied the tool request".into(),
                },
            );
            aionui_session::ResolutionDecision::Deny
        } else {
            let scope = if always_allow {
                ApprovalScope::Always
            } else {
                ApprovalScope::Once
            };
            self.approval_manager.approve(call_id, scope);
            aionui_session::ResolutionDecision::Allow
        };
        // REQ-037 stage 2: aionrs has no SessionEvent resolution producer; emit
        // the explicit decision directly on the runtime event stream (internal
        // frame consumed by StreamRelay → tracker.resolve_permission). The
        // tracker permission block id is `perm:{call_id}` (aligned in
        // turn_activity.rs with the Confirmation call_id used here).
        let _ = self.runtime.event_sender().send(AgentStreamEvent::PermissionResolved(
            crate::protocol::events::PermissionResolvedEventData {
                request_id: call_id.to_owned(),
                decision,
            },
        ));
        Ok(removed)
    }

    pub fn get_confirmations(&self) -> Vec<Confirmation> {
        self.confirmations.read().map(|c| c.clone()).unwrap_or_default()
    }

    /// Whether the applied tool policy advertises `AskUserQuestion`
    /// (false for IM channel sessions).
    pub fn ask_tool_enabled(&self) -> bool {
        self.ask_tool_enabled
    }

    /// REQ-045: deliver a structured question answer/decline to the pending
    /// `AskUserQuestion` wait in the embedded aionrs engine.
    ///
    /// `answers: None` = user dismissed the card (wire `AskResolved{Deny}`).
    /// Removes the recovery confirmation and emits `AskResolved` so the
    /// turn-activity permission block closes.
    pub fn answer_ask(
        &self,
        request_id: &str,
        answers: Option<Vec<aionui_api_types::AskQuestionAnswer>>,
    ) -> Result<(), AgentError> {
        let declined = answers.is_none();
        let mapped = answers.map(|list| {
            list.into_iter()
                .map(|answer| QuestionAnswer {
                    question: answer.question,
                    labels: answer.labels,
                })
                .collect::<Vec<_>>()
        });

        if !self.ask_manager.answer(request_id, mapped) {
            return Err(AgentError::bad_request(format!(
                "no pending ask for request_id '{request_id}'"
            )));
        }

        if let Ok(mut confs) = self.confirmations.write() {
            confs.retain(|c| c.call_id != request_id);
        }

        let decision = if declined {
            aionui_session::ResolutionDecision::Deny
        } else {
            aionui_session::ResolutionDecision::Allow
        };
        let _ = self
            .runtime
            .event_sender()
            .send(AgentStreamEvent::AskResolved(AskResolvedEventData {
                request_id: request_id.to_owned(),
                decision,
            }));

        info!(
            conversation_id = %self.runtime.conversation_id(),
            request_id,
            declined,
            "Aionrs ask answer delivered"
        );
        Ok(())
    }

    /// REQ-048: deliver an approve/reject decision to the pending
    /// `ExitPlanMode` wait in the embedded aionrs engine.
    ///
    /// Removes the recovery confirmation and emits `PlanApprovalResolved` so
    /// the turn-activity permission block closes.
    pub fn answer_plan_approval(
        &self,
        request_id: &str,
        approved: bool,
        feedback: Option<String>,
    ) -> Result<(), AgentError> {
        let decision = if approved {
            PlanDecision::Approved
        } else {
            PlanDecision::Rejected { feedback }
        };
        if !self.plan_approval_manager.decide(request_id, decision) {
            return Err(AgentError::bad_request(format!(
                "no pending plan approval for request_id '{request_id}'"
            )));
        }

        if let Ok(mut confs) = self.confirmations.write() {
            confs.retain(|c| c.call_id != request_id);
        }

        let resolution = if approved {
            aionui_session::ResolutionDecision::Allow
        } else {
            aionui_session::ResolutionDecision::Deny
        };
        if self
            .runtime
            .event_sender()
            .send(AgentStreamEvent::PlanApprovalResolved(AskResolvedEventData {
                request_id: request_id.to_owned(),
                decision: resolution,
            }))
            .is_err()
        {
            debug!(
                conversation_id = %self.runtime.conversation_id(),
                request_id,
                "Aionrs plan approval resolved with no stream receivers"
            );
        }

        info!(
            conversation_id = %self.runtime.conversation_id(),
            request_id,
            approved,
            "Aionrs plan approval delivered"
        );
        Ok(())
    }

    /// REQ-052 Phase B: deliver an accept/decline/cancel answer to the pending
    /// MCP elicitation wait in the embedded aionrs engine.
    ///
    /// Unknown or already-answered ids map to `AgentError::NotFound` (the
    /// route surfaces 404 — the frontend's expired state). Removes the
    /// recovery confirmation and emits `ElicitationResolved` so the
    /// turn-activity permission block closes. Logs never include the message
    /// or the submitted content body.
    pub fn answer_elicitation(
        &self,
        request_id: &str,
        action: aionui_api_types::ElicitationAction,
        content: Option<Value>,
    ) -> Result<(), AgentError> {
        let protocol_action = match action {
            aionui_api_types::ElicitationAction::Accept => ProtocolElicitationAction::Accept,
            aionui_api_types::ElicitationAction::Decline => ProtocolElicitationAction::Decline,
            aionui_api_types::ElicitationAction::Cancel => ProtocolElicitationAction::Cancel,
        };
        // decline/cancel ignore any content (same as aionrs from_action).
        let content = match protocol_action {
            ProtocolElicitationAction::Accept => content,
            _ => None,
        };
        let content_bytes = content
            .as_ref()
            .map(|value| serde_json::to_string(value).map(|raw| raw.len()).unwrap_or(0))
            .unwrap_or(0);
        let outcome = ElicitationOutcome::from_action(protocol_action, content);
        if !self.elicitation_manager.answer(request_id, outcome) {
            return Err(AgentError::not_found(format!(
                "no pending elicitation for request_id '{request_id}'"
            )));
        }

        if let Ok(mut confs) = self.confirmations.write() {
            confs.retain(|c| c.call_id != request_id);
        }

        let decision = if protocol_action == ProtocolElicitationAction::Accept {
            aionui_session::ResolutionDecision::Allow
        } else {
            aionui_session::ResolutionDecision::Deny
        };
        if self
            .runtime
            .event_sender()
            .send(AgentStreamEvent::ElicitationResolved(AskResolvedEventData {
                request_id: request_id.to_owned(),
                decision,
            }))
            .is_err()
        {
            debug!(
                conversation_id = %self.runtime.conversation_id(),
                request_id,
                "Aionrs elicitation resolved with no stream receivers"
            );
        }

        info!(
            conversation_id = %self.runtime.conversation_id(),
            request_id,
            action = ?protocol_action,
            content_bytes,
            "Aionrs elicitation answer delivered"
        );
        Ok(())
    }

    pub fn check_approval(&self, action: &str, _command_type: Option<&str>) -> bool {
        // REQ-052 Phase B: aionrs force-prompts CUA tools under every mode
        // (YOLO/AutoEdit included), so this endpoint must never report a CUA
        // tool as auto-approved.
        if aionui_common::constants::is_cua_tool_name(action) {
            return false;
        }
        self.approval_manager.is_auto_approved(action)
    }

    pub async fn mode(&self) -> Result<AgentModeResponse, AgentError> {
        Ok(AgentModeResponse {
            mode: self.approval_manager.current_mode(),
            initialized: true,
        })
    }

    pub async fn set_mode(&self, mode: &str) -> Result<(), AgentError> {
        let prev = self.approval_manager.current_mode();
        self.approval_manager.set_mode(parse_session_mode(mode));
        info!(
            conversation_id = %self.runtime.conversation_id(),
            from = prev,
            to = mode,
            "Aionrs session mode switched"
        );
        Ok(())
    }

    pub async fn config_options(&self) -> Result<GetConfigOptionsResponse, AgentError> {
        Ok(GetConfigOptionsResponse {
            config_options: vec![aionrs_mode_config_option(self.approval_manager.current_mode())],
        })
    }

    pub async fn set_config_option(&self, option_id: &str, value: &str) -> Result<SetConfigOptionResponse, AgentError> {
        let option_id = option_id.trim();
        let value = value.trim();

        if option_id != AIONRS_MODE_OPTION_ID {
            return Err(AgentError::bad_request(format!(
                "Config option '{option_id}' is not available"
            )));
        }
        if !is_aionrs_session_mode(value) {
            return Err(AgentError::bad_request(format!(
                "Value '{value}' is not selectable for config option '{option_id}'"
            )));
        }

        self.set_mode(value).await?;
        Ok(SetConfigOptionResponse {
            confirmation: ConfigOptionConfirmation::Observed,
            config_options: Some(self.config_options().await?.config_options),
        })
    }

    pub async fn get_slash_commands(&self) -> Result<Vec<SlashCommandItem>, AgentError> {
        Ok(self.slash_commands.clone())
    }
}

const AIONRS_MODE_OPTION_ID: &str = "mode";

fn is_aionrs_session_mode(s: &str) -> bool {
    matches!(s, "default" | "auto_edit" | "yolo")
}

fn aionrs_mode_config_option(current_value: String) -> AcpConfigOptionDto {
    AcpConfigOptionDto {
        id: AIONRS_MODE_OPTION_ID.to_owned(),
        name: Some("Mode".to_owned()),
        label: None,
        description: None,
        category: Some("mode".to_owned()),
        option_type: "select".to_owned(),
        current_value: Some(current_value),
        options: vec![
            aionrs_mode_select_option("default", "Default"),
            aionrs_mode_select_option("auto_edit", "Auto Edit"),
            aionrs_mode_select_option("yolo", "YOLO"),
        ],
    }
}

fn aionrs_mode_select_option(value: &str, name: &str) -> AcpConfigSelectOptionDto {
    AcpConfigSelectOptionDto {
        value: value.to_owned(),
        name: Some(name.to_owned()),
        label: None,
        description: None,
    }
}

fn context_usage_source_label(source: ContextUsageSource) -> &'static str {
    match source {
        ContextUsageSource::ProviderExact => "provider_exact",
        ContextUsageSource::LocalProjected => "local_projected",
    }
}

/// BUG-037 Phase 1: feed one terminal `context_status()` reading into the
/// manager's usage latch and log the outcome (production runs at info).
/// Outcome of an internal `/compact` run (BUG-037 Phase 2), logged only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InternalCompactOutcome {
    Completed,
    AlreadyCompactOrFailed,
    Skipped,
}

/// Run the engine's `/compact` slash command while the caller holds the engine
/// lock (force >=75% path and the consultation worker's approved path).
///
/// On success: refreshes the usage latch from the fresh post-compact
/// `context_status()`, emits an `AcpContextUsage` frame, and (for the worker
/// path) emits a coded `COMPACTION_COMPLETED` tip. Returns whether the history
/// actually changed (compact_count incremented).
struct InternalCompactContext<'a> {
    engine: &'a mut AgentEngine,
    msg_id: &'a str,
    usage_latch: &'a UsageLatch,
    consult_state: &'a AionrsConsultState,
    runtime: &'a AgentRuntime,
    conversation_id: &'a str,
}

async fn run_internal_compact(
    ctx: InternalCompactContext<'_>,
    reason: &'static str,
    percent: Option<u8>,
    emit_coded_tip: bool,
) -> InternalCompactOutcome {
    let InternalCompactContext {
        engine,
        msg_id,
        usage_latch,
        consult_state,
        runtime,
        conversation_id,
    } = ctx;
    if consult_state.compact_in_flight.swap(true, Ordering::SeqCst) {
        info!(
            conversation_id,
            reason, "compact: skipped because another compaction is in flight"
        );
        return InternalCompactOutcome::Skipped;
    }
    let pre = engine.context_status();
    let pre_percent = usage_percent(pre.context_usage, pre.context_window);
    usage_latch.mark_compact_pending(pre_percent, now_ms());
    let started = Instant::now();
    info!(
        conversation_id,
        reason,
        percent = ?percent.or(pre_percent),
        pre_context_usage = pre.context_usage,
        "compact: /compact dispatched after terminal"
    );
    // P5-1470 C-3: /compact is a host-injected turn, never a team/system wake;
    // pin the origin explicitly instead of inheriting any pending value.
    engine.set_next_turn_origin(TurnOrigin::User);
    let run_result = engine.run("/compact", msg_id).await;
    let post = engine.context_status();
    let elapsed_ms = started.elapsed().as_millis() as u64;
    let outcome = if let Err(error) = run_result {
        warn!(
            conversation_id,
            reason,
            error = %error,
            elapsed_ms,
            "compact: internal /compact failed"
        );
        usage_latch.settle_compact_effect();
        usage_latch.record_compact_retry();
        InternalCompactOutcome::AlreadyCompactOrFailed
    } else if post.compact_count > pre.compact_count {
        let update = usage_latch.record_usage(post.context_usage, post.context_window);
        if update.percent.is_some_and(|p| p >= COMPACT_FORCE_PERCENT) {
            usage_latch.mark_compacted();
        }
        usage_latch.settle_compact_effect();
        if let Some(frame) = usage_delta_frame(post.context_usage, Some(post.context_window), 0, 0, 0, 0) {
            runtime.emit(frame);
        }
        if emit_coded_tip {
            runtime.emit(AgentStreamEvent::Tips(TipsEventData {
                content: format!(
                    "Context compacted: {} → {} tokens",
                    pre.context_usage, post.context_usage
                ),
                tip_type: TipType::Success,
                code: Some(CODE_COMPACTION_COMPLETED.to_owned()),
                params: None,
                supersedes_key: None,
            }));
        }
        info!(
            conversation_id,
            reason,
            pre_percent = ?pre_percent,
            post_percent = ?update.percent,
            compact_count = post.compact_count,
            elapsed_ms,
            "compact: compaction completed"
        );
        InternalCompactOutcome::Completed
    } else {
        usage_latch.settle_compact_effect();
        info!(
            conversation_id,
            reason,
            compact_count = post.compact_count,
            elapsed_ms,
            "compact: /compact left history unchanged (already compact or failed)"
        );
        InternalCompactOutcome::AlreadyCompactOrFailed
    };
    consult_state.compact_in_flight.store(false, Ordering::SeqCst);
    outcome
}

fn latch_terminal_context_usage(
    latch: &UsageLatch,
    conversation_id: &str,
    context_usage: u64,
    context_window: u64,
    source: ContextUsageSource,
) {
    let update = latch.record_usage(context_usage, context_window);
    info!(
        conversation_id = %conversation_id,
        percent = ?update.percent,
        source = %context_usage_source_label(source),
        context_usage,
        context_window,
        recorded = update.accepted,
        "Aionrs context usage latched"
    );
}

/// BUG-094: copy provider-level custom headers onto the resolved aionrs config.
///
/// An absent or empty map leaves any value from the user's `config.toml`
/// untouched (provider values are applied only when explicitly configured).
pub(crate) fn apply_provider_extra_headers(
    config: &mut aion_config::config::Config,
    extra_headers: Option<&std::collections::BTreeMap<String, String>>,
) {
    if let Some(extra_headers) = extra_headers.filter(|headers| !headers.is_empty()) {
        config.compat.transport.extra_headers = Some(extra_headers.clone());
    }
}

/// BUG-069 H1/H2: Build the authoritative final-text candidate handed to the
/// relay right before Finish. A finalization fallback is synthetic engine text,
/// not a model answer, so it never becomes a candidate; an empty text has
/// nothing to reconcile either.
fn final_text_candidate_for(result: &AgentResult) -> Option<FinalTextCandidateData> {
    if result.finalization_fallback.is_some() || result.text.is_empty() {
        return None;
    }
    Some(FinalTextCandidateData {
        text: result.text.clone(),
    })
}

fn parse_session_mode(s: &str) -> SessionMode {
    match s {
        "auto_edit" => SessionMode::AutoEdit,
        "yolo" => SessionMode::Yolo,
        _ => SessionMode::Default,
    }
}

#[cfg(test)]
#[path = "agent_test.rs"]
mod agent_test;
