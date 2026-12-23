#![warn(clippy::disallowed_types)]

//! AI agent lifecycle, worker task dispatch, and skill management.
pub mod active_lease;
pub(crate) mod agent_runtime;
pub mod agent_task;
pub mod antigravity_hook;
pub mod capability;
pub mod cc_switch;
mod claude_flags;
pub(crate) mod cli_probe;
/// REQ-021 context-compaction policy: thresholds, hint text, marker filter.
pub mod compact_policy;
pub(crate) mod dev_prompt_dump;
pub mod error;
pub mod factory;
pub(crate) mod idle_scanner;
pub mod manager;
/// Neutral MCP resolution for the session-model port (claude/codex). Ported from
/// clean-slate `aionui-agent-context::mcp_resolve` — the SSOT that turns a
/// conversation's configured MCP servers into the SDK-free `SessionMcpServer`
/// shape the `SessionBackend` stack carries in `SessionConfig.init.mcp_servers`.
pub mod mcp_resolve;
pub mod media;
pub(crate) mod persistence;
pub mod protocol;
pub mod registry;
pub mod routes;
pub(crate) mod runtime_status;
pub mod runtime_token;
pub(crate) mod services;
pub mod session_agent;
pub mod session_context;
pub mod shared_kernel;
pub mod skill_delivery_plan;
pub mod task_manager;
pub mod team_context_reset;
pub mod terminal;
pub(crate) mod tool_images;
pub mod types;
mod workflow_progress;

pub use active_lease::{ACTIVE_LEASE_TTL_MS, ActiveLeaseRegistry};
pub use agent_runtime::AgentRuntime;
#[cfg(any(test, feature = "test-support"))]
pub use agent_task::IMockAgent;
pub use agent_task::{AgentInstance, IAgentTask};
pub use aionui_api_types::{AcpBuildExtra, AcpModelInfo, AionrsBuildExtra, SlashCommandItem};
// Backend-static capability table (session layer's single source of truth) —
// re-exported so the conversation layer can read the mid-turn bit for a
// conversation whose agent task is not currently live.
pub use aionui_session::backend_supports_midturn_delivery;
pub use aionui_session::effective_agent_capabilities;
pub use capability::skill_manager::{
    AcpSkillManager, SkillDefinition, SkillIndex, build_skills_index_text, build_system_instructions,
    build_system_instructions_with_skills_index, detect_skill_load_request, prepare_first_message,
    prepare_first_message_with_skills_index,
};
pub use error::AgentError;
pub use factory::{AgentFactoryDeps, build_agent_factory};
pub use idle_scanner::{
    IdleCleanupCoordinator, OrphanReaper, resolve_idle_config_from_env, start_idle_scanner,
    start_idle_scanner_with_coordinator,
};

/// P5-261 (BUG-061): reconcile the legacy agent-process registry against the
/// live task map and the OS. Entries whose conversation no longer has a task
/// are orphans (Stop cannot reach them); they are killed only when the PID's
/// live start time matches the one recorded at spawn. Returns the number of
/// processes killed.
pub fn reap_orphan_agent_processes(
    data_dir: &std::path::Path,
    active_conversations: &std::collections::HashSet<String>,
) -> usize {
    match manager::process_registry::reap_orphan_agent_processes(data_dir, active_conversations) {
        Ok(stats) => {
            if stats.killed > 0 || stats.pruned > 0 {
                tracing::info!(
                    killed = stats.killed,
                    pruned = stats.pruned,
                    kept = stats.kept,
                    "orphan agent process reap completed"
                );
            }
            stats.killed
        }
        Err(error) => {
            tracing::warn!(
                error = %aionui_common::ErrorChain(&error),
                "orphan agent process reap failed"
            );
            0
        }
    }
}
pub use manager::acp::RequiredFullAutoApplication;
pub use persistence::AcpSessionSyncService;
pub use protocol::error::AcpError;
pub use protocol::events::AgentStreamEvent;
pub use protocol::send_error::AgentSendError;
pub use registry::{AgentRegistry, ProbePolicy, UnavailableReason};
pub use routes::{AgentRouterState, RemoteAgentRouterState, agent_routes, remote_agent_routes};
pub use runtime_token::{
    RuntimeTokenClaims, RuntimeTokenError, RuntimeTokenIssue, RuntimeTokenScope, RuntimeTokenService,
    TEAM_RUNTIME_TOKEN_SESSION_GENERATION,
};
pub use services::AgentAvailabilityFeedbackPort;
pub use services::AgentService;
pub use services::RemoteAgentService;
pub use session_context::{
    AcpSessionBuildContext, AgentSessionContext, AgentSessionKind, AionrsSessionBuildContext, ConversationContext,
    WorkspaceContext,
};
pub use task_manager::{IWorkerTaskManager, WorkerTaskManagerImpl};
