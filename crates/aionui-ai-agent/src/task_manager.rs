use std::sync::Arc;

use aionui_api_types::{
    CONVERSATION_RUNTIME_READY_EVENT, CONVERSATION_RUNTIME_RESTORING_EVENT, ConversationRuntimeLifecyclePayload,
    WebSocketMessage,
};
use aionui_common::{
    AgentKillReason, AgentType, ConversationStatus, ErrorChain, OnConversationDelete, TimestampMs, now_ms,
};
use aionui_realtime::EventBroadcaster;
use async_trait::async_trait;
use dashmap::{DashMap, DashSet};
use futures_util::future::{BoxFuture, join_all};
use tokio::sync::OnceCell;
use tracing::{debug, info, warn};

use crate::active_lease::ActiveLeaseRegistry;
use crate::agent_task::AgentInstance;
use crate::error::AgentError;
use crate::runtime_token::{RuntimeTokenScope, RuntimeTokenService, TEAM_RUNTIME_TOKEN_SESSION_GENERATION};
use crate::types::{AIONUI_RUNTIME_TOKEN_ENV, BuildTaskOptions, RuntimeCapabilities};

/// Factory function that creates an [`AgentInstance`] from build options.
///
/// Async so the factory can do real I/O (spawn a CLI process, negotiate the
/// ACP initialize handshake, etc.) without needing to `block_on` inside the
/// `IWorkerTaskManager` call site. Returning `BoxFuture` keeps the trait
/// object-safe for DI.
pub type AgentFactory =
    Arc<dyn Fn(BuildTaskOptions) -> BoxFuture<'static, Result<AgentInstance, AgentError>> + Send + Sync>;

/// Result of a build-first assistant-rules rebuild (REQ-025), reported to the
/// composition layer so it can persist "applied"/"failed" and broadcast events.
#[derive(Debug, Clone)]
pub struct AssistantRulesRebuildOutcome {
    pub user_id: String,
    pub conversation_id: String,
    pub revision: u64,
    pub success: bool,
    pub error: Option<String>,
}

/// Callback port for assistant-rules rebuild results (REQ-025).
#[async_trait]
pub trait AssistantRulesRebuildPort: Send + Sync {
    async fn on_rules_rebuild(&self, outcome: AssistantRulesRebuildOutcome);
}

/// Manages the lifecycle of active Agent tasks.
///
/// Each conversation has at most one active task (keyed by conversation ID).
/// The trait is object-safe for dependency injection.
#[async_trait]
pub trait IWorkerTaskManager: Send + Sync {
    /// Get an existing task by conversation ID.
    fn get_task(&self, conversation_id: &str) -> Option<AgentInstance>;

    /// Get an existing task or build a new one if none exists.
    ///
    /// Concurrent callers with the same `conversation_id` block on a shared
    /// [`OnceCell`] so the factory runs at most once per conversation —
    /// avoiding the race where two concurrent HTTP requests (e.g.
    /// `/messages` + `/runtime/ensure`) would each spawn their own CLI process and
    /// ACP connection, with one of them leaking.
    async fn get_or_build_task(
        &self,
        conversation_id: &str,
        options: BuildTaskOptions,
    ) -> Result<AgentInstance, AgentError>;

    /// Kill and remove a task.
    fn kill(&self, conversation_id: &str, reason: Option<AgentKillReason>) -> Result<(), AgentError>;

    /// Kill a task and return a future that resolves when the process has terminated.
    fn kill_and_wait(
        &self,
        conversation_id: &str,
        reason: Option<AgentKillReason>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

    /// Kill, remove, and wait for all active tasks to stop.
    async fn clear(&self);

    /// Number of active tasks (useful for diagnostics).
    fn active_count(&self) -> usize;

    /// Conversation IDs for active tasks, used by callers that need to apply
    /// owner-aware filtering outside the task manager.
    fn active_conversation_ids(&self) -> Vec<String> {
        Vec::new()
    }

    /// Collect tasks eligible for idle cleanup.
    ///
    /// Returns conversation IDs of tasks that:
    /// - are ACP agents
    /// - have `status == None` or `status == Some(Finished)`
    /// - have been idle longer than `idle_threshold_ms`
    /// - are not protected by an active foreground lease
    fn collect_idle(&self, idle_threshold_ms: TimestampMs) -> Vec<String>;
}

#[derive(Clone)]
struct ManagedAgentTask {
    agent: AgentInstance,
    runtime_capabilities: RuntimeCapabilities,
}

/// Per-conversation slot: an [`OnceCell`] that the first concurrent caller
/// initialises by running the factory, and that every subsequent caller
/// awaits. Failed initialisations leave the cell empty so the next caller
/// may retry; the slot itself is only removed on `kill` / `clear`.
type TaskSlot = Arc<OnceCell<ManagedAgentTask>>;

/// Default implementation of [`IWorkerTaskManager`] using a concurrent hash map.
pub struct WorkerTaskManagerImpl {
    tasks: DashMap<String, TaskSlot>,
    factory: AgentFactory,
    active_leases: Arc<ActiveLeaseRegistry>,
    runtime_token_service: Option<Arc<RuntimeTokenService>>,
    /// Conversations that have completed at least one build in THIS process.
    /// A build for an id in this set is an in-process REBUILD (the runtime was
    /// reclaimed — e.g. idle reclamation — and is being recreated); its first
    /// build is not. Deliberately process-local: after a restart the set is
    /// empty, so the first build of every conversation stays silent (that is a
    /// cold start, not a "restoring" transition).
    previously_built: DashSet<String>,
    broadcaster: Option<Arc<dyn EventBroadcaster>>,
    /// REQ-025: notified after a rules-driven rebuild succeeds or fails.
    rules_rebuild_port: Option<Arc<dyn AssistantRulesRebuildPort>>,
}

impl WorkerTaskManagerImpl {
    pub fn new(factory: AgentFactory) -> Self {
        Self::new_with_active_leases(factory, Arc::new(ActiveLeaseRegistry::new()))
    }

    pub fn new_with_active_leases(factory: AgentFactory, active_leases: Arc<ActiveLeaseRegistry>) -> Self {
        Self {
            tasks: DashMap::new(),
            factory,
            active_leases,
            runtime_token_service: None,
            previously_built: DashSet::new(),
            broadcaster: None,
            rules_rebuild_port: None,
        }
    }

    /// REQ-025: attach the port notified after assistant-rules rebuilds.
    pub fn with_rules_rebuild_port(mut self, port: Arc<dyn AssistantRulesRebuildPort>) -> Self {
        self.rules_rebuild_port = Some(port);
        self
    }

    /// REQ-024: attach the event bus used for runtime restoring/ready frames.
    pub fn with_broadcaster(mut self, broadcaster: Arc<dyn EventBroadcaster>) -> Self {
        self.broadcaster = Some(broadcaster);
        self
    }

    pub fn with_runtime_token_service(mut self, runtime_token_service: Arc<RuntimeTokenService>) -> Self {
        self.runtime_token_service = Some(runtime_token_service);
        self
    }

    /// Look up a fully-initialised instance by conversation id.
    fn initialised_instance(&self, conversation_id: &str) -> Option<AgentInstance> {
        self.tasks
            .get(conversation_id)
            .and_then(|slot| slot.get().map(|managed| managed.agent.clone()))
    }

    fn initialised_managed_task(&self, conversation_id: &str) -> Option<ManagedAgentTask> {
        self.tasks.get(conversation_id).and_then(|slot| slot.get().cloned())
    }

    fn invalidate_runtime_tokens(&self, conversation_id: &str) {
        if let Some(service) = &self.runtime_token_service {
            service.invalidate_conversation_id(conversation_id);
        }
    }

    fn refresh_runtime_token_for_new_task(&self, options: &mut BuildTaskOptions) {
        let Some(service) = &self.runtime_token_service else {
            return;
        };
        // Helper scope for every conversation; team scopes only when team-bound.
        let mut scopes = vec![RuntimeTokenScope::ConversationHelper];
        if options.context.team.is_some() {
            scopes.extend([RuntimeTokenScope::TeamContext, RuntimeTokenScope::TeamCall]);
        }
        let issue = service.issue(
            options.context.conversation.user_id.clone(),
            options.context.conversation.conversation_id.clone(),
            TEAM_RUNTIME_TOKEN_SESSION_GENERATION,
            scopes,
        );
        options
            .context
            .runtime_env
            .retain(|(key, _)| key != AIONUI_RUNTIME_TOKEN_ENV);
        options
            .context
            .runtime_env
            .push((AIONUI_RUNTIME_TOKEN_ENV.to_owned(), issue.token));
    }

    /// REQ-025 / REQ-036: build-first replacement for a runtime-config revision
    /// change (assistant rules and/or team skill snapshot).
    ///
    /// The new agent is built with the edited rules/skills while the old
    /// instance keeps serving; only a successful build swaps them. Failure
    /// keeps the old runtime, logs the correlation fields, and (when assistant
    /// rules changed) reports through the port — the turn proceeds on the
    /// previous runtime (no silent skip of the user's turn).
    async fn rebuild_with_assistant_rules(
        &self,
        conversation_id: &str,
        options: BuildTaskOptions,
        existing: ManagedAgentTask,
        rules_revision: Option<u64>,
        skills_revision: Option<u64>,
    ) -> Result<AgentInstance, AgentError> {
        let factory = self.factory.clone();
        let user_id = options.context.conversation.user_id.clone();
        let runtime_capabilities = options.runtime_capabilities.clone();
        let started_at = std::time::Instant::now();
        match factory(options).await {
            Ok(agent) => {
                // Swap: drop the current slot, kill the old instance, install
                // the new one. The conversation layer serializes turns per
                // conversation, so no concurrent turn can observe the gap.
                if let Some((_, slot)) = self.tasks.remove(conversation_id)
                    && let Some(old) = slot.get()
                {
                    let _ = old.agent.kill(Some(AgentKillReason::RuntimeCapabilityChanged));
                }
                let new_agent = agent.clone();
                self.tasks.insert(
                    conversation_id.to_owned(),
                    Arc::new(OnceCell::from(ManagedAgentTask {
                        agent,
                        runtime_capabilities,
                    })),
                );
                info!(
                    conversation_id,
                    rules_revision = ?rules_revision,
                    skills_revision = ?skills_revision,
                    elapsed_ms = started_at.elapsed().as_millis() as u64,
                    "runtime config rebuild: new runtime installed (build-first swap)"
                );
                if let Some(revision) = rules_revision {
                    self.report_rules_rebuild(&user_id, conversation_id, revision, None)
                        .await;
                }
                Ok(new_agent)
            }
            Err(error) => {
                warn!(
                    conversation_id,
                    rules_revision = ?rules_revision,
                    skills_revision = ?skills_revision,
                    phase = "build",
                    error = %error,
                    "runtime config rebuild failed; keeping the previous runtime"
                );
                if let Some(revision) = rules_revision {
                    self.report_rules_rebuild(&user_id, conversation_id, revision, Some(error.to_string()))
                        .await;
                }
                // Keep serving the old instance instead of failing the turn.
                let _ = existing;
                self.initialised_instance(conversation_id)
                    .ok_or_else(|| AgentError::internal("previous agent runtime disappeared during config rebuild"))
            }
        }
    }

    async fn report_rules_rebuild(&self, user_id: &str, conversation_id: &str, revision: u64, error: Option<String>) {
        let Some(port) = self.rules_rebuild_port.clone() else {
            return;
        };
        let outcome = AssistantRulesRebuildOutcome {
            user_id: user_id.to_owned(),
            conversation_id: conversation_id.to_owned(),
            revision,
            success: error.is_none(),
            error,
        };
        port.on_rules_rebuild(outcome).await;
    }
}

#[async_trait]
impl IWorkerTaskManager for WorkerTaskManagerImpl {
    fn get_task(&self, conversation_id: &str) -> Option<AgentInstance> {
        self.initialised_instance(conversation_id)
    }

    async fn get_or_build_task(
        &self,
        conversation_id: &str,
        mut options: BuildTaskOptions,
    ) -> Result<AgentInstance, AgentError> {
        if let Some(existing) = self.initialised_managed_task(conversation_id)
            && !existing.runtime_capabilities.satisfies(&options.runtime_capabilities)
        {
            if existing
                .runtime_capabilities
                .differs_only_in_assistant_rules(&options.runtime_capabilities)
            {
                // REQ-025 / REQ-036: build first, swap on success, keep the old
                // runtime on failure. Never kill the serving instance before
                // its replacement exists.
                let existing_caps = &existing.runtime_capabilities;
                let requested_caps = &options.runtime_capabilities;
                let rules_revision = (requested_caps.assistant_rules_revision.is_some()
                    && existing_caps.assistant_rules_revision != requested_caps.assistant_rules_revision)
                    .then_some(requested_caps.assistant_rules_revision.unwrap_or_default());
                let skills_revision = (requested_caps.skills_revision.is_some()
                    && existing_caps.skills_revision != requested_caps.skills_revision)
                    .then_some(requested_caps.skills_revision.unwrap_or_default());
                return self
                    .rebuild_with_assistant_rules(conversation_id, options, existing, rules_revision, skills_revision)
                    .await;
            }
            info!(
                conversation_id,
                "Rebuilding agent task because runtime capabilities changed"
            );
            self.kill(conversation_id, Some(AgentKillReason::RuntimeCapabilityChanged))?;
            self.refresh_runtime_token_for_new_task(&mut options);
        }

        // Atomically obtain the per-conversation slot. `DashMap::entry` is
        // synchronous and side-effect-free — only an empty OnceCell is
        // allocated on the miss path, so concurrent callers for the same id
        // all end up holding the same `Arc<OnceCell>`.
        let slot: TaskSlot = self
            .tasks
            .entry(conversation_id.to_owned())
            .or_insert_with(|| Arc::new(OnceCell::new()))
            .clone();

        // `OnceCell::get_or_try_init` serialises concurrent initialisers:
        // the first caller to reach it runs the factory, every other caller
        // awaits the same future and ends up with the same instance. On
        // failure the cell stays empty so a later caller can retry.
        let factory = self.factory.clone();
        let runtime_capabilities = options.runtime_capabilities.clone();
        let user_id = options.context.conversation.user_id.clone();
        // REQ-024: a build for a conversation this process already built is a
        // rebuild (idle reclamation, capability change) — announce it so the UI
        // can show "restoring" instead of appearing frozen. A first build (new
        // conversation, or first build after a process restart) is silent.
        let is_rebuild = self.previously_built.contains(conversation_id);
        let broadcaster = self.broadcaster.clone();
        let conversation_id_for_events = conversation_id.to_owned();
        let user_id_for_events = user_id.clone();
        // P5-1612: set by the one caller whose initialiser actually builds the
        // runtime (concurrent callers share the OnceCell and reuse the value).
        let fresh_init = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fresh_init_for_factory = Arc::clone(&fresh_init);
        let managed = slot
            .get_or_try_init(|| async move {
                if is_rebuild {
                    broadcast_runtime_lifecycle(
                        broadcaster.as_ref(),
                        &user_id_for_events,
                        &conversation_id_for_events,
                        CONVERSATION_RUNTIME_RESTORING_EVENT,
                        None,
                    );
                }
                let started_at = std::time::Instant::now();
                let agent = factory(options).await?;
                if is_rebuild {
                    broadcast_runtime_lifecycle(
                        broadcaster.as_ref(),
                        &user_id_for_events,
                        &conversation_id_for_events,
                        CONVERSATION_RUNTIME_READY_EVENT,
                        Some(started_at.elapsed().as_millis() as u64),
                    );
                }
                fresh_init_for_factory.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok::<ManagedAgentTask, AgentError>(ManagedAgentTask {
                    agent,
                    runtime_capabilities,
                })
            })
            .await?;
        // Record the successful build AFTER the closure: `DashSet::clone` is a
        // deep copy, so mutating a clone inside the factory would not be
        // visible to the next call. A failed build must not mark the
        // conversation, or its retry would be misclassified as a rebuild.
        self.previously_built.insert(conversation_id.to_owned());
        // P5-1612: a fresh initialisation built the runtime from the latest
        // persisted rules, so report the revision that was applied. Without
        // this, rules saved while no runtime existed (restart, idle kill, lazy
        // member attach) leave `assistant_rules_pending` set forever even
        // though the build already used the new rules.
        if fresh_init.load(std::sync::atomic::Ordering::SeqCst)
            && let Some(revision) = managed.runtime_capabilities.assistant_rules_revision
        {
            self.report_rules_rebuild(&user_id, conversation_id, revision, None)
                .await;
        }
        Ok(managed.agent.clone())
    }

    fn kill(&self, conversation_id: &str, reason: Option<AgentKillReason>) -> Result<(), AgentError> {
        if let Some((id, slot)) = self.tasks.remove(conversation_id) {
            self.invalidate_runtime_tokens(&id);
            let agent_type = slot.get().map(|managed| managed.agent.agent_type());
            if matches!(reason, Some(AgentKillReason::IdleTimeout)) {
                info!(
                    conversation_id = %id,
                    ?agent_type,
                    reason = %"IdleTimeout",
                    "Idle kill: task removed from manager"
                );
            } else {
                info!(conversation_id = %id, ?reason, "Killing agent task");
            }
            if let Some(managed) = slot.get()
                && let Err(error) = managed.agent.kill(reason)
            {
                // P5-261 (BUG-061): the kill did not succeed, so the process may
                // still be alive. Re-register the task — otherwise the record is
                // gone (Stop cannot find it) while the process keeps running.
                self.tasks.insert(id.clone(), Arc::clone(&slot));
                warn!(
                    conversation_id = %id,
                    ?reason,
                    error = %ErrorChain(&error),
                    "agent kill failed; task re-registered so the live process stays reachable"
                );
                return Err(error);
            }
        }
        Ok(())
    }

    fn kill_and_wait(
        &self,
        conversation_id: &str,
        reason: Option<AgentKillReason>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        if let Some((id, slot)) = self.tasks.remove(conversation_id) {
            self.invalidate_runtime_tokens(&id);
            let agent_type = slot.get().map(|managed| managed.agent.agent_type());
            if matches!(reason, Some(AgentKillReason::IdleTimeout)) {
                info!(
                    conversation_id = %id,
                    ?agent_type,
                    reason = %"IdleTimeout",
                    "Idle kill: task removed from manager"
                );
            } else {
                info!(conversation_id = %id, ?reason, "Killing agent task (awaitable)");
            }
            if let Some(managed) = slot.get() {
                return managed.agent.kill_and_wait(reason);
            }
            return Box::pin(async move {
                match slot
                    .get_or_try_init(|| async { Err(AgentError::internal("task slot removed before initialization")) })
                    .await
                {
                    Ok(managed) => managed.agent.clone().kill_and_wait(reason).await,
                    Err(error) => {
                        debug!(
                            conversation_id = %id,
                            ?reason,
                            error = %ErrorChain(&error),
                            "Kill requested for task slot that did not finish initialization"
                        );
                    }
                }
            });
        }
        Box::pin(std::future::ready(()))
    }

    async fn clear(&self) {
        let keys: Vec<String> = self.tasks.iter().map(|r| r.key().clone()).collect();
        let mut waits = Vec::new();
        for key in keys {
            if let Some((id, slot)) = self.tasks.remove(&key) {
                self.invalidate_runtime_tokens(&id);
                info!(conversation_id = %id, "Clearing agent task");
                if let Some(managed) = slot.get() {
                    waits.push(managed.agent.kill_and_wait(None));
                }
            }
        }
        join_all(waits).await;
    }

    fn active_count(&self) -> usize {
        self.tasks.iter().filter(|entry| entry.value().get().is_some()).count()
    }

    fn active_conversation_ids(&self) -> Vec<String> {
        self.tasks
            .iter()
            .filter_map(|entry| entry.value().get().map(|_| entry.key().clone()))
            .collect()
    }

    fn collect_idle(&self, idle_threshold_ms: TimestampMs) -> Vec<String> {
        let now = now_ms();
        self.tasks
            .iter()
            .filter_map(|entry| {
                let agent = &entry.value().get()?.agent;
                let agent_type = agent.agent_type();
                let status = agent.status();
                let last_activity_at = agent.last_activity_at();
                let idle_ms = now.saturating_sub(last_activity_at);

                // #333: ACP used to be the only reaped type. Aionrs keeps a
                // `Mutex<AgentEngine>` + MCP managers and Antigravity keeps a
                // CLI process, so both leaked for the life of the process.
                // Other AgentType variants have no runnable instance in this
                // manager (openclaw/nanobot/remote/legacy), so they stay out.
                let reaps = matches!(agent_type, AgentType::Acp | AgentType::Aionrs | AgentType::Antigravity);
                if !reaps
                    || !matches!(status, None | Some(ConversationStatus::Finished))
                    || idle_ms <= idle_threshold_ms
                {
                    return None;
                }

                // A live background container (workflow / background bash /
                // background subagent) outlives its turn with status=Finished
                // and emits no mid-flight frames, so idle_ms alone misreads a
                // busy agent as idle. Killing it orphans the work and drops the
                // CLI's completion report. Protection is logged at info: this
                // fires at most once per scan per agent and is exactly what a
                // production "background task vanished" report needs.
                let live_background_tasks = agent.live_background_tasks();
                if live_background_tasks > 0 {
                    info!(
                        conversation_id = %entry.key(),
                        ?status,
                        idle_ms,
                        live_background_tasks,
                        reason = %"LiveBackgroundTask",
                        "Idle scan: live background task protects idle agent"
                    );
                    return None;
                }

                if let Some(expires_at) = self.active_leases.active_until(entry.key()) {
                    debug!(
                        conversation_id = %entry.key(),
                        ?status,
                        idle_ms,
                        lease_expires_in_ms = expires_at.saturating_sub(now),
                        reason = %"ActiveLease",
                        "Idle scan: active lease protects idle agent"
                    );
                    return None;
                }

                let idle_class = if status.is_none() { "WarmupOnly" } else { "Finished" };
                info!(
                    conversation_id = %entry.key(),
                    ?agent_type,
                    ?status,
                    idle_ms,
                    threshold_ms = idle_threshold_ms,
                    idle_class = %idle_class,
                    reason = %"IdleTimeout",
                    "Idle scan: selected idle agent"
                );
                Some(entry.key().clone())
            })
            .collect()
    }
}

/// Wired up by `aionui-app` so deleting a conversation tears down its
/// agent process. Without this hook, ACP/aionrs subprocesses keep
/// streaming events for a `conversation_id` whose DB row is already gone
/// (Sentry ELECTRON-1BD).
#[async_trait]
impl OnConversationDelete for WorkerTaskManagerImpl {
    async fn on_conversation_deleted(&self, _user_id: &str, conversation_id: &str) {
        if let Err(e) = self.kill(conversation_id, Some(AgentKillReason::ConversationDeleted)) {
            warn!(
                conversation_id,
                error = %ErrorChain(&e),
                "Failed to kill agent task on conversation delete (non-fatal)",
            );
        }
    }
}

/// REQ-024: broadcast one runtime lifecycle frame. Best-effort: a missing
/// broadcaster or a serialization failure is logged and never affects the build.
///
/// P5-1612: the frame carries the owning `user_id` so the WebSocket bridge can
/// route it to that user instead of dropping it.
fn broadcast_runtime_lifecycle(
    broadcaster: Option<&Arc<dyn EventBroadcaster>>,
    user_id: &str,
    conversation_id: &str,
    event_name: &'static str,
    elapsed_ms: Option<u64>,
) {
    let Some(broadcaster) = broadcaster else {
        return;
    };
    let phase = if event_name == CONVERSATION_RUNTIME_READY_EVENT {
        "ready"
    } else {
        "restoring"
    };
    let payload = ConversationRuntimeLifecyclePayload {
        conversation_id: conversation_id.to_owned(),
        phase: phase.to_owned(),
        elapsed_ms,
    };
    match serde_json::to_value(payload) {
        Ok(mut value) => {
            if let Some(object) = value.as_object_mut() {
                object.insert("user_id".into(), serde_json::Value::String(user_id.to_owned()));
            }
            broadcaster.broadcast(WebSocketMessage::new(event_name, value));
        }
        Err(error) => warn!(
            conversation_id,
            event = event_name,
            error = %error,
            "failed to serialize conversation runtime lifecycle payload"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_task::{IAgentTask, IMockAgent};
    use crate::protocol::events::AgentStreamEvent;
    use crate::runtime_token::RuntimeTokenError;
    use crate::session_context::{
        AcpSessionBuildContext, AgentSessionContext, AgentSessionKind, ConversationContext, WorkspaceContext,
    };
    use crate::types::{CONVERSATION_RUNTIME_CONTEXT_VERSION, SendMessageData};
    use aionui_common::{AgentKillReason, AgentType, ConversationStatus, ProviderWithModel};
    use futures_util::FutureExt;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicI64, Ordering};
    use tokio::sync::broadcast;

    /// A minimal mock agent for testing task manager logic. Lives behind
    /// the `AgentInstance::Mock` trait-object variant so we don't have to
    /// stand up a real `AcpAgentManager` just to exercise lifecycle
    /// dispatch.
    struct MockAgent {
        agent_type: AgentType,
        conversation_id: String,
        workspace: String,
        status: Option<ConversationStatus>,
        last_activity: AtomicI64,
        live_background_tasks: usize,
        killed: Arc<std::sync::atomic::AtomicUsize>,
        /// P5-261: when set, `kill` fails with this message (simulates a kill
        /// that cannot confirm process exit).
        kill_error: Option<String>,
        event_tx: broadcast::Sender<AgentStreamEvent>,
    }

    impl MockAgent {
        fn new(conversation_id: &str, status: Option<ConversationStatus>) -> Self {
            let (event_tx, _) = broadcast::channel(16);
            Self {
                agent_type: AgentType::Acp,
                conversation_id: conversation_id.to_owned(),
                workspace: "/tmp/test".to_owned(),
                status,
                last_activity: AtomicI64::new(now_ms()),
                live_background_tasks: 0,
                killed: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                kill_error: None,
                event_tx,
            }
        }

        fn with_kill_error(mut self, message: &str) -> Self {
            self.kill_error = Some(message.to_owned());
            self
        }

        fn with_kill_counter(mut self, killed: Arc<std::sync::atomic::AtomicUsize>) -> Self {
            self.killed = killed;
            self
        }

        fn with_agent_type(mut self, t: AgentType) -> Self {
            self.agent_type = t;
            self
        }

        fn with_last_activity(mut self, ts: TimestampMs) -> Self {
            self.last_activity = AtomicI64::new(ts);
            self
        }

        fn with_live_background_tasks(mut self, count: usize) -> Self {
            self.live_background_tasks = count;
            self
        }
    }

    #[async_trait::async_trait]
    impl IAgentTask for MockAgent {
        fn agent_type(&self) -> AgentType {
            self.agent_type
        }
        fn conversation_id(&self) -> &str {
            &self.conversation_id
        }
        fn workspace(&self) -> &str {
            &self.workspace
        }
        fn status(&self) -> Option<ConversationStatus> {
            self.status
        }
        fn last_activity_at(&self) -> TimestampMs {
            self.last_activity.load(Ordering::Relaxed)
        }
        fn live_background_tasks(&self) -> usize {
            self.live_background_tasks
        }
        fn subscribe(&self) -> broadcast::Receiver<AgentStreamEvent> {
            self.event_tx.subscribe()
        }
        async fn send_message(
            &self,
            _data: SendMessageData,
        ) -> Result<(), crate::protocol::send_error::AgentSendError> {
            Ok(())
        }
        async fn cancel(&self) -> Result<(), AgentError> {
            Ok(())
        }
        fn kill(&self, _reason: Option<AgentKillReason>) -> Result<(), AgentError> {
            self.killed.fetch_add(1, Ordering::SeqCst);
            if let Some(message) = &self.kill_error {
                return Err(AgentError::internal(message.clone()));
            }
            Ok(())
        }
    }

    impl IMockAgent for MockAgent {}

    fn make_options(conversation_id: &str) -> BuildTaskOptions {
        BuildTaskOptions::new(AgentSessionContext {
            conversation: ConversationContext {
                conversation_id: conversation_id.into(),
                user_id: "user-1".into(),
                agent_type: AgentType::Acp,
                source: None,
                channel_chat_id: None,
            },
            workspace: WorkspaceContext {
                path: "/tmp/test".into(),
                stored_path: "/tmp/test".into(),
                is_custom: true,
            },
            model: ProviderWithModel {
                provider_id: "p1".into(),
                model: "test".into(),
                use_model: None,
            },
            skills: vec![],
            runtime_env: vec![],
            team: None,
            kind: AgentSessionKind::Acp(Box::new(AcpSessionBuildContext {
                config: Default::default(),
                team: None,
                belongs_to_team: false,
                session_id: None,
                session_snapshot: None,
            })),
        })
    }

    fn make_team_options_with_runtime_token(conversation_id: &str, runtime_token: &str) -> BuildTaskOptions {
        let mut options = make_options(conversation_id);
        let team = aionui_api_types::TeamSessionBinding {
            team_id: "team-1".into(),
            slot_id: Some("slot-1".into()),
            role: Some("leader".into()),
            runtime_seed: Default::default(),
            mcp: None,
        };
        options.context.team = Some(team.clone());
        if let AgentSessionKind::Acp(context) = &mut options.context.kind {
            context.team = Some(team);
            context.belongs_to_team = true;
        }
        options
            .context
            .runtime_env
            .push((AIONUI_RUNTIME_TOKEN_ENV.to_owned(), runtime_token.to_owned()));
        options.runtime_capabilities.conversation_runtime_context_version = Some(CONVERSATION_RUNTIME_CONTEXT_VERSION);
        options
    }

    fn mock_instance(agent: MockAgent) -> AgentInstance {
        AgentInstance::Mock(Arc::new(agent))
    }

    fn managed_instance(agent: AgentInstance) -> ManagedAgentTask {
        ManagedAgentTask {
            agent,
            runtime_capabilities: RuntimeCapabilities::default(),
        }
    }

    fn make_manager() -> WorkerTaskManagerImpl {
        let factory: AgentFactory = Arc::new(|opts: BuildTaskOptions| {
            async move { Ok(mock_instance(MockAgent::new(opts.conversation_id(), None))) }.boxed()
        });
        WorkerTaskManagerImpl::new(factory)
    }

    fn capture_logs(max_level: tracing::Level, f: impl FnOnce()) -> String {
        use std::io::Write;
        use std::sync::{Arc, Mutex};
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

        // Keep a second thread-local dispatch registered for the duration of
        // the capture. With only ONE registered dispatcher, tracing-core takes
        // a fast path that assumes it is the global default; a concurrent test
        // thread with no subscriber hitting a not-yet-registered callsite then
        // caches `Interest::never` globally and silently drops our event. With
        // two registered dispatchers the callsite interest is the intersection
        // of the live subscribers, so the capture stays deterministic.
        let _second_dispatch = tracing::Dispatch::new(
            fmt::Subscriber::builder()
                .with_max_level(tracing::Level::TRACE)
                .with_writer(std::io::sink)
                .with_ansi(false)
                .finish(),
        );

        let subscriber = fmt::Subscriber::builder()
            .with_max_level(max_level)
            .with_writer(make_writer)
            .with_ansi(false)
            .finish();

        tracing::subscriber::with_default(subscriber, || {
            // Rebuild the callsite interest cache now that the capturing
            // subscriber is active, so an earlier registration by a
            // subscriber-less thread cannot leave callsites cached `never`.
            tracing::callsite::rebuild_interest_cache();
            f()
        });

        String::from_utf8(buffer.lock().unwrap().clone()).unwrap()
    }

    /// Two [`AgentInstance`]s point to the same underlying agent iff they
    /// share an `Arc` — check by pointer identity on the inner trait object.
    fn same_mock(a: &AgentInstance, b: &AgentInstance) -> bool {
        match (a, b) {
            (AgentInstance::Mock(x), AgentInstance::Mock(y)) => Arc::ptr_eq(x, y),
            _ => false,
        }
    }

    #[test]
    fn get_task_returns_none_when_empty() {
        let mgr = make_manager();
        assert!(mgr.get_task("nonexistent").is_none());
    }

    #[tokio::test]
    async fn get_or_build_creates_task() {
        let mgr = make_manager();
        let instance = mgr.get_or_build_task("conv-1", make_options("conv-1")).await.unwrap();
        assert_eq!(instance.conversation_id(), "conv-1");
        assert_eq!(mgr.active_count(), 1);
    }

    #[tokio::test]
    async fn active_conversation_ids_returns_initialized_tasks() {
        let mgr = make_manager();
        mgr.get_or_build_task("conv-1", make_options("conv-1")).await.unwrap();
        mgr.get_or_build_task("conv-2", make_options("conv-2")).await.unwrap();

        let mut ids = mgr.active_conversation_ids();
        ids.sort();

        assert_eq!(ids, vec!["conv-1".to_owned(), "conv-2".to_owned()]);
    }

    #[tokio::test]
    async fn get_or_build_returns_existing() {
        let mgr = make_manager();
        let h1 = mgr.get_or_build_task("conv-1", make_options("conv-1")).await.unwrap();
        let h2 = mgr.get_or_build_task("conv-1", make_options("conv-1")).await.unwrap();
        assert!(same_mock(&h1, &h2));
        assert_eq!(mgr.active_count(), 1);
    }

    #[tokio::test]
    async fn get_or_build_rebuilds_when_existing_task_lacks_requested_runtime_context_capability() {
        let mgr = make_manager();
        let h1 = mgr.get_or_build_task("conv-1", make_options("conv-1")).await.unwrap();
        let mut options = make_options("conv-1");
        options.runtime_capabilities.conversation_runtime_context_version = Some(CONVERSATION_RUNTIME_CONTEXT_VERSION);

        let h2 = mgr.get_or_build_task("conv-1", options).await.unwrap();

        assert!(!same_mock(&h1, &h2));
        assert_eq!(mgr.active_count(), 1);
    }

    #[tokio::test]
    async fn capability_rebuild_refreshes_runtime_token_after_killing_existing_task() {
        let runtime_tokens = Arc::new(RuntimeTokenService::new());
        let old_issue = runtime_tokens.issue(
            "user-1",
            "conv-1",
            TEAM_RUNTIME_TOKEN_SESSION_GENERATION,
            [RuntimeTokenScope::TeamContext, RuntimeTokenScope::TeamCall],
        );
        let observed_tokens = Arc::new(std::sync::Mutex::new(Vec::new()));
        let factory: AgentFactory = Arc::new({
            let observed_tokens = Arc::clone(&observed_tokens);
            move |opts: BuildTaskOptions| {
                let observed_tokens = Arc::clone(&observed_tokens);
                async move {
                    if let Some((_, token)) = opts
                        .context
                        .runtime_env
                        .iter()
                        .find(|(key, _)| key == AIONUI_RUNTIME_TOKEN_ENV)
                    {
                        observed_tokens.lock().unwrap().push(token.clone());
                    }
                    Ok(mock_instance(MockAgent::new(opts.conversation_id(), None)))
                }
                .boxed()
            }
        });
        let mgr = WorkerTaskManagerImpl::new(factory).with_runtime_token_service(Arc::clone(&runtime_tokens));
        let h1 = mgr.get_or_build_task("conv-1", make_options("conv-1")).await.unwrap();

        let h2 = mgr
            .get_or_build_task(
                "conv-1",
                make_team_options_with_runtime_token("conv-1", &old_issue.token),
            )
            .await
            .unwrap();

        assert!(!same_mock(&h1, &h2));
        let tokens = observed_tokens.lock().unwrap().clone();
        assert_eq!(tokens.len(), 1);
        assert_ne!(tokens[0], old_issue.token);
        assert_eq!(
            runtime_tokens.validate(
                Some(&old_issue.token),
                "user-1",
                "conv-1",
                RuntimeTokenScope::TeamCall,
                TEAM_RUNTIME_TOKEN_SESSION_GENERATION,
            ),
            Err(RuntimeTokenError::Unknown)
        );
        runtime_tokens
            .validate(
                Some(&tokens[0]),
                "user-1",
                "conv-1",
                RuntimeTokenScope::TeamCall,
                TEAM_RUNTIME_TOKEN_SESSION_GENERATION,
            )
            .unwrap();
    }

    #[tokio::test]
    async fn get_or_build_is_single_flight_under_concurrency() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_factory = Arc::clone(&calls);
        let factory: AgentFactory = Arc::new(move |opts: BuildTaskOptions| {
            let calls = Arc::clone(&calls_for_factory);
            async move {
                // Simulate a slow build (CLI spawn + initialize handshake).
                tokio::time::sleep(std::time::Duration::from_millis(30)).await;
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(mock_instance(MockAgent::new(opts.conversation_id(), None)))
            }
            .boxed()
        });
        let mgr = Arc::new(WorkerTaskManagerImpl::new(factory));

        // Ten concurrent callers all racing on the same conversation id.
        let mut joins = Vec::new();
        for _ in 0..10 {
            let mgr = Arc::clone(&mgr);
            joins.push(tokio::spawn(async move {
                mgr.get_or_build_task("conv-race", make_options("conv-race")).await
            }));
        }
        let handles: Vec<_> = futures_util::future::join_all(joins)
            .await
            .into_iter()
            .map(|r| r.unwrap().unwrap())
            .collect();

        assert_eq!(calls.load(Ordering::SeqCst), 1, "factory must run only once");
        assert_eq!(mgr.active_count(), 1);
        for h in handles.iter().skip(1) {
            assert!(same_mock(&handles[0], h), "all callers see the same handle");
        }
    }

    #[tokio::test]
    async fn get_or_build_retries_after_failure() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let fail_next = Arc::new(AtomicBool::new(true));
        let flag = Arc::clone(&fail_next);
        let factory: AgentFactory = Arc::new(move |opts: BuildTaskOptions| {
            let flag = Arc::clone(&flag);
            async move {
                if flag.swap(false, Ordering::SeqCst) {
                    Err(AgentError::internal("first call fails"))
                } else {
                    Ok(mock_instance(MockAgent::new(opts.conversation_id(), None)))
                }
            }
            .boxed()
        });
        let mgr = WorkerTaskManagerImpl::new(factory);

        // First call fails, slot stays empty.
        assert!(mgr.get_or_build_task("conv-1", make_options("conv-1")).await.is_err());
        // Second call retries and succeeds.
        let h = mgr.get_or_build_task("conv-1", make_options("conv-1")).await.unwrap();
        assert_eq!(h.conversation_id(), "conv-1");
        assert_eq!(mgr.active_count(), 1);
    }

    #[tokio::test]
    async fn kill_and_wait_waits_for_in_flight_build_and_kills_result() {
        let build_started = Arc::new(tokio::sync::Notify::new());
        let release_build = Arc::new(tokio::sync::Notify::new());
        let killed = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        let factory: AgentFactory = Arc::new({
            let build_started = Arc::clone(&build_started);
            let release_build = Arc::clone(&release_build);
            let killed = Arc::clone(&killed);
            move |opts: BuildTaskOptions| {
                let build_started = Arc::clone(&build_started);
                let release_build = Arc::clone(&release_build);
                let killed = Arc::clone(&killed);
                async move {
                    build_started.notify_one();
                    release_build.notified().await;
                    Ok(mock_instance(
                        MockAgent::new(opts.conversation_id(), None).with_kill_counter(killed),
                    ))
                }
                .boxed()
            }
        });
        let mgr = Arc::new(WorkerTaskManagerImpl::new(factory));

        let build = {
            let mgr = Arc::clone(&mgr);
            tokio::spawn(async move { mgr.get_or_build_task("conv-1", make_options("conv-1")).await })
        };
        build_started.notified().await;

        let wait = mgr.kill_and_wait("conv-1", Some(AgentKillReason::TeamMcpRebuild));
        let wait_task = tokio::spawn(async move {
            wait.await;
        });

        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert!(
            !wait_task.is_finished(),
            "kill_and_wait must wait for the in-flight build before returning"
        );

        release_build.notify_one();
        build.await.unwrap().unwrap();
        wait_task.await.unwrap();

        assert_eq!(killed.load(Ordering::SeqCst), 1);
        assert_eq!(mgr.active_count(), 0);
    }

    #[tokio::test]
    async fn kill_and_wait_invalidates_runtime_tokens_for_removed_task() {
        let runtime_tokens = Arc::new(RuntimeTokenService::new());
        let issue = runtime_tokens.issue(
            "user-1",
            "conv-1",
            TEAM_RUNTIME_TOKEN_SESSION_GENERATION,
            [RuntimeTokenScope::TeamContext, RuntimeTokenScope::TeamCall],
        );
        let mgr = make_manager().with_runtime_token_service(Arc::clone(&runtime_tokens));
        mgr.get_or_build_task("conv-1", make_options("conv-1")).await.unwrap();

        mgr.kill_and_wait("conv-1", Some(AgentKillReason::IdleTimeout)).await;

        assert_eq!(
            runtime_tokens.validate(
                Some(&issue.token),
                "user-1",
                "conv-1",
                RuntimeTokenScope::TeamCall,
                TEAM_RUNTIME_TOKEN_SESSION_GENERATION,
            ),
            Err(RuntimeTokenError::Unknown)
        );
    }

    #[tokio::test]
    async fn get_task_finds_existing() {
        let mgr = make_manager();
        mgr.get_or_build_task("conv-1", make_options("conv-1")).await.unwrap();
        let handle = mgr.get_task("conv-1");
        assert!(handle.is_some());
        assert_eq!(handle.unwrap().conversation_id(), "conv-1");
    }

    #[tokio::test]
    async fn kill_removes_task() {
        let mgr = make_manager();
        mgr.get_or_build_task("conv-1", make_options("conv-1")).await.unwrap();
        assert_eq!(mgr.active_count(), 1);

        mgr.kill("conv-1", Some(AgentKillReason::IdleTimeout)).unwrap();
        assert_eq!(mgr.active_count(), 0);
        assert!(mgr.get_task("conv-1").is_none());
    }

    // P5-261 (BUG-061): a kill that reports failure must not drop the task
    // record, or the still-live process becomes a zombie Stop cannot reach.
    #[tokio::test]
    async fn failed_kill_keeps_the_task_registered_for_a_later_stop() {
        let factory: AgentFactory = Arc::new(|opts: BuildTaskOptions| {
            async move {
                Ok(mock_instance(
                    MockAgent::new(opts.conversation_id(), None).with_kill_error("simulated kill failure"),
                ))
            }
            .boxed()
        });
        let mgr = WorkerTaskManagerImpl::new(factory);
        mgr.get_or_build_task("conv-1", make_options("conv-1")).await.unwrap();

        let error = mgr
            .kill("conv-1", Some(AgentKillReason::IdleTimeout))
            .expect_err("kill must report the failure");
        assert!(error.to_string().contains("simulated kill failure"));
        assert!(
            mgr.get_task("conv-1").is_some(),
            "a failed kill must keep the task registered — otherwise Stop cannot reach the live process"
        );
    }

    #[test]
    fn kill_nonexistent_is_ok() {
        let factory: AgentFactory = Arc::new(|_| async { unreachable!() }.boxed());
        let mgr = WorkerTaskManagerImpl::new(factory);
        assert!(mgr.kill("nothing", None).is_ok());
    }

    #[tokio::test]
    async fn clear_removes_all() {
        let mgr = make_manager();
        mgr.get_or_build_task("conv-1", make_options("conv-1")).await.unwrap();
        mgr.get_or_build_task("conv-2", make_options("conv-2")).await.unwrap();
        assert_eq!(mgr.active_count(), 2);

        mgr.clear().await;
        assert_eq!(mgr.active_count(), 0);
    }

    #[test]
    fn collect_idle_finds_finished_and_warmup_only_stale_managed_tasks() {
        let factory: AgentFactory = Arc::new(|_| async { unreachable!() }.boxed());
        let mgr = WorkerTaskManagerImpl::new(factory);

        // Helper: insert a pre-initialised slot bypassing the async factory path.
        let insert = |id: &str, instance: AgentInstance| {
            let cell: OnceCell<ManagedAgentTask> = OnceCell::new();
            cell.set(managed_instance(instance)).ok();
            mgr.tasks.insert(id.into(), Arc::new(cell));
        };

        // ACP + Finished + old activity → should be collected
        insert(
            "conv-stale",
            mock_instance(
                MockAgent::new("conv-stale", Some(ConversationStatus::Finished)).with_last_activity(now_ms() - 600_000),
            ),
        );

        // ACP + warmup-only + old activity → should be collected
        insert(
            "conv-warmup-only",
            mock_instance(MockAgent::new("conv-warmup-only", None).with_last_activity(now_ms() - 600_000)),
        );

        // #333: aionrs and Antigravity hold the same kind of long-lived runtime
        // (engine + MCP managers / agy process), so a Finished idle one is
        // collected exactly like ACP.
        insert(
            "conv-aionrs",
            mock_instance(
                MockAgent::new("conv-aionrs", Some(ConversationStatus::Finished))
                    .with_agent_type(AgentType::Aionrs)
                    .with_last_activity(now_ms() - 600_000),
            ),
        );
        insert(
            "conv-antigravity",
            mock_instance(
                MockAgent::new("conv-antigravity", Some(ConversationStatus::Finished))
                    .with_agent_type(AgentType::Antigravity)
                    .with_last_activity(now_ms() - 600_000),
            ),
        );

        // ACP + Finished + recent activity → should NOT be collected
        insert(
            "conv-recent",
            mock_instance(
                MockAgent::new("conv-recent", Some(ConversationStatus::Finished)).with_last_activity(now_ms()),
            ),
        );

        // ACP + Running + old activity → should NOT be collected
        insert(
            "conv-running",
            mock_instance(
                MockAgent::new("conv-running", Some(ConversationStatus::Running))
                    .with_last_activity(now_ms() - 600_000),
            ),
        );

        // Running aionrs must stay protected exactly like Running ACP.
        insert(
            "conv-aionrs-running",
            mock_instance(
                MockAgent::new("conv-aionrs-running", Some(ConversationStatus::Running))
                    .with_agent_type(AgentType::Aionrs)
                    .with_last_activity(now_ms() - 600_000),
            ),
        );

        let idle = mgr.collect_idle(300_000); // 5-min threshold
        assert_eq!(idle.len(), 4, "{idle:?}");
        assert!(idle.contains(&"conv-stale".to_owned()));
        assert!(idle.contains(&"conv-warmup-only".to_owned()));
        assert!(idle.contains(&"conv-aionrs".to_owned()));
        assert!(idle.contains(&"conv-antigravity".to_owned()));
    }

    #[test]
    fn collect_idle_skips_tasks_with_active_lease() {
        let active_leases = Arc::new(crate::ActiveLeaseRegistry::new());
        active_leases.renew("conv-active");
        let factory: AgentFactory = Arc::new(|_| async { unreachable!() }.boxed());
        let mgr = WorkerTaskManagerImpl::new_with_active_leases(factory, active_leases);

        let cell: OnceCell<ManagedAgentTask> = OnceCell::new();
        cell.set(managed_instance(mock_instance(
            MockAgent::new("conv-active", Some(ConversationStatus::Finished)).with_last_activity(now_ms() - 600_000),
        )))
        .ok();
        mgr.tasks.insert("conv-active".into(), Arc::new(cell));

        let captured = capture_logs(tracing::Level::DEBUG, || {
            let idle = mgr.collect_idle(300_000);
            assert!(idle.is_empty());
        });

        assert!(captured.contains("reason=ActiveLease"));
        assert!(captured.contains("lease_expires_in_ms="));
    }

    // A background task (workflow / background bash / background subagent)
    // legitimately outlives its turn with status=Finished and no frames, so
    // idle_ms alone misreads a busy agent as idle. Live-verified misfire:
    // five IdleTimeout kills over 2026-08-08..10 each cut down a 10-45 min
    // `just push` gate running as a claude background bash.
    #[test]
    fn collect_idle_skips_tasks_with_live_background_tasks() {
        let factory: AgentFactory = Arc::new(|_| async { unreachable!() }.boxed());
        let mgr = WorkerTaskManagerImpl::new(factory);

        let cell: OnceCell<ManagedAgentTask> = OnceCell::new();
        cell.set(managed_instance(mock_instance(
            MockAgent::new("conv-bg", Some(ConversationStatus::Finished))
                .with_last_activity(now_ms() - 600_000)
                .with_live_background_tasks(1),
        )))
        .ok();
        mgr.tasks.insert("conv-bg".into(), Arc::new(cell));

        let captured = capture_logs(tracing::Level::INFO, || {
            let idle = mgr.collect_idle(300_000);
            assert!(
                idle.is_empty(),
                "live background task must protect the agent, got {idle:?}"
            );
        });

        assert!(captured.contains("reason=LiveBackgroundTask"));
        assert!(captured.contains("live_background_tasks=1"));
    }

    // #333: the same protections must apply to the newly reaped backends.
    #[test]
    fn collect_idle_skips_aionrs_with_live_background_tasks() {
        let factory: AgentFactory = Arc::new(|_| async { unreachable!() }.boxed());
        let mgr = WorkerTaskManagerImpl::new(factory);

        let cell: OnceCell<ManagedAgentTask> = OnceCell::new();
        cell.set(managed_instance(mock_instance(
            MockAgent::new("conv-aionrs-bg", Some(ConversationStatus::Finished))
                .with_agent_type(AgentType::Aionrs)
                .with_last_activity(now_ms() - 600_000)
                .with_live_background_tasks(1),
        )))
        .ok();
        mgr.tasks.insert("conv-aionrs-bg".into(), Arc::new(cell));

        let idle = mgr.collect_idle(300_000);
        assert!(
            idle.is_empty(),
            "a live background task must protect an idle aionrs agent, got {idle:?}"
        );
    }

    #[test]
    fn collect_idle_skips_aionrs_with_an_active_lease() {
        let active_leases = Arc::new(crate::ActiveLeaseRegistry::new());
        active_leases.renew("conv-aionrs-lease");
        let factory: AgentFactory = Arc::new(|_| async { unreachable!() }.boxed());
        let mgr = WorkerTaskManagerImpl::new_with_active_leases(factory, active_leases);

        let cell: OnceCell<ManagedAgentTask> = OnceCell::new();
        cell.set(managed_instance(mock_instance(
            MockAgent::new("conv-aionrs-lease", Some(ConversationStatus::Finished))
                .with_agent_type(AgentType::Aionrs)
                .with_last_activity(now_ms() - 600_000),
        )))
        .ok();
        mgr.tasks.insert("conv-aionrs-lease".into(), Arc::new(cell));

        let idle = mgr.collect_idle(300_000);
        assert!(
            idle.is_empty(),
            "an active lease must protect an idle aionrs agent, got {idle:?}"
        );
    }

    #[test]
    fn collect_idle_logs_selected_agent_with_idle_fields() {
        let manager = WorkerTaskManagerImpl::new(Arc::new(|_options| {
            async { Err(AgentError::bad_gateway("not used")) }.boxed()
        }));
        let now = now_ms();
        let agent =
            Arc::new(MockAgent::new("conv_idle", Some(ConversationStatus::Finished)).with_last_activity(now - 10_000));
        let slot = Arc::new(OnceCell::new());
        assert!(slot.set(managed_instance(AgentInstance::Mock(agent))).is_ok());
        manager.tasks.insert("conv_idle".to_owned(), slot);

        let captured = capture_logs(tracing::Level::INFO, || {
            let ids = manager.collect_idle(5_000);
            assert_eq!(ids, vec!["conv_idle".to_owned()]);
        });

        assert!(captured.contains("Idle scan: selected idle agent"));
        assert!(captured.contains("conversation_id=conv_idle"));
        assert!(captured.contains("agent_type=Acp"));
        assert!(captured.contains("status=Some(Finished)"));
        assert!(captured.contains("idle_ms="));
        assert!(captured.contains("threshold_ms=5000"));
        assert!(captured.contains("idle_class=Finished"));
        assert!(captured.contains("reason=IdleTimeout"));
    }

    #[test]
    fn kill_and_wait_logs_idle_task_removed_with_agent_type() {
        let manager = WorkerTaskManagerImpl::new(Arc::new(|_options| {
            async { Err(AgentError::bad_gateway("not used")) }.boxed()
        }));
        let agent = Arc::new(MockAgent::new("conv_idle", Some(ConversationStatus::Finished)));
        let slot = Arc::new(OnceCell::new());
        assert!(slot.set(managed_instance(AgentInstance::Mock(agent))).is_ok());
        manager.tasks.insert("conv_idle".to_owned(), slot);

        let captured = capture_logs(tracing::Level::INFO, || {
            let wait = manager.kill_and_wait("conv_idle", Some(AgentKillReason::IdleTimeout));
            drop(wait);
        });

        assert!(captured.contains("Idle kill: task removed from manager"));
        assert!(captured.contains("conversation_id=conv_idle"));
        assert!(captured.contains("agent_type=Some(Acp)"));
        assert!(captured.contains("reason=IdleTimeout"));
    }

    #[test]
    fn collect_idle_empty_when_no_tasks() {
        let mgr = make_manager();
        let idle = mgr.collect_idle(300_000);
        assert!(idle.is_empty());
    }
    #[derive(Default)]
    struct RecordingRuntimeBroadcaster {
        events: std::sync::Mutex<Vec<WebSocketMessage<serde_json::Value>>>,
    }

    impl RecordingRuntimeBroadcaster {
        fn named(&self, name: &str) -> Vec<WebSocketMessage<serde_json::Value>> {
            self.events
                .lock()
                .unwrap()
                .iter()
                .filter(|event| event.name == name)
                .cloned()
                .collect()
        }
    }

    impl EventBroadcaster for RecordingRuntimeBroadcaster {
        fn broadcast(&self, message: WebSocketMessage<serde_json::Value>) {
            self.events.lock().unwrap().push(message);
        }
    }

    #[derive(Default)]
    struct RecordingRulesPort {
        outcomes: Mutex<Vec<AssistantRulesRebuildOutcome>>,
    }

    #[async_trait::async_trait]
    impl AssistantRulesRebuildPort for RecordingRulesPort {
        async fn on_rules_rebuild(&self, outcome: AssistantRulesRebuildOutcome) {
            self.outcomes.lock().unwrap().push(outcome);
        }
    }

    // REQ-030: a newer assistant-rules revision on the next build triggers the
    // build-first swap and installs the new runtime.
    #[tokio::test]
    async fn assistant_rules_revision_change_rebuilds_and_installs_the_new_runtime() {
        let builds = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let kills = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let builds_for_factory = Arc::clone(&builds);
        let kills_for_factory = Arc::clone(&kills);
        let factory: AgentFactory = Arc::new(move |opts: BuildTaskOptions| {
            let builds = Arc::clone(&builds_for_factory);
            let kills = Arc::clone(&kills_for_factory);
            async move {
                builds.fetch_add(1, Ordering::SeqCst);
                Ok(mock_instance(
                    MockAgent::new(opts.conversation_id(), None).with_kill_counter(kills),
                ))
            }
            .boxed()
        });
        let port = Arc::new(RecordingRulesPort::default());
        let manager = WorkerTaskManagerImpl::new(factory).with_rules_rebuild_port(port.clone());

        manager
            .get_or_build_task("conv-rules", make_options("conv-rules"))
            .await
            .unwrap();
        let mut options = make_options("conv-rules");
        options.runtime_capabilities.assistant_rules_revision = Some(2);
        manager.get_or_build_task("conv-rules", options).await.unwrap();

        assert_eq!(
            builds.load(Ordering::SeqCst),
            2,
            "the revision change must rebuild once"
        );
        assert_eq!(
            kills.load(Ordering::SeqCst),
            1,
            "the old runtime is killed only after the new build succeeds"
        );
        let outcomes = port.outcomes.lock().unwrap();
        assert_eq!(outcomes.len(), 1);
        assert!(outcomes[0].success);
        assert_eq!(outcomes[0].revision, 2);
        assert_eq!(outcomes[0].conversation_id, "conv-rules");
    }

    // REQ-036: a skills revision change uses the same build-first swap and keeps
    // the old runtime on failure, without reporting an assistant-rules outcome.
    #[tokio::test]
    async fn skills_revision_change_rebuilds_build_first_without_rules_outcome() {
        let builds = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let kills = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let builds_for_factory = Arc::clone(&builds);
        let kills_for_factory = Arc::clone(&kills);
        let factory: AgentFactory = Arc::new(move |opts: BuildTaskOptions| {
            let builds = Arc::clone(&builds_for_factory);
            let kills = Arc::clone(&kills_for_factory);
            async move {
                builds.fetch_add(1, Ordering::SeqCst);
                Ok(mock_instance(
                    MockAgent::new(opts.conversation_id(), None).with_kill_counter(kills),
                ))
            }
            .boxed()
        });
        let port = Arc::new(RecordingRulesPort::default());
        let manager = WorkerTaskManagerImpl::new(factory).with_rules_rebuild_port(port.clone());

        manager
            .get_or_build_task("conv-skills", make_options("conv-skills"))
            .await
            .unwrap();
        let mut options = make_options("conv-skills");
        options.runtime_capabilities.skills_revision = Some(1);
        manager.get_or_build_task("conv-skills", options).await.unwrap();

        assert_eq!(builds.load(Ordering::SeqCst), 2, "skills revision must rebuild once");
        assert_eq!(
            kills.load(Ordering::SeqCst),
            1,
            "the old runtime is killed only after the new build succeeds"
        );
        assert!(
            port.outcomes.lock().unwrap().is_empty(),
            "a skills-only rebuild must not report an assistant-rules outcome"
        );
    }

    // REQ-030: a failed rules rebuild keeps the serving runtime and reports the
    // failure through the port instead of failing the turn.
    #[tokio::test]
    async fn assistant_rules_rebuild_failure_keeps_the_old_runtime() {
        let builds = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let kills = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let builds_for_factory = Arc::clone(&builds);
        let kills_for_factory = Arc::clone(&kills);
        let factory: AgentFactory = Arc::new(move |opts: BuildTaskOptions| {
            let build_no = builds_for_factory.fetch_add(1, Ordering::SeqCst);
            let kills = Arc::clone(&kills_for_factory);
            async move {
                if build_no == 0 {
                    Ok(mock_instance(
                        MockAgent::new(opts.conversation_id(), None).with_kill_counter(kills),
                    ))
                } else {
                    Err(AgentError::internal("rules build failed"))
                }
            }
            .boxed()
        });
        let port = Arc::new(RecordingRulesPort::default());
        let manager = WorkerTaskManagerImpl::new(factory).with_rules_rebuild_port(port.clone());

        manager
            .get_or_build_task("conv-rules-fail", make_options("conv-rules-fail"))
            .await
            .unwrap();
        let mut options = make_options("conv-rules-fail");
        options.runtime_capabilities.assistant_rules_revision = Some(3);
        let kept = manager.get_or_build_task("conv-rules-fail", options).await;
        assert!(
            kept.is_ok(),
            "a failed rules rebuild must keep serving the previous runtime"
        );
        assert_eq!(builds.load(Ordering::SeqCst), 2);
        assert_eq!(
            kills.load(Ordering::SeqCst),
            0,
            "the old runtime must not be killed when the new build fails"
        );
        let outcomes = port.outcomes.lock().unwrap();
        assert_eq!(outcomes.len(), 1);
        assert!(!outcomes[0].success);
        assert_eq!(outcomes[0].revision, 3);
        assert!(
            outcomes[0]
                .error
                .as_deref()
                .is_some_and(|error| error.contains("rules build failed"))
        );
    }

    fn manager_with_broadcaster(broadcaster: Arc<RecordingRuntimeBroadcaster>) -> WorkerTaskManagerImpl {
        let factory: AgentFactory = Arc::new(|opts: BuildTaskOptions| {
            async move { Ok(mock_instance(MockAgent::new(opts.conversation_id(), None))) }.boxed()
        });
        WorkerTaskManagerImpl::new(factory).with_broadcaster(broadcaster)
    }
    // REQ-024: a NEW conversation must not announce "restoring"; only an
    // in-process rebuild after the runtime was reclaimed does.
    #[tokio::test]
    async fn first_build_is_silent_and_idle_rebuild_emits_restoring_then_ready() {
        let recorder = Arc::new(RecordingRuntimeBroadcaster::default());
        let manager = manager_with_broadcaster(recorder.clone());

        manager
            .get_or_build_task("conv-rebuild", make_options("conv-rebuild"))
            .await
            .unwrap();
        assert!(recorder.events.lock().unwrap().is_empty(), "first build must be silent");

        manager
            .kill("conv-rebuild", Some(AgentKillReason::IdleTimeout))
            .unwrap();
        manager
            .get_or_build_task("conv-rebuild", make_options("conv-rebuild"))
            .await
            .unwrap();

        let restoring = recorder.named(CONVERSATION_RUNTIME_RESTORING_EVENT);
        let ready = recorder.named(CONVERSATION_RUNTIME_READY_EVENT);
        assert_eq!(restoring.len(), 1, "one restoring frame per rebuild");
        assert_eq!(ready.len(), 1, "one ready frame per rebuild");
        assert_eq!(restoring[0].data["conversation_id"], "conv-rebuild");
        assert_eq!(restoring[0].data["phase"], "restoring");
        assert_eq!(
            restoring[0].data["user_id"], "user-1",
            "lifecycle events must carry data.user_id for the WS bridge"
        );
        assert!(restoring[0].data.get("elapsed_ms").is_none());
        assert_eq!(ready[0].data["phase"], "ready");
        assert_eq!(ready[0].data["user_id"], "user-1");
        assert!(ready[0].data["elapsed_ms"].is_u64());
        // One lock for both positions: a second `.lock()` in the same
        // expression would deadlock on the first guard (std Mutex, not reentrant).
        let events = recorder.events.lock().unwrap();
        let restoring_at = events
            .iter()
            .position(|event| event.name == CONVERSATION_RUNTIME_RESTORING_EVENT);
        let ready_at = events
            .iter()
            .position(|event| event.name == CONVERSATION_RUNTIME_READY_EVENT);
        assert!(restoring_at < ready_at, "restoring must precede ready");
        drop(events);
    }

    // REQ-024: a failed rebuild emits no "ready" — the UI must not claim the
    // runtime is available when the factory errored.
    #[tokio::test]
    async fn failed_rebuild_emits_restoring_but_never_ready() {
        let recorder = Arc::new(RecordingRuntimeBroadcaster::default());
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fail_for_factory = Arc::clone(&fail);
        let factory: AgentFactory = Arc::new(move |opts: BuildTaskOptions| {
            let should_fail = fail_for_factory.load(std::sync::atomic::Ordering::SeqCst);
            async move {
                if should_fail {
                    Err(AgentError::internal("factory failed"))
                } else {
                    Ok(mock_instance(MockAgent::new(opts.conversation_id(), None)))
                }
            }
            .boxed()
        });
        let manager = WorkerTaskManagerImpl::new(factory).with_broadcaster(recorder.clone());

        manager
            .get_or_build_task("conv-fail", make_options("conv-fail"))
            .await
            .unwrap();
        manager.kill("conv-fail", Some(AgentKillReason::IdleTimeout)).unwrap();
        fail.store(true, std::sync::atomic::Ordering::SeqCst);

        assert!(
            manager
                .get_or_build_task("conv-fail", make_options("conv-fail"))
                .await
                .is_err()
        );
        assert_eq!(recorder.named(CONVERSATION_RUNTIME_RESTORING_EVENT).len(), 1);
        assert!(
            recorder.named(CONVERSATION_RUNTIME_READY_EVENT).is_empty(),
            "a failed rebuild must not announce readiness"
        );
    }

    // REQ-024: concurrent callers share one OnceCell initialisation, so a
    // rebuild emits exactly one restoring/ready pair.
    #[tokio::test]
    async fn concurrent_rebuild_emits_a_single_lifecycle_pair() {
        let recorder = Arc::new(RecordingRuntimeBroadcaster::default());
        let manager = Arc::new(manager_with_broadcaster(recorder.clone()));
        manager
            .get_or_build_task("conv-race", make_options("conv-race"))
            .await
            .unwrap();
        manager.kill("conv-race", Some(AgentKillReason::IdleTimeout)).unwrap();

        let mut waits = Vec::new();
        for _ in 0..4 {
            let manager = Arc::clone(&manager);
            waits.push(tokio::spawn(async move {
                manager
                    .get_or_build_task("conv-race", make_options("conv-race"))
                    .await
                    .map(|_| ())
            }));
        }
        for wait in waits {
            wait.await.unwrap().unwrap();
        }

        assert_eq!(recorder.named(CONVERSATION_RUNTIME_RESTORING_EVENT).len(), 1);
        assert_eq!(recorder.named(CONVERSATION_RUNTIME_READY_EVENT).len(), 1);
    }
    #[derive(Default)]
    struct RecordingRulesRebuildPort {
        outcomes: std::sync::Mutex<Vec<AssistantRulesRebuildOutcome>>,
    }

    #[async_trait::async_trait]
    impl AssistantRulesRebuildPort for RecordingRulesRebuildPort {
        async fn on_rules_rebuild(&self, outcome: AssistantRulesRebuildOutcome) {
            self.outcomes.lock().unwrap().push(outcome);
        }
    }

    fn options_with_rules_revision(conversation_id: &str, revision: u64) -> BuildTaskOptions {
        let mut options = make_options(conversation_id);
        options.runtime_capabilities.assistant_rules_revision = Some(revision);
        options
    }

    // REQ-025: a newer rules revision rebuilds build-first and swaps the runtime
    // only after the new instance exists.
    #[tokio::test]
    async fn rules_revision_rebuild_swaps_after_building_and_reports_success() {
        let recorder = Arc::new(RecordingRulesRebuildPort::default());
        let factory: AgentFactory = Arc::new(|opts: BuildTaskOptions| {
            async move { Ok(mock_instance(MockAgent::new(opts.conversation_id(), None))) }.boxed()
        });
        let manager = WorkerTaskManagerImpl::new(factory).with_rules_rebuild_port(recorder.clone());

        let first = manager
            .get_or_build_task("conv-rules", options_with_rules_revision("conv-rules", 1))
            .await
            .unwrap();
        let replaced = manager
            .get_or_build_task("conv-rules", options_with_rules_revision("conv-rules", 2))
            .await
            .unwrap();

        assert!(
            !same_mock(&first, &replaced),
            "the rebuilt runtime must replace the old one"
        );
        assert!(same_mock(&replaced, &manager.get_task("conv-rules").unwrap()));
        let outcomes = recorder.outcomes.lock().unwrap();
        assert_eq!(
            outcomes.len(),
            2,
            "fresh build reported revision 1; the rebuild reported revision 2"
        );
        assert!(outcomes[0].success);
        assert_eq!(outcomes[0].revision, 1);
        assert_eq!(outcomes[0].user_id, "user-1");
        assert!(outcomes[1].success);
        assert_eq!(outcomes[1].revision, 2);
    }

    // REQ-025: a failed rebuild keeps the old runtime and reports the failure —
    // the turn continues on the previous rules instead of failing.
    #[tokio::test]
    async fn failed_rules_rebuild_keeps_the_previous_runtime() {
        let recorder = Arc::new(RecordingRulesRebuildPort::default());
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fail_for_factory = Arc::clone(&fail);
        let factory: AgentFactory = Arc::new(move |opts: BuildTaskOptions| {
            let should_fail = fail_for_factory.load(std::sync::atomic::Ordering::SeqCst);
            async move {
                if should_fail {
                    Err(AgentError::internal("rules build failed"))
                } else {
                    Ok(mock_instance(MockAgent::new(opts.conversation_id(), None)))
                }
            }
            .boxed()
        });
        let manager = WorkerTaskManagerImpl::new(factory).with_rules_rebuild_port(recorder.clone());

        let first = manager
            .get_or_build_task("conv-rules-fail", options_with_rules_revision("conv-rules-fail", 1))
            .await
            .unwrap();
        fail.store(true, std::sync::atomic::Ordering::SeqCst);
        let served = manager
            .get_or_build_task("conv-rules-fail", options_with_rules_revision("conv-rules-fail", 2))
            .await
            .expect("the turn must continue on the previous runtime");

        assert!(same_mock(&first, &served), "the old runtime must keep serving");
        assert!(same_mock(&served, &manager.get_task("conv-rules-fail").unwrap()));
        let outcomes = recorder.outcomes.lock().unwrap();
        assert_eq!(
            outcomes.len(),
            2,
            "fresh build reported revision 1; the failed rebuild reported revision 2"
        );
        assert!(outcomes[0].success, "fresh build applies revision 1");
        assert_eq!(outcomes[0].revision, 1);
        assert!(!outcomes[1].success);
        assert_eq!(outcomes[1].revision, 2);
        assert!(
            outcomes[1]
                .error
                .as_deref()
                .unwrap_or_default()
                .contains("rules build failed")
        );
    }

    // P5-1612: a fresh build (no runtime existed: restart / idle kill / lazy
    // attach) still reports the revision it was built with, so `pending` is
    // cleared and `conversation.assistantRulesApplied` is broadcast; an
    // existing runtime with the same revision reports nothing again.
    #[tokio::test]
    async fn fresh_build_with_rules_revision_reports_once_and_same_revision_does_not_report_again() {
        let builds = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let builds_for_factory = Arc::clone(&builds);
        let factory: AgentFactory = Arc::new(move |opts: BuildTaskOptions| {
            let builds = Arc::clone(&builds_for_factory);
            async move {
                builds.fetch_add(1, Ordering::SeqCst);
                Ok(mock_instance(MockAgent::new(opts.conversation_id(), None)))
            }
            .boxed()
        });
        let recorder = Arc::new(RecordingRulesRebuildPort::default());
        let manager = WorkerTaskManagerImpl::new(factory).with_rules_rebuild_port(recorder.clone());

        manager
            .get_or_build_task("conv-fresh-rules", options_with_rules_revision("conv-fresh-rules", 1))
            .await
            .unwrap();
        {
            let outcomes = recorder.outcomes.lock().unwrap();
            assert_eq!(
                outcomes.len(),
                1,
                "a fresh build with a rules revision must report it once"
            );
            assert!(outcomes[0].success);
            assert_eq!(outcomes[0].revision, 1);
            assert_eq!(outcomes[0].conversation_id, "conv-fresh-rules");
            assert_eq!(outcomes[0].user_id, "user-1");
        }

        manager
            .get_or_build_task("conv-fresh-rules", options_with_rules_revision("conv-fresh-rules", 1))
            .await
            .unwrap();
        assert_eq!(builds.load(Ordering::SeqCst), 1, "same revision reuses the runtime");
        assert_eq!(
            recorder.outcomes.lock().unwrap().len(),
            1,
            "an existing runtime with the same revision must not report again"
        );
    }

    // P5-1612: a fresh build without a persisted revision has nothing to report.
    #[tokio::test]
    async fn fresh_build_without_rules_revision_does_not_report() {
        let recorder = Arc::new(RecordingRulesRebuildPort::default());
        let manager = make_manager().with_rules_rebuild_port(recorder.clone());
        manager
            .get_or_build_task("conv-fresh-no-rules", make_options("conv-fresh-no-rules"))
            .await
            .unwrap();
        assert!(
            recorder.outcomes.lock().unwrap().is_empty(),
            "a fresh build without a rules revision must not report"
        );
    }
}
