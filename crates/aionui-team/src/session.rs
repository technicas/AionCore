use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use aionui_ai_agent::IWorkerTaskManager;
use aionui_api_types::{
    TeamAgentRuntimeStatus, TeamAutonomyBudget, TeamChildTurnPayload, TeamContextResetNotice,
    TeamContextResetRuntimeStatus, TeamInterruptAgentResponse, TeamInterruptOutcome, TeamLongRunGuidanceNotice,
    TeamMessageEnqueueStatus, TeamQueuedPolicy, TeamRunAckResponse, TeamRunStatus, TeamRunTargetRole,
    TeamSlotWorkPayload, TeamToolTransport,
};
use aionui_common::{AgentKillReason, ConversationStatus, TimestampMs, generate_id};
use aionui_db::ITeamRepository;
use aionui_realtime::EventBroadcaster;
use tokio::sync::Notify;
use tracing::{info, warn};

use crate::autonomy::{format_budget_minutes, format_utc_minute};
use crate::error::TeamError;
use crate::event_loop::EventLoopRegistry;
use crate::events::{TEAM_CHILD_TURN_CANCELLED_EVENT, TEAM_CHILD_TURN_STEERED_EVENT, TeamEventEmitter};
use crate::mailbox::Mailbox;
use crate::mcp::{TeamMcpServer, TeamMcpStdioConfig};
use crate::ports::ActiveTurnProbe;

/// P5-251 (BUG-086): team-side view of the conversation runtime. The agent
/// pump drives `IAgentTask::status()` off EVERY turn's boundaries, including
/// the CLI-initiated (orphan) turns the scheduler never starts, so this is the
/// only reliable "is the member executing right now" signal for the status
/// outlets.
struct TaskStatusProbe {
    tasks: Arc<dyn IWorkerTaskManager>,
}

impl TaskStatusProbe {
    fn new(tasks: Arc<dyn IWorkerTaskManager>) -> Self {
        Self { tasks }
    }
}

impl ActiveTurnProbe for TaskStatusProbe {
    fn is_turn_active(&self, conversation_id: &str) -> bool {
        matches!(
            self.tasks.get_task(conversation_id).and_then(|task| task.status()),
            Some(ConversationStatus::Running)
        )
    }

    /// BUG-193: a conversation is busy while a turn is running OR while it
    /// still has live background work (background tasks outlive their
    /// launching turn by design; see `IAgentTask::live_background_tasks`).
    fn is_conversation_busy(&self, conversation_id: &str) -> bool {
        let Some(task) = self.tasks.get_task(conversation_id) else {
            return false;
        };
        task.status() == Some(ConversationStatus::Running) || task.live_background_tasks() > 0
    }
}
use crate::member_runtime::{
    AttachLease, AttachOutcome, BeginRemove, MemberRuntimeFailure, MemberRuntimeRegistry, MemberRuntimeSnapshot,
    ReserveAttach,
};
use crate::message_projection::{
    TeamMessageProjection, TeamProjectionMessageStore, TeamProjectionRequest, TeamProjectionSource, teammate_dedupe_key,
};
use crate::ports::{
    AgentTurnCancellationPort, AgentTurnExecutionPort, AgentTurnRequest, AgentTurnSource, NativeSlashCommandPort,
    NoopNativeSlashCommandPort, SlashCommandRecognition, SteerTurnOutcome,
};
use crate::prompt_dump::{TeamPromptDumpConfig, TeamWakePromptDump, dump_team_wake_prompt};
use crate::prompts::{
    WakeTaskBoardMode, build_lead_prompt_for_transport, build_teammate_prompt_for_transport,
    build_wake_payload_with_board, render_task_board_summary_for,
};
use crate::provisioning::PersistSpawnedAgentRequest;
use crate::scheduler::{TeammateManager, normalize_name};
use crate::service::TeamSessionService;
use crate::task_board::TaskBoard;
use crate::team_mentions::{build_team_mentions_block, insert_team_mentions_block, validate_mentions};
use crate::team_run::{TeamRunManager, target_role_for};
use crate::types::{MailboxMessage, MailboxMessageType, TaskStatus, Team, TeamAgent, TeammateRole, TeammateStatus};
use crate::work_coordinator::{
    CausalBinding, CommitResult, EnqueueCommit, EnqueueDisposition, EnqueueLease, EnqueueRequest,
    MAX_MESSAGE_DELIVERY_FAILURES, MESSAGE_ACCEPT_BUSY_MAX_DEFER, MessageAcceptState, ObserveMessagesResult,
    ReconcileDecision, RuntimeConstraint, SlotWorkCoordinator, WorkBatch,
};
use crate::work_source::WorkSource;

/// Input for the wake path. Produced by [`TeamSession::compute_wake_input`],
/// consumed by D7b's `send_message` / `send_message_to_agent` (not implemented
/// in D7a). `first_message` includes the role prompt on cold starts.
#[derive(Debug, Clone)]
pub struct WakeInput {
    pub conversation_id: String,
    pub first_message: String,
    /// Unread mailbox rows used to build `first_message`. Returned so the
    /// caller can mirror non-user senders into the target agent's conversation
    /// as left bubbles (matches AionUi `TeammateManager.wake()`). These are
    /// **not** yet marked as read — the caller must call
    /// `mailbox.mark_read_batch` after successful delivery.
    pub unread: Vec<crate::types::MailboxMessage>,
    /// Role of the wake target.
    pub agent_role: TeammateRole,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentMessageQueueResult {
    pub team_run_id: Option<String>,
    pub target: TeamSlotWorkPayload,
    /// Mailbox row id of the delivered message (REQ-026 correlation id).
    pub mailbox_message_id: Option<String>,
    /// BUG-046: the message was folded into the target's already-running turn
    /// instead of being queued; `active_turn_id` names that turn.
    pub steered: bool,
    pub active_turn_id: Option<String>,
}

/// BUG-046: cancels an in-flight steer claim if the delivery future is dropped
/// (client disconnect / task abort) before the intent is settled. A `Steering`
/// intent must never be orphaned outside the queue.
struct SteerAbortGuard {
    coordinator: Arc<SlotWorkCoordinator>,
    intent_id: String,
    armed: bool,
}

impl Drop for SteerAbortGuard {
    fn drop(&mut self) {
        if self.armed {
            self.coordinator.abort_steer(&self.intent_id);
        }
    }
}

/// Result of a `team_read_messages` peek: the unread rows plus the batch that
/// owned the slot's turn at read time. `batch_id` is `None` when no turn was
/// active (for example a CLI-driven read outside a turn), in which case nothing
/// can be acknowledged and every row simply stays unread.
#[derive(Debug, Clone)]
pub(crate) struct AgentInboxPeek {
    pub(crate) messages: Vec<MailboxMessage>,
    pub(crate) batch_id: Option<String>,
}

pub(crate) enum PrepareBatchResult {
    Execute { batch: Box<WorkBatch>, input: WakeInput },
    SettleSignals { intent_ids: Vec<String> },
    WaitingForCompletion,
    Blocked,
    Quiescent,
}

/// Input for [`TeamSession::spawn_agent`]. Populated by the lead agent when
/// it calls the `spawn_agent` MCP tool.
#[derive(Debug, Clone)]
pub struct SpawnAgentRequest {
    pub name: String,
    pub assistant_id: Option<String>,
}

/// REQ-057 Q9: budget snapshot carried into the next `## Auto Continue`
/// prompt so each scheduled turn can state the remaining wall clock, turns,
/// and stop conditions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AutoContinueNotice {
    pub long_running: bool,
    pub remaining_ms: TimestampMs,
    pub remaining_turns: u32,
    pub max_turns: u32,
    pub max_wall_clock_hours: u32,
    pub wall_clock_deadline: Option<TimestampMs>,
}

/// REQ-057: outcome of a pending long-running request as decided by the user.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LongRunningDecision {
    Approved {
        decided_at: TimestampMs,
        budget: TeamAutonomyBudget,
        remaining_turns: u32,
    },
    Declined {
        decided_at: TimestampMs,
    },
}

pub struct TeamSession {
    team: Team,
    scheduler: Arc<TeammateManager>,
    mailbox: Arc<Mailbox>,
    task_board: Arc<TaskBoard>,
    mcp_server: TeamMcpServer,
    backend_binary_path: Arc<PathBuf>,
    task_manager: Arc<dyn IWorkerTaskManager>,
    turn_port: Arc<dyn AgentTurnExecutionPort>,
    cancellation_port: Arc<dyn AgentTurnCancellationPort>,
    projection_store: Arc<dyn TeamProjectionMessageStore>,
    /// Recognizes whether a user message is a native backend slash command
    /// (ELECTRON-3RN). Defaults to a no-op recognizer (every message is ordinary
    /// text) unless the composition layer injects a real one via
    /// [`TeamSession::with_slash_command_port`].
    slash_command_port: Arc<dyn NativeSlashCommandPort>,
    team_run_manager: Arc<TeamRunManager>,
    work_coordinator: Arc<SlotWorkCoordinator>,
    /// Owner user_id for this team — needed when spawn_agent creates a
    /// new conversation (conversations are scoped per user).
    user_id: String,
    /// Weak upward ref so `spawn_agent` can reach the DB-facing orchestration
    /// in `TeamSessionService` (conversation creation, persisted agent list)
    /// without creating a strong cycle with the session map that owns `self`.
    /// `None` in unit tests that don't exercise the DB path.
    service: Weak<TeamSessionService>,
    /// Used by the wake path to mirror non-user mailbox rows into the target
    /// agent's conversation as left bubbles (AionUi parity: see
    /// `TeammateManager.wake()`'s `teammate_message` emission).
    broadcaster: Arc<dyn EventBroadcaster>,
    /// Per-agent event loop registry. Each agent has a dedicated tokio task
    /// that drains its mailbox whenever notified.
    event_loops: Arc<EventLoopRegistry>,
    /// Per-member runtime lifecycle for this exact session incarnation.
    /// Created once with a fresh generation, seeded before publication, read
    /// by dynamic attach/reconcile operations, and permanently stopped before
    /// bridge/event-loop shutdown. A generation is never reused by another
    /// `TeamSession`, even for the same team id.
    member_runtimes: Arc<MemberRuntimeRegistry>,
    prompt_dump: TeamPromptDumpConfig,
    /// Set after the session lifecycle performs its system recovery mailbox scan.
    /// Written by `try_start_recovery_drain` and read by later scan attempts so
    /// ordinary event-loop notifications cannot repeatedly create recovery runs.
    /// Reset only by constructing a fresh `TeamSession` during a new restore,
    /// reconnect, or explicit re-ensure lifecycle.
    recovery_scan_completed: AtomicBool,
    /// REQ-026 acceptance watchdog timings. Consts by default; atomics so
    /// tests can shrink them instead of sleeping a minute.
    accept_timeout_ms: AtomicU64,
    accept_retry_window_ms: AtomicU64,
    /// BUG-192: cumulative busy-deferral cap for the accept watchdog.
    accept_busy_max_defer_ms: AtomicU64,
    /// BUG-048: `updated_at` of a task immediately after its bound message
    /// promoted it to `in_progress`. At turn completion an unchanged value means
    /// the model never updated the task; this baseline is recorded at promotion
    /// time because comparing against the turn-start timestamp is ambiguous
    /// (promotion itself bumps `updated_at`).
    task_promoted_updated_at: Mutex<HashMap<String, TimestampMs>>,
    /// BUG-048: task ids whose single execution retry has already been used.
    task_execution_retried: Mutex<HashSet<String>>,
    /// BUG-048: enforce the execution check. On by default; an incident can
    /// disable it without a code revert (tests use the same switch).
    task_execution_enforced: AtomicBool,
    /// REQ-055: wakes the per-team autonomy watchdog for an immediate
    /// evaluation after a lead turn ends (instead of waiting for the 30s tick).
    autonomy_notify: Arc<Notify>,
    /// REQ-055: last lead-turn terminal observed by the event loop, consumed
    /// by the autonomy watchdog.
    last_autonomy_terminal: Mutex<Option<crate::autonomy::AutonomyTurnTerminal>>,
    /// REQ-055/REQ-057: budget snapshot for the next AutoContinue batch
    /// (set by the autonomy watchdog, consumed by the wake payload).
    auto_continue_notice: Mutex<Option<AutoContinueNotice>>,
    /// P5-1152: last logged team-busy deferral signature (slot:reasons), used
    /// by the watchdog to log deferred/resumed transitions once.
    autonomy_busy_signature: Mutex<Option<String>>,
}

impl TeamSession {
    #[allow(clippy::too_many_arguments)]
    pub async fn start(
        team: Team,
        repo: Arc<dyn ITeamRepository>,
        broadcaster: Arc<dyn EventBroadcaster>,
        backend_binary_path: Arc<PathBuf>,
        task_manager: Arc<dyn IWorkerTaskManager>,
        turn_port: Arc<dyn AgentTurnExecutionPort>,
        cancellation_port: Arc<dyn AgentTurnCancellationPort>,
        projection_store: Arc<dyn TeamProjectionMessageStore>,
        user_id: String,
        service: Weak<TeamSessionService>,
    ) -> Result<Self, TeamError> {
        Self::start_with_prompt_dump(
            team,
            repo,
            broadcaster,
            backend_binary_path,
            task_manager,
            turn_port,
            cancellation_port,
            projection_store,
            user_id,
            service,
            TeamPromptDumpConfig::disabled(),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn start_with_prompt_dump(
        team: Team,
        repo: Arc<dyn ITeamRepository>,
        broadcaster: Arc<dyn EventBroadcaster>,
        backend_binary_path: Arc<PathBuf>,
        task_manager: Arc<dyn IWorkerTaskManager>,
        turn_port: Arc<dyn AgentTurnExecutionPort>,
        cancellation_port: Arc<dyn AgentTurnCancellationPort>,
        projection_store: Arc<dyn TeamProjectionMessageStore>,
        user_id: String,
        service: Weak<TeamSessionService>,
        prompt_dump: TeamPromptDumpConfig,
    ) -> Result<Self, TeamError> {
        // Single emitter shared by mailbox, task board, and the run manager so
        // all team events reuse the same team-scoped subscription/delivery.
        let emitter = Arc::new(TeamEventEmitter::new(
            team.id.clone(),
            user_id.clone(),
            broadcaster.clone(),
        ));
        let mailbox = Arc::new(Mailbox::new_for_user(repo.clone(), user_id.clone()).with_events(emitter.clone()));
        let task_board = Arc::new(TaskBoard::new_for_user(repo, user_id.clone()).with_events(emitter.clone()));
        let member_runtimes = Arc::new(MemberRuntimeRegistry::new(generate_id()));
        let team_run_manager = Arc::new(TeamRunManager::new(team.id.clone(), emitter.clone()));
        let work_coordinator = Arc::new(SlotWorkCoordinator::new(
            team.id.clone(),
            member_runtimes.generation().to_owned(),
            team_run_manager.clone(),
        ));

        let scheduler = Arc::new(TeammateManager::with_active_turn_probe(
            team.id.clone(),
            user_id.clone(),
            &team.agents,
            mailbox.clone(),
            task_board.clone(),
            broadcaster.clone(),
            Some(Arc::new(TaskStatusProbe::new(task_manager.clone()))),
        ));

        let auth_token = aionui_common::generate_id();
        let mcp_server = TeamMcpServer::start_with_prompt_dump(
            auth_token,
            scheduler.clone(),
            team.id.clone(),
            broadcaster.clone(),
            service.clone(),
            Some(prompt_dump.clone()),
        )
        .await?;

        let event_loops = Arc::new(EventLoopRegistry::new());

        info!(
            team_id = %team.id,
            port = mcp_server.port(),
            "TeamSession started"
        );

        Ok(Self {
            team,
            scheduler,
            mailbox,
            task_board,
            mcp_server,
            backend_binary_path,
            task_manager,
            turn_port,
            cancellation_port,
            projection_store,
            slash_command_port: Arc::new(NoopNativeSlashCommandPort),
            team_run_manager,
            work_coordinator,
            user_id,
            service,
            broadcaster,
            event_loops,
            member_runtimes,
            prompt_dump,
            recovery_scan_completed: AtomicBool::new(false),
            accept_timeout_ms: AtomicU64::new(crate::work_coordinator::MESSAGE_ACCEPT_TIMEOUT.as_millis() as u64),
            accept_retry_window_ms: AtomicU64::new(
                crate::work_coordinator::MESSAGE_ACCEPT_RETRY_WINDOW.as_millis() as u64
            ),
            accept_busy_max_defer_ms: AtomicU64::new(MESSAGE_ACCEPT_BUSY_MAX_DEFER.as_millis() as u64),
            task_promoted_updated_at: Mutex::new(HashMap::new()),
            task_execution_retried: Mutex::new(HashSet::new()),
            task_execution_enforced: AtomicBool::new(true),
            autonomy_notify: Arc::new(Notify::new()),
            last_autonomy_terminal: Mutex::new(None),
            auto_continue_notice: Mutex::new(None),
            autonomy_busy_signature: Mutex::new(None),
        })
    }

    /// Inject the composition-layer slash-command recognizer. Called once right
    /// after `start*` so live team sessions recognize native backend commands;
    /// omitted in unit tests that don't exercise recognition (the no-op default
    /// keeps behaviour identical to the pre-fix wrapped-wake path).
    #[must_use]
    pub fn with_slash_command_port(mut self, port: Arc<dyn NativeSlashCommandPort>) -> Self {
        self.slash_command_port = port;
        self
    }

    pub fn team_id(&self) -> &str {
        &self.team.id
    }

    /// REQ-055/REQ-057: record the budget snapshot for the next AutoContinue
    /// batch (set by the autonomy watchdog just before enqueueing).
    pub(crate) fn set_auto_continue_notice(&self, notice: AutoContinueNotice) {
        if let Ok(mut slot) = self.auto_continue_notice.lock() {
            *slot = Some(notice);
        }
    }

    pub(crate) fn clear_auto_continue_notice(&self) {
        if let Ok(mut slot) = self.auto_continue_notice.lock() {
            *slot = None;
        }
    }

    fn take_auto_continue_notice(&self) -> Option<AutoContinueNotice> {
        self.auto_continue_notice.lock().ok().and_then(|mut slot| slot.take())
    }

    /// REQ-057: guide the lead after the user approves or declines a
    /// long-running request. Writes a `team_system` mailbox row, projects it
    /// into the lead conversation, then wakes the lead with that mailbox row
    /// bound to the work item. Skips (with a warn) when the team has no lead.
    pub(crate) async fn notify_long_running_decision(&self, decision: LongRunningDecision) -> Result<(), TeamError> {
        let Some((lead_slot_id, lead_conversation_id)) = self.lead_slot_conversation().await else {
            warn!(
                team_id = %self.team.id,
                "long-running decision notice skipped: no lead agent in session"
            );
            return Ok(());
        };
        let notice = long_run_guidance_notice(decision);
        let (content, summary) = long_running_decision_message(decision);
        let message = self
            .mailbox
            .write(
                &self.team.id,
                &lead_slot_id,
                "team_system",
                MailboxMessageType::Message,
                &content,
                Some(summary),
            )
            .await?;
        let message_id = message.id;
        self.project_team_system_message(
            &lead_slot_id,
            &lead_conversation_id,
            &message_id,
            &content,
            Some(&notice),
        )
        .await;
        self.enqueue_system_work(
            &lead_slot_id,
            WorkSource::LongRunningDecision,
            Some(message_id.clone()),
            None,
        )
        .await?;
        info!(
            team_id = %self.team.id,
            lead_slot_id = %lead_slot_id,
            mailbox_message_id = %message_id,
            "long-running decision guidance delivered to lead"
        );
        Ok(())
    }

    /// REQ-055: wake the autonomy watchdog for an immediate evaluation.
    pub(crate) fn notify_autonomy_eval(&self) {
        self.autonomy_notify.notify_one();
    }

    pub(crate) fn autonomy_notify(&self) -> &Arc<Notify> {
        &self.autonomy_notify
    }

    /// REQ-055: event loop reports a finished batch so the watchdog can
    /// update progress/budget and schedule the next step.
    pub(crate) fn record_autonomy_turn_terminal(&self, terminal: crate::autonomy::AutonomyTurnTerminal) {
        if let Ok(mut slot) = self.last_autonomy_terminal.lock() {
            *slot = Some(terminal);
        }
        self.autonomy_notify.notify_one();
    }

    pub(crate) fn take_autonomy_terminal(&self) -> Option<crate::autonomy::AutonomyTurnTerminal> {
        self.last_autonomy_terminal.lock().ok().and_then(|mut slot| slot.take())
    }

    /// P5-1152: swap the last logged team-busy deferral signature, returning
    /// the previous value so the watchdog logs deferred/resumed transitions
    /// only when the signature actually changes.
    pub(crate) fn swap_autonomy_busy_signature(&self, next: Option<String>) -> Option<String> {
        let mut slot = self
            .autonomy_busy_signature
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        std::mem::replace(&mut *slot, next)
    }

    /// REQ-055: enqueue one auto-continue turn for the lead slot. No mailbox
    /// row is written; the wake payload is built from the task board.
    pub(crate) async fn enqueue_auto_continue(&self) -> Result<Option<String>, TeamError> {
        let lead_slot_id = self
            .scheduler
            .find_lead_slot_id()
            .await
            .ok_or_else(|| TeamError::AgentNotFound("no lead agent in team".into()))?;
        self.ensure_member_runtime_lazy(&lead_slot_id, false).await?;
        self.enqueue_system_work(&lead_slot_id, WorkSource::AutoContinue, None, None)
            .await
    }

    /// REQ-055: `(slot_id, conversation_id)` of the team lead, if present.
    pub(crate) async fn lead_slot_conversation(&self) -> Option<(String, String)> {
        let lead_slot_id = self.scheduler.find_lead_slot_id().await?;
        let agent = self.scheduler.get_agent(&lead_slot_id).await.ok()?;
        Some((lead_slot_id, agent.conversation_id))
    }

    pub fn user_id(&self) -> &str {
        &self.user_id
    }

    pub fn scheduler(&self) -> &Arc<TeammateManager> {
        &self.scheduler
    }

    /// #4269: switch the live team's leader.
    ///
    /// The caller has already persisted the new roster; this updates the
    /// in-memory slots, leaves both leaders a `team_system` mailbox note (the
    /// new one with the current roster; also projected into each chat), and
    /// wakes both slots: a dormant new leader is lazily attached and both event
    /// loops are notified via a `TeamMembershipChanged` system enqueue so each
    /// consumes its unread notice and re-armed role prompt. Validation and the
    /// mailbox writes happen before any role swap so a failure leaves the live
    /// scheduler on the old leader (P5-724 L1).
    pub(crate) async fn set_leader(&self, slot_id: &str) -> Result<TeamAgent, TeamError> {
        let previous_ids: Vec<String> = self
            .scheduler
            .find_lead_slot_ids()
            .await
            .into_iter()
            .filter(|id| id != slot_id)
            .collect();
        // Validate all involved slots before writing anything or mutating roles,
        // so a failure leaves the live scheduler untouched.
        let target_before = self.scheduler.get_agent(slot_id).await?;
        let mut old_befores = Vec::with_capacity(previous_ids.len());
        for old_id in &previous_ids {
            old_befores.push(self.scheduler.get_agent(old_id).await?);
        }

        let roster = self
            .scheduler
            .list_agents()
            .await
            .iter()
            .map(|agent| {
                let role = if agent.slot_id == slot_id {
                    TeammateRole::Lead
                } else if old_befores.iter().any(|old| old.slot_id == agent.slot_id) {
                    TeammateRole::Teammate
                } else {
                    agent.role
                };
                format!("- {} ({}) — {}", agent.name, agent.slot_id, role)
            })
            .collect::<Vec<_>>()
            .join("\n");
        let content = format!(
            "You are now the leader of team \"{}\". Lead the team, assign work, and keep this roster in mind:\n{roster}",
            self.team.name
        );
        // `team_system` is the membership-change sender used by add/remove and
        // is projected into the chat stream; both leaders see the notice.
        let promoted_notice = self
            .mailbox
            .write(
                &self.team.id,
                &target_before.slot_id,
                "team_system",
                MailboxMessageType::Message,
                &content,
                Some("You are now the team leader"),
            )
            .await?;
        let demoted_notices = {
            let mut notices = Vec::with_capacity(old_befores.len());
            for old_agent in &old_befores {
                let content = format!(
                    "You are no longer the leader of team \"{}\"; {} now leads. Continue as a teammate.",
                    self.team.name, target_before.name
                );
                let notice = self
                    .mailbox
                    .write(
                        &self.team.id,
                        &old_agent.slot_id,
                        "team_system",
                        MailboxMessageType::Message,
                        &content,
                        Some("Leadership changed"),
                    )
                    .await?;
                notices.push((old_agent.clone(), notice));
            }
            notices
        };

        // All slots were validated above and membership mutations are
        // serialized by the service lock. Swap every role atomically: a failure
        // leaves the live scheduler on the old roster, so invalidate (mark read)
        // the notices already written and surface the original error.
        let mut changes = Vec::with_capacity(1 + old_befores.len());
        changes.push((slot_id.to_owned(), TeammateRole::Lead));
        for old_agent in &old_befores {
            changes.push((old_agent.slot_id.clone(), TeammateRole::Teammate));
        }
        let promoted = match self.scheduler.swap_roles(&changes).await {
            Ok(mut updated) => updated.remove(0),
            Err(error) => {
                let mut notice_ids = vec![promoted_notice.id.clone()];
                notice_ids.extend(demoted_notices.iter().map(|(_, notice)| notice.id.clone()));
                if let Err(mark_error) = self.mailbox.mark_read_batch(&self.team.id, &notice_ids).await {
                    warn!(
                        team_id = %self.team.id,
                        slot_id = %slot_id,
                        error = %mark_error,
                        "team leader change failed to invalidate written notices"
                    );
                }
                warn!(
                    team_id = %self.team.id,
                    slot_id = %slot_id,
                    old_leader_slot_ids = ?previous_ids,
                    error = %error,
                    "team leader role swap failed; written notices invalidated"
                );
                return Err(error);
            }
        };

        self.project_team_system_message(
            &promoted.slot_id,
            &promoted.conversation_id,
            &promoted_notice.id,
            &promoted_notice.content,
            None,
        )
        .await;
        for (old_agent, notice) in &demoted_notices {
            self.project_team_system_message(
                &old_agent.slot_id,
                &old_agent.conversation_id,
                &notice.id,
                &notice.content,
                None,
            )
            .await;
        }

        // P5-724 M1: wake the promoted leader and every demoted old leader. A
        // dormant promoted member is attached through the existing lazy-attach
        // path; the system enqueue notifies each event loop (and resumes once a
        // background attach completes). Failures are logged: the role swap is
        // already committed and the unread notices remain for the next wake.
        let mut wakes = vec![(promoted.slot_id.clone(), promoted_notice.id)];
        for (old_agent, notice) in &demoted_notices {
            wakes.push((old_agent.slot_id.clone(), notice.id.clone()));
        }
        for (slot, notice_id) in wakes {
            if let Err(error) = self.ensure_member_runtime_lazy(&slot, false).await {
                warn!(
                    team_id = %self.team.id,
                    slot_id = %slot,
                    error = %error,
                    "team leader change lazy attach failed"
                );
            }
            if let Err(error) = self
                .enqueue_system_work(&slot, WorkSource::TeamMembershipChanged, Some(notice_id), None)
                .await
            {
                warn!(
                    team_id = %self.team.id,
                    slot_id = %slot,
                    error = %error,
                    "team leader change wake enqueue failed"
                );
            }
        }
        Ok(promoted)
    }

    pub fn event_loops(&self) -> &Arc<EventLoopRegistry> {
        &self.event_loops
    }

    pub(crate) fn member_runtimes(&self) -> &Arc<MemberRuntimeRegistry> {
        &self.member_runtimes
    }

    pub(crate) fn generation(&self) -> &str {
        self.member_runtimes.generation()
    }

    pub fn turn_port(&self) -> &Arc<dyn AgentTurnExecutionPort> {
        &self.turn_port
    }

    pub fn cancellation_port(&self) -> &Arc<dyn AgentTurnCancellationPort> {
        &self.cancellation_port
    }

    pub(crate) fn team_event_emitter(&self) -> Arc<TeamEventEmitter> {
        Arc::new(TeamEventEmitter::new(
            self.team.id.clone(),
            self.user_id.clone(),
            self.broadcaster.clone(),
        ))
    }

    pub fn team_run_manager(&self) -> &Arc<TeamRunManager> {
        &self.team_run_manager
    }

    /// BUG-192: shrink the accept watchdog timings in tests.
    #[cfg(test)]
    pub(crate) fn set_accept_watchdog_timings(&self, timeout: Duration, retry_window: Duration, busy_cap: Duration) {
        self.accept_timeout_ms
            .store(timeout.as_millis().max(1) as u64, Ordering::Relaxed);
        self.accept_retry_window_ms
            .store(retry_window.as_millis().max(1) as u64, Ordering::Relaxed);
        self.accept_busy_max_defer_ms
            .store(busy_cap.as_millis().max(1) as u64, Ordering::Relaxed);
    }

    pub(crate) fn work_coordinator(&self) -> &Arc<SlotWorkCoordinator> {
        &self.work_coordinator
    }

    pub fn mcp_stdio_config(&self, slot_id: &str) -> TeamMcpStdioConfig {
        TeamMcpStdioConfig {
            team_id: self.team.id.clone(),
            port: self.mcp_server.port(),
            token: self.mcp_server.auth_token().to_owned(),
            slot_id: slot_id.to_owned(),
            binary_path: self.backend_binary_path.to_string_lossy().into_owned(),
        }
    }

    async fn team_tool_transport_for_agent(&self, agent: &TeamAgent) -> Result<TeamToolTransport, TeamError> {
        let Some(service) = self.service.upgrade() else {
            return Ok(TeamToolTransport::Mcp);
        };
        service.provisioner().team_tool_transport(&self.user_id, agent).await
    }

    pub(crate) async fn prepare_next_batch(&self, slot_id: &str) -> Result<PrepareBatchResult, TeamError> {
        if self.start_pending_mcp_refresh(slot_id) {
            return Ok(PrepareBatchResult::Blocked);
        }
        let agent = self.scheduler.get_agent(slot_id).await?;
        let runtime_constraint = match self.member_runtimes.snapshot(slot_id) {
            MemberRuntimeSnapshot::Absent if self.event_loops.has(slot_id) => RuntimeConstraint::Ready,
            MemberRuntimeSnapshot::Absent => RuntimeConstraint::Starting { operation_id: 0 },
            MemberRuntimeSnapshot::Attaching { operation_id } => RuntimeConstraint::Starting { operation_id },
            MemberRuntimeSnapshot::Ready => RuntimeConstraint::Ready,
            MemberRuntimeSnapshot::Failed { operation_id, failure } => RuntimeConstraint::Failed {
                operation_id,
                classification: failure.classification,
            },
            MemberRuntimeSnapshot::Removing { operation_id } => RuntimeConstraint::Removing { operation_id },
            MemberRuntimeSnapshot::SessionStopped => RuntimeConstraint::SessionStopped,
        };
        let update = self
            .work_coordinator
            .set_runtime_constraint(slot_id, runtime_constraint);
        if !update.terminal_message_ids.is_empty() {
            self.mailbox
                .mark_read_batch(&self.team.id, &update.terminal_message_ids)
                .await?;
        }

        // Only intents already queued before this snapshot are eligible for stale
        // cleanup. A concurrently committed intent may not appear in the snapshot,
        // but must remain claimable for the authoritative post-claim reread below.
        let stale_candidates = self.work_coordinator.mailbox_reconcile_candidates(slot_id);
        let unread_all = self
            .mailbox
            .peek_unread(&self.team.id, slot_id)
            .await?
            .into_iter()
            .filter(|message| message.from_agent_id != slot_id)
            .collect::<Vec<_>>();
        // BUG-146: `IdleNotification` rows are signal-only projections. They
        // never become intents, never join a batch, and never reach a wake
        // prompt; acknowledge them here so they cannot accumulate.
        let (idle_rows, unread): (Vec<_>, Vec<_>) = unread_all
            .into_iter()
            .partition(|message| message.msg_type == MailboxMessageType::IdleNotification);
        if !idle_rows.is_empty() {
            let idle_ids = idle_rows.iter().map(|message| message.id.clone()).collect::<Vec<_>>();
            self.mailbox.mark_read_batch(&self.team.id, &idle_ids).await?;
        }
        let unread_ids = unread.iter().map(|message| message.id.clone()).collect::<Vec<_>>();
        self.work_coordinator.reconcile_mailbox_snapshot(
            slot_id,
            &unread_ids,
            target_role_for(agent.role),
            &stale_candidates,
        );

        match self.work_coordinator.next(slot_id) {
            ReconcileDecision::Claim(batch) => {
                let claimed_rows = match self
                    .mailbox
                    .peek_unread_by_ids(&self.team.id, slot_id, &batch.mailbox_message_ids)
                    .await
                {
                    Ok(rows) => rows,
                    Err(error) => {
                        self.work_coordinator.retry_start(&batch, "batch_mailbox_reread_failed");
                        return Err(error);
                    }
                };
                let mut claimed_by_id = claimed_rows
                    .into_iter()
                    .map(|message| (message.id.clone(), message))
                    .collect::<std::collections::HashMap<_, _>>();
                let claimed_unread = batch
                    .mailbox_message_ids
                    .iter()
                    .filter_map(|message_id| claimed_by_id.remove(message_id))
                    .collect::<Vec<_>>();
                if claimed_unread.len() != batch.mailbox_message_ids.len() {
                    warn!(
                        team_id = %self.team.id,
                        slot_id,
                        batch_id = %batch.batch_id,
                        claimed_count = batch.mailbox_message_ids.len(),
                        found_count = claimed_unread.len(),
                        "team work batch mailbox reread incomplete"
                    );
                    self.work_coordinator
                        .retry_start(&batch, "batch_mailbox_reread_incomplete");
                    return Err(TeamError::InvalidRequest(
                        "claimed team mailbox messages are no longer unread".into(),
                    ));
                }
                let tasks = match self.scheduler.list_tasks().await {
                    Ok(tasks) => tasks,
                    Err(error) => {
                        self.work_coordinator.retry_start(&batch, "batch_prepare_failed");
                        return Err(error);
                    }
                };
                let current_slot_ids = self
                    .scheduler
                    .list_agents()
                    .await
                    .into_iter()
                    .map(|member| member.slot_id)
                    .collect();
                let (first_message, needs_role_prompt) = if batch.is_command {
                    // ELECTRON-3RN: a recognized slash command turn is sent bare —
                    // the turn's first content block is the raw command so the
                    // backend's native slash dispatch (e.g. codex
                    // `route_slash_command` → `thread/compact/start`) matches,
                    // byte-for-byte like a direct-session send (AC9). Skip
                    // `build_wake_payload`'s `## New Messages` wrapping AND the
                    // role-prompt prefix, and do NOT consume `needs_role_prompt` —
                    // it belongs to the next real wake turn (AC2).
                    // P5-601 (BUG-146 follow-up): a command batch carries no
                    // task-board section, so it must not promote a pending board
                    // summary left by an earlier failed non-command prepare.
                    self.scheduler.set_pending_task_board_summary(slot_id, None).await;
                    let command = claimed_unread
                        .first()
                        .map(|message| message.content.clone())
                        .unwrap_or_default();
                    (command, false)
                } else {
                    let needs_role_prompt = self.scheduler.take_needs_role_prompt(slot_id).await;
                    let wake_body = {
                        // BUG-146: the task-board section is diffed against the
                        // last summary committed to this slot's backend context.
                        // It is resent in full on cold start/context reset, when
                        // the rendered board changed, or when the wake carries a
                        // task-assigned notice (the execution contract refers to
                        // the board "listed above").
                        let rendered = render_task_board_summary_for(&agent, &tasks, &current_slot_ids);
                        let has_task_notice = claimed_unread
                            .iter()
                            .any(|message| parse_task_assignment_notice(&message.content).is_some());
                        let force_full = needs_role_prompt || has_task_notice || batch.is_auto_continue;
                        let cached = self.scheduler.task_board_summary_cache(slot_id).await;
                        let changed = cached.as_deref() != Some(rendered.as_str());
                        let include_full = force_full || changed;
                        let mode = if include_full {
                            WakeTaskBoardMode::Full(&rendered)
                        } else {
                            WakeTaskBoardMode::Omitted
                        };
                        let mut body = build_wake_payload_with_board(&agent, &claimed_unread, mode);
                        if batch.is_auto_continue {
                            body.push_str("\n\n## Auto Continue\n");
                            body.push_str(&auto_continue_guidance(self.take_auto_continue_notice()));
                        }
                        self.scheduler
                            .set_pending_task_board_summary(slot_id, include_full.then(|| rendered.clone()))
                            .await;
                        body
                    };
                    let first_message = if needs_role_prompt {
                        let tool_transport = self.team_tool_transport_for_agent(&agent).await?;
                        let role_prompt = match agent.role {
                            TeammateRole::Lead => build_lead_prompt_for_transport(
                                &agent,
                                &self.team.name,
                                &self.scheduler.list_agents().await,
                                &[],
                                tool_transport,
                            ),
                            TeammateRole::Teammate => {
                                let members = self.scheduler.list_agents().await;
                                build_teammate_prompt_for_transport(&agent, &self.team.name, &members, tool_transport)
                            }
                        };
                        format!("{role_prompt}\n\n{wake_body}")
                    } else {
                        wake_body
                    };
                    (first_message, needs_role_prompt)
                };

                match dump_team_wake_prompt(
                    &self.prompt_dump,
                    TeamWakePromptDump {
                        team_id: &self.team.id,
                        slot_id,
                        conversation_id: &agent.conversation_id,
                        role: agent.role,
                        needs_role_prompt,
                        unread_count: claimed_unread.len(),
                        prompt: &first_message,
                    },
                ) {
                    Ok(Some(path)) => tracing::debug!(
                        team_id = %self.team.id,
                        slot_id,
                        path = %path.display(),
                        "team wake prompt dump written"
                    ),
                    Ok(None) => {}
                    Err(error) => warn!(
                        team_id = %self.team.id,
                        slot_id,
                        error = %error,
                        "team wake prompt dump failed"
                    ),
                }

                Ok(PrepareBatchResult::Execute {
                    batch: Box::new(batch),
                    input: WakeInput {
                        conversation_id: agent.conversation_id,
                        first_message,
                        unread: claimed_unread,
                        agent_role: agent.role,
                    },
                })
            }
            ReconcileDecision::SettleSignals(intent_ids) => Ok(PrepareBatchResult::SettleSignals { intent_ids }),
            ReconcileDecision::WaitingForCompletion => Ok(PrepareBatchResult::WaitingForCompletion),
            ReconcileDecision::Blocked(_) => Ok(PrepareBatchResult::Blocked),
            ReconcileDecision::Quiescent => Ok(PrepareBatchResult::Quiescent),
        }
    }

    pub(crate) async fn handle_signal_intents(&self, slot_id: &str, intent_ids: &[String]) {
        if self.work_coordinator.complete_signals(slot_id, intent_ids) != CommitResult::Committed {
            warn!(
                team_id = %self.team.id,
                slot_id,
                intent_count = intent_ids.len(),
                "team signal intents could not be settled"
            );
        }
    }

    /// Handle agent Finish/Error events. Delegates to the scheduler's
    /// `finalize_turn` with no parsed actions (phase1 does not parse the
    /// trailing message for scheduler directives). Returns the leader slot_id
    /// that the caller should re-wake, if any; D7b wires that return value
    /// into the wake path. `is_error` is reserved for future status handling.
    pub async fn on_agent_finish(&self, conversation_id: &str, is_error: bool) -> Result<Option<String>, TeamError> {
        // Dedup: skip if another finish event already claimed this conversation
        // within the 5-second window (W4-D19a).
        if !self.scheduler.begin_finalize(conversation_id) {
            return Ok(None);
        }

        let slot_id = {
            let agents = self.scheduler.list_agents().await;
            agents
                .into_iter()
                .find(|a| a.conversation_id == conversation_id)
                .map(|a| a.slot_id)
                .ok_or_else(|| TeamError::AgentNotFound(format!("no agent with conversation_id={conversation_id}")))?
        };

        // The event loop's `finalize_turn` handles most cases, but
        // `on_agent_finish` remains callable for aionrs resume and test scenarios.
        // `begin_finalize` dedup prevents double finalization.

        if is_error {
            self.scheduler.set_status(&slot_id, TeammateStatus::Error).await?;
        }

        let wake_target = self.scheduler.finalize_turn(&slot_id).await?;

        // Clear the dedup window unconditionally once finalize has run.
        self.scheduler.clear_finalized_turn(conversation_id);

        // Re-wake self if there are still unread messages in mailbox.
        // This handles the case where messages arrived while the agent was
        // working (e.g. shutdown_request). Mirrors Claude's useMailboxBridge:
        // when isLoading becomes false, poll mailbox and submit if non-empty.
        if wake_target.as_deref() != Some(&slot_id) {
            let has_unread = self
                .mailbox
                .has_driving_unread(&self.team.id, &slot_id)
                .await
                .unwrap_or(false);
            if has_unread {
                return Ok(Some(slot_id));
            }
        }

        Ok(wake_target)
    }

    /// Write a user message to the lead's mailbox and trigger a wake.
    ///
    /// Wake failures are logged but **not** propagated (D7b log-not-throw
    /// semantics — see backend-audit §3.5 #46): the mailbox row is already
    /// persisted, so surfacing an error to the HTTP caller would invite a
    /// retry that double-writes the message.
    pub async fn send_message(
        &self,
        content: &str,
        files: Option<Vec<String>>,
    ) -> Result<TeamRunAckResponse, TeamError> {
        self.send_message_with_mentions(content, files, &[]).await
    }

    /// Write a user message to the lead's mailbox and trigger a wake, with an
    /// optional team-member `mentions` list (REQ-027 option A).
    ///
    /// `mentions` are validated against the current team roster and, unless the
    /// message is a recognized native slash command, the agent-facing
    /// `[[AION_TEAM_MENTIONS]]` block is appended to the mailbox/steer content
    /// (the user-visible projection keeps the original `content`).
    pub async fn send_message_with_mentions(
        &self,
        content: &str,
        files: Option<Vec<String>>,
        mentions: &[String],
    ) -> Result<TeamRunAckResponse, TeamError> {
        let lead_slot_id = self
            .scheduler
            .find_lead_slot_id()
            .await
            .ok_or_else(|| TeamError::AgentNotFound("no lead agent in team".into()))?;
        self.enqueue_user_message(&lead_slot_id, TeamRunTargetRole::Lead, content, files, mentions)
            .await
    }

    pub async fn send_message_to_agent(
        &self,
        slot_id: &str,
        content: &str,
        files: Option<Vec<String>>,
    ) -> Result<TeamRunAckResponse, TeamError> {
        self.send_message_to_agent_with_mentions(slot_id, content, files, &[])
            .await
    }

    /// Write a user message to a specific agent's mailbox and trigger a wake,
    /// with an optional team-member `mentions` list (REQ-027 option A; same
    /// validation/injection semantics as [`Self::send_message_with_mentions`]).
    pub async fn send_message_to_agent_with_mentions(
        &self,
        slot_id: &str,
        content: &str,
        files: Option<Vec<String>>,
        mentions: &[String],
    ) -> Result<TeamRunAckResponse, TeamError> {
        let agent = self.scheduler.get_agent(slot_id).await?;
        self.enqueue_user_message(slot_id, target_role_for(agent.role), content, files, mentions)
            .await
    }

    /// Lazily bring up a teammate runtime on delivery. When the slot has no
    /// running event loop, synchronously reserve its attach lease — this flips
    /// the registry snapshot to `Attaching` immediately so both the enqueue ack
    /// (`publish_runtime_constraint` → `Starting{op>0}` → `BlockedRuntimeStarting`)
    /// and `refresh_member_runtime_status` observe `pending`, closing the race
    /// window in spec 5.2 — then spawns the attach in the background.
    ///
    /// No-op when the loop already runs (the post-commit `notify` wakes it) or
    /// when an attach is already in flight (lease dedup keeps concurrent
    /// deliveries to a single attach).
    async fn ensure_member_runtime_lazy(&self, slot_id: &str, notify_leader_on_failure: bool) -> Result<(), TeamError> {
        if self.event_loops.has(slot_id) {
            return Ok(());
        }
        // A live service + published session are required to actually run the
        // background attach. Resolve them BEFORE reserving so we never leave a
        // dangling `Attaching` lease (e.g. unit tests without a service, or a
        // shutting-down service) that would corrupt the runtime snapshot.
        let Some(service) = self.service.upgrade() else {
            return Ok(());
        };
        let Some(captured) = service.capture_published_session(self) else {
            return Ok(());
        };
        let reservation = self.member_runtimes.reserve_attach(slot_id, false);
        if matches!(reservation, ReserveAttach::Start(_)) {
            let agent = self.scheduler.get_agent(slot_id).await?;
            service.broadcast_agent_runtime_status(
                self.user_id(),
                &self.team.id,
                &agent,
                TeamAgentRuntimeStatus::Pending,
                None,
            );
            info!(
                team_id = %self.team.id,
                slot_id,
                trigger = if notify_leader_on_failure { "agent" } else { "human" },
                "team member lazy runtime wakeup triggered"
            );
            spawn_attach_agent_process_bg(
                service,
                captured,
                self.user_id.clone(),
                agent,
                self.task_manager.clone(),
                reservation,
                notify_leader_on_failure,
            );
        }
        Ok(())
    }

    /// BUG-046: after a message is committed to a BUSY slot, try to fold it into
    /// the target conversation's RUNNING turn instead of waiting for the active
    /// batch to finish.
    ///
    /// This runs at ENQUEUE time on purpose (P5-158): the event loop is blocked
    /// inside the active batch's `run_agent_turn`, so an execution-time check
    /// would only run after that turn ended and would always see `NoActiveTurn`.
    /// The intent moves to `Steering` (leaving the slot queue) before the
    /// handshake, so `next()` can never hand it to a batch; it becomes
    /// `Completed` on success and returns to `Queued` on any other outcome.
    ///
    /// Returns the joined turn id when steered; `None` means the caller keeps
    /// the normal notify/watchdog path.
    async fn try_steer_enqueued_message(
        &self,
        commit: &EnqueueCommit,
        to_agent: &TeamAgent,
        content: &str,
        files: &[String],
        mailbox_message_id: &str,
        task_id: Option<&str>,
    ) -> Option<String> {
        let role = target_role_for(to_agent.role);
        if role != TeamRunTargetRole::Teammate {
            // v1: the Lead's own conversation keeps the queued delivery.
            info!(
                team_id = %self.team.id,
                slot_id = %to_agent.slot_id,
                conversation_id = %to_agent.conversation_id,
                intent_id = %commit.intent_id,
                reason = "role_not_teammate",
                "team steer skipped"
            );
            return None;
        }
        if commit.slot.active_batch.is_none() {
            info!(
                team_id = %self.team.id,
                slot_id = %to_agent.slot_id,
                conversation_id = %to_agent.conversation_id,
                intent_id = %commit.intent_id,
                reason = "no_active_batch",
                "team steer skipped"
            );
            return None;
        }
        if !self.work_coordinator.begin_steer(&commit.intent_id) {
            warn!(
                team_id = %self.team.id,
                slot_id = %to_agent.slot_id,
                intent_id = %commit.intent_id,
                reason = "intent_not_queued",
                "team steer skipped"
            );
            return None;
        }
        // If this future is dropped mid-handshake the intent must return to the
        // queue instead of staying `Steering` forever.
        let mut steer_guard = SteerAbortGuard {
            coordinator: Arc::clone(&self.work_coordinator),
            intent_id: commit.intent_id.clone(),
            armed: true,
        };
        let request = AgentTurnRequest {
            team_run_id: commit.team_run_id.clone(),
            team_id: self.team.id.clone(),
            slot_id: to_agent.slot_id.clone(),
            role: role.clone(),
            conversation_id: to_agent.conversation_id.clone(),
            user_id: self.user_id.clone(),
            content: content.to_owned(),
            files: files.to_vec(),
            source: AgentTurnSource::Mailbox {
                unread_count: 1,
                unread_message_ids: vec![mailbox_message_id.to_owned()],
            },
            on_started: None,
        };
        info!(
            team_id = %self.team.id,
            slot_id = %to_agent.slot_id,
            conversation_id = %to_agent.conversation_id,
            intent_id = %commit.intent_id,
            team_run_id = commit.team_run_id.as_deref().unwrap_or("background"),
            "team steer attempted"
        );
        match self.turn_port.try_steer_turn(&request).await {
            Ok(SteerTurnOutcome::Steered { active_turn_id, ack }) => {
                steer_guard.armed = false;
                if self.work_coordinator.complete_steered_intent(&commit.intent_id) != CommitResult::Committed {
                    // Cancelled/superseded between the steer and the finish; the
                    // other path owns the row. Do not notify (no queued intent).
                    warn!(
                        team_id = %self.team.id,
                        slot_id = %to_agent.slot_id,
                        intent_id = %commit.intent_id,
                        active_turn_id = %active_turn_id,
                        "team steer finished without owning its intent"
                    );
                    return Some(active_turn_id);
                }
                let read_ids = [mailbox_message_id.to_owned()];
                if let Err(error) = self.mailbox.mark_read_batch(&self.team.id, &read_ids).await {
                    warn!(
                        team_id = %self.team.id,
                        slot_id = %to_agent.slot_id,
                        mailbox_message_id = %mailbox_message_id,
                        error = %error,
                        "team steer ack (mark read) failed"
                    );
                }
                if let Some(team_run_id) = commit.team_run_id.as_ref() {
                    self.team_event_emitter().broadcast_child_turn(
                        TEAM_CHILD_TURN_STEERED_EVENT,
                        TeamChildTurnPayload {
                            team_id: self.team.id.clone(),
                            team_run_id: team_run_id.clone(),
                            slot_id: to_agent.slot_id.clone(),
                            role,
                            conversation_id: to_agent.conversation_id.clone(),
                            turn_id: active_turn_id.clone(),
                            status: TeamRunStatus::Steered,
                            message_ids: vec![mailbox_message_id.to_owned()],
                            task_ids: task_id.map(|id| vec![id.to_owned()]).unwrap_or_default(),
                            reason: None,
                            replacement_message_id: None,
                        },
                    );
                }
                info!(
                    team_id = %self.team.id,
                    slot_id = %to_agent.slot_id,
                    conversation_id = %to_agent.conversation_id,
                    intent_id = %commit.intent_id,
                    active_turn_id = %active_turn_id,
                    ack = ?ack,
                    "team steer committed"
                );
                Some(active_turn_id)
            }
            Ok(outcome) => {
                // The guard restores the intent to its FIFO position on return.
                let reason = match outcome {
                    SteerTurnOutcome::NoActiveTurn => "no_active_turn",
                    SteerTurnOutcome::Unsupported => "backend_unsupported",
                    SteerTurnOutcome::RequiresAction => "confirmation_pending",
                    SteerTurnOutcome::TurnEnded => "turn_ended",
                    SteerTurnOutcome::Unconfirmed => "unconfirmed",
                    SteerTurnOutcome::Steered { .. } => "unreachable",
                };
                info!(
                    team_id = %self.team.id,
                    slot_id = %to_agent.slot_id,
                    conversation_id = %to_agent.conversation_id,
                    intent_id = %commit.intent_id,
                    reason,
                    "team steer skipped"
                );
                None
            }
            Err(error) => {
                // The guard restores the intent to its FIFO position on return.
                warn!(
                    team_id = %self.team.id,
                    slot_id = %to_agent.slot_id,
                    conversation_id = %to_agent.conversation_id,
                    intent_id = %commit.intent_id,
                    error = %error,
                    "team steer failed; falling back to the queue"
                );
                None
            }
        }
    }

    async fn enqueue_user_message(
        &self,
        slot_id: &str,
        role: TeamRunTargetRole,
        content: &str,
        files: Option<Vec<String>>,
        mentions: &[String],
    ) -> Result<TeamRunAckResponse, TeamError> {
        // REQ-027 option A: validate the mentioned slot ids against the current
        // team roster before any runtime side effect or persistence (atomic
        // failure → 400, no mailbox row, no wake).
        let mentions = if mentions.is_empty() {
            Vec::new()
        } else {
            validate_mentions(&self.scheduler.list_agents().await, mentions)?
        };
        // Human-direct delivery: lazily wake a dormant teammate. Failures stay
        // inline for the user, so do NOT notify the leader.
        self.ensure_member_runtime_lazy(slot_id, false).await?;
        self.publish_runtime_constraint(slot_id).await?;
        let agent = self.scheduler.get_agent(slot_id).await?;
        let files = files.unwrap_or_default();
        // Fallback classification when the message is NOT a recognized command:
        // an active team run makes it an intervention, otherwise an ordinary
        // user message (unchanged pre-fix behaviour → zero regression).
        let fallback_source = if self.team_run_manager.current_active_run_id().is_some() {
            WorkSource::UserIntervention
        } else {
            WorkSource::UserMessage
        };
        // ELECTRON-3RN: recognize native slash commands ONLY at this user entry
        // point (`send_message` / `send_message_to_agent` both funnel here), so
        // `send_agent_message_from_agent` (agent→agent) is never treated as a
        // command (§9-7). `content` is passed and stored verbatim — never
        // trimmed or rewritten — so the dispatched command is byte-identical to
        // a direct send (AC9). Logs carry only the command NAME + source, never
        // `content`/args (§14).
        let mut is_native_command = false;
        let source = match self.slash_command_port.recognize(&agent.conversation_id, content).await {
            SlashCommandRecognition::Recognized { command, source } => {
                is_native_command = true;
                info!(
                    team_id = %self.team.id,
                    slot_id,
                    conversation_id = %agent.conversation_id,
                    backend = %agent.backend,
                    command = %command,
                    source = source.as_str(),
                    "team user slash command recognized; dispatching as bare command turn"
                );
                WorkSource::UserCommand
            }
            SlashCommandRecognition::CatalogEmpty { name } => {
                warn!(
                    team_id = %self.team.id,
                    slot_id,
                    conversation_id = %agent.conversation_id,
                    backend = %agent.backend,
                    command = %name,
                    reason = "catalog_empty",
                    "team user message resembles a slash command but the backend command catalog resolved EMPTY; falling back to wrapped wake"
                );
                fallback_source
            }
            SlashCommandRecognition::CatalogUnavailable { name } => {
                warn!(
                    team_id = %self.team.id,
                    slot_id,
                    conversation_id = %agent.conversation_id,
                    backend = %agent.backend,
                    command = %name,
                    reason = "catalog_unavailable",
                    "team user message resembles a slash command but the backend command catalog is unavailable; falling back to wrapped wake"
                );
                fallback_source
            }
            SlashCommandRecognition::NotInCatalog { name } => {
                tracing::debug!(
                    team_id = %self.team.id,
                    slot_id,
                    conversation_id = %agent.conversation_id,
                    backend = %agent.backend,
                    command = %name,
                    reason = "not_in_catalog",
                    "team user message starts with '/' but name is not an advertised command; treating as ordinary text"
                );
                fallback_source
            }
            SlashCommandRecognition::NotCommand => fallback_source,
        };
        // REQ-027 option A: append the agent-facing mentions hint block to the
        // mailbox/steer copy of the message; the user-visible projection below
        // keeps the original `content` (option B). A recognized native slash
        // command is dispatched byte-identically as a bare command, so mentions
        // are ignored there.
        let enriched_content;
        let agent_content: &str = if mentions.is_empty() {
            content
        } else if is_native_command {
            tracing::debug!(
                team_id = %self.team.id,
                slot_id,
                mentions_count = mentions.len(),
                "team mentions ignored for native slash command"
            );
            content
        } else {
            enriched_content = insert_team_mentions_block(content, &build_team_mentions_block(&mentions));
            &enriched_content
        };
        let lease = self.work_coordinator.acquire_enqueue(EnqueueRequest {
            slot_id: slot_id.to_owned(),
            role,
            source,
            binding: CausalBinding::UserVisible,
        })?;
        let mailbox_message = match self
            .mailbox
            .write_with_files(
                &self.team.id,
                slot_id,
                "user",
                MailboxMessageType::Message,
                agent_content,
                None,
                Some(files.as_slice()),
            )
            .await
        {
            Ok(message) => message,
            Err(error) => {
                self.work_coordinator.abort_enqueue(&lease, "mailbox_write_failed");
                return Err(error);
            }
        };

        let projection = TeamMessageProjection::new(self.projection_store.clone(), self.broadcaster.clone());
        let request = TeamProjectionRequest::user_visible(
            &self.user_id,
            &self.team.id,
            slot_id,
            &agent.conversation_id,
            content,
            files.clone(),
        );
        if let Err(error) = projection.project(request).await {
            warn!(
                team_id = %self.team.id,
                slot_id,
                conversation_id = %agent.conversation_id,
                error = %error,
                "failed to project user right bubble (non-fatal)"
            );
        }

        let commit = self
            .commit_persisted_enqueue(&lease, mailbox_message.id.clone())
            .await?;
        // BUG-046: the target is busy — try to insert this message into the
        // running turn BEFORE notifying the loop. Capture the run payload first:
        // a steered intent is completed immediately after the handshake.
        let run_before_steer = self.team_run_manager.current_payload(&self.work_coordinator.snapshot());
        if let Some(_active_turn_id) = self
            .try_steer_enqueued_message(&commit, &agent, agent_content, &files, &mailbox_message.id, None)
            .await
        {
            let run = run_before_steer
                .or_else(|| self.team_run_manager.current_payload(&self.work_coordinator.snapshot()))
                .ok_or_else(|| TeamError::InvalidRequest("steered message lost its team run".into()))?;
            return Ok(TeamRunAckResponse {
                enqueue_status: TeamMessageEnqueueStatus::Steered,
                message_id: mailbox_message.id,
                run,
            });
        }
        self.event_loops.notify(slot_id);
        let snapshot = self.work_coordinator.snapshot();
        let run = self
            .team_run_manager
            .current_payload(&snapshot)
            .ok_or_else(|| TeamError::InvalidRequest("user-visible enqueue lost its team run".into()))?;
        Ok(TeamRunAckResponse {
            enqueue_status: match commit.disposition {
                EnqueueDisposition::Accepted => TeamMessageEnqueueStatus::Accepted,
                EnqueueDisposition::Queued => TeamMessageEnqueueStatus::Queued,
                EnqueueDisposition::BlockedRuntimeStarting => TeamMessageEnqueueStatus::BlockedRuntimeStarting,
            },
            message_id: mailbox_message.id,
            run,
        })
    }

    /// Project a semantic system notice into the target teammate conversation.
    /// The renderer localizes the structured payload; it never enters the agent mailbox.
    pub(crate) async fn project_context_reset_notice(
        &self,
        slot_id: &str,
        runtime_status: TeamContextResetRuntimeStatus,
    ) -> Result<(), TeamError> {
        let agent = self.scheduler.get_agent(slot_id).await?;
        let content = serde_json::to_string(&TeamContextResetNotice {
            kind: "context_reset".to_owned(),
            member_name: agent.name.clone(),
            runtime_status,
        })?;
        let projection = TeamMessageProjection::new(self.projection_store.clone(), self.broadcaster.clone());
        projection
            .project(TeamProjectionRequest::team_system_visible(
                &self.user_id,
                &self.team.id,
                slot_id,
                &agent.conversation_id,
                content,
                generate_id(),
            ))
            .await?;
        Ok(())
    }

    async fn publish_runtime_constraint(&self, slot_id: &str) -> Result<(), TeamError> {
        let constraint = match self.member_runtimes.snapshot(slot_id) {
            MemberRuntimeSnapshot::Absent if self.event_loops.has(slot_id) => RuntimeConstraint::Ready,
            MemberRuntimeSnapshot::Absent => RuntimeConstraint::Starting { operation_id: 0 },
            MemberRuntimeSnapshot::Attaching { operation_id } => RuntimeConstraint::Starting { operation_id },
            MemberRuntimeSnapshot::Ready => RuntimeConstraint::Ready,
            MemberRuntimeSnapshot::Failed { operation_id, failure } => RuntimeConstraint::Failed {
                operation_id,
                classification: failure.classification,
            },
            MemberRuntimeSnapshot::Removing { operation_id } => RuntimeConstraint::Removing { operation_id },
            MemberRuntimeSnapshot::SessionStopped => RuntimeConstraint::SessionStopped,
        };
        let update = self.work_coordinator.set_runtime_constraint(slot_id, constraint);
        if !update.terminal_message_ids.is_empty() {
            self.mailbox
                .mark_read_batch(&self.team.id, &update.terminal_message_ids)
                .await?;
        }
        Ok(())
    }

    pub(crate) async fn send_agent_message_from_agent(
        &self,
        from_slot_id: &str,
        to_slot_id: &str,
        content: &str,
        files: Option<Vec<String>>,
        task_id: Option<&str>,
    ) -> Result<AgentMessageQueueResult, TeamError> {
        let to_agent = self.scheduler.get_agent(to_slot_id).await?;
        let from_agent = self.scheduler.get_agent(from_slot_id).await?;
        let files = files.unwrap_or_default();
        // Agent-triggered delivery: lazily wake a dormant teammate. On failure
        // notify the leader so it can re-delegate the work.
        self.ensure_member_runtime_lazy(to_slot_id, true).await?;
        self.publish_runtime_constraint(to_slot_id).await?;
        let lease = self.work_coordinator.acquire_enqueue_binding_task(
            EnqueueRequest {
                slot_id: to_slot_id.to_owned(),
                role: target_role_for(to_agent.role),
                source: WorkSource::McpSendMessage,
                binding: CausalBinding::InheritRunningBatch {
                    caller_slot_id: from_slot_id.to_owned(),
                },
            },
            task_id.map(str::to_owned),
        )?;
        let mailbox_message = match self
            .mailbox
            .write_with_files(
                &self.team.id,
                to_slot_id,
                from_slot_id,
                MailboxMessageType::Message,
                content,
                None,
                Some(files.as_slice()),
            )
            .await
        {
            Ok(message) => message,
            Err(error) => {
                self.work_coordinator.abort_enqueue(&lease, "mailbox_write_failed");
                return Err(error);
            }
        };

        let projection = TeamMessageProjection::new(self.projection_store.clone(), self.broadcaster.clone());
        let request = TeamProjectionRequest {
            user_id: self.user_id.clone(),
            team_id: self.team.id.clone(),
            slot_id: to_slot_id.to_owned(),
            conversation_id: to_agent.conversation_id.clone(),
            source: TeamProjectionSource::Teammate {
                from_slot_id: from_slot_id.to_owned(),
                from_name: from_agent.name,
                sender_backend: Some(from_agent.backend),
                sender_conversation_id: Some(from_agent.conversation_id),
            },
            content: content.to_owned(),
            files: files.clone(),
            visibility: crate::visibility::TeamVisibilityPolicy::teammate_message(),
            dedupe_key: Some(teammate_dedupe_key(
                &self.team.id,
                &mailbox_message.id,
                &to_agent.conversation_id,
            )),
            notice: None,
        };
        if let Err(error) = projection.project(request).await {
            warn!(
                team_id = %self.team.id,
                from_slot_id,
                to_slot_id,
                mailbox_message_id = %mailbox_message.id,
                error = %error,
                "team agent message projection failed (non-fatal)"
            );
        }

        let commit = self
            .commit_persisted_enqueue(&lease, mailbox_message.id.clone())
            .await?;
        // BUG-046: the target is busy — try to insert this message into the
        // running turn BEFORE notifying the loop. A steered intent never becomes
        // a batch, so there is nothing to notify or watch.
        if let Some(active_turn_id) = self
            .try_steer_enqueued_message(&commit, &to_agent, content, &files, &mailbox_message.id, task_id)
            .await
        {
            return Ok(AgentMessageQueueResult {
                team_run_id: commit.team_run_id,
                target: TeamRunManager::slot_payload(&commit.slot),
                mailbox_message_id: Some(mailbox_message.id),
                steered: true,
                active_turn_id: Some(active_turn_id),
            });
        }
        self.event_loops.notify(to_slot_id);
        // REQ-026: accepted/completed correlation. The watchdog re-wakes once
        // and then notifies the lead if this message never starts.
        self.spawn_accept_watchdog(to_slot_id, mailbox_message.id.clone(), task_id.map(str::to_owned));
        Ok(AgentMessageQueueResult {
            team_run_id: commit.team_run_id,
            target: TeamRunManager::slot_payload(&commit.slot),
            mailbox_message_id: Some(mailbox_message.id),
            steered: false,
            active_turn_id: None,
        })
    }

    pub(crate) async fn shutdown_agent(
        &self,
        caller_slot_id: &str,
        target_slot_id: &str,
        reason: Option<String>,
    ) -> Result<(), TeamError> {
        let caller = self.scheduler.get_agent(caller_slot_id).await?;
        if caller.role != TeammateRole::Lead {
            return Err(TeamError::LeaderOnly("team_shutdown_agent".into()));
        }
        let target = self.scheduler.get_agent(target_slot_id).await?;
        if target.role == TeammateRole::Lead {
            return Err(TeamError::InvalidRequest("cannot shutdown the team lead".into()));
        }
        self.publish_runtime_constraint(target_slot_id).await?;
        let lease = self.work_coordinator.acquire_enqueue(EnqueueRequest {
            slot_id: target_slot_id.to_owned(),
            role: target_role_for(target.role),
            source: WorkSource::McpShutdownRequest,
            binding: CausalBinding::InheritRunningBatch {
                caller_slot_id: caller_slot_id.to_owned(),
            },
        })?;
        let shutdown_message = match self
            .scheduler
            .request_shutdown_agent(caller_slot_id, target_slot_id, reason.as_deref())
            .await
        {
            Ok(message) => message,
            Err(error) => {
                self.work_coordinator
                    .abort_enqueue(&lease, "shutdown_scheduler_action_failed");
                return Err(error);
            }
        };
        if shutdown_message.to_agent_id != target_slot_id {
            self.work_coordinator
                .abort_enqueue(&lease, "shutdown_mailbox_target_mismatch");
            return Err(TeamError::InvalidRequest(format!(
                "shutdown mailbox target mismatch: expected {target_slot_id}, got {}",
                shutdown_message.to_agent_id
            )));
        }
        self.commit_persisted_enqueue(&lease, shutdown_message.id).await?;
        self.event_loops.notify(target_slot_id);
        Ok(())
    }

    async fn enqueue_existing_work(
        &self,
        slot_id: &str,
        source: WorkSource,
        mailbox_message_id: Option<String>,
        binding: CausalBinding,
    ) -> Result<Option<String>, TeamError> {
        let agent = self.scheduler.get_agent(slot_id).await?;
        self.publish_runtime_constraint(slot_id).await?;
        let lease = self.work_coordinator.acquire_enqueue(EnqueueRequest {
            slot_id: slot_id.to_owned(),
            role: target_role_for(agent.role),
            source,
            binding,
        })?;
        let commit = match mailbox_message_id {
            Some(message_id) => self.commit_persisted_enqueue(&lease, message_id).await?,
            None => match self.work_coordinator.commit_enqueue(&lease, None) {
                Ok(commit) => commit,
                Err(error) => {
                    self.work_coordinator.abort_enqueue(&lease, "enqueue_commit_failed");
                    return Err(error);
                }
            },
        };
        self.event_loops.notify(slot_id);
        Ok(commit.team_run_id)
    }

    /// Enqueue a system/lifecycle wake so the woken agent's turn always runs
    /// inside a team run (attaching to the caller's or team's active run, or
    /// opening a `SystemLifecycle` run when idle). This upholds the invariant
    /// that every agent turn is run-scoped, so run-scoped tools like
    /// `team_send_message` are never rejected for a run-less system wake.
    async fn enqueue_system_work(
        &self,
        slot_id: &str,
        source: WorkSource,
        mailbox_message_id: Option<String>,
        inherit_from: Option<String>,
    ) -> Result<Option<String>, TeamError> {
        self.enqueue_existing_work(
            slot_id,
            source,
            mailbox_message_id,
            CausalBinding::SystemInitiated { inherit_from },
        )
        .await
    }

    async fn commit_persisted_enqueue(
        &self,
        lease: &EnqueueLease,
        mailbox_message_id: String,
    ) -> Result<EnqueueCommit, TeamError> {
        match self
            .work_coordinator
            .commit_enqueue(lease, Some(mailbox_message_id.clone()))
        {
            Ok(commit) => Ok(commit),
            Err(error) => {
                self.work_coordinator.abort_enqueue(lease, "enqueue_commit_failed");
                if let Err(mark_read_error) = self
                    .mailbox
                    .mark_read_batch(&self.team.id, std::slice::from_ref(&mailbox_message_id))
                    .await
                {
                    warn!(
                        team_id = %self.team.id,
                        slot_id = %lease.slot_id,
                        mailbox_message_id,
                        error_classification = "enqueue_commit_compensation_failed",
                        error = %mark_read_error,
                        "persisted team message could not be settled after enqueue rejection"
                    );
                }
                Err(error)
            }
        }
    }

    pub(crate) async fn enqueue_leader_settle_signal(
        &self,
        slot_id: &str,
        source: WorkSource,
    ) -> Result<(), TeamError> {
        self.enqueue_system_work(slot_id, source, None, None).await?;
        Ok(())
    }

    pub(crate) async fn try_start_recovery_drain(&self, reason: &'static str) -> Result<Vec<String>, TeamError> {
        if self.recovery_scan_completed.swap(true, Ordering::AcqRel) {
            tracing::debug!(
                team_id = %self.team.id,
                reason,
                "team recovery scan skipped because it already ran for this session lifecycle"
            );
            return Ok(Vec::new());
        }

        let mut recovered_slots = Vec::new();
        for agent in self.scheduler.list_agents().await {
            // First-start recovery only drains the lead slot. Teammates are
            // dormant at first start (leader-only warmup); their unread mailbox
            // rows are recovered when each is lazily woken and its event loop's
            // reconcile_mailbox back-scans them (spec 5.1).
            if agent.role != TeammateRole::Lead {
                continue;
            }
            let unread = self
                .mailbox
                .peek_unread(&self.team.id, &agent.slot_id)
                .await?
                .into_iter()
                .filter(|message| message.from_agent_id != agent.slot_id)
                .collect::<Vec<_>>();
            // BUG-146: idle rows are signal-only; acknowledge them and only
            // recover real messages.
            let (idle_rows, driving_rows): (Vec<_>, Vec<_>) = unread
                .into_iter()
                .partition(|message| message.msg_type == MailboxMessageType::IdleNotification);
            if !idle_rows.is_empty() {
                let idle_ids = idle_rows.iter().map(|message| message.id.clone()).collect::<Vec<_>>();
                self.mailbox.mark_read_batch(&self.team.id, &idle_ids).await?;
            }
            if driving_rows.is_empty() {
                continue;
            }
            for message in driving_rows {
                self.enqueue_system_work(&agent.slot_id, WorkSource::RecoveryDrain, Some(message.id), None)
                    .await?;
            }
            recovered_slots.push(agent.slot_id);
        }
        info!(
            team_id = %self.team.id,
            recovered_slot_count = recovered_slots.len(),
            reason,
            "team recovery scan projected background work"
        );
        Ok(recovered_slots)
    }

    /// Mirror each non-user mailbox row into the target agent's conversation
    /// as a left bubble so the UI shows "who said what" when the user opens
    /// an agent's chat panel.
    ///
    /// Skipped for:
    /// - `from_agent_id == "user"`: user-originated messages are already
    ///   written to the conversation by the standard user-send path, and we
    ///   must not double-write them.
    /// - `IdleNotification`: internal mailbox wake/prompt signal, not a
    ///   teammate chat message.
    ///
    /// Failures per-message are logged and swallowed — the mailbox rows are
    /// already marked read, and we never let a conversation-write failure
    /// block the wake itself.
    pub(crate) async fn mirror_unread_to_conversation(&self, input: &WakeInput) {
        if input.unread.is_empty() {
            return;
        }
        let projection = TeamMessageProjection::new(self.projection_store.clone(), self.broadcaster.clone());
        let agents = self.scheduler.list_agents().await;
        let total = input.unread.len();

        for msg in &input.unread {
            if msg.from_agent_id == "user" {
                continue;
            }
            if msg.msg_type == MailboxMessageType::IdleNotification {
                continue;
            }
            let sender = agents.iter().find(|a| a.slot_id == msg.from_agent_id);
            let sender_name = sender
                .map(|a| a.name.clone())
                .unwrap_or_else(|| msg.from_agent_id.clone());
            let sender_backend = sender.map(|a| a.backend.clone());
            let sender_conv_id = sender.map(|a| a.conversation_id.clone());
            let display_content = if total > 1 {
                format!("[{sender_name}] {}", msg.content)
            } else {
                msg.content.clone()
            };
            let request = TeamProjectionRequest {
                user_id: self.user_id.clone(),
                team_id: self.team.id.clone(),
                slot_id: msg.to_agent_id.clone(),
                conversation_id: input.conversation_id.clone(),
                source: TeamProjectionSource::Teammate {
                    from_slot_id: msg.from_agent_id.clone(),
                    from_name: sender_name,
                    sender_backend,
                    sender_conversation_id: sender_conv_id,
                },
                content: display_content,
                files: msg.files.clone().unwrap_or_default(),
                visibility: crate::visibility::TeamVisibilityPolicy::teammate_message(),
                dedupe_key: Some(teammate_dedupe_key(&self.team.id, &msg.id, &input.conversation_id)),
                notice: None,
            };
            if let Err(err) = projection.project(request).await {
                warn!(
                    team_id = %self.team.id,
                    conversation_id = %input.conversation_id,
                    from = %msg.from_agent_id,
                    error = %err,
                    "mirror_unread_to_conversation: projection failed (non-fatal)"
                );
            }
        }
    }

    pub async fn cancel_run(
        &self,
        team_run_id: &str,
        _target_slot_id: Option<String>,
        reason: Option<String>,
    ) -> Result<(), TeamError> {
        if self.team_run_manager.current_active_run_id().as_deref() != Some(team_run_id) {
            return Err(TeamError::InvalidRequest(format!(
                "team run {team_run_id} is not active"
            )));
        }
        self.team_run_manager.begin_cancel(team_run_id, reason)?;
        let result = self.work_coordinator.cancel_run(team_run_id);
        if !result.terminal_message_ids.is_empty() {
            self.mailbox
                .mark_read_batch(&self.team.id, &result.terminal_message_ids)
                .await?;
        }
        for target in result.cancel_targets {
            let Some(turn_id) = target.turn_id else {
                continue;
            };
            let agent = self.scheduler.get_agent(&target.batch.slot_id).await?;
            if let Err(error) = self
                .cancellation_port
                .cancel_agent_turn(&self.user_id, &agent.conversation_id, &turn_id)
                .await
            {
                warn!(
                    team_id = %self.team.id,
                    team_run_id,
                    slot_id = %target.batch.slot_id,
                    turn_id,
                    error = %error,
                    "team run cancellation failed for active turn"
                );
            }
            self.team_event_emitter().broadcast_child_turn(
                TEAM_CHILD_TURN_CANCELLED_EVENT,
                TeamChildTurnPayload {
                    team_id: self.team.id.clone(),
                    team_run_id: team_run_id.to_owned(),
                    slot_id: target.batch.slot_id,
                    role: target_role_for(agent.role),
                    conversation_id: agent.conversation_id,
                    turn_id,
                    status: TeamRunStatus::Cancelled,
                    message_ids: target.batch.mailbox_message_ids.clone(),
                    task_ids: target.batch.task_ids.clone(),
                    reason: None,
                    replacement_message_id: None,
                },
            );
        }
        Ok(())
    }

    pub async fn cancel_child_turn(
        &self,
        team_run_id: &str,
        slot_id: &str,
        reason: Option<String>,
    ) -> Result<(), TeamError> {
        // L2 (BUG-099): classify by the slot's CURRENT role, not the role
        // captured in the queued batch snapshot (stale after a leader swap).
        let agent = self.scheduler.get_agent(slot_id).await?;
        let current_role = target_role_for(agent.role);
        let snapshot = self
            .work_coordinator
            .slot_snapshot(slot_id)
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        let batch = snapshot
            .active_batch
            .ok_or_else(|| TeamError::InvalidRequest(format!("slot has no active batch: {slot_id}")))?;
        if !batch.team_run_ids.iter().any(|run_id| run_id == team_run_id) {
            return Err(TeamError::InvalidRequest(format!(
                "agent {slot_id} is not active in team run {team_run_id}"
            )));
        }
        if let Some(turn_id) = snapshot.active_turn_id {
            self.cancellation_port
                .cancel_agent_turn(&self.user_id, &agent.conversation_id, &turn_id)
                .await
                .map_err(|error| TeamError::InvalidRequest(error.to_string()))?;
            self.team_event_emitter().broadcast_child_turn(
                TEAM_CHILD_TURN_CANCELLED_EVENT,
                TeamChildTurnPayload {
                    team_id: self.team.id.clone(),
                    team_run_id: team_run_id.to_owned(),
                    slot_id: slot_id.to_owned(),
                    role: current_role.clone(),
                    conversation_id: agent.conversation_id,
                    turn_id,
                    status: TeamRunStatus::Cancelled,
                    message_ids: batch.mailbox_message_ids.clone(),
                    task_ids: batch.task_ids.clone(),
                    reason: None,
                    replacement_message_id: None,
                },
            );
        }
        self.work_coordinator.cancel_batch(&batch, "child_cancelled");
        if current_role == TeamRunTargetRole::Teammate {
            self.notify_leader_child_interrupted(slot_id, reason).await?;
        }
        Ok(())
    }

    pub async fn pause_slot_work(
        &self,
        team_run_id: &str,
        slot_id: &str,
        reason: Option<String>,
    ) -> Result<(), TeamError> {
        // L2 (BUG-099): use the slot's CURRENT role for the payload and the
        // notify-the-leader decision (the queued outcome snapshot goes stale
        // after a leader swap).
        let agent = self.scheduler.get_agent(slot_id).await?;
        let current_role = target_role_for(agent.role);
        if self.team_run_manager.current_active_run_id().as_deref() != Some(team_run_id) {
            return Err(TeamError::InvalidRequest(format!(
                "team run {team_run_id} is not active"
            )));
        }
        let outcome = self.work_coordinator.pause_slot(slot_id);
        if let Some(target) = outcome.cancel_target {
            if let Some(turn_id) = target.turn_id {
                self.cancellation_port
                    .cancel_agent_turn(&self.user_id, &agent.conversation_id, &turn_id)
                    .await
                    .map_err(|error| TeamError::InvalidRequest(error.to_string()))?;
                self.team_event_emitter().broadcast_child_turn(
                    TEAM_CHILD_TURN_CANCELLED_EVENT,
                    TeamChildTurnPayload {
                        team_id: self.team.id.clone(),
                        team_run_id: team_run_id.to_owned(),
                        slot_id: slot_id.to_owned(),
                        role: current_role.clone(),
                        conversation_id: agent.conversation_id,
                        turn_id,
                        status: TeamRunStatus::Cancelled,
                        message_ids: target.batch.mailbox_message_ids.clone(),
                        task_ids: target.batch.task_ids.clone(),
                        reason: None,
                        replacement_message_id: None,
                    },
                );
            }
            self.work_coordinator.cancel_batch(&target.batch, "slot_paused");
            if current_role == TeamRunTargetRole::Teammate {
                self.notify_leader_child_interrupted(slot_id, reason).await?;
            }
        }
        Ok(())
    }

    async fn notify_leader_child_interrupted(&self, slot_id: &str, reason: Option<String>) -> Result<(), TeamError> {
        if let Some(lead_slot_id) = self.scheduler.find_lead_slot_id().await {
            let content = reason.unwrap_or_else(|| format!("Agent {slot_id} was interrupted by the user."));
            self.mailbox
                .write(
                    &self.team.id,
                    &lead_slot_id,
                    slot_id,
                    MailboxMessageType::Message,
                    &content,
                    Some("Interrupted by user"),
                )
                .await?;
            self.wake_leader_after_recovery_message(slot_id, WorkSource::InterruptedNotification)
                .await?;
        }
        Ok(())
    }

    pub(crate) async fn notify_leader_spawn_attach_failed(
        &self,
        failed_slot_id: &str,
        error: &str,
    ) -> Result<(), TeamError> {
        let Some(lead_slot_id) = self.scheduler.find_lead_slot_id().await else {
            return Err(TeamError::AgentNotFound("lead".into()));
        };
        let content = format!("Teammate {failed_slot_id} failed to start its runtime. Error: {error}");
        self.mailbox
            .write(
                &self.team.id,
                &lead_slot_id,
                failed_slot_id,
                MailboxMessageType::Message,
                &content,
                None,
            )
            .await?;
        self.wake_leader_after_recovery_message(failed_slot_id, WorkSource::SpawnAttachFailure)
            .await
    }

    pub(crate) async fn wake_leader_after_recovery_message(
        &self,
        source_slot_id: &str,
        source: WorkSource,
    ) -> Result<(), TeamError> {
        let lead_slot_id = self
            .scheduler
            .find_lead_slot_id()
            .await
            .ok_or_else(|| TeamError::AgentNotFound("lead".into()))?;
        let message_id = self
            .mailbox
            .peek_unread(&self.team.id, &lead_slot_id)
            .await?
            .into_iter()
            .rev()
            .find(|message| {
                message.from_agent_id == source_slot_id && message.msg_type != MailboxMessageType::IdleNotification
            })
            .map(|message| message.id);
        let Some(message_id) = message_id else {
            return Ok(());
        };
        self.enqueue_system_work(&lead_slot_id, source, Some(message_id), Some(source_slot_id.to_owned()))
            .await?;
        Ok(())
    }

    pub async fn add_agent(&self, agent: &TeamAgent) {
        self.scheduler.add_agent(agent).await;
    }

    /// Reserve the runtime lifecycle before a newly persisted member becomes
    /// visible through the scheduler or membership events.
    pub(crate) fn reserve_dynamic_member_attach(&self, agent: &TeamAgent) -> ReserveAttach {
        self.member_runtimes.reserve_attach(&agent.slot_id, false)
    }

    pub(crate) async fn add_manual_agent(&self, agent: &TeamAgent) -> Result<(), TeamError> {
        self.scheduler.add_agent(agent).await;
        let lead_slot_id = self
            .scheduler
            .find_lead_slot_id()
            .await
            .ok_or_else(|| TeamError::InvalidRequest("team lead not found".into()))?;
        let welcome = self
            .mailbox
            .write(
                &self.team.id,
                &agent.slot_id,
                "team_system",
                MailboxMessageType::Message,
                "You were manually added to this team. Read your mailbox and wait for instructions.",
                None,
            )
            .await?;
        let leader_notice = self
            .mailbox
            .write(
                &self.team.id,
                &lead_slot_id,
                "team_system",
                MailboxMessageType::Message,
                &format!(
                    "The user manually added teammate '{}' (slot_id={}, assistant_id={}, model={}). Call team_members to get the latest roster before delegating work.",
                    agent.name,
                    agent.slot_id,
                    agent.assistant_id.as_deref().unwrap_or(""),
                    agent.model
                ),
                None,
            )
            .await?;
        self.project_team_system_message(
            &agent.slot_id,
            &agent.conversation_id,
            &welcome.id,
            &welcome.content,
            None,
        )
        .await;
        let lead_agent = self.scheduler.get_agent(&lead_slot_id).await?;
        self.project_team_system_message(
            &lead_slot_id,
            &lead_agent.conversation_id,
            &leader_notice.id,
            &leader_notice.content,
            None,
        )
        .await;

        self.enqueue_system_work(&agent.slot_id, WorkSource::SpawnWelcome, Some(welcome.id), None)
            .await?;
        self.enqueue_system_work(
            &lead_slot_id,
            WorkSource::TeamMembershipChanged,
            Some(leader_notice.id),
            None,
        )
        .await?;
        Ok(())
    }

    pub async fn notify_leader_membership_removed(&self, removed: &TeamAgent) -> Result<(), TeamError> {
        let lead_slot_id = self
            .scheduler
            .find_lead_slot_id()
            .await
            .ok_or_else(|| TeamError::InvalidRequest("team lead not found".into()))?;
        let notice = self
            .mailbox
            .write(
                &self.team.id,
                &lead_slot_id,
                "team_system",
                MailboxMessageType::Message,
                &format!(
                    "Teammate '{}' was removed from the team (slot_id={}, assistant_id={}, model={}). Call team_members to get the latest roster before delegating work.",
                    removed.name,
                    removed.slot_id,
                    removed.assistant_id.as_deref().unwrap_or(""),
                    removed.model
                ),
                None,
            )
            .await?;
        let lead_agent = self.scheduler.get_agent(&lead_slot_id).await?;
        self.project_team_system_message(
            &lead_slot_id,
            &lead_agent.conversation_id,
            &notice.id,
            &notice.content,
            None,
        )
        .await;

        self.enqueue_system_work(&lead_slot_id, WorkSource::TeamMembershipChanged, Some(notice.id), None)
            .await?;

        Ok(())
    }

    async fn project_team_system_message(
        &self,
        slot_id: &str,
        conversation_id: &str,
        mailbox_message_id: &str,
        content: &str,
        notice: Option<&TeamLongRunGuidanceNotice>,
    ) {
        let projection = TeamMessageProjection::new(self.projection_store.clone(), self.broadcaster.clone());
        let request = TeamProjectionRequest::team_system_visible_with_notice(
            &self.user_id,
            &self.team.id,
            slot_id,
            conversation_id,
            content,
            mailbox_message_id,
            notice.cloned(),
        );
        if let Err(err) = projection.project(request).await {
            warn!(
                team_id = %self.team.id,
                slot_id = %slot_id,
                conversation_id = %conversation_id,
                mailbox_message_id = %mailbox_message_id,
                error = %err,
                "team system message projection failed (non-fatal)"
            );
        }
    }

    /// Terminalize every in-flight work item for a slot that is being removed,
    /// without touching the process or the scheduler.
    ///
    /// Upstream #4279: the API removal path killed the process but never called
    /// `work_coordinator.remove_slot`, so the slot's WorkIntents stayed
    /// non-terminal and the run summary kept reporting a running batch forever.
    /// This is the cancellation half of [`Self::remove_agent`]; the caller owns
    /// the kill/scheduler steps so they happen exactly once.
    pub(crate) async fn cancel_work_for_removed_slot(
        &self,
        slot_id: &str,
    ) -> Result<crate::work_coordinator::RemoveWorkResult, TeamError> {
        let work = self.work_coordinator.remove_slot(slot_id);
        if !work.terminal_message_ids.is_empty() {
            self.mailbox
                .mark_read_batch(&self.team.id, &work.terminal_message_ids)
                .await?;
        }
        if let Some(target) = work.cancel_target.as_ref()
            && let Some(turn_id) = target.turn_id.as_ref()
        {
            let agent = self.scheduler.get_agent(slot_id).await?;
            let _ = self
                .cancellation_port
                .cancel_agent_turn(&self.user_id, &agent.conversation_id, turn_id)
                .await;
        }
        Ok(work)
    }

    pub async fn remove_agent(&self, slot_id: &str) -> Result<(), TeamError> {
        let removal = match self.member_runtimes.begin_remove(slot_id) {
            BeginRemove::Join(waiter) => {
                let _ = waiter.wait().await;
                return Ok(());
            }
            removal => removal,
        };
        if let BeginRemove::Start(lease) = &removal {
            self.work_coordinator.set_runtime_constraint(
                slot_id,
                RuntimeConstraint::Removing {
                    operation_id: lease.operation_id(),
                },
            );
        }
        self.cancel_work_for_removed_slot(slot_id).await?;
        self.event_loops.remove(slot_id);
        let conversation_id = self.scheduler.remove_agent(slot_id).await?;
        if let Some(conversation_id) = conversation_id {
            self.task_manager
                .kill_and_wait(&conversation_id, Some(AgentKillReason::TeamDeleted))
                .await;
        }
        if let BeginRemove::Start(lease) = removal {
            self.member_runtimes.finish_remove(&lease);
        }
        Ok(())
    }

    pub async fn rename_agent(&self, slot_id: &str, new_name: &str) -> Result<(), TeamError> {
        self.scheduler.rename_agent(slot_id, new_name).await
    }

    /// P5-1572: sync the live roster's member rules after a DB update.
    pub async fn set_member_rules(&self, slot_id: &str, member_rules: Option<String>) -> Result<(), TeamError> {
        self.scheduler.set_member_rules(slot_id, member_rules).await
    }

    fn start_pending_mcp_refresh(&self, slot_id: &str) -> bool {
        let Some(fingerprint) = self.work_coordinator.claim_pending_mcp_refresh(slot_id) else {
            return false;
        };
        let Some(service) = self.service.upgrade() else {
            self.work_coordinator.release_mcp_refresh(slot_id, &fingerprint);
            return false;
        };
        let Some(session) = service.capture_published_session(self) else {
            self.work_coordinator.release_mcp_refresh(slot_id, &fingerprint);
            return false;
        };
        let user_id = self.user_id.clone();
        let team_id = self.team.id.clone();
        let slot_id = slot_id.to_owned();
        tokio::spawn(async move {
            match service
                .restart_agent_runtime_for_mcp_refresh(&user_id, &team_id, &slot_id)
                .await
            {
                Ok(()) => session
                    .work_coordinator
                    .settle_mcp_refresh_claim(&slot_id, &fingerprint),
                Err(error) => {
                    session.work_coordinator.release_mcp_refresh(&slot_id, &fingerprint);
                    warn!(team_id, slot_id, error = %error, "deferred assistant MCP refresh failed");
                }
            }
        });
        true
    }

    pub async fn interrupt_agent_from_user(
        &self,
        to_slot_id: &str,
        content: &str,
        files: Option<Vec<String>>,
        reason: Option<String>,
        queued_policy: TeamQueuedPolicy,
    ) -> Result<TeamInterruptAgentResponse, TeamError> {
        self.interrupt_agent_message(None, to_slot_id, content, files, reason, queued_policy)
            .await
    }

    pub(crate) async fn interrupt_agent_from_agent(
        &self,
        from_slot_id: &str,
        to_slot_id: &str,
        content: &str,
        files: Option<Vec<String>>,
        reason: Option<String>,
    ) -> Result<TeamInterruptAgentResponse, TeamError> {
        let caller = self.scheduler.get_agent(from_slot_id).await?;
        if caller.role != TeammateRole::Lead {
            return Err(TeamError::LeaderOnly("team_interrupt_agent".into()));
        }
        self.interrupt_agent_message(
            Some(from_slot_id),
            to_slot_id,
            content,
            files,
            reason,
            TeamQueuedPolicy::Retain,
        )
        .await
    }

    async fn interrupt_agent_message(
        &self,
        from_slot_id: Option<&str>,
        to_slot_id: &str,
        content: &str,
        files: Option<Vec<String>>,
        reason: Option<String>,
        queued_policy: TeamQueuedPolicy,
    ) -> Result<TeamInterruptAgentResponse, TeamError> {
        if content.trim().is_empty() {
            return Err(TeamError::InvalidRequest("interrupt message must not be empty".into()));
        }
        if to_slot_id == "*" {
            return Err(TeamError::InvalidRequest(
                "team_interrupt_agent does not support wildcard targets".into(),
            ));
        }
        let target_agent = self.scheduler.get_agent(to_slot_id).await?;
        if target_agent.role == TeammateRole::Lead {
            return Err(TeamError::InvalidRequest("cannot interrupt the team lead".into()));
        }
        self.ensure_member_runtime_lazy(to_slot_id, from_slot_id.is_some())
            .await?;
        self.publish_runtime_constraint(to_slot_id).await?;
        let active_before = self
            .work_coordinator
            .slot_snapshot(to_slot_id)
            .and_then(|snapshot| snapshot.active_batch.map(|batch| (batch, snapshot.active_turn_id)));
        let lease = self.work_coordinator.acquire_enqueue(EnqueueRequest {
            slot_id: to_slot_id.to_owned(),
            role: target_role_for(target_agent.role),
            source: WorkSource::LeadIntervention,
            binding: from_slot_id.map_or(CausalBinding::UserVisible, |caller_slot_id| {
                CausalBinding::InheritRunningBatch {
                    caller_slot_id: caller_slot_id.to_owned(),
                }
            }),
        })?;
        let sender = from_slot_id.unwrap_or("user");
        let mailbox_message = match self
            .mailbox
            .write_with_files(
                &self.team.id,
                to_slot_id,
                sender,
                MailboxMessageType::Message,
                content,
                None,
                files.as_deref(),
            )
            .await
        {
            Ok(message) => message,
            Err(error) => {
                self.work_coordinator.abort_enqueue(&lease, "mailbox_write_failed");
                return Err(error);
            }
        };

        let projection = TeamMessageProjection::new(self.projection_store.clone(), self.broadcaster.clone());
        let projection_request = if let Some(from_slot_id) = from_slot_id {
            let from_agent = self.scheduler.get_agent(from_slot_id).await?;
            TeamProjectionRequest {
                user_id: self.user_id.clone(),
                team_id: self.team.id.clone(),
                slot_id: to_slot_id.to_owned(),
                conversation_id: target_agent.conversation_id.clone(),
                source: TeamProjectionSource::Teammate {
                    from_slot_id: from_slot_id.to_owned(),
                    from_name: from_agent.name,
                    sender_backend: Some(from_agent.backend),
                    sender_conversation_id: Some(from_agent.conversation_id),
                },
                content: content.to_owned(),
                files: files.clone().unwrap_or_default(),
                visibility: crate::visibility::TeamVisibilityPolicy::teammate_message(),
                dedupe_key: Some(teammate_dedupe_key(
                    &self.team.id,
                    &mailbox_message.id,
                    &target_agent.conversation_id,
                )),
                notice: None,
            }
        } else {
            TeamProjectionRequest::user_visible(
                &self.user_id,
                &self.team.id,
                to_slot_id,
                &target_agent.conversation_id,
                content,
                files.clone().unwrap_or_default(),
            )
        };
        if let Err(error) = projection.project(projection_request).await {
            warn!(
                team_id = %self.team.id,
                slot_id = to_slot_id,
                error = %error,
                "failed to project lead intervention (non-fatal)"
            );
        }

        let commit = self
            .commit_persisted_enqueue(&lease, mailbox_message.id.clone())
            .await?;

        let (outcome, interrupted_turn_id) = if let Some((batch, turn_id)) = active_before {
            let still_active = self.work_coordinator.is_active_batch(&batch, turn_id.as_deref());
            let cancellation_result = if still_active {
                if let Some(turn_id) = &turn_id {
                    self.cancellation_port
                        .cancel_agent_turn(&self.user_id, &target_agent.conversation_id, turn_id)
                        .await
                } else {
                    Ok(())
                }
            } else {
                Ok(())
            };
            if let Err(error) = cancellation_result
                && self.work_coordinator.is_active_batch(&batch, turn_id.as_deref())
            {
                return Err(TeamError::InvalidRequest(error.to_string()));
            }
            let interrupted = still_active.then(|| {
                self.work_coordinator
                    .interrupt_batch(&batch, reason.clone(), mailbox_message.id.clone())
            });
            if interrupted
                .as_ref()
                .is_some_and(|value| value.commit_result == CommitResult::Committed)
            {
                let interrupted = interrupted.expect("committed interrupt result exists");
                if !interrupted.terminal_message_ids.is_empty() {
                    self.mailbox
                        .mark_read_batch(&self.team.id, &interrupted.terminal_message_ids)
                        .await?;
                }
                if let Some(turn_id) = &turn_id {
                    let metadata = self.work_coordinator.take_interrupt_metadata(&batch.batch_id);
                    for team_run_id in &batch.team_run_ids {
                        self.team_event_emitter().broadcast_child_turn(
                            TEAM_CHILD_TURN_CANCELLED_EVENT,
                            TeamChildTurnPayload {
                                team_id: self.team.id.clone(),
                                team_run_id: team_run_id.clone(),
                                slot_id: to_slot_id.to_owned(),
                                role: target_role_for(target_agent.role),
                                conversation_id: target_agent.conversation_id.clone(),
                                turn_id: turn_id.clone(),
                                status: TeamRunStatus::Cancelled,
                                message_ids: batch.mailbox_message_ids.clone(),
                                task_ids: batch.task_ids.clone(),
                                reason: metadata.as_ref().and_then(|value| value.reason.clone()),
                                replacement_message_id: metadata
                                    .as_ref()
                                    .map(|value| value.replacement_message_id.clone()),
                            },
                        );
                    }
                }
                (TeamInterruptOutcome::Interrupted, turn_id)
            } else {
                (TeamInterruptOutcome::CompletedRace, turn_id)
            }
        } else {
            (TeamInterruptOutcome::QueuedNoActiveTurn, None)
        };

        // Discarding is irreversible (the rows are marked read), so it runs only
        // after the interruption itself has settled. Doing it before the cancel
        // meant a cancellation failure returned `Err` with the queued work
        // already destroyed, leaving the caller nothing to retry.
        if queued_policy == TeamQueuedPolicy::Discard {
            let discarded = self
                .work_coordinator
                .discard_queued_except(to_slot_id, &mailbox_message.id);
            if !discarded.is_empty() {
                self.mailbox.mark_read_batch(&self.team.id, &discarded).await?;
            }
        }

        self.event_loops.notify(to_slot_id);
        let target = self.work_coordinator.slot_snapshot(to_slot_id).unwrap_or(commit.slot);
        info!(
            team_id = %self.team.id,
            slot_id = to_slot_id,
            replacement_message_id = %mailbox_message.id,
            ?outcome,
            "team agent interruption committed"
        );
        Ok(TeamInterruptAgentResponse {
            outcome,
            interrupted_turn_id,
            message_id: mailbox_message.id,
            target: TeamRunManager::slot_payload(&target),
        })
    }

    pub async fn update_agent_model(&self, slot_id: &str, model: &str) -> Result<(), TeamError> {
        self.scheduler.update_agent_model(slot_id, model).await
    }

    /// Spawn a new teammate at the Lead's request (backing of `team_spawn_agent`).
    ///
    /// Validation chain mirrors the assistant-first team contract:
    /// 1. Caller must exist and carry `TeammateRole::Lead`.
    /// 2. `name` is normalized and must not collide with any live agent.
    /// 3. `assistant_id` must be present and resolve to a team-capable backend.
    ///
    /// On success, a new conversation is created, the agent slot is persisted
    /// into the team row, the MCP stdio config is written into the conversation
    /// extras, the agent task is launched, and a welcome message is dropped
    /// into the new mailbox so the first wake reaches the spawned teammate
    /// with its role prompt.
    pub async fn spawn_agent(&self, caller_slot_id: &str, req: SpawnAgentRequest) -> Result<TeamAgent, TeamError> {
        // Step 1: caller must be a Lead. MCP dispatch already gates by role,
        // but this method is exposed on TeamSession so every entry point
        // (including future direct service callers) re-checks.
        let caller = self.scheduler.get_agent(caller_slot_id).await?;
        if caller.role != TeammateRole::Lead {
            return Err(TeamError::LeaderOnly("spawn_agent".into()));
        }

        // Step 2: normalize + uniqueness check against live scheduler state.
        let requested_name = req.name.trim().to_owned();
        if requested_name.is_empty() {
            return Err(TeamError::InvalidRequest("spawn_agent.name must not be empty".into()));
        }
        let normalized = normalize_name(&requested_name);
        if normalized.is_empty() {
            return Err(TeamError::InvalidRequest(
                "spawn_agent.name is empty after normalization".into(),
            ));
        }
        let existing = self.scheduler.list_agents().await;
        if existing.iter().any(|a| normalize_name(&a.name) == normalized) {
            return Err(TeamError::DuplicateAgentName(requested_name));
        }

        let assistant_id = req
            .assistant_id
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| TeamError::InvalidRequest("spawn_agent.assistant_id is required".into()))?;

        let service = self
            .service
            .upgrade()
            .ok_or_else(|| TeamError::InvalidRequest("spawn_agent requires a live TeamSessionService".into()))?;

        // Step 3: resolve the effective assistant/backend/model target before
        // capability checks. Assistant spawns derive backend from the preset
        // identity rather than inheriting the caller backend.
        let (backend, model) = service
            .resolve_spawn_backend_and_model(
                &self.user_id,
                Some(assistant_id),
                None,
                caller.backend.as_str(),
                caller.model.as_str(),
            )
            .await?;

        // Step 4: DB side-effects (new conversation + persisted agent slot).
        // Assistant-first spawn has already passed the team-selectable catalog
        // gate while resolving the backend/model above.
        let new_slot_id = generate_id();
        let new_agent = service
            .persist_spawned_agent(PersistSpawnedAgentRequest {
                team_id: self.team.id.clone(),
                user_id: self.user_id.clone(),
                slot_id: new_slot_id.clone(),
                name: requested_name,
                backend,
                model,
                assistant_id: Some(assistant_id.to_owned()),
            })
            .await?;

        let reservation = self.reserve_dynamic_member_attach(&new_agent);

        // Step 5: attach to the in-memory scheduler so wake-from-lead finds
        // the new slot immediately.
        self.scheduler.add_agent(&new_agent).await;

        // Step 6: welcome message. The mailbox write is the source of truth —
        // if the wake never fires (e.g. warmup raced), the next caller-triggered
        // wake will still drain this entry.
        let welcome_message = match self
            .mailbox
            .write(
                &self.team.id,
                &new_agent.slot_id,
                caller_slot_id,
                MailboxMessageType::Message,
                "You have been spawned as a teammate. Read your mailbox and wait for instructions.",
                None,
            )
            .await
        {
            Ok(message) => message,
            Err(err) => {
                if let Some(service) = self.service.upgrade() {
                    let _ = service
                        .remove_agent(&self.user_id, &self.team.id, &new_agent.slot_id)
                        .await;
                } else {
                    let _ = self.scheduler.remove_agent(&new_agent.slot_id).await;
                }
                return Err(err);
            }
        };

        self.enqueue_system_work(
            &new_agent.slot_id,
            WorkSource::SpawnWelcome,
            Some(welcome_message.id),
            Some(caller_slot_id.to_owned()),
        )
        .await?;

        // Step 7: attach the CLI process and register the finish subscriber
        // in a background task. This involves spawning the CLI process and
        // completing the ACP protocol handshake, which can take significant
        // time (10-30s). Running it asynchronously ensures `spawn_agent`
        // returns promptly so the MCP tool call completes without blocking
        // the leader's connection loop.
        let captured_session = service
            .capture_published_session(self)
            .ok_or_else(|| TeamError::SessionNotFound(self.team.id.clone()))?;
        spawn_attach_agent_process_bg(
            service,
            captured_session,
            self.user_id.clone(),
            new_agent.clone(),
            self.task_manager.clone(),
            reservation,
            // Leader-initiated delegation spawn: notify the leader on failure so
            // it can re-delegate the work it just handed out.
            true,
        );

        Ok(new_agent)
    }

    /// Persist the team MCP stdio config into the spawned agent's conversation
    /// row, then kill any pre-existing task and warm up the new one.
    ///
    /// This is a static helper suitable for use inside `tokio::spawn` (no
    /// `&self` borrow). The caller passes all necessary context by value.
    async fn attach_spawned_agent_process(
        service: &TeamSessionService,
        agent: &TeamAgent,
        mcp_stdio_cfg: crate::mcp::TeamMcpStdioConfig,
        user_id: &str,
        task_manager: &Arc<dyn IWorkerTaskManager>,
        kill_existing: bool,
    ) -> Result<Option<String>, TeamError> {
        service
            .provisioner()
            .attach_agent_process(user_id, agent, mcp_stdio_cfg, task_manager, kill_existing)
            .await
    }

    pub fn stop(&self) {
        info!(team_id = %self.team.id, generation = %self.generation(), "TeamSession stopping");
        self.work_coordinator.stop();
        self.member_runtimes.stop();
        self.event_loops.shutdown();
        self.mcp_server.stop();
    }

    pub fn mailbox(&self) -> &Arc<Mailbox> {
        &self.mailbox
    }

    pub(crate) async fn peek_agent_messages(&self, slot_id: &str) -> Result<AgentInboxPeek, TeamError> {
        self.scheduler.get_agent(slot_id).await?;
        // Capture the owning batch before reading so the caller can prove a later
        // `observe_agent_messages` still refers to the turn these rows were read in.
        let batch_id = self.work_coordinator.active_batch_id(slot_id);
        let messages = self
            .mailbox
            .peek_unread(&self.team.id, slot_id)
            .await?
            .into_iter()
            .filter(|message| {
                message.from_agent_id != slot_id && message.msg_type != MailboxMessageType::IdleNotification
            })
            .collect();
        Ok(AgentInboxPeek { messages, batch_id })
    }

    pub(crate) async fn observe_agent_messages(
        &self,
        slot_id: &str,
        expected_batch_id: &str,
        message_ids: &[String],
    ) -> Result<ObserveMessagesResult, TeamError> {
        self.scheduler.get_agent(slot_id).await?;
        Ok(self
            .work_coordinator
            .observe_messages(slot_id, expected_batch_id, message_ids))
    }

    /// REQ-026: watch a delivered message until its turn actually starts.
    ///
    /// BUG-192: the watchdog is busy-aware. While the target slot is busy
    /// doing other work (active batch/turn, pending start retry, or transient
    /// runtime restart) the accept window is paused instead of re-waking and
    /// escalating a healthy slot. Once the busy state clears, a fresh
    /// 45s + 15s window starts. If the slot is idle and the message still has
    /// not started, the original behavior applies: re-wake once, then notify
    /// the lead. Cumulative busy deferral is bounded by
    /// `MESSAGE_ACCEPT_BUSY_MAX_DEFER`; exceeding it sends an accurate busy
    /// notice (never a "wedged" notice).
    fn spawn_accept_watchdog(&self, target_slot_id: &str, message_id: String, task_id: Option<String>) {
        let Some(service) = self.service.upgrade() else {
            // Unit tests without a published service simply skip the watchdog.
            return;
        };
        let team_id = self.team.id.clone();
        let target_slot_id = target_slot_id.to_owned();
        let timings = AcceptWatchTimings {
            timeout: Duration::from_millis(self.accept_timeout_ms.load(Ordering::Relaxed).max(1)),
            retry_window: Duration::from_millis(self.accept_retry_window_ms.load(Ordering::Relaxed).max(1)),
            busy_cap: Duration::from_millis(self.accept_busy_max_defer_ms.load(Ordering::Relaxed).max(1)),
        };
        let driver = SessionAcceptWatchDriver {
            service,
            team_id,
            slot_id: target_slot_id,
            message_id,
            task_id,
        };
        tokio::spawn(async move {
            run_accept_watchdog_loop(&driver, timings).await;
        });
    }

    /// REQ-026: tell the lead that a delivered message still has not started
    /// after one retry wake. The notice lives in the lead's mailbox (the same
    /// channel every agent reads) and carries the correlation ids.
    async fn notify_leader_accept_timeout(
        &self,
        stuck_slot_id: &str,
        message_id: &str,
        task_id: Option<&str>,
        waited_secs: u64,
    ) -> Result<(), TeamError> {
        let Some(lead_slot_id) = self.scheduler.find_lead_slot_id().await else {
            // P5-261 (BUG-061): an unaccepted message must never disappear
            // without a trace. No lead means nobody gets the mailbox notice.
            warn!(
                team_id = %self.team.id,
                slot_id = %stuck_slot_id,
                message_id,
                waited_secs,
                "REQ-026: message was not started and no lead exists to notify"
            );
            return Ok(());
        };
        if lead_slot_id == stuck_slot_id {
            warn!(
                team_id = %self.team.id,
                slot_id = %stuck_slot_id,
                message_id,
                waited_secs,
                "REQ-026: message was not started and the stuck slot IS the lead; notice skipped"
            );
            return Ok(());
        }
        let content = accept_timeout_notice(stuck_slot_id, message_id, task_id, waited_secs);
        self.mailbox
            .write(
                &self.team.id,
                &lead_slot_id,
                stuck_slot_id,
                MailboxMessageType::Message,
                &content,
                Some("Delivery not accepted"),
            )
            .await?;
        self.wake_leader_after_recovery_message(stuck_slot_id, WorkSource::DeliveryAcceptTimeout)
            .await
    }

    /// BUG-192: tell the lead that a queued message is still waiting because
    /// the target slot remained busy past the busy-deferral cap. Deliberately
    /// worded as a busy/long-running notice (no "wedged" claim) so the lead
    /// checks the slot before deciding to interrupt a healthy turn.
    async fn notify_leader_busy_deferred(
        &self,
        stuck_slot_id: &str,
        message_id: &str,
        task_id: Option<&str>,
        waited_secs: u64,
        busy: &AcceptBusyInfo,
        turn_elapsed_secs: Option<u64>,
    ) -> Result<(), TeamError> {
        let Some(lead_slot_id) = self.scheduler.find_lead_slot_id().await else {
            warn!(
                team_id = %self.team.id,
                slot_id = %stuck_slot_id,
                message_id,
                waited_secs,
                "REQ-026: busy-deferred message notice skipped; no lead exists to notify"
            );
            return Ok(());
        };
        if lead_slot_id == stuck_slot_id {
            warn!(
                team_id = %self.team.id,
                slot_id = %stuck_slot_id,
                message_id,
                waited_secs,
                "REQ-026: busy-deferred message notice skipped; the stuck slot IS the lead"
            );
            return Ok(());
        }
        let content = accept_busy_notice(stuck_slot_id, message_id, task_id, waited_secs, busy, turn_elapsed_secs);
        self.mailbox
            .write(
                &self.team.id,
                &lead_slot_id,
                stuck_slot_id,
                MailboxMessageType::Message,
                &content,
                Some("Delivery delayed (slot busy)"),
            )
            .await?;
        self.wake_leader_after_recovery_message(stuck_slot_id, WorkSource::DeliveryAcceptTimeout)
            .await
    }

    /// BUG-071: a turn failed after producing output or side effects. The batch
    /// was abandoned instead of retried to avoid duplicate side effects; wake
    /// the lead with the message/task ids so it can review and resend manually.
    /// Mirrors `notify_leader_delivery_exhausted`.
    pub(crate) async fn notify_leader_failed_after_side_effect(
        &self,
        slot_id: &str,
        message_ids: &[String],
        task_ids: &[String],
        classification: &str,
    ) -> Result<(), TeamError> {
        let Some(lead_slot_id) = self.scheduler.find_lead_slot_id().await else {
            warn!(
                team_id = %self.team.id,
                slot_id,
                classification,
                message_count = message_ids.len(),
                "side-effect failure notice skipped because no lead exists"
            );
            return Ok(());
        };
        if lead_slot_id == slot_id {
            warn!(
                team_id = %self.team.id,
                slot_id,
                classification,
                message_count = message_ids.len(),
                "side-effect failure notice skipped because the failed slot is the lead"
            );
            return Ok(());
        }
        let content = side_effect_failure_notice(slot_id, message_ids, task_ids, classification);
        self.mailbox
            .write(
                &self.team.id,
                &lead_slot_id,
                slot_id,
                MailboxMessageType::Message,
                &content,
                Some("Failed after side effect"),
            )
            .await?;
        self.wake_leader_after_recovery_message(slot_id, WorkSource::DeliveryFailedAfterSideEffect)
            .await
    }

    /// BUG-071: the independent start-retry budget was exhausted. The affected
    /// messages were abandoned without pausing the slot or consuming its
    /// delivery retry budget; notify the lead with the message/task ids.
    pub(crate) async fn notify_leader_start_retries_exhausted(
        &self,
        slot_id: &str,
        message_ids: &[String],
        task_ids: &[String],
        attempts: u8,
    ) -> Result<(), TeamError> {
        let Some(lead_slot_id) = self.scheduler.find_lead_slot_id().await else {
            warn!(
                team_id = %self.team.id,
                slot_id,
                attempts,
                message_count = message_ids.len(),
                "start retry exhaustion notice skipped because no lead exists"
            );
            return Ok(());
        };
        if lead_slot_id == slot_id {
            warn!(
                team_id = %self.team.id,
                slot_id,
                attempts,
                message_count = message_ids.len(),
                "start retry exhaustion notice skipped because the failed slot is the lead"
            );
            return Ok(());
        }
        let content = start_retry_exhausted_notice(slot_id, message_ids, task_ids, attempts);
        self.mailbox
            .write(
                &self.team.id,
                &lead_slot_id,
                slot_id,
                MailboxMessageType::Message,
                &content,
                Some("Start retries exhausted"),
            )
            .await?;
        self.wake_leader_after_recovery_message(slot_id, WorkSource::DeliveryFailureNotification)
            .await
    }

    /// Tell the lead that a teammate burned through its delivery retries and is
    /// now paused. Without this the slot stalls silently and the lead waits on a
    /// teammate that will never answer. Mirrors `notify_leader_spawn_attach_failed`.
    pub(crate) async fn notify_leader_delivery_exhausted(
        &self,
        slot_id: &str,
        abandoned_count: usize,
    ) -> Result<(), TeamError> {
        let Some(lead_slot_id) = self.scheduler.find_lead_slot_id().await else {
            return Ok(());
        };
        if lead_slot_id == slot_id {
            // The lead itself stalled; there is no higher authority to notify.
            return Ok(());
        }
        let content = format!(
            "Teammate {slot_id} could not process {abandoned_count} queued message(s) after \
             {MAX_MESSAGE_DELIVERY_FAILURES} delivery attempts. Those messages were dropped and the \
             teammate is now paused: it will not pick up new work until you interrupt it with \
             team_interrupt_agent or the user intervenes. Check on it before assigning more work."
        );
        self.mailbox
            .write(
                &self.team.id,
                &lead_slot_id,
                slot_id,
                MailboxMessageType::Message,
                &content,
                Some("Delivery retry limit reached"),
            )
            .await?;
        self.wake_leader_after_recovery_message(slot_id, WorkSource::DeliveryFailureNotification)
            .await
    }

    /// Current work-state payload for one slot, shared by the MCP tools that
    /// report or wait on delivery (same shape as the WS snapshot).
    pub(crate) fn slot_work_payload(&self, slot_id: &str) -> Option<aionui_api_types::TeamSlotWorkPayload> {
        self.work_coordinator
            .slot_snapshot(slot_id)
            .map(|snapshot| TeamRunManager::slot_payload(&snapshot))
    }

    /// Promote the tasks bound to a batch that just started.
    ///
    /// Unknown, foreign, or non-pending tasks are ignored with a warning: the
    /// message delivery already succeeded, and a bad `task_id` must never fail
    /// it or abort the turn.
    pub(crate) async fn start_bound_tasks(&self, task_ids: &[String], started_at_ms: TimestampMs) {
        for task_id in task_ids {
            match self
                .task_board
                .start_task_if_pending(&self.team.id, task_id, started_at_ms)
                .await
            {
                Ok(Some(task)) => {
                    // BUG-048: this is the "before execution" baseline. Read it
                    // now, not from the turn-start timestamp — the promotion
                    // itself bumps `updated_at`, so only a later change proves
                    // the model touched the task.
                    if let Ok(mut baselines) = self.task_promoted_updated_at.lock() {
                        baselines.insert(task.id.clone(), task.updated_at);
                    }
                    info!(
                        team_id = %self.team.id,
                        task_id = %task.id,
                        status = %task.status,
                        "team task bound to starting message promoted"
                    );
                }
                Ok(None) => {
                    warn!(
                        team_id = %self.team.id,
                        task_id,
                        "bound task not found in team; ignoring"
                    );
                }
                Err(error) => {
                    warn!(
                        team_id = %self.team.id,
                        task_id,
                        error = %error,
                        "failed to promote bound task; ignoring"
                    );
                }
            }
        }
    }

    pub fn task_board(&self) -> &Arc<TaskBoard> {
        &self.task_board
    }

    /// BUG-048: inspect a completed turn against the task-assigned notices it
    /// carried. Only a notice whose bound task stayed un-updated and whose turn
    /// produced no tool side effect qualifies for the single re-delivery; every
    /// ambiguous case escalates to the lead instead.
    pub(crate) async fn task_execution_verdicts(
        &self,
        batch: &crate::work_coordinator::WorkBatch,
        saw_tool_or_side_effect: bool,
    ) -> Vec<TaskExecutionVerdict> {
        if !self.task_execution_enforced.load(Ordering::Relaxed) {
            return Vec::new();
        }
        if batch.task_ids.is_empty() || batch.mailbox_message_ids.is_empty() {
            return Vec::new();
        }
        let messages = match self
            .mailbox
            .peek_unread_by_ids(&self.team.id, &batch.slot_id, &batch.mailbox_message_ids)
            .await
        {
            Ok(messages) => messages,
            Err(error) => {
                warn!(
                    team_id = %self.team.id,
                    slot_id = %batch.slot_id,
                    error = %error,
                    "BUG-048: cannot read the batch's messages for the execution check"
                );
                return Vec::new();
            }
        };

        let mut verdicts = Vec::new();
        for message in messages {
            let Some(task_id) = parse_task_assignment_notice(&message.content) else {
                continue;
            };
            if !batch.task_ids.iter().any(|id| id == &task_id) {
                continue;
            }
            let task = match self.task_board.get_task(&self.team.id, &task_id).await {
                Ok(Some(task)) => task,
                Ok(None) => continue,
                Err(error) => {
                    warn!(
                        team_id = %self.team.id,
                        task_id,
                        error = %error,
                        "BUG-048: cannot load the task for the execution check"
                    );
                    continue;
                }
            };
            if !matches!(task.status, TaskStatus::Pending | TaskStatus::InProgress) {
                continue;
            }
            // P3: compare against the updated_at recorded right after the bound
            // message promoted the task. Falling back to the message timestamp
            // covers a notice that never got promoted (e.g. a legacy row).
            let baseline = self
                .task_promoted_updated_at
                .lock()
                .ok()
                .and_then(|baselines| baselines.get(&task_id).copied())
                .unwrap_or(message.created_at);
            if task.updated_at > baseline {
                continue;
            }
            let already_retried = self
                .task_execution_retried
                .lock()
                .map(|retried| retried.contains(&task_id))
                .unwrap_or(false);

            if saw_tool_or_side_effect {
                // A tool ran but the task was never updated: likely a legitimate
                // read-only reply, so never re-deliver — only tell the lead.
                verdicts.push(TaskExecutionVerdict::Escalate {
                    message_id: message.id,
                    task_id,
                    reason: "side_effect_without_task_update",
                });
            } else if already_retried {
                verdicts.push(TaskExecutionVerdict::Escalate {
                    message_id: message.id,
                    task_id,
                    reason: "retry_exhausted",
                });
            } else {
                verdicts.push(TaskExecutionVerdict::Retry {
                    message_id: message.id,
                    task_id,
                });
            }
        }
        verdicts
    }

    /// BUG-048: consume the single execution retry for a task.
    pub(crate) fn mark_task_execution_retried(&self, task_id: &str) {
        if let Ok(mut retried) = self.task_execution_retried.lock() {
            retried.insert(task_id.to_owned());
        }
    }

    /// BUG-048: runtime switch for the execution check (default: enforced).
    /// Reserved for incident rollback and tests; production keeps it on.
    #[allow(dead_code)]
    pub(crate) fn set_task_execution_enforced(&self, enforced: bool) {
        self.task_execution_enforced.store(enforced, Ordering::Relaxed);
    }

    /// BUG-048: tell the lead a task-assigned notice finished without the task
    /// being executed and no automatic retry remains.
    pub(crate) async fn notify_leader_task_not_executed(
        &self,
        slot_id: &str,
        message_id: &str,
        task_id: &str,
        reason: &str,
    ) -> Result<(), TeamError> {
        let Some(lead_slot_id) = self.scheduler.find_lead_slot_id().await else {
            return Ok(());
        };
        if lead_slot_id == slot_id {
            return Ok(());
        }
        let content = format!(
            "Teammate {slot_id} finished its turn for task-assigned notice {message_id} without executing task \
             {task_id} ({reason}). It replied without updating the task, and no automatic retry remains. Check the \
             task and re-assign or re-send the notice if the work is still needed."
        );
        self.mailbox
            .write(
                &self.team.id,
                &lead_slot_id,
                slot_id,
                MailboxMessageType::Message,
                &content,
                Some("Task not executed"),
            )
            .await?;
        self.wake_leader_after_recovery_message(slot_id, WorkSource::TaskExecutionNotAccepted)
            .await
    }
}

/// BUG-048: what a completed turn implies for one task-assigned notice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TaskExecutionVerdict {
    /// Re-deliver the same mailbox row once (the turn returned no tool side
    /// effect and the task was never updated).
    Retry { message_id: String, task_id: String },
    /// Never re-deliver; notify the lead for manual confirmation.
    Escalate {
        message_id: String,
        task_id: String,
        reason: &'static str,
    },
}

/// BUG-048: the stable prefix written by `format_task_assignment_notice` in the
/// MCP server. Kept here as the single parse point; the writer must stay in sync.
const TASK_ASSIGNMENT_NOTICE_PREFIX: &str = "📋 Task assigned to you (#";

/// BUG-048: extract the task id from a task-assigned notice, if this is one.
pub(crate) fn parse_task_assignment_notice(content: &str) -> Option<String> {
    let rest = content.trim_start().strip_prefix(TASK_ASSIGNMENT_NOTICE_PREFIX)?;
    let end = rest.find(')')?;
    let id = rest[..end].trim();
    (!id.is_empty()).then(|| id.to_owned())
}

/// BUG-048: drop the messages that are about to be re-delivered from the ack
/// set, so the next drain can claim them again.
pub(crate) fn ack_ids_excluding(ack_ids: &[String], excluded: &HashSet<&str>) -> Vec<String> {
    ack_ids
        .iter()
        .filter(|id| !excluded.contains(id.as_str()))
        .cloned()
        .collect()
}

pub(crate) fn spawn_attach_agent_process_bg(
    service: Arc<TeamSessionService>,
    session: Arc<TeamSession>,
    user_id: String,
    agent: TeamAgent,
    task_manager: Arc<dyn IWorkerTaskManager>,
    reservation: ReserveAttach,
    notify_leader_on_failure: bool,
) {
    tokio::spawn(async move {
        let outcome = match reservation {
            ReserveAttach::Start(lease) => {
                attach_member_runtime(
                    Arc::clone(&service),
                    Arc::clone(&session),
                    user_id,
                    agent.clone(),
                    task_manager,
                    lease,
                    notify_leader_on_failure,
                )
                .await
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
                    "team member runtime attach waiting"
                );
                waiter.wait().await
            }
            ReserveAttach::AlreadyReady => AttachOutcome::Ready,
            ReserveAttach::SessionStopped => AttachOutcome::SessionStopped,
        };

        if outcome != AttachOutcome::Ready {
            return;
        }

        let _ = service.with_published_session(&session, |current| {
            current
                .work_coordinator
                .set_runtime_constraint(&agent.slot_id, RuntimeConstraint::Ready);
            current.event_loops.notify(&agent.slot_id);
        });
    });
}

/// P5-253 (#4352): is this conversation executing a turn right now? The agent
/// pump drives `IAgentTask::status()` off every turn's boundaries, including
/// CLI-initiated turns, so a `Running` status means a rebuild would kill live
/// work.
pub(crate) fn conversation_turn_active(task_manager: &dyn IWorkerTaskManager, conversation_id: &str) -> bool {
    matches!(
        task_manager.get_task(conversation_id).and_then(|task| task.status()),
        Some(ConversationStatus::Running)
    )
}

pub(crate) async fn attach_member_runtime(
    service: Arc<TeamSessionService>,
    session: Arc<TeamSession>,
    user_id: String,
    agent: TeamAgent,
    task_manager: Arc<dyn IWorkerTaskManager>,
    lease: AttachLease,
    notify_leader_on_failure: bool,
) -> AttachOutcome {
    attach_member_runtime_inner(
        service,
        session,
        user_id,
        agent,
        task_manager,
        lease,
        notify_leader_on_failure,
        true,
        true,
    )
    .await
}

/// Explicit restart variant: the caller (user restart) WANTS the rebuild even
/// though the guard added by P5-253 protects reconciliation attaches. The
/// restart path already refuses a busy slot before reserving.
pub(crate) async fn attach_member_runtime_restart(
    service: Arc<TeamSessionService>,
    session: Arc<TeamSession>,
    user_id: String,
    agent: TeamAgent,
    task_manager: Arc<dyn IWorkerTaskManager>,
    lease: AttachLease,
    notify_leader_on_failure: bool,
) -> AttachOutcome {
    attach_member_runtime_inner(
        service,
        session,
        user_id,
        agent,
        task_manager,
        lease,
        notify_leader_on_failure,
        true,
        false,
    )
    .await
}

/// Attach a member whose previous runtime has already been stopped by the
/// caller. Used by context reset so clearing the resume anchor happens after
/// the old process exits and before any replacement process can start.
pub(crate) async fn attach_member_runtime_after_kill(
    service: Arc<TeamSessionService>,
    session: Arc<TeamSession>,
    user_id: String,
    agent: TeamAgent,
    task_manager: Arc<dyn IWorkerTaskManager>,
    lease: AttachLease,
    notify_leader_on_failure: bool,
) -> AttachOutcome {
    attach_member_runtime_inner(
        service,
        session,
        user_id,
        agent,
        task_manager,
        lease,
        notify_leader_on_failure,
        false,
        true,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn attach_member_runtime_inner(
    service: Arc<TeamSessionService>,
    session: Arc<TeamSession>,
    user_id: String,
    agent: TeamAgent,
    task_manager: Arc<dyn IWorkerTaskManager>,
    lease: AttachLease,
    notify_leader_on_failure: bool,
    kill_existing: bool,
    respect_active_turn: bool,
) -> AttachOutcome {
    let started_at = Instant::now();
    let operation_id = lease.operation_id();
    let generation = session.generation().to_owned();
    session
        .work_coordinator
        .set_runtime_constraint(&agent.slot_id, RuntimeConstraint::Starting { operation_id });
    // Session-level `Starting` drives the full-screen warmup overlay, which is
    // leader-scoped (spec 5.4/5.5): it only reflects leader bootstrap/failure.
    // A teammate attach is surfaced inline via its own
    // `agentRuntimeStatusChanged=pending` (broadcast by the caller), so it must
    // NOT resurface the overlay on lazy wakeup / add-member / directed retry.
    if agent.role == TeammateRole::Lead {
        service.publish_member_runtime_starting_if_current(&session);
    }
    info!(
        team_id = session.team_id(),
        slot_id = agent.slot_id,
        conversation_id = agent.conversation_id,
        operation_id,
        generation,
        duration_ms = 0,
        error_classification = "none",
        "team member runtime attach started"
    );

    // P5-253 (#4352): a reconciliation attach must not rebuild a runtime whose
    // conversation turn is executing — the rebuild kills that turn with
    // `TeamMcpRebuild`. The reservation path already skips busy members; this
    // closes the race where a turn starts between reservation and attach.
    // Settle the lease as Ready so waiters proceed against the live runtime.
    if respect_active_turn && kill_existing && conversation_turn_active(task_manager.as_ref(), &agent.conversation_id) {
        if session.member_runtimes.commit_ready(&lease) {
            session
                .work_coordinator
                .set_runtime_constraint(&agent.slot_id, RuntimeConstraint::Ready);
            service.refresh_member_runtime_status(&session).await;
        }
        warn!(
            team_id = session.team_id(),
            slot_id = agent.slot_id,
            conversation_id = agent.conversation_id,
            operation_id,
            generation,
            "team member runtime attach skipped: conversation turn is active (rebuild would kill it)"
        );
        return AttachOutcome::Ready;
    }

    let attach_result = TeamSession::attach_spawned_agent_process(
        &service,
        &agent,
        session.mcp_stdio_config(&agent.slot_id),
        &user_id,
        &task_manager,
        kill_existing,
    )
    .await;
    let mcp_fingerprint = attach_result.as_ref().ok().and_then(|value| value.clone());
    if let Err(error) = attach_result {
        service
            .cleanup_stale_member_runtime_task(&session, &agent.conversation_id)
            .await;
        let failure = sanitize_member_runtime_failure(&error);
        // Log the RAW error before it is sanitized away: the broadcast/public
        // reason is intentionally generic ("Agent runtime failed to start"),
        // and without this line production logs carry no trace of the actual
        // cause (Sentry ELECTRON-3PP was only diagnosable by timing forensics).
        // TeamError texts here are runtime/spawn diagnostics (never prompts,
        // tool payloads, or secrets), so info-level visibility is safe.
        warn!(
            team_id = session.team_id(),
            slot_id = agent.slot_id,
            conversation_id = agent.conversation_id,
            operation_id,
            generation,
            error_classification = failure.classification,
            error = %error,
            "team member runtime attach failed"
        );
        if session.member_runtimes.commit_failed(&lease, failure.clone()) {
            service.broadcast_agent_runtime_status(
                session.user_id(),
                session.team_id(),
                &agent,
                TeamAgentRuntimeStatus::Failed,
                Some(failure.public_reason.clone()),
            );
            let _ = session
                .scheduler
                .set_status(&agent.slot_id, TeammateStatus::Error)
                .await;
            // Preserve unread: a failed attach must NOT mark the pending mailbox
            // rows read. Keeping `read=0` lets a later retry re-drain them via
            // reconcile_mailbox instead of silently dropping the delivery that
            // triggered the (lazy) wakeup (spec 5.4b). We still run
            // `set_runtime_constraint(Failed)` so registry/coordinator/run state
            // converges; we just ignore its `terminal_message_ids`.
            let _update = session.work_coordinator.set_runtime_constraint(
                &agent.slot_id,
                RuntimeConstraint::Failed {
                    operation_id,
                    classification: failure.classification,
                },
            );
            service.refresh_member_runtime_status(&session).await;
            if notify_leader_on_failure
                && let Err(notify_error) = session
                    .notify_leader_spawn_attach_failed(&agent.slot_id, &failure.public_reason)
                    .await
            {
                warn!(
                    team_id = session.team_id(),
                    slot_id = agent.slot_id,
                    conversation_id = agent.conversation_id,
                    operation_id,
                    generation,
                    duration_ms = started_at.elapsed().as_millis(),
                    error_classification = "leader_notification_failed",
                    error = %notify_error,
                    "team member runtime attach failure notification failed"
                );
            }
        } else {
            warn!(
                team_id = session.team_id(),
                slot_id = agent.slot_id,
                conversation_id = agent.conversation_id,
                operation_id,
                generation,
                duration_ms = started_at.elapsed().as_millis(),
                error_classification = "stale_attach_failure",
                "stale team member runtime attach failure ignored"
            );
        }
        info!(
            team_id = session.team_id(),
            slot_id = agent.slot_id,
            conversation_id = agent.conversation_id,
            operation_id,
            generation,
            duration_ms = started_at.elapsed().as_millis(),
            error_classification = failure.classification,
            "team member runtime attach completed"
        );
        return lease.waiter().wait().await;
    }

    if !session.member_runtimes.owns_attach(&lease) {
        cleanup_stale_attach(&service, &session, &agent, operation_id, &generation, started_at).await;
        return lease.waiter().wait().await;
    }

    let registered_event_loop = if session.event_loops.has(&agent.slot_id) {
        false
    } else {
        match service.register_event_loop(&session, &agent.slot_id) {
            Ok(registered) => registered,
            Err(error) => {
                service
                    .cleanup_stale_member_runtime_task(&session, &agent.conversation_id)
                    .await;
                let failure = MemberRuntimeFailure {
                    classification: "event_loop_registration_failed",
                    public_reason: "Agent runtime event loop could not be registered".to_owned(),
                };
                session.member_runtimes.commit_failed(&lease, failure.clone());
                session.work_coordinator.set_runtime_constraint(
                    &agent.slot_id,
                    RuntimeConstraint::Failed {
                        operation_id,
                        classification: failure.classification,
                    },
                );
                service.refresh_member_runtime_status(&session).await;
                warn!(
                    team_id = session.team_id(),
                    slot_id = agent.slot_id,
                    conversation_id = agent.conversation_id,
                    operation_id,
                    generation,
                    duration_ms = started_at.elapsed().as_millis(),
                    error_classification = failure.classification,
                    error = ?error,
                    "team member runtime attach event loop registration failed"
                );
                return lease.waiter().wait().await;
            }
        }
    };

    if !session.member_runtimes.commit_ready(&lease) {
        if registered_event_loop {
            session.event_loops.remove(&agent.slot_id);
        }
        cleanup_stale_attach(&service, &session, &agent, operation_id, &generation, started_at).await;
        return lease.waiter().wait().await;
    }
    session
        .work_coordinator
        .set_runtime_constraint(&agent.slot_id, RuntimeConstraint::Ready);
    if let Some(fingerprint) = mcp_fingerprint {
        session
            .work_coordinator
            .complete_mcp_refresh(&agent.slot_id, &fingerprint);
    }
    session.event_loops.notify(&agent.slot_id);

    if !service.publish_member_runtime_ready_if_current(&session, &agent) {
        if registered_event_loop {
            session.event_loops.remove(&agent.slot_id);
        }
        cleanup_stale_attach(&service, &session, &agent, operation_id, &generation, started_at).await;
        return AttachOutcome::SessionStopped;
    }
    service.refresh_member_runtime_status(&session).await;
    info!(
        team_id = session.team_id(),
        slot_id = agent.slot_id,
        conversation_id = agent.conversation_id,
        operation_id,
        generation,
        duration_ms = started_at.elapsed().as_millis(),
        error_classification = "none",
        "team member runtime attach completed"
    );
    AttachOutcome::Ready
}

/// REQ-057: `team_system` guidance message text for a long-running decision.
/// Returns `(content, summary)`.
fn long_running_decision_message(decision: LongRunningDecision) -> (String, &'static str) {
    match decision {
        LongRunningDecision::Approved {
            decided_at,
            budget,
            remaining_turns,
        } => {
            let deadline = decided_at.saturating_add(budget.max_wall_clock_ms());
            let content = format!(
                "用户已批准长程模式（long-running）。新预算周期起始 {start}（时间戳 {decided_at}）；预算：{hours} 小时 / {max_turns} 轮 / 无进展 {max_no_progress} 次，墙钟截至 {deadline}（剩余约 {remaining}），剩余 {remaining_turns} 轮。\n\n\
                 接下来系统会自动续跑（催你推进工作）：续跑由任务板上的可执行任务（pending / in_progress 且未 blocked）驱动——任务板是续跑燃料。请尽快用 `team_task_create` / `team_task_update` 把接下来的工作挂到任务板并指派 owner，每轮结束前保证板上有可执行任务；即使任务板空了也要继续找活，并把后续工作安排到任务板。\n\n\
                 任务板为空时：普通自动续跑会立即以 `goal_complete` 停止；长程模式期间空板不会因 `no_progress` 停止，系统会逐步退避唤醒（1→2→4→8 分钟，封顶 15 分钟）。轮次（{max_turns}）或墙钟（{hours} 小时）到同样停止。\n\n\
                 如目标完成、实在没有可派的工作或用户要求停止，请调用 `team_stop_long_running`；用户也可在界面点停止。",
                start = format_utc_minute(decided_at),
                deadline = format_utc_minute(deadline),
                remaining = format_budget_minutes(budget.max_wall_clock_ms()),
                hours = budget.max_wall_clock_hours,
                max_turns = budget.max_turns,
                max_no_progress = budget.max_no_progress,
            );
            (content, "Long-running mode approved")
        }
        LongRunningDecision::Declined { .. } => (
            "用户拒绝（暂不开启）本次长程请求；长程模式未开启。请按既有任务板/自动续跑规则继续或收尾，不要立即重发长程请求，等待用户下一步指示。"
                .to_owned(),
            "Long-running request declined",
        ),
    }
}

/// P5-1399: structured `team_notice` payload for a long-running decision,
/// derived from the same `LongRunningDecision` as the readable message text.
fn long_run_guidance_notice(decision: LongRunningDecision) -> TeamLongRunGuidanceNotice {
    match decision {
        LongRunningDecision::Approved { decided_at, budget, .. } => {
            TeamLongRunGuidanceNotice::approved(decided_at, budget)
        }
        LongRunningDecision::Declined { decided_at } => TeamLongRunGuidanceNotice::declined(decided_at),
    }
}

/// REQ-057 Q9: the `## Auto Continue` section body for a scheduled
/// auto-continue turn. Falls back to the ordinary guidance when no budget
/// snapshot was recorded.
fn auto_continue_guidance(notice: Option<AutoContinueNotice>) -> String {
    let Some(notice) = notice else {
        return "自动续跑：任务板仍有未完成且可执行的任务，请继续推进（直接使用团队工具/任务板行动，不要只回复确认）。任务板是续跑燃料——本轮结束前请用 `team_task_create` / `team_task_update` 把后续工作挂到任务板并指派 owner；任务板为空时会自动停止（goal_complete），轮次或墙钟到也会停止。"
            .to_owned();
    };
    let deadline = notice
        .wall_clock_deadline
        .map(|deadline| format!("；墙钟截至 {}", format_utc_minute(deadline)))
        .unwrap_or_default();
    if notice.long_running {
        format!(
            "长程模式：这是系统自动续跑的回合（用户已批准，长程已开启）。剩余约 {remaining} / 剩余 {remaining_turns} 轮（预算 {hours} 小时 / {max_turns} 轮{deadline}）。续跑由任务板上的可执行任务（pending / in_progress 且未 blocked）驱动——任务板是续跑燃料：先查任务板/成员状态；有目标未完成则继续推进；即使任务板空了也要继续找活，并用 `team_task_create` / `team_task_update` 把接下来的工作安排到任务板并指派 owner，每轮结束前保证板上有可执行任务。长程期间不会因空板/无进展（no_progress）停止，只在墙钟 {hours} 小时、轮次 {max_turns}、用户 Stop 或你调用 `team_stop_long_running` 时停止（空板时系统会逐步退避唤醒）；实在没活可派时如实收尾并调用 `team_stop_long_running`。",
            remaining = format_budget_minutes(notice.remaining_ms),
            remaining_turns = notice.remaining_turns,
            hours = notice.max_wall_clock_hours,
            max_turns = notice.max_turns,
        )
    } else {
        format!(
            "自动续跑：任务板仍有未完成且可执行的任务，请继续推进（直接使用团队工具/任务板行动，不要只回复确认）。任务板是续跑燃料——本轮结束前请用 `team_task_create` / `team_task_update` 把后续工作挂到任务板并指派 owner，每轮结束前保证板上有可执行任务；任务板为空时会立即停止（goal_complete），轮次或墙钟到也会停止；如需长时间持续运行，请用户确认开启长程模式。当前预算剩余约 {remaining} / 剩余 {remaining_turns} 轮（上限 {hours} 小时 / {max_turns} 轮{deadline}）。",
            remaining = format_budget_minutes(notice.remaining_ms),
            remaining_turns = notice.remaining_turns,
            hours = notice.max_wall_clock_hours,
            max_turns = notice.max_turns,
        )
    }
}

/// REQ-026 notice text for a message that never started. Pure so the
/// correlation-id contract is unit-testable.
fn side_effect_failure_notice(
    slot_id: &str,
    message_ids: &[String],
    task_ids: &[String],
    classification: &str,
) -> String {
    let messages = message_ids.join(", ");
    let tasks = task_ids.join(", ");
    format!(
        "Teammate {slot_id} turn failed after producing output or side effects ({classification}). \
         The batch was not retried automatically to avoid duplicate side effects. \
         message_ids: [{messages}] task_ids: [{tasks}]. \
         Review the teammate conversation and resend manually if the work is still needed."
    )
}

fn start_retry_exhausted_notice(slot_id: &str, message_ids: &[String], task_ids: &[String], attempts: u8) -> String {
    let messages = message_ids.join(", ");
    let tasks = task_ids.join(", ");
    format!(
        "Teammate {slot_id} could not start its turn for {} message(s) after {attempts} start attempts. \
         Those messages were abandoned, but the teammate was not paused and its delivery retry budget was not consumed. \
         message_ids: [{messages}] task_ids: [{tasks}]. \
         Check the teammate conversation and resend manually if the work is still needed.",
        message_ids.len()
    )
}

fn accept_timeout_notice(stuck_slot_id: &str, message_id: &str, task_id: Option<&str>, waited_secs: u64) -> String {
    let task_suffix = task_id.map(|id| format!(" (task {id})")).unwrap_or_default();
    format!(
        "Teammate {stuck_slot_id} has not started processing message {message_id}{task_suffix} after one wake retry (~{waited_secs}s). The message is still queued and not lost; the slot has no active turn, so it may be wedged. Check it (team_members / team_slot_work) before assigning more work."
    )
}

fn accept_busy_notice(
    stuck_slot_id: &str,
    message_id: &str,
    task_id: Option<&str>,
    waited_secs: u64,
    busy: &AcceptBusyInfo,
    turn_elapsed_secs: Option<u64>,
) -> String {
    let task_suffix = task_id.map(|id| format!(" (task {id})")).unwrap_or_default();
    let busy_detail = match busy.reason {
        AcceptBusyReason::ActiveBatch => match (&busy.active_turn_id, &busy.active_batch_id) {
            (Some(turn_id), _) => format!(
                "active turn {turn_id} has been running ~{}s",
                turn_elapsed_secs.unwrap_or(0)
            ),
            (None, Some(batch_id)) => format!("active batch {batch_id} is running"),
            (None, None) => "an active turn is running".to_owned(),
        },
        AcceptBusyReason::PendingStartRetry => "its previous turn start is retrying after a backoff".to_owned(),
        AcceptBusyReason::RuntimeTransient => "its runtime is restarting".to_owned(),
    };
    format!(
        "Teammate {stuck_slot_id} is busy, so message {message_id}{task_suffix} is still queued: {busy_detail} (message queued ~{waited_secs}s). The message is still queued and not lost; this is expected while the slot is busy. Check team_members / team_slot_work before interrupting the turn."
    )
}

// ---------------------------------------------------------------------------
// BUG-192: busy-aware REQ-026 accept watchdog
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AcceptBusyReason {
    ActiveBatch,
    PendingStartRetry,
    RuntimeTransient,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AcceptBusyInfo {
    pub reason: AcceptBusyReason,
    pub active_batch_id: Option<String>,
    pub active_turn_id: Option<String>,
    pub active_turn_started_at_ms: Option<TimestampMs>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AcceptWatchProbe {
    Started,
    Observed,
    StartingOwn { is_lead: bool },
    QueuedIdle { is_lead: bool },
    Busy(AcceptBusyInfo),
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct AcceptWatchTimings {
    pub timeout: Duration,
    pub retry_window: Duration,
    pub busy_cap: Duration,
}

#[derive(Debug, Clone)]
pub(crate) struct AcceptWatchState {
    pub sleep_for: Duration,
    pub rewoken: bool,
    pub busy_deferred: Duration,
    pub was_busy: bool,
}

impl AcceptWatchState {
    pub(crate) fn new(timings: &AcceptWatchTimings) -> Self {
        Self {
            sleep_for: timings.timeout.max(Duration::from_millis(1)),
            rewoken: false,
            busy_deferred: Duration::ZERO,
            was_busy: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AcceptWatchAction {
    Sleep,
    Exit,
    Deferred { first: bool },
    ReWake { is_lead: bool },
    NotifyIdle,
    NotifyBusy,
}

/// Classify the current acceptance state for a queued mailbox message.
pub(crate) fn probe_message_accept(
    coordinator: &SlotWorkCoordinator,
    event_loops: &EventLoopRegistry,
    slot_id: &str,
    message_id: &str,
) -> AcceptWatchProbe {
    let snapshot = coordinator.slot_snapshot(slot_id);
    let is_lead = snapshot
        .as_ref()
        .is_some_and(|slot| slot.role == TeamRunTargetRole::Lead);
    match coordinator.message_accept_state(slot_id, message_id) {
        MessageAcceptState::Started => AcceptWatchProbe::Started,
        MessageAcceptState::ObservedByActiveBatch { .. } => AcceptWatchProbe::Observed,
        MessageAcceptState::StartingOwnBatch => AcceptWatchProbe::StartingOwn { is_lead },
        MessageAcceptState::QueuedBusy {
            active_batch_id,
            active_turn_id,
            active_turn_started_at_ms,
        } => AcceptWatchProbe::Busy(AcceptBusyInfo {
            reason: AcceptBusyReason::ActiveBatch,
            active_batch_id: Some(active_batch_id),
            active_turn_id,
            active_turn_started_at_ms,
        }),
        MessageAcceptState::QueuedIdle => {
            if event_loops.has_pending_retry(slot_id) {
                AcceptWatchProbe::Busy(AcceptBusyInfo {
                    reason: AcceptBusyReason::PendingStartRetry,
                    active_batch_id: None,
                    active_turn_id: None,
                    active_turn_started_at_ms: None,
                })
            } else if snapshot.as_ref().is_some_and(|slot| {
                matches!(
                    slot.runtime_constraint,
                    RuntimeConstraint::Starting { .. } | RuntimeConstraint::Removing { .. }
                )
            }) {
                AcceptWatchProbe::Busy(AcceptBusyInfo {
                    reason: AcceptBusyReason::RuntimeTransient,
                    active_batch_id: None,
                    active_turn_id: None,
                    active_turn_started_at_ms: None,
                })
            } else {
                AcceptWatchProbe::QueuedIdle { is_lead }
            }
        }
    }
}

/// One step of the accept-watchdog state machine. Pure so the busy-deferral
/// timing rules are unit-testable without real sleeps.
pub(crate) fn accept_watch_advance(
    state: &mut AcceptWatchState,
    probe: &AcceptWatchProbe,
    timings: &AcceptWatchTimings,
) -> AcceptWatchAction {
    let slept = state.sleep_for;
    match probe {
        AcceptWatchProbe::Started | AcceptWatchProbe::Observed => AcceptWatchAction::Exit,
        AcceptWatchProbe::Busy(_) => {
            state.busy_deferred = state.busy_deferred.saturating_add(slept);
            if state.busy_deferred >= timings.busy_cap {
                return AcceptWatchAction::NotifyBusy;
            }
            let first = !state.was_busy;
            state.was_busy = true;
            let remaining = timings.busy_cap.saturating_sub(state.busy_deferred);
            state.sleep_for = timings.retry_window.min(remaining).max(Duration::from_millis(1));
            AcceptWatchAction::Deferred { first }
        }
        AcceptWatchProbe::StartingOwn { is_lead } | AcceptWatchProbe::QueuedIdle { is_lead } => {
            if state.was_busy {
                // Busy cleared: restart a fresh accept window from now.
                state.was_busy = false;
                state.sleep_for = timings.timeout.max(Duration::from_millis(1));
                return AcceptWatchAction::Sleep;
            }
            if !state.rewoken {
                state.rewoken = true;
                state.sleep_for = timings.retry_window.max(Duration::from_millis(1));
                AcceptWatchAction::ReWake { is_lead: *is_lead }
            } else {
                AcceptWatchAction::NotifyIdle
            }
        }
    }
}

#[async_trait::async_trait]
trait AcceptWatchDriver: Send + Sync {
    async fn probe(&self) -> Option<AcceptWatchProbe>;
    fn on_deferred(&self, _probe: &AcceptWatchProbe) {}
    async fn re_wake(&self, is_lead: bool);
    async fn notify_idle(&self, waited_secs: u64);
    async fn notify_busy(&self, waited_secs: u64, busy: &AcceptBusyInfo);
}

async fn run_accept_watchdog_loop<D: AcceptWatchDriver>(driver: &D, timings: AcceptWatchTimings) {
    let started_at = tokio::time::Instant::now();
    let mut state = AcceptWatchState::new(&timings);
    loop {
        tokio::time::sleep(state.sleep_for).await;
        let Some(probe) = driver.probe().await else {
            return;
        };
        match accept_watch_advance(&mut state, &probe, &timings) {
            AcceptWatchAction::Exit => return,
            AcceptWatchAction::Sleep => {}
            AcceptWatchAction::Deferred { first } => {
                if first {
                    driver.on_deferred(&probe);
                }
            }
            AcceptWatchAction::ReWake { is_lead } => driver.re_wake(is_lead).await,
            AcceptWatchAction::NotifyIdle => {
                driver.notify_idle(started_at.elapsed().as_secs()).await;
                return;
            }
            AcceptWatchAction::NotifyBusy => {
                if let AcceptWatchProbe::Busy(info) = &probe {
                    driver.notify_busy(started_at.elapsed().as_secs(), info).await;
                }
                return;
            }
        }
    }
}

struct SessionAcceptWatchDriver {
    service: Arc<TeamSessionService>,
    team_id: String,
    slot_id: String,
    message_id: String,
    task_id: Option<String>,
}

impl SessionAcceptWatchDriver {
    fn session(&self) -> Option<Arc<TeamSession>> {
        self.service.get_published_session(&self.team_id)
    }
}

#[async_trait::async_trait]
impl AcceptWatchDriver for SessionAcceptWatchDriver {
    async fn probe(&self) -> Option<AcceptWatchProbe> {
        let session = self.session()?;
        Some(probe_message_accept(
            &session.work_coordinator,
            &session.event_loops,
            &self.slot_id,
            &self.message_id,
        ))
    }

    fn on_deferred(&self, probe: &AcceptWatchProbe) {
        if let AcceptWatchProbe::Busy(info) = probe {
            info!(
                team_id = %self.team_id,
                slot_id = %self.slot_id,
                message_id = %self.message_id,
                reason = ?info.reason,
                active_batch_id = info.active_batch_id.as_deref(),
                active_turn_id = info.active_turn_id.as_deref(),
                "REQ-026: accept watchdog deferred; target slot busy"
            );
        }
    }

    async fn re_wake(&self, is_lead: bool) {
        let Some(session) = self.session() else {
            return;
        };
        session.event_loops.notify(&self.slot_id);
        if !is_lead {
            info!(
                team_id = %self.team_id,
                slot_id = %self.slot_id,
                message_id = %self.message_id,
                "REQ-026: message not started within the accept window; re-woke the target slot"
            );
        }
    }

    async fn notify_idle(&self, waited_secs: u64) {
        let Some(session) = self.session() else {
            return;
        };
        if let Err(error) = session
            .notify_leader_accept_timeout(&self.slot_id, &self.message_id, self.task_id.as_deref(), waited_secs)
            .await
        {
            warn!(
                team_id = %self.team_id,
                slot_id = %self.slot_id,
                message_id = %self.message_id,
                error = %error,
                "REQ-026: failed to notify the lead about an unaccepted message"
            );
        }
    }

    async fn notify_busy(&self, waited_secs: u64, busy: &AcceptBusyInfo) {
        let Some(session) = self.session() else {
            return;
        };
        let turn_elapsed_secs = busy
            .active_turn_started_at_ms
            .map(|start| aionui_common::now_ms().saturating_sub(start).max(0) as u64 / 1000);
        if let Err(error) = session
            .notify_leader_busy_deferred(
                &self.slot_id,
                &self.message_id,
                self.task_id.as_deref(),
                waited_secs,
                busy,
                turn_elapsed_secs,
            )
            .await
        {
            warn!(
                team_id = %self.team_id,
                slot_id = %self.slot_id,
                message_id = %self.message_id,
                error = %error,
                "REQ-026: failed to notify the lead about a busy-deferred message"
            );
        }
        info!(
            team_id = %self.team_id,
            slot_id = %self.slot_id,
            message_id = %self.message_id,
            "REQ-026: accept watchdog busy deferral limit reached; notified the lead"
        );
    }
}

fn sanitize_member_runtime_failure(error: &TeamError) -> MemberRuntimeFailure {
    let classification = match error {
        TeamError::Database(_) => "runtime_configuration_failed",
        TeamError::SessionNotFound(_) => "session_stopped",
        _ => "runtime_start_failed",
    };
    MemberRuntimeFailure {
        classification,
        public_reason: "Agent runtime failed to start".to_owned(),
    }
}

async fn cleanup_stale_attach(
    service: &TeamSessionService,
    session: &TeamSession,
    agent: &TeamAgent,
    operation_id: u64,
    generation: &str,
    started_at: Instant,
) {
    service
        .cleanup_stale_member_runtime_task(session, &agent.conversation_id)
        .await;
    info!(
        team_id = session.team_id(),
        slot_id = agent.slot_id,
        conversation_id = agent.conversation_id,
        operation_id,
        generation,
        duration_ms = started_at.elapsed().as_millis(),
        error_classification = "attach_cancelled",
        "team member runtime attach cancelled"
    );
    warn!(
        team_id = session.team_id(),
        slot_id = agent.slot_id,
        conversation_id = agent.conversation_id,
        operation_id,
        generation,
        duration_ms = started_at.elapsed().as_millis(),
        error_classification = "stale_attach_completion",
        "stale team member runtime attach completion rejected"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event_loop::AgentLoopContext;
    use crate::test_utils::MockTeamRepo;
    use crate::types::{Team, TeamAgent, TeammateRole};
    use crate::work_coordinator::SlotPhase;
    use aionui_ai_agent::AgentError;
    use aionui_ai_agent::agent_task::AgentInstance;
    use aionui_ai_agent::types::BuildTaskOptions;
    use aionui_api_types::WebSocketMessage;
    use aionui_common::{AgentKillReason, TimestampMs};
    use std::sync::{Arc, Mutex};

    struct NullBroadcaster;
    impl EventBroadcaster for NullBroadcaster {
        fn broadcast(&self, _msg: WebSocketMessage<serde_json::Value>) {}
    }

    struct NoopTurnPort;

    struct BlockingRunningTurnPort {
        started_tx: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release_rx: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    }

    impl BlockingRunningTurnPort {
        fn new(started_tx: tokio::sync::oneshot::Sender<()>, release_rx: tokio::sync::oneshot::Receiver<()>) -> Self {
            Self {
                started_tx: Mutex::new(Some(started_tx)),
                release_rx: Mutex::new(Some(release_rx)),
            }
        }
    }

    #[async_trait::async_trait]
    impl crate::ports::AgentTurnExecutionPort for BlockingRunningTurnPort {
        async fn run_agent_turn(
            &self,
            request: crate::ports::AgentTurnRequest,
        ) -> Result<crate::ports::AgentTurnOutcome, crate::ports::AgentTurnExecutionError> {
            if let Some(on_started) = request.on_started.as_ref() {
                on_started(crate::ports::AgentTurnStarted {
                    team_run_id: request.team_run_id.clone(),
                    slot_id: request.slot_id.clone(),
                    role: request.role.clone(),
                    conversation_id: request.conversation_id.clone(),
                    turn_id: "turn-background".into(),
                })
                .await;
            }
            if let Some(tx) = self.started_tx.lock().unwrap().take() {
                let _ = tx.send(());
            }
            let release_rx = self.release_rx.lock().unwrap().take();
            if let Some(rx) = release_rx {
                let _ = rx.await;
            }
            Ok(crate::ports::AgentTurnOutcome {
                conversation_id: request.conversation_id,
                turn_id: "turn-background".into(),
                status: crate::ports::AgentTurnStatus::Completed,
                runtime: None,
                saw_tool_or_side_effect: false,
            })
        }
    }

    /// Reports that the batch was claimed *without* invoking `on_started`, so the
    /// slot has an active batch but no turn_id, then fails the start once released.
    /// Reproduces the one path where interrupt metadata had no owner.
    struct StartFailsWithoutStartedCallback {
        claimed_tx: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release_rx: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    }

    #[async_trait::async_trait]
    impl crate::ports::AgentTurnExecutionPort for StartFailsWithoutStartedCallback {
        async fn run_agent_turn(
            &self,
            _request: crate::ports::AgentTurnRequest,
        ) -> Result<crate::ports::AgentTurnOutcome, crate::ports::AgentTurnExecutionError> {
            if let Some(tx) = self.claimed_tx.lock().unwrap().take() {
                let _ = tx.send(());
            }
            let release_rx = self.release_rx.lock().unwrap().take();
            if let Some(rx) = release_rx {
                let _ = rx.await;
            }
            Err(crate::ports::AgentTurnExecutionError::Failed {
                reason: "forced start failure".into(),
            })
        }
    }

    #[async_trait::async_trait]
    impl crate::ports::AgentTurnExecutionPort for NoopTurnPort {
        async fn run_agent_turn(
            &self,
            request: crate::ports::AgentTurnRequest,
        ) -> Result<crate::ports::AgentTurnOutcome, crate::ports::AgentTurnExecutionError> {
            if let Some(on_started) = request.on_started.as_ref() {
                on_started(crate::ports::AgentTurnStarted {
                    team_run_id: request.team_run_id.clone(),
                    slot_id: request.slot_id.clone(),
                    role: request.role.clone(),
                    conversation_id: request.conversation_id.clone(),
                    turn_id: "turn-test".into(),
                })
                .await;
            }
            Ok(crate::ports::AgentTurnOutcome {
                conversation_id: request.conversation_id,
                turn_id: "turn-test".into(),
                status: crate::ports::AgentTurnStatus::Completed,
                runtime: None,
                saw_tool_or_side_effect: false,
            })
        }
    }

    fn noop_turn_port() -> Arc<dyn crate::ports::AgentTurnExecutionPort> {
        Arc::new(NoopTurnPort)
    }

    struct NoopCancellationPort;

    #[async_trait::async_trait]
    impl crate::ports::AgentTurnCancellationPort for NoopCancellationPort {
        async fn cancel_agent_turn(
            &self,
            _user_id: &str,
            _conversation_id: &str,
            _turn_id: &str,
        ) -> Result<(), crate::ports::AgentTurnExecutionError> {
            Ok(())
        }
    }

    fn noop_cancellation_port() -> Arc<dyn crate::ports::AgentTurnCancellationPort> {
        Arc::new(NoopCancellationPort)
    }

    struct FailingCancellationPort;

    #[async_trait::async_trait]
    impl crate::ports::AgentTurnCancellationPort for FailingCancellationPort {
        async fn cancel_agent_turn(
            &self,
            _user_id: &str,
            _conversation_id: &str,
            _turn_id: &str,
        ) -> Result<(), crate::ports::AgentTurnExecutionError> {
            Err(crate::ports::AgentTurnExecutionError::Failed {
                reason: "forced cancellation failure".into(),
            })
        }
    }

    #[derive(Default)]
    struct NoopProjectionStore;

    #[async_trait::async_trait]
    impl TeamProjectionMessageStore for NoopProjectionStore {
        fn mint_message_id(&self) -> String {
            "msg-test".into()
        }

        async fn find_projected_message(
            &self,
            _conversation_id: &str,
            _msg_id: &str,
            _msg_type: &str,
        ) -> Result<Option<aionui_db::models::MessageRow>, TeamError> {
            Ok(None)
        }

        async fn insert_projected_message(&self, _row: &aionui_db::models::MessageRow) -> Result<(), TeamError> {
            Ok(())
        }
    }

    fn noop_projection_store() -> Arc<dyn TeamProjectionMessageStore> {
        Arc::new(NoopProjectionStore)
    }

    /// RecordingBroadcaster used by the D29d-1 ratification test below to
    /// assert that `team.agentSpawned` is *not* emitted on failed spawns.
    #[derive(Default)]
    struct RecordingBroadcaster {
        events: Mutex<Vec<WebSocketMessage<serde_json::Value>>>,
    }

    impl RecordingBroadcaster {
        fn new() -> Self {
            Self::default()
        }

        fn names(&self) -> Vec<String> {
            self.events.lock().unwrap().iter().map(|e| e.name.clone()).collect()
        }

        fn events(&self) -> Vec<WebSocketMessage<serde_json::Value>> {
            self.events.lock().unwrap().clone()
        }
    }

    impl EventBroadcaster for RecordingBroadcaster {
        fn broadcast(&self, msg: WebSocketMessage<serde_json::Value>) {
            self.events.lock().unwrap().push(msg);
        }
    }

    fn backend_path() -> Arc<PathBuf> {
        Arc::new(PathBuf::from("/tmp/aioncore-test"))
    }

    /// In-memory stub for [`IWorkerTaskManager`]. Only `get_task` is
    /// exercised by D7b; the other methods are unreachable in these tests
    /// and panic to surface drift early.
    struct StubTaskManager {
        tasks: Mutex<std::collections::HashMap<String, AgentInstance>>,
        kill_calls: Mutex<Vec<(String, Option<AgentKillReason>)>>,
        kill_error: Option<String>,
    }

    impl StubTaskManager {
        fn new() -> Self {
            Self {
                tasks: Mutex::new(std::collections::HashMap::new()),
                kill_calls: Mutex::new(Vec::new()),
                kill_error: None,
            }
        }

        /// Build a stub whose `kill` always fails with `AgentError::NotFound` so
        /// tests can exercise the non-fatal kill branch in `remove_agent`.
        fn with_kill_error(msg: &str) -> Self {
            Self {
                tasks: Mutex::new(std::collections::HashMap::new()),
                kill_calls: Mutex::new(Vec::new()),
                kill_error: Some(msg.to_owned()),
            }
        }

        fn kill_calls(&self) -> Vec<(String, Option<AgentKillReason>)> {
            self.kill_calls.lock().unwrap().clone()
        }
    }

    #[async_trait::async_trait]
    impl IWorkerTaskManager for StubTaskManager {
        fn get_task(&self, conversation_id: &str) -> Option<AgentInstance> {
            self.tasks.lock().unwrap().get(conversation_id).cloned()
        }
        async fn get_or_build_task(
            &self,
            _conversation_id: &str,
            _options: BuildTaskOptions,
        ) -> Result<AgentInstance, AgentError> {
            panic!("get_or_build_task should not be called in D7b tests")
        }
        fn kill(&self, conversation_id: &str, reason: Option<AgentKillReason>) -> Result<(), AgentError> {
            self.kill_calls
                .lock()
                .unwrap()
                .push((conversation_id.to_owned(), reason));
            if let Some(msg) = &self.kill_error {
                return Err(AgentError::not_found(msg.clone()));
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
        async fn clear(&self) {}
        fn active_count(&self) -> usize {
            self.tasks.lock().unwrap().len()
        }
        fn collect_idle(&self, _idle_threshold_ms: TimestampMs) -> Vec<String> {
            Vec::new()
        }
    }

    /// Empty task_manager — `get_task` returns `None` for every conversation.
    fn empty_task_manager() -> Arc<dyn IWorkerTaskManager> {
        Arc::new(StubTaskManager::new())
    }

    fn make_team() -> Team {
        Team {
            id: "t1".into(),
            name: "Test Team".into(),
            workspace: "/tmp/test-team".into(),
            agents: vec![
                TeamAgent {
                    slot_id: "lead-1".into(),
                    name: "Lead".into(),
                    role: TeammateRole::Lead,
                    conversation_id: "c1".into(),
                    backend: "acp".into(),
                    model: "claude".into(),
                    assistant_id: None,
                    status: None,
                    conversation_type: None,
                    cli_path: None,
                    member_rules: None,
                },
                TeamAgent {
                    slot_id: "worker-1".into(),
                    name: "Worker".into(),
                    role: TeammateRole::Teammate,
                    conversation_id: "c2".into(),
                    backend: "acp".into(),
                    model: "claude".into(),
                    assistant_id: None,
                    status: None,
                    conversation_type: None,
                    cli_path: None,
                    member_rules: None,
                },
            ],
            lead_agent_id: Some("lead-1".into()),
            created_at: 1000,
            updated_at: 1000,
        }
    }

    async fn start_session() -> TeamSession {
        start_session_with_prompt_dump(crate::prompt_dump::TeamPromptDumpConfig::disabled()).await
    }

    async fn start_session_with_prompt_dump(prompt_dump: crate::prompt_dump::TeamPromptDumpConfig) -> TeamSession {
        let repo: Arc<dyn ITeamRepository> = Arc::new(MockTeamRepo::new());
        let broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        TeamSession::start_with_prompt_dump(
            make_team(),
            repo,
            broadcaster,
            backend_path(),
            empty_task_manager(),
            noop_turn_port(),
            noop_cancellation_port(),
            noop_projection_store(),
            "user-test".into(),
            Weak::<TeamSessionService>::new(),
            prompt_dump,
        )
        .await
        .unwrap()
    }

    async fn start_session_arc() -> Arc<TeamSession> {
        Arc::new(start_session().await)
    }

    fn register_test_event_loop(session: &Arc<TeamSession>, slot_id: &str) {
        session
            .event_loops()
            .spawn(slot_id, test_loop_context(session, slot_id))
            .expect("test event loop registration");
    }

    fn test_loop_context(session: &Arc<TeamSession>, slot_id: &str) -> AgentLoopContext {
        AgentLoopContext {
            team_id: session.team_id().to_owned(),
            slot_id: slot_id.to_owned(),
            user_id: session.user_id().to_owned(),
            session: session.clone(),
            scheduler: session.scheduler().clone(),
            mailbox: session.mailbox().clone(),
            turn_port: session.turn_port().clone(),
            registry: session.event_loops().clone(),
        }
    }

    #[tokio::test]
    async fn event_loop_registry_rejects_duplicate_and_stopped_registration() {
        let session = Arc::new(start_session().await);
        register_test_event_loop(&session, "worker-1");

        assert_eq!(
            session
                .event_loops()
                .spawn("worker-1", test_loop_context(&session, "worker-1")),
            Err(crate::event_loop::EventLoopRegistrationError::Duplicate)
        );

        session.stop();
        assert_eq!(
            session
                .event_loops()
                .spawn("lead-1", test_loop_context(&session, "lead-1")),
            Err(crate::event_loop::EventLoopRegistrationError::Stopped)
        );
    }

    #[tokio::test]
    async fn start_and_stop() {
        let session = start_session().await;
        assert_eq!(session.team_id(), "t1");
        assert!(session.mcp_server.port() > 0);
        session.stop();
    }

    #[tokio::test]
    async fn mcp_stdio_config_for_agent() {
        let session = start_session().await;
        let config = session.mcp_stdio_config("lead-1");
        assert_eq!(config.team_id, "t1");
        assert_eq!(config.slot_id, "lead-1");
        assert_eq!(config.port, session.mcp_server.port());
        assert_eq!(config.token, session.mcp_server.auth_token());

        // Every agent shares the team's listener and token but must carry its own
        // slot_id — that is the only thing distinguishing callers on the MCP server.
        let worker = session.mcp_stdio_config("worker-1");
        assert_eq!(worker.port, config.port);
        assert_eq!(worker.token, config.token);
        assert_ne!(worker.slot_id, config.slot_id);
        session.stop();
    }

    #[tokio::test]
    async fn send_message_writes_to_lead_mailbox() {
        let repo = Arc::new(MockTeamRepo::new());
        let repo_dyn: Arc<dyn ITeamRepository> = repo.clone();
        let broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        let session = TeamSession::start(
            make_team(),
            repo_dyn,
            broadcaster,
            backend_path(),
            empty_task_manager(),
            noop_turn_port(),
            noop_cancellation_port(),
            noop_projection_store(),
            "user-test".into(),
            Weak::<TeamSessionService>::new(),
        )
        .await
        .unwrap();
        session.send_message("Hello team", None).await.unwrap();

        let state = repo.state.lock().unwrap();
        assert_eq!(state.messages.len(), 1);
        assert_eq!(state.messages[0].to_agent_id, "lead-1");
        assert_eq!(state.messages[0].from_agent_id, "user");
        assert_eq!(state.messages[0].content, "Hello team");
        session.stop();
    }

    #[tokio::test]
    async fn send_message_to_agent_writes_to_mailbox() {
        let repo = Arc::new(MockTeamRepo::new());
        let repo_dyn: Arc<dyn ITeamRepository> = repo.clone();
        let broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        let session = TeamSession::start(
            make_team(),
            repo_dyn,
            broadcaster,
            backend_path(),
            empty_task_manager(),
            noop_turn_port(),
            noop_cancellation_port(),
            noop_projection_store(),
            "user-test".into(),
            Weak::<TeamSessionService>::new(),
        )
        .await
        .unwrap();
        session
            .send_message_to_agent("worker-1", "Do this task", None)
            .await
            .unwrap();

        let state = repo.state.lock().unwrap();
        assert_eq!(state.messages.len(), 1);
        assert_eq!(state.messages[0].to_agent_id, "worker-1");
        assert_eq!(state.messages[0].content, "Do this task");
        session.stop();
    }

    #[tokio::test]
    async fn send_message_to_unknown_agent_returns_error() {
        let session = start_session().await;
        let result = session.send_message_to_agent("nonexistent", "Hello", None).await;
        assert!(result.is_err());
        session.stop();
    }

    #[tokio::test]
    async fn shutdown_without_active_run_opens_system_lifecycle_run() {
        let session = start_session().await;

        session
            .shutdown_agent("lead-1", "worker-1", Some("done".into()))
            .await
            .expect("leader may shut down a teammate");

        let unread = session.mailbox().peek_unread("t1", "worker-1").await.unwrap();
        assert_eq!(unread.len(), 1);
        // A run-scoped shutdown wake with no inheritable run now converges into a
        // SystemLifecycle run at the enqueue choke-point instead of enqueuing
        // run-less background work.
        assert!(session.team_run_manager().current_active_run_id().is_some());
        let payload = session
            .team_run_manager()
            .current_payload(&session.work_coordinator.snapshot())
            .expect("shutdown wake must open a run payload");
        assert_eq!(payload.source, aionui_api_types::TeamRunSource::SystemLifecycle);
        assert!(!payload.has_user_intervention);
        session.stop();
    }

    #[tokio::test]
    async fn add_and_remove_agent() {
        let session = start_session().await;

        let new_agent = TeamAgent {
            slot_id: "new-1".into(),
            name: "NewAgent".into(),
            role: TeammateRole::Teammate,
            conversation_id: "c3".into(),
            backend: "acp".into(),
            model: "claude".into(),
            assistant_id: None,
            status: None,
            conversation_type: None,
            cli_path: None,
            member_rules: None,
        };
        session.add_agent(&new_agent).await;

        let agents = session.scheduler.list_agents().await;
        assert_eq!(agents.len(), 3);

        session.remove_agent("new-1").await.unwrap();
        let agents = session.scheduler.list_agents().await;
        assert_eq!(agents.len(), 2);

        session.stop();
    }

    // -- W5-D30d-1: remove_agent kills the agent process ---------------------

    #[tokio::test]
    async fn remove_agent_calls_task_manager_kill() {
        let repo: Arc<dyn ITeamRepository> = Arc::new(MockTeamRepo::new());
        let broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        let stub = Arc::new(StubTaskManager::new());
        let stub_dyn: Arc<dyn IWorkerTaskManager> = stub.clone();
        let session = TeamSession::start(
            make_team(),
            repo,
            broadcaster,
            backend_path(),
            stub_dyn,
            noop_turn_port(),
            noop_cancellation_port(),
            noop_projection_store(),
            "user-test".into(),
            Weak::<TeamSessionService>::new(),
        )
        .await
        .unwrap();

        session.remove_agent("worker-1").await.unwrap();

        let calls = stub.kill_calls();
        assert_eq!(calls.len(), 1, "kill invoked exactly once");
        assert_eq!(calls[0].0, "c2", "kill targets removed slot's conversation_id");
        assert!(
            matches!(calls[0].1, Some(AgentKillReason::TeamDeleted)),
            "kill reason carries AgentKillReason"
        );
        session.stop();
    }

    #[tokio::test]
    async fn remove_agent_is_non_fatal_when_kill_fails() {
        let repo: Arc<dyn ITeamRepository> = Arc::new(MockTeamRepo::new());
        let broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        let stub = Arc::new(StubTaskManager::with_kill_error("task not found"));
        let stub_dyn: Arc<dyn IWorkerTaskManager> = stub.clone();
        let session = TeamSession::start(
            make_team(),
            repo,
            broadcaster,
            backend_path(),
            stub_dyn,
            noop_turn_port(),
            noop_cancellation_port(),
            noop_projection_store(),
            "user-test".into(),
            Weak::<TeamSessionService>::new(),
        )
        .await
        .unwrap();

        // kill returns Err(AgentError::NotFound) but remove_agent must still
        // succeed — NotFound means the worker already died, which is OK.
        session.remove_agent("worker-1").await.unwrap();

        let agents = session.scheduler.list_agents().await;
        assert_eq!(agents.len(), 1, "slot still removed even after kill failure");
        assert_eq!(stub.kill_calls().len(), 1);
        session.stop();
    }

    #[tokio::test]
    async fn rename_agent_in_session() {
        let session = start_session().await;
        session.rename_agent("worker-1", "Senior Worker").await.unwrap();

        let agent = session.scheduler.get_agent("worker-1").await.unwrap();
        assert_eq!(agent.name, "Senior Worker");

        session.stop();
    }

    #[tokio::test]
    async fn rename_unknown_agent_returns_error() {
        let session = start_session().await;
        let result = session.rename_agent("nonexistent", "X").await;
        assert!(result.is_err());
        session.stop();
    }

    #[tokio::test]
    async fn rename_agent_rejects_duplicate_in_session() {
        let session = start_session().await;
        let agents = session.scheduler.list_agents().await;
        let lead_name = agents.iter().find(|a| a.slot_id == "lead-1").unwrap().name.clone();

        // Rename worker-1 to the lead's name — should collide.
        let result = session.rename_agent("worker-1", &lead_name).await;
        assert!(result.is_err());

        session.stop();
    }

    // -- spawn_agent helpers + guard tests -----------------------------------

    fn sample_spawn_req() -> SpawnAgentRequest {
        SpawnAgentRequest {
            name: "Helper".into(),
            assistant_id: Some("word-creator".into()),
        }
    }

    #[tokio::test]
    async fn spawn_agent_rejects_unknown_caller() {
        let session = start_session().await;
        let result = session.spawn_agent("nonexistent", sample_spawn_req()).await;
        assert!(
            matches!(&result, Err(TeamError::AgentNotFound(_))),
            "unknown caller must surface AgentNotFound, got {result:?}"
        );
        session.stop();
    }

    // -- D7a new method tests ------------------------------------------------

    #[tokio::test]
    async fn recovery_scan_creates_one_wake_per_slot_with_non_self_unread() {
        let session = start_session_arc().await;
        let lead = session.scheduler().find_lead_slot_id().await.expect("lead");
        let worker = session
            .scheduler()
            .list_agents()
            .await
            .into_iter()
            .find(|agent| agent.slot_id != lead)
            .expect("worker")
            .slot_id;
        register_test_event_loop(&session, &lead);
        register_test_event_loop(&session, &worker);

        session
            .mailbox()
            .write(
                session.team_id(),
                &lead,
                "worker-1",
                MailboxMessageType::Message,
                "m1",
                None,
            )
            .await
            .expect("lead mailbox write 1");
        session
            .mailbox()
            .write(
                session.team_id(),
                &lead,
                "worker-2",
                MailboxMessageType::Message,
                "m2",
                None,
            )
            .await
            .expect("lead mailbox write 2");
        session
            .mailbox()
            .write(
                session.team_id(),
                &worker,
                &worker,
                MailboxMessageType::Message,
                "self",
                None,
            )
            .await
            .expect("self mailbox write");

        let result = session
            .try_start_recovery_drain("test_restore")
            .await
            .expect("scan should not fail");

        assert_eq!(result, vec![lead.clone()]);
        // Recovery drain now runs the recovered work inside a SystemLifecycle
        // run instead of run-less background, upholding the invariant that every
        // recovered turn is run-scoped. The lead's non-self unread drains into
        // exactly one such run (not one per message).
        let run_id = session
            .team_run_manager()
            .current_active_run_id()
            .expect("recovery drain must open a system run");
        let payload = session
            .team_run_manager()
            .current_payload(&session.work_coordinator().snapshot())
            .expect("the recovery system run must be observable");
        assert_eq!(payload.team_run_id, run_id);
        assert_eq!(payload.source, aionui_api_types::TeamRunSource::SystemLifecycle);
        assert!(!payload.has_user_intervention);
    }

    #[tokio::test]
    async fn recovery_scan_is_one_shot_per_session_lifecycle() {
        let session = start_session_arc().await;
        let lead = session.scheduler().find_lead_slot_id().await.expect("lead");
        register_test_event_loop(&session, &lead);

        let first = session
            .try_start_recovery_drain("test_restore_no_work")
            .await
            .expect("first scan");
        assert!(first.is_empty(), "empty first scan must not create recovery work");

        session
            .mailbox()
            .write(
                session.team_id(),
                &lead,
                "worker-1",
                MailboxMessageType::Message,
                "late",
                None,
            )
            .await
            .expect("late mailbox write");

        let second = session
            .try_start_recovery_drain("test_restore_second")
            .await
            .expect("second scan should not fail");

        assert!(
            second.is_empty(),
            "ordinary new work must not create a second recovery scan"
        );
    }

    #[tokio::test]
    async fn on_agent_finish_marks_idle_and_returns_lead_when_all_settled() {
        let session = start_session().await;

        // Worker is Working; on finish → mark idle → since the lead is the
        // only remaining non-idle member (actually also idle), all-idle
        // check returns the lead slot_id.
        session
            .scheduler
            .set_status("worker-1", TeammateStatus::Working)
            .await
            .unwrap();

        let result = session.on_agent_finish("c2", false).await.unwrap();
        assert_eq!(result.as_deref(), Some("lead-1"));

        let status = session.scheduler.get_status("worker-1").await.unwrap();
        assert_eq!(status, TeammateStatus::Idle);
        session.stop();
    }

    #[tokio::test]
    async fn on_agent_finish_lead_returns_none() {
        let session = start_session().await;
        session
            .scheduler
            .set_status("lead-1", TeammateStatus::Working)
            .await
            .unwrap();

        let result = session.on_agent_finish("c1", false).await.unwrap();
        assert!(result.is_none());
        session.stop();
    }

    #[tokio::test]
    async fn on_agent_finish_unknown_conversation_returns_error() {
        let session = start_session().await;
        let result = session.on_agent_finish("nope", false).await;
        assert!(result.is_err());
        session.stop();
    }

    // -- D7b wake-path tests -------------------------------------------------

    async fn start_session_with(task_manager: Arc<dyn IWorkerTaskManager>) -> (TeamSession, Arc<MockTeamRepo>) {
        let repo = Arc::new(MockTeamRepo::new());
        let repo_dyn: Arc<dyn ITeamRepository> = repo.clone();
        let broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        let session = TeamSession::start(
            make_team(),
            repo_dyn,
            broadcaster,
            backend_path(),
            task_manager,
            noop_turn_port(),
            noop_cancellation_port(),
            noop_projection_store(),
            "user-test".into(),
            Weak::<TeamSessionService>::new(),
        )
        .await
        .unwrap();
        (session, repo)
    }

    #[tokio::test]
    async fn send_message_persists_files_in_mailbox_without_inline_wake() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;

        session
            .send_message("Hello", Some(vec!["/tmp/a.txt".into(), "/tmp/b.txt".into()]))
            .await
            .unwrap();

        let unread = session.mailbox.peek_unread("t1", "lead-1").await.unwrap();
        assert_eq!(unread.len(), 1);
        assert_eq!(
            unread[0].files.as_deref(),
            Some(&["/tmp/a.txt".into(), "/tmp/b.txt".into()][..])
        );
        assert_eq!(unread[0].content, "Hello");
        session.stop();
    }

    #[tokio::test]
    async fn rejected_commit_releases_lease_and_settles_the_persisted_message() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        session
            .work_coordinator
            .set_runtime_constraint("lead-1", RuntimeConstraint::Ready);
        let lease = session
            .work_coordinator
            .acquire_enqueue(EnqueueRequest {
                slot_id: "lead-1".into(),
                role: TeamRunTargetRole::Lead,
                source: WorkSource::UserMessage,
                binding: CausalBinding::UserVisible,
            })
            .unwrap();
        let message = session
            .mailbox
            .write(
                "t1",
                "lead-1",
                "user",
                MailboxMessageType::Message,
                "persisted before removal",
                None,
            )
            .await
            .unwrap();
        session.work_coordinator.remove_slot("lead-1");

        let error = session
            .commit_persisted_enqueue(&lease, message.id.clone())
            .await
            .expect_err("removed slot must reject the commit");

        assert!(matches!(error, TeamError::InvalidRequest(_)));
        assert!(session.team_run_manager.current_active_run_id().is_none());
        assert!(session.mailbox.peek_unread("t1", "lead-1").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn prepare_next_batch_requeues_claim_when_task_snapshot_fails() {
        let (session, repo) = start_session_with(empty_task_manager()).await;
        let session = Arc::new(session);
        session.send_message("retry after task read", None).await.unwrap();
        repo.state.lock().unwrap().fail_task_lists = true;
        register_test_event_loop(&session, "lead-1");

        let error = match session.prepare_next_batch("lead-1").await {
            Err(error) => error,
            Ok(_) => panic!("task snapshot failure must be returned"),
        };

        assert!(matches!(error, TeamError::Database(_)));
        let slot = session.work_coordinator.slot_snapshot("lead-1").unwrap();
        assert_eq!(slot.state, SlotPhase::Queued);
        assert!(slot.active_batch.is_none());
        assert_eq!(slot.queued_foreground_count, 1);
        session.stop();
    }

    #[tokio::test]
    async fn peek_agent_messages_is_read_only_and_preserves_normal_claim() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        let session = Arc::new(session);
        let first = session
            .mailbox
            .write("t1", "lead-1", "worker-1", MailboxMessageType::Message, "first", None)
            .await
            .unwrap();
        let self_message = session
            .mailbox
            .write("t1", "lead-1", "lead-1", MailboxMessageType::Message, "self", None)
            .await
            .unwrap();
        let second = session
            .mailbox
            .write_with_files(
                "t1",
                "lead-1",
                "worker-1",
                MailboxMessageType::Message,
                "second",
                None,
                Some(&["C:\\work\\note.txt".into()]),
            )
            .await
            .unwrap();

        let peeked = session.peek_agent_messages("lead-1").await.unwrap();
        assert_eq!(
            peeked
                .messages
                .iter()
                .map(|message| message.id.as_str())
                .collect::<Vec<_>>(),
            vec![first.id.as_str(), second.id.as_str()],
            "the inbox peek is FIFO and excludes messages sent by the caller to itself"
        );
        assert!(peeked.messages.iter().all(|message| !message.read));
        let still_unread = session.mailbox.peek_unread("t1", "lead-1").await.unwrap();
        assert_eq!(still_unread.len(), 3, "peeking must not mark any mailbox row read");
        assert!(still_unread.iter().any(|message| message.id == self_message.id));

        register_test_event_loop(&session, "lead-1");
        let PrepareBatchResult::Execute { batch, input } = session.prepare_next_batch("lead-1").await.unwrap() else {
            panic!("peeked messages must remain available to the normal claim path");
        };
        assert_eq!(batch.mailbox_message_ids, vec![first.id, second.id]);
        assert_eq!(
            input
                .unread
                .iter()
                .map(|message| message.content.as_str())
                .collect::<Vec<_>>(),
            vec!["first", "second"]
        );
        session.stop();
    }

    /// Claims a batch for `slot_id` so the slot has an active turn, and returns it.
    async fn claim_active_batch(session: &Arc<TeamSession>, slot_id: &str) -> WorkBatch {
        register_test_event_loop(session, slot_id);
        let PrepareBatchResult::Execute { batch, .. } = session.prepare_next_batch(slot_id).await.unwrap() else {
            panic!("a queued mailbox message must be claimable");
        };
        *batch
    }

    async fn unread_ids(session: &Arc<TeamSession>, slot_id: &str) -> Vec<String> {
        session
            .mailbox
            .peek_unread("t1", slot_id)
            .await
            .unwrap()
            .into_iter()
            .map(|message| message.id)
            .collect()
    }

    /// P4: the whole `team_read_messages` acknowledgement contract across layers —
    /// peek reads without consuming, observe binds to the live turn, and only a
    /// successful turn marks the observed rows read in the repository.
    #[tokio::test]
    async fn observed_messages_are_marked_read_when_the_turn_succeeds() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        let session = Arc::new(session);
        let claimed = session
            .mailbox
            .write("t1", "lead-1", "worker-1", MailboxMessageType::Message, "claimed", None)
            .await
            .unwrap();

        let batch = claim_active_batch(&session, "lead-1").await;
        assert_eq!(batch.mailbox_message_ids, vec![claimed.id.clone()]);

        // A teammate message lands mid-turn: exactly the case peeking exists for.
        let queued = session
            .mailbox
            .write("t1", "lead-1", "worker-1", MailboxMessageType::Message, "queued", None)
            .await
            .unwrap();

        let peek = session.peek_agent_messages("lead-1").await.unwrap();
        assert_eq!(
            peek.messages.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
            vec![claimed.id.as_str(), queued.id.as_str()],
            "the peek is FIFO across the claimed and the mid-turn message"
        );
        assert_eq!(
            peek.batch_id.as_deref(),
            Some(batch.batch_id.as_str()),
            "the peek reports the turn its rows belong to"
        );
        assert_eq!(
            unread_ids(&session, "lead-1").await,
            vec![claimed.id.clone(), queued.id.clone()],
            "peeking alone consumes nothing"
        );

        let observed = session
            .observe_agent_messages("lead-1", &batch.batch_id, &[claimed.id.clone(), queued.id.clone()])
            .await
            .unwrap();
        assert_eq!(observed.batch_id.as_deref(), Some(batch.batch_id.as_str()));
        assert_eq!(observed.observed_count, 1, "the claimed row was already owned");
        assert_eq!(
            unread_ids(&session, "lead-1").await,
            vec![claimed.id.clone(), queued.id.clone()],
            "observing is coordinator-local; nothing is read until the turn ends"
        );

        // Terminal step the event loop performs on a successful turn.
        let completion = session.work_coordinator().complete_batch_with_ack(&batch);
        assert_eq!(completion.commit_result, CommitResult::Committed);
        assert_eq!(
            completion.ack_message_ids,
            vec![claimed.id.clone(), queued.id.clone()],
            "the observed row is acknowledged alongside the claimed one"
        );
        session
            .mailbox
            .mark_read_batch("t1", &completion.ack_message_ids)
            .await
            .unwrap();

        assert!(
            unread_ids(&session, "lead-1").await.is_empty(),
            "both rows are read in the repository after a successful turn"
        );
        assert!(
            matches!(
                session.work_coordinator().next("lead-1"),
                crate::work_coordinator::ReconcileDecision::Quiescent
            ),
            "the observed message must not wake the lead a second time"
        );
        session.stop();
    }

    /// P4: the failure half of the same contract — a turn that does not succeed
    /// leaves every observed row unread so the normal delivery path retries it.
    #[tokio::test]
    async fn observed_messages_stay_unread_when_the_turn_fails() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        let session = Arc::new(session);
        let claimed = session
            .mailbox
            .write("t1", "lead-1", "worker-1", MailboxMessageType::Message, "claimed", None)
            .await
            .unwrap();
        let batch = claim_active_batch(&session, "lead-1").await;
        let queued = session
            .mailbox
            .write("t1", "lead-1", "worker-1", MailboxMessageType::Message, "queued", None)
            .await
            .unwrap();

        session.peek_agent_messages("lead-1").await.unwrap();
        session
            .observe_agent_messages("lead-1", &batch.batch_id, std::slice::from_ref(&queued.id))
            .await
            .unwrap();

        let failure = session.work_coordinator().fail_batch(&batch, "turn_failed");
        assert_eq!(failure.commit_result, CommitResult::Committed);
        assert!(
            failure.exhausted_message_ids.is_empty(),
            "a single failure is below the retry limit"
        );
        assert_eq!(
            unread_ids(&session, "lead-1").await,
            vec![claimed.id.clone(), queued.id.clone()],
            "a failed turn acknowledges nothing"
        );

        let PrepareBatchResult::Execute { batch: retry, .. } = session.prepare_next_batch("lead-1").await.unwrap()
        else {
            panic!("both rows must remain claimable after the failed turn");
        };
        assert_eq!(retry.mailbox_message_ids, vec![claimed.id, queued.id]);
        session.stop();
    }

    /// P3 across layers: an observation carrying a replaced turn's batch id must
    /// not be re-attributed to whichever batch owns the slot now.
    #[tokio::test]
    async fn observations_from_a_replaced_turn_do_not_acknowledge_the_next_turn() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        let session = Arc::new(session);
        let claimed = session
            .mailbox
            .write("t1", "lead-1", "worker-1", MailboxMessageType::Message, "claimed", None)
            .await
            .unwrap();
        let first = claim_active_batch(&session, "lead-1").await;
        let queued = session
            .mailbox
            .write("t1", "lead-1", "worker-1", MailboxMessageType::Message, "queued", None)
            .await
            .unwrap();

        let peek = session.peek_agent_messages("lead-1").await.unwrap();
        assert_eq!(peek.batch_id.as_deref(), Some(first.batch_id.as_str()));

        // The turn the agent was reading in is cancelled; the next batch takes over.
        assert_eq!(
            session.work_coordinator().cancel_batch(&first, "turn_cancelled"),
            CommitResult::Committed
        );
        let PrepareBatchResult::Execute { batch: second, .. } = session.prepare_next_batch("lead-1").await.unwrap()
        else {
            panic!("the next batch must claim the surviving rows");
        };
        assert_ne!(first.batch_id, second.batch_id);

        let observed = session
            .observe_agent_messages("lead-1", &first.batch_id, std::slice::from_ref(&queued.id))
            .await
            .unwrap();
        assert_eq!(observed.batch_id, None, "the stale observation is rejected");
        assert_eq!(observed.observed_count, 0);

        let completion = session.work_coordinator().complete_batch_with_ack(&second);
        assert!(
            !completion.ack_message_ids.contains(&queued.id) || second.mailbox_message_ids.contains(&queued.id),
            "the replacement turn only acknowledges rows it actually claimed"
        );
        assert_eq!(
            completion.ack_message_ids, second.mailbox_message_ids,
            "no stale observation leaked into the acknowledgement set"
        );
        drop(claimed);
        session.stop();
    }

    #[tokio::test]
    async fn prepare_next_batch_rereads_messages_committed_after_initial_peek() {
        let (session, repo) = start_session_with(empty_task_manager()).await;
        let session = Arc::new(session);
        let first = session.send_message("first", None).await.unwrap();
        register_test_event_loop(&session, "lead-1");

        let (snapshot_tx, snapshot_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        repo.arm_peek_barrier(snapshot_tx, release_rx);

        let preparing_session = session.clone();
        let prepare = tokio::spawn(async move { preparing_session.prepare_next_batch("lead-1").await });
        snapshot_rx.await.expect("initial unread snapshot must be captured");

        let late_lease = session
            .work_coordinator
            .acquire_enqueue(EnqueueRequest {
                slot_id: "lead-1".into(),
                role: TeamRunTargetRole::Lead,
                source: WorkSource::UserIntervention,
                binding: CausalBinding::UserVisible,
            })
            .unwrap();
        let late = session
            .mailbox
            .write("t1", "lead-1", "user", MailboxMessageType::Message, "late", None)
            .await
            .unwrap();
        session
            .commit_persisted_enqueue(&late_lease, late.id.clone())
            .await
            .unwrap();
        release_tx.send(()).unwrap();

        let PrepareBatchResult::Execute { batch, input } = prepare.await.unwrap().unwrap() else {
            panic!("both committed messages must be prepared together");
        };
        assert_eq!(
            batch.mailbox_message_ids,
            vec![first.message_id, late.id],
            "the claim includes the message committed after the initial peek"
        );
        assert_eq!(
            input
                .unread
                .iter()
                .map(|message| message.content.as_str())
                .collect::<Vec<_>>(),
            vec!["first", "late"],
            "the post-claim reread must include every claimed message in the prompt input"
        );
        assert!(input.first_message.contains("first"));
        assert!(input.first_message.contains("late"));
        session.stop();
    }

    #[tokio::test]
    async fn prepare_next_batch_requeues_when_a_claimed_mailbox_row_is_missing() {
        let (session, repo) = start_session_with(empty_task_manager()).await;
        let session = Arc::new(session);
        let first = session.send_message("first", None).await.unwrap();
        register_test_event_loop(&session, "lead-1");

        let (snapshot_tx, snapshot_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        repo.arm_peek_barrier(snapshot_tx, release_rx);

        let preparing_session = session.clone();
        let prepare = tokio::spawn(async move { preparing_session.prepare_next_batch("lead-1").await });
        snapshot_rx.await.expect("initial unread snapshot must be captured");
        repo.state
            .lock()
            .unwrap()
            .messages
            .iter_mut()
            .find(|message| message.id == first.message_id)
            .expect("persisted mailbox row")
            .read = true;
        release_tx.send(()).unwrap();

        let error = match prepare.await.unwrap() {
            Err(error) => error,
            Ok(_) => panic!("an incomplete claimed batch must not be executed"),
        };
        assert!(matches!(error, TeamError::InvalidRequest(_)));
        let slot = session.work_coordinator.slot_snapshot("lead-1").unwrap();
        assert_eq!(slot.state, SlotPhase::Queued);
        assert!(slot.active_batch.is_none());
        assert_eq!(slot.queued_foreground_count, 1);
        session.stop();
    }

    /// BUG-046 (P5-159): a turn port for the enqueue-time steer path.
    ///
    /// The REAL adapter returns `NoActiveTurn` when the conversation has no
    /// running turn; the fake mirrors that:
    /// - `on_started.is_some()` = the event loop's execution-time attempt →
    ///   always `NoActiveTurn` here (the batch itself has not opened a turn yet);
    /// - `on_started.is_none()` = the enqueue-time attempt → pops `steer_script`
    ///   (default `NoActiveTurn`) after an optional gate.
    ///
    /// The first `run_agent_turn` blocks until released so a batch can stay live
    /// while the next message is enqueued.
    struct SteerTestPort {
        run_calls: std::sync::atomic::AtomicUsize,
        steer_calls: std::sync::atomic::AtomicUsize,
        enqueue_steer_calls: std::sync::atomic::AtomicUsize,
        steer_script: Mutex<std::collections::VecDeque<crate::ports::SteerTurnOutcome>>,
        steer_gate: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
        run_started_tx: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        run_release_rx: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    }

    impl SteerTestPort {
        fn new(steer_script: Vec<crate::ports::SteerTurnOutcome>) -> Self {
            Self {
                run_calls: std::sync::atomic::AtomicUsize::new(0),
                steer_calls: std::sync::atomic::AtomicUsize::new(0),
                enqueue_steer_calls: std::sync::atomic::AtomicUsize::new(0),
                steer_script: Mutex::new(steer_script.into()),
                steer_gate: Mutex::new(None),
                run_started_tx: Mutex::new(None),
                run_release_rx: Mutex::new(None),
            }
        }
    }

    fn steered_outcome() -> crate::ports::SteerTurnOutcome {
        crate::ports::SteerTurnOutcome::Steered {
            active_turn_id: "turn-active".into(),
            ack: crate::ports::SteerAck::Queued,
        }
    }

    #[async_trait::async_trait]
    impl crate::ports::AgentTurnExecutionPort for SteerTestPort {
        async fn run_agent_turn(
            &self,
            request: crate::ports::AgentTurnRequest,
        ) -> Result<crate::ports::AgentTurnOutcome, crate::ports::AgentTurnExecutionError> {
            let call = self.run_calls.fetch_add(1, Ordering::SeqCst) + 1;
            if call == 1 {
                if let Some(tx) = self.run_started_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                let release = self.run_release_rx.lock().unwrap().take();
                if let Some(rx) = release {
                    let _ = rx.await;
                }
            }
            Ok(crate::ports::AgentTurnOutcome {
                conversation_id: request.conversation_id,
                turn_id: format!("turn-run-{call}"),
                status: crate::ports::AgentTurnStatus::Completed,
                runtime: None,
                saw_tool_or_side_effect: false,
            })
        }

        async fn try_steer_turn(
            &self,
            request: &crate::ports::AgentTurnRequest,
        ) -> Result<crate::ports::SteerTurnOutcome, crate::ports::AgentTurnExecutionError> {
            self.steer_calls.fetch_add(1, Ordering::SeqCst);
            if request.on_started.is_some() {
                // Execution-time fallback: no running turn to join in this test.
                return Ok(crate::ports::SteerTurnOutcome::NoActiveTurn);
            }
            self.enqueue_steer_calls.fetch_add(1, Ordering::SeqCst);
            let gate = self.steer_gate.lock().unwrap().take();
            if let Some(rx) = gate {
                let _ = rx.await;
            }
            Ok(self
                .steer_script
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(crate::ports::SteerTurnOutcome::NoActiveTurn))
        }
    }

    async fn start_session_with_steer_port(
        port: Arc<dyn crate::ports::AgentTurnExecutionPort>,
        broadcaster: Arc<RecordingBroadcaster>,
    ) -> (Arc<TeamSession>, Arc<MockTeamRepo>) {
        let repo = Arc::new(MockTeamRepo::new());
        let repo_dyn: Arc<dyn ITeamRepository> = repo.clone();
        let broadcaster_dyn: Arc<dyn EventBroadcaster> = broadcaster;
        let session = TeamSession::start(
            make_team(),
            repo_dyn,
            broadcaster_dyn,
            backend_path(),
            empty_task_manager(),
            port,
            noop_cancellation_port(),
            noop_projection_store(),
            "user-test".into(),
            Weak::<TeamSessionService>::new(),
        )
        .await
        .unwrap();
        (Arc::new(session), repo)
    }

    async fn wait_until(mut check: impl FnMut() -> bool) {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        while tokio::time::Instant::now() < deadline {
            if check() {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("condition not met before the deadline");
    }

    fn message_read(repo: &MockTeamRepo, message_id: &str) -> bool {
        repo.state
            .lock()
            .unwrap()
            .messages
            .iter()
            .any(|m| m.id == message_id && m.read)
    }

    fn slot_idle(session: &Arc<TeamSession>) -> bool {
        session
            .work_coordinator
            .slot_snapshot("worker-1")
            .is_some_and(|slot| slot.state == SlotPhase::Idle)
    }

    /// BUG-046 (P5-159): a message arriving while the target's batch is RUNNING
    /// must be folded into that turn at enqueue time — not parked until the
    /// batch ends (the P5-158 root cause).
    #[tokio::test]
    async fn enqueue_time_steer_folds_into_the_active_batch_turn() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let port = Arc::new(SteerTestPort::new(vec![steered_outcome()]));
        *port.run_started_tx.lock().unwrap() = Some(started_tx);
        *port.run_release_rx.lock().unwrap() = Some(release_rx);
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let (session, repo) = start_session_with_steer_port(port.clone(), broadcaster.clone()).await;
        register_test_event_loop(&session, "worker-1");

        session.send_message_to_agent("worker-1", "first", None).await.unwrap();
        started_rx.await.expect("first turn should start");

        let second = session.send_message_to_agent("worker-1", "second", None).await.unwrap();
        assert_eq!(
            second.enqueue_status,
            TeamMessageEnqueueStatus::Steered,
            "a busy teammate message must be steered at enqueue time"
        );
        assert_eq!(port.enqueue_steer_calls.load(Ordering::SeqCst), 1);
        assert!(
            message_read(&repo, &second.message_id),
            "the steered message must be acked (mailbox read)"
        );
        let names = broadcaster.names();
        assert!(
            names.contains(&"team.childTurnSteered".to_owned()),
            "expected childTurnSteered, got {names:?}"
        );
        assert!(
            !names.contains(&"team.childTurnCompleted".to_owned()),
            "the first batch is still running, got {names:?}"
        );
        let slot = session.work_coordinator.slot_snapshot("worker-1").unwrap();
        assert_eq!(
            slot.queued_foreground_count + slot.queued_background_count,
            0,
            "the steered intent must leave the queue"
        );

        release_tx.send(()).unwrap();
        wait_until(|| slot_idle(&session)).await;
        assert_eq!(
            port.run_calls.load(Ordering::SeqCst),
            1,
            "the steered message must never open a second turn"
        );
        session.stop();
    }

    /// BUG-046: the agent→agent (MCP) enqueue path reports the steer too.
    #[tokio::test]
    async fn mcp_enqueue_time_steer_reports_steered_and_active_turn() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let port = Arc::new(SteerTestPort::new(vec![steered_outcome()]));
        *port.run_started_tx.lock().unwrap() = Some(started_tx);
        *port.run_release_rx.lock().unwrap() = Some(release_rx);
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let (session, _repo) = start_session_with_steer_port(port.clone(), broadcaster).await;
        register_test_event_loop(&session, "worker-1");

        session.send_message_to_agent("worker-1", "first", None).await.unwrap();
        started_rx.await.expect("first turn should start");

        let second = session
            .send_agent_message_from_agent("lead-1", "worker-1", "second", None, None)
            .await
            .unwrap();
        assert!(second.steered, "the MCP delivery result must flag the steer");
        assert_eq!(second.active_turn_id.as_deref(), Some("turn-active"));
        release_tx.send(()).unwrap();
        session.stop();
    }

    /// BUG-046: a skipped steer (no active turn) returns the intent to the queue
    /// and the batch path delivers it normally.
    #[tokio::test]
    async fn skipped_steer_requeues_and_the_batch_runs() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let port = Arc::new(SteerTestPort::new(vec![]));
        *port.run_started_tx.lock().unwrap() = Some(started_tx);
        *port.run_release_rx.lock().unwrap() = Some(release_rx);
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let (session, repo) = start_session_with_steer_port(port.clone(), broadcaster).await;
        register_test_event_loop(&session, "worker-1");

        session.send_message_to_agent("worker-1", "first", None).await.unwrap();
        started_rx.await.expect("first turn should start");

        let second = session.send_message_to_agent("worker-1", "second", None).await.unwrap();
        assert_eq!(
            second.enqueue_status,
            TeamMessageEnqueueStatus::Queued,
            "a skipped steer keeps the normal queued delivery"
        );
        assert!(!message_read(&repo, &second.message_id));

        release_tx.send(()).unwrap();
        wait_until(|| message_read(&repo, &second.message_id)).await;
        assert_eq!(
            port.run_calls.load(Ordering::SeqCst),
            2,
            "the requeued message must run as its own turn"
        );
        session.stop();
    }

    fn unconfirmed_outcome() -> crate::ports::SteerTurnOutcome {
        crate::ports::SteerTurnOutcome::Unconfirmed
    }

    /// BUG-046 (P5-160 addendum): an UNCONFIRMED steer must return the intent to
    /// the queue — never be treated as delivered — and the batch path then
    /// processes it exactly once.
    #[tokio::test]
    async fn unconfirmed_steer_requeues_and_the_batch_runs() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let port = Arc::new(SteerTestPort::new(vec![unconfirmed_outcome()]));
        *port.run_started_tx.lock().unwrap() = Some(started_tx);
        *port.run_release_rx.lock().unwrap() = Some(release_rx);
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let (session, repo) = start_session_with_steer_port(port.clone(), broadcaster).await;
        register_test_event_loop(&session, "worker-1");

        session.send_message_to_agent("worker-1", "first", None).await.unwrap();
        started_rx.await.expect("first turn should start");

        let second = session.send_message_to_agent("worker-1", "second", None).await.unwrap();
        assert_eq!(
            second.enqueue_status,
            TeamMessageEnqueueStatus::Queued,
            "an unconfirmed steer must fall back to the queue"
        );
        assert!(!message_read(&repo, &second.message_id));
        let slot = session.work_coordinator.slot_snapshot("worker-1").unwrap();
        assert_eq!(
            slot.queued_foreground_count + slot.queued_background_count,
            1,
            "the intent must be back in the queue"
        );

        release_tx.send(()).unwrap();
        wait_until(|| message_read(&repo, &second.message_id)).await;
        assert_eq!(
            port.run_calls.load(Ordering::SeqCst),
            2,
            "the requeued message must run exactly once"
        );
        session.stop();
    }

    /// BUG-046 (P5-160 addendum): dropping the delivery future mid-handshake
    /// must not orphan the intent in `Steering` — it returns to the queue and is
    /// still delivered exactly once.
    #[tokio::test]
    async fn cancelled_steer_requeues_the_intent_and_delivers_once() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let (gate_tx, gate_rx) = tokio::sync::oneshot::channel();
        let port = Arc::new(SteerTestPort::new(vec![steered_outcome()]));
        *port.run_started_tx.lock().unwrap() = Some(started_tx);
        *port.run_release_rx.lock().unwrap() = Some(release_rx);
        *port.steer_gate.lock().unwrap() = Some(gate_rx);
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let (session, repo) = start_session_with_steer_port(port.clone(), broadcaster).await;
        register_test_event_loop(&session, "worker-1");

        session.send_message_to_agent("worker-1", "first", None).await.unwrap();
        started_rx.await.expect("first turn should start");

        let steer_session = session.clone();
        let steer_task =
            tokio::spawn(async move { steer_session.send_message_to_agent("worker-1", "second", None).await });
        wait_until(|| port.enqueue_steer_calls.load(Ordering::SeqCst) == 1).await;
        steer_task.abort();
        let _ = steer_task.await;
        drop(gate_tx);

        // The guard must put the intent back into the queue.
        wait_until(|| {
            session
                .work_coordinator
                .slot_snapshot("worker-1")
                .is_some_and(|slot| slot.queued_foreground_count + slot.queued_background_count == 1)
        })
        .await;
        let second_id = repo
            .state
            .lock()
            .unwrap()
            .messages
            .iter()
            .find(|m| !m.read && m.content.contains("second"))
            .map(|m| m.id.clone())
            .expect("the aborted steer's mailbox row must stay unread");

        release_tx.send(()).unwrap();
        wait_until(|| message_read(&repo, &second_id)).await;
        assert_eq!(
            port.run_calls.load(Ordering::SeqCst),
            2,
            "the requeued message must run exactly once"
        );
        session.stop();
    }

    /// BUG-046 (P5-160 addendum): a batch of mixed outcomes — some steered, one
    /// queued — must process every message exactly once, preserving the queue.
    #[tokio::test]
    async fn mixed_steer_and_queue_messages_are_each_processed_once() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let port = Arc::new(SteerTestPort::new(vec![
            steered_outcome(),
            crate::ports::SteerTurnOutcome::NoActiveTurn,
            steered_outcome(),
        ]));
        *port.run_started_tx.lock().unwrap() = Some(started_tx);
        *port.run_release_rx.lock().unwrap() = Some(release_rx);
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let (session, repo) = start_session_with_steer_port(port.clone(), broadcaster).await;
        register_test_event_loop(&session, "worker-1");

        session.send_message_to_agent("worker-1", "first", None).await.unwrap();
        started_rx.await.expect("first turn should start");

        let a = session
            .send_message_to_agent("worker-1", "A-steer", None)
            .await
            .unwrap();
        assert_eq!(a.enqueue_status, TeamMessageEnqueueStatus::Steered);
        let b = session
            .send_agent_message_from_agent("lead-1", "worker-1", "B-queue", None, None)
            .await
            .unwrap();
        assert!(!b.steered, "the middle message must fall back to the queue");
        let c = session
            .send_message_to_agent("worker-1", "C-steer", None)
            .await
            .unwrap();
        assert_eq!(c.enqueue_status, TeamMessageEnqueueStatus::Steered);

        assert!(message_read(&repo, &a.message_id));
        assert!(!message_read(&repo, &b.mailbox_message_id.clone().unwrap()));
        assert!(message_read(&repo, &c.message_id));
        let slot = session.work_coordinator.slot_snapshot("worker-1").unwrap();
        assert_eq!(
            slot.queued_foreground_count + slot.queued_background_count,
            1,
            "only B stays queued"
        );
        assert_eq!(port.enqueue_steer_calls.load(Ordering::SeqCst), 3);

        release_tx.send(()).unwrap();
        wait_until(|| message_read(&repo, &b.mailbox_message_id.clone().unwrap())).await;
        assert_eq!(
            port.run_calls.load(Ordering::SeqCst),
            2,
            "only the queued message opens a second turn (steered ones never do)"
        );
        session.stop();
    }

    /// BUG-046: an idle target never attempts an ENQUEUE-time steer (the
    /// event-loop fallback may still ask; that is the execution-time path).
    #[tokio::test]
    async fn idle_target_does_not_attempt_an_enqueue_steer() {
        let port = Arc::new(SteerTestPort::new(vec![]));
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let (session, _repo) = start_session_with_steer_port(port.clone(), broadcaster).await;
        register_test_event_loop(&session, "worker-1");

        let ack = session.send_message_to_agent("worker-1", "hello", None).await.unwrap();
        assert_eq!(ack.enqueue_status, TeamMessageEnqueueStatus::Accepted);
        wait_until(|| slot_idle(&session)).await;
        assert_eq!(
            port.enqueue_steer_calls.load(Ordering::SeqCst),
            0,
            "no enqueue-time steer is attempted without an active batch"
        );
        assert_eq!(port.run_calls.load(Ordering::SeqCst), 1);
        session.stop();
    }

    /// BUG-046 v1: the Lead's own conversation keeps the queued delivery.
    #[tokio::test]
    async fn lead_conversation_is_not_steered() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let port = Arc::new(SteerTestPort::new(vec![]));
        *port.run_started_tx.lock().unwrap() = Some(started_tx);
        *port.run_release_rx.lock().unwrap() = Some(release_rx);
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let (session, _repo) = start_session_with_steer_port(port.clone(), broadcaster).await;
        register_test_event_loop(&session, "lead-1");

        session.send_message_to_agent("lead-1", "first", None).await.unwrap();
        started_rx.await.expect("lead turn should start");
        let second = session.send_message_to_agent("lead-1", "second", None).await.unwrap();
        assert_eq!(second.enqueue_status, TeamMessageEnqueueStatus::Queued);
        assert_eq!(
            port.enqueue_steer_calls.load(Ordering::SeqCst),
            0,
            "the Lead conversation must not steer"
        );
        release_tx.send(()).unwrap();
        session.stop();
    }

    /// BUG-046 race: the active batch ends WHILE the steer handshake is waiting.
    /// The intent is `Steering` (out of the queue), so no batch can claim it and
    /// the eventual steer success must not double-deliver.
    #[tokio::test]
    async fn steer_race_with_batch_end_does_not_double_deliver() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let (gate_tx, gate_rx) = tokio::sync::oneshot::channel();
        let port = Arc::new(SteerTestPort::new(vec![steered_outcome()]));
        *port.run_started_tx.lock().unwrap() = Some(started_tx);
        *port.run_release_rx.lock().unwrap() = Some(release_rx);
        *port.steer_gate.lock().unwrap() = Some(gate_rx);
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let (session, repo) = start_session_with_steer_port(port.clone(), broadcaster).await;
        register_test_event_loop(&session, "worker-1");

        session.send_message_to_agent("worker-1", "first", None).await.unwrap();
        started_rx.await.expect("first turn should start");

        let steer_session = session.clone();
        let steer_task =
            tokio::spawn(async move { steer_session.send_message_to_agent("worker-1", "second", None).await });
        wait_until(|| port.enqueue_steer_calls.load(Ordering::SeqCst) == 1).await;
        // The steer is waiting; end the active batch now.
        release_tx.send(()).unwrap();
        wait_until(|| slot_idle(&session)).await;
        // Let the steer finish: the intent is still Steering, so it completes
        // without a batch and never double-delivers.
        gate_tx.send(()).unwrap();
        let second = steer_task.await.unwrap().unwrap();
        assert_eq!(second.enqueue_status, TeamMessageEnqueueStatus::Steered);
        assert!(message_read(&repo, &second.message_id));
        assert_eq!(
            port.run_calls.load(Ordering::SeqCst),
            1,
            "the race must not open a second turn"
        );
        session.stop();
    }

    /// BUG-046: the steer decision is visible at info — skipped with its reason.
    #[tokio::test]
    async fn steer_skip_logs_reason_at_info() {
        install_steer_log_capture();
        STEER_LOG_BUF.with(|cell| cell.borrow_mut().clear());

        let port = Arc::new(SteerTestPort::new(vec![]));
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let (session, _repo) = start_session_with_steer_port(port.clone(), broadcaster).await;
        register_test_event_loop(&session, "worker-1");

        session.send_message_to_agent("worker-1", "idle", None).await.unwrap();
        wait_until(|| slot_idle(&session)).await;

        let logs = STEER_LOG_BUF.with(|cell| String::from_utf8_lossy(&cell.borrow()).into_owned());
        assert!(logs.contains("team steer skipped"), "logs: {logs}");
        assert!(logs.contains(r#"reason="no_active_batch""#), "logs: {logs}");
        session.stop();
    }

    /// BUG-046: attempted + committed are info-level, including the ack kind.
    #[tokio::test]
    async fn steer_attempt_and_commit_log_at_info() {
        install_steer_log_capture();
        STEER_LOG_BUF.with(|cell| cell.borrow_mut().clear());

        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let port = Arc::new(SteerTestPort::new(vec![steered_outcome()]));
        *port.run_started_tx.lock().unwrap() = Some(started_tx);
        *port.run_release_rx.lock().unwrap() = Some(release_rx);
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let (session, _repo) = start_session_with_steer_port(port.clone(), broadcaster).await;
        register_test_event_loop(&session, "worker-1");

        session.send_message_to_agent("worker-1", "first", None).await.unwrap();
        started_rx.await.expect("first turn should start");
        session.send_message_to_agent("worker-1", "second", None).await.unwrap();

        let logs = STEER_LOG_BUF.with(|cell| String::from_utf8_lossy(&cell.borrow()).into_owned());
        assert!(logs.contains("team steer attempted"), "logs: {logs}");
        assert!(logs.contains("team steer committed"), "logs: {logs}");
        assert!(logs.contains("ack=Queued"), "logs: {logs}");
        release_tx.send(()).unwrap();
        session.stop();
    }

    thread_local! {
        static STEER_LOG_BUF: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
    }

    struct SteerThreadLocalWriter;
    impl std::io::Write for SteerThreadLocalWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            STEER_LOG_BUF.with(|cell| cell.borrow_mut().extend_from_slice(buf));
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for SteerThreadLocalWriter {
        type Writer = SteerThreadLocalWriter;
        fn make_writer(&'a self) -> Self::Writer {
            SteerThreadLocalWriter
        }
    }

    fn install_steer_log_capture() {
        static INIT: std::sync::OnceLock<()> = std::sync::OnceLock::new();
        INIT.get_or_init(|| {
            let subscriber = tracing_subscriber::fmt()
                .with_writer(SteerThreadLocalWriter)
                .with_ansi(false)
                .with_max_level(tracing::Level::INFO)
                .finish();
            let _ = tracing::subscriber::set_global_default(subscriber);
        });
    }

    /// BUG-046: a steer-capable batch must be folded into the running turn —
    /// mailbox acked, `childTurnSteered` emitted, no `childTurnCompleted`, and
    /// the slot returns Idle without ever opening a turn.
    #[tokio::test]
    async fn steered_batch_is_acked_and_emits_steered_child_turn() {
        struct SteeringTurnPort;
        #[async_trait::async_trait]
        impl crate::ports::AgentTurnExecutionPort for SteeringTurnPort {
            async fn run_agent_turn(
                &self,
                _request: crate::ports::AgentTurnRequest,
            ) -> Result<crate::ports::AgentTurnOutcome, crate::ports::AgentTurnExecutionError> {
                panic!("a steered batch must not open a turn");
            }
            async fn try_steer_turn(
                &self,
                _request: &crate::ports::AgentTurnRequest,
            ) -> Result<crate::ports::SteerTurnOutcome, crate::ports::AgentTurnExecutionError> {
                Ok(crate::ports::SteerTurnOutcome::Steered {
                    active_turn_id: "turn-active".into(),
                    ack: crate::ports::SteerAck::Queued,
                })
            }
        }

        let repo = Arc::new(MockTeamRepo::new());
        let repo_dyn: Arc<dyn ITeamRepository> = repo.clone();
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let broadcaster_dyn: Arc<dyn EventBroadcaster> = broadcaster.clone();
        let session = TeamSession::start(
            make_team(),
            repo_dyn,
            broadcaster_dyn,
            backend_path(),
            empty_task_manager(),
            Arc::new(SteeringTurnPort),
            noop_cancellation_port(),
            noop_projection_store(),
            "user-test".into(),
            Weak::<TeamSessionService>::new(),
        )
        .await
        .unwrap();
        let session = Arc::new(session);
        register_test_event_loop(&session, "worker-1");

        let ack = session
            .send_message_to_agent("worker-1", "steer me", None)
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        let mut read = false;
        while tokio::time::Instant::now() < deadline {
            read = repo
                .state
                .lock()
                .unwrap()
                .messages
                .iter()
                .any(|m| m.id == ack.message_id && m.read);
            if read {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(read, "the steered batch must mark its mailbox message read");

        let names = broadcaster.names();
        assert!(
            names.contains(&"team.childTurnSteered".to_owned()),
            "expected childTurnSteered, got {names:?}"
        );
        assert!(
            !names.contains(&"team.childTurnCompleted".to_owned()),
            "a steered batch must not report a completed turn, got {names:?}"
        );
        let slot = session.work_coordinator.slot_snapshot("worker-1").unwrap();
        assert_eq!(slot.state, SlotPhase::Idle);
        assert!(slot.active_batch.is_none());
        session.stop();
    }

    #[tokio::test]
    async fn shutdown_turn_is_reported_running_inside_a_system_run() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let repo: Arc<dyn ITeamRepository> = Arc::new(MockTeamRepo::new());
        let broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        let session = TeamSession::start(
            make_team(),
            repo,
            broadcaster,
            backend_path(),
            empty_task_manager(),
            Arc::new(BlockingRunningTurnPort::new(started_tx, release_rx)),
            noop_cancellation_port(),
            noop_projection_store(),
            "user-test".into(),
            Weak::<TeamSessionService>::new(),
        )
        .await
        .unwrap();
        let session = Arc::new(session);
        register_test_event_loop(&session, "worker-1");

        session
            .shutdown_agent("lead-1", "worker-1", Some("background control".into()))
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), started_rx)
            .await
            .expect("background turn should start")
            .expect("start signal should be sent");

        let slot = session.work_coordinator.slot_snapshot("worker-1").unwrap();
        assert_eq!(slot.state, SlotPhase::Running);
        assert_eq!(slot.active_turn_id.as_deref(), Some("turn-background"));
        // The shutdown wake now converges into a SystemLifecycle run at the
        // enqueue choke-point, so the reported-running turn lives inside a run
        // rather than being run-less.
        assert!(session.team_run_manager.current_active_run_id().is_some());
        let payload = session
            .team_run_manager
            .current_payload(&session.work_coordinator.snapshot())
            .expect("shutdown wake must open a run payload");
        assert_eq!(payload.source, aionui_api_types::TeamRunSource::SystemLifecycle);

        release_tx.send(()).unwrap();
        session.stop();
    }

    #[tokio::test]
    async fn busy_lead_user_message_is_persisted_and_acknowledged_as_queued() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let repo = Arc::new(MockTeamRepo::new());
        let repo_dyn: Arc<dyn ITeamRepository> = repo.clone();
        let broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        let session = TeamSession::start(
            make_team(),
            repo_dyn,
            broadcaster,
            backend_path(),
            empty_task_manager(),
            Arc::new(BlockingRunningTurnPort::new(started_tx, release_rx)),
            noop_cancellation_port(),
            noop_projection_store(),
            "user-test".into(),
            Weak::<TeamSessionService>::new(),
        )
        .await
        .unwrap();
        let session = Arc::new(session);
        register_test_event_loop(&session, "lead-1");

        let first = session.send_message("first", None).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), started_rx)
            .await
            .expect("first turn should start")
            .expect("start signal should be sent");
        let queued = session.send_message("queued", None).await.unwrap();

        assert_eq!(queued.enqueue_status, TeamMessageEnqueueStatus::Queued);
        assert_eq!(queued.run.team_run_id, first.run.team_run_id);
        assert!(
            session
                .mailbox
                .peek_unread("t1", "lead-1")
                .await
                .unwrap()
                .iter()
                .any(|message| message.id == queued.message_id)
        );
        release_tx.send(()).unwrap();
        session.stop();
    }

    #[tokio::test]
    async fn interrupt_agent_marks_claimed_input_read_and_retains_older_queue() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let repo: Arc<dyn ITeamRepository> = Arc::new(MockTeamRepo::new());
        let broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        let session = Arc::new(
            TeamSession::start(
                make_team(),
                repo,
                broadcaster,
                backend_path(),
                empty_task_manager(),
                Arc::new(BlockingRunningTurnPort::new(started_tx, release_rx)),
                noop_cancellation_port(),
                noop_projection_store(),
                "user-test".into(),
                Weak::<TeamSessionService>::new(),
            )
            .await
            .unwrap(),
        );
        register_test_event_loop(&session, "worker-1");

        let first = session
            .send_message_to_agent("worker-1", "old claimed input", None)
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), started_rx)
            .await
            .expect("worker turn should start")
            .expect("start signal should be sent");
        session
            .send_message_to_agent("worker-1", "older queued input", None)
            .await
            .unwrap();

        let response = session
            .interrupt_agent_from_user(
                "worker-1",
                "replacement instruction",
                None,
                Some("requirements changed".into()),
                TeamQueuedPolicy::Retain,
            )
            .await
            .unwrap();
        assert_eq!(response.outcome, TeamInterruptOutcome::Interrupted);
        assert_eq!(response.interrupted_turn_id.as_deref(), Some("turn-background"));
        let unread = session.mailbox.peek_unread("t1", "worker-1").await.unwrap();
        assert!(!unread.iter().any(|message| message.id == first.message_id));
        assert!(unread.iter().any(|message| message.content == "older queued input"));
        assert!(
            unread
                .iter()
                .any(|message| message.content == "replacement instruction")
        );

        release_tx.send(()).unwrap();
        session.stop();
    }

    #[tokio::test]
    async fn interrupt_cancellation_failure_keeps_active_batch_and_durable_replacement() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let repo: Arc<dyn ITeamRepository> = Arc::new(MockTeamRepo::new());
        let broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        let session = Arc::new(
            TeamSession::start(
                make_team(),
                repo,
                broadcaster,
                backend_path(),
                empty_task_manager(),
                Arc::new(BlockingRunningTurnPort::new(started_tx, release_rx)),
                Arc::new(FailingCancellationPort),
                noop_projection_store(),
                "user-test".into(),
                Weak::<TeamSessionService>::new(),
            )
            .await
            .unwrap(),
        );
        register_test_event_loop(&session, "worker-1");
        session
            .send_message_to_agent("worker-1", "active input", None)
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), started_rx)
            .await
            .expect("worker turn should start")
            .expect("start signal should be sent");

        let error = session
            .interrupt_agent_from_user("worker-1", "durable replacement", None, None, TeamQueuedPolicy::Retain)
            .await
            .expect_err("cancellation failure must surface");
        assert!(error.to_string().contains("forced cancellation failure"));
        assert_eq!(
            session
                .work_coordinator
                .slot_snapshot("worker-1")
                .unwrap()
                .active_turn_id
                .as_deref(),
            Some("turn-background")
        );
        assert!(
            session
                .mailbox
                .peek_unread("t1", "worker-1")
                .await
                .unwrap()
                .iter()
                .any(|message| message.content == "durable replacement")
        );

        release_tx.send(()).unwrap();
        session.stop();
    }

    /// I2: `TeamQueuedPolicy::Discard` had no coverage above the coordinator, even
    /// though it irreversibly marks the superseded rows read.
    #[tokio::test]
    async fn interrupt_with_discard_policy_drops_queued_work_but_keeps_the_replacement() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let repo: Arc<dyn ITeamRepository> = Arc::new(MockTeamRepo::new());
        let broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        let session = Arc::new(
            TeamSession::start(
                make_team(),
                repo,
                broadcaster,
                backend_path(),
                empty_task_manager(),
                Arc::new(BlockingRunningTurnPort::new(started_tx, release_rx)),
                noop_cancellation_port(),
                noop_projection_store(),
                "user-test".into(),
                Weak::<TeamSessionService>::new(),
            )
            .await
            .unwrap(),
        );
        register_test_event_loop(&session, "worker-1");

        session
            .send_message_to_agent("worker-1", "claimed input", None)
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), started_rx)
            .await
            .expect("worker turn should start")
            .expect("start signal should be sent");
        session
            .send_message_to_agent("worker-1", "superseded input", None)
            .await
            .unwrap();

        let response = session
            .interrupt_agent_from_user(
                "worker-1",
                "replacement instruction",
                None,
                None,
                TeamQueuedPolicy::Discard,
            )
            .await
            .unwrap();
        assert_eq!(response.outcome, TeamInterruptOutcome::Interrupted);

        let unread = session.mailbox.peek_unread("t1", "worker-1").await.unwrap();
        let contents = unread.iter().map(|m| m.content.as_str()).collect::<Vec<_>>();
        assert_eq!(
            contents,
            vec!["replacement instruction"],
            "discard leaves only the replacement unread"
        );
        assert!(
            !contents.contains(&"superseded input"),
            "the superseded row must be marked read"
        );

        release_tx.send(()).unwrap();
        session.stop();
    }

    /// I3: discarding used to run before the cancellation attempt, so a failing
    /// cancel returned `Err` with the queued work already destroyed and nothing
    /// left to retry. The discard must not happen on that path.
    #[tokio::test]
    async fn interrupt_cancellation_failure_does_not_discard_queued_work() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let repo: Arc<dyn ITeamRepository> = Arc::new(MockTeamRepo::new());
        let broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        let session = Arc::new(
            TeamSession::start(
                make_team(),
                repo,
                broadcaster,
                backend_path(),
                empty_task_manager(),
                Arc::new(BlockingRunningTurnPort::new(started_tx, release_rx)),
                Arc::new(FailingCancellationPort),
                noop_projection_store(),
                "user-test".into(),
                Weak::<TeamSessionService>::new(),
            )
            .await
            .unwrap(),
        );
        register_test_event_loop(&session, "worker-1");

        session
            .send_message_to_agent("worker-1", "active input", None)
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), started_rx)
            .await
            .expect("worker turn should start")
            .expect("start signal should be sent");
        session
            .send_message_to_agent("worker-1", "queued input", None)
            .await
            .unwrap();

        let error = session
            .interrupt_agent_from_user("worker-1", "replacement", None, None, TeamQueuedPolicy::Discard)
            .await
            .expect_err("cancellation failure must surface");
        assert!(error.to_string().contains("forced cancellation failure"));

        let unread = session.mailbox.peek_unread("t1", "worker-1").await.unwrap();
        let contents = unread.iter().map(|m| m.content.as_str()).collect::<Vec<_>>();
        assert!(
            contents.contains(&"queued input"),
            "a failed interruption must not destroy queued work, got {contents:?}"
        );
        assert!(
            contents.contains(&"replacement"),
            "the replacement stays durable so the caller can retry, got {contents:?}"
        );

        release_tx.send(()).unwrap();
        session.stop();
    }

    /// I4: interrupting a batch that was claimed but never reached `mark_started`
    /// left its metadata in the coordinator forever — the interrupting caller skips
    /// the take (no turn_id) and the late-start callback never runs because the
    /// start itself fails.
    #[tokio::test]
    async fn interrupt_metadata_is_drained_when_the_interrupted_turn_never_starts() {
        let (claimed_tx, claimed_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let repo: Arc<dyn ITeamRepository> = Arc::new(MockTeamRepo::new());
        let broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        let session = Arc::new(
            TeamSession::start(
                make_team(),
                repo,
                broadcaster,
                backend_path(),
                empty_task_manager(),
                Arc::new(StartFailsWithoutStartedCallback {
                    claimed_tx: Mutex::new(Some(claimed_tx)),
                    release_rx: Mutex::new(Some(release_rx)),
                }),
                noop_cancellation_port(),
                noop_projection_store(),
                "user-test".into(),
                Weak::<TeamSessionService>::new(),
            )
            .await
            .unwrap(),
        );
        register_test_event_loop(&session, "worker-1");

        session
            .send_message_to_agent("worker-1", "claimed input", None)
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), claimed_rx)
            .await
            .expect("worker batch should be claimed")
            .expect("claim signal should be sent");
        assert_eq!(
            session
                .work_coordinator
                .slot_snapshot("worker-1")
                .unwrap()
                .active_turn_id,
            None,
            "the batch must be claimed without a turn_id for this path"
        );

        session
            .interrupt_agent_from_user("worker-1", "replacement", None, None, TeamQueuedPolicy::Retain)
            .await
            .unwrap();
        assert_eq!(
            session.work_coordinator.interrupted_batch_count(),
            1,
            "the interrupt records metadata that nobody has claimed yet"
        );

        // Release the blocked start so it fails; the event loop must drain the metadata.
        release_tx.send(()).unwrap();
        let drained = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while session.work_coordinator.interrupted_batch_count() != 0 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(
            drained.is_ok(),
            "interrupt metadata leaked: {} entries still pending",
            session.work_coordinator.interrupted_batch_count()
        );

        session.stop();
    }

    #[tokio::test]
    async fn mailbox_failure_aborts_enqueue_lease_and_allows_run_completion() {
        let (session, repo) = start_session_with(empty_task_manager()).await;
        repo.state.lock().unwrap().fail_message_writes = true;

        let error = session.send_message("will fail", None).await.unwrap_err();

        assert!(error.to_string().contains("forced mailbox write failure"));
        assert!(session.team_run_manager.current_active_run_id().is_none());
        assert!(session.work_coordinator.snapshot().active_run_summary.is_none());
        session.stop();
    }

    #[tokio::test]
    async fn message_to_runtime_starting_member_returns_blocked_runtime_starting() {
        let session = start_session().await;

        let ack = session
            .send_message_to_agent("worker-1", "wait for runtime", None)
            .await
            .unwrap();

        assert_eq!(ack.enqueue_status, TeamMessageEnqueueStatus::BlockedRuntimeStarting);
        assert_eq!(
            ack.run.slot_work[0].blocked_reason,
            Some(aionui_api_types::TeamSlotBlockedReason::RuntimeStarting)
        );
        session.stop();
    }

    #[tokio::test]
    async fn runtime_failed_removing_and_stopped_members_reject_before_mailbox_write() {
        let (failed_session, failed_repo) = start_session_with(empty_task_manager()).await;
        let ReserveAttach::Start(failed_lease) = failed_session.member_runtimes.reserve_attach("lead-1", false) else {
            panic!("failed runtime setup must reserve attach");
        };
        assert!(failed_session.member_runtimes.commit_failed(
            &failed_lease,
            MemberRuntimeFailure {
                classification: "test_runtime_failed",
                public_reason: "test failure".into(),
            },
        ));
        let failed_error = failed_session.send_message("rejected", None).await.unwrap_err();
        assert!(failed_error.to_string().contains("runtime failed"));
        assert!(failed_repo.state.lock().unwrap().messages.is_empty());
        failed_session.stop();

        let (removing_session, removing_repo) = start_session_with(empty_task_manager()).await;
        let ReserveAttach::Start(removing_lease) = removing_session.member_runtimes.reserve_attach("lead-1", false)
        else {
            panic!("removing runtime setup must reserve attach");
        };
        assert!(removing_session.member_runtimes.commit_ready(&removing_lease));
        assert!(matches!(
            removing_session.member_runtimes.begin_remove("lead-1"),
            BeginRemove::Start(_)
        ));
        let removing_error = removing_session.send_message("rejected", None).await.unwrap_err();
        assert!(removing_error.to_string().contains("being removed"));
        assert!(removing_repo.state.lock().unwrap().messages.is_empty());
        removing_session.stop();

        let (stopped_session, stopped_repo) = start_session_with(empty_task_manager()).await;
        stopped_session.member_runtimes.stop();
        let stopped_error = stopped_session.send_message("rejected", None).await.unwrap_err();
        assert!(stopped_error.to_string().contains("session stopped"));
        assert!(stopped_repo.state.lock().unwrap().messages.is_empty());
        stopped_session.stop();
    }

    #[test]
    fn session_replacement_rejects_old_generation_batch_and_attach_completion() {
        let old_broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        let old_emitter = Arc::new(TeamEventEmitter::new("t1".into(), "user-1".into(), old_broadcaster));
        let old_runs = Arc::new(TeamRunManager::new("t1".into(), old_emitter));
        let old_coordinator = SlotWorkCoordinator::new("t1".into(), "old-generation".into(), old_runs);
        old_coordinator.set_runtime_constraint("lead-1", RuntimeConstraint::Ready);
        let lease = old_coordinator
            .acquire_enqueue(EnqueueRequest {
                slot_id: "lead-1".into(),
                role: TeamRunTargetRole::Lead,
                source: WorkSource::RecoveryDrain,
                binding: CausalBinding::Background,
            })
            .unwrap();
        old_coordinator.commit_enqueue(&lease, Some("m-old".into())).unwrap();
        let ReconcileDecision::Claim(old_batch) = old_coordinator.next("lead-1") else {
            panic!("old generation batch must be claimed");
        };

        let new_broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        let new_emitter = Arc::new(TeamEventEmitter::new("t1".into(), "user-1".into(), new_broadcaster));
        let new_runs = Arc::new(TeamRunManager::new("t1".into(), new_emitter));
        let new_coordinator = SlotWorkCoordinator::new("t1".into(), "new-generation".into(), new_runs);
        new_coordinator.set_runtime_constraint("lead-1", RuntimeConstraint::Ready);
        assert_eq!(
            new_coordinator.mark_started(&old_batch, "turn-old"),
            crate::work_coordinator::StartCommitResult::StaleOwner
        );
        assert!(new_coordinator.slot_snapshot("lead-1").unwrap().active_batch.is_none());

        let old_registry = MemberRuntimeRegistry::new("old-generation");
        let ReserveAttach::Start(old_attach) = old_registry.reserve_attach("lead-1", false) else {
            panic!("old attach must be reserved");
        };
        let new_registry = MemberRuntimeRegistry::new("new-generation");
        assert!(!new_registry.commit_ready(&old_attach));
        assert_eq!(new_registry.snapshot("lead-1"), MemberRuntimeSnapshot::Absent);
    }

    #[tokio::test]
    async fn send_message_without_active_task_does_not_error() {
        // Empty task_manager → get_task returns None → log-not-throw: the
        // mailbox write must still succeed and the call must return Ok.
        let (session, repo) = start_session_with(empty_task_manager()).await;

        session
            .send_message("queued", None)
            .await
            .expect("send_message must return Ok even when no task is active");

        let state = repo.state.lock().unwrap();
        assert_eq!(state.messages.len(), 1);
        assert_eq!(state.messages[0].content, "queued");
        session.stop();
    }

    #[tokio::test]
    async fn send_message_without_event_loop_retains_mailbox_message() {
        let (session, repo) = start_session_with(empty_task_manager()).await;

        session
            .send_message("payload", None)
            .await
            .expect("send_message must persist mailbox row without inline wake");

        let state = repo.state.lock().unwrap();
        assert_eq!(state.messages.len(), 1);
        assert_eq!(state.messages[0].content, "payload");
        session.stop();
    }

    #[tokio::test]
    async fn send_message_to_agent_persists_files_for_target_mailbox() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;

        session
            .send_message_to_agent("worker-1", "do X", Some(vec!["/tmp/x.md".into()]))
            .await
            .unwrap();

        let unread = session.mailbox.peek_unread("t1", "worker-1").await.unwrap();
        assert_eq!(unread.len(), 1);
        assert_eq!(unread[0].files.as_deref(), Some(&["/tmp/x.md".into()][..]));
        assert_eq!(unread[0].content, "do X");
        session.stop();
    }

    #[tokio::test]
    async fn send_message_with_empty_content_still_persists_mailbox_row() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;

        session.send_message("", None).await.unwrap();

        let unread = session.mailbox.peek_unread("t1", "lead-1").await.unwrap();
        assert_eq!(unread.len(), 1);
        assert_eq!(unread[0].content, "");
        session.stop();
    }

    async fn start_session_with_lead_backend(backend: &str) -> TeamSession {
        let mut team = make_team();
        team.agents[0].backend = backend.to_string();
        let repo: Arc<dyn ITeamRepository> = Arc::new(MockTeamRepo::new());
        let broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        TeamSession::start(
            team,
            repo,
            broadcaster,
            backend_path(),
            empty_task_manager(),
            noop_turn_port(),
            noop_cancellation_port(),
            noop_projection_store(),
            "user-test".into(),
            Weak::<TeamSessionService>::new(),
        )
        .await
        .unwrap()
    }

    async fn start_session_with_recorder(backend: &str) -> (TeamSession, Arc<RecordingBroadcaster>) {
        let mut team = make_team();
        team.agents[0].backend = backend.to_string();
        let repo: Arc<dyn ITeamRepository> = Arc::new(MockTeamRepo::new());
        let recorder = Arc::new(RecordingBroadcaster::new());
        let broadcaster: Arc<dyn EventBroadcaster> = recorder.clone();
        let session = TeamSession::start(
            team,
            repo,
            broadcaster,
            backend_path(),
            empty_task_manager(),
            noop_turn_port(),
            noop_cancellation_port(),
            noop_projection_store(),
            "user-test".into(),
            Weak::<TeamSessionService>::new(),
        )
        .await
        .unwrap();
        (session, recorder)
    }

    fn spawn_req(assistant_id: Option<&str>) -> SpawnAgentRequest {
        SpawnAgentRequest {
            name: "Helper".into(),
            assistant_id: assistant_id.map(str::to_owned),
        }
    }

    /// After all guards pass, the unit-test sessions have a null `service`
    /// Weak — so the spawn path must bail with InvalidRequest instead of
    /// panicking. This is the "validation passed, DB step not reachable"
    /// shape exercised below.
    fn assert_reached_db_step(err: TeamError) {
        match err {
            TeamError::InvalidRequest(msg) if msg.contains("live TeamSessionService") => {}
            other => panic!("expected service-unavailable error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn spawn_agent_requires_assistant_identity() {
        let session = start_session_with_lead_backend("claude").await;
        let err = session
            .spawn_agent("lead-1", spawn_req(None))
            .await
            .expect_err("assistant_id must be required");
        assert!(
            matches!(&err, TeamError::InvalidRequest(msg) if msg.contains("assistant_id is required")),
            "expected InvalidRequest about missing assistant_id, got {err:?}"
        );
        session.stop();
    }

    #[tokio::test]
    async fn spawn_agent_rejects_non_lead_caller() {
        let session = start_session_with_lead_backend("claude").await;
        let err = session
            .spawn_agent("worker-1", spawn_req(Some("word-creator")))
            .await
            .expect_err("non-lead caller must be rejected");
        assert!(
            matches!(&err, TeamError::LeaderOnly(what) if what == "spawn_agent"),
            "expected LeaderOnly(\"spawn_agent\"), got {err:?}"
        );
        session.stop();
    }

    #[tokio::test]
    async fn spawn_agent_rejects_duplicate_name() {
        let session = start_session_with_lead_backend("claude").await;
        // The seeded team already has an agent named "Worker". Case + trim
        // normalization means "  worker " collides.
        let mut req = spawn_req(Some("word-creator"));
        req.name = "  worker ".into();
        let err = session
            .spawn_agent("lead-1", req)
            .await
            .expect_err("duplicate name must be rejected");
        assert!(
            matches!(&err, TeamError::DuplicateAgentName(_)),
            "expected DuplicateAgentName, got {err:?}"
        );
        session.stop();
    }

    #[tokio::test]
    async fn spawn_agent_rejects_empty_name() {
        let session = start_session_with_lead_backend("claude").await;
        let mut req = spawn_req(Some("word-creator"));
        req.name = "   ".into();
        let err = session
            .spawn_agent("lead-1", req)
            .await
            .expect_err("empty name must be rejected");
        assert!(
            matches!(&err, TeamError::InvalidRequest(msg) if msg.contains("empty")),
            "expected InvalidRequest about empty name, got {err:?}"
        );
        session.stop();
    }

    // -- W5-D29d-1 ratification: spawn emit-order contract ------------------
    //
    // The success-path emission of `team.agentSpawned` is exercised by
    // `scheduler::tests::add_agent_broadcasts_spawned_event` — `spawn_agent`
    // reaches that emission via `scheduler.add_agent(&new_agent)` after
    // `persist_spawned_agent` returns. This ratification test locks the
    // *ordering* half of the contract: the event must NOT be published
    // before the DB step succeeds. If a future refactor hoists broadcast
    // above the persist/add_agent boundary (so the frontend sees a spawned
    // agent that never persisted), this test regresses.

    #[tokio::test]
    async fn spawn_agent_does_not_emit_before_db_step() {
        let (session, recorder) = start_session_with_recorder("claude").await;
        let err = session
            .spawn_agent("lead-1", spawn_req(Some("word-creator")))
            .await
            .expect_err("unit test has no service wire; spawn stops at DB step");
        assert_reached_db_step(err);
        assert!(
            !recorder.names().iter().any(|n| n == "team.agentSpawned"),
            "team.agentSpawned must not be emitted when spawn fails before add_agent; saw {:?}",
            recorder.names()
        );
        session.stop();
    }

    #[tokio::test]
    async fn spawn_agent_does_not_emit_on_guard_rejection() {
        let (session, recorder) = start_session_with_recorder("claude").await;
        let err = session
            .spawn_agent("worker-1", spawn_req(Some("word-creator")))
            .await
            .expect_err("non-lead caller must be rejected");
        assert!(matches!(&err, TeamError::LeaderOnly(what) if what == "spawn_agent"));
        assert!(
            !recorder.names().iter().any(|n| n == "team.agentSpawned"),
            "team.agentSpawned must not be emitted when guard rejects the caller; saw {:?}",
            recorder.names()
        );
        session.stop();
    }
    #[test]
    fn accept_timeout_notice_carries_the_correlation_ids() {
        let text = accept_timeout_notice("worker-1", "mbox-9", Some("task-7"), 60);
        assert!(text.contains("worker-1"), "{text}");
        assert!(text.contains("mbox-9"), "{text}");
        assert!(text.contains("task-7"), "{text}");
        assert!(text.contains("60s"), "{text}");
        assert!(
            text.contains("the slot has no active turn, so it may be wedged"),
            "{text}"
        );
        assert!(!text.contains("may be busy"), "{text}");
        assert!(!text.contains("  "), "no double-space runs in the notice: {text}");

        let unbound = accept_timeout_notice("worker-1", "mbox-9", None, 60);
        assert!(!unbound.contains("task "), "no task id must not be invented: {unbound}");
    }

    #[test]
    fn accept_busy_notice_reports_the_active_turn_without_wedged_wording() {
        let busy = AcceptBusyInfo {
            reason: AcceptBusyReason::ActiveBatch,
            active_batch_id: Some("batch-1".into()),
            active_turn_id: Some("turn-9".into()),
            active_turn_started_at_ms: Some(1),
        };
        let text = accept_busy_notice("worker-1", "mbox-9", Some("task-7"), 120, &busy, Some(90));
        assert!(text.contains("worker-1"), "{text}");
        assert!(text.contains("mbox-9"), "{text}");
        assert!(text.contains("task-7"), "{text}");
        assert!(text.contains("active turn turn-9 has been running ~90s"), "{text}");
        assert!(text.contains("message queued ~120s"), "{text}");
        assert!(text.contains("still queued and not lost"), "{text}");
        assert!(!text.contains("wedged"), "{text}");
        assert!(!text.contains("not started processing"), "{text}");
        assert!(!text.contains("after one wake retry"), "{text}");

        let pending = AcceptBusyInfo {
            reason: AcceptBusyReason::PendingStartRetry,
            active_batch_id: None,
            active_turn_id: None,
            active_turn_started_at_ms: None,
        };
        let text = accept_busy_notice("worker-1", "mbox-9", None, 60, &pending, None);
        assert!(text.contains("turn start is retrying"), "{text}");
        assert!(!text.contains("wedged"), "{text}");
        assert!(!text.contains("task "), "{text}");

        let runtime = AcceptBusyInfo {
            reason: AcceptBusyReason::RuntimeTransient,
            active_batch_id: None,
            active_turn_id: None,
            active_turn_started_at_ms: None,
        };
        let text = accept_busy_notice("worker-1", "mbox-9", None, 60, &runtime, None);
        assert!(text.contains("runtime is restarting"), "{text}");
        assert!(!text.contains("wedged"), "{text}");
    }

    // -- BUG-192: busy-aware accept watchdog ---------------------------------

    fn accept_timings(timeout_ms: u64, retry_ms: u64, cap_ms: u64) -> AcceptWatchTimings {
        AcceptWatchTimings {
            timeout: Duration::from_millis(timeout_ms),
            retry_window: Duration::from_millis(retry_ms),
            busy_cap: Duration::from_millis(cap_ms),
        }
    }

    fn busy_probe(turn_id: &str) -> AcceptWatchProbe {
        AcceptWatchProbe::Busy(AcceptBusyInfo {
            reason: AcceptBusyReason::ActiveBatch,
            active_batch_id: Some("batch-active".into()),
            active_turn_id: Some(turn_id.into()),
            active_turn_started_at_ms: Some(1_000),
        })
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum FakeWatchEvent {
        Deferred,
        ReWake(bool),
        NotifyIdle(u64),
        NotifyBusy(u64, Option<String>),
    }

    struct FakeWatcher {
        probes: Mutex<std::collections::VecDeque<AcceptWatchProbe>>,
        default_probe: AcceptWatchProbe,
        events: Mutex<Vec<(FakeWatchEvent, tokio::time::Instant)>>,
        probe_log: Mutex<Vec<(AcceptWatchProbe, tokio::time::Instant)>>,
    }

    impl FakeWatcher {
        fn new(probes: Vec<AcceptWatchProbe>, default_probe: AcceptWatchProbe) -> Self {
            Self {
                probes: Mutex::new(probes.into()),
                default_probe,
                events: Mutex::new(Vec::new()),
                probe_log: Mutex::new(Vec::new()),
            }
        }

        fn events(&self) -> Vec<FakeWatchEvent> {
            self.events
                .lock()
                .unwrap()
                .iter()
                .map(|(event, _)| event.clone())
                .collect()
        }

        fn event_times(&self) -> Vec<(FakeWatchEvent, tokio::time::Instant)> {
            self.events.lock().unwrap().clone()
        }

        fn probe_log(&self) -> Vec<(AcceptWatchProbe, tokio::time::Instant)> {
            self.probe_log.lock().unwrap().clone()
        }
    }

    #[async_trait::async_trait]
    impl AcceptWatchDriver for FakeWatcher {
        async fn probe(&self) -> Option<AcceptWatchProbe> {
            let probe = self
                .probes
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| self.default_probe.clone());
            self.probe_log
                .lock()
                .unwrap()
                .push((probe.clone(), tokio::time::Instant::now()));
            Some(probe)
        }

        fn on_deferred(&self, _probe: &AcceptWatchProbe) {
            self.events
                .lock()
                .unwrap()
                .push((FakeWatchEvent::Deferred, tokio::time::Instant::now()));
        }

        async fn re_wake(&self, is_lead: bool) {
            self.events
                .lock()
                .unwrap()
                .push((FakeWatchEvent::ReWake(is_lead), tokio::time::Instant::now()));
        }

        async fn notify_idle(&self, waited_secs: u64) {
            self.events
                .lock()
                .unwrap()
                .push((FakeWatchEvent::NotifyIdle(waited_secs), tokio::time::Instant::now()));
        }

        async fn notify_busy(&self, waited_secs: u64, busy: &AcceptBusyInfo) {
            self.events.lock().unwrap().push((
                FakeWatchEvent::NotifyBusy(waited_secs, busy.active_turn_id.clone()),
                tokio::time::Instant::now(),
            ));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn accept_watchdog_defers_while_slot_busy_and_does_not_notify_lead() {
        let watcher = FakeWatcher::new(
            vec![busy_probe("turn-1"), busy_probe("turn-1"), AcceptWatchProbe::Started],
            AcceptWatchProbe::Started,
        );
        run_accept_watchdog_loop(&watcher, accept_timings(10, 5, 100)).await;
        assert_eq!(watcher.events(), vec![FakeWatchEvent::Deferred]);
        assert_eq!(watcher.probe_log().len(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn accept_watchdog_restarts_window_after_busy_clears() {
        let idle = AcceptWatchProbe::QueuedIdle { is_lead: false };
        let watcher = FakeWatcher::new(
            vec![busy_probe("turn-1"), idle.clone(), idle.clone(), idle.clone()],
            idle,
        );
        run_accept_watchdog_loop(&watcher, accept_timings(20, 5, 200)).await;
        assert_eq!(
            watcher.events(),
            vec![
                FakeWatchEvent::Deferred,
                FakeWatchEvent::ReWake(false),
                FakeWatchEvent::NotifyIdle(0),
            ]
        );
        let probes = watcher.probe_log();
        let busy_cleared_at = probes[1].1;
        let events = watcher.event_times();
        let re_wake_at = events
            .iter()
            .find(|(event, _)| matches!(event, FakeWatchEvent::ReWake(_)))
            .unwrap()
            .1;
        let notify_at = events
            .iter()
            .find(|(event, _)| matches!(event, FakeWatchEvent::NotifyIdle(_)))
            .unwrap()
            .1;
        assert!(
            re_wake_at.duration_since(busy_cleared_at) >= Duration::from_millis(20),
            "a fresh full accept window must run after the busy period"
        );
        assert!(
            notify_at.duration_since(re_wake_at) >= Duration::from_millis(5),
            "the retry window must follow the re-wake"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn accept_watchdog_escalates_when_slot_idle() {
        let idle = AcceptWatchProbe::QueuedIdle { is_lead: false };
        let watcher = FakeWatcher::new(vec![], idle);
        run_accept_watchdog_loop(&watcher, accept_timings(10, 5, 100)).await;
        assert_eq!(
            watcher.events(),
            vec![FakeWatchEvent::ReWake(false), FakeWatchEvent::NotifyIdle(0)]
        );
        let probes = watcher.probe_log();
        assert_eq!(probes.len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn accept_watchdog_busy_cap_sends_busy_notice_once() {
        let watcher = FakeWatcher::new(vec![], busy_probe("turn-9"));
        run_accept_watchdog_loop(&watcher, accept_timings(10, 5, 25)).await;
        assert_eq!(
            watcher.events(),
            vec![
                FakeWatchEvent::Deferred,
                FakeWatchEvent::NotifyBusy(0, Some("turn-9".into())),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn accept_watchdog_stops_when_message_observed_during_busy() {
        let watcher = FakeWatcher::new(
            vec![busy_probe("turn-1"), AcceptWatchProbe::Observed],
            AcceptWatchProbe::Observed,
        );
        run_accept_watchdog_loop(&watcher, accept_timings(10, 5, 100)).await;
        assert_eq!(watcher.events(), vec![FakeWatchEvent::Deferred]);
    }

    #[tokio::test(start_paused = true)]
    async fn accept_watchdog_stops_when_message_started_during_busy() {
        let watcher = FakeWatcher::new(
            vec![busy_probe("turn-1"), AcceptWatchProbe::Started],
            AcceptWatchProbe::Started,
        );
        run_accept_watchdog_loop(&watcher, accept_timings(10, 5, 100)).await;
        assert_eq!(watcher.events(), vec![FakeWatchEvent::Deferred]);
    }

    #[tokio::test(start_paused = true)]
    async fn accept_watchdog_re_wakes_only_once_across_busy_episodes() {
        let idle = AcceptWatchProbe::QueuedIdle { is_lead: false };
        let watcher = FakeWatcher::new(
            vec![idle.clone(), busy_probe("turn-1"), idle.clone(), idle.clone()],
            idle,
        );
        run_accept_watchdog_loop(&watcher, accept_timings(10, 5, 100)).await;
        assert_eq!(
            watcher.events(),
            vec![
                FakeWatchEvent::ReWake(false),
                FakeWatchEvent::Deferred,
                FakeWatchEvent::NotifyIdle(0),
            ]
        );
    }

    #[tokio::test]
    async fn probe_message_accept_classifies_pending_retry_runtime_and_idle() {
        let session = start_session().await;
        let coordinator = session.work_coordinator();
        let loops = session.event_loops();
        let lease = coordinator
            .acquire_enqueue(EnqueueRequest {
                slot_id: "worker-1".into(),
                role: TeamRunTargetRole::Teammate,
                source: WorkSource::McpSendMessage,
                binding: CausalBinding::Background,
            })
            .unwrap();
        coordinator.set_runtime_constraint("worker-1", RuntimeConstraint::Ready);
        coordinator.commit_enqueue(&lease, Some("m-1".into())).unwrap();

        assert_eq!(
            probe_message_accept(coordinator, loops, "worker-1", "m-1"),
            AcceptWatchProbe::QueuedIdle { is_lead: false }
        );

        assert!(loops.schedule_slot_retry("worker-1", Duration::from_secs(30)));
        match probe_message_accept(coordinator, loops, "worker-1", "m-1") {
            AcceptWatchProbe::Busy(info) => assert_eq!(info.reason, AcceptBusyReason::PendingStartRetry),
            other => panic!("expected PendingStartRetry busy probe, got {other:?}"),
        }
        loops.cancel_pending_retry("worker-1");

        coordinator.set_runtime_constraint("worker-1", RuntimeConstraint::Starting { operation_id: 1 });
        match probe_message_accept(coordinator, loops, "worker-1", "m-1") {
            AcceptWatchProbe::Busy(info) => assert_eq!(info.reason, AcceptBusyReason::RuntimeTransient),
            other => panic!("expected RuntimeTransient busy probe, got {other:?}"),
        }
        coordinator.set_runtime_constraint("worker-1", RuntimeConstraint::Ready);
        assert_eq!(
            probe_message_accept(coordinator, loops, "worker-1", "m-1"),
            AcceptWatchProbe::QueuedIdle { is_lead: false }
        );
        session.stop();
    }

    #[tokio::test]
    async fn probe_message_accept_marks_lead_slot_re_wake() {
        let session = start_session().await;
        let coordinator = session.work_coordinator();
        let loops = session.event_loops();
        let lease = coordinator
            .acquire_enqueue(EnqueueRequest {
                slot_id: "lead-1".into(),
                role: TeamRunTargetRole::Lead,
                source: WorkSource::McpSendMessage,
                binding: CausalBinding::Background,
            })
            .unwrap();
        coordinator.set_runtime_constraint("lead-1", RuntimeConstraint::Ready);
        coordinator.commit_enqueue(&lease, Some("lead-msg".into())).unwrap();

        let probe = probe_message_accept(coordinator, loops, "lead-1", "lead-msg");
        assert_eq!(probe, AcceptWatchProbe::QueuedIdle { is_lead: true });
        session.set_accept_watchdog_timings(
            Duration::from_millis(10),
            Duration::from_millis(5),
            Duration::from_millis(100),
        );
        let timings = AcceptWatchTimings {
            timeout: Duration::from_millis(session.accept_timeout_ms.load(Ordering::Relaxed)),
            retry_window: Duration::from_millis(session.accept_retry_window_ms.load(Ordering::Relaxed)),
            busy_cap: Duration::from_millis(session.accept_busy_max_defer_ms.load(Ordering::Relaxed)),
        };
        let mut state = AcceptWatchState::new(&timings);
        assert_eq!(
            accept_watch_advance(&mut state, &probe, &timings),
            AcceptWatchAction::ReWake { is_lead: true }
        );
        session.stop();
    }

    #[test]
    fn auto_continue_guidance_long_running_lists_budget_fuel_and_stop_conditions() {
        let notice = AutoContinueNotice {
            long_running: true,
            remaining_ms: 3 * 3_600_000 + 25 * 60_000,
            remaining_turns: 47,
            max_turns: 50,
            max_wall_clock_hours: 4,
            wall_clock_deadline: Some(1_700_000_000_000),
        };
        let text = auto_continue_guidance(Some(notice));
        assert!(text.contains("长程模式"));
        assert!(text.contains("剩余约 3 小时 25 分钟"), "{text}");
        assert!(text.contains("剩余 47 轮"), "{text}");
        assert!(text.contains("预算 4 小时 / 50 轮"), "{text}");
        assert!(text.contains("墙钟截至 2023-11-14 22:13 UTC"), "{text}");
        assert!(text.contains("任务板是续跑燃料"), "{text}");
        assert!(text.contains("team_task_create"), "{text}");
        assert!(text.contains("team_task_update"), "{text}");
        assert!(text.contains("即使任务板空了也要继续找活"), "{text}");
        assert!(text.contains("不会因空板/无进展（no_progress）停止"), "{text}");
        assert!(text.contains("退避"), "{text}");
        assert!(text.contains("team_stop_long_running"), "{text}");
    }

    #[test]
    fn auto_continue_guidance_ordinary_states_goal_complete_and_budget() {
        let notice = AutoContinueNotice {
            long_running: false,
            remaining_ms: 45 * 60_000,
            remaining_turns: 3,
            max_turns: 50,
            max_wall_clock_hours: 4,
            wall_clock_deadline: None,
        };
        let text = auto_continue_guidance(Some(notice));
        assert!(text.starts_with("自动续跑："), "{text}");
        assert!(!text.contains("长程模式："), "{text}");
        assert!(text.contains("goal_complete"), "{text}");
        assert!(text.contains("剩余约 45 分钟"), "{text}");
        assert!(text.contains("剩余 3 轮"), "{text}");
        assert!(text.contains("team_task_create"), "{text}");
        assert!(text.contains("team_task_update"), "{text}");
        assert!(text.contains("任务板是续跑燃料"), "{text}");
        assert!(text.contains("轮次或墙钟到也会停止"), "{text}");
        assert!(text.contains("长程模式"), "{text}");
    }

    #[test]
    fn auto_continue_guidance_falls_back_without_notice() {
        let text = auto_continue_guidance(None);
        assert!(text.starts_with("自动续跑："), "{text}");
        assert!(text.contains("goal_complete"), "{text}");
        assert!(text.contains("team_task_create"), "{text}");
    }

    #[test]
    fn long_running_decision_message_approve_has_required_elements() {
        let (content, summary) = long_running_decision_message(LongRunningDecision::Approved {
            decided_at: 1_700_000_000_000,
            budget: TeamAutonomyBudget {
                max_turns: 50,
                max_wall_clock_hours: 4,
                max_no_progress: 3,
            },
            remaining_turns: 50,
        });
        assert_eq!(summary, "Long-running mode approved");
        assert!(content.contains("用户已批准长程模式"), "{content}");
        assert!(content.contains("新预算周期起始 2023-11-14 22:13 UTC"), "{content}");
        assert!(content.contains("4 小时 / 50 轮 / 无进展 3 次"), "{content}");
        assert!(content.contains("剩余约 4 小时 0 分钟"), "{content}");
        assert!(content.contains("剩余 50 轮"), "{content}");
        assert!(
            content.contains("可执行任务（pending / in_progress 且未 blocked）"),
            "{content}"
        );
        assert!(content.contains("任务板是续跑燃料"), "{content}");
        assert!(content.contains("team_task_create"), "{content}");
        assert!(content.contains("team_task_update"), "{content}");
        assert!(content.contains("即使任务板空了也要继续找活"), "{content}");
        assert!(content.contains("goal_complete"), "{content}");
        assert!(content.contains("不会因 `no_progress` 停止"), "{content}");
        assert!(content.contains("退避唤醒"), "{content}");
        assert!(content.contains("team_stop_long_running"), "{content}");
        assert!(content.contains("用户也可在界面点停止"), "{content}");
    }

    #[test]
    fn long_running_decision_message_decline_stays_concise() {
        let (content, summary) = long_running_decision_message(LongRunningDecision::Declined {
            decided_at: 1_700_000_000_000,
        });
        assert_eq!(summary, "Long-running request declined");
        assert!(content.contains("用户拒绝"), "{content}");
        assert!(content.contains("长程模式未开启"), "{content}");
        assert!(content.contains("不要立即重发长程请求"), "{content}");
        assert!(!content.contains("team_task_create"), "{content}");
    }

    #[test]
    fn long_run_guidance_notice_approved_carries_budget_and_deadline() {
        let budget = TeamAutonomyBudget {
            max_turns: 50,
            max_wall_clock_hours: 4,
            max_no_progress: 3,
        };
        let notice = long_run_guidance_notice(LongRunningDecision::Approved {
            decided_at: 1_798_108_500_000,
            budget,
            remaining_turns: 50,
        });
        assert_eq!(notice.kind, "long_running_guidance");
        assert_eq!(notice.decision, "approved");
        assert_eq!(notice.budget, Some(budget));
        assert_eq!(notice.decided_at, 1_798_108_500_000);
        assert_eq!(notice.deadline_at, Some(1_798_108_500_000 + 4 * 3_600_000));
        let value = serde_json::to_value(&notice).unwrap();
        assert_eq!(value["kind"], "long_running_guidance");
        assert_eq!(value["decision"], "approved");
        assert_eq!(value["budget"]["max_turns"], 50);
        assert_eq!(value["budget"]["max_wall_clock_hours"], 4);
        assert_eq!(value["budget"]["max_no_progress"], 3);
        assert_eq!(value["decided_at"], 1_798_108_500_000_i64);
        assert_eq!(value["deadline_at"], 1_798_108_500_000_i64 + 4 * 3_600_000);
    }

    #[test]
    fn long_run_guidance_notice_declined_has_no_budget_or_deadline() {
        let notice = long_run_guidance_notice(LongRunningDecision::Declined {
            decided_at: 1_798_108_500_000,
        });
        assert_eq!(notice.kind, "long_running_guidance");
        assert_eq!(notice.decision, "declined");
        assert_eq!(notice.budget, None);
        assert_eq!(notice.decided_at, 1_798_108_500_000);
        assert_eq!(notice.deadline_at, None);
        let value = serde_json::to_value(&notice).unwrap();
        assert_eq!(value["kind"], "long_running_guidance");
        assert_eq!(value["decision"], "declined");
        assert!(value.get("budget").is_none());
        assert!(value.get("deadline_at").is_none());
    }

    #[test]
    fn long_run_guidance_notice_saturates_deadline_at_extremes() {
        let budget = TeamAutonomyBudget {
            max_turns: 50,
            max_wall_clock_hours: 72,
            max_no_progress: 3,
        };
        let maxed = long_run_guidance_notice(LongRunningDecision::Approved {
            decided_at: i64::MAX,
            budget,
            remaining_turns: 50,
        });
        assert_eq!(maxed.deadline_at, Some(i64::MAX));
        let zero_hours = TeamAutonomyBudget {
            max_turns: 50,
            max_wall_clock_hours: 0,
            max_no_progress: 3,
        };
        let zero = long_run_guidance_notice(LongRunningDecision::Approved {
            decided_at: 1_000,
            budget: zero_hours,
            remaining_turns: 50,
        });
        assert_eq!(zero.deadline_at, Some(1_000));
    }

    #[tokio::test]
    async fn notify_long_running_decision_approve_writes_team_system_and_wakes_lead() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        let session = Arc::new(session);
        register_test_event_loop(&session, "lead-1");
        let budget = TeamAutonomyBudget {
            max_turns: 50,
            max_wall_clock_hours: 4,
            max_no_progress: 3,
        };
        session
            .notify_long_running_decision(LongRunningDecision::Approved {
                decided_at: 1_700_000_000_000,
                budget,
                remaining_turns: 50,
            })
            .await
            .unwrap();

        let unread = session.mailbox.peek_unread("t1", "lead-1").await.unwrap();
        assert_eq!(unread.len(), 1);
        assert_eq!(unread[0].from_agent_id, "team_system");
        assert_eq!(unread[0].to_agent_id, "lead-1");
        assert_eq!(unread[0].msg_type, MailboxMessageType::Message);
        assert_eq!(unread[0].summary.as_deref(), Some("Long-running mode approved"));
        assert!(unread[0].content.contains("用户已批准长程模式"));
        assert!(unread[0].content.contains("team_stop_long_running"));
        let slot = session.work_coordinator().slot_snapshot("lead-1").expect("lead slot");
        assert_eq!(
            slot.queued_background_count, 1,
            "the decision wake must queue on the background lane"
        );

        let PrepareBatchResult::Execute { batch, input } = session.prepare_next_batch("lead-1").await.unwrap() else {
            panic!("decision notice must wake the lead");
        };
        assert_eq!(batch.mailbox_message_ids, vec![unread[0].id.clone()]);
        assert!(!batch.is_auto_continue);
        assert!(
            input.first_message.contains("用户已批准长程模式"),
            "{}",
            input.first_message
        );
        assert!(
            input.first_message.contains("team_task_create"),
            "{}",
            input.first_message
        );
        session.stop();
    }

    #[tokio::test]
    async fn notify_long_running_decision_decline_writes_team_system_and_wakes_lead() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        let session = Arc::new(session);
        register_test_event_loop(&session, "lead-1");
        session
            .notify_long_running_decision(LongRunningDecision::Declined {
                decided_at: 1_700_000_000_000,
            })
            .await
            .unwrap();

        let unread = session.mailbox.peek_unread("t1", "lead-1").await.unwrap();
        assert_eq!(unread.len(), 1);
        assert_eq!(unread[0].from_agent_id, "team_system");
        assert_eq!(unread[0].summary.as_deref(), Some("Long-running request declined"));
        assert!(unread[0].content.contains("用户拒绝"));
        assert!(unread[0].content.contains("不要立即重发长程请求"));

        let PrepareBatchResult::Execute { batch, input } = session.prepare_next_batch("lead-1").await.unwrap() else {
            panic!("decline notice must wake the lead");
        };
        assert_eq!(batch.mailbox_message_ids, vec![unread[0].id.clone()]);
        assert!(input.first_message.contains("用户拒绝"), "{}", input.first_message);
        session.stop();
    }

    #[tokio::test]
    async fn notify_long_running_decision_without_lead_skips_without_mailbox_row() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        session.scheduler().remove_agent("lead-1").await.unwrap();
        session
            .notify_long_running_decision(LongRunningDecision::Declined {
                decided_at: 1_700_000_000_000,
            })
            .await
            .unwrap();
        let history = session.mailbox.get_history("t1", "lead-1", None).await.unwrap();
        assert!(history.is_empty(), "no lead means no team_system row: {history:?}");
        session.stop();
    }

    #[tokio::test]
    async fn auto_continue_prompt_includes_recorded_notice() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        let session = Arc::new(session);
        register_test_event_loop(&session, "lead-1");
        session.set_auto_continue_notice(AutoContinueNotice {
            long_running: true,
            remaining_ms: 3 * 3_600_000 + 25 * 60_000,
            remaining_turns: 47,
            max_turns: 50,
            max_wall_clock_hours: 4,
            wall_clock_deadline: Some(1_700_000_000_000),
        });
        session
            .enqueue_system_work("lead-1", WorkSource::AutoContinue, None, None)
            .await
            .unwrap();
        let PrepareBatchResult::Execute { batch, input } = session.prepare_next_batch("lead-1").await.unwrap() else {
            panic!("auto-continue must prepare a batch");
        };
        assert!(batch.is_auto_continue);
        assert!(
            input.first_message.contains("## Auto Continue"),
            "{}",
            input.first_message
        );
        assert!(
            input.first_message.contains("剩余约 3 小时 25 分钟"),
            "{}",
            input.first_message
        );
        assert!(input.first_message.contains("剩余 47 轮"), "{}", input.first_message);
        assert!(
            input.first_message.contains("任务板是续跑燃料"),
            "{}",
            input.first_message
        );
        assert!(
            input.first_message.contains("team_stop_long_running"),
            "{}",
            input.first_message
        );
        // The notice is consumed by the batch that carries it.
        assert!(session.take_auto_continue_notice().is_none());
        session.stop();
    }

    #[tokio::test]
    async fn notify_leader_busy_deferred_writes_busy_notice_and_wakes_lead() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        let session = Arc::new(session);
        register_test_event_loop(&session, "lead-1");
        let busy = AcceptBusyInfo {
            reason: AcceptBusyReason::ActiveBatch,
            active_batch_id: Some("batch-1".into()),
            active_turn_id: Some("turn-9".into()),
            active_turn_started_at_ms: Some(1),
        };
        session
            .notify_leader_busy_deferred("worker-1", "mbox-9", Some("task-7"), 120, &busy, Some(90))
            .await
            .unwrap();

        let unread = session.mailbox.peek_unread("t1", "lead-1").await.unwrap();
        assert_eq!(unread.len(), 1);
        assert_eq!(unread[0].summary.as_deref(), Some("Delivery delayed (slot busy)"));
        assert!(unread[0].content.contains("turn-9"), "{}", unread[0].content);
        assert!(unread[0].content.contains("running ~90s"), "{}", unread[0].content);
        assert!(unread[0].content.contains("queued ~120s"), "{}", unread[0].content);
        assert!(!unread[0].content.contains("wedged"), "{}", unread[0].content);

        let PrepareBatchResult::Execute { batch, input } = session.prepare_next_batch("lead-1").await.unwrap() else {
            panic!("busy notice must wake the lead");
        };
        assert_eq!(batch.mailbox_message_ids, vec![unread[0].id.clone()]);
        assert!(input.first_message.contains("turn-9"));
        session.stop();
    }

    #[tokio::test]
    async fn notify_leader_accept_timeout_writes_idle_wedged_notice() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        let session = Arc::new(session);
        register_test_event_loop(&session, "lead-1");
        session
            .notify_leader_accept_timeout("worker-1", "mbox-9", Some("task-7"), 60)
            .await
            .unwrap();

        let unread = session.mailbox.peek_unread("t1", "lead-1").await.unwrap();
        assert_eq!(unread.len(), 1);
        assert_eq!(unread[0].summary.as_deref(), Some("Delivery not accepted"));
        assert!(unread[0].content.contains("no active turn"), "{}", unread[0].content);
        assert!(unread[0].content.contains("may be wedged"), "{}", unread[0].content);
        assert!(!unread[0].content.contains("may be busy"), "{}", unread[0].content);
        session.stop();
    }

    // -- BUG-048: task-notice execution acceptance ---------------------------

    fn execution_batch(slot_id: &str, message_id: &str, task_id: &str) -> crate::work_coordinator::WorkBatch {
        crate::work_coordinator::WorkBatch {
            batch_id: "batch-exec".into(),
            session_generation: "gen".into(),
            slot_id: slot_id.into(),
            intent_ids: Vec::new(),
            mailbox_message_ids: vec![message_id.into()],
            observed_message_ids: Vec::new(),
            highest_priority: crate::work_coordinator::WorkPriority::Directed,
            team_run_ids: Vec::new(),
            task_ids: vec![task_id.into()],
            operation_id: 0,
            is_command: false,
            is_auto_continue: false,
        }
    }

    /// Create a task, write its assigned notice, simulate the promotion that a
    /// bound message performs on turn start, and record the post-promotion
    /// `updated_at` — the baseline the execution check compares against.
    async fn task_notice_fixture(session: &TeamSession) -> (crate::types::TeamTask, MailboxMessage) {
        let task = session
            .task_board
            .create_task("t1", "Do the work", None, Some("worker-1"), &[])
            .await
            .unwrap();
        let notice_text = format!("📋 Task assigned to you (#{}): Do the work", task.id);
        let message = session
            .mailbox
            .write(
                "t1",
                "worker-1",
                "lead-1",
                MailboxMessageType::Message,
                &notice_text,
                None,
            )
            .await
            .unwrap();
        let promoted = session
            .task_board
            .start_task_if_pending("t1", &task.id, aionui_common::now_ms())
            .await
            .unwrap()
            .expect("pending task must be promoted");
        session
            .task_promoted_updated_at
            .lock()
            .unwrap()
            .insert(task.id.clone(), promoted.updated_at);
        (promoted, message)
    }

    #[tokio::test]
    async fn notice_reply_without_execution_is_retried_once_then_escalated() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        let (task, message) = task_notice_fixture(&session).await;
        let batch = execution_batch("worker-1", &message.id, &task.id);

        assert_eq!(
            session.task_execution_verdicts(&batch, false).await,
            vec![TaskExecutionVerdict::Retry {
                message_id: message.id.clone(),
                task_id: task.id.clone(),
            }],
            "a text-only reply must be re-delivered once"
        );

        session.mark_task_execution_retried(&task.id);
        assert!(
            matches!(
                session.task_execution_verdicts(&batch, false).await.as_slice(),
                [TaskExecutionVerdict::Escalate {
                    reason: "retry_exhausted",
                    ..
                }]
            ),
            "the second text-only reply must escalate, never loop"
        );
        session.stop();
    }

    #[tokio::test]
    async fn notice_with_tool_side_effect_escalates_without_retry() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        let (task, message) = task_notice_fixture(&session).await;
        let batch = execution_batch("worker-1", &message.id, &task.id);

        let verdicts = session.task_execution_verdicts(&batch, true).await;
        assert!(
            matches!(
                verdicts.as_slice(),
                [TaskExecutionVerdict::Escalate {
                    reason: "side_effect_without_task_update",
                    ..
                }]
            ),
            "a read-only tool turn is a legitimate reply: escalate, never re-deliver"
        );
        session.stop();
    }

    #[tokio::test]
    async fn notice_task_updated_during_turn_is_not_flagged() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        let (task, message) = task_notice_fixture(&session).await;
        let batch = execution_batch("worker-1", &message.id, &task.id);

        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        session
            .task_board
            .update_task(
                "t1",
                &task.id,
                &crate::task_board::TaskUpdate {
                    description: Some("worked on it".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        assert!(
            session.task_execution_verdicts(&batch, false).await.is_empty(),
            "a model that updated the task executed it, even with no tool side effect"
        );
        session.stop();
    }

    #[tokio::test]
    async fn non_notice_message_is_never_flagged() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        let (task, _notice) = task_notice_fixture(&session).await;
        let ordinary = session
            .mailbox
            .write(
                "t1",
                "worker-1",
                "lead-1",
                MailboxMessageType::Message,
                "ordinary",
                None,
            )
            .await
            .unwrap();
        let batch = execution_batch("worker-1", &ordinary.id, &task.id);

        assert!(
            session.task_execution_verdicts(&batch, false).await.is_empty(),
            "only a task-assigned notice may trigger the execution check"
        );
        session.stop();
    }

    #[tokio::test]
    async fn completed_task_is_not_flagged() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        let (task, message) = task_notice_fixture(&session).await;
        let batch = execution_batch("worker-1", &message.id, &task.id);

        session
            .task_board
            .update_task(
                "t1",
                &task.id,
                &crate::task_board::TaskUpdate {
                    status: Some(TaskStatus::Completed),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        assert!(
            session.task_execution_verdicts(&batch, false).await.is_empty(),
            "a completed task was executed"
        );
        session.stop();
    }

    #[tokio::test]
    async fn task_assignment_notice_roundtrips_and_keeps_its_binding() {
        let text = "📋 Task assigned to you (#task-42): subject";
        assert_eq!(parse_task_assignment_notice(text).as_deref(), Some("task-42"));
        assert!(parse_task_assignment_notice("ordinary message").is_none());

        let (session, _repo) = start_session_with(empty_task_manager()).await;
        let lease = session
            .work_coordinator
            .acquire_enqueue_binding_task(
                EnqueueRequest {
                    slot_id: "worker-1".into(),
                    role: TeamRunTargetRole::Teammate,
                    source: crate::work_source::WorkSource::McpSendMessage,
                    binding: CausalBinding::InheritRunningBatch {
                        caller_slot_id: "lead-1".into(),
                    },
                },
                Some("task-42".into()),
            )
            .unwrap();
        assert_eq!(
            lease.task_id.as_deref(),
            Some("task-42"),
            "the notice's task id must reach the work intent"
        );
        session.stop();
    }

    #[test]
    fn ack_ids_exclude_messages_that_are_being_re_delivered() {
        let ack = vec!["a".to_owned(), "b".to_owned(), "c".to_owned()];
        let excluded: HashSet<&str> = HashSet::from(["b"]);
        assert_eq!(ack_ids_excluding(&ack, &excluded), vec!["a".to_owned(), "c".to_owned()]);
    }

    #[tokio::test]
    async fn execution_check_switch_disables_the_verdict() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        let (task, message) = task_notice_fixture(&session).await;
        let batch = execution_batch("worker-1", &message.id, &task.id);

        session.set_task_execution_enforced(false);
        assert!(
            session.task_execution_verdicts(&batch, false).await.is_empty(),
            "the rollback switch must disable the execution check entirely"
        );
        session.set_task_execution_enforced(true);
        assert!(
            !session.task_execution_verdicts(&batch, false).await.is_empty(),
            "re-enabling the switch restores the check"
        );
        session.stop();
    }

    /// End-to-end (crate-internal): mailbox notice → event loop → text-only
    /// turn → one re-delivery of the same row → retry exhausted → escalate +
    /// ack. Uses the real event loop and coordinator; only the agent turn is a
    /// recording fake.
    struct RecordingTurnPort {
        requests: Mutex<Vec<crate::ports::AgentTurnRequest>>,
    }

    impl Default for RecordingTurnPort {
        fn default() -> Self {
            Self {
                requests: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait::async_trait]
    impl crate::ports::AgentTurnExecutionPort for RecordingTurnPort {
        async fn run_agent_turn(
            &self,
            request: crate::ports::AgentTurnRequest,
        ) -> Result<crate::ports::AgentTurnOutcome, crate::ports::AgentTurnExecutionError> {
            let turn_index = {
                let mut requests = self.requests.lock().unwrap();
                requests.push(request.clone());
                requests.len()
            };
            let turn_id = format!("turn-e2e-{turn_index}");
            if let Some(on_started) = request.on_started.as_ref() {
                on_started(crate::ports::AgentTurnStarted {
                    team_run_id: request.team_run_id.clone(),
                    slot_id: request.slot_id.clone(),
                    role: request.role.clone(),
                    conversation_id: request.conversation_id.clone(),
                    turn_id: turn_id.clone(),
                })
                .await;
            }
            // BUG-048 scenario: the model replied without calling any tool and
            // never updated the task.
            Ok(crate::ports::AgentTurnOutcome {
                conversation_id: request.conversation_id,
                turn_id,
                status: crate::ports::AgentTurnStatus::Completed,
                runtime: None,
                saw_tool_or_side_effect: false,
            })
        }
    }

    async fn start_session_with_recording_turn_port() -> (Arc<TeamSession>, Arc<RecordingTurnPort>) {
        let repo = Arc::new(MockTeamRepo::new());
        let repo_dyn: Arc<dyn ITeamRepository> = repo.clone();
        let broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        let port = Arc::new(RecordingTurnPort::default());
        let session = TeamSession::start(
            make_team(),
            repo_dyn,
            broadcaster,
            backend_path(),
            empty_task_manager(),
            port.clone(),
            noop_cancellation_port(),
            noop_projection_store(),
            "user-test".into(),
            Weak::<TeamSessionService>::new(),
        )
        .await
        .unwrap();
        (Arc::new(session), port)
    }

    #[tokio::test]
    async fn e2e_text_only_task_notice_is_redelivered_once_then_escalated() {
        let (session, port) = start_session_with_recording_turn_port().await;
        let task = session
            .task_board
            .create_task("t1", "Do the work", None, Some("worker-1"), &[])
            .await
            .unwrap();
        let notice = format!("📋 Task assigned to you (#{}): Do the work", task.id);
        session
            .send_agent_message_from_agent("lead-1", "worker-1", &notice, None, Some(&task.id))
            .await
            .unwrap();
        register_test_event_loop(&session, "worker-1");
        session.event_loops().notify("worker-1");

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let worker_turns = port
                .requests
                .lock()
                .unwrap()
                .iter()
                .filter(|request| request.slot_id == "worker-1")
                .count();
            if worker_turns >= 2 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "a text-only reply must be re-delivered once"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }

        // Bounded: give the drain a moment to prove it does not loop a third time.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        {
            let requests = port.requests.lock().unwrap();
            let worker_turns: Vec<_> = requests
                .iter()
                .filter(|request| request.slot_id == "worker-1")
                .collect();
            assert_eq!(worker_turns.len(), 2, "exactly one retry, never a loop");
            let delivered_ids = |request: &&crate::ports::AgentTurnRequest| match &request.source {
                crate::ports::AgentTurnSource::Mailbox { unread_message_ids, .. } => unread_message_ids.clone(),
                crate::ports::AgentTurnSource::AutoContinue => Vec::new(),
            };
            assert_eq!(
                delivered_ids(&worker_turns[0]),
                delivered_ids(&worker_turns[1]),
                "the retry must deliver the same mailbox row"
            );
        }

        // After the retry is exhausted the row is acknowledged, not left unread.
        assert!(
            session.mailbox.peek_unread("t1", "worker-1").await.unwrap().is_empty(),
            "the escalated notice must finally be acknowledged"
        );
        session.stop();
    }

    async fn start_session_with_recording_turn_port_and_repo()
    -> (Arc<TeamSession>, Arc<RecordingTurnPort>, Arc<MockTeamRepo>) {
        let repo = Arc::new(MockTeamRepo::new());
        let repo_dyn: Arc<dyn ITeamRepository> = repo.clone();
        let broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        let port = Arc::new(RecordingTurnPort::default());
        let session = TeamSession::start(
            make_team(),
            repo_dyn,
            broadcaster,
            backend_path(),
            empty_task_manager(),
            port.clone(),
            noop_cancellation_port(),
            noop_projection_store(),
            "user-test".into(),
            Weak::<TeamSessionService>::new(),
        )
        .await
        .unwrap();
        (Arc::new(session), port, repo)
    }

    /// P5-724 M1: `set_leader` must wake BOTH slots, re-arm role prompts for
    /// the new roles, and persist `team_system` notices that the wake consumes.
    #[tokio::test]
    async fn set_leader_wakes_both_slots_with_new_role_prompts_and_team_system_notices() {
        let (session, port, repo) = start_session_with_recording_turn_port_and_repo().await;
        // Clear the initial role-prompt flags so what the wake carries is the
        // re-arm caused by the role swap itself.
        assert!(session.scheduler().take_needs_role_prompt("lead-1").await);
        assert!(session.scheduler().take_needs_role_prompt("worker-1").await);
        register_test_event_loop(&session, "lead-1");
        register_test_event_loop(&session, "worker-1");

        let promoted = session.set_leader("worker-1").await.unwrap();
        assert_eq!(promoted.slot_id, "worker-1");
        assert_eq!(promoted.role, TeammateRole::Lead);

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            if port.requests.lock().unwrap().len() >= 2 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "set_leader must wake both slots; requests={}",
                port.requests.lock().unwrap().len()
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        let requests = port.requests.lock().unwrap().clone();
        let new_lead = requests
            .iter()
            .find(|request| request.slot_id == "worker-1")
            .expect("the promoted leader must be woken");
        let old_lead = requests
            .iter()
            .find(|request| request.slot_id == "lead-1")
            .expect("the demoted leader must be woken");
        assert!(
            new_lead.content.contains("# You are the Team Leader"),
            "new leader must receive the lead role prompt: {}",
            new_lead.content
        );
        assert!(
            new_lead.content.contains("You are now the leader of team"),
            "new leader wake must carry the promotion notice: {}",
            new_lead.content
        );
        assert!(
            old_lead.content.contains("# You are a Team Member"),
            "old leader must receive the teammate role prompt: {}",
            old_lead.content
        );
        assert!(
            old_lead.content.contains("You are no longer the leader of team"),
            "old leader wake must carry the demotion notice: {}",
            old_lead.content
        );
        assert_eq!(new_lead.role, TeamRunTargetRole::Lead);
        assert_eq!(old_lead.role, TeamRunTargetRole::Teammate);

        {
            let state = repo.state.lock().unwrap();
            let to_new = state
                .messages
                .iter()
                .find(|message| message.to_agent_id == "worker-1" && message.content.contains("You are now the leader"))
                .expect("promotion notice must be persisted");
            assert_eq!(to_new.from_agent_id, "team_system");
            let to_old = state
                .messages
                .iter()
                .find(|message| {
                    message.to_agent_id == "lead-1" && message.content.contains("You are no longer the leader")
                })
                .expect("demotion notice must be persisted");
            assert_eq!(to_old.from_agent_id, "team_system");
        }
        assert!(!session.scheduler().take_needs_role_prompt("lead-1").await);
        assert!(!session.scheduler().take_needs_role_prompt("worker-1").await);
        session.stop();
    }

    /// L7 (BUG-099): a malformed multi-lead roster is fully demoted — every
    /// extra lead loses the role, receives a demotion notice, and is woken.
    #[tokio::test]
    async fn set_leader_demotes_every_extra_lead() {
        let (session, port, repo) = start_session_with_recording_turn_port_and_repo().await;
        session
            .add_agent(&TeamAgent {
                slot_id: "worker-2".into(),
                name: "Worker2".into(),
                role: TeammateRole::Teammate,
                conversation_id: "c3".into(),
                backend: "acp".into(),
                model: "claude".into(),
                assistant_id: None,
                status: None,
                conversation_type: None,
                cli_path: None,
                member_rules: None,
            })
            .await;
        // Force a malformed two-lead roster: lead-1 + worker-1.
        session
            .scheduler()
            .set_role("worker-1", TeammateRole::Lead)
            .await
            .unwrap();
        let _ = session.scheduler().take_needs_role_prompt("worker-1").await;
        register_test_event_loop(&session, "lead-1");
        register_test_event_loop(&session, "worker-1");
        register_test_event_loop(&session, "worker-2");

        let promoted = session.set_leader("worker-2").await.unwrap();
        assert_eq!(promoted.slot_id, "worker-2");
        assert_eq!(promoted.role, TeammateRole::Lead);
        assert_eq!(
            session.scheduler().find_lead_slot_ids().await,
            vec!["worker-2".to_string()]
        );
        for old in ["lead-1", "worker-1"] {
            assert_eq!(
                session.scheduler().get_agent(old).await.unwrap().role,
                TeammateRole::Teammate,
                "{old} must be demoted"
            );
        }
        {
            let state = repo.state.lock().unwrap();
            for old in ["lead-1", "worker-1"] {
                assert!(
                    state.messages.iter().any(|message| message.to_agent_id == old
                        && message.from_agent_id == "team_system"
                        && message.content.contains("You are no longer the leader")),
                    "{old} must receive a persisted demotion notice"
                );
            }
            assert!(
                state
                    .messages
                    .iter()
                    .any(|message| message.to_agent_id == "worker-2"
                        && message.content.contains("You are now the leader"))
            );
        }

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            let requests = port.requests.lock().unwrap().clone();
            let new_lead = requests.iter().find(|r| r.slot_id == "worker-2");
            let old_lead = requests.iter().find(|r| r.slot_id == "lead-1");
            let old_extra = requests.iter().find(|r| r.slot_id == "worker-1");
            if let (Some(new_lead), Some(old_lead), Some(old_extra)) = (new_lead, old_lead, old_extra) {
                assert!(
                    new_lead.content.contains("# You are the Team Leader"),
                    "{}",
                    new_lead.content
                );
                assert!(
                    new_lead.content.contains("You are now the leader of team"),
                    "{}",
                    new_lead.content
                );
                for old in [old_lead, old_extra] {
                    assert!(old.content.contains("# You are a Team Member"), "{}", old.content);
                    assert!(
                        old.content.contains("You are no longer the leader of team"),
                        "{}",
                        old.content
                    );
                    assert_eq!(old.role, TeamRunTargetRole::Teammate);
                }
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "every demoted lead and the promoted lead must be woken; requests={}",
                requests.len()
            );
            drop(requests);
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        session.stop();
    }

    /// L2 (BUG-099) helper: model a queued batch whose coordinator role snapshot
    /// predates a leader swap (set_leader's wake enqueue normally refreshes it).
    fn seed_stale_coordinator_role(session: &TeamSession, slot_id: &str, role: TeamRunTargetRole) {
        let coordinator = session.work_coordinator();
        let lease = coordinator
            .acquire_enqueue(EnqueueRequest {
                slot_id: slot_id.to_owned(),
                role,
                source: WorkSource::TeamMembershipChanged,
                binding: CausalBinding::Background,
            })
            .expect("stale-role enqueue lease");
        coordinator
            .commit_enqueue(&lease, Some(format!("msg-stale-role-{slot_id}")))
            .expect("stale-role enqueue commit");
    }

    /// L2 (BUG-099): interrupting a slot after a leader swap classifies by its
    /// CURRENT role, not the stale role captured when its batch was enqueued.
    #[tokio::test]
    async fn interrupt_notifies_current_lead_after_leader_swap() {
        // Old lead queued as Lead, then demoted → interrupting it notifies the
        // new leader (old code used the stale Lead snapshot and notified nobody).
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let repo = Arc::new(MockTeamRepo::new());
        let repo_dyn: Arc<dyn ITeamRepository> = repo.clone();
        let broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        let session = TeamSession::start(
            make_team(),
            repo_dyn,
            broadcaster,
            backend_path(),
            empty_task_manager(),
            Arc::new(BlockingRunningTurnPort::new(started_tx, release_rx)),
            noop_cancellation_port(),
            noop_projection_store(),
            "user-test".into(),
            Weak::<TeamSessionService>::new(),
        )
        .await
        .unwrap();
        let session = Arc::new(session);
        register_test_event_loop(&session, "lead-1");
        let ack = session.send_message("start team", None).await.unwrap();
        session.event_loops().notify("lead-1");
        tokio::time::timeout(std::time::Duration::from_secs(2), started_rx)
            .await
            .expect("lead turn should start")
            .expect("start signal");

        session.set_leader("worker-1").await.unwrap();
        // Stale snapshot: lead-1's queued batch still records the old Lead role.
        seed_stale_coordinator_role(&session, "lead-1", TeamRunTargetRole::Lead);
        session
            .cancel_child_turn(&ack.run.team_run_id, "lead-1", Some("interrupted by test".into()))
            .await
            .unwrap();
        {
            let state = repo.state.lock().unwrap();
            assert!(
                state.messages.iter().any(|message| message.to_agent_id == "worker-1"
                    && message.from_agent_id == "lead-1"
                    && message.content == "interrupted by test"),
                "new leader must be notified: {:?}",
                state.messages
            );
            assert!(
                !state.messages.iter().any(|message| message.to_agent_id == "lead-1"
                    && message.summary.as_deref() == Some("Interrupted by user")),
                "demoted slot must not be treated as the leader"
            );
        }
        release_tx.send(()).unwrap();
        session.stop();
    }

    #[tokio::test]
    async fn interrupt_does_not_self_notify_when_promoted_slot_interrupted() {
        // Teammate queued as Teammate, then promoted → interrupting it must not
        // notify the leader (it IS the leader), unlike the stale Teammate snapshot.
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let repo = Arc::new(MockTeamRepo::new());
        let repo_dyn: Arc<dyn ITeamRepository> = repo.clone();
        let broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        let session = TeamSession::start(
            make_team(),
            repo_dyn,
            broadcaster,
            backend_path(),
            empty_task_manager(),
            Arc::new(BlockingRunningTurnPort::new(started_tx, release_rx)),
            noop_cancellation_port(),
            noop_projection_store(),
            "user-test".into(),
            Weak::<TeamSessionService>::new(),
        )
        .await
        .unwrap();
        let session = Arc::new(session);
        register_test_event_loop(&session, "worker-1");
        let ack = session
            .send_message_to_agent("worker-1", "do the work", None)
            .await
            .unwrap();
        session.event_loops().notify("worker-1");
        tokio::time::timeout(std::time::Duration::from_secs(2), started_rx)
            .await
            .expect("worker turn should start")
            .expect("start signal");

        session.set_leader("worker-1").await.unwrap();
        // Stale snapshot: worker-1's queued batch still records the old Teammate role.
        seed_stale_coordinator_role(&session, "worker-1", TeamRunTargetRole::Teammate);
        session
            .cancel_child_turn(&ack.run.team_run_id, "worker-1", Some("interrupted by test".into()))
            .await
            .unwrap();
        {
            let state = repo.state.lock().unwrap();
            assert!(
                !state
                    .messages
                    .iter()
                    .any(|message| message.summary.as_deref() == Some("Interrupted by user")),
                "a promoted leader interrupted by the user must not self-notify: {:?}",
                state.messages
            );
        }
        release_tx.send(()).unwrap();
        session.stop();
    }

    /// L-c (BUG-099): when the atomic role swap fails, the notices already
    /// written are invalidated (marked read) and the original error is returned
    /// with roles unchanged.
    #[tokio::test]
    async fn set_leader_marks_notices_read_when_swap_fails() {
        let (session, port, repo) = start_session_with_recording_turn_port_and_repo().await;
        session.scheduler().arm_swap_roles_failure();
        let err = session
            .set_leader("worker-1")
            .await
            .expect_err("armed swap failure must surface the original error");
        assert!(
            matches!(err, TeamError::AgentNotFound(ref slot_id) if slot_id == "worker-1"),
            "{err:?}"
        );
        assert_eq!(
            session.scheduler().find_lead_slot_ids().await,
            vec!["lead-1".to_string()],
            "roles must be unchanged on swap failure"
        );
        assert_eq!(
            session.scheduler().get_agent("worker-1").await.unwrap().role,
            TeammateRole::Teammate
        );
        {
            let state = repo.state.lock().unwrap();
            let system_notices: Vec<_> = state
                .messages
                .iter()
                .filter(|message| message.from_agent_id == "team_system")
                .collect();
            assert_eq!(
                system_notices.len(),
                2,
                "promotion + demotion notices were written before the swap"
            );
            assert!(
                system_notices.iter().all(|message| message.read),
                "failed swap must invalidate (mark read) written notices: {system_notices:?}"
            );
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(
            port.requests.lock().unwrap().is_empty(),
            "failed swap must not wake or project notices"
        );
        session.stop();
    }

    // -- BUG-146: idle notifications are signal-only --------------------------

    #[tokio::test]
    async fn prepare_next_batch_acks_idle_only_rows_without_claiming_a_turn() {
        let repo = Arc::new(MockTeamRepo::new());
        let repo_dyn: Arc<dyn ITeamRepository> = repo.clone();
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let broadcaster_dyn: Arc<dyn EventBroadcaster> = broadcaster.clone();
        let session = Arc::new(
            TeamSession::start(
                make_team(),
                repo_dyn,
                broadcaster_dyn,
                backend_path(),
                empty_task_manager(),
                noop_turn_port(),
                noop_cancellation_port(),
                noop_projection_store(),
                "user-test".into(),
                Weak::<TeamSessionService>::new(),
            )
            .await
            .unwrap(),
        );
        register_test_event_loop(&session, "lead-1");
        let idle = session
            .mailbox
            .write(
                "t1",
                "lead-1",
                "worker-1",
                MailboxMessageType::IdleNotification,
                "worker idle",
                Some("worker idle"),
            )
            .await
            .unwrap();

        let result = session.prepare_next_batch("lead-1").await.unwrap();
        assert!(
            !matches!(result, PrepareBatchResult::Execute { .. }),
            "idle-only rows must not start a real turn"
        );
        assert!(
            session.mailbox.peek_unread("t1", "lead-1").await.unwrap().is_empty(),
            "idle rows must be acknowledged"
        );
        assert!(message_read(&repo, &idle.id), "idle row must be marked read");
        let read_event = broadcaster
            .events()
            .into_iter()
            .find(|event| event.name == "team.mailboxChanged" && event.data["change"] == "read");
        let read_event = read_event.expect("acknowledging an idle row must broadcast a Read mailbox change");
        assert_eq!(read_event.data["message"]["id"], idle.id);
        assert_eq!(read_event.data["message"]["read"], true);
        session.stop();
    }

    #[tokio::test]
    async fn prepare_next_batch_drives_real_messages_and_skips_idle_rows() {
        let (session, repo) = start_session_with(empty_task_manager()).await;
        let session = Arc::new(session);
        register_test_event_loop(&session, "lead-1");
        let idle = session
            .mailbox
            .write(
                "t1",
                "lead-1",
                "worker-1",
                MailboxMessageType::IdleNotification,
                "worker idle",
                Some("worker idle"),
            )
            .await
            .unwrap();
        let real = session
            .mailbox
            .write(
                "t1",
                "lead-1",
                "worker-1",
                MailboxMessageType::Message,
                "real message",
                None,
            )
            .await
            .unwrap();

        let PrepareBatchResult::Execute { batch, input } = session.prepare_next_batch("lead-1").await.unwrap() else {
            panic!("a real message must still drive a turn");
        };
        assert_eq!(batch.mailbox_message_ids, vec![real.id.clone()]);
        assert_eq!(input.unread.len(), 1);
        assert!(
            !input.first_message.contains("[idle_notification]"),
            "wake prompt must not carry idle rows: {}",
            input.first_message
        );
        assert!(input.first_message.contains("real message"));
        assert!(message_read(&repo, &idle.id), "idle row must be acknowledged");
        session.stop();
    }

    #[tokio::test]
    async fn recovery_scan_ignores_idle_only_rows() {
        let (session, repo) = start_session_with(empty_task_manager()).await;
        let session = Arc::new(session);
        register_test_event_loop(&session, "lead-1");
        let idle = session
            .mailbox
            .write(
                "t1",
                "lead-1",
                "worker-1",
                MailboxMessageType::IdleNotification,
                "old idle",
                Some("old idle"),
            )
            .await
            .unwrap();

        let recovered = session.try_start_recovery_drain("test_idle_only").await.unwrap();
        assert!(
            recovered.is_empty(),
            "idle-only mailbox must not open recovery work: {recovered:?}"
        );
        assert!(session.mailbox.peek_unread("t1", "lead-1").await.unwrap().is_empty());
        assert!(message_read(&repo, &idle.id));
        session.stop();
    }

    #[tokio::test]
    async fn recovery_scan_recovers_only_real_messages_when_mixed() {
        let (session, repo) = start_session_with(empty_task_manager()).await;
        let session = Arc::new(session);
        register_test_event_loop(&session, "lead-1");
        let idle = session
            .mailbox
            .write(
                "t1",
                "lead-1",
                "worker-1",
                MailboxMessageType::IdleNotification,
                "old idle",
                Some("old idle"),
            )
            .await
            .unwrap();
        let real = session
            .mailbox
            .write(
                "t1",
                "lead-1",
                "worker-1",
                MailboxMessageType::Message,
                "recovered message",
                None,
            )
            .await
            .unwrap();

        let recovered = session.try_start_recovery_drain("test_mixed").await.unwrap();
        assert_eq!(recovered, vec!["lead-1".to_owned()]);
        assert!(message_read(&repo, &idle.id), "idle row must be acknowledged");
        let PrepareBatchResult::Execute { batch, .. } = session.prepare_next_batch("lead-1").await.unwrap() else {
            panic!("the real message must be claimable");
        };
        assert_eq!(batch.mailbox_message_ids, vec![real.id.clone()]);
        session.stop();
    }

    #[tokio::test]
    async fn on_agent_finish_ignores_idle_only_unread_rows() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        let session = Arc::new(session);
        session
            .mailbox
            .write(
                "t1",
                "lead-1",
                "worker-1",
                MailboxMessageType::IdleNotification,
                "worker idle",
                Some("worker idle"),
            )
            .await
            .unwrap();
        session
            .scheduler()
            .set_status("lead-1", TeammateStatus::Working)
            .await
            .unwrap();
        let wake = session.on_agent_finish("c1", false).await.unwrap();
        assert_eq!(wake, None, "an idle-only mailbox must not re-wake the lead");

        session
            .mailbox
            .write(
                "t1",
                "lead-1",
                "worker-1",
                MailboxMessageType::Message,
                "real message",
                None,
            )
            .await
            .unwrap();
        session
            .scheduler()
            .set_status("lead-1", TeammateStatus::Working)
            .await
            .unwrap();
        let wake = session.on_agent_finish("c1", false).await.unwrap();
        assert_eq!(wake.as_deref(), Some("lead-1"));
        session.stop();
    }

    #[tokio::test]
    async fn peek_agent_messages_excludes_idle_notifications() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        let session = Arc::new(session);
        session
            .mailbox
            .write(
                "t1",
                "lead-1",
                "worker-1",
                MailboxMessageType::IdleNotification,
                "idle",
                Some("idle"),
            )
            .await
            .unwrap();
        let real = session
            .mailbox
            .write("t1", "lead-1", "worker-1", MailboxMessageType::Message, "real", None)
            .await
            .unwrap();

        let peeked = session.peek_agent_messages("lead-1").await.unwrap();
        assert_eq!(
            peeked
                .messages
                .iter()
                .map(|message| message.id.as_str())
                .collect::<Vec<_>>(),
            vec![real.id.as_str()]
        );
        session.stop();
    }

    #[tokio::test]
    async fn wake_leader_after_recovery_message_binds_real_message_not_newer_idle_row() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        let session = Arc::new(session);
        register_test_event_loop(&session, "lead-1");
        let real = session
            .mailbox
            .write(
                "t1",
                "lead-1",
                "worker-1",
                MailboxMessageType::Message,
                "child failed",
                None,
            )
            .await
            .unwrap();
        let idle = session
            .mailbox
            .write(
                "t1",
                "lead-1",
                "worker-1",
                MailboxMessageType::IdleNotification,
                "idle",
                Some("idle"),
            )
            .await
            .unwrap();

        session
            .wake_leader_after_recovery_message("worker-1", WorkSource::SpawnAttachFailure)
            .await
            .unwrap();
        let PrepareBatchResult::Execute { batch, input } = session.prepare_next_batch("lead-1").await.unwrap() else {
            panic!("recovery message must wake the lead");
        };
        assert_eq!(batch.mailbox_message_ids, vec![real.id.clone()]);
        assert!(!batch.mailbox_message_ids.contains(&idle.id));
        assert!(input.first_message.contains("child failed"));
        session.stop();
    }

    #[tokio::test]
    async fn interrupted_child_notification_is_a_real_message_and_wakes_lead() {
        let (session, _repo) = start_session_with(empty_task_manager()).await;
        let session = Arc::new(session);
        register_test_event_loop(&session, "lead-1");

        session.notify_leader_child_interrupted("worker-1", None).await.unwrap();

        let unread = session.mailbox.peek_unread("t1", "lead-1").await.unwrap();
        assert_eq!(unread.len(), 1);
        assert_eq!(unread[0].msg_type, MailboxMessageType::Message);
        assert!(unread[0].content.contains("interrupted"), "got {}", unread[0].content);
        let PrepareBatchResult::Execute { batch, input } = session.prepare_next_batch("lead-1").await.unwrap() else {
            panic!("interrupted child notification must drive the lead turn");
        };
        assert_eq!(batch.mailbox_message_ids, vec![unread[0].id.clone()]);
        assert!(input.first_message.contains("[message]"));
        assert!(input.first_message.contains("interrupted"));
        session.stop();
    }

    // -- BUG-146: task board summary diff ------------------------------------

    struct FlakyTurnPort {
        failures_remaining: std::sync::atomic::AtomicUsize,
        requests: Mutex<Vec<crate::ports::AgentTurnRequest>>,
    }

    impl FlakyTurnPort {
        fn new(failures: usize) -> Self {
            Self {
                failures_remaining: std::sync::atomic::AtomicUsize::new(failures),
                requests: Mutex::new(Vec::new()),
            }
        }

        fn fail_next(&self, count: usize) {
            self.failures_remaining
                .store(count, std::sync::atomic::Ordering::SeqCst);
        }

        fn request_count(&self) -> usize {
            self.requests.lock().unwrap().len()
        }

        fn contents(&self) -> Vec<String> {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .map(|request| request.content.clone())
                .collect()
        }
    }

    #[async_trait::async_trait]
    impl crate::ports::AgentTurnExecutionPort for FlakyTurnPort {
        async fn run_agent_turn(
            &self,
            request: crate::ports::AgentTurnRequest,
        ) -> Result<crate::ports::AgentTurnOutcome, crate::ports::AgentTurnExecutionError> {
            let attempt = {
                let mut requests = self.requests.lock().unwrap();
                requests.push(request.clone());
                requests.len()
            };
            let should_fail = self
                .failures_remaining
                .fetch_update(
                    std::sync::atomic::Ordering::SeqCst,
                    std::sync::atomic::Ordering::SeqCst,
                    |remaining| remaining.checked_sub(1),
                )
                .is_ok();
            if should_fail {
                return Err(crate::ports::AgentTurnExecutionError::Failed {
                    reason: "forced start failure".into(),
                });
            }
            let turn_id = format!("turn-board-{attempt}");
            if let Some(on_started) = request.on_started.as_ref() {
                on_started(crate::ports::AgentTurnStarted {
                    team_run_id: request.team_run_id.clone(),
                    slot_id: request.slot_id.clone(),
                    role: request.role.clone(),
                    conversation_id: request.conversation_id.clone(),
                    turn_id: turn_id.clone(),
                })
                .await;
            }
            Ok(crate::ports::AgentTurnOutcome {
                conversation_id: request.conversation_id,
                turn_id,
                status: crate::ports::AgentTurnStatus::Completed,
                runtime: None,
                saw_tool_or_side_effect: false,
            })
        }
    }

    struct CompactSlashPort;

    #[async_trait::async_trait]
    impl crate::ports::NativeSlashCommandPort for CompactSlashPort {
        async fn recognize(&self, _conversation_id: &str, content: &str) -> crate::ports::SlashCommandRecognition {
            if content.trim() == "/compact" {
                crate::ports::SlashCommandRecognition::Recognized {
                    command: "compact".into(),
                    source: crate::ports::SlashCatalogSource::Static,
                }
            } else {
                crate::ports::SlashCommandRecognition::NotCommand
            }
        }
    }

    async fn start_board_session_with(
        failures: usize,
        slash_port: Option<Arc<dyn crate::ports::NativeSlashCommandPort>>,
    ) -> (Arc<TeamSession>, Arc<FlakyTurnPort>) {
        let repo: Arc<dyn ITeamRepository> = Arc::new(MockTeamRepo::new());
        let port = Arc::new(FlakyTurnPort::new(failures));
        let session = TeamSession::start(
            make_team(),
            repo,
            Arc::new(NullBroadcaster),
            backend_path(),
            empty_task_manager(),
            port.clone(),
            noop_cancellation_port(),
            noop_projection_store(),
            "user-test".into(),
            Weak::<TeamSessionService>::new(),
        )
        .await
        .unwrap();
        let session = match slash_port {
            Some(port) => session.with_slash_command_port(port),
            None => session,
        };
        let session = Arc::new(session);
        register_test_event_loop(&session, "lead-1");
        (session, port)
    }

    async fn wait_for_slot_turns(session: &Arc<TeamSession>, port: &FlakyTurnPort, expected: usize, slot_id: &str) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let ready = port.request_count() >= expected
                && session
                    .work_coordinator
                    .slot_snapshot(slot_id)
                    .is_some_and(|slot| slot.state == SlotPhase::Idle);
            if ready {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for {expected} turns on {slot_id}; got {} requests",
                port.request_count()
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn task_board_summary_is_full_on_first_wake_and_omitted_when_unchanged() {
        let (session, port) = start_board_session_with(0, None).await;
        session
            .task_board
            .create_task("t1", "Do the work", None, Some("lead-1"), &[])
            .await
            .unwrap();
        session.send_message("wake one", None).await.unwrap();
        wait_for_slot_turns(&session, &port, 1, "lead-1").await;
        let first = port.contents()[0].clone();
        assert!(
            first.contains("Team: \"Test Team\""),
            "first wake must carry the role prompt"
        );
        assert!(first.contains("## Current Task Board Summary"));
        assert!(first.contains("Showing 1 of 1 tasks."));
        assert!(first.contains("Do the work"));
        assert!(first.contains("| ID | Subject | Status | Owner | Blocked By |"));

        session.send_message("wake two", None).await.unwrap();
        wait_for_slot_turns(&session, &port, 2, "lead-1").await;
        let second = port.contents()[1].clone();
        assert!(second.contains("New Messages"));
        assert!(second.contains("wake two"));
        assert!(second.contains("Task board unchanged since your last wake"));
        assert!(second.contains("`team_task_list`"));
        assert!(!second.contains("| ID | Subject | Status | Owner | Blocked By |"));
        assert!(!second.contains("## Task Execution Contract"));
        assert!(second.contains("You are **Lead**"));
        session.stop();
    }

    #[tokio::test]
    async fn task_board_summary_resends_full_when_board_changes() {
        let (session, port) = start_board_session_with(0, None).await;
        session
            .task_board
            .create_task("t1", "First task", None, Some("lead-1"), &[])
            .await
            .unwrap();
        session.send_message("wake one", None).await.unwrap();
        wait_for_slot_turns(&session, &port, 1, "lead-1").await;

        session
            .task_board
            .create_task("t1", "Second task", None, Some("lead-1"), &[])
            .await
            .unwrap();
        session.send_message("wake two", None).await.unwrap();
        wait_for_slot_turns(&session, &port, 2, "lead-1").await;
        let second = port.contents()[1].clone();
        assert!(second.contains("## Current Task Board Summary"));
        assert!(second.contains("Showing 2 of 2 tasks."));
        assert!(second.contains("Second task"));
        assert!(!second.contains("Task board unchanged"));
        session.stop();
    }

    #[tokio::test]
    async fn task_board_summary_is_forced_full_with_contract_for_task_notice() {
        let (session, port) = start_board_session_with(0, None).await;
        let task = session
            .task_board
            .create_task("t1", "Do the work", None, Some("lead-1"), &[])
            .await
            .unwrap();
        session.send_message("wake one", None).await.unwrap();
        wait_for_slot_turns(&session, &port, 1, "lead-1").await;

        let notice = format!("📋 Task assigned to you (#{}): Do the work", task.id);
        session
            .send_agent_message_from_agent("worker-1", "lead-1", &notice, None, None)
            .await
            .unwrap();
        wait_for_slot_turns(&session, &port, 2, "lead-1").await;
        let second = port.contents()[1].clone();
        assert!(second.contains("## Current Task Board Summary"));
        assert!(
            second.contains("| ID | Subject | Status | Owner | Blocked By |"),
            "task notice must force the full board: {second}"
        );
        assert!(second.contains("## Task Execution Contract"));
        session.stop();
    }

    #[tokio::test]
    async fn context_reset_resends_role_prompt_and_full_task_board() {
        let (session, port) = start_board_session_with(0, None).await;
        session
            .task_board
            .create_task("t1", "Do the work", None, Some("lead-1"), &[])
            .await
            .unwrap();
        session.send_message("wake one", None).await.unwrap();
        wait_for_slot_turns(&session, &port, 1, "lead-1").await;

        session.scheduler().require_role_prompt("lead-1").await.unwrap();
        session.send_message("wake two", None).await.unwrap();
        wait_for_slot_turns(&session, &port, 2, "lead-1").await;
        let second = port.contents()[1].clone();
        assert!(
            second.contains("Team: \"Test Team\""),
            "context reset must re-inject the role prompt"
        );
        assert!(second.contains("## Current Task Board Summary"));
        assert!(
            second.contains("| ID | Subject | Status | Owner | Blocked By |"),
            "context reset must resend the full board"
        );
        assert!(!second.contains("Task board unchanged"));
        session.stop();
    }

    #[tokio::test]
    async fn failed_turn_start_does_not_commit_task_board_summary_cache() {
        let (session, port) = start_board_session_with(0, None).await;
        session.send_message("first wake", None).await.unwrap();
        wait_for_slot_turns(&session, &port, 1, "lead-1").await;
        assert!(port.contents()[0].contains("No tasks on the board."));

        session
            .task_board
            .create_task("t1", "Changed board task", None, Some("lead-1"), &[])
            .await
            .unwrap();
        port.fail_next(1);
        session.send_message("second wake", None).await.unwrap();
        wait_for_slot_turns(&session, &port, 3, "lead-1").await;
        let contents = port.contents();
        assert!(
            contents[1].contains("Changed board task"),
            "the failed attempt must request the changed board"
        );
        assert!(contents[2].contains("## Current Task Board Summary"));
        assert!(
            contents[2].contains("Changed board task"),
            "a failed start must not commit the pending cache: {}",
            contents[2]
        );
        assert!(!contents[2].contains("Task board unchanged"));

        session.send_message("third wake", None).await.unwrap();
        wait_for_slot_turns(&session, &port, 4, "lead-1").await;
        assert!(port.contents()[3].contains("Task board unchanged since your last wake"));
        session.stop();
    }

    #[tokio::test]
    async fn command_batch_does_not_consume_role_prompt_or_touch_task_board_cache() {
        let (session, port) = start_board_session_with(0, Some(Arc::new(CompactSlashPort))).await;
        session
            .task_board
            .create_task("t1", "Do the work", None, Some("lead-1"), &[])
            .await
            .unwrap();
        session.send_message("/compact", None).await.unwrap();
        wait_for_slot_turns(&session, &port, 1, "lead-1").await;
        let command_content = port.contents()[0].clone();
        assert_eq!(command_content.trim(), "/compact", "command turn must be sent bare");
        assert!(!command_content.contains("Current Task Board Summary"));

        session.send_message("real wake", None).await.unwrap();
        wait_for_slot_turns(&session, &port, 2, "lead-1").await;
        let wake_content = port.contents()[1].clone();
        assert!(
            wake_content.contains("Team: \"Test Team\""),
            "command must not consume the role prompt"
        );
        assert!(wake_content.contains("## Current Task Board Summary"));
        assert!(wake_content.contains("| ID | Subject | Status | Owner | Blocked By |"));
        session.stop();
    }

    #[tokio::test]
    async fn task_board_summary_cache_is_independent_per_slot() {
        let (session, port) = start_board_session_with(0, None).await;
        register_test_event_loop(&session, "worker-1");
        session
            .task_board
            .create_task("t1", "Lead task", None, Some("lead-1"), &[])
            .await
            .unwrap();

        session.send_message("lead wake", None).await.unwrap();
        wait_for_slot_turns(&session, &port, 1, "lead-1").await;
        assert!(port.contents()[0].contains("Lead task"));

        session
            .send_message_to_agent("worker-1", "worker wake", None)
            .await
            .unwrap();
        wait_for_slot_turns(&session, &port, 2, "worker-1").await;
        let worker_content = port.requests.lock().unwrap()[1].content.clone();
        assert!(worker_content.contains("## Current Task Board Summary"));
        assert!(worker_content.contains("| ID | Subject | Status | Owner | Blocked By |"));
        assert!(!worker_content.contains("Task board unchanged"));

        session.send_message("lead wake two", None).await.unwrap();
        wait_for_slot_turns(&session, &port, 3, "lead-1").await;
        assert!(port.contents()[2].contains("Task board unchanged since your last wake"));
        session.stop();
    }

    #[tokio::test]
    async fn command_batch_does_not_commit_stale_pending_task_board_summary() {
        let (session, port) = start_board_session_with(0, Some(Arc::new(CompactSlashPort))).await;
        session
            .task_board
            .create_task("t1", "Board stays visible", None, Some("lead-1"), &[])
            .await
            .unwrap();

        // BUG-071 (B): pre-start failures are retried from the same queued
        // intents with backoff and, after the independent limit (3), abandoned
        // without pausing the slot. Every attempt fails before `on_started`,
        // leaving the claimed full-board summary pending.
        port.fail_next(3);
        session.send_message("first wake", None).await.unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let slot = session.work_coordinator.slot_snapshot("lead-1");
            let idle_after_abandon = slot.as_ref().is_some_and(|slot| slot.state == SlotPhase::Idle);
            if port.request_count() >= 3 && idle_after_abandon {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for start retries to be abandoned; got {} requests",
                port.request_count()
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            session
                .work_coordinator
                .slot_snapshot("lead-1")
                .is_some_and(|slot| slot.state != SlotPhase::Paused),
            "BUG-071: exhausted start retries must not pause the slot"
        );
        assert!(
            session.scheduler().task_board_summary_cache("lead-1").await.is_none(),
            "failed starts must not commit the board summary"
        );

        session.send_message("/compact", None).await.unwrap();
        wait_for_slot_turns(&session, &port, 4, "lead-1").await;
        assert_eq!(port.contents()[3].trim(), "/compact");
        assert!(
            session.scheduler().task_board_summary_cache("lead-1").await.is_none(),
            "a bare command batch must not promote the stale pending board summary"
        );

        session.send_message("real wake", None).await.unwrap();
        wait_for_slot_turns(&session, &port, 5, "lead-1").await;
        let wake = port.contents()[4].clone();
        assert!(wake.contains("## Current Task Board Summary"));
        assert!(
            wake.contains("| ID | Subject | Status | Owner | Blocked By |"),
            "the first real wake after a command batch must resend the full board: {wake}"
        );
        assert!(wake.contains("Board stays visible"));
        assert!(!wake.contains("Task board unchanged"));
        session.stop();
    }

    #[tokio::test]
    async fn pure_idle_rows_settle_signals_without_any_turn_port_call() {
        let (session, port) = start_board_session_with(0, None).await;
        let lease = session
            .work_coordinator
            .acquire_enqueue(EnqueueRequest {
                slot_id: "lead-1".into(),
                role: TeamRunTargetRole::Lead,
                source: WorkSource::IdleNotification,
                binding: CausalBinding::SystemInitiated { inherit_from: None },
            })
            .unwrap();
        session.work_coordinator.commit_enqueue(&lease, None).unwrap();
        session
            .mailbox
            .write(
                "t1",
                "lead-1",
                "worker-1",
                MailboxMessageType::IdleNotification,
                "worker idle",
                Some("worker idle"),
            )
            .await
            .unwrap();

        let result = session.prepare_next_batch("lead-1").await.unwrap();
        let PrepareBatchResult::SettleSignals { intent_ids } = result else {
            panic!("pure idle rows plus a settle signal must settle the queued signals");
        };
        assert!(!intent_ids.is_empty());
        assert_eq!(
            port.request_count(),
            0,
            "idle rows and settle signals must never call the turn port"
        );
        assert!(
            session.mailbox.peek_unread("t1", "lead-1").await.unwrap().is_empty(),
            "idle rows must be acknowledged"
        );

        session.handle_signal_intents("lead-1", &intent_ids).await;
        let next = session.prepare_next_batch("lead-1").await.unwrap();
        assert!(
            matches!(next, PrepareBatchResult::Quiescent),
            "a settled idle slot must become quiescent"
        );
        assert_eq!(port.request_count(), 0);
        session.stop();
    }

    // -- BUG-071: delivery failure escalation, start retry backoff -----------

    #[derive(Clone)]
    enum ScriptedResponse {
        Completed,
        FailedOutcome {
            saw_tool_or_side_effect: bool,
        },
        ErrSkipped(String),
        ErrFailed(String),
        /// Calls `on_started` before returning a Failed error, exercising the
        /// `started_seen == true` error branch.
        ErrFailedAfterStart(String),
        /// Blocks inside `run_agent_turn` until `release` is notified, then
        /// returns a Failed error.
        BlockingErrFailed {
            reason: String,
            entered: Arc<tokio::sync::Notify>,
            release: Arc<tokio::sync::Notify>,
        },
    }

    struct ScriptedTurnPort {
        responses: Mutex<std::collections::VecDeque<ScriptedResponse>>,
        requests: Mutex<Vec<(crate::ports::AgentTurnRequest, std::time::Instant)>>,
        steer_flags: Mutex<std::collections::VecDeque<bool>>,
    }

    impl ScriptedTurnPort {
        fn new(responses: Vec<ScriptedResponse>) -> Self {
            Self {
                responses: Mutex::new(responses.into()),
                requests: Mutex::new(Vec::new()),
                steer_flags: Mutex::new(std::collections::VecDeque::new()),
            }
        }

        fn script_steers(&self, flags: Vec<bool>) {
            *self.steer_flags.lock().unwrap() = flags.into();
        }

        fn request_count(&self) -> usize {
            self.requests.lock().unwrap().len()
        }

        fn request_times(&self) -> Vec<std::time::Instant> {
            self.requests.lock().unwrap().iter().map(|(_, at)| *at).collect()
        }

        fn delivered_message_ids(&self) -> Vec<Vec<String>> {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .map(|(request, _)| match &request.source {
                    crate::ports::AgentTurnSource::Mailbox { unread_message_ids, .. } => unread_message_ids.clone(),
                    crate::ports::AgentTurnSource::AutoContinue => Vec::new(),
                })
                .collect()
        }
    }

    #[async_trait::async_trait]
    impl crate::ports::AgentTurnExecutionPort for ScriptedTurnPort {
        async fn run_agent_turn(
            &self,
            request: crate::ports::AgentTurnRequest,
        ) -> Result<crate::ports::AgentTurnOutcome, crate::ports::AgentTurnExecutionError> {
            let turn_index = {
                let mut requests = self.requests.lock().unwrap();
                requests.push((request.clone(), std::time::Instant::now()));
                requests.len()
            };
            let response = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(ScriptedResponse::Completed);
            match response {
                ScriptedResponse::ErrSkipped(reason) => Err(crate::ports::AgentTurnExecutionError::Skipped { reason }),
                ScriptedResponse::ErrFailed(reason) => Err(crate::ports::AgentTurnExecutionError::Failed { reason }),
                ScriptedResponse::ErrFailedAfterStart(reason) => {
                    let turn_id = format!("turn-scripted-{turn_index}");
                    if let Some(on_started) = request.on_started.as_ref() {
                        on_started(crate::ports::AgentTurnStarted {
                            team_run_id: request.team_run_id.clone(),
                            slot_id: request.slot_id.clone(),
                            role: request.role.clone(),
                            conversation_id: request.conversation_id.clone(),
                            turn_id,
                        })
                        .await;
                    }
                    Err(crate::ports::AgentTurnExecutionError::Failed { reason })
                }
                ScriptedResponse::BlockingErrFailed {
                    reason,
                    entered,
                    release,
                } => {
                    entered.notify_one();
                    release.notified().await;
                    Err(crate::ports::AgentTurnExecutionError::Failed { reason })
                }
                ScriptedResponse::Completed | ScriptedResponse::FailedOutcome { .. } => {
                    let turn_id = format!("turn-scripted-{turn_index}");
                    if let Some(on_started) = request.on_started.as_ref() {
                        on_started(crate::ports::AgentTurnStarted {
                            team_run_id: request.team_run_id.clone(),
                            slot_id: request.slot_id.clone(),
                            role: request.role.clone(),
                            conversation_id: request.conversation_id.clone(),
                            turn_id: turn_id.clone(),
                        })
                        .await;
                    }
                    let (status, saw_tool_or_side_effect) = match response {
                        ScriptedResponse::Completed => (crate::ports::AgentTurnStatus::Completed, false),
                        ScriptedResponse::FailedOutcome {
                            saw_tool_or_side_effect,
                        } => (crate::ports::AgentTurnStatus::Failed, saw_tool_or_side_effect),
                        _ => unreachable!(),
                    };
                    Ok(crate::ports::AgentTurnOutcome {
                        conversation_id: request.conversation_id,
                        turn_id,
                        status,
                        runtime: None,
                        saw_tool_or_side_effect,
                    })
                }
            }
        }

        async fn try_steer_turn(
            &self,
            _request: &crate::ports::AgentTurnRequest,
        ) -> Result<crate::ports::SteerTurnOutcome, crate::ports::AgentTurnExecutionError> {
            let steer = self.steer_flags.lock().unwrap().pop_front().unwrap_or(false);
            if steer {
                Ok(crate::ports::SteerTurnOutcome::Steered {
                    active_turn_id: "turn-steered".into(),
                    ack: crate::ports::SteerAck::Queued,
                })
            } else {
                Ok(crate::ports::SteerTurnOutcome::Unsupported)
            }
        }
    }

    fn scripted_retry_config(
        base_ms: u64,
        cap_ms: u64,
        max_start_attempts: u8,
    ) -> crate::event_loop::EventLoopRetryConfig {
        crate::event_loop::EventLoopRetryConfig {
            backoff_base: std::time::Duration::from_millis(base_ms),
            backoff_cap: std::time::Duration::from_millis(cap_ms),
            max_start_attempts,
        }
    }

    async fn start_scripted_session(
        responses: Vec<ScriptedResponse>,
        config: crate::event_loop::EventLoopRetryConfig,
    ) -> (Arc<TeamSession>, Arc<ScriptedTurnPort>, Arc<MockTeamRepo>) {
        let repo = Arc::new(MockTeamRepo::new());
        let repo_dyn: Arc<dyn ITeamRepository> = repo.clone();
        let port = Arc::new(ScriptedTurnPort::new(responses));
        let session = TeamSession::start(
            make_team(),
            repo_dyn,
            Arc::new(NullBroadcaster),
            backend_path(),
            empty_task_manager(),
            port.clone(),
            noop_cancellation_port(),
            noop_projection_store(),
            "user-test".into(),
            Weak::<TeamSessionService>::new(),
        )
        .await
        .unwrap();
        session.event_loops().set_retry_config(config);
        (Arc::new(session), port, repo)
    }

    async fn queue_message_to_worker(session: &Arc<TeamSession>, content: &str) -> String {
        session
            .mailbox
            .write("t1", "worker-1", "lead-1", MailboxMessageType::Message, content, None)
            .await
            .unwrap()
            .id
    }

    async fn wait_for_scripted_state(
        session: &Arc<TeamSession>,
        port: &ScriptedTurnPort,
        min_requests: usize,
        label: &str,
        condition: impl Fn(&Arc<TeamSession>, &ScriptedTurnPort) -> bool,
    ) {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if port.request_count() >= min_requests && condition(session, port) {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {label}; requests={}",
                port.request_count()
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    fn worker_not_paused(session: &Arc<TeamSession>) -> bool {
        session
            .work_coordinator
            .slot_snapshot("worker-1")
            .is_some_and(|slot| slot.state != SlotPhase::Paused)
    }

    #[tokio::test]
    async fn side_effect_turn_failure_abandons_without_retry_and_notifies_lead() {
        let (session, port, repo) = start_scripted_session(
            vec![ScriptedResponse::FailedOutcome {
                saw_tool_or_side_effect: true,
            }],
            scripted_retry_config(10, 20, 3),
        )
        .await;
        let message_id = queue_message_to_worker(&session, "do work").await;
        register_test_event_loop(&session, "worker-1");
        session.event_loops().notify("worker-1");

        wait_for_scripted_state(&session, &port, 1, "side-effect failure", |_, _| true).await;
        wait_for_scripted_state(&session, &port, 1, "side-effect mark read", |_, _| {
            message_read(&repo, &message_id)
        })
        .await;
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;

        assert_eq!(
            port.request_count(),
            1,
            "a failed turn that already produced side effects must not be retried"
        );
        assert!(
            message_read(&repo, &message_id),
            "abandoned message must be marked read"
        );
        assert!(
            worker_not_paused(&session),
            "side-effect failure must not pause the slot"
        );
        let intents = session.work_coordinator().intents_for_slot("worker-1");
        assert!(
            intents
                .iter()
                .all(|intent| !matches!(intent.state, crate::work_coordinator::WorkIntentState::Queued)),
            "no RecoveryDrain intent may be queued for an abandoned message: {intents:?}"
        );
        assert_eq!(
            session.work_coordinator().next("worker-1"),
            crate::work_coordinator::ReconcileDecision::Quiescent
        );

        let lead_unread: Vec<_> = session
            .mailbox
            .peek_unread("t1", "lead-1")
            .await
            .unwrap()
            .into_iter()
            .filter(|message| message.msg_type != MailboxMessageType::IdleNotification)
            .collect();
        assert_eq!(lead_unread.len(), 1, "lead must receive one escalation notice");
        let notice = &lead_unread[0];
        assert_eq!(notice.from_agent_id, "worker-1");
        assert!(notice.content.contains("worker-1"), "{}", notice.content);
        assert!(notice.content.contains(&message_id), "{}", notice.content);
        assert!(
            notice.content.contains("side effect") || notice.content.contains("side-effect"),
            "{}",
            notice.content
        );
        assert!(
            !notice.content.contains("was not executed"),
            "side-effect notice must not claim the work was not executed: {}",
            notice.content
        );
        let lead_intents = session.work_coordinator().intents_for_slot("lead-1");
        assert!(
            lead_intents
                .iter()
                .any(|intent| intent.source == WorkSource::DeliveryFailedAfterSideEffect),
            "lead wake must use DeliveryFailedAfterSideEffect: {lead_intents:?}"
        );
        session.stop();
    }

    #[tokio::test]
    async fn side_effect_failure_on_lead_only_warns_without_self_notice() {
        let (session, _port, _repo) = start_scripted_session(vec![], scripted_retry_config(10, 20, 3)).await;
        let before = session.mailbox.peek_unread("t1", "lead-1").await.unwrap().len();
        session
            .notify_leader_failed_after_side_effect("lead-1", &["m-1".into()], &[], "turn_failed_after_side_effect")
            .await
            .unwrap();
        assert_eq!(
            session.mailbox.peek_unread("t1", "lead-1").await.unwrap().len(),
            before,
            "the lead must not send itself a side-effect escalation notice"
        );
        session.stop();
    }

    #[tokio::test]
    async fn no_side_effect_failures_back_off_until_third_exhausts_and_pauses() {
        let (session, port, repo) = start_scripted_session(
            vec![
                ScriptedResponse::FailedOutcome {
                    saw_tool_or_side_effect: false,
                },
                ScriptedResponse::FailedOutcome {
                    saw_tool_or_side_effect: false,
                },
                ScriptedResponse::FailedOutcome {
                    saw_tool_or_side_effect: false,
                },
            ],
            scripted_retry_config(30, 200, 3),
        )
        .await;
        let message_id = queue_message_to_worker(&session, "retry me").await;
        register_test_event_loop(&session, "worker-1");
        session.event_loops().notify("worker-1");

        wait_for_scripted_state(&session, &port, 3, "third delivery failure", |s, _| {
            s.work_coordinator
                .slot_snapshot("worker-1")
                .is_some_and(|slot| slot.state == SlotPhase::Paused)
        })
        .await;
        wait_for_scripted_state(&session, &port, 3, "exhausted mark read", |_, _| {
            message_read(&repo, &message_id)
        })
        .await;

        let times = port.request_times();
        assert_eq!(times.len(), 3);
        let first_gap = times[1].saturating_duration_since(times[0]);
        let second_gap = times[2].saturating_duration_since(times[1]);
        assert!(
            first_gap >= std::time::Duration::from_millis(20),
            "first retry must wait for the 30ms backoff, got {first_gap:?}"
        );
        assert!(
            second_gap >= std::time::Duration::from_millis(40),
            "second retry must wait for the 60ms backoff, got {second_gap:?}"
        );
        assert_eq!(
            session.work_coordinator().slot_snapshot("worker-1").unwrap().state,
            SlotPhase::Paused
        );
        assert!(message_read(&repo, &message_id));
        let lead_unread: Vec<_> = session
            .mailbox
            .peek_unread("t1", "lead-1")
            .await
            .unwrap()
            .into_iter()
            .filter(|message| message.msg_type != MailboxMessageType::IdleNotification)
            .collect();
        assert_eq!(lead_unread.len(), 1);
        assert!(lead_unread[0].content.contains("paused"), "{}", lead_unread[0].content);

        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert_eq!(port.request_count(), 3, "an exhausted slot must not retry again");
        session.stop();
    }

    #[tokio::test]
    async fn busy_skips_retry_with_backoff_without_consuming_delivery_budget() {
        let (session, port, repo) = start_scripted_session(
            vec![
                ScriptedResponse::ErrSkipped("conversation c2 is already running".into()),
                ScriptedResponse::ErrSkipped("conversation runtime is shutting down".into()),
                ScriptedResponse::ErrSkipped("conversation c2 is being deleted".into()),
                ScriptedResponse::Completed,
            ],
            scripted_retry_config(10, 50, 5),
        )
        .await;
        let message_id = queue_message_to_worker(&session, "busy work").await;
        register_test_event_loop(&session, "worker-1");
        session.event_loops().notify("worker-1");

        wait_for_scripted_state(&session, &port, 4, "busy retries then success", |s, _| {
            message_read(&repo, &message_id)
                && s.work_coordinator
                    .slot_snapshot("worker-1")
                    .is_some_and(|slot| slot.state == SlotPhase::Idle)
        })
        .await;

        assert_eq!(port.request_count(), 4);
        let delivered = port.delivered_message_ids();
        for ids in &delivered {
            assert_eq!(ids, &vec![message_id.clone()], "every retry must deliver the same row");
        }
        let times = port.request_times();
        let first_gap = times[1].saturating_duration_since(times[0]);
        let second_gap = times[2].saturating_duration_since(times[1]);
        let third_gap = times[3].saturating_duration_since(times[2]);
        assert!(
            first_gap >= std::time::Duration::from_millis(7),
            "first gap {first_gap:?}"
        );
        assert!(
            second_gap >= std::time::Duration::from_millis(15),
            "second gap {second_gap:?}"
        );
        assert!(
            third_gap >= std::time::Duration::from_millis(30),
            "third gap {third_gap:?}"
        );
        assert!(worker_not_paused(&session));
        assert!(
            session
                .mailbox
                .peek_unread("t1", "lead-1")
                .await
                .unwrap()
                .into_iter()
                .all(|message| message.msg_type == MailboxMessageType::IdleNotification),
            "non-exhausted busy retries must not notify the lead"
        );
        session.stop();
    }

    #[tokio::test]
    async fn start_failures_abandon_after_independent_limit_without_pausing() {
        let (session, port, repo) = start_scripted_session(
            vec![
                ScriptedResponse::ErrFailed("spawn failed".into()),
                ScriptedResponse::ErrFailed("spawn failed".into()),
                ScriptedResponse::ErrFailed("spawn failed".into()),
            ],
            scripted_retry_config(10, 20, 3),
        )
        .await;
        let message_id = queue_message_to_worker(&session, "start me").await;
        register_test_event_loop(&session, "worker-1");
        session.event_loops().notify("worker-1");

        wait_for_scripted_state(&session, &port, 3, "start failures abandoned", |s, _| {
            message_read(&repo, &message_id) && worker_not_paused(s)
        })
        .await;
        tokio::time::sleep(std::time::Duration::from_millis(120)).await;
        assert_eq!(
            port.request_count(),
            3,
            "start retries must stop at the independent limit"
        );
        assert!(
            worker_not_paused(&session),
            "start-retry exhaustion must not pause the slot"
        );
        assert!(message_read(&repo, &message_id));

        let lead_unread: Vec<_> = session
            .mailbox
            .peek_unread("t1", "lead-1")
            .await
            .unwrap()
            .into_iter()
            .filter(|message| message.msg_type != MailboxMessageType::IdleNotification)
            .collect();
        assert_eq!(
            lead_unread.len(),
            1,
            "lead must be notified about abandoned start failures"
        );
        let notice = &lead_unread[0];
        assert!(notice.content.contains("could not start"), "{}", notice.content);
        assert!(notice.content.contains(&message_id), "{}", notice.content);
        assert!(notice.content.contains("not paused"), "{}", notice.content);
        assert!(notice.content.contains("delivery retry budget"), "{}", notice.content);

        // The slot was never paused and its delivery budget was not consumed:
        // a new message is processed normally.
        let next_message_id = queue_message_to_worker(&session, "next work").await;
        session.event_loops().notify("worker-1");
        wait_for_scripted_state(&session, &port, 4, "next message after abandonment", |s, _| {
            message_read(&repo, &next_message_id) && worker_not_paused(s)
        })
        .await;
        assert_eq!(port.request_count(), 4);
        session.stop();
    }

    /// P5-714 (BUG-071 I1): a steered batch must reset the per-slot start-retry
    /// counter so the next message gets its own independent start-retry budget.
    #[tokio::test]
    async fn steered_batch_resets_start_retry_attempts_for_next_message() {
        let (session, port, repo) = start_scripted_session(
            vec![
                ScriptedResponse::ErrSkipped("conversation is busy".into()),
                ScriptedResponse::ErrFailed("next message start failed".into()),
                ScriptedResponse::Completed,
            ],
            scripted_retry_config(10, 20, 2),
        )
        .await;
        port.script_steers(vec![false, true]);
        let first_id = queue_message_to_worker(&session, "steer me").await;
        register_test_event_loop(&session, "worker-1");
        session.event_loops().notify("worker-1");

        wait_for_scripted_state(&session, &port, 1, "steered batch completed", |_, _| {
            message_read(&repo, &first_id)
        })
        .await;

        let second_id = queue_message_to_worker(&session, "next message").await;
        session.event_loops().notify("worker-1");
        wait_for_scripted_state(&session, &port, 1, "second message handled", |_, _| {
            message_read(&repo, &second_id)
        })
        .await;
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;

        assert_eq!(
            port.request_count(),
            3,
            "a steered batch must reset the start-retry counter for the next message"
        );
        assert!(worker_not_paused(&session));
        let lead_unread: Vec<_> = session
            .mailbox
            .peek_unread("t1", "lead-1")
            .await
            .unwrap()
            .into_iter()
            .filter(|message| message.msg_type != MailboxMessageType::IdleNotification)
            .collect();
        assert!(
            lead_unread.is_empty(),
            "a fresh start-retry budget must not notify the lead: {lead_unread:?}"
        );
        session.stop();
    }

    /// P5-714 (BUG-071 I1): a turn that fails after `on_started` must reset the
    /// start-retry counter for the next delivery attempt of the same message.
    #[tokio::test]
    async fn started_seen_failure_resets_start_retry_attempts_for_next_delivery() {
        let (session, port, repo) = start_scripted_session(
            vec![
                ScriptedResponse::ErrSkipped("conversation is busy".into()),
                ScriptedResponse::ErrFailedAfterStart("failed after start".into()),
                ScriptedResponse::ErrFailed("pre-start failed".into()),
                ScriptedResponse::Completed,
            ],
            scripted_retry_config(10, 20, 2),
        )
        .await;
        let message_id = queue_message_to_worker(&session, "retry then fail after start").await;
        register_test_event_loop(&session, "worker-1");
        session.event_loops().notify("worker-1");

        wait_for_scripted_state(&session, &port, 1, "message read", |_, _| {
            message_read(&repo, &message_id)
        })
        .await;
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        assert_eq!(
            port.request_count(),
            4,
            "a started-then-failed turn must reset the start-retry counter for the next delivery"
        );
        assert!(message_read(&repo, &message_id));
        assert!(worker_not_paused(&session));
        let lead_unread: Vec<_> = session
            .mailbox
            .peek_unread("t1", "lead-1")
            .await
            .unwrap()
            .into_iter()
            .filter(|message| message.msg_type != MailboxMessageType::IdleNotification)
            .collect();
        assert!(
            lead_unread.is_empty(),
            "fresh start retries after a started failure must not notify the lead: {lead_unread:?}"
        );
        session.stop();
    }

    /// P5-714 (BUG-071 I1): a cancelled start failure must reset the start-retry
    /// counter so the replacement message starts with a fresh budget.
    #[tokio::test]
    async fn cancelled_start_failure_resets_start_retry_attempts_for_replacement() {
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let (session, port, repo) = start_scripted_session(
            vec![
                ScriptedResponse::ErrSkipped("conversation is busy".into()),
                ScriptedResponse::BlockingErrFailed {
                    reason: "cancelled start".into(),
                    entered: entered.clone(),
                    release: release.clone(),
                },
                ScriptedResponse::ErrFailed("replacement start failed".into()),
                ScriptedResponse::Completed,
            ],
            scripted_retry_config(10, 20, 2),
        )
        .await;
        let first_id = queue_message_to_worker(&session, "cancelled work").await;
        register_test_event_loop(&session, "worker-1");
        session.event_loops().notify("worker-1");

        tokio::time::timeout(std::time::Duration::from_secs(2), entered.notified())
            .await
            .expect("blocking start should be entered");
        let interrupted = session
            .interrupt_agent_from_user("worker-1", "replacement", None, None, TeamQueuedPolicy::Retain)
            .await
            .unwrap();
        let replacement_id = interrupted.message_id;
        release.notify_one();

        wait_for_scripted_state(&session, &port, 1, "replacement handled", |_, _| {
            message_read(&repo, &replacement_id)
        })
        .await;
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        assert_eq!(
            port.request_count(),
            4,
            "a cancelled start failure must reset the start-retry counter for the replacement"
        );
        assert!(message_read(&repo, &first_id));
        assert!(message_read(&repo, &replacement_id));
        assert!(worker_not_paused(&session));
        let lead_unread: Vec<_> = session
            .mailbox
            .peek_unread("t1", "lead-1")
            .await
            .unwrap()
            .into_iter()
            .filter(|message| message.msg_type != MailboxMessageType::IdleNotification)
            .collect();
        assert!(
            lead_unread.is_empty(),
            "fresh start retries for the replacement must not notify the lead: {lead_unread:?}"
        );
        session.stop();
    }

    // ─── REQ-027 option A: team-member mentions ──────────────────────────────

    /// Build a direct `TeamSession` over a shared in-memory repo so the
    /// mailbox rows can be inspected byte-for-byte.
    async fn start_repo_session() -> (Arc<TeamSession>, Arc<MockTeamRepo>) {
        let repo = Arc::new(MockTeamRepo::new());
        let repo_dyn: Arc<dyn ITeamRepository> = repo.clone();
        let session = TeamSession::start(
            make_team(),
            repo_dyn,
            Arc::new(NullBroadcaster),
            backend_path(),
            empty_task_manager(),
            noop_turn_port(),
            noop_cancellation_port(),
            noop_projection_store(),
            "user-test".into(),
            Weak::<TeamSessionService>::new(),
        )
        .await
        .unwrap();
        (Arc::new(session), repo)
    }

    #[tokio::test]
    async fn team_mentions_block_is_injected_into_mailbox_content() {
        let (session, repo) = start_repo_session().await;
        session
            .send_message_with_mentions("please ask w1", None, &["worker-1".to_owned()])
            .await
            .unwrap();

        let state = repo.state.lock().unwrap();
        assert_eq!(state.messages.len(), 1);
        let content = &state.messages[0].content;
        assert_eq!(state.messages[0].to_agent_id, "lead-1");
        assert!(
            content.starts_with("please ask w1\n\n[[AION_TEAM_MENTIONS]]\n"),
            "{content}"
        );
        assert!(
            content.lines().any(|line| line == "Worker\tworker-1\trole: teammate"),
            "{content}"
        );
        assert!(content.ends_with("[[/AION_TEAM_MENTIONS]]"), "{content}");
        assert!(content.contains("team_send_message"), "{content}");
        // The mention alone must never deliver anything to the mentioned member.
        assert!(
            state.messages.iter().all(|message| message.to_agent_id == "lead-1"),
            "mention must not write to the mentioned member's mailbox: {:?}",
            state.messages
        );
        drop(state);
        session.stop();
    }

    #[tokio::test]
    async fn team_mentions_duplicate_slots_are_listed_once() {
        let (session, repo) = start_repo_session().await;
        session
            .send_message_with_mentions(
                "hi",
                None,
                &["worker-1".to_owned(), " worker-1 ".to_owned(), "lead-1".to_owned()],
            )
            .await
            .unwrap();

        let state = repo.state.lock().unwrap();
        let content = &state.messages[0].content;
        assert_eq!(
            content
                .lines()
                .filter(|line| *line == "Worker\tworker-1\trole: teammate")
                .count(),
            1,
            "{content}"
        );
        assert_eq!(content.matches("[[AION_TEAM_MENTIONS]]").count(), 1, "{content}");
        assert_eq!(
            content
                .lines()
                .filter(|line| *line == "Lead\tlead-1\trole: lead")
                .count(),
            1,
            "{content}"
        );
        drop(state);
        session.stop();
    }

    #[tokio::test]
    async fn team_mentions_block_precedes_files_marker() {
        let (session, repo) = start_repo_session().await;
        session
            .send_message_with_mentions(
                "see file\n\n[[AION_FILES]]\n/tmp/a.png\n/tmp/b.png",
                None,
                &["worker-1".to_owned()],
            )
            .await
            .unwrap();

        let state = repo.state.lock().unwrap();
        let content = &state.messages[0].content;
        let mentions_pos = content.find("[[AION_TEAM_MENTIONS]]").expect("mentions block");
        let files_pos = content.find("[[AION_FILES]]").expect("files block");
        assert!(mentions_pos < files_pos, "{content}");
        let after_files = content.split_once("[[AION_FILES]]\n").unwrap().1;
        assert_eq!(after_files, "/tmp/a.png\n/tmp/b.png", "{content}");
        drop(state);
        session.stop();
    }

    #[tokio::test]
    async fn send_message_to_agent_with_mentions_injects_block_into_teammate_mailbox() {
        let (session, repo) = start_repo_session().await;
        session
            .send_message_to_agent_with_mentions("worker-1", "do X", None, &["lead-1".to_owned()])
            .await
            .unwrap();

        let state = repo.state.lock().unwrap();
        assert_eq!(state.messages.len(), 1);
        let message = &state.messages[0];
        assert_eq!(message.to_agent_id, "worker-1");
        assert!(
            message.content.starts_with("do X\n\n[[AION_TEAM_MENTIONS]]\n"),
            "{}",
            message.content
        );
        assert!(
            message.content.lines().any(|line| line == "Lead\tlead-1\trole: lead"),
            "{}",
            message.content
        );
        assert!(
            message.content.ends_with("[[/AION_TEAM_MENTIONS]]"),
            "{}",
            message.content
        );
        drop(state);
        session.stop();
    }

    #[tokio::test]
    async fn invalid_team_mentions_reject_before_mailbox_write() {
        let (session, repo) = start_repo_session().await;
        for bad in ["ghost", "", "   "] {
            let err = session
                .send_message_with_mentions("hi", None, &[bad.to_owned()])
                .await
                .unwrap_err();
            assert!(
                matches!(&err, TeamError::InvalidRequest(message) if message.contains("team mention slot_id")),
                "mentions [{bad:?}] must be rejected with InvalidRequest, got {err:?}"
            );
            assert!(
                repo.state.lock().unwrap().messages.is_empty(),
                "no mailbox row for {bad:?}"
            );
        }
        // Over-limit list is rejected before any slot lookup.
        let many: Vec<String> = (0..21).map(|i| format!("slot-{i}")).collect();
        let err = session.send_message_with_mentions("hi", None, &many).await.unwrap_err();
        assert!(
            matches!(&err, TeamError::InvalidRequest(message) if message.contains("at most 20 team mentions")),
            "got {err:?}"
        );
        assert!(repo.state.lock().unwrap().messages.is_empty());
        session.stop();
    }

    #[tokio::test]
    async fn empty_team_mentions_keeps_legacy_mailbox_bytes() {
        let (legacy_session, legacy_repo) = start_repo_session().await;
        legacy_session.send_message("plain hello", None).await.unwrap();
        let (mentions_session, mentions_repo) = start_repo_session().await;
        mentions_session
            .send_message_with_mentions("plain hello", None, &[])
            .await
            .unwrap();

        let legacy_content = legacy_repo.state.lock().unwrap().messages[0].content.clone();
        let mentions_content = mentions_repo.state.lock().unwrap().messages[0].content.clone();
        assert_eq!(mentions_content, legacy_content);
        assert_eq!(mentions_content, "plain hello");
        legacy_session.stop();
        mentions_session.stop();
    }

    #[tokio::test]
    async fn team_mentions_ignored_for_native_slash_command() {
        let (session, port) = start_board_session_with(0, Some(Arc::new(CompactSlashPort))).await;
        session
            .send_message_with_mentions("/compact", None, &["worker-1".to_owned()])
            .await
            .unwrap();
        wait_for_slot_turns(&session, &port, 1, "lead-1").await;
        assert_eq!(
            port.contents()[0],
            "/compact",
            "native slash command stays byte-identical; mentions are ignored"
        );
        session.stop();
    }

    #[tokio::test]
    async fn team_mentions_reach_the_wake_prompt() {
        let (session, port) = start_board_session_with(0, None).await;
        session
            .send_message_with_mentions("please ask w1", None, &["worker-1".to_owned()])
            .await
            .unwrap();
        wait_for_slot_turns(&session, &port, 1, "lead-1").await;
        let wake = port.contents()[0].clone();
        assert!(wake.contains("please ask w1"), "{wake}");
        assert!(wake.contains("[[AION_TEAM_MENTIONS]]"), "{wake}");
        assert!(
            wake.lines().any(|line| line == "Worker\tworker-1\trole: teammate"),
            "wake prompt carries the mentions block: {wake}"
        );
        session.stop();
    }
}
