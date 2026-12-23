use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use aionui_api_types::{TeamChildTurnPayload, TeamRunStatus};

use crate::events::{
    TEAM_CHILD_TURN_CANCELLED_EVENT, TEAM_CHILD_TURN_COMPLETED_EVENT, TEAM_CHILD_TURN_STARTED_EVENT,
    TEAM_CHILD_TURN_STEERED_EVENT,
};
use crate::mailbox::Mailbox;
use crate::ports::{
    AgentTurnExecutionError, AgentTurnExecutionPort, AgentTurnRequest, AgentTurnSource, AgentTurnStarted,
    AgentTurnStartedCallback, SteerTurnOutcome,
};
use crate::scheduler::TeammateManager;
use crate::session::{PrepareBatchResult, TaskExecutionVerdict, TeamSession, WakeInput};
use crate::team_run::target_role_for;
use crate::types::TeammateStatus;
use crate::work_coordinator::{BatchFailureResult, CommitResult, StartCommitResult, WorkBatch};
use crate::work_source::WorkSource;

/// BUG-071: exponent backoff (base * 2^(attempt-1), capped) and the
/// independent start-retry limit shared by Busy/skipped and pre-start Failed
/// turns. Kept in memory per slot; a process restart resets both counters.
#[derive(Debug, Clone, Copy)]
pub(crate) struct EventLoopRetryConfig {
    pub(crate) backoff_base: Duration,
    pub(crate) backoff_cap: Duration,
    pub(crate) max_start_attempts: u8,
}

pub(crate) const DEFAULT_MAX_TURN_START_ATTEMPTS: u8 = 3;
pub(crate) const DEFAULT_RETRY_BACKOFF_BASE: Duration = Duration::from_secs(1);
pub(crate) const DEFAULT_RETRY_BACKOFF_CAP: Duration = Duration::from_secs(30);

impl Default for EventLoopRetryConfig {
    fn default() -> Self {
        Self {
            backoff_base: DEFAULT_RETRY_BACKOFF_BASE,
            backoff_cap: DEFAULT_RETRY_BACKOFF_CAP,
            max_start_attempts: DEFAULT_MAX_TURN_START_ATTEMPTS,
        }
    }
}

pub struct EventLoopRegistry {
    notifiers: DashMap<String, Arc<Notify>>,
    handles: DashMap<String, JoinHandle<()>>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    shutdown_rx: tokio::sync::watch::Receiver<bool>,
    lifecycle: Mutex<bool>,
    retry_config: Mutex<EventLoopRetryConfig>,
    start_retry_attempts: DashMap<String, u8>,
    turn_failure_attempts: DashMap<String, u8>,
    pending_retries: DashMap<String, u64>,
    next_retry_seq: AtomicU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventLoopRegistrationError {
    Duplicate,
    Stopped,
}

impl Default for EventLoopRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl EventLoopRegistry {
    pub fn new() -> Self {
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        Self {
            notifiers: DashMap::new(),
            handles: DashMap::new(),
            shutdown_tx,
            shutdown_rx,
            lifecycle: Mutex::new(false),
            retry_config: Mutex::new(EventLoopRetryConfig::default()),
            start_retry_attempts: DashMap::new(),
            turn_failure_attempts: DashMap::new(),
            pending_retries: DashMap::new(),
            next_retry_seq: AtomicU64::new(0),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_retry_config(&self, config: EventLoopRetryConfig) {
        *self
            .retry_config
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = config;
    }

    pub(crate) fn retry_config(&self) -> EventLoopRetryConfig {
        *self
            .retry_config
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn retry_delay(&self, attempt: u8) -> Duration {
        let config = self.retry_config();
        let base_ms = config.backoff_base.as_millis() as u64;
        let cap_ms = config.backoff_cap.as_millis() as u64;
        let shift = attempt.saturating_sub(1).min(30) as u32;
        let delay = base_ms.saturating_mul(1u64 << shift).min(cap_ms);
        Duration::from_millis(delay.max(1))
    }

    pub(crate) fn record_start_retry(&self, slot_id: &str) -> u8 {
        let mut entry = self.start_retry_attempts.entry(slot_id.to_owned()).or_insert(0);
        *entry = entry.saturating_add(1);
        *entry
    }

    pub(crate) fn reset_start_retries(&self, slot_id: &str) {
        self.start_retry_attempts.remove(slot_id);
    }

    pub(crate) fn record_turn_failure(&self, slot_id: &str) -> u8 {
        let mut entry = self.turn_failure_attempts.entry(slot_id.to_owned()).or_insert(0);
        *entry = entry.saturating_add(1);
        *entry
    }

    pub(crate) fn reset_turn_failures(&self, slot_id: &str) {
        self.turn_failure_attempts.remove(slot_id);
    }

    /// Schedule one delayed `notify` for a slot. A pending timer for the same
    /// slot is deduplicated (keeps the earliest); a cancelled/removed slot's
    /// timer is ignored when it fires.
    pub(crate) fn schedule_slot_retry(self: &Arc<Self>, slot_id: &str, delay: Duration) -> bool {
        let seq = self.next_retry_seq.fetch_add(1, Ordering::SeqCst) + 1;
        match self.pending_retries.entry(slot_id.to_owned()) {
            Entry::Occupied(_) => {
                debug!(
                    slot_id,
                    "team scheduled retry wakeup already pending; keeping the existing timer"
                );
                return false;
            }
            Entry::Vacant(entry) => {
                entry.insert(seq);
            }
        }
        let weak = Arc::downgrade(self);
        let scheduled_slot = slot_id.to_owned();
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            let Some(registry) = weak.upgrade() else {
                return;
            };
            let fired = match registry.pending_retries.entry(scheduled_slot.clone()) {
                Entry::Occupied(entry) if *entry.get() == seq => {
                    entry.remove();
                    true
                }
                _ => false,
            };
            if fired {
                debug!(slot_id = %scheduled_slot, "team scheduled retry wakeup fired");
                registry.notify(&scheduled_slot);
            }
        });
        true
    }

    pub(crate) fn cancel_pending_retry(&self, slot_id: &str) {
        self.pending_retries.remove(slot_id);
    }

    /// BUG-192: whether a delayed start-retry wakeup is currently scheduled
    /// for `slot_id` (the slot is transiently backing off, not wedged).
    pub(crate) fn has_pending_retry(&self, slot_id: &str) -> bool {
        self.pending_retries.contains_key(slot_id)
    }

    pub fn has(&self, slot_id: &str) -> bool {
        self.notifiers.contains_key(slot_id)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.notifiers.len()
    }

    pub fn notify(&self, slot_id: &str) {
        if let Some(notify) = self.notifiers.get(slot_id) {
            notify.notify_one();
        }
    }

    pub fn spawn(&self, slot_id: &str, ctx: AgentLoopContext) -> Result<(), EventLoopRegistrationError> {
        let stopped = self.lock_lifecycle();
        if *stopped {
            return Err(EventLoopRegistrationError::Stopped);
        }
        let notify = Arc::new(Notify::new());
        match self.notifiers.entry(slot_id.to_owned()) {
            Entry::Occupied(_) => {
                debug!(
                    team_id = %ctx.team_id,
                    slot_id,
                    "agent event loop registration ignored because slot is already registered"
                );
                return Err(EventLoopRegistrationError::Duplicate);
            }
            Entry::Vacant(entry) => {
                entry.insert(notify.clone());
            }
        }
        let handle = tokio::spawn(run_event_loop(notify, self.shutdown_rx.clone(), ctx));
        self.handles.insert(slot_id.to_owned(), handle);
        Ok(())
    }

    pub fn remove(&self, slot_id: &str) {
        let _lifecycle = self.lock_lifecycle();
        self.notifiers.remove(slot_id);
        self.start_retry_attempts.remove(slot_id);
        self.turn_failure_attempts.remove(slot_id);
        self.pending_retries.remove(slot_id);
        if let Some((_, handle)) = self.handles.remove(slot_id) {
            handle.abort();
        }
    }

    pub fn shutdown(&self) {
        let mut stopped = self.lock_lifecycle();
        if *stopped {
            return;
        }
        *stopped = true;
        let _ = self.shutdown_tx.send(true);
        for entry in self.handles.iter() {
            entry.value().abort();
        }
        self.handles.clear();
        self.notifiers.clear();
        self.start_retry_attempts.clear();
        self.turn_failure_attempts.clear();
        self.pending_retries.clear();
    }

    fn lock_lifecycle(&self) -> MutexGuard<'_, bool> {
        self.lifecycle.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

pub struct AgentLoopContext {
    pub team_id: String,
    pub slot_id: String,
    pub user_id: String,
    pub session: Arc<TeamSession>,
    pub scheduler: Arc<TeammateManager>,
    pub mailbox: Arc<Mailbox>,
    pub turn_port: Arc<dyn AgentTurnExecutionPort>,
    pub registry: Arc<EventLoopRegistry>,
}

async fn run_event_loop(
    notify: Arc<Notify>,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
    ctx: AgentLoopContext,
) {
    info!(
        team_id = %ctx.team_id,
        slot_id = %ctx.slot_id,
        "agent event loop started"
    );
    loop {
        tokio::select! {
            biased;
            _ = shutdown_rx.wait_for(|stopped| *stopped) => return,
            _ = notify.notified() => {}
        }

        loop {
            if *shutdown_rx.borrow() {
                return;
            }
            match ctx.session.prepare_next_batch(&ctx.slot_id).await {
                Ok(PrepareBatchResult::Execute { batch, input }) => {
                    if execute_and_finalize(&ctx, *batch, input).await == ExecuteResult::WaitForSignal {
                        break;
                    }
                }
                Ok(PrepareBatchResult::SettleSignals { intent_ids }) => {
                    ctx.session.handle_signal_intents(&ctx.slot_id, &intent_ids).await;
                }
                Ok(
                    PrepareBatchResult::WaitingForCompletion
                    | PrepareBatchResult::Blocked
                    | PrepareBatchResult::Quiescent,
                ) => break,
                Err(error) => {
                    warn!(
                        team_id = %ctx.team_id,
                        slot_id = %ctx.slot_id,
                        error = %error,
                        "event loop reconcile failed"
                    );
                    break;
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExecuteResult {
    ContinueDraining,
    WaitForSignal,
}

async fn execute_and_finalize(ctx: &AgentLoopContext, batch: WorkBatch, input: WakeInput) -> ExecuteResult {
    ctx.registry.cancel_pending_retry(&ctx.slot_id);
    ctx.session.mirror_unread_to_conversation(&input).await;
    let _ = ctx
        .scheduler
        .set_status_with_reason(&ctx.slot_id, TeammateStatus::Working, "batch_start")
        .await;

    let files = input
        .unread
        .iter()
        .filter_map(|message| message.files.as_ref())
        .flatten()
        .cloned()
        .collect();
    let unread_message_ids = input
        .unread
        .iter()
        .map(|message| message.id.clone())
        .collect::<Vec<_>>();
    let started_seen = Arc::new(AtomicBool::new(false));
    let coordinator = ctx.session.work_coordinator().clone();
    let cancellation_port = ctx.session.cancellation_port().clone();
    let user_id = ctx.user_id.clone();
    let conversation_id = input.conversation_id.clone();
    let callback_batch = batch.clone();
    let callback_started = started_seen.clone();
    let callback_emitter = ctx.session.team_event_emitter();
    let callback_session = Arc::clone(&ctx.session);
    let on_started: AgentTurnStartedCallback = Arc::new(move |started: AgentTurnStarted| {
        let coordinator = coordinator.clone();
        let cancellation_port = cancellation_port.clone();
        let user_id = user_id.clone();
        let conversation_id = conversation_id.clone();
        let batch = callback_batch.clone();
        let callback_started = callback_started.clone();
        let emitter = callback_emitter.clone();
        let session = Arc::clone(&callback_session);
        Box::pin(async move {
            callback_started.store(true, Ordering::SeqCst);
            match coordinator.mark_started(&batch, &started.turn_id) {
                StartCommitResult::Accepted => {
                    // BUG-146: the wake payload actually reached the backend
                    // context; commit the task-board summary it carried so a
                    // failed start re-sends the board on retry. Command batches
                    // are sent bare and never carry a board section, so they
                    // must not promote a stale pending summary (P5-601).
                    if !batch.is_command {
                        session
                            .scheduler()
                            .commit_pending_task_board_summary(&batch.slot_id)
                            .await;
                    }
                    // Promote tasks bound to this batch only once the turn
                    // really started; a failed/foreign id is warned inside and
                    // never affects delivery.
                    session
                        .start_bound_tasks(&batch.task_ids, aionui_common::now_ms())
                        .await;
                    if let Some(team_run_id) = started.team_run_id {
                        emitter.broadcast_child_turn(
                            TEAM_CHILD_TURN_STARTED_EVENT,
                            TeamChildTurnPayload {
                                team_id: emitter.team_id().to_owned(),
                                team_run_id,
                                slot_id: started.slot_id,
                                role: started.role,
                                conversation_id: started.conversation_id,
                                turn_id: started.turn_id,
                                status: TeamRunStatus::Running,
                                message_ids: batch.mailbox_message_ids.clone(),
                                task_ids: batch.task_ids.clone(),
                                reason: None,
                                replacement_message_id: None,
                            },
                        );
                    }
                }
                StartCommitResult::CancelImmediately => {
                    let interrupt = coordinator.take_interrupt_metadata(&batch.batch_id);
                    if let Err(error) = cancellation_port
                        .cancel_agent_turn(&user_id, &conversation_id, &started.turn_id)
                        .await
                    {
                        warn!(
                            slot_id = %batch.slot_id,
                            batch_id = %batch.batch_id,
                            turn_id = %started.turn_id,
                            error = %error,
                            "late-start team batch cancellation failed"
                        );
                    }
                    coordinator.cancel_batch(&batch, "late_start_cancelled");
                    if let Some(team_run_id) = started.team_run_id {
                        emitter.broadcast_child_turn(
                            TEAM_CHILD_TURN_CANCELLED_EVENT,
                            TeamChildTurnPayload {
                                team_id: emitter.team_id().to_owned(),
                                team_run_id,
                                slot_id: started.slot_id,
                                role: started.role,
                                conversation_id: started.conversation_id,
                                turn_id: started.turn_id,
                                status: TeamRunStatus::Cancelled,
                                message_ids: batch.mailbox_message_ids.clone(),
                                task_ids: batch.task_ids.clone(),
                                reason: interrupt.as_ref().and_then(|metadata| metadata.reason.clone()),
                                replacement_message_id: interrupt.map(|metadata| metadata.replacement_message_id),
                            },
                        );
                    }
                }
                StartCommitResult::StaleOwner => {}
            }
        })
    });
    let request = AgentTurnRequest {
        team_run_id: batch.team_run_ids.first().cloned(),
        team_id: ctx.team_id.clone(),
        slot_id: ctx.slot_id.clone(),
        role: target_role_for(input.agent_role),
        conversation_id: input.conversation_id.clone(),
        user_id: ctx.user_id.clone(),
        content: input.first_message,
        files,
        source: if batch.is_auto_continue {
            AgentTurnSource::AutoContinue
        } else {
            AgentTurnSource::Mailbox {
                unread_count: unread_message_ids.len(),
                unread_message_ids,
            }
        },
        on_started: Some(on_started),
    };

    // BUG-046: if the target conversation already has a running turn, fold this
    // batch into it instead of opening a new one. Only `Steered` short-circuits;
    // every other outcome (no active turn / unsupported backend / pending card /
    // turn-ended race) falls through to the normal turn path below.
    match ctx.turn_port.try_steer_turn(&request).await {
        Ok(SteerTurnOutcome::Steered { active_turn_id, ack }) => {
            let completion = ctx.session.work_coordinator().complete_batch_with_ack(&batch);
            let committed = completion.commit_result == CommitResult::Committed;
            if committed {
                mark_message_ids_read(ctx, &batch, &completion.ack_message_ids).await;
            } else {
                // An interrupt replaced this batch while the steer was in
                // flight: the messages were already cancelled/acked by the
                // interrupt path, so a steered child-turn event would lie.
                warn!(
                    team_id = %ctx.team_id,
                    slot_id = %ctx.slot_id,
                    batch_id = %batch.batch_id,
                    active_turn_id = %active_turn_id,
                    "steered batch lost ownership before ack; skipping child-turn event"
                );
            }
            if committed {
                let emitter = ctx.session.team_event_emitter();
                for team_run_id in &batch.team_run_ids {
                    emitter.broadcast_child_turn(
                        TEAM_CHILD_TURN_STEERED_EVENT,
                        TeamChildTurnPayload {
                            team_id: ctx.team_id.clone(),
                            team_run_id: team_run_id.clone(),
                            slot_id: ctx.slot_id.clone(),
                            role: target_role_for(input.agent_role),
                            conversation_id: request.conversation_id.clone(),
                            turn_id: active_turn_id.clone(),
                            status: TeamRunStatus::Steered,
                            message_ids: batch.mailbox_message_ids.clone(),
                            task_ids: batch.task_ids.clone(),
                            reason: None,
                            replacement_message_id: None,
                        },
                    );
                }
            }
            // P5-251 (BUG-086): do NOT report Idle here — the batch just folded
            // into a turn that is still running. Settle the display when that
            // turn's terminal ends (probe flips), reason `reconcile`.
            ctx.scheduler
                .spawn_idle_reconcile(ctx.slot_id.clone(), input.conversation_id.clone());
            // P5-714 (BUG-071 I1): the batch is retired here; clear the per-slot
            // retry counters so the next message does not inherit this budget.
            ctx.registry.reset_start_retries(&ctx.slot_id);
            ctx.registry.reset_turn_failures(&ctx.slot_id);
            info!(
                team_id = %ctx.team_id,
                slot_id = %ctx.slot_id,
                batch_id = %batch.batch_id,
                active_turn_id = %active_turn_id,
                ack = ?ack,
                message_count = batch.mailbox_message_ids.len(),
                "team mailbox batch steered into the active turn"
            );
            finalize_scheduler_turn(ctx).await;
            return ExecuteResult::ContinueDraining;
        }
        Ok(_) => {
            debug!(
                team_id = %ctx.team_id,
                slot_id = %ctx.slot_id,
                batch_id = %batch.batch_id,
                "team batch has no steerable active turn; opening a normal turn"
            );
        }
        Err(error) => {
            warn!(
                team_id = %ctx.team_id,
                slot_id = %ctx.slot_id,
                batch_id = %batch.batch_id,
                error = %error,
                "team steer attempt failed; falling back to a normal turn"
            );
        }
    }

    let outcome = match ctx.turn_port.run_agent_turn(request).await {
        Ok(outcome) => {
            ctx.registry.reset_start_retries(&ctx.slot_id);
            outcome
        }
        Err(error) => {
            if ctx.session.work_coordinator().is_batch_cancelled(&batch) {
                // The turn never reached `mark_started`, so neither the interrupting
                // caller (it had no turn_id) nor the late-start callback claimed this
                // batch's interrupt metadata. Drain it here or it stays in the
                // coordinator for the rest of the session. There is no turn_id to
                // hang a child-turn event on, so the reason is logged instead.
                if let Some(metadata) = ctx.session.work_coordinator().take_interrupt_metadata(&batch.batch_id) {
                    info!(
                        team_id = %ctx.team_id,
                        slot_id = %ctx.slot_id,
                        batch_id = %batch.batch_id,
                        replacement_message_id = %metadata.replacement_message_id,
                        has_reason = metadata.reason.is_some(),
                        "interrupted team batch never started; interrupt metadata drained without a child-turn event"
                    );
                }
                ctx.registry.reset_start_retries(&ctx.slot_id);
                ctx.registry.reset_turn_failures(&ctx.slot_id);
                let _ = ctx
                    .scheduler
                    .set_status_with_reason(&ctx.slot_id, TeammateStatus::Idle, "cancelled")
                    .await;
                finalize_scheduler_turn(ctx).await;
                return ExecuteResult::ContinueDraining;
            }
            if started_seen.load(Ordering::SeqCst) {
                // The turn already started before the error surfaced: it is not a
                // pre-start failure, so keep the historical delivery-failure path
                // rather than risking a duplicate replay through `retry_start`.
                warn!(
                    team_id = %ctx.team_id,
                    slot_id = %ctx.slot_id,
                    batch_id = %batch.batch_id,
                    error = %error,
                    "agent turn failed after start"
                );
                let failure = ctx.session.work_coordinator().fail_batch(&batch, "turn_start_failed");
                finalize_failed_delivery(ctx, &batch, &failure).await;
                // P5-714 (BUG-071 I1): this batch is retired; the next delivery
                // attempt starts with a fresh start-retry budget.
                ctx.registry.reset_start_retries(&ctx.slot_id);
                ctx.registry.reset_turn_failures(&ctx.slot_id);
                let _ = ctx
                    .scheduler
                    .set_status_with_reason(&ctx.slot_id, TeammateStatus::Error, "turn_start_failed")
                    .await;
                return ExecuteResult::ContinueDraining;
            }
            // BUG-071 (B): pre-start failures (all Busy/Skipped reasons and a
            // failed turn start) do not consume the delivery retry budget. They
            // are retried from the same queued intents after an independent
            // backoff, bounded by their own per-slot attempt counter.
            let skipped = matches!(&error, AgentTurnExecutionError::Skipped { .. });
            let classification = if skipped {
                "turn_start_skipped"
            } else {
                "turn_start_failed"
            };
            warn!(
                team_id = %ctx.team_id,
                slot_id = %ctx.slot_id,
                batch_id = %batch.batch_id,
                classification,
                error = %error,
                "agent turn start failed"
            );
            let attempts = ctx.registry.record_start_retry(&ctx.slot_id);
            if attempts >= ctx.registry.retry_config().max_start_attempts {
                let abandoned = ctx
                    .session
                    .work_coordinator()
                    .abandon_batch(&batch, "turn_start_failed");
                if abandoned.commit_result == CommitResult::Committed {
                    mark_message_ids_read(ctx, &batch, &batch.mailbox_message_ids).await;
                    info!(
                        team_id = %ctx.team_id,
                        slot_id = %ctx.slot_id,
                        batch_id = %batch.batch_id,
                        attempts,
                        message_count = batch.mailbox_message_ids.len(),
                        "team batch start retries exhausted; messages abandoned without pausing slot"
                    );
                    if let Err(error) = ctx
                        .session
                        .notify_leader_start_retries_exhausted(
                            &ctx.slot_id,
                            &batch.mailbox_message_ids,
                            &batch.task_ids,
                            attempts,
                        )
                        .await
                    {
                        warn!(
                            team_id = %ctx.team_id,
                            slot_id = %ctx.slot_id,
                            batch_id = %batch.batch_id,
                            error = %error,
                            "team start retry exhaustion notice to lead failed"
                        );
                    }
                }
                ctx.registry.reset_start_retries(&ctx.slot_id);
                ctx.registry.reset_turn_failures(&ctx.slot_id);
                let _ = ctx
                    .scheduler
                    .set_status_with_reason(&ctx.slot_id, TeammateStatus::Error, "turn_start_failed")
                    .await;
                return ExecuteResult::ContinueDraining;
            }
            match ctx.session.work_coordinator().retry_start(&batch, classification) {
                CommitResult::Committed => {
                    let delay = ctx.registry.retry_delay(attempts);
                    ctx.registry.schedule_slot_retry(&ctx.slot_id, delay);
                    let (status, reason) = if skipped {
                        (TeammateStatus::Idle, "start_skip")
                    } else {
                        (TeammateStatus::Error, "turn_start_failed")
                    };
                    let _ = ctx.scheduler.set_status_with_reason(&ctx.slot_id, status, reason).await;
                    info!(
                        team_id = %ctx.team_id,
                        slot_id = %ctx.slot_id,
                        batch_id = %batch.batch_id,
                        attempts,
                        delay_ms = delay.as_millis() as u64,
                        classification,
                        "team batch turn start will retry after backoff"
                    );
                    return ExecuteResult::WaitForSignal;
                }
                CommitResult::StaleOwner | CommitResult::Rejected => {
                    warn!(
                        team_id = %ctx.team_id,
                        slot_id = %ctx.slot_id,
                        batch_id = %batch.batch_id,
                        "team batch start retry lost ownership; abandoning without pause"
                    );
                    let abandoned = ctx
                        .session
                        .work_coordinator()
                        .abandon_batch(&batch, "turn_start_failed");
                    if abandoned.commit_result == CommitResult::Committed {
                        mark_message_ids_read(ctx, &batch, &batch.mailbox_message_ids).await;
                        if let Err(error) = ctx
                            .session
                            .notify_leader_start_retries_exhausted(
                                &ctx.slot_id,
                                &batch.mailbox_message_ids,
                                &batch.task_ids,
                                attempts,
                            )
                            .await
                        {
                            warn!(
                                team_id = %ctx.team_id,
                                slot_id = %ctx.slot_id,
                                batch_id = %batch.batch_id,
                                error = %error,
                                "team start retry exhaustion notice to lead failed"
                            );
                        }
                    }
                    ctx.registry.reset_start_retries(&ctx.slot_id);
                    ctx.registry.reset_turn_failures(&ctx.slot_id);
                    let _ = ctx
                        .scheduler
                        .set_status_with_reason(&ctx.slot_id, TeammateStatus::Error, "turn_start_failed")
                        .await;
                    return ExecuteResult::WaitForSignal;
                }
            }
        }
    };

    let mut wait_for_signal = false;
    let (terminal_status, terminal_team_run_ids) = if ctx.session.work_coordinator().is_batch_cancelled(&batch) {
        ctx.registry.reset_turn_failures(&ctx.slot_id);
        let _ = ctx
            .scheduler
            .set_status_with_reason(&ctx.slot_id, TeammateStatus::Idle, "cancelled")
            .await;
        (None, batch.team_run_ids.clone())
    } else if outcome.status.is_success() {
        ctx.registry.reset_turn_failures(&ctx.slot_id);
        // BUG-048: a task-assigned notice must not be acknowledged just because
        // the turn started and finished. If the model only replied, re-deliver
        // the same mailbox row once; if it used tools but never updated the task
        // (a legitimate read-only reply), or the retry is already spent, leave
        // the decision to the lead.
        let verdicts = ctx
            .session
            .task_execution_verdicts(&batch, outcome.saw_tool_or_side_effect)
            .await;
        let retry_message_ids: HashSet<&str> = verdicts
            .iter()
            .filter_map(|verdict| match verdict {
                TaskExecutionVerdict::Retry { message_id, .. } => Some(message_id.as_str()),
                TaskExecutionVerdict::Escalate { .. } => None,
            })
            .collect();

        let completion = ctx.session.work_coordinator().complete_batch_with_ack(&batch);
        if completion.commit_result == CommitResult::Committed {
            let ack_ids = crate::session::ack_ids_excluding(&completion.ack_message_ids, &retry_message_ids);
            mark_message_ids_read(ctx, &batch, &ack_ids).await;

            for verdict in &verdicts {
                match verdict {
                    TaskExecutionVerdict::Retry { message_id, task_id } => {
                        ctx.session.mark_task_execution_retried(task_id);
                        ctx.registry.notify(&ctx.slot_id);
                        info!(
                            team_id = %ctx.team_id,
                            slot_id = %ctx.slot_id,
                            batch_id = %batch.batch_id,
                            message_id,
                            task_id,
                            "BUG-048: task notice replied without execution; re-delivering once"
                        );
                    }
                    TaskExecutionVerdict::Escalate {
                        message_id,
                        task_id,
                        reason,
                    } => {
                        if let Err(error) = ctx
                            .session
                            .notify_leader_task_not_executed(&ctx.slot_id, message_id, task_id, reason)
                            .await
                        {
                            warn!(
                                team_id = %ctx.team_id,
                                slot_id = %ctx.slot_id,
                                message_id,
                                task_id,
                                error = %error,
                                "BUG-048: failed to notify the lead about an unexecuted task"
                            );
                        }
                    }
                }
            }
        }
        (
            (completion.commit_result == CommitResult::Committed).then_some(TeamRunStatus::Completed),
            completion.team_run_ids,
        )
    } else if outcome.saw_tool_or_side_effect {
        // BUG-071 (A): the turn already produced output or side effects. Do not
        // replay the same prompt; retire the batch without touching the delivery
        // retry budget or pausing the slot, and escalate to the lead.
        let abandoned = ctx
            .session
            .work_coordinator()
            .abandon_batch(&batch, "turn_failed_after_side_effect");
        let committed = abandoned.commit_result == CommitResult::Committed;
        if committed {
            mark_message_ids_read(ctx, &batch, &batch.mailbox_message_ids).await;
            info!(
                team_id = %ctx.team_id,
                slot_id = %ctx.slot_id,
                batch_id = %batch.batch_id,
                message_count = batch.mailbox_message_ids.len(),
                classification = "turn_failed_after_side_effect",
                "team batch abandoned after side-effecting turn failure"
            );
            if let Err(error) = ctx
                .session
                .notify_leader_failed_after_side_effect(
                    &ctx.slot_id,
                    &batch.mailbox_message_ids,
                    &batch.task_ids,
                    "turn_failed_after_side_effect",
                )
                .await
            {
                warn!(
                    team_id = %ctx.team_id,
                    slot_id = %ctx.slot_id,
                    batch_id = %batch.batch_id,
                    error = %error,
                    "team side-effect failure notice to lead failed"
                );
            }
        }
        ctx.registry.reset_turn_failures(&ctx.slot_id);
        let _ = ctx
            .scheduler
            .set_status_with_reason(&ctx.slot_id, TeammateStatus::Error, "turn_failed")
            .await;
        (committed.then_some(TeamRunStatus::Failed), batch.team_run_ids.clone())
    } else {
        // BUG-071 (C): genuine no-side-effect turn failure keeps the 3-attempt
        // delivery budget and exhaustion pause, but backs off between retries
        // instead of immediately re-running the same message in one drain.
        let failure = ctx.session.work_coordinator().fail_batch(&batch, "turn_failed");
        finalize_failed_delivery(ctx, &batch, &failure).await;
        let _ = ctx
            .scheduler
            .set_status_with_reason(&ctx.slot_id, TeammateStatus::Error, "turn_failed")
            .await;
        let committed = failure.commit_result == CommitResult::Committed;
        let exhausted = !failure.exhausted_message_ids.is_empty();
        if committed && !exhausted {
            let attempts = ctx.registry.record_turn_failure(&ctx.slot_id);
            let delay = ctx.registry.retry_delay(attempts);
            ctx.registry.schedule_slot_retry(&ctx.slot_id, delay);
            info!(
                team_id = %ctx.team_id,
                slot_id = %ctx.slot_id,
                batch_id = %batch.batch_id,
                attempts,
                delay_ms = delay.as_millis() as u64,
                "team batch delivery failure will retry after backoff"
            );
            wait_for_signal = true;
        } else if committed {
            ctx.registry.reset_turn_failures(&ctx.slot_id);
        }
        (committed.then_some(TeamRunStatus::Failed), batch.team_run_ids.clone())
    };
    if let Some(status) = terminal_status {
        let emitter = ctx.session.team_event_emitter();
        for team_run_id in &terminal_team_run_ids {
            emitter.broadcast_child_turn(
                TEAM_CHILD_TURN_COMPLETED_EVENT,
                TeamChildTurnPayload {
                    team_id: ctx.team_id.clone(),
                    team_run_id: team_run_id.clone(),
                    slot_id: ctx.slot_id.clone(),
                    role: target_role_for(input.agent_role),
                    conversation_id: outcome.conversation_id.clone(),
                    turn_id: outcome.turn_id.clone(),
                    status: status.clone(),
                    message_ids: batch.mailbox_message_ids.clone(),
                    task_ids: batch.task_ids.clone(),
                    reason: None,
                    replacement_message_id: None,
                },
            );
        }
    }

    finalize_scheduler_turn(ctx).await;
    // REQ-055: wake the autonomy watchdog after every finished batch so a
    // terminal lead turn is evaluated immediately (and the 30s tick is only a
    // fallback). Error terminals stop auto-continue; auto-continue terminals
    // drive progress accounting.
    let was_lead = input.agent_role == crate::types::TeammateRole::Lead;
    if was_lead {
        ctx.session
            .record_autonomy_turn_terminal(crate::autonomy::AutonomyTurnTerminal {
                slot_id_was_lead: true,
                is_error: !outcome.status.is_success(),
                was_auto_continue: batch.is_auto_continue,
            });
    }
    if wait_for_signal {
        ExecuteResult::WaitForSignal
    } else {
        ExecuteResult::ContinueDraining
    }
}

async fn finalize_scheduler_turn(ctx: &AgentLoopContext) {
    match ctx.scheduler.finalize_turn(&ctx.slot_id).await {
        Ok(Some(wake_target)) if wake_target != ctx.slot_id => {
            if let Err(error) = ctx
                .session
                .enqueue_leader_settle_signal(&wake_target, WorkSource::IdleNotification)
                .await
            {
                warn!(
                    team_id = %ctx.team_id,
                    slot_id = %ctx.slot_id,
                    wake_target,
                    error = %error,
                    "leader settle signal enqueue failed"
                );
            }
        }
        Ok(_) => {}
        Err(error) => warn!(
            team_id = %ctx.team_id,
            slot_id = %ctx.slot_id,
            error = %error,
            "scheduler turn finalization failed"
        ),
    }
}

async fn finalize_failed_delivery(ctx: &AgentLoopContext, batch: &WorkBatch, failure: &BatchFailureResult) {
    if failure.exhausted_message_ids.is_empty() {
        return;
    }
    warn!(
        team_id = %ctx.team_id,
        slot_id = %ctx.slot_id,
        batch_id = %batch.batch_id,
        exhausted_message_count = failure.exhausted_message_ids.len(),
        "team batch delivery retry limit reached; messages abandoned and slot paused"
    );
    mark_message_ids_read(ctx, batch, &failure.exhausted_message_ids).await;
    // The slot is now paused and only a user or lead intervention can resume it,
    // so the lead has to hear about it or it will wait on a teammate forever.
    if let Err(error) = ctx
        .session
        .notify_leader_delivery_exhausted(&ctx.slot_id, failure.exhausted_message_ids.len())
        .await
    {
        warn!(
            team_id = %ctx.team_id,
            slot_id = %ctx.slot_id,
            batch_id = %batch.batch_id,
            error = %error,
            "team delivery exhaustion notice to lead failed"
        );
    }
}

async fn mark_message_ids_read(ctx: &AgentLoopContext, batch: &WorkBatch, message_ids: &[String]) {
    if message_ids.is_empty() {
        return;
    }
    match ctx.mailbox.mark_read_batch(&ctx.team_id, message_ids).await {
        Ok(()) => debug!(
            team_id = %ctx.team_id,
            slot_id = %ctx.slot_id,
            batch_id = %batch.batch_id,
            ack_count = message_ids.len(),
            "team batch mailbox messages marked read"
        ),
        Err(error) => warn!(
            team_id = %ctx.team_id,
            slot_id = %ctx.slot_id,
            batch_id = %batch.batch_id,
            error = %error,
            "team batch mailbox terminal mark-read failed"
        ),
    }
}

#[cfg(test)]
mod registry_lifecycle_tests {
    use std::sync::{Arc, mpsc};
    use std::time::Duration;

    use super::EventLoopRegistry;

    #[tokio::test]
    async fn has_pending_retry_tracks_scheduled_wakeup() {
        let registry = Arc::new(EventLoopRegistry::new());
        assert!(!registry.has_pending_retry("worker-1"));
        assert!(registry.schedule_slot_retry("worker-1", Duration::from_secs(30)));
        assert!(registry.has_pending_retry("worker-1"));
        registry.cancel_pending_retry("worker-1");
        assert!(!registry.has_pending_retry("worker-1"));
    }

    #[test]
    fn remove_waits_for_in_progress_registration_lifecycle() {
        let registry = Arc::new(EventLoopRegistry::new());
        let lifecycle = registry.lock_lifecycle();
        let (calling_tx, calling_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let worker = Arc::clone(&registry);
        let thread = std::thread::spawn(move || {
            calling_tx.send(()).unwrap();
            worker.remove("worker-1");
            done_tx.send(()).unwrap();
        });
        calling_rx.recv().unwrap();
        assert!(done_rx.recv_timeout(Duration::from_millis(50)).is_err());
        drop(lifecycle);
        done_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        thread.join().unwrap();
    }
}
