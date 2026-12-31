//! Solo conversation-scoped explicit Goal (REQ-055 Phase 2, 2A).
//!
//! Owns the Goal HTTP operations, the persisted state-machine driver, the
//! auto-continue watchdog and the completion/no-progress evaluation. Pure
//! transitions live in [`state`], prompt/marker handling in [`prompt`] and the
//! working-evidence hash in [`fingerprint`].

pub(crate) mod fingerprint;
pub(crate) mod prompt;
pub(crate) mod state;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use aionui_api_types::{
    AutonomyStopReason, ConversationGoalDto, ConversationGoalStateResponse, ConversationGoalStatus,
    CreateOrUpdateConversationGoalRequest, DeleteConversationGoalResponse, GOAL_EVENT_CONTINUED,
    GOAL_EVENT_STATE_CHANGED, GOAL_EVENT_STOPPED, GoalContinuedPayload, GoalStateChangedPayload, GoalStoppedPayload,
    WebSocketMessage,
};
use aionui_common::constants::is_channel_conversation;
use aionui_common::{ConversationStatus, ErrorChain, now_ms};
use aionui_db::models::ConversationRow;
use aionui_db::{ConversationGoalRow, IConversationGoalRepository};
use tracing::{info, warn};

use crate::error::ConversationError;
use crate::goal::fingerprint::goal_progress_fingerprint;
use crate::goal::state::{
    PAUSE_REASON_USER_CANCEL, PAUSE_REASON_USER_STOP, ProgressOutcome, STATUS_ACTIVE, STATUS_COMPLETED,
};
use crate::service::ConversationService;
use crate::turn_delivery::SendOrigin;
use crate::{ConversationAgentTurnRequest, ConversationAgentTurnStarted, ConversationAgentTurnStatus};

/// Default cadence of the Goal watchdog tick.
pub const GOAL_TICK_INTERVAL_DEFAULT_MS: u64 = 30_000;
/// Minimum spacing between auto-continue schedules (matches team Phase 1).
pub const GOAL_MIN_CONTINUE_INTERVAL_DEFAULT_MS: u64 = 30_000;

/// Maximum accepted Goal text / done criteria lengths (characters).
pub const GOAL_TEXT_MAX_CHARS: usize = 2000;
pub const GOAL_DONE_CRITERIA_MAX_CHARS: usize = 1000;

/// A turn terminal observed in memory, waiting for the watchdog to evaluate it.
#[derive(Debug, Clone)]
pub(crate) struct GoalPendingTerminal {
    pub epoch: i64,
    pub turn_id: String,
    pub origin: SendOrigin,
    pub failed: bool,
}

/// Handle stored on the service to stop the spawned watchdog.
pub(crate) struct GoalWatchdogHandle {
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    join: tokio::task::JoinHandle<()>,
}

impl ConversationService {
    fn goal_store(&self) -> Option<Arc<dyn IConversationGoalRepository>> {
        self.goal_repo.read().ok().and_then(|guard| guard.clone())
    }

    /// Registers the Goal repository; absent → Goal API returns `goal: null`
    /// and the watchdog stays dormant.
    pub fn with_goal_repo(&self, repo: Arc<dyn IConversationGoalRepository>) {
        if let Ok(mut guard) = self.goal_repo.write() {
            *guard = Some(repo);
        }
    }

    /// Test hook: shrink the watchdog tick interval.
    pub fn with_goal_tick_interval_ms(&self, ms: u64) {
        self.goal_tick_interval_ms.store(ms, Ordering::SeqCst);
    }

    /// Test hook: shrink or disable the minimum continue interval.
    pub fn with_goal_min_continue_interval_ms(&self, ms: u64) {
        self.goal_min_continue_interval_ms.store(ms, Ordering::SeqCst);
    }

    fn clear_goal_pending(&self, conversation_id: &str) {
        if let Ok(mut pending) = self.goal_pending.lock() {
            pending.remove(conversation_id);
        }
    }

    fn goal_inflight_generation(&self, conversation_id: &str) -> Option<u64> {
        self.goal_inflight
            .lock()
            .ok()
            .and_then(|inflight| inflight.get(conversation_id).copied())
    }

    fn mark_goal_inflight(&self, conversation_id: &str) -> u64 {
        let generation = self.goal_inflight_seq.fetch_add(1, Ordering::SeqCst) + 1;
        if let Ok(mut inflight) = self.goal_inflight.lock() {
            inflight.insert(conversation_id.to_owned(), generation);
        }
        generation
    }

    fn clear_goal_inflight(&self, conversation_id: &str, generation: u64) {
        if let Ok(mut inflight) = self.goal_inflight.lock()
            && inflight.get(conversation_id).copied() == Some(generation)
        {
            inflight.remove(conversation_id);
        }
    }

    fn goal_unsupported_reason(row: &ConversationRow) -> Option<&'static str> {
        if crate::service::team_id_from_extra(&row.extra).is_some() {
            return Some("team-owned conversations do not support Goal");
        }
        if is_channel_conversation(row.source.as_deref(), row.channel_chat_id.as_deref()) {
            return Some("channel conversations do not support Goal");
        }
        if crate::service::parse_agent_type_from_row(row).is_some_and(|agent_type| agent_type.is_deprecated_runtime()) {
            return Some("archived conversations do not support Goal");
        }
        None
    }

    async fn goal_owned_conversation(
        &self,
        user_id: &str,
        conversation_id: &str,
    ) -> Result<ConversationRow, ConversationError> {
        let row = self
            .conversation_repo()
            .get(user_id, conversation_id)
            .await?
            .ok_or_else(|| ConversationError::NotFound {
                id: conversation_id.to_owned(),
            })?;
        if let Some(reason) = Self::goal_unsupported_reason(&row) {
            return Err(ConversationError::GoalUnsupported {
                reason: reason.to_owned(),
            });
        }
        Ok(row)
    }

    fn goal_dto(row: &ConversationGoalRow) -> ConversationGoalDto {
        ConversationGoalDto {
            conversation_id: row.conversation_id.clone(),
            text: row.text.clone(),
            done_criteria: row.done_criteria.clone(),
            status: ConversationGoalStatus::parse(&row.status).unwrap_or(ConversationGoalStatus::Active),
            pause_reason: row.pause_reason.clone(),
            last_stop_reason: row.last_stop_reason.as_deref().and_then(AutonomyStopReason::parse),
            turns_used: u32::try_from(row.turns_used).unwrap_or(u32::MAX),
            wall_clock_started_at: row.wall_clock_started_at,
            no_progress_count: u32::try_from(row.no_progress_count).unwrap_or(u32::MAX),
            last_continue_at: row.last_continue_at,
            budget: state::goal_budget(),
            epoch: u64::try_from(row.epoch).unwrap_or(0),
            created_at: row.created_at,
            updated_at: row.updated_at,
            completed_at: row.completed_at,
        }
    }

    fn broadcast_goal_state(&self, user_id: &str, conversation_id: &str, row: Option<&ConversationGoalRow>) {
        let payload = GoalStateChangedPayload {
            user_id: user_id.to_owned(),
            conversation_id: conversation_id.to_owned(),
            goal: row.map(Self::goal_dto),
        };
        let data = serde_json::to_value(payload).unwrap_or_else(|_| serde_json::json!({}));
        self.broadcaster()
            .broadcast(WebSocketMessage::new(GOAL_EVENT_STATE_CHANGED, data));
    }

    fn broadcast_goal_continued(
        &self,
        user_id: &str,
        conversation_id: &str,
        epoch: i64,
        turns_used: i64,
        max_turns: u32,
        continued_at: i64,
    ) {
        let payload = GoalContinuedPayload {
            user_id: user_id.to_owned(),
            conversation_id: conversation_id.to_owned(),
            epoch: u64::try_from(epoch).unwrap_or(0),
            turn_id: None,
            turns_used: u32::try_from(turns_used).unwrap_or(u32::MAX),
            max_turns,
            origin: SendOrigin::AutoContinue.as_wire_str().to_owned(),
            continued_at,
        };
        let data = serde_json::to_value(payload).unwrap_or_else(|_| serde_json::json!({}));
        self.broadcaster()
            .broadcast(WebSocketMessage::new(GOAL_EVENT_CONTINUED, data));
    }

    fn broadcast_goal_stopped(
        &self,
        user_id: &str,
        conversation_id: &str,
        row: &ConversationGoalRow,
        reason: AutonomyStopReason,
        stopped_at: i64,
    ) {
        let payload = GoalStoppedPayload {
            user_id: user_id.to_owned(),
            conversation_id: conversation_id.to_owned(),
            epoch: u64::try_from(row.epoch).unwrap_or(0),
            reason,
            turns_used: u32::try_from(row.turns_used).unwrap_or(u32::MAX),
            max_turns: state::goal_budget().max_turns,
            stopped_at,
        };
        let data = serde_json::to_value(payload).unwrap_or_else(|_| serde_json::json!({}));
        self.broadcaster()
            .broadcast(WebSocketMessage::new(GOAL_EVENT_STOPPED, data));
    }

    async fn save_goal_row(&self, user_id: &str, row: &ConversationGoalRow) -> bool {
        let Some(store) = self.goal_store() else {
            return false;
        };
        match store.upsert(user_id, row).await {
            Ok(true) => true,
            Ok(false) => {
                warn!(
                    conversation_id = %row.conversation_id,
                    "goal state save skipped: conversation is not owned by user"
                );
                false
            }
            Err(error) => {
                warn!(
                    conversation_id = %row.conversation_id,
                    error = %ErrorChain(&error),
                    "goal state save failed"
                );
                false
            }
        }
    }

    async fn save_and_emit_goal_stop(
        &self,
        user_id: &str,
        conversation_id: &str,
        row: &ConversationGoalRow,
        reason: AutonomyStopReason,
        now: i64,
    ) {
        if !self.save_goal_row(user_id, row).await {
            return;
        }
        info!(
            conversation_id,
            reason = reason.as_str(),
            turns_used = row.turns_used,
            "goal stopped"
        );
        self.broadcast_goal_stopped(user_id, conversation_id, row, reason, now);
        self.broadcast_goal_state(user_id, conversation_id, Some(row));
    }

    // ── HTTP API ────────────────────────────────────────────────────────────

    /// `GET /api/conversations/{id}/goal`.
    pub async fn goal_state(
        &self,
        user_id: &str,
        conversation_id: &str,
    ) -> Result<ConversationGoalStateResponse, ConversationError> {
        self.goal_owned_conversation(user_id, conversation_id).await?;
        let row = match self.goal_store() {
            Some(store) => store.get(user_id, conversation_id).await.map_err(goal_db_error)?,
            None => None,
        };
        Ok(ConversationGoalStateResponse {
            conversation_id: conversation_id.to_owned(),
            goal: row.as_ref().map(Self::goal_dto),
        })
    }

    /// `PUT /api/conversations/{id}/goal`: create or edit the Goal; a fresh
    /// budget epoch starts immediately and an idle conversation schedules its
    /// first auto-continue turn right away.
    pub async fn put_goal(
        &self,
        user_id: &str,
        conversation_id: &str,
        request: CreateOrUpdateConversationGoalRequest,
    ) -> Result<ConversationGoalStateResponse, ConversationError> {
        let text = request.text.trim();
        if text.is_empty() {
            return Err(ConversationError::GoalInvalidInput {
                reason: "Goal text must not be empty".to_owned(),
            });
        }
        if text.chars().count() > GOAL_TEXT_MAX_CHARS {
            return Err(ConversationError::GoalInvalidInput {
                reason: format!("Goal text must be at most {GOAL_TEXT_MAX_CHARS} characters"),
            });
        }
        let done_criteria = request
            .done_criteria
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty());
        if done_criteria.is_some_and(|value| value.chars().count() > GOAL_DONE_CRITERIA_MAX_CHARS) {
            return Err(ConversationError::GoalInvalidInput {
                reason: format!("Goal done criteria must be at most {GOAL_DONE_CRITERIA_MAX_CHARS} characters"),
            });
        }
        self.goal_owned_conversation(user_id, conversation_id).await?;
        let store = self
            .goal_store()
            .ok_or_else(|| ConversationError::internal("Goal repository is not configured"))?;
        let existing = store.get(user_id, conversation_id).await.map_err(goal_db_error)?;
        let now = now_ms();
        let row = state::apply_put(existing.as_ref(), user_id, conversation_id, text, done_criteria, now);
        if !self.save_goal_row(user_id, &row).await {
            return Err(ConversationError::internal("Failed to persist Goal"));
        }
        self.broadcast_goal_state(user_id, conversation_id, Some(&row));
        self.goal_notify.notify_waiters();
        Ok(ConversationGoalStateResponse {
            conversation_id: conversation_id.to_owned(),
            goal: Some(Self::goal_dto(&row)),
        })
    }

    /// `POST /api/conversations/{id}/goal/stop`: stop continuation without
    /// cancelling an in-flight turn.
    pub async fn stop_goal(
        &self,
        user_id: &str,
        conversation_id: &str,
    ) -> Result<ConversationGoalStateResponse, ConversationError> {
        self.goal_owned_conversation(user_id, conversation_id).await?;
        let store = self
            .goal_store()
            .ok_or_else(|| ConversationError::internal("Goal repository is not configured"))?;
        let Some(row) = store.get(user_id, conversation_id).await.map_err(goal_db_error)? else {
            return Err(ConversationError::GoalNotFound);
        };
        if row.status == STATUS_COMPLETED {
            return Err(ConversationError::GoalInvalidState {
                reason: "a completed Goal cannot be stopped; create a new Goal or delete it".to_owned(),
            });
        }
        if row.status != STATUS_ACTIVE {
            return Ok(ConversationGoalStateResponse {
                conversation_id: conversation_id.to_owned(),
                goal: Some(Self::goal_dto(&row)),
            });
        }
        let now = now_ms();
        let paused = state::apply_pause(&row, PAUSE_REASON_USER_STOP, now);
        if self.save_goal_row(user_id, &paused).await {
            info!(conversation_id, "goal paused by user stop");
            self.broadcast_goal_stopped(user_id, conversation_id, &paused, AutonomyStopReason::UserStop, now);
            self.broadcast_goal_state(user_id, conversation_id, Some(&paused));
        }
        self.clear_goal_pending(conversation_id);
        Ok(ConversationGoalStateResponse {
            conversation_id: conversation_id.to_owned(),
            goal: Some(Self::goal_dto(&paused)),
        })
    }

    /// `POST /api/conversations/{id}/goal/resume`: paused/stopped Goals resume
    /// with a fresh budget epoch.
    pub async fn resume_goal(
        &self,
        user_id: &str,
        conversation_id: &str,
    ) -> Result<ConversationGoalStateResponse, ConversationError> {
        self.goal_owned_conversation(user_id, conversation_id).await?;
        let store = self
            .goal_store()
            .ok_or_else(|| ConversationError::internal("Goal repository is not configured"))?;
        let Some(row) = store.get(user_id, conversation_id).await.map_err(goal_db_error)? else {
            return Err(ConversationError::GoalNotFound);
        };
        if row.status == STATUS_COMPLETED {
            return Err(ConversationError::GoalInvalidState {
                reason: "a completed Goal cannot be resumed; create a new Goal".to_owned(),
            });
        }
        if row.status == STATUS_ACTIVE {
            return Ok(ConversationGoalStateResponse {
                conversation_id: conversation_id.to_owned(),
                goal: Some(Self::goal_dto(&row)),
            });
        }
        let now = now_ms();
        let Some(resumed) = state::apply_resume(&row, now) else {
            return Err(ConversationError::GoalInvalidState {
                reason: format!("Goal status '{}' cannot be resumed", row.status),
            });
        };
        if !self.save_goal_row(user_id, &resumed).await {
            return Err(ConversationError::internal("Failed to persist Goal"));
        }
        self.clear_goal_pending(conversation_id);
        self.broadcast_goal_state(user_id, conversation_id, Some(&resumed));
        self.goal_notify.notify_waiters();
        Ok(ConversationGoalStateResponse {
            conversation_id: conversation_id.to_owned(),
            goal: Some(Self::goal_dto(&resumed)),
        })
    }

    /// `DELETE /api/conversations/{id}/goal`.
    pub async fn delete_goal(
        &self,
        user_id: &str,
        conversation_id: &str,
    ) -> Result<DeleteConversationGoalResponse, ConversationError> {
        self.goal_owned_conversation(user_id, conversation_id).await?;
        let deleted = match self.goal_store() {
            Some(store) => store.delete(user_id, conversation_id).await.map_err(goal_db_error)?,
            None => false,
        };
        self.clear_goal_pending(conversation_id);
        if deleted {
            self.broadcast_goal_state(user_id, conversation_id, None);
        }
        Ok(DeleteConversationGoalResponse { deleted })
    }

    // ── Hooks from send / cancel / turn completion ──────────────────────────

    /// Ordinary (visible, REST-origin) user message: clear pause/stop and open
    /// a fresh budget epoch. Failures are logged, never block the send.
    pub(crate) async fn note_user_message_for_goal(&self, user_id: &str, conversation_id: &str) {
        let Some(store) = self.goal_store() else {
            return;
        };
        let row = match store.get(user_id, conversation_id).await {
            Ok(Some(row)) => row,
            Ok(None) => return,
            Err(error) => {
                warn!(
                    conversation_id,
                    error = %ErrorChain(&error),
                    "goal read failed for user message reset"
                );
                return;
            }
        };
        let Some(updated) = state::apply_user_message(&row, now_ms()) else {
            return;
        };
        if self.save_goal_row(user_id, &updated).await {
            info!(
                conversation_id,
                epoch = updated.epoch,
                "goal budget epoch reset by user message"
            );
            self.broadcast_goal_state(user_id, conversation_id, Some(&updated));
            self.goal_notify.notify_waiters();
        }
    }

    /// User cancelled a conversation turn: an active Goal pauses as
    /// `user_cancel`.
    pub(crate) async fn pause_goal_for_cancel(&self, user_id: &str, conversation_id: &str) {
        let Some(store) = self.goal_store() else {
            return;
        };
        let row = match store.get(user_id, conversation_id).await {
            Ok(Some(row)) if row.status == STATUS_ACTIVE => row,
            _ => return,
        };
        let now = now_ms();
        let paused = state::apply_pause(&row, PAUSE_REASON_USER_CANCEL, now);
        if self.save_goal_row(user_id, &paused).await {
            info!(conversation_id, "goal paused by conversation cancel");
            self.broadcast_goal_stopped(user_id, conversation_id, &paused, AutonomyStopReason::UserCancel, now);
            self.broadcast_goal_state(user_id, conversation_id, Some(&paused));
        }
        self.clear_goal_pending(conversation_id);
    }

    /// Turn-terminal observer called from the orchestrator / early failure
    /// path. Records a pending terminal and wakes the watchdog.
    pub(crate) async fn goal_on_turn_terminal(
        &self,
        user_id: &str,
        conversation_id: &str,
        turn_id: &str,
        origin: SendOrigin,
        hidden: bool,
        failed: bool,
    ) {
        let relevant = match origin {
            SendOrigin::AutoContinue => true,
            SendOrigin::Rest if !hidden => true,
            _ => false,
        };
        if !relevant {
            return;
        }
        let Some(store) = self.goal_store() else {
            return;
        };
        let Ok(Some(row)) = store.get(user_id, conversation_id).await else {
            return;
        };
        if row.status != STATUS_ACTIVE {
            return;
        }
        let epoch = if matches!(origin, SendOrigin::AutoContinue) {
            self.goal_turn_epochs
                .lock()
                .ok()
                .and_then(|mut epochs| epochs.remove(turn_id))
                .unwrap_or(row.epoch)
        } else {
            row.epoch
        };
        if matches!(origin, SendOrigin::AutoContinue) && row.pending_auto_turn_id.as_deref() != Some(turn_id) {
            // Stale auto turn from an older epoch (edited/reset Goal).
            return;
        }
        if let Ok(mut pending) = self.goal_pending.lock() {
            pending.insert(
                conversation_id.to_owned(),
                GoalPendingTerminal {
                    epoch,
                    turn_id: turn_id.to_owned(),
                    origin,
                    failed,
                },
            );
        }
        self.goal_notify.notify_waiters();
    }

    async fn note_goal_auto_turn_started(&self, user_id: &str, conversation_id: &str, turn_id: &str, epoch: i64) {
        if let Ok(mut epochs) = self.goal_turn_epochs.lock() {
            epochs.insert(turn_id.to_owned(), epoch);
        }
        let Some(store) = self.goal_store() else {
            return;
        };
        let Ok(Some(row)) = store.get(user_id, conversation_id).await else {
            return;
        };
        if row.epoch != epoch || row.status != STATUS_ACTIVE {
            return;
        }
        let mut next = row;
        next.pending_auto_turn_id = Some(turn_id.to_owned());
        next.updated_at = now_ms();
        self.save_goal_row(user_id, &next).await;
    }

    // ── Watchdog / evaluation ───────────────────────────────────────────────

    /// Starts the Goal watchdog loop once (no-op without a repository).
    pub fn start_goal_watchdog(&self) {
        if self.goal_store().is_none() {
            return;
        }
        let Ok(mut guard) = self.goal_watchdog.lock() else {
            return;
        };
        if guard.is_some() {
            return;
        }
        let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
        let service = self.clone();
        let join = tokio::spawn(async move {
            let tick_ms = service.goal_tick_interval_ms.load(Ordering::SeqCst).max(20);
            let mut interval = tokio::time::interval(Duration::from_millis(tick_ms));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = interval.tick() => {}
                    _ = service.goal_notify.notified() => {}
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                }
                service.evaluate_goals_once().await;
            }
        });
        *guard = Some(GoalWatchdogHandle { shutdown_tx, join });
    }

    /// Stops the Goal watchdog if running.
    pub fn stop_goal_watchdog(&self) {
        if let Ok(mut guard) = self.goal_watchdog.lock()
            && let Some(handle) = guard.take()
        {
            let _ = handle.shutdown_tx.send(true);
            handle.join.abort();
        }
    }

    /// Startup recovery: revalidates active Goals, settles any pending auto
    /// turn that died with the previous process and stops expired wall clocks.
    pub async fn recover_goals_on_startup(&self) {
        let Some(store) = self.goal_store() else {
            return;
        };
        let rows = match store.list_active_ids().await {
            Ok(rows) => rows,
            Err(error) => {
                warn!(error = %ErrorChain(&error), "goal startup recovery skipped: list failed");
                return;
            }
        };
        for (user_id, conversation_id) in rows {
            let Ok(Some(row)) = store.get(&user_id, &conversation_id).await else {
                continue;
            };
            let Ok(Some(conversation)) = self.conversation_repo().get(&user_id, &conversation_id).await else {
                continue;
            };
            if let Some(reason) = Self::goal_unsupported_reason(&conversation) {
                warn!(
                    conversation_id,
                    reason, "goal startup recovery skipped unsupported conversation"
                );
                continue;
            }
            let now = now_ms();
            let mut row = row;
            let has_live_turn = self.runtime_state().active_turn_id_for(&conversation_id).is_some()
                || self
                    .task_manager()
                    .get_task(&conversation_id)
                    .and_then(|task| task.status())
                    .is_some_and(|status| status == ConversationStatus::Running);
            if let Some(pending_turn_id) = row.pending_auto_turn_id.clone()
                && !has_live_turn
            {
                row.last_terminal_turn_id = Some(pending_turn_id);
                row.pending_auto_turn_id = None;
                let completed = self
                    .conversation_repo()
                    .goal_latest_assistant_text(&user_id, &conversation_id)
                    .await
                    .ok()
                    .flatten()
                    .as_deref()
                    .is_some_and(prompt::has_goal_complete_marker);
                if completed {
                    row = state::apply_completed(&row, now);
                    info!(conversation_id, "goal recovered as completed after restart");
                } else {
                    let fp = self.current_goal_fingerprint(&user_id, &conversation_id).await;
                    let (next, outcome) = state::apply_progress(&row, &fp, state::goal_budget().max_no_progress, now);
                    row = next;
                    if matches!(
                        outcome,
                        ProgressOutcome::NoProgress {
                            reached_budget: true,
                            ..
                        }
                    ) {
                        row = state::apply_stopped(&row, "no_progress", now);
                    }
                    info!(
                        conversation_id,
                        no_progress_count = row.no_progress_count,
                        "goal recovery evaluated pending auto turn"
                    );
                }
                row.updated_at = now;
                let _ = self.save_goal_row(&user_id, &row).await;
            }
            if row.status == STATUS_ACTIVE && state::wall_clock_expired(&row, state::goal_budget(), now) {
                let stopped = state::apply_stopped(&row, "max_wall_clock", now);
                let _ = self.save_goal_row(&user_id, &stopped).await;
                info!(conversation_id, "goal recovered as stopped: wall clock expired");
            }
        }
        self.goal_notify.notify_waiters();
    }

    /// Runs one evaluation pass over every active Goal.
    pub async fn evaluate_goals_once(&self) {
        let Some(store) = self.goal_store() else {
            return;
        };
        let rows = match store.list_active_ids().await {
            Ok(rows) => rows,
            Err(error) => {
                warn!(error = %ErrorChain(&error), "goal evaluation skipped: list failed");
                return;
            }
        };
        for (user_id, conversation_id) in rows {
            self.evaluate_goal_conversation(&user_id, &conversation_id).await;
        }
    }

    async fn current_goal_fingerprint(&self, user_id: &str, conversation_id: &str) -> String {
        let evidence = self
            .conversation_repo()
            .goal_progress_evidence(user_id, conversation_id)
            .await
            .unwrap_or_default();
        goal_progress_fingerprint(&evidence)
    }

    fn goal_busy_reason(&self, conversation_id: &str) -> Option<&'static str> {
        if self.runtime_state().active_turn_id_for(conversation_id).is_some() {
            return Some("active_turn");
        }
        let task = self.task_manager().get_task(conversation_id)?;
        if task.status() == Some(ConversationStatus::Running) {
            return Some("running_turn");
        }
        if task.live_background_tasks() > 0 {
            return Some("live_background");
        }
        if !task.get_confirmations().is_empty() {
            return Some("pending_confirmation");
        }
        if task.internal_busy() {
            return Some("internal_busy");
        }
        None
    }

    async fn evaluate_goal_conversation(&self, user_id: &str, conversation_id: &str) {
        let Some(store) = self.goal_store() else {
            return;
        };
        let Ok(Some(mut row)) = store.get(user_id, conversation_id).await else {
            self.clear_goal_pending(conversation_id);
            return;
        };
        if row.status != STATUS_ACTIVE {
            self.clear_goal_pending(conversation_id);
            return;
        }

        // 1. Evaluate a pending terminal, deduplicated by turn id and epoch.
        let pending = self
            .goal_pending
            .lock()
            .ok()
            .and_then(|mut map| map.remove(conversation_id));
        if let Some(terminal) = pending
            && terminal.epoch == row.epoch
            && row.last_terminal_turn_id.as_deref() != Some(terminal.turn_id.as_str())
        {
            let is_auto = matches!(terminal.origin, SendOrigin::AutoContinue);
            let pending_matches = row.pending_auto_turn_id.as_deref() == Some(terminal.turn_id.as_str());
            if !is_auto || pending_matches {
                let now = now_ms();
                row.last_terminal_turn_id = Some(terminal.turn_id.clone());
                if pending_matches {
                    row.pending_auto_turn_id = None;
                }
                if terminal.failed {
                    row.updated_at = now;
                    let stopped = state::apply_stopped(&row, AutonomyStopReason::ErrorTerminal.as_str(), now);
                    self.save_and_emit_goal_stop(
                        user_id,
                        conversation_id,
                        &stopped,
                        AutonomyStopReason::ErrorTerminal,
                        now,
                    )
                    .await;
                    return;
                }
                let completed = self
                    .conversation_repo()
                    .goal_latest_assistant_text(user_id, conversation_id)
                    .await
                    .ok()
                    .flatten()
                    .as_deref()
                    .is_some_and(prompt::has_goal_complete_marker);
                if completed {
                    let completed_row = state::apply_completed(&row, now);
                    self.save_and_emit_goal_stop(
                        user_id,
                        conversation_id,
                        &completed_row,
                        AutonomyStopReason::GoalComplete,
                        now,
                    )
                    .await;
                    return;
                }
                if is_auto {
                    let fp = self.current_goal_fingerprint(user_id, conversation_id).await;
                    let (next, outcome) = state::apply_progress(&row, &fp, state::goal_budget().max_no_progress, now);
                    row = next;
                    if matches!(
                        outcome,
                        ProgressOutcome::NoProgress {
                            reached_budget: true,
                            ..
                        }
                    ) {
                        let stopped = state::apply_stopped(&row, AutonomyStopReason::NoProgress.as_str(), now);
                        self.save_and_emit_goal_stop(
                            user_id,
                            conversation_id,
                            &stopped,
                            AutonomyStopReason::NoProgress,
                            now,
                        )
                        .await;
                        return;
                    }
                }
                row.updated_at = now;
                if self.save_goal_row(user_id, &row).await {
                    self.broadcast_goal_state(user_id, conversation_id, Some(&row));
                }
            }
        }

        // 2. Schedule the next auto-continue turn when allowed.
        if self.goal_inflight_generation(conversation_id).is_some() {
            return;
        }
        let Ok(Some(conversation)) = self.conversation_repo().get(user_id, conversation_id).await else {
            return;
        };
        if let Some(reason) = Self::goal_unsupported_reason(&conversation) {
            warn!(
                conversation_id,
                reason, "goal scheduling skipped unsupported conversation"
            );
            return;
        }
        if row.pending_auto_turn_id.is_some() {
            return;
        }
        let now = now_ms();
        let budget = state::goal_budget();
        if state::wall_clock_expired(&row, budget, now) {
            let stopped = state::apply_stopped(&row, AutonomyStopReason::MaxWallClock.as_str(), now);
            self.save_and_emit_goal_stop(
                user_id,
                conversation_id,
                &stopped,
                AutonomyStopReason::MaxWallClock,
                now,
            )
            .await;
            return;
        }
        if let Some(reason) = self.goal_busy_reason(conversation_id) {
            info!(
                conversation_id,
                reason, "goal auto-continue deferred: conversation busy"
            );
            return;
        }
        if row.turns_used >= i64::from(budget.max_turns) {
            let stopped = state::apply_stopped(&row, AutonomyStopReason::MaxTurns.as_str(), now);
            self.save_and_emit_goal_stop(user_id, conversation_id, &stopped, AutonomyStopReason::MaxTurns, now)
                .await;
            return;
        }
        let min_interval_ms = self
            .goal_min_continue_interval_ms
            .load(Ordering::SeqCst)
            .min(i64::MAX as u64) as i64;
        if min_interval_ms > 0
            && row
                .last_continue_at
                .is_some_and(|last| last <= now && now.saturating_sub(last) < min_interval_ms)
        {
            return;
        }

        let fingerprint = self.current_goal_fingerprint(user_id, conversation_id).await;
        let scheduled_epoch = row.epoch;
        let scheduled = state::apply_schedule(&row, &fingerprint, now);
        if !self.save_goal_row(user_id, &scheduled).await {
            return;
        }
        if matches!(scheduled.status.as_str(), s if s != STATUS_ACTIVE) {
            return;
        }
        let generation = self.mark_goal_inflight(conversation_id);
        self.broadcast_goal_state(user_id, conversation_id, Some(&scheduled));
        self.broadcast_goal_continued(
            user_id,
            conversation_id,
            scheduled.epoch,
            scheduled.turns_used,
            budget.max_turns,
            now,
        );
        info!(
            conversation_id,
            turns_used = scheduled.turns_used,
            "goal auto-continue scheduled"
        );

        let prompt_text = prompt::build_goal_continuation_prompt(&scheduled.text, scheduled.done_criteria.as_deref());
        let previous = row.clone();
        let service = self.clone();
        let conv_id = conversation_id.to_owned();
        let uid = user_id.to_owned();
        tokio::spawn(async move {
            let started_service = service.clone();
            let started_uid = uid.clone();
            let started_conv = conv_id.clone();
            let on_started = Arc::new(move |started: ConversationAgentTurnStarted| {
                let service = started_service.clone();
                let uid = started_uid.clone();
                let conv = started_conv.clone();
                Box::pin(async move {
                    service
                        .note_goal_auto_turn_started(&uid, &conv, &started.turn_id, scheduled_epoch)
                        .await;
                }) as Pin<Box<dyn Future<Output = ()> + Send>>
            });
            let request = ConversationAgentTurnRequest {
                user_id: uid.clone(),
                conversation_id: conv_id.clone(),
                content: prompt_text,
                files: Vec::new(),
                inject_skills: Vec::new(),
                required_runtime_mode: None,
                persist_user_message: true,
                user_message_hidden: true,
                on_started: Some(on_started),
                origin: SendOrigin::AutoContinue,
            };
            match service.run_agent_turn(request).await {
                Ok(outcome) => {
                    if outcome.status == ConversationAgentTurnStatus::Failed {
                        service
                            .goal_on_turn_terminal(
                                &uid,
                                &conv_id,
                                &outcome.turn_id,
                                SendOrigin::AutoContinue,
                                true,
                                true,
                            )
                            .await;
                    }
                }
                Err(error) => {
                    warn!(
                        conversation_id = %conv_id,
                        error = %ErrorChain(&error),
                        "goal auto-continue dispatch failed; rolling back accounting"
                    );
                    if let Some(store) = service.goal_store()
                        && let Ok(Some(current)) = store.get(&uid, &conv_id).await
                        && current.epoch == scheduled_epoch
                        && current.status == STATUS_ACTIVE
                    {
                        let mut rollback = current;
                        rollback.turns_used = previous.turns_used;
                        rollback.last_continue_at = previous.last_continue_at;
                        rollback.wall_clock_started_at = previous.wall_clock_started_at;
                        rollback.last_progress_fingerprint = previous.last_progress_fingerprint.clone();
                        rollback.pending_auto_turn_id = previous.pending_auto_turn_id.clone();
                        rollback.updated_at = now_ms();
                        if service.save_goal_row(&uid, &rollback).await {
                            service.broadcast_goal_state(&uid, &conv_id, Some(&rollback));
                        }
                    }
                }
            }
            service.clear_goal_inflight(&conv_id, generation);
            service.goal_notify.notify_waiters();
        });
    }
}

fn goal_db_error(error: aionui_db::DbError) -> ConversationError {
    ConversationError::internal(format!("Goal storage error: {error}"))
}
