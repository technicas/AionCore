//! REQ-055 Phase 1: team auto-continue / long-running mode service logic.
//!
//! Owns persistence, the per-session watchdog, settings resolution, event
//! emission and the HTTP/tool entry points. Pure transition rules live in
//! `crate::autonomy`.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use aionui_api_types::{
    AutonomyStopReason, TEAM_AUTONOMY_SETTING_ENABLED, TEAM_AUTONOMY_SETTING_MAX_NO_PROGRESS,
    TEAM_AUTONOMY_SETTING_MAX_TURNS, TEAM_AUTONOMY_SETTING_MAX_WALL_CLOCK_HOURS, TeamAutonomyBudget,
    TeamAutonomyContinuedPayload, TeamAutonomyLongRunningRequestedPayload, TeamAutonomyStateResponse,
    TeamAutonomyStoppedPayload, UpdateTeamAutonomyRequest,
};
use aionui_common::{ConversationStatus, generate_id, now_ms};
use aionui_db::ITeamAutonomyRepository;
use tracing::{info, warn};

use crate::autonomy::{
    AutonomyState, AutonomyStep, PAUSE_REASON_USER_CANCEL, PAUSE_REASON_USER_STOP, actionable_tasks,
    autonomy_continue_interval_ms, evaluate_autonomy,
};
use crate::error::TeamError;
use crate::events::TeamEventEmitter;
use crate::service::TeamSessionService;
use crate::session::{AutoContinueNotice, LongRunningDecision, TeamSession};
use crate::types::{Team, TeammateRole};
use crate::work_coordinator::{RuntimeConstraint, SlotPhase};

/// P5-1152: why the team-busy gate is holding auto-continue. `signature` is a
/// stable sorted string used to deduplicate the deferred/resumed info logs.
#[derive(Debug, Clone)]
struct TeamBusyGate {
    signature: String,
    slot_ids: Vec<String>,
    reasons: Vec<&'static str>,
}

impl TeamSessionService {
    fn autonomy_store(&self) -> Option<Arc<dyn ITeamAutonomyRepository>> {
        self.autonomy_repo.read().ok().and_then(|guard| guard.clone())
    }

    async fn load_autonomy_state(&self, team_id: &str) -> Result<AutonomyState, TeamError> {
        let now = now_ms();
        let Some(store) = self.autonomy_store() else {
            return Ok(AutonomyState::defaults(team_id, now));
        };
        match store.get_state(team_id).await? {
            Some(row) => Ok(AutonomyState::from_row(&row)),
            None => Ok(AutonomyState::defaults(team_id, now)),
        }
    }

    async fn save_autonomy_state(&self, state: &AutonomyState) -> Result<(), TeamError> {
        let Some(store) = self.autonomy_store() else {
            return Ok(());
        };
        store.upsert_state(&state.to_row()).await?;
        Ok(())
    }

    async fn load_autonomy_prefs(&self, user_id: &str) -> HashMap<String, serde_json::Value> {
        let mut map = HashMap::new();
        let Some(repo) = self.client_pref_repo.read().ok().and_then(|guard| guard.clone()) else {
            return map;
        };
        let keys = [
            TEAM_AUTONOMY_SETTING_ENABLED,
            TEAM_AUTONOMY_SETTING_MAX_TURNS,
            TEAM_AUTONOMY_SETTING_MAX_WALL_CLOCK_HOURS,
            TEAM_AUTONOMY_SETTING_MAX_NO_PROGRESS,
        ];
        match repo.get_by_keys(user_id, &keys).await {
            Ok(rows) => {
                for row in rows {
                    if let Ok(value) = serde_json::from_str::<serde_json::Value>(&row.value) {
                        map.insert(row.key, value);
                    }
                }
            }
            Err(error) => warn!(user_id, error = %error, "failed to load team autonomy settings"),
        }
        map
    }

    async fn load_autonomy_budget(&self, user_id: &str) -> (TeamAutonomyBudget, bool) {
        let prefs = self.load_autonomy_prefs(user_id).await;
        let budget = TeamAutonomyBudget::from_client_preferences(&prefs);
        let global_enabled = aionui_api_types::team_autonomy_enabled_from_preferences(&prefs);
        (budget, global_enabled)
    }

    fn autonomy_emitter(&self, team_id: &str, user_id: &str) -> TeamEventEmitter {
        TeamEventEmitter::new(team_id.to_owned(), user_id.to_owned(), self.broadcaster.clone())
    }

    fn notify_team_autonomy_session(&self, team_id: &str) {
        if let Some(entry) = self.sessions.get(team_id) {
            entry.session.notify_autonomy_eval();
        }
    }

    /// Effective state response: the reported `enabled` folds the global
    /// settings switch with the team-level switch.
    fn state_response(
        state: &AutonomyState,
        budget: TeamAutonomyBudget,
        global_enabled: bool,
    ) -> TeamAutonomyStateResponse {
        let mut response = state.to_response(budget);
        response.enabled = state.enabled && global_enabled;
        response.global_enabled = global_enabled;
        response
    }

    fn emit_state_changed(
        &self,
        team_id: &str,
        user_id: &str,
        state: &AutonomyState,
        budget: TeamAutonomyBudget,
        global_enabled: bool,
    ) {
        self.autonomy_emitter(team_id, user_id)
            .broadcast_autonomy_state_changed(Self::state_response(state, budget, global_enabled));
    }

    fn lead_conversation_id_or_empty(team: &Team) -> String {
        team.agents
            .iter()
            .find(|agent| agent.role == TeammateRole::Lead)
            .map(|agent| agent.conversation_id.clone())
            .unwrap_or_default()
    }

    // ── HTTP API ────────────────────────────────────────────────────────────

    /// `GET /api/teams/{id}/autonomy`.
    pub async fn get_autonomy_state(
        &self,
        user_id: &str,
        team_id: &str,
    ) -> Result<TeamAutonomyStateResponse, TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        let state = self.load_autonomy_state(team_id).await?;
        let (budget, global_enabled) = self.load_autonomy_budget(user_id).await;
        Ok(Self::state_response(&state, budget, global_enabled))
    }

    /// `PATCH /api/teams/{id}/autonomy`: explicit opt-in / stop switch.
    ///
    /// - `{enabled:true}` or `{paused:false}` → explicit enable: arms the team
    ///   and opens a fresh budget epoch anchored at now (ordinary mode, not
    ///   long-running mode).
    /// - `{enabled:false}` or `{paused:true}` → explicit stop: disarms the team,
    ///   applies the `user_stop` pause and broadcasts `autonomy.stopped`.
    /// - Conflicting combinations (`enabled:true` + `paused:true`, or
    ///   `enabled:false` + `paused:false`) are rejected with 400.
    pub async fn update_autonomy_state(
        &self,
        user_id: &str,
        team_id: &str,
        request: UpdateTeamAutonomyRequest,
    ) -> Result<TeamAutonomyStateResponse, TeamError> {
        let enable = request.enabled == Some(true) || request.paused == Some(false);
        let disable = request.enabled == Some(false) || request.paused == Some(true);
        let team = self.load_owned_team(user_id, team_id).await?;
        if enable && disable {
            return Err(TeamError::InvalidRequest("conflicting autonomy update".into()));
        }
        let mut state = self.load_autonomy_state(team_id).await?;
        let now = now_ms();
        let mut stopped: Option<AutonomyStopReason> = None;
        if enable {
            state.enabled = true;
            state.long_running_mode = false;
            state.resume_epoch(now);
            state.wall_clock_started_at = Some(now);
        } else if disable {
            state.apply_stop(AutonomyStopReason::UserStop, PAUSE_REASON_USER_STOP, now);
            stopped = Some(AutonomyStopReason::UserStop);
        }
        self.save_autonomy_state(&state).await?;
        let (budget, global_enabled) = self.load_autonomy_budget(user_id).await;
        self.emit_state_changed(team_id, user_id, &state, budget, global_enabled);
        if let Some(reason) = stopped {
            self.autonomy_emitter(team_id, user_id)
                .broadcast_autonomy_stopped(TeamAutonomyStoppedPayload {
                    team_id: team_id.to_owned(),
                    conversation_id: Some(Self::lead_conversation_id_or_empty(&team)),
                    reason,
                    turns_used: state.turns_used,
                    max_turns: budget.max_turns,
                    long_running_mode: state.long_running_mode,
                    stopped_at: now,
                });
        }
        self.notify_team_autonomy_session(team_id);
        Ok(Self::state_response(&state, budget, global_enabled))
    }

    /// `POST /api/teams/{id}/autonomy/stop`: explicit Stop pauses auto-continue,
    /// clears long-running mode and cancels the active team run (if any).
    pub async fn stop_autonomy(&self, user_id: &str, team_id: &str) -> Result<TeamAutonomyStateResponse, TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;
        let mut state = self.load_autonomy_state(team_id).await?;
        let now = now_ms();
        state.apply_stop(AutonomyStopReason::UserStop, PAUSE_REASON_USER_STOP, now);
        self.save_autonomy_state(&state).await?;

        let session = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session));
        if let Some(session) = session
            && let Some(run_id) = session.team_run_manager().current_active_run_id()
            && let Err(error) = session.cancel_run(&run_id, None, Some("user_stop".into())).await
        {
            warn!(team_id, team_run_id = %run_id, error = %error, "autonomy stop could not cancel active run");
        }

        let (budget, global_enabled) = self.load_autonomy_budget(user_id).await;
        self.emit_state_changed(team_id, user_id, &state, budget, global_enabled);
        self.autonomy_emitter(team_id, user_id)
            .broadcast_autonomy_stopped(TeamAutonomyStoppedPayload {
                team_id: team_id.to_owned(),
                conversation_id: Some(Self::lead_conversation_id_or_empty(&team)),
                reason: AutonomyStopReason::UserStop,
                turns_used: state.turns_used,
                max_turns: budget.max_turns,
                long_running_mode: state.long_running_mode,
                stopped_at: now,
            });
        self.notify_team_autonomy_session(team_id);
        Ok(Self::state_response(&state, budget, global_enabled))
    }

    /// `POST /api/teams/{id}/autonomy/long-running/decision`: user approval or
    /// decline of a pending long-running mode request.
    pub async fn decide_long_running(
        &self,
        user_id: &str,
        team_id: &str,
        request_id: &str,
        approve: bool,
    ) -> Result<TeamAutonomyStateResponse, TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;
        let mut state = self.load_autonomy_state(team_id).await?;
        if state.pending_long_running_request_id.as_deref() != Some(request_id) {
            return Err(TeamError::InvalidRequest(format!(
                "long-running request {request_id} is not pending"
            )));
        }
        let now = now_ms();
        state.clear_pending_long_running();
        let mut declined = false;
        if approve {
            // P5-1599: user approval is an explicit opt-in — it enables the
            // team-level auto-continue switch together with long-running mode.
            state.enabled = true;
            state.long_running_mode = true;
            state.paused = false;
            state.pause_reason = None;
            state.last_stop_reason = None;
            // BUG-205: every user-approved long-running decision starts a fresh
            // budget epoch anchored at approval now, including a renewal while a
            // long-running or ordinary epoch is still active.
            state.reset_epoch();
            state.wall_clock_started_at = Some(now);
        } else {
            declined = true;
        }
        state.updated_at = now;
        self.save_autonomy_state(&state).await?;
        let (budget, global_enabled) = self.load_autonomy_budget(user_id).await;
        // REQ-057: deliver the lead guidance notice before emitting state so
        // the follow-up wake carries it. Failure is non-fatal: the decision
        // stays saved and the HTTP call still succeeds.
        if let Some(session) = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session)) {
            let decision = if approve {
                LongRunningDecision::Approved {
                    decided_at: now,
                    budget,
                    remaining_turns: budget.max_turns.saturating_sub(state.turns_used),
                }
            } else {
                LongRunningDecision::Declined { decided_at: now }
            };
            if let Err(error) = session.notify_long_running_decision(decision).await {
                warn!(team_id, error = %error, "long-running decision notice failed (non-fatal)");
            }
        } else {
            info!(
                team_id,
                "long-running decision notice skipped: team session not attached"
            );
        }
        self.emit_state_changed(team_id, user_id, &state, budget, global_enabled);
        if declined {
            self.autonomy_emitter(team_id, user_id)
                .broadcast_autonomy_stopped(TeamAutonomyStoppedPayload {
                    team_id: team_id.to_owned(),
                    conversation_id: Some(Self::lead_conversation_id_or_empty(&team)),
                    reason: AutonomyStopReason::LongRunningDeclined,
                    turns_used: state.turns_used,
                    max_turns: budget.max_turns,
                    long_running_mode: state.long_running_mode,
                    stopped_at: now,
                });
        }
        self.notify_team_autonomy_session(team_id);
        Ok(Self::state_response(&state, budget, global_enabled))
    }

    // ── MCP tools ───────────────────────────────────────────────────────────

    /// `team_request_long_running`: idempotent — at most one pending request
    /// per team; a duplicate call returns the existing `request_id` and emits
    /// no second event.
    pub async fn request_long_running_from_agent(
        &self,
        team_id: &str,
        caller_slot_id: &str,
        reason: Option<String>,
    ) -> Result<serde_json::Value, TeamError> {
        let user_id = self.team_owner_user_id(team_id).await?;
        let team = self.load_owned_team(&user_id, team_id).await?;
        let mut state = self.load_autonomy_state(team_id).await?;
        if let Some(existing) = state.pending_long_running_request_id.clone() {
            return Ok(serde_json::json!({
                "status": "pending_user_confirmation",
                "request_id": existing,
                "idempotent": true,
            }));
        }
        let reason = reason
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty());
        if let Some(reason) = &reason
            && reason.chars().count() > 500
        {
            return Err(TeamError::InvalidRequest(
                "reason must be at most 500 characters".into(),
            ));
        }
        let request_id = generate_id();
        let now = now_ms();
        state.pending_long_running_request_id = Some(request_id.clone());
        state.pending_long_running_reason = reason.clone();
        state.pending_long_running_requested_at = Some(now);
        state.updated_at = now;
        self.save_autonomy_state(&state).await?;

        let conversation_id = Self::lead_conversation_id_or_empty(&team);
        self.autonomy_emitter(team_id, &user_id)
            .broadcast_autonomy_long_running_requested(TeamAutonomyLongRunningRequestedPayload {
                team_id: team_id.to_owned(),
                conversation_id,
                request_id: request_id.clone(),
                reason,
                requested_at: now,
            });
        let (budget, global_enabled) = self.load_autonomy_budget(&user_id).await;
        self.emit_state_changed(team_id, &user_id, &state, budget, global_enabled);
        info!(team_id, slot_id = caller_slot_id, "long-running confirmation requested");
        Ok(serde_json::json!({
            "status": "pending_user_confirmation",
            "request_id": request_id,
            "idempotent": false,
        }))
    }

    /// `team_stop_long_running`: immediate "stop" from the model (用户说停).
    pub async fn stop_long_running_from_agent(
        &self,
        team_id: &str,
        caller_slot_id: &str,
    ) -> Result<serde_json::Value, TeamError> {
        let user_id = self.team_owner_user_id(team_id).await?;
        let team = self.load_owned_team(&user_id, team_id).await?;
        let mut state = self.load_autonomy_state(team_id).await?;
        let now = now_ms();
        state.apply_stop(AutonomyStopReason::UserStop, PAUSE_REASON_USER_STOP, now);
        self.save_autonomy_state(&state).await?;
        let (budget, global_enabled) = self.load_autonomy_budget(&user_id).await;
        self.emit_state_changed(team_id, &user_id, &state, budget, global_enabled);
        self.autonomy_emitter(team_id, &user_id)
            .broadcast_autonomy_stopped(TeamAutonomyStoppedPayload {
                team_id: team_id.to_owned(),
                conversation_id: Some(Self::lead_conversation_id_or_empty(&team)),
                reason: AutonomyStopReason::UserStop,
                turns_used: state.turns_used,
                max_turns: budget.max_turns,
                long_running_mode: state.long_running_mode,
                stopped_at: now,
            });
        self.notify_team_autonomy_session(team_id);
        info!(team_id, slot_id = caller_slot_id, "long-running mode stopped from tool");
        Ok(serde_json::json!({ "status": "stopped", "reason": "user_stop" }))
    }

    // ── Lifecycle hooks ─────────────────────────────────────────────────────

    /// Ordinary user message (lead or targeted agent): never resumes
    /// auto-continue, never resets the budget epoch and never re-arms a
    /// stopped or disabled team. The only state change kept is BUG-196 /
    /// REQ-058 b: while a long-running epoch is actively running, a user
    /// message clears the empty-board backoff so the lead is prompted again at
    /// the base interval; the budget stays untouched. Every other state
    /// (armed ordinary mode, paused, stopped, disabled) returns untouched —
    /// no save, no broadcast.
    pub(crate) async fn resume_autonomy_for_user_message(&self, user_id: &str, team_id: &str) {
        if self.autonomy_store().is_none() {
            return;
        }
        let mut state = match self.load_autonomy_state(team_id).await {
            Ok(state) => state,
            Err(error) => {
                warn!(team_id, error = %error, "autonomy user-message backoff load failed");
                return;
            }
        };
        if !state.is_active_long_running() || state.empty_board_backoff_level == 0 {
            return;
        }
        state.empty_board_backoff_level = 0;
        state.updated_at = now_ms();
        if let Err(error) = self.save_autonomy_state(&state).await {
            warn!(team_id, error = %error, "autonomy backoff reset save failed");
            return;
        }
        let (budget, global_enabled) = self.load_autonomy_budget(user_id).await;
        self.emit_state_changed(team_id, user_id, &state, budget, global_enabled);
    }

    /// REQ-058 b (Q4): a fresh member report / mailbox message from an agent
    /// clears the long-running empty-board backoff without touching the
    /// budget. No-op when the level is already 0 or no state is stored.
    pub(crate) async fn reset_autonomy_empty_board_backoff(&self, team_id: &str) {
        if self.autonomy_store().is_none() {
            return;
        }
        let mut state = match self.load_autonomy_state(team_id).await {
            Ok(state) => state,
            Err(error) => {
                warn!(team_id, error = %error, "autonomy backoff reset load failed");
                return;
            }
        };
        if state.empty_board_backoff_level == 0 {
            return;
        }
        state.empty_board_backoff_level = 0;
        state.updated_at = now_ms();
        if let Err(error) = self.save_autonomy_state(&state).await {
            warn!(team_id, error = %error, "autonomy backoff reset save failed");
            return;
        }
        if let Ok(user_id) = self.team_owner_user_id(team_id).await {
            let (budget, global_enabled) = self.load_autonomy_budget(&user_id).await;
            self.emit_state_changed(team_id, &user_id, &state, budget, global_enabled);
        }
    }

    /// Explicit team-run cancel → paused (`user_cancel`).
    pub(crate) async fn pause_autonomy_for_cancel(&self, user_id: &str, team_id: &str) {
        if self.autonomy_store().is_none() {
            return;
        }
        let team = match self.load_owned_team(user_id, team_id).await {
            Ok(team) => team,
            Err(error) => {
                warn!(team_id, error = %error, "autonomy cancel pause skipped");
                return;
            }
        };
        let mut state = match self.load_autonomy_state(team_id).await {
            Ok(state) => state,
            Err(error) => {
                warn!(team_id, error = %error, "autonomy cancel pause load failed");
                return;
            }
        };
        let now = now_ms();
        state.apply_stop(AutonomyStopReason::UserCancel, PAUSE_REASON_USER_CANCEL, now);
        if let Err(error) = self.save_autonomy_state(&state).await {
            warn!(team_id, error = %error, "autonomy cancel pause save failed");
            return;
        }
        let (budget, global_enabled) = self.load_autonomy_budget(user_id).await;
        self.emit_state_changed(team_id, user_id, &state, budget, global_enabled);
        self.autonomy_emitter(team_id, user_id)
            .broadcast_autonomy_stopped(TeamAutonomyStoppedPayload {
                team_id: team_id.to_owned(),
                conversation_id: Some(Self::lead_conversation_id_or_empty(&team)),
                reason: AutonomyStopReason::UserCancel,
                turns_used: state.turns_used,
                max_turns: budget.max_turns,
                long_running_mode: state.long_running_mode,
                stopped_at: now,
            });
        self.notify_team_autonomy_session(team_id);
    }

    pub(crate) async fn delete_autonomy_state_for_team(&self, team_id: &str) -> Result<(), TeamError> {
        if let Some(store) = self.autonomy_store() {
            store.delete_state_by_team(team_id).await?;
        }
        Ok(())
    }

    /// Idle-cleanup protection: a team with pending autonomy work (enabled,
    /// not paused/stopped, budget left, and either actionable tasks or active
    /// long-running mode) must not be reclaimed as Stopped.
    pub(crate) async fn autonomy_protects_team_from_idle_cleanup(&self, session: &Arc<TeamSession>) -> bool {
        if self.autonomy_store().is_none() {
            return false;
        }
        let team_id = session.team_id().to_owned();
        let user_id = session.user_id().to_owned();
        let state = match self.load_autonomy_state(&team_id).await {
            Ok(state) => state,
            Err(error) => {
                warn!(team_id, error = %error, "autonomy idle protection read failed");
                return false;
            }
        };
        let (budget, global_enabled) = self.load_autonomy_budget(&user_id).await;
        if !global_enabled || !state.enabled || state.paused || state.last_stop_reason.is_some() {
            return false;
        }
        if state.turns_used >= budget.max_turns {
            return false;
        }
        if let Some(started) = state.wall_clock_started_at
            && now_ms().saturating_sub(started) >= budget.max_wall_clock_ms()
        {
            return false;
        }
        if state.long_running_mode {
            return true;
        }
        match session.task_board().list_tasks(&team_id).await {
            Ok(tasks) => !actionable_tasks(&tasks).is_empty(),
            Err(error) => {
                warn!(team_id, error = %error, "autonomy idle protection task read failed");
                false
            }
        }
    }

    /// Spawn the per-session autonomy watchdog (30s default tick + immediate
    /// wake on lead turn terminal / state changes). Returns `None` when no
    /// autonomy store is wired.
    pub(crate) fn spawn_autonomy_watchdog(
        &self,
        team_id: String,
        session: Arc<TeamSession>,
    ) -> Option<tokio::task::JoinHandle<()>> {
        self.autonomy_store()?;
        let service = self.self_ref.upgrade()?;
        Some(tokio::spawn(async move {
            let interval_ms = service.autonomy_tick_interval_ms.load(Ordering::SeqCst).max(20);
            let mut interval = tokio::time::interval(Duration::from_millis(interval_ms));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = interval.tick() => {}
                    _ = session.autonomy_notify().notified() => {}
                }
                service.evaluate_autonomy_for_session(&team_id, &session).await;
            }
        }))
    }

    /// P5-1152: inspect non-lead slots (coordinator work + conversation busy +
    /// confirmation cards) and the lead conversation's busy state. Returns
    /// `None` when the team is quiescent enough to schedule auto-continue.
    /// Signal-only `IdleNotification` intents never set `active_batch`,
    /// `queued_foreground_count` or a non-Ready constraint, so they are not
    /// counted as busy.
    async fn team_busy_gate(&self, session: &TeamSession, lead_slot: &str) -> Option<TeamBusyGate> {
        let mut agents = session.scheduler().list_agents().await;
        agents.sort_by(|a, b| a.slot_id.cmp(&b.slot_id));
        let mut signature_parts = Vec::new();
        let mut slot_ids = Vec::new();
        let mut all_reasons: Vec<&'static str> = Vec::new();
        for agent in agents {
            let is_lead = agent.slot_id == lead_slot;
            let mut reasons: Vec<&'static str> = Vec::new();
            let task = self.task_manager.get_task(&agent.conversation_id);
            if let Some(task) = task.as_ref() {
                if task.status() == Some(ConversationStatus::Running) {
                    reasons.push("running_turn");
                }
                if task.live_background_tasks() > 0 {
                    reasons.push("live_background");
                }
                if !is_lead && !task.get_confirmations().is_empty() {
                    reasons.push("pending_confirmation");
                }
            }
            if !is_lead
                && let Some(snap) = session.work_coordinator().slot_snapshot(&agent.slot_id)
                && snap.state != SlotPhase::Paused
            {
                if snap.active_batch.is_some() || snap.active_turn_id.is_some() {
                    reasons.push("active_batch");
                } else if !matches!(snap.runtime_constraint, RuntimeConstraint::Ready) {
                    reasons.push("runtime_not_ready");
                } else if snap.queued_foreground_count > 0 {
                    reasons.push("queued_work");
                }
            }
            if reasons.is_empty() && session.scheduler().is_conversation_busy(&agent.conversation_id) {
                reasons.push("conversation_busy");
            }
            if reasons.is_empty() {
                continue;
            }
            signature_parts.push(format!("{}:{}", agent.slot_id, reasons.join("+")));
            slot_ids.push(agent.slot_id);
            for reason in reasons {
                if !all_reasons.contains(&reason) {
                    all_reasons.push(reason);
                }
            }
        }
        if signature_parts.is_empty() {
            return None;
        }
        Some(TeamBusyGate {
            signature: signature_parts.join(";"),
            slot_ids,
            reasons: all_reasons,
        })
    }

    /// P5-1152: persist an autonomy stop and broadcast the stopped + state
    /// events (shared by the state-machine stop and the busy-deferral wall
    /// clock fallback).
    #[allow(clippy::too_many_arguments)]
    async fn persist_and_emit_autonomy_stop(
        &self,
        team_id: &str,
        user_id: &str,
        lead_conversation: &str,
        state: &AutonomyState,
        budget: TeamAutonomyBudget,
        global_enabled: bool,
        reason: AutonomyStopReason,
    ) {
        if let Err(error) = self.save_autonomy_state(state).await {
            warn!(team_id, error = %error, "autonomy stop state save failed");
            return;
        }
        let now = now_ms();
        info!(
            team_id,
            reason = reason.as_str(),
            turns_used = state.turns_used,
            "auto-continue stopped"
        );
        let emitter = self.autonomy_emitter(team_id, user_id);
        emitter.broadcast_autonomy_stopped(TeamAutonomyStoppedPayload {
            team_id: team_id.to_owned(),
            conversation_id: Some(lead_conversation.to_owned()),
            reason,
            turns_used: state.turns_used,
            max_turns: budget.max_turns,
            long_running_mode: state.long_running_mode,
            stopped_at: now,
        });
        emitter.broadcast_autonomy_state_changed(Self::state_response(state, budget, global_enabled));
    }

    /// One watchdog evaluation for a live session.
    async fn evaluate_autonomy_for_session(&self, team_id: &str, session: &Arc<TeamSession>) {
        if self.autonomy_store().is_none() {
            return;
        }
        let user_id = session.user_id().to_owned();
        let mut state = match self.load_autonomy_state(team_id).await {
            Ok(state) => state,
            Err(error) => {
                warn!(team_id, error = %error, "autonomy evaluation skipped: state read failed");
                return;
            }
        };
        let (budget, global_enabled) = self.load_autonomy_budget(&user_id).await;
        if !global_enabled || !state.enabled || state.paused || state.last_stop_reason.is_some() {
            // Drop any stale terminal so a later resume does not act on it.
            let _ = session.take_autonomy_terminal();
            let _ = session.swap_autonomy_busy_signature(None);
            return;
        }
        let Some((lead_slot, lead_conversation)) = session.lead_slot_conversation().await else {
            let _ = session.take_autonomy_terminal();
            let _ = session.swap_autonomy_busy_signature(None);
            return;
        };

        let now = now_ms();
        // P5-1152 (A1): defer while any teammate (or the lead conversation)
        // has active work, so a long teammate task does not burn no_progress.
        let busy_gate = self.team_busy_gate(session, &lead_slot).await;
        match busy_gate.as_ref() {
            Some(gate) => {
                let previous = session.swap_autonomy_busy_signature(Some(gate.signature.clone()));
                if previous.as_deref() != Some(gate.signature.as_str()) {
                    info!(
                        team_id,
                        turns_used = state.turns_used,
                        busy_slot_ids = %gate.slot_ids.join(","),
                        reasons = %gate.reasons.join(","),
                        "auto-continue deferred: teammate busy"
                    );
                }
            }
            None => {
                let previous = session.swap_autonomy_busy_signature(None);
                if previous.is_some() {
                    info!(
                        team_id,
                        turns_used = state.turns_used,
                        "auto-continue resumed after busy deferral"
                    );
                }
            }
        }
        if busy_gate.is_some() {
            // Wall-clock budget remains the hard upper bound while deferred.
            let wall_clock_expired = state
                .wall_clock_started_at
                .is_some_and(|started| now.saturating_sub(started) >= budget.max_wall_clock_ms());
            if wall_clock_expired {
                state.last_stop_reason = Some(AutonomyStopReason::MaxWallClock);
                state.long_running_mode = false;
                state.enabled = false;
                state.updated_at = now;
                let _ = session.swap_autonomy_busy_signature(None);
                self.persist_and_emit_autonomy_stop(
                    team_id,
                    &user_id,
                    &lead_conversation,
                    &state,
                    budget,
                    global_enabled,
                    AutonomyStopReason::MaxWallClock,
                )
                .await;
                return;
            }
            if state.wall_clock_started_at.is_none() {
                state.wall_clock_started_at = Some(now);
                state.updated_at = now;
                match self.save_autonomy_state(&state).await {
                    Ok(()) => {
                        // P5-1545: publish the new wall-clock epoch. Without this
                        // emit a client only holding the earlier wall=None state
                        // (e.g. right after a user message) never learns the
                        // deferred long-running cycle has started.
                        let (budget, global_enabled) = self.load_autonomy_budget(&user_id).await;
                        self.emit_state_changed(team_id, &user_id, &state, budget, global_enabled);
                    }
                    Err(error) => {
                        warn!(team_id, error = %error, "autonomy busy-deferral wall-clock save failed");
                    }
                }
            }
        }

        let slot_busy = session
            .work_coordinator()
            .slot_snapshot(&lead_slot)
            .is_some_and(|slot| {
                slot.active_batch.is_some()
                    || !matches!(slot.runtime_constraint, RuntimeConstraint::Ready)
                    || slot.queued_foreground_count > 0
                    || slot.queued_background_count > 0
            });
        let run_active = session.team_run_manager().current_active_run_id().is_some();
        // Pending permission / plan-approval / AskUserQuestion cards: wait, do
        // not schedule and do not consume the terminal.
        let pending_confirmation = self
            .task_manager
            .get_task(&lead_conversation)
            .is_some_and(|task| !task.get_confirmations().is_empty());
        let blocked = slot_busy || run_active || pending_confirmation || busy_gate.is_some();
        if !blocked {
            // P5-1152 (B): pace reschedules so a fast lead turn cannot burn
            // the no-progress budget in seconds. Keep the terminal (do not
            // take it) until the interval elapses; the next tick re-evaluates.
            // REQ-058 b: long-running empty-board / no-progress backoff uses
            // `min(base << level, 15 min)`; ordinary mode keeps the base.
            let base_interval_ms = self.autonomy_min_continue_interval_ms.load(Ordering::SeqCst);
            let interval_ms = autonomy_continue_interval_ms(
                base_interval_ms,
                state.long_running_mode,
                state.empty_board_backoff_level,
            );
            let interval_ms = interval_ms.min(i64::MAX as u64) as i64;
            if interval_ms > 0
                && state
                    .last_continue_at
                    .is_some_and(|last| last <= now && now.saturating_sub(last) < interval_ms)
            {
                // REQ-058 b: a backoff wait must not delay budget stops. Check
                // the hard budgets before returning; if exhausted, stop now.
                let budget_reason = if state.turns_used >= budget.max_turns {
                    Some(AutonomyStopReason::MaxTurns)
                } else if state
                    .wall_clock_started_at
                    .is_some_and(|started| now.saturating_sub(started) >= budget.max_wall_clock_ms())
                {
                    Some(AutonomyStopReason::MaxWallClock)
                } else {
                    None
                };
                if let Some(reason) = budget_reason {
                    state.last_stop_reason = Some(reason);
                    state.long_running_mode = false;
                    state.enabled = false;
                    state.updated_at = now;
                    let _ = session.take_autonomy_terminal();
                    self.persist_and_emit_autonomy_stop(
                        team_id,
                        &user_id,
                        &lead_conversation,
                        &state,
                        budget,
                        global_enabled,
                        reason,
                    )
                    .await;
                }
                return;
            }
        }
        let terminal = if blocked {
            None
        } else {
            session.take_autonomy_terminal()
        };
        let tasks = match session.task_board().list_tasks(team_id).await {
            Ok(tasks) => tasks,
            Err(error) => {
                warn!(team_id, error = %error, "autonomy evaluation skipped: task board read failed");
                return;
            }
        };

        let before = state.clone();
        // The gate above already returned unless both the team switch and the
        // global switch are on, so `state.enabled` is the effective switch and
        // a Stop branch inside the evaluator may disarm it for persistence.
        let step = evaluate_autonomy(&mut state, &budget, now, &tasks, terminal, blocked);

        match step {
            AutonomyStep::Idle => {}
            AutonomyStep::Stop { reason } => {
                self.persist_and_emit_autonomy_stop(
                    team_id,
                    &user_id,
                    &lead_conversation,
                    &state,
                    budget,
                    global_enabled,
                    reason,
                )
                .await;
            }
            AutonomyStep::Continue { long_running_mode } => {
                if let Err(error) = self.save_autonomy_state(&state).await {
                    warn!(team_id, error = %error, "autonomy continue state save failed");
                    return;
                }
                let wall_clock_deadline = state
                    .wall_clock_started_at
                    .map(|started| started.saturating_add(budget.max_wall_clock_ms()));
                let remaining_ms = wall_clock_deadline
                    .map(|deadline| deadline.saturating_sub(now).max(0))
                    .unwrap_or_else(|| budget.max_wall_clock_ms());
                session.set_auto_continue_notice(AutoContinueNotice {
                    long_running: long_running_mode,
                    remaining_ms,
                    remaining_turns: budget.max_turns.saturating_sub(state.turns_used),
                    max_turns: budget.max_turns,
                    max_wall_clock_hours: budget.max_wall_clock_hours,
                    wall_clock_deadline,
                });
                match session.enqueue_auto_continue().await {
                    Ok(team_run_id) => {
                        let now = now_ms();
                        if long_running_mode && state.empty_board_backoff_level != before.empty_board_backoff_level {
                            let base_ms = self.autonomy_min_continue_interval_ms.load(Ordering::SeqCst);
                            let interval_ms =
                                autonomy_continue_interval_ms(base_ms, true, state.empty_board_backoff_level);
                            info!(
                                team_id,
                                level = state.empty_board_backoff_level,
                                interval_ms,
                                turns_used = state.turns_used,
                                "auto-continue backoff"
                            );
                        }
                        info!(
                            team_id,
                            turns_used = state.turns_used,
                            max_turns = budget.max_turns,
                            long_running_mode,
                            "auto-continue turn scheduled"
                        );
                        let emitter = self.autonomy_emitter(team_id, &user_id);
                        info!(
                            team_id,
                            team_run_id = team_run_id.as_deref().unwrap_or(""),
                            "auto-continue run bound"
                        );
                        emitter.broadcast_autonomy_continued(TeamAutonomyContinuedPayload {
                            team_id: team_id.to_owned(),
                            conversation_id: lead_conversation,
                            slot_id: lead_slot,
                            turn_id: None,
                            turns_used: state.turns_used,
                            max_turns: budget.max_turns,
                            long_running_mode,
                            continued_at: now,
                        });
                        emitter.broadcast_autonomy_state_changed(Self::state_response(&state, budget, global_enabled));
                    }
                    Err(error) => {
                        warn!(team_id, error = %error, "auto-continue enqueue failed; rolling back budget");
                        session.clear_auto_continue_notice();
                        if let Err(save_error) = self.save_autonomy_state(&before).await {
                            warn!(team_id, error = %save_error, "autonomy rollback save failed");
                        }
                    }
                }
            }
        }
    }
}
