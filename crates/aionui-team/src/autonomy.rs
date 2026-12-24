//! REQ-055 Phase 1: team auto-continue / long-running mode state machine.
//!
//! Pure domain logic (state, budget, task-board fingerprint, transition
//! evaluation) kept separate from the service watchdog and persistence so the
//! decision rules are unit-testable without a live session or clock.

use std::collections::HashMap;

use aionui_api_types::{
    AutonomyStopReason, TeamAutonomyBudget, TeamAutonomyPendingLongRunning, TeamAutonomyStateResponse,
};
use aionui_common::TimestampMs;
use aionui_db::models::TeamAutonomyStateRow;

use crate::types::{TaskStatus, TeamTask};

/// Why an explicit pause was applied.
pub const PAUSE_REASON_USER_STOP: &str = "user_stop";
pub const PAUSE_REASON_USER_CANCEL: &str = "user_cancel";

/// Last lead-turn terminal observed by the watchdog. Consumed on evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AutonomyTurnTerminal {
    pub slot_id_was_lead: bool,
    pub is_error: bool,
    pub was_auto_continue: bool,
}

/// Decision produced by [`evaluate_autonomy`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AutonomyStep {
    /// No transition; nothing to emit or schedule.
    Idle,
    /// Stop auto-continue with `reason`; the caller persists, clears
    /// `long_running_mode`, emits `autonomy.stopped`, and does not schedule.
    Stop { reason: AutonomyStopReason },
    /// Schedule one AutoContinue turn; state counters are already advanced.
    Continue { long_running_mode: bool },
}

/// Durable state for one team (absent row = defaults).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AutonomyState {
    pub team_id: String,
    pub enabled: bool,
    pub paused: bool,
    pub pause_reason: Option<String>,
    pub long_running_mode: bool,
    pub pending_long_running_request_id: Option<String>,
    pub pending_long_running_reason: Option<String>,
    pub pending_long_running_requested_at: Option<TimestampMs>,
    pub turns_used: u32,
    pub wall_clock_started_at: Option<TimestampMs>,
    pub no_progress_count: u32,
    pub last_progress_fingerprint: Option<String>,
    pub last_continue_at: Option<TimestampMs>,
    pub last_stop_reason: Option<AutonomyStopReason>,
    pub updated_at: TimestampMs,
}

impl AutonomyState {
    pub fn defaults(team_id: &str, now_ms: TimestampMs) -> Self {
        Self {
            team_id: team_id.to_owned(),
            enabled: true,
            paused: false,
            pause_reason: None,
            long_running_mode: false,
            pending_long_running_request_id: None,
            pending_long_running_reason: None,
            pending_long_running_requested_at: None,
            turns_used: 0,
            wall_clock_started_at: None,
            no_progress_count: 0,
            last_progress_fingerprint: None,
            last_continue_at: None,
            last_stop_reason: None,
            updated_at: now_ms,
        }
    }

    pub fn from_row(row: &TeamAutonomyStateRow) -> Self {
        Self {
            team_id: row.team_id.clone(),
            enabled: row.enabled,
            paused: row.paused,
            pause_reason: row.pause_reason.clone(),
            long_running_mode: row.long_running_mode,
            pending_long_running_request_id: row.pending_long_running_request_id.clone(),
            pending_long_running_reason: row.pending_long_running_reason.clone(),
            pending_long_running_requested_at: row.pending_long_running_requested_at,
            turns_used: u32::try_from(row.turns_used).unwrap_or(u32::MAX),
            wall_clock_started_at: row.wall_clock_started_at,
            no_progress_count: u32::try_from(row.no_progress_count).unwrap_or(u32::MAX),
            last_progress_fingerprint: row.last_progress_fingerprint.clone(),
            last_continue_at: row.last_continue_at,
            last_stop_reason: row.last_stop_reason.as_deref().and_then(AutonomyStopReason::parse),
            updated_at: row.updated_at,
        }
    }

    pub fn to_row(&self) -> TeamAutonomyStateRow {
        TeamAutonomyStateRow {
            team_id: self.team_id.clone(),
            enabled: self.enabled,
            paused: self.paused,
            pause_reason: self.pause_reason.clone(),
            long_running_mode: self.long_running_mode,
            pending_long_running_request_id: self.pending_long_running_request_id.clone(),
            pending_long_running_reason: self.pending_long_running_reason.clone(),
            pending_long_running_requested_at: self.pending_long_running_requested_at,
            turns_used: i64::from(self.turns_used),
            wall_clock_started_at: self.wall_clock_started_at,
            no_progress_count: i64::from(self.no_progress_count),
            last_progress_fingerprint: self.last_progress_fingerprint.clone(),
            last_continue_at: self.last_continue_at,
            last_stop_reason: self.last_stop_reason.map(|reason| reason.as_str().to_owned()),
            updated_at: self.updated_at,
        }
    }

    pub fn to_response(&self, budget: TeamAutonomyBudget) -> TeamAutonomyStateResponse {
        let pending = match (
            self.pending_long_running_request_id.as_ref(),
            self.pending_long_running_requested_at,
        ) {
            (Some(request_id), Some(requested_at)) => Some(TeamAutonomyPendingLongRunning {
                request_id: request_id.clone(),
                reason: self.pending_long_running_reason.clone(),
                requested_at,
            }),
            _ => None,
        };
        TeamAutonomyStateResponse {
            team_id: self.team_id.clone(),
            enabled: self.enabled,
            paused: self.paused,
            pause_reason: self.pause_reason.clone(),
            long_running_mode: self.long_running_mode,
            last_stop_reason: self.last_stop_reason,
            turns_used: self.turns_used,
            wall_clock_started_at: self.wall_clock_started_at,
            no_progress_count: self.no_progress_count,
            last_continue_at: self.last_continue_at,
            budget,
            pending_request_id: pending.as_ref().map(|request| request.request_id.clone()),
            pending_long_running_request: pending,
            updated_at: self.updated_at,
        }
    }

    /// Start a fresh budget epoch: zero counters and forget the progress
    /// baseline. Used on resume after a stop/pause and on every user-approved
    /// long-running decision (BUG-205).
    pub fn reset_epoch(&mut self) {
        self.turns_used = 0;
        self.wall_clock_started_at = None;
        self.no_progress_count = 0;
        self.last_progress_fingerprint = None;
    }

    /// Clear pause/stop state and start a fresh epoch (ordinary user message
    /// or explicit resume). Keeps `enabled` and `long_running_mode`.
    pub fn resume_epoch(&mut self, now_ms: TimestampMs) {
        self.paused = false;
        self.pause_reason = None;
        self.last_stop_reason = None;
        self.reset_epoch();
        self.updated_at = now_ms;
    }

    /// Whether the autonomy run is "engaged": it has scheduled at least one
    /// auto-continue turn, started a wall-clock epoch, or has long-running mode
    /// on. Ordinary chat turns with no engagement never emit stop events.
    pub fn is_engaged(&self) -> bool {
        self.turns_used > 0 || self.wall_clock_started_at.is_some() || self.long_running_mode
    }

    /// BUG-196: whether a long-running epoch is actively running (mode on, not
    /// paused, no stop reason). User messages during it must not reset the
    /// wall-clock/turn/no-progress budget.
    pub fn is_active_long_running(&self) -> bool {
        self.long_running_mode && !self.paused && self.last_stop_reason.is_none()
    }

    pub fn clear_pending_long_running(&mut self) {
        self.pending_long_running_request_id = None;
        self.pending_long_running_reason = None;
        self.pending_long_running_requested_at = None;
    }

    /// Apply an explicit Stop/cancel: paused with `reason`, clear long-running
    /// mode and any pending confirmation request. Budget counters are kept
    /// until the next user message/resume starts a new epoch.
    pub fn apply_stop(&mut self, reason: AutonomyStopReason, pause_reason: &str, now_ms: TimestampMs) {
        self.paused = true;
        self.pause_reason = Some(pause_reason.to_owned());
        self.long_running_mode = false;
        self.last_stop_reason = Some(reason);
        self.clear_pending_long_running();
        self.updated_at = now_ms;
    }
}

/// Task-board actionable check + progress fingerprint (REQ-055).
///
/// A task is actionable when it is `pending` or `in_progress` and every
/// `blocked_by` dependency is completed, deleted, or no longer exists.
pub(crate) fn actionable_tasks(tasks: &[TeamTask]) -> Vec<&TeamTask> {
    let statuses: HashMap<&str, TaskStatus> = tasks.iter().map(|task| (task.id.as_str(), task.status)).collect();
    tasks
        .iter()
        .filter(|task| matches!(task.status, TaskStatus::Pending | TaskStatus::InProgress))
        .filter(|task| {
            task.blocked_by.iter().all(|blocker_id| {
                statuses
                    .get(blocker_id.as_str())
                    .is_none_or(|status| matches!(status, TaskStatus::Completed | TaskStatus::Deleted))
            })
        })
        .collect()
}

/// Deterministic fingerprint of the whole non-deleted task board. Any task
/// creation/update (status, owner, blocked_by, updated_at) changes it.
pub(crate) fn board_fingerprint(tasks: &[TeamTask]) -> String {
    let mut entries: Vec<String> = tasks
        .iter()
        .filter(|task| task.status != TaskStatus::Deleted)
        .map(|task| {
            format!(
                "{}|{}|{}|{}|{}",
                task.id,
                task.status,
                task.updated_at,
                task.owner.as_deref().unwrap_or(""),
                task.blocked_by.join(",")
            )
        })
        .collect();
    entries.sort();
    let canonical = entries.join(";");
    // Stable FNV-1a 64-bit so the persisted baseline survives restarts.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in canonical.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

/// Evaluate one autonomy step.
///
/// `blocked` is true when the lead slot has an active/queued turn, an active
/// team run, a non-ready runtime, or pending confirmation cards — evaluation
/// then returns [`AutonomyStep::Idle`] without consuming `terminal`.
pub(crate) fn evaluate_autonomy(
    state: &mut AutonomyState,
    budget: &TeamAutonomyBudget,
    now_ms: TimestampMs,
    tasks: &[TeamTask],
    terminal: Option<AutonomyTurnTerminal>,
    blocked: bool,
) -> AutonomyStep {
    if !state.enabled || state.paused || state.last_stop_reason.is_some() {
        return AutonomyStep::Idle;
    }
    if blocked {
        return AutonomyStep::Idle;
    }

    let fingerprint = board_fingerprint(tasks);
    let actionable = !actionable_tasks(tasks).is_empty();

    if let Some(terminal) = terminal {
        if terminal.slot_id_was_lead && terminal.is_error {
            if state.is_engaged() {
                state.last_stop_reason = Some(AutonomyStopReason::ErrorTerminal);
                state.long_running_mode = false;
                state.updated_at = now_ms;
                return AutonomyStep::Stop {
                    reason: AutonomyStopReason::ErrorTerminal,
                };
            }
            return AutonomyStep::Idle;
        }
        if terminal.was_auto_continue {
            let changed = state.last_progress_fingerprint.as_deref() != Some(fingerprint.as_str());
            if changed {
                state.no_progress_count = 0;
            } else {
                state.no_progress_count = state.no_progress_count.saturating_add(1);
            }
            if state.no_progress_count >= budget.max_no_progress {
                state.last_stop_reason = Some(AutonomyStopReason::NoProgress);
                state.long_running_mode = false;
                state.updated_at = now_ms;
                return AutonomyStep::Stop {
                    reason: AutonomyStopReason::NoProgress,
                };
            }
        }
    }

    if !actionable && !state.long_running_mode {
        if terminal.is_some() && state.is_engaged() {
            state.last_stop_reason = Some(AutonomyStopReason::GoalComplete);
            state.long_running_mode = false;
            state.updated_at = now_ms;
            return AutonomyStep::Stop {
                reason: AutonomyStopReason::GoalComplete,
            };
        }
        return AutonomyStep::Idle;
    }

    // Budget checks happen right before scheduling the next turn.
    if state.turns_used >= budget.max_turns {
        state.last_stop_reason = Some(AutonomyStopReason::MaxTurns);
        state.long_running_mode = false;
        state.updated_at = now_ms;
        return AutonomyStep::Stop {
            reason: AutonomyStopReason::MaxTurns,
        };
    }
    if let Some(started) = state.wall_clock_started_at
        && now_ms.saturating_sub(started) >= budget.max_wall_clock_ms()
    {
        state.last_stop_reason = Some(AutonomyStopReason::MaxWallClock);
        state.long_running_mode = false;
        state.updated_at = now_ms;
        return AutonomyStep::Stop {
            reason: AutonomyStopReason::MaxWallClock,
        };
    }

    if state.wall_clock_started_at.is_none() {
        state.wall_clock_started_at = Some(now_ms);
    }
    state.turns_used = state.turns_used.saturating_add(1);
    state.last_continue_at = Some(now_ms);
    state.last_progress_fingerprint = Some(fingerprint);
    state.updated_at = now_ms;
    AutonomyStep::Continue {
        long_running_mode: state.long_running_mode,
    }
}

/// Format a Unix-millisecond timestamp as `YYYY-MM-DD HH:MM UTC` (minute
/// resolution) for user-visible autonomy guidance messages.
pub(crate) fn format_utc_minute(ts_ms: TimestampMs) -> String {
    let total_minutes = ts_ms.div_euclid(60_000);
    let days = total_minutes.div_euclid(1_440);
    let minute_of_day = total_minutes.rem_euclid(1_440);
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02} UTC",
        minute_of_day / 60,
        minute_of_day % 60
    )
}

/// Days since 1970-01-01 → `(year, month, day)` using Howard Hinnant's
/// `civil_from_days` algorithm.
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if month <= 2 { year + 1 } else { year }, month, day)
}

/// Render a budget duration in Chinese, rounded up to the next whole minute
/// (e.g. `3 小时 59 分钟` or `45 分钟`). Non-positive values render as `0 分钟`.
pub(crate) fn format_budget_minutes(ms: TimestampMs) -> String {
    let total_minutes = (ms.max(0) + 59_999) / 60_000;
    let hours = total_minutes / 60;
    let minutes = total_minutes % 60;
    if hours > 0 {
        format!("{hours} 小时 {minutes} 分钟")
    } else {
        format!("{minutes} 分钟")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aionui_api_types::TeamAutonomyBudget;

    fn task(id: &str, status: TaskStatus, updated_at: i64, blocked_by: &[&str]) -> TeamTask {
        TeamTask {
            id: id.to_owned(),
            team_id: "t1".into(),
            subject: format!("task {id}"),
            description: None,
            status,
            owner: None,
            blocked_by: blocked_by.iter().map(|s| (*s).to_owned()).collect(),
            blocks: Vec::new(),
            metadata: None,
            created_at: 1,
            updated_at,
        }
    }

    fn budget() -> TeamAutonomyBudget {
        TeamAutonomyBudget {
            max_turns: 50,
            max_wall_clock_hours: 4,
            max_no_progress: 3,
        }
    }

    fn terminal(was_auto_continue: bool, is_error: bool) -> Option<AutonomyTurnTerminal> {
        Some(AutonomyTurnTerminal {
            slot_id_was_lead: true,
            is_error,
            was_auto_continue,
        })
    }

    #[test]
    fn actionable_requires_unblocked_pending_or_in_progress() {
        let tasks = vec![
            task("a", TaskStatus::Completed, 1, &[]),
            task("b", TaskStatus::Pending, 2, &["a"]),
            task("c", TaskStatus::Pending, 3, &["d"]),
            task("d", TaskStatus::InProgress, 4, &[]),
            task("e", TaskStatus::Deleted, 5, &[]),
        ];
        let ids: Vec<&str> = actionable_tasks(&tasks).iter().map(|t| t.id.as_str()).collect();
        assert_eq!(ids, vec!["b", "d"]);
    }

    #[test]
    fn fingerprint_changes_when_board_changes() {
        let a = vec![task("a", TaskStatus::Pending, 1, &[])];
        let b = vec![task("a", TaskStatus::Completed, 2, &[])];
        assert_ne!(board_fingerprint(&a), board_fingerprint(&b));
        assert_eq!(board_fingerprint(&a), board_fingerprint(&a.clone()));
        // Deleted tasks are ignored.
        let deleted = vec![
            task("a", TaskStatus::Pending, 1, &[]),
            task("z", TaskStatus::Deleted, 9, &[]),
        ];
        assert_eq!(board_fingerprint(&a), board_fingerprint(&deleted));
    }

    #[test]
    fn continues_when_board_actionable_and_stops_goal_complete_when_done() {
        let mut state = AutonomyState::defaults("t1", 0);
        let tasks = vec![task("a", TaskStatus::Pending, 1, &[])];
        let step = evaluate_autonomy(&mut state, &budget(), 1000, &tasks, terminal(false, false), false);
        assert_eq!(
            step,
            AutonomyStep::Continue {
                long_running_mode: false
            }
        );
        assert_eq!(state.turns_used, 1);
        assert_eq!(state.wall_clock_started_at, Some(1000));

        let done = vec![task("a", TaskStatus::Completed, 2, &[])];
        let step = evaluate_autonomy(&mut state, &budget(), 2000, &done, terminal(true, false), false);
        assert_eq!(
            step,
            AutonomyStep::Stop {
                reason: AutonomyStopReason::GoalComplete
            }
        );
        assert_eq!(state.last_stop_reason, Some(AutonomyStopReason::GoalComplete));
        assert!(!state.long_running_mode);
    }

    #[test]
    fn ordinary_turn_with_empty_unengaged_board_stays_idle() {
        let mut state = AutonomyState::defaults("t1", 0);
        let step = evaluate_autonomy(&mut state, &budget(), 1000, &[], terminal(false, false), false);
        assert_eq!(step, AutonomyStep::Idle);
        assert_eq!(state.last_stop_reason, None);
    }

    #[test]
    fn long_running_mode_keeps_continuing_on_empty_board_until_no_progress() {
        let mut state = AutonomyState::defaults("t1", 0);
        state.long_running_mode = true;
        // Turn 1 scheduled with an empty board.
        let step = evaluate_autonomy(&mut state, &budget(), 1000, &[], terminal(false, false), false);
        assert_eq!(
            step,
            AutonomyStep::Continue {
                long_running_mode: true
            }
        );
        assert_eq!(state.turns_used, 1);

        // Terminal of turn 1: board unchanged → no_progress 1 → continue.
        let step = evaluate_autonomy(&mut state, &budget(), 2000, &[], terminal(true, false), false);
        assert_eq!(
            step,
            AutonomyStep::Continue {
                long_running_mode: true
            }
        );
        assert_eq!(state.no_progress_count, 1);

        // Terminal of turn 2: no_progress 2 → continue (turn 3).
        let step = evaluate_autonomy(&mut state, &budget(), 3000, &[], terminal(true, false), false);
        assert_eq!(
            step,
            AutonomyStep::Continue {
                long_running_mode: true
            }
        );
        assert_eq!(state.no_progress_count, 2);

        // Terminal of turn 3: no_progress 3 → stop, long-running cleared.
        let step = evaluate_autonomy(&mut state, &budget(), 4000, &[], terminal(true, false), false);
        assert_eq!(
            step,
            AutonomyStep::Stop {
                reason: AutonomyStopReason::NoProgress
            }
        );
        assert_eq!(state.last_stop_reason, Some(AutonomyStopReason::NoProgress));
        assert!(!state.long_running_mode);
    }

    #[test]
    fn budget_stops_on_max_turns_and_wall_clock() {
        let mut state = AutonomyState::defaults("t1", 0);
        state.turns_used = 50;
        let tasks = vec![task("a", TaskStatus::Pending, 1, &[])];
        let step = evaluate_autonomy(&mut state, &budget(), 1000, &tasks, None, false);
        assert_eq!(
            step,
            AutonomyStep::Stop {
                reason: AutonomyStopReason::MaxTurns
            }
        );

        let mut state = AutonomyState::defaults("t1", 0);
        state.wall_clock_started_at = Some(1000);
        state.turns_used = 1;
        let step = evaluate_autonomy(&mut state, &budget(), 1000 + 4 * 60 * 60 * 1000, &tasks, None, false);
        assert_eq!(
            step,
            AutonomyStep::Stop {
                reason: AutonomyStopReason::MaxWallClock
            }
        );
    }

    #[test]
    fn error_terminal_stops_only_when_engaged() {
        let mut state = AutonomyState::defaults("t1", 0);
        let tasks = vec![task("a", TaskStatus::Pending, 1, &[])];
        let step = evaluate_autonomy(&mut state, &budget(), 1000, &tasks, terminal(false, true), false);
        assert_eq!(step, AutonomyStep::Idle, "unengaged error must not emit a stop");

        state.turns_used = 1;
        let step = evaluate_autonomy(&mut state, &budget(), 2000, &tasks, terminal(false, true), false);
        assert_eq!(
            step,
            AutonomyStep::Stop {
                reason: AutonomyStopReason::ErrorTerminal
            }
        );
    }

    #[test]
    fn paused_disabled_stopped_and_blocked_are_idle() {
        let tasks = vec![task("a", TaskStatus::Pending, 1, &[])];
        let mut state = AutonomyState::defaults("t1", 0);
        state.paused = true;
        assert_eq!(
            evaluate_autonomy(&mut state, &budget(), 1, &tasks, None, false),
            AutonomyStep::Idle
        );
        state.paused = false;
        state.enabled = false;
        assert_eq!(
            evaluate_autonomy(&mut state, &budget(), 1, &tasks, None, false),
            AutonomyStep::Idle
        );
        state.enabled = true;
        // blocked leaves the terminal unconsumed (caller keeps it for later).
        assert_eq!(
            evaluate_autonomy(&mut state, &budget(), 1, &tasks, terminal(true, false), true),
            AutonomyStep::Idle
        );
        assert_eq!(state.turns_used, 0);
    }

    #[test]
    fn progress_resets_no_progress_counter() {
        let mut state = AutonomyState::defaults("t1", 0);
        let mut tasks = vec![task("a", TaskStatus::InProgress, 1, &[])];
        assert!(matches!(
            evaluate_autonomy(&mut state, &budget(), 1000, &tasks, None, false),
            AutonomyStep::Continue { .. }
        ));
        // Unchanged board → count 1.
        assert!(matches!(
            evaluate_autonomy(&mut state, &budget(), 2000, &tasks, terminal(true, false), false),
            AutonomyStep::Continue { .. }
        ));
        assert_eq!(state.no_progress_count, 1);
        // Board changes → count resets.
        tasks[0].updated_at = 5;
        assert!(matches!(
            evaluate_autonomy(&mut state, &budget(), 3000, &tasks, terminal(true, false), false),
            AutonomyStep::Continue { .. }
        ));
        assert_eq!(state.no_progress_count, 0);
    }

    #[test]
    fn explicit_stop_clears_long_running_and_resume_clears_pause_but_keeps_flag() {
        let mut state = AutonomyState::defaults("t1", 0);
        state.long_running_mode = true;
        state.apply_stop(AutonomyStopReason::UserStop, PAUSE_REASON_USER_STOP, 100);
        assert!(state.paused);
        assert!(!state.long_running_mode, "explicit Stop must clear long_running_mode");
        assert_eq!(state.last_stop_reason, Some(AutonomyStopReason::UserStop));

        // Paused without a stop having cleared the flag — an ordinary user
        // message clears pause/stop and resets the budget epoch but must NOT
        // clear long_running_mode.
        state.paused = true;
        state.last_stop_reason = Some(AutonomyStopReason::UserCancel);
        state.long_running_mode = true;
        state.turns_used = 12;
        state.resume_epoch(200);
        assert!(!state.paused);
        assert_eq!(state.last_stop_reason, None);
        assert_eq!(state.turns_used, 0);
        assert!(
            state.long_running_mode,
            "ordinary user message must not clear long_running_mode"
        );
        assert_eq!(state.updated_at, 200);
    }

    #[test]
    fn active_long_running_requires_mode_and_no_pause_or_stop() {
        let mut state = AutonomyState::defaults("t1", 0);
        assert!(!state.is_active_long_running());

        state.long_running_mode = true;
        assert!(state.is_active_long_running());

        state.paused = true;
        assert!(!state.is_active_long_running(), "paused long-running is not active");

        state.paused = false;
        state.last_stop_reason = Some(AutonomyStopReason::GoalComplete);
        assert!(!state.is_active_long_running(), "stopped long-running is not active");

        state.last_stop_reason = None;
        state.long_running_mode = false;
        assert!(!state.is_active_long_running());
    }

    #[test]
    fn utc_minute_formatting_matches_known_timestamps() {
        assert_eq!(format_utc_minute(0), "1970-01-01 00:00 UTC");
        assert_eq!(format_utc_minute(1_700_000_000_000), "2023-11-14 22:13 UTC");
        assert_eq!(format_utc_minute(1_700_000_039_999), "2023-11-14 22:13 UTC");
        assert_eq!(format_utc_minute(1_700_000_040_000), "2023-11-14 22:14 UTC");
        assert_eq!(format_utc_minute(1_709_164_800_000), "2024-02-29 00:00 UTC");
    }

    #[test]
    fn budget_minute_formatting_rounds_up_and_handles_zero() {
        assert_eq!(format_budget_minutes(0), "0 分钟");
        assert_eq!(format_budget_minutes(-5_000), "0 分钟");
        assert_eq!(format_budget_minutes(1), "1 分钟");
        assert_eq!(format_budget_minutes(45 * 60_000), "45 分钟");
        assert_eq!(format_budget_minutes(4 * 3_600_000), "4 小时 0 分钟");
        assert_eq!(format_budget_minutes(3 * 3_600_000 + 25 * 60_000), "3 小时 25 分钟");
    }
}
