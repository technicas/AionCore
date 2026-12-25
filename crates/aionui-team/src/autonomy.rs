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

/// REQ-058 b: maximum long-running empty-board / no-progress backoff level.
/// Level 5 with the default 30s base yields 30s << 5 = 16 min, capped at 15.
pub(crate) const AUTONOMY_EMPTY_BOARD_BACKOFF_MAX_LEVEL: u32 = 5;
/// REQ-058 b: upper bound of the long-running empty-board backoff interval.
pub(crate) const AUTONOMY_EMPTY_BOARD_BACKOFF_CAP_MS: u64 = 15 * 60 * 1000;

/// REQ-058 b: effective auto-continue interval for a long-running mode level.
/// Ordinary mode always uses the base interval; long-running mode waits
/// `min(base << level, 15 min)` (30s → 60s → 120s → 240s → 480s → 900s).
pub(crate) fn autonomy_continue_interval_ms(base_ms: u64, long_running: bool, level: u32) -> u64 {
    if !long_running {
        return base_ms;
    }
    let shift = level.min(AUTONOMY_EMPTY_BOARD_BACKOFF_MAX_LEVEL);
    base_ms
        .saturating_mul(1u64 << shift)
        .min(AUTONOMY_EMPTY_BOARD_BACKOFF_CAP_MS)
}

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
    /// REQ-058 b: long-running empty-board / no-progress backoff level
    /// (0 = base interval, capped at [`AUTONOMY_EMPTY_BOARD_BACKOFF_MAX_LEVEL`]).
    pub empty_board_backoff_level: u32,
}

impl AutonomyState {
    pub fn defaults(team_id: &str, now_ms: TimestampMs) -> Self {
        Self {
            team_id: team_id.to_owned(),
            // P5-1599: auto-continue is an explicit opt-in; new teams start off.
            enabled: false,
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
            empty_board_backoff_level: 0,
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
            empty_board_backoff_level: u32::try_from(row.empty_board_backoff_level).unwrap_or(u32::MAX),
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
            empty_board_backoff_level: i64::from(self.empty_board_backoff_level),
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
            // Filled in by the service from the global settings switch.
            global_enabled: false,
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
        self.empty_board_backoff_level = 0;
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
    /// mode, disarm the team-level opt-in and clear any pending confirmation
    /// request. Budget counters are kept until an explicit new epoch starts.
    pub fn apply_stop(&mut self, reason: AutonomyStopReason, pause_reason: &str, now_ms: TimestampMs) {
        self.enabled = false;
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
    let empty_board = actionable_tasks(tasks).is_empty();
    let actionable = !empty_board;
    let progress_changed = state.last_progress_fingerprint.as_deref() != Some(fingerprint.as_str());

    if let Some(terminal) = terminal {
        if terminal.slot_id_was_lead && terminal.is_error {
            if state.is_engaged() {
                state.last_stop_reason = Some(AutonomyStopReason::ErrorTerminal);
                state.long_running_mode = false;
                state.enabled = false;
                state.updated_at = now_ms;
                return AutonomyStep::Stop {
                    reason: AutonomyStopReason::ErrorTerminal,
                };
            }
            return AutonomyStep::Idle;
        }
        // REQ-058 a: `no_progress` counting/stopping is ordinary-mode only.
        // Long-running mode keeps `no_progress_count` at zero and keeps going
        // on an empty/stagnant board; empty-board backoff and the hard budgets
        // (turns / wall clock) bound it instead.
        if terminal.was_auto_continue && !state.long_running_mode {
            if progress_changed {
                state.no_progress_count = 0;
            } else {
                state.no_progress_count = state.no_progress_count.saturating_add(1);
            }
            if state.no_progress_count >= budget.max_no_progress {
                state.last_stop_reason = Some(AutonomyStopReason::NoProgress);
                state.long_running_mode = false;
                state.enabled = false;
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
            state.enabled = false;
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
        state.enabled = false;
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
        state.enabled = false;
        state.updated_at = now_ms;
        return AutonomyStep::Stop {
            reason: AutonomyStopReason::MaxWallClock,
        };
    }

    if state.wall_clock_started_at.is_none() {
        state.wall_clock_started_at = Some(now_ms);
    }
    // REQ-058 b: long-running empty-board / no-progress backoff. An empty
    // board or an unchanged board fingerprint raises the level (capped); board
    // progress with actionable work resets it to the base interval. Ordinary
    // mode always stays at level 0.
    if state.long_running_mode {
        // REQ-058 a: long-running mode never accumulates no_progress.
        state.no_progress_count = 0;
        // REQ-058 b: empty board or unchanged fingerprint raises the backoff
        // level (capped); board progress with actionable work resets it.
        if empty_board || !progress_changed {
            state.empty_board_backoff_level = state
                .empty_board_backoff_level
                .saturating_add(1)
                .min(AUTONOMY_EMPTY_BOARD_BACKOFF_MAX_LEVEL);
        } else {
            state.empty_board_backoff_level = 0;
        }
    } else {
        state.empty_board_backoff_level = 0;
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
        state.enabled = true;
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
    fn long_running_mode_keeps_continuing_on_empty_board_past_no_progress_limit() {
        let mut state = AutonomyState::defaults("t1", 0);
        state.enabled = true;
        state.long_running_mode = true;
        // REQ-058 a: long-running mode never accumulates no_progress and never
        // stops with NoProgress, even past max_no_progress (3).
        for turn in 1..=6u32 {
            let step = evaluate_autonomy(
                &mut state,
                &budget(),
                1_000 * i64::from(turn),
                &[],
                terminal(turn > 1, false),
                false,
            );
            assert_eq!(
                step,
                AutonomyStep::Continue {
                    long_running_mode: true
                },
                "long-running empty board must keep continuing on turn {turn}"
            );
            assert_eq!(state.turns_used, turn);
            assert_eq!(state.no_progress_count, 0, "long-running must not count no_progress");
            assert!(state.long_running_mode);
            assert_eq!(state.last_stop_reason, None);
        }
    }

    #[test]
    fn long_running_backoff_level_increments_on_empty_board_and_caps() {
        let mut state = AutonomyState::defaults("t1", 0);
        state.enabled = true;
        state.long_running_mode = true;
        let expected_levels: [u32; 7] = [1, 2, 3, 4, 5, 5, 5];
        for (index, expected) in expected_levels.into_iter().enumerate() {
            let step = evaluate_autonomy(
                &mut state,
                &budget(),
                1_000 * (index as i64 + 1),
                &[],
                terminal(index > 0, false),
                false,
            );
            assert!(matches!(step, AutonomyStep::Continue { .. }));
            assert_eq!(
                state.empty_board_backoff_level,
                expected,
                "empty-board backoff level after turn {}",
                index + 1
            );
        }
    }

    #[test]
    fn long_running_backoff_increments_on_unchanged_stagnant_board() {
        let mut state = AutonomyState::defaults("t1", 0);
        state.enabled = true;
        state.long_running_mode = true;
        let tasks = vec![task("a", TaskStatus::InProgress, 1, &[])];
        // First continue records the fingerprint baseline.
        assert!(matches!(
            evaluate_autonomy(&mut state, &budget(), 1_000, &tasks, None, false),
            AutonomyStep::Continue { .. }
        ));
        assert_eq!(state.empty_board_backoff_level, 0, "actionable board starts at base");
        // Same actionable board unchanged → no progress → backoff level rises.
        assert!(matches!(
            evaluate_autonomy(&mut state, &budget(), 2_000, &tasks, terminal(true, false), false),
            AutonomyStep::Continue { .. }
        ));
        assert_eq!(state.empty_board_backoff_level, 1);
        assert_eq!(state.no_progress_count, 0, "long-running still ignores no_progress");
        assert!(matches!(
            evaluate_autonomy(&mut state, &budget(), 3_000, &tasks, terminal(true, false), false),
            AutonomyStep::Continue { .. }
        ));
        assert_eq!(state.empty_board_backoff_level, 2);
    }

    #[test]
    fn long_running_backoff_resets_on_board_progress() {
        let mut state = AutonomyState::defaults("t1", 0);
        state.enabled = true;
        state.long_running_mode = true;
        state.empty_board_backoff_level = 4;
        // Actionable board whose fingerprint differs from the baseline.
        state.last_progress_fingerprint = Some("stale-fingerprint".into());
        let tasks = vec![task("a", TaskStatus::Pending, 1, &[])];
        let step = evaluate_autonomy(&mut state, &budget(), 1_000, &tasks, terminal(true, false), false);
        assert!(matches!(step, AutonomyStep::Continue { .. }));
        assert_eq!(
            state.empty_board_backoff_level, 0,
            "board change with actionable work resets the backoff"
        );
    }

    #[test]
    fn ordinary_mode_backoff_level_stays_zero_and_interval_uses_base() {
        let mut state = AutonomyState::defaults("t1", 0);
        state.enabled = true;
        state.empty_board_backoff_level = 3;
        let tasks = vec![task("a", TaskStatus::InProgress, 1, &[])];
        let step = evaluate_autonomy(&mut state, &budget(), 1_000, &tasks, None, false);
        assert_eq!(
            step,
            AutonomyStep::Continue {
                long_running_mode: false
            }
        );
        assert_eq!(state.empty_board_backoff_level, 0);
        assert_eq!(autonomy_continue_interval_ms(30_000, false, 5), 30_000);
    }

    #[test]
    fn backoff_interval_sequence_matches_design() {
        assert_eq!(autonomy_continue_interval_ms(30_000, true, 0), 30_000);
        assert_eq!(autonomy_continue_interval_ms(30_000, true, 1), 60_000);
        assert_eq!(autonomy_continue_interval_ms(30_000, true, 2), 120_000);
        assert_eq!(autonomy_continue_interval_ms(30_000, true, 3), 240_000);
        assert_eq!(autonomy_continue_interval_ms(30_000, true, 4), 480_000);
        assert_eq!(autonomy_continue_interval_ms(30_000, true, 5), 900_000);
        assert_eq!(autonomy_continue_interval_ms(30_000, true, 99), 900_000);
        // Tests inject a small base; the sequence scales from it and stays
        // under the 15-minute cap.
        assert_eq!(autonomy_continue_interval_ms(10, true, 0), 10);
        assert_eq!(autonomy_continue_interval_ms(10, true, 1), 20);
        assert_eq!(autonomy_continue_interval_ms(10, true, 4), 160);
        assert_eq!(autonomy_continue_interval_ms(10, true, 5), 320);
        // A larger base is still clamped by the 15-minute cap.
        assert_eq!(autonomy_continue_interval_ms(60_000, true, 5), 900_000);
    }

    #[test]
    fn reset_epoch_and_resume_epoch_clear_backoff_level() {
        let mut state = AutonomyState::defaults("t1", 0);
        state.empty_board_backoff_level = 4;
        state.reset_epoch();
        assert_eq!(state.empty_board_backoff_level, 0);

        state.empty_board_backoff_level = 3;
        state.paused = true;
        state.resume_epoch(2_000);
        assert_eq!(state.empty_board_backoff_level, 0);
    }

    #[test]
    fn long_running_stops_on_error_terminal_and_hard_budgets() {
        let tasks = vec![task("a", TaskStatus::Pending, 1, &[])];
        let mut state = AutonomyState::defaults("t1", 0);
        state.enabled = true;
        state.long_running_mode = true;
        state.turns_used = 1;
        let step = evaluate_autonomy(&mut state, &budget(), 2_000, &tasks, terminal(false, true), false);
        assert_eq!(
            step,
            AutonomyStep::Stop {
                reason: AutonomyStopReason::ErrorTerminal
            },
            "ErrorTerminal still stops long-running mode (Q5)"
        );
        assert!(!state.long_running_mode);

        let mut state = AutonomyState::defaults("t1", 0);
        state.enabled = true;
        state.long_running_mode = true;
        state.turns_used = 50;
        let step = evaluate_autonomy(&mut state, &budget(), 2_000, &tasks, None, false);
        assert_eq!(
            step,
            AutonomyStep::Stop {
                reason: AutonomyStopReason::MaxTurns
            }
        );
        assert!(!state.long_running_mode);

        let mut state = AutonomyState::defaults("t1", 0);
        state.enabled = true;
        state.long_running_mode = true;
        state.wall_clock_started_at = Some(1_000);
        state.turns_used = 1;
        let step = evaluate_autonomy(&mut state, &budget(), 1_000 + 4 * 60 * 60 * 1000, &tasks, None, false);
        assert_eq!(
            step,
            AutonomyStep::Stop {
                reason: AutonomyStopReason::MaxWallClock
            }
        );
        assert!(!state.long_running_mode);
    }

    #[test]
    fn budget_stops_on_max_turns_and_wall_clock() {
        let mut state = AutonomyState::defaults("t1", 0);
        state.enabled = true;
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
        state.enabled = true;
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
        state.enabled = true;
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
        state.enabled = true;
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
        state.enabled = true;
        state.long_running_mode = true;
        state.apply_stop(AutonomyStopReason::UserStop, PAUSE_REASON_USER_STOP, 100);
        assert!(state.paused);
        assert!(!state.long_running_mode, "explicit Stop must clear long_running_mode");
        assert!(!state.enabled, "explicit Stop must disarm the team-level opt-in");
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

    #[test]
    fn defaults_enabled_is_false() {
        let state = AutonomyState::defaults("t1", 0);
        assert!(
            !state.enabled,
            "new teams default to auto-continue off (explicit opt-in)"
        );
    }

    #[test]
    fn disabled_by_default_evaluates_idle() {
        let mut state = AutonomyState::defaults("t1", 0);
        let tasks = vec![task("a", TaskStatus::Pending, 1, &[])];
        let step = evaluate_autonomy(&mut state, &budget(), 1_000, &tasks, terminal(false, false), false);
        assert_eq!(
            step,
            AutonomyStep::Idle,
            "a team that has not opted in must not auto-continue"
        );
        assert_eq!(state.turns_used, 0);
        assert_eq!(state.wall_clock_started_at, None);
    }

    #[test]
    fn stop_disarms_enabled() {
        let mut state = AutonomyState::defaults("t1", 0);
        state.enabled = true;
        state.long_running_mode = true;
        state.apply_stop(AutonomyStopReason::UserStop, PAUSE_REASON_USER_STOP, 100);
        assert!(!state.enabled, "explicit stop returns the team to off");
        assert!(state.paused);
        assert_eq!(state.pause_reason.as_deref(), Some(PAUSE_REASON_USER_STOP));
        assert_eq!(state.last_stop_reason, Some(AutonomyStopReason::UserStop));
        assert!(!state.long_running_mode);
    }

    #[test]
    fn budget_stop_disarms_enabled_for_every_automatic_reason() {
        let tasks = vec![task("a", TaskStatus::Pending, 1, &[])];
        let done = vec![task("a", TaskStatus::Completed, 2, &[])];

        // ErrorTerminal
        let mut state = AutonomyState::defaults("t1", 0);
        state.enabled = true;
        state.turns_used = 1;
        let step = evaluate_autonomy(&mut state, &budget(), 2_000, &tasks, terminal(false, true), false);
        assert_eq!(
            step,
            AutonomyStep::Stop {
                reason: AutonomyStopReason::ErrorTerminal
            }
        );
        assert!(!state.enabled, "error_terminal stop must disarm enabled");

        // NoProgress
        let mut state = AutonomyState::defaults("t1", 0);
        state.enabled = true;
        state.turns_used = 2;
        state.last_progress_fingerprint = Some(board_fingerprint(&tasks));
        state.no_progress_count = budget().max_no_progress;
        let step = evaluate_autonomy(&mut state, &budget(), 2_000, &tasks, terminal(true, false), false);
        assert_eq!(
            step,
            AutonomyStep::Stop {
                reason: AutonomyStopReason::NoProgress
            }
        );
        assert!(!state.enabled, "no_progress stop must disarm enabled");

        // GoalComplete
        let mut state = AutonomyState::defaults("t1", 0);
        state.enabled = true;
        state.turns_used = 1;
        let step = evaluate_autonomy(&mut state, &budget(), 2_000, &done, terminal(true, false), false);
        assert_eq!(
            step,
            AutonomyStep::Stop {
                reason: AutonomyStopReason::GoalComplete
            }
        );
        assert!(!state.enabled, "goal_complete stop must disarm enabled");

        // MaxTurns
        let mut state = AutonomyState::defaults("t1", 0);
        state.enabled = true;
        state.turns_used = budget().max_turns;
        let step = evaluate_autonomy(&mut state, &budget(), 2_000, &tasks, None, false);
        assert_eq!(
            step,
            AutonomyStep::Stop {
                reason: AutonomyStopReason::MaxTurns
            }
        );
        assert!(!state.enabled, "max_turns stop must disarm enabled");

        // MaxWallClock
        let mut state = AutonomyState::defaults("t1", 0);
        state.enabled = true;
        state.turns_used = 1;
        state.wall_clock_started_at = Some(1_000);
        let step = evaluate_autonomy(
            &mut state,
            &budget(),
            1_000 + budget().max_wall_clock_ms(),
            &tasks,
            None,
            false,
        );
        assert_eq!(
            step,
            AutonomyStep::Stop {
                reason: AutonomyStopReason::MaxWallClock
            }
        );
        assert!(!state.enabled, "max_wall_clock stop must disarm enabled");
    }
}
