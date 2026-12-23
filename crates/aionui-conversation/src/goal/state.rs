//! Pure state transitions for the solo Goal state machine (REQ-055 2A).
//!
//! Kept free of I/O, clocks and async so every transition in the design table
//! can be unit-tested directly.

use aionui_api_types::TeamAutonomyBudget;
use aionui_db::ConversationGoalRow;

pub const STATUS_ACTIVE: &str = "active";
pub const STATUS_PAUSED: &str = "paused";
pub const STATUS_COMPLETED: &str = "completed";
pub const STATUS_STOPPED: &str = "stopped";
pub const PAUSE_REASON_USER_STOP: &str = "user_stop";
pub const PAUSE_REASON_USER_CANCEL: &str = "user_cancel";

/// Fixed solo Goal budget for 2A (not configurable yet).
pub fn goal_budget() -> TeamAutonomyBudget {
    TeamAutonomyBudget {
        max_turns: TeamAutonomyBudget::DEFAULT_MAX_TURNS,
        max_wall_clock_hours: TeamAutonomyBudget::DEFAULT_MAX_WALL_CLOCK_HOURS,
        max_no_progress: TeamAutonomyBudget::DEFAULT_MAX_NO_PROGRESS,
    }
}

fn reset_budget_cycle(next: &mut ConversationGoalRow, epoch: i64) {
    next.status = STATUS_ACTIVE.to_owned();
    next.pause_reason = None;
    next.last_stop_reason = None;
    next.completed_at = None;
    next.epoch = epoch;
    next.turns_used = 0;
    next.wall_clock_started_at = None;
    next.no_progress_count = 0;
    next.last_progress_fingerprint = None;
    next.last_continue_at = None;
    next.pending_auto_turn_id = None;
    next.last_terminal_turn_id = None;
}

/// `PUT goal`: create or replace the Goal and open a fresh budget epoch.
pub fn apply_put(
    existing: Option<&ConversationGoalRow>,
    user_id: &str,
    conversation_id: &str,
    text: &str,
    done_criteria: Option<&str>,
    now: i64,
) -> ConversationGoalRow {
    let epoch = existing.map(|row| row.epoch.saturating_add(1)).unwrap_or(1);
    let created_at = existing.map(|row| row.created_at).unwrap_or(now);
    let mut next = ConversationGoalRow {
        conversation_id: conversation_id.to_owned(),
        user_id: user_id.to_owned(),
        text: text.to_owned(),
        done_criteria: done_criteria.map(str::to_owned),
        status: STATUS_ACTIVE.to_owned(),
        pause_reason: None,
        epoch,
        turns_used: 0,
        wall_clock_started_at: None,
        no_progress_count: 0,
        last_progress_fingerprint: None,
        last_continue_at: None,
        pending_auto_turn_id: None,
        last_terminal_turn_id: None,
        last_stop_reason: None,
        created_at,
        updated_at: now,
        completed_at: None,
    };
    next.epoch = epoch;
    next
}

/// `POST stop` / cancel: keep budget counters, clear any pending auto turn.
pub fn apply_pause(row: &ConversationGoalRow, reason: &str, now: i64) -> ConversationGoalRow {
    let mut next = row.clone();
    next.status = STATUS_PAUSED.to_owned();
    next.pause_reason = Some(reason.to_owned());
    next.last_stop_reason = Some(reason.to_owned());
    next.pending_auto_turn_id = None;
    next.updated_at = now;
    next
}

/// `POST resume`: only paused/stopped rows may resume; opens a fresh epoch.
pub fn apply_resume(row: &ConversationGoalRow, now: i64) -> Option<ConversationGoalRow> {
    if row.status != STATUS_PAUSED && row.status != STATUS_STOPPED {
        return None;
    }
    let mut next = row.clone();
    reset_budget_cycle(&mut next, row.epoch.saturating_add(1));
    next.updated_at = now;
    Some(next)
}

/// An ordinary user message clears pause/stop and opens a fresh budget epoch.
/// Completed Goals are left alone (a new Goal must be PUT explicitly).
pub fn apply_user_message(row: &ConversationGoalRow, now: i64) -> Option<ConversationGoalRow> {
    if row.status == STATUS_COMPLETED {
        return None;
    }
    let mut next = row.clone();
    reset_budget_cycle(&mut next, row.epoch.saturating_add(1));
    next.updated_at = now;
    Some(next)
}

/// Accounting written before an auto-continue turn is dispatched.
pub fn apply_schedule(row: &ConversationGoalRow, fingerprint: &str, now: i64) -> ConversationGoalRow {
    let mut next = row.clone();
    next.turns_used = row.turns_used.saturating_add(1);
    next.last_continue_at = Some(now);
    if next.wall_clock_started_at.is_none() {
        next.wall_clock_started_at = Some(now);
    }
    next.last_progress_fingerprint = Some(fingerprint.to_owned());
    next.updated_at = now;
    next
}

/// Completion marker matched the final visible assistant text.
pub fn apply_completed(row: &ConversationGoalRow, now: i64) -> ConversationGoalRow {
    let mut next = row.clone();
    next.status = STATUS_COMPLETED.to_owned();
    next.pause_reason = None;
    next.last_stop_reason = Some("goal_complete".to_owned());
    next.completed_at = Some(now);
    next.pending_auto_turn_id = None;
    next.updated_at = now;
    next
}

/// Terminal stop (budget, no-progress, error or user cancel): keeps counters.
pub fn apply_stopped(row: &ConversationGoalRow, reason: &str, now: i64) -> ConversationGoalRow {
    let mut next = row.clone();
    next.status = STATUS_STOPPED.to_owned();
    next.pause_reason = None;
    next.last_stop_reason = Some(reason.to_owned());
    next.pending_auto_turn_id = None;
    next.updated_at = now;
    next
}

/// Result of evaluating a finished auto-continue turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProgressOutcome {
    Progress,
    NoProgress { count: i64, reached_budget: bool },
}

/// Compare the current working-evidence fingerprint with the baselined one.
/// Returns the updated count and whether the budget threshold is reached.
pub fn apply_progress(
    row: &ConversationGoalRow,
    current_fingerprint: &str,
    max_no_progress: u32,
    now: i64,
) -> (ConversationGoalRow, ProgressOutcome) {
    let previous = row.last_progress_fingerprint.as_deref();
    let mut next = row.clone();
    if previous == Some(current_fingerprint) {
        next.no_progress_count = row.no_progress_count.saturating_add(1);
        let count = next.no_progress_count;
        let reached_budget = count >= i64::from(max_no_progress);
        next.updated_at = now;
        (next, ProgressOutcome::NoProgress { count, reached_budget })
    } else {
        next.no_progress_count = 0;
        next.last_progress_fingerprint = Some(current_fingerprint.to_owned());
        next.updated_at = now;
        (next, ProgressOutcome::Progress)
    }
}

/// Wall-clock deadline for a Goal started at `wall_clock_started_at`.
pub fn wall_clock_expired(row: &ConversationGoalRow, budget: TeamAutonomyBudget, now: i64) -> bool {
    row.wall_clock_started_at
        .is_some_and(|started| now.saturating_sub(started) >= budget.max_wall_clock_ms())
}

#[cfg(test)]
mod tests {
    use super::*;
    use aionui_api_types::AutonomyStopReason;

    fn row() -> ConversationGoalRow {
        ConversationGoalRow {
            conversation_id: "conv-1".to_owned(),
            user_id: "user-1".to_owned(),
            text: "Ship it".to_owned(),
            done_criteria: Some("tests green".to_owned()),
            status: STATUS_ACTIVE.to_owned(),
            pause_reason: None,
            epoch: 1,
            turns_used: 2,
            wall_clock_started_at: Some(100),
            no_progress_count: 1,
            last_progress_fingerprint: Some("fp-a".to_owned()),
            last_continue_at: Some(200),
            pending_auto_turn_id: Some("turn-1".to_owned()),
            last_terminal_turn_id: Some("turn-0".to_owned()),
            last_stop_reason: None,
            created_at: 10,
            updated_at: 10,
            completed_at: None,
        }
    }

    #[test]
    fn put_creates_and_edits_with_fresh_epoch_and_budget() {
        let created = apply_put(None, "user-1", "conv-1", "Goal", Some("done"), 50);
        assert_eq!(created.status, STATUS_ACTIVE);
        assert_eq!(created.epoch, 1);
        assert_eq!(created.created_at, 50);
        assert_eq!(created.turns_used, 0);

        let mut existing = row();
        existing.done_criteria = None;
        let edited = apply_put(Some(&existing), "user-1", "conv-1", "New goal", Some("new done"), 500);
        assert_eq!(edited.epoch, 2);
        assert_eq!(edited.text, "New goal");
        assert_eq!(edited.done_criteria.as_deref(), Some("new done"));
        assert_eq!(edited.created_at, existing.created_at);
        assert_eq!(edited.turns_used, 0);
        assert!(edited.wall_clock_started_at.is_none());
        assert!(edited.last_continue_at.is_none());
        assert!(edited.pending_auto_turn_id.is_none());
        assert!(edited.last_terminal_turn_id.is_none());
    }

    #[test]
    fn pause_keeps_counters_and_clears_pending_turn() {
        let paused = apply_pause(&row(), PAUSE_REASON_USER_STOP, 300);
        assert_eq!(paused.status, STATUS_PAUSED);
        assert_eq!(paused.pause_reason.as_deref(), Some("user_stop"));
        assert_eq!(paused.last_stop_reason.as_deref(), Some("user_stop"));
        assert_eq!(paused.turns_used, 2);
        assert!(paused.pending_auto_turn_id.is_none());
        assert_eq!(paused.last_continue_at, Some(200));
    }

    #[test]
    fn resume_only_accepts_paused_or_stopped_and_resets_cycle() {
        let paused = apply_pause(&row(), PAUSE_REASON_USER_STOP, 300);
        let resumed = apply_resume(&paused, 400).unwrap();
        assert_eq!(resumed.status, STATUS_ACTIVE);
        assert_eq!(resumed.epoch, 2);
        assert!(resumed.pause_reason.is_none());
        assert!(resumed.last_stop_reason.is_none());
        assert_eq!(resumed.turns_used, 0);
        assert!(resumed.wall_clock_started_at.is_none());
        assert!(resumed.no_progress_count == 0);

        let completed = apply_completed(&row(), 300);
        assert!(apply_resume(&completed, 400).is_none());
        assert!(apply_resume(&row(), 400).is_none(), "active is not resumable");
    }

    #[test]
    fn user_message_clears_pause_and_resets_epoch_but_keeps_completed() {
        let paused = apply_pause(&row(), PAUSE_REASON_USER_STOP, 300);
        let resumed = apply_user_message(&paused, 400).unwrap();
        assert_eq!(resumed.status, STATUS_ACTIVE);
        assert_eq!(resumed.epoch, 2);
        assert_eq!(resumed.text, "Ship it");
        assert!(resumed.pause_reason.is_none());
        assert!(resumed.last_stop_reason.is_none());
        assert_eq!(resumed.turns_used, 0);
        assert!(resumed.wall_clock_started_at.is_none());

        let completed = apply_completed(&row(), 300);
        assert!(apply_user_message(&completed, 400).is_none());
    }

    #[test]
    fn schedule_accounts_turn_interval_wall_clock_and_baseline() {
        let mut fresh = row();
        fresh.turns_used = 0;
        fresh.wall_clock_started_at = None;
        fresh.last_continue_at = None;
        fresh.last_progress_fingerprint = None;
        let scheduled = apply_schedule(&fresh, "fp-1", 1_000);
        assert_eq!(scheduled.turns_used, 1);
        assert_eq!(scheduled.last_continue_at, Some(1_000));
        assert_eq!(scheduled.wall_clock_started_at, Some(1_000));
        assert_eq!(scheduled.last_progress_fingerprint.as_deref(), Some("fp-1"));

        let again = apply_schedule(&scheduled, "fp-2", 2_000);
        assert_eq!(again.turns_used, 2);
        assert_eq!(again.wall_clock_started_at, Some(1_000), "wall clock is anchored");
    }

    #[test]
    fn completed_and_stopped_record_terminal_state() {
        let completed = apply_completed(&row(), 300);
        assert_eq!(completed.status, STATUS_COMPLETED);
        assert_eq!(completed.last_stop_reason.as_deref(), Some("goal_complete"));
        assert_eq!(completed.completed_at, Some(300));
        assert!(completed.pending_auto_turn_id.is_none());

        let stopped = apply_stopped(&row(), "no_progress", 300);
        assert_eq!(stopped.status, STATUS_STOPPED);
        assert_eq!(stopped.last_stop_reason.as_deref(), Some("no_progress"));
        assert!(stopped.pause_reason.is_none());
        assert_eq!(stopped.turns_used, 2);
    }

    #[test]
    fn progress_increments_only_when_fingerprint_is_unchanged() {
        let source = row();
        let (same, outcome) = apply_progress(&source, "fp-a", 3, 300);
        assert_eq!(same.no_progress_count, 2);
        assert_eq!(
            outcome,
            ProgressOutcome::NoProgress {
                count: 2,
                reached_budget: false
            }
        );
        let (third, outcome) = apply_progress(&same, "fp-a", 3, 400);
        assert_eq!(third.no_progress_count, 3);
        assert!(matches!(
            outcome,
            ProgressOutcome::NoProgress {
                count: 3,
                reached_budget: true
            }
        ));

        let (changed, outcome) = apply_progress(&source, "fp-b", 3, 300);
        assert_eq!(changed.no_progress_count, 0);
        assert_eq!(changed.last_progress_fingerprint.as_deref(), Some("fp-b"));
        assert_eq!(outcome, ProgressOutcome::Progress);
    }

    #[test]
    fn wall_clock_expires_after_budget_hours() {
        let budget = goal_budget();
        let mut goal = row();
        goal.wall_clock_started_at = Some(1_000);
        assert!(!wall_clock_expired(
            &goal,
            budget,
            1_000 + budget.max_wall_clock_ms() - 1
        ));
        assert!(wall_clock_expired(&goal, budget, 1_000 + budget.max_wall_clock_ms()));
        goal.wall_clock_started_at = None;
        assert!(!wall_clock_expired(&goal, budget, i64::MAX));
        assert_eq!(
            AutonomyStopReason::parse("goal_complete"),
            Some(AutonomyStopReason::GoalComplete)
        );
    }
}
