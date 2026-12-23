-- REQ-055 Phase 1: team long-running auto-continue state.
--
-- One row per team holding the shared autonomy state machine: the team-level
-- enable switch, explicit pause (Stop / cancel), the user-confirmed long
-- running mode flag, the pending long-running confirmation request (at most
-- one per team), the run budget counters (turn / wall-clock / no-progress)
-- and the last stop reason. Absent row = defaults (enabled, active, zero
-- budget usage). Additive only: CREATE TABLE IF NOT EXISTS, no existing table
-- is modified.
CREATE TABLE IF NOT EXISTS team_autonomy_state (
    team_id                           TEXT PRIMARY KEY,
    enabled                           INTEGER NOT NULL DEFAULT 1,
    paused                            INTEGER NOT NULL DEFAULT 0,
    pause_reason                      TEXT,
    long_running_mode                 INTEGER NOT NULL DEFAULT 0,
    pending_long_running_request_id   TEXT,
    pending_long_running_reason       TEXT,
    pending_long_running_requested_at INTEGER,
    turns_used                        INTEGER NOT NULL DEFAULT 0,
    wall_clock_started_at             INTEGER,
    no_progress_count                 INTEGER NOT NULL DEFAULT 0,
    last_progress_fingerprint         TEXT,
    last_continue_at                  INTEGER,
    last_stop_reason                  TEXT,
    updated_at                        INTEGER NOT NULL
);
