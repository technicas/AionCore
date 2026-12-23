-- REQ-055 Phase 2 (2A): solo conversation-scoped explicit Goal.
--
-- One row per conversation holding the Goal text, completion criteria, the
-- persisted state machine and budget counters for the auto-continue watchdog.
-- Independent from team_autonomy_state (049). Additive only: CREATE TABLE IF
-- NOT EXISTS, no existing table is modified. Rollback: DROP TABLE.
CREATE TABLE IF NOT EXISTS conversation_goals (
    conversation_id           TEXT PRIMARY KEY NOT NULL,
    user_id                   TEXT NOT NULL,
    text                      TEXT NOT NULL,
    done_criteria             TEXT,
    status                    TEXT NOT NULL DEFAULT 'active'
                              CHECK(status IN ('active','paused','completed','stopped')),
    pause_reason              TEXT,
    epoch                     INTEGER NOT NULL DEFAULT 0,
    turns_used                INTEGER NOT NULL DEFAULT 0,
    wall_clock_started_at     INTEGER,
    no_progress_count         INTEGER NOT NULL DEFAULT 0,
    last_progress_fingerprint TEXT,
    last_continue_at          INTEGER,
    pending_auto_turn_id      TEXT,
    last_terminal_turn_id     TEXT,
    last_stop_reason          TEXT,
    created_at                INTEGER NOT NULL,
    updated_at                INTEGER NOT NULL,
    completed_at              INTEGER,
    FOREIGN KEY (conversation_id) REFERENCES conversations(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_conversation_goals_user_status
    ON conversation_goals (user_id, status);
CREATE INDEX IF NOT EXISTS idx_conversation_goals_status_continue
    ON conversation_goals (status, last_continue_at);
