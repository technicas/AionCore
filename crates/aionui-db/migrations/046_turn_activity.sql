-- REQ-037 Turn Activity persistence (stage 2).
--
-- One row per (conversation, turn): the full TurnActivity snapshot (header +
-- ordered blocks as JSON text). Rows cascade with the conversation. Additive
-- only: CREATE TABLE IF NOT EXISTS, no existing table is modified.
CREATE TABLE IF NOT EXISTS turn_activities (
    conversation_id TEXT NOT NULL,
    turn_id         TEXT NOT NULL,
    assistant_msg_id TEXT,
    schema_version  INTEGER NOT NULL DEFAULT 1,
    status          TEXT NOT NULL,
    started_at_ms   INTEGER NOT NULL,
    ended_at_ms     INTEGER,
    revision        INTEGER NOT NULL DEFAULT 1,
    header_json     TEXT NOT NULL,
    blocks_json     TEXT NOT NULL,
    truncated       INTEGER NOT NULL DEFAULT 0,
    created_at_ms   INTEGER NOT NULL,
    updated_at_ms   INTEGER NOT NULL,
    PRIMARY KEY (conversation_id, turn_id),
    FOREIGN KEY (conversation_id) REFERENCES conversations(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_turn_activities_conv_started
    ON turn_activities (conversation_id, started_at_ms DESC, turn_id DESC);
