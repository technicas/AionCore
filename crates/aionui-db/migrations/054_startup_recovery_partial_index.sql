-- P5-1646 (REQ-066): partial index for the startup stale-runtime recovery scan.
--
-- `list_stale_runtime_messages` (aionui-db/src/repository/sqlite_conversation.rs)
-- only ever matches a handful of rows: left-position messages still marked
-- work/pending. Index exactly those rows with a partial index whose WHERE
-- mirrors the repository query verbatim; the query names the index via
-- INDEXED BY because SQLite's planner otherwise keeps choosing
-- idx_messages_type (full 4-type range scan + TEMP B-TREE).
CREATE INDEX IF NOT EXISTS idx_messages_stale_runtime
    ON messages(created_at)
    WHERE position = 'left'
      AND status IN ('work', 'pending')
      AND type IN ('text', 'thinking', 'tool_call', 'tool_group');
