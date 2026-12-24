-- REQ-058 b: long-running empty-board / no-progress auto-continue backoff.
--
-- Additive only: ALTER TABLE ... ADD COLUMN with a default so existing rows
-- read level 0 (base interval). Older binaries ignore the extra column.

ALTER TABLE team_autonomy_state ADD COLUMN empty_board_backoff_level INTEGER NOT NULL DEFAULT 0;
