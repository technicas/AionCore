-- P5-1599: team auto-continue is an explicit opt-in.
--
-- Disable every team that was previously auto-enabled so upgraded teams start
-- in the off state (migration 049 defaulted `enabled` to 1). Only the opt-in
-- flag is reset; other columns (paused, budget counters, last_stop_reason) are
-- kept for display. Teams that already disabled it are untouched.

UPDATE team_autonomy_state SET enabled = 0 WHERE enabled <> 0;
