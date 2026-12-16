//! Environment-driven switches for staged rollouts.
//!
//! A switch must stay operable without a rebuild of call sites: read the
//! environment at process start (callers cache it where the value should be
//! stable for a whole turn).

/// Upper bound on how many IM messages one turn may produce when segmented
/// delivery is enabled. Extra segments are merged into the last one.
pub const CHANNEL_MAX_DELIVERY_SEGMENTS: usize = 8;

/// Whether channel conversations deliver one IM message per app text bubble
/// (REQ-028), or always collapse the turn into a single message (default).
///
/// Enable with `AIONUI_CHANNEL_SEGMENTED_DELIVERY=1` (also accepts
/// `true`/`yes`/`on`, case-insensitive). Unset, empty, or any other value
/// keeps the single-message behaviour — the switch is off unless opted in.
pub fn channel_segmented_delivery_enabled() -> bool {
    match std::env::var("AIONUI_CHANNEL_SEGMENTED_DELIVERY") {
        Ok(value) => matches!(value.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"),
        Err(_) => false,
    }
}

/// Parse the explicit first-message override. `None` means "unset or
/// unrecognized" so the caller can apply the automatic policy.
pub fn parse_assistant_rules_first_message_env(raw: &str) -> Option<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

/// The explicit `AIONUI_ASSISTANT_RULES_FIRST_MESSAGE` override, if any.
pub fn assistant_rules_first_message_env_override() -> Option<bool> {
    std::env::var("AIONUI_ASSISTANT_RULES_FIRST_MESSAGE")
        .ok()
        .and_then(|raw| parse_assistant_rules_first_message_env(&raw))
}

/// Whether the resolved CLI program is a Windows `.cmd` shim (case-insensitive).
pub fn claude_program_is_cmd_shim(cli_program: Option<&std::path::Path>) -> bool {
    cli_program
        .and_then(|program| program.file_name())
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.to_ascii_lowercase().ends_with(".cmd"))
}

/// Pure decision: explicit override wins; otherwise the automatic rule applies
/// (Windows + `.cmd` shim), because that argv path is where `cmd.exe` truncates
/// a multi-line `--append-system-prompt` to its first line (upstream #4296).
pub fn assistant_rules_first_message_decision(
    env_override: Option<bool>,
    is_windows: bool,
    cli_program: Option<&std::path::Path>,
) -> bool {
    match env_override {
        Some(value) => value,
        None => is_windows && claude_program_is_cmd_shim(cli_program),
    }
}

/// Whether claude sessions carry assistant rules as a prefix on the first user
/// message (`REQ-009`) instead of `--append-system-prompt`.
///
/// Automatic on the Windows `.cmd` shim path; the env var is an explicit
/// override for every platform (`=1` force on, `=0` force off).
pub fn assistant_rules_first_message_enabled(cli_program: Option<&std::path::Path>) -> bool {
    assistant_rules_first_message_decision(assistant_rules_first_message_env_override(), cfg!(windows), cli_program)
}

/// Whether the API member-removal path reconciles in-flight team work before
/// killing the process (upstream #4279).
///
/// Enabled by default (BUG-060): without the reconcile, removing a member
/// mid-batch leaves its run reporting `Running` forever. The switch stays
/// operable for rollback — set `AIONUI_TEAM_REMOVE_SLOT_RECONCILE=0` (also
/// `false`/`no`/`off`) to restore the previous removal behaviour; unset,
/// empty, and unrecognized values keep the enabled default.
pub fn team_remove_slot_reconcile_enabled() -> bool {
    team_remove_slot_reconcile_from(std::env::var("AIONUI_TEAM_REMOVE_SLOT_RECONCILE").ok().as_deref())
}

/// Pure decision behind [`team_remove_slot_reconcile_enabled`] (the unit-test
/// seam: mutating process env in tests races with parallel tests).
pub fn team_remove_slot_reconcile_from(value: Option<&str>) -> bool {
    match value {
        None => true,
        Some(raw) => !matches!(raw.trim().to_ascii_lowercase().as_str(), "0" | "false" | "no" | "off"),
    }
}

/// Whether the server folds and pushes `TurnActivity` snapshots (REQ-037).
///
/// Enabled by default (`AIONUI_TURN_ACTIVITY` unset or empty). Set it to
/// `0`/`false`/`no`/`off` to fully fall back to the legacy behavior: no
/// folding and no `message.turnActivity` WebSocket frames.
pub fn turn_activity_enabled() -> bool {
    turn_activity_enabled_from(std::env::var("AIONUI_TURN_ACTIVITY").ok().as_deref())
}

/// Pure decision behind [`turn_activity_enabled`] (unit-test seam: process env
/// mutations race with parallel tests).
pub fn turn_activity_enabled_from(value: Option<&str>) -> bool {
    match value {
        None => true,
        Some(raw) => !matches!(raw.trim().to_ascii_lowercase().as_str(), "0" | "false" | "no" | "off"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The parser is exercised directly: mutating process env in tests races
    /// with parallel tests, so the parsing rule is mirrored here.
    fn parse(value: &str) -> bool {
        matches!(value.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on")
    }

    use std::path::Path;

    #[test]
    fn first_message_defaults_on_for_the_windows_cmd_shim() {
        // Upstream #4296: cmd.exe truncates a multi-line --append-system-prompt
        // to its first line, so the first-message path is the safe one there.
        assert!(assistant_rules_first_message_decision(
            None,
            true,
            Some(Path::new("C:/npm/claude.cmd"))
        ));
        assert!(
            assistant_rules_first_message_decision(None, true, Some(Path::new("CLAUDE.CMD"))),
            "extension match is case-insensitive"
        );
    }

    #[test]
    fn first_message_stays_off_for_a_native_windows_binary() {
        assert!(!assistant_rules_first_message_decision(
            None,
            true,
            Some(Path::new("C:/npm/claude.exe"))
        ));
        assert!(!assistant_rules_first_message_decision(
            None,
            true,
            Some(Path::new("claude"))
        ));
    }

    #[test]
    fn first_message_stays_off_for_a_non_windows_cmd_name() {
        assert!(!assistant_rules_first_message_decision(
            None,
            false,
            Some(Path::new("/usr/local/bin/claude.cmd"))
        ));
    }

    #[test]
    fn explicit_env_true_forces_first_message_anywhere() {
        assert!(assistant_rules_first_message_decision(Some(true), false, None));
        assert!(assistant_rules_first_message_decision(
            Some(true),
            false,
            Some(Path::new("/usr/local/bin/claude"))
        ));
    }

    #[test]
    fn explicit_env_false_overrides_the_windows_cmd_default() {
        assert!(!assistant_rules_first_message_decision(
            Some(false),
            true,
            Some(Path::new("C:/npm/claude.cmd"))
        ));
    }

    #[test]
    fn first_message_env_parse_distinguishes_unset_from_false() {
        assert_eq!(parse_assistant_rules_first_message_env("1"), Some(true));
        assert_eq!(parse_assistant_rules_first_message_env(" TRUE "), Some(true));
        assert_eq!(parse_assistant_rules_first_message_env("0"), Some(false));
        assert_eq!(parse_assistant_rules_first_message_env("off"), Some(false));
        assert_eq!(parse_assistant_rules_first_message_env(""), None);
        assert_eq!(parse_assistant_rules_first_message_env("maybe"), None);
    }

    #[test]
    fn removed_slot_reconcile_is_on_when_unset() {
        assert!(
            team_remove_slot_reconcile_from(None),
            "BUG-060: the reconcile must run by default"
        );
    }

    #[test]
    fn removed_slot_reconcile_only_an_explicit_falsy_value_disables_it() {
        for value in ["0", "false", "FALSE", " no ", "off"] {
            assert!(
                !team_remove_slot_reconcile_from(Some(value)),
                "{value:?} must disable the reconcile"
            );
        }
        for value in ["1", "true", "yes", "on", "", "maybe"] {
            assert!(
                team_remove_slot_reconcile_from(Some(value)),
                "{value:?} must keep the reconcile enabled"
            );
        }
    }

    #[test]
    fn truthy_values_enable_the_switch() {
        for value in ["1", "true", "TRUE", " yes ", "On"] {
            assert!(parse(value), "{value:?} should enable segmented delivery");
        }
    }

    #[test]
    fn other_values_keep_the_switch_off() {
        for value in ["", "0", "false", "off", "no", "segment"] {
            assert!(!parse(value), "{value:?} must not enable segmented delivery");
        }
    }

    #[test]
    fn turn_activity_defaults_on_and_only_explicit_falsy_values_disable_it() {
        for value in [None, Some("1"), Some("true"), Some(""), Some("maybe")] {
            assert!(
                turn_activity_enabled_from(value),
                "{value:?} must keep turn activity enabled"
            );
        }
        for value in ["0", "false", "FALSE", " no ", "off"] {
            assert!(
                !turn_activity_enabled_from(Some(value)),
                "{value:?} must disable turn activity"
            );
        }
    }
}
