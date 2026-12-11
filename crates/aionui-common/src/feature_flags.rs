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

/// Whether claude sessions carry assistant rules as a prefix on the first user
/// message (`REQ-009`) instead of `--append-system-prompt`.
///
/// Off by default: the argv injection is the shipped behaviour, and the
/// first-message path is opt-in for real-machine validation. Enable with
/// `AIONUI_ASSISTANT_RULES_FIRST_MESSAGE=1` (true/yes/on accepted).
pub fn assistant_rules_first_message_enabled() -> bool {
    match std::env::var("AIONUI_ASSISTANT_RULES_FIRST_MESSAGE") {
        Ok(value) => matches!(value.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"),
        Err(_) => false,
    }
}

#[cfg(test)]
mod tests {
    /// The parser is exercised directly: mutating process env in tests races
    /// with parallel tests, so the parsing rule is mirrored here.
    fn parse(value: &str) -> bool {
        matches!(value.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on")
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
}
