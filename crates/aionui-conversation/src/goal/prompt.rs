//! Solo Goal continuation prompt and completion-marker parsing (REQ-055 2A).

/// Exact marker that must end the final assistant message when the Goal is
/// fully achieved. Rendered as an HTML comment so Markdown hides it.
pub const GOAL_COMPLETE_MARKER: &str = "<!-- AIONUI_GOAL_COMPLETE -->";

/// Build the hidden prompt for an automatic continuation turn.
pub fn build_goal_continuation_prompt(text: &str, done_criteria: Option<&str>) -> String {
    let mut prompt = String::new();
    prompt.push_str(
        "This is an automatic continuation turn for an active goal. Review what is already done and continue making concrete progress toward it.\n\n",
    );
    prompt.push_str("Goal:\n");
    prompt.push_str(text.trim());
    prompt.push('\n');
    if let Some(criteria) = done_criteria.map(str::trim).filter(|value| !value.is_empty()) {
        prompt.push_str("\nDone criteria:\n");
        prompt.push_str(criteria);
        prompt.push('\n');
    }
    prompt.push_str(
        "\nWhen — and only when — the entire goal and its done criteria are satisfied, end your final message with the following exact marker on its own line:\n",
    );
    prompt.push_str(GOAL_COMPLETE_MARKER);
    prompt.push_str("\nDo not output that marker while any part of the goal is still unfinished.");
    prompt
}

/// Extract `content` text from a stored message content JSON object
/// (`{"content":"..."}`), falling back to the raw string when it is not JSON.
pub fn extract_message_text(content_json: &str) -> String {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(content_json) else {
        return content_json.to_owned();
    };
    value
        .get("content")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| content_json.to_owned())
}

/// True when the last non-empty line of the message is exactly the completion
/// marker (surrounding whitespace trimmed; no substring matching).
pub fn has_goal_complete_marker(content_json: &str) -> bool {
    let text = extract_message_text(content_json);
    text.lines().map(str::trim).rfind(|line| !line.is_empty()) == Some(GOAL_COMPLETE_MARKER)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marker_matches_only_the_final_non_empty_line() {
        assert!(has_goal_complete_marker(&format!(
            r#"{{"content":"Done.\n{GOAL_COMPLETE_MARKER}\n"}}"#
        )));
        assert!(has_goal_complete_marker(&format!(
            r#"{{"content":"Done.\n  {GOAL_COMPLETE_MARKER}  \n\n"}}"#
        )));
        assert!(!has_goal_complete_marker(&format!(
            r#"{{"content":"{GOAL_COMPLETE_MARKER}\nstill working"}}"#
        )));
        assert!(!has_goal_complete_marker(&format!(
            r#"{{"content":"Done {GOAL_COMPLETE_MARKER}"}}"#
        )));
        assert!(!has_goal_complete_marker(
            r#"{"content":"done.\n<!-- aionui_goal_complete -->"}"#
        ));
        assert!(!has_goal_complete_marker(r#"{"content":"plain answer"}"#));
        assert!(has_goal_complete_marker(GOAL_COMPLETE_MARKER));
        assert!(!has_goal_complete_marker(""));
    }

    #[test]
    fn prompt_contains_goal_criteria_and_marker_instruction() {
        let prompt = build_goal_continuation_prompt("Ship the feature", Some("tests pass"));
        assert!(prompt.contains("Ship the feature"));
        assert!(prompt.contains("tests pass"));
        assert!(prompt.contains(GOAL_COMPLETE_MARKER));
        assert!(prompt.contains("automatic continuation"));
        let without = build_goal_continuation_prompt("Ship it", None);
        assert!(!without.contains("Done criteria"));
        assert!(without.contains(GOAL_COMPLETE_MARKER));
    }
}
