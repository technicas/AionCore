//! Per-member effective rules helpers (P5-1572).
//!
//! Member rules are appended after the bound assistant's rules without extra
//! headings; the composed text is materialized into conversation snapshots and
//! `preset_rules` / `preset_context` by the existing REQ-025 pipeline.

/// Maximum accepted length of a member-rules text, in Unicode scalar values.
pub const MEMBER_RULES_MAX_CHARS: usize = 32_000;

/// Compose the effective rules text for a team member session.
///
/// `assistant` is right-trimmed and `member` is trimmed; an empty member
/// returns the assistant text unchanged, an empty assistant returns the
/// member text, and both present are joined with a blank line (`"{a}\n\n{m}"`).
pub fn compose_effective_rules(assistant_rules: &str, member_rules: Option<&str>) -> String {
    let assistant = assistant_rules.trim_end();
    let member = member_rules.unwrap_or("").trim();
    if member.is_empty() {
        return assistant.to_owned();
    }
    if assistant.is_empty() {
        return member.to_owned();
    }
    format!("{assistant}\n\n{member}")
}

/// Normalize a member-rules input: trim, empty/whitespace → `None`, over the
/// max length → `Err`. Length counts Unicode scalar values.
pub fn normalize_member_rules(rules: &str) -> Result<Option<String>, &'static str> {
    let trimmed = rules.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.chars().count() > MEMBER_RULES_MAX_CHARS {
        return Err("member rules exceed 32000 characters");
    }
    Ok(Some(trimmed.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compose_none_returns_assistant() {
        assert_eq!(compose_effective_rules("You are A.", None), "You are A.");
        assert_eq!(compose_effective_rules("You are A.\n\n", None), "You are A.");
    }

    #[test]
    fn compose_blank_member_returns_assistant() {
        assert_eq!(compose_effective_rules("You are A.", Some("")), "You are A.");
        assert_eq!(compose_effective_rules("You are A.", Some("  \n\t ")), "You are A.");
    }

    #[test]
    fn compose_empty_assistant_returns_member() {
        assert_eq!(compose_effective_rules("", Some(" M ")), "M");
        assert_eq!(compose_effective_rules("  \n", Some("M")), "M");
    }

    #[test]
    fn compose_both_joins_with_blank_line() {
        assert_eq!(
            compose_effective_rules("A\n", Some("  M  ")),
            "A\n\nM",
            "assistant trim_end + member trim, separated by a blank line"
        );
        assert_eq!(compose_effective_rules("A", Some("M")), "A\n\nM");
    }

    #[test]
    fn normalize_trims_and_empty_is_none() {
        assert_eq!(normalize_member_rules("  rule X  "), Ok(Some("rule X".into())));
        assert_eq!(normalize_member_rules(""), Ok(None));
        assert_eq!(normalize_member_rules("  \n\t "), Ok(None));
    }

    #[test]
    fn normalize_rejects_over_max() {
        let max = "x".repeat(MEMBER_RULES_MAX_CHARS);
        assert_eq!(normalize_member_rules(&max), Ok(Some(max)));
        let over = "x".repeat(MEMBER_RULES_MAX_CHARS + 1);
        assert!(normalize_member_rules(&over).is_err());
        // Unicode scalar values count as chars, not bytes.
        let multibyte = "错".repeat(MEMBER_RULES_MAX_CHARS);
        assert!(normalize_member_rules(&multibyte).is_ok());
    }
}
