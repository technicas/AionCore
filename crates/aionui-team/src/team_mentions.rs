//! REQ-027 option A: team-member mentions in team conversation user messages.
//!
//! The Team API accepts an optional `mentions` slot_id list. After validating
//! every slot against the current team roster, the backend appends an
//! agent-facing `[[AION_TEAM_MENTIONS]]` block to the mailbox/steer copy of the
//! message so the receiving agent knows to deliver with the existing
//! `team_send_message` tool. The user-visible projection keeps the original
//! content (option B), and the block alone never delivers anything.

use aionui_common::constants::{AIONUI_FILES_MARKER, AIONUI_TEAM_MENTIONS_END_MARKER, AIONUI_TEAM_MENTIONS_MARKER};

use crate::error::TeamError;
use crate::types::{TeamAgent, TeammateRole};

/// Maximum number of `slot_id` entries accepted per message (checked before
/// deduplication, same order of magnitude as `MAX_TEAM_SKILLS_PER_CALL`).
pub(crate) const MAX_TEAM_MENTIONS: usize = 20;

/// Routing hint on the first in-marker line. It has no tab, so any parser that
/// only accepts `name \t slot_id \t ...` rows skips it (same trick as
/// `[[AION_SESSIONS]]`). English because the block is agent-facing.
const TEAM_MENTIONS_HINT: &str = "The user mentioned these team members in this message. \
Deliver to them with the existing team_send_message tool (to: slot_id); this block alone sends nothing.";

/// One validated mention resolved from the team roster (never from client-supplied names).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TeamMention {
    pub slot_id: String,
    pub name: String,
    pub role: TeammateRole,
}

fn single_line_name(name: &str) -> String {
    name.chars()
        .map(|ch| if matches!(ch, '\t' | '\r' | '\n') { ' ' } else { ch })
        .collect()
}

/// Validate client-supplied slot ids against the current team roster.
///
/// Entries are trimmed and deduplicated preserving first-seen order. Empty,
/// unknown, foreign-team, removed-member and over-limit inputs are rejected
/// atomically with [`TeamError::InvalidRequest`] (HTTP 400).
pub(crate) fn validate_mentions(agents: &[TeamAgent], mentions: &[String]) -> Result<Vec<TeamMention>, TeamError> {
    if mentions.is_empty() {
        return Ok(Vec::new());
    }
    if mentions.len() > MAX_TEAM_MENTIONS {
        return Err(TeamError::InvalidRequest(format!(
            "at most {MAX_TEAM_MENTIONS} team mentions are allowed"
        )));
    }
    let mut resolved: Vec<TeamMention> = Vec::with_capacity(mentions.len());
    for raw in mentions {
        let slot_id = raw.trim();
        if slot_id.is_empty() {
            return Err(TeamError::InvalidRequest(
                "team mention slot_id must not be empty".to_owned(),
            ));
        }
        if resolved.iter().any(|mention| mention.slot_id == slot_id) {
            continue;
        }
        let Some(agent) = agents.iter().find(|agent| agent.slot_id == slot_id) else {
            return Err(TeamError::InvalidRequest(format!(
                "invalid team mention slot_id: {slot_id}"
            )));
        };
        resolved.push(TeamMention {
            slot_id: agent.slot_id.clone(),
            name: single_line_name(&agent.name),
            role: agent.role,
        });
    }
    Ok(resolved)
}

/// Build the agent-facing `[[AION_TEAM_MENTIONS]]` block.
pub(crate) fn build_team_mentions_block(mentions: &[TeamMention]) -> String {
    let mut block = String::from(AIONUI_TEAM_MENTIONS_MARKER);
    block.push('\n');
    block.push_str(TEAM_MENTIONS_HINT);
    for mention in mentions {
        block.push('\n');
        block.push_str(&mention.name);
        block.push('\t');
        block.push_str(&mention.slot_id);
        block.push_str("\trole: ");
        block.push_str(&mention.role.to_string());
    }
    block.push('\n');
    block.push_str(AIONUI_TEAM_MENTIONS_END_MARKER);
    block
}

/// Insert the mentions block into the agent-visible message content.
///
/// When the content already carries an inlined `[[AION_FILES]]` tail (added by
/// the Team service before enqueue), the block goes BEFORE that marker so the
/// file block stays last (the frontend `parseFileMarker` treats every line
/// after `[[AION_FILES]]` as a path); otherwise the block is appended.
pub(crate) fn insert_team_mentions_block(content: &str, block: &str) -> String {
    if content.is_empty() {
        return block.to_owned();
    }
    let files_marker = format!("\n\n{AIONUI_FILES_MARKER}\n");
    if let Some(pos) = content.find(&files_marker) {
        let head = &content[..pos];
        let tail = &content[pos + 2..];
        if head.is_empty() {
            format!("{block}\n\n{tail}")
        } else {
            format!("{head}\n\n{block}\n\n{tail}")
        }
    } else {
        format!("{content}\n\n{block}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn agent(slot_id: &str, name: &str, role: TeammateRole) -> TeamAgent {
        TeamAgent {
            slot_id: slot_id.to_owned(),
            name: name.to_owned(),
            role,
            conversation_id: format!("conv-{slot_id}"),
            backend: "acp".to_owned(),
            model: "claude".to_owned(),
            assistant_id: None,
            status: None,
            conversation_type: None,
            cli_path: None,
            member_rules: None,
        }
    }

    fn roster() -> Vec<TeamAgent> {
        vec![
            agent("lead-1", "Lin", TeammateRole::Lead),
            agent("worker-1", "Ada", TeammateRole::Teammate),
            agent("worker-2", "Bob", TeammateRole::Teammate),
        ]
    }

    fn mentions(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    #[test]
    fn empty_mentions_is_a_noop() {
        assert_eq!(validate_mentions(&roster(), &[]).unwrap(), Vec::new());
        // An empty input must not even consult the roster.
        assert_eq!(validate_mentions(&[], &[]).unwrap(), Vec::new());
    }

    #[test]
    fn validate_mentions_trims_and_dedups_preserving_order() {
        let resolved = validate_mentions(&roster(), &mentions(&[" worker-2 ", "worker-1", "worker-2"])).unwrap();
        let slots: Vec<&str> = resolved.iter().map(|mention| mention.slot_id.as_str()).collect();
        assert_eq!(slots, vec!["worker-2", "worker-1"]);
        assert_eq!(resolved[0].name, "Bob");
        assert_eq!(resolved[0].role, TeammateRole::Teammate);
        assert_eq!(resolved[1].name, "Ada");
    }

    #[test]
    fn validate_mentions_resolves_lead_role_from_the_roster() {
        let resolved = validate_mentions(&roster(), &mentions(&["lead-1"])).unwrap();
        assert_eq!(
            resolved,
            vec![TeamMention {
                slot_id: "lead-1".to_owned(),
                name: "Lin".to_owned(),
                role: TeammateRole::Lead,
            }]
        );
    }

    #[test]
    fn validate_mentions_rejects_empty_unknown_foreign_and_removed_slots() {
        for bad in ["", "   ", "ghost", "other-team-slot"] {
            let err = validate_mentions(&roster(), &mentions(&[bad])).unwrap_err();
            assert!(
                matches!(&err, TeamError::InvalidRequest(message) if message.contains("team mention slot_id")),
                "input {bad:?} must be rejected with InvalidRequest, got {err:?}"
            );
        }
        // A slot that was removed from the roster is no longer valid.
        let without_worker = vec![agent("lead-1", "Lin", TeammateRole::Lead)];
        assert!(matches!(
            validate_mentions(&without_worker, &mentions(&["worker-1"])),
            Err(TeamError::InvalidRequest(_))
        ));
    }

    #[test]
    fn validate_mentions_rejects_more_than_twenty_entries() {
        let many: Vec<String> = (0..=MAX_TEAM_MENTIONS).map(|i| format!("slot-{i}")).collect();
        let err = validate_mentions(&roster(), &many).unwrap_err();
        assert!(
            matches!(&err, TeamError::InvalidRequest(message) if message.contains("at most 20 team mentions")),
            "got {err:?}"
        );
        // Exactly the limit is accepted (all entries valid members).
        let mut roster = roster();
        for i in 0..(MAX_TEAM_MENTIONS - 3) {
            roster.push(agent(
                &format!("extra-{i}"),
                &format!("Extra {i}"),
                TeammateRole::Teammate,
            ));
        }
        let at_limit: Vec<String> = roster.iter().map(|agent| agent.slot_id.clone()).collect();
        assert_eq!(at_limit.len(), MAX_TEAM_MENTIONS);
        assert_eq!(validate_mentions(&roster, &at_limit).unwrap().len(), MAX_TEAM_MENTIONS);
    }

    #[test]
    fn member_names_are_single_lined_in_the_block() {
        let roster = vec![agent("worker-1", "Ada\t{\nEvil}", TeammateRole::Teammate)];
        let resolved = validate_mentions(&roster, &mentions(&["worker-1"])).unwrap();
        assert_eq!(resolved[0].name, "Ada { Evil}");
        let block = build_team_mentions_block(&resolved);
        let member_lines: Vec<&str> = block.lines().filter(|line| line.contains("worker-1")).collect();
        assert_eq!(member_lines, vec!["Ada { Evil}\tworker-1\trole: teammate"]);
    }

    #[test]
    fn build_block_exact_bytes() {
        let resolved = validate_mentions(&roster(), &mentions(&["worker-1", "lead-1"])).unwrap();
        let block = build_team_mentions_block(&resolved);
        let lines: Vec<&str> = block.lines().collect();
        assert_eq!(lines.len(), 5, "{block}");
        assert_eq!(lines[0], "[[AION_TEAM_MENTIONS]]");
        assert_eq!(
            lines[1],
            "The user mentioned these team members in this message. Deliver to them with the existing \
             team_send_message tool (to: slot_id); this block alone sends nothing."
        );
        assert!(!lines[1].contains('\t'), "hint line must have no tab: {block}");
        assert_eq!(lines[2], "Ada\tworker-1\trole: teammate");
        assert_eq!(lines[3], "Lin\tlead-1\trole: lead");
        assert_eq!(lines[4], "[[/AION_TEAM_MENTIONS]]");
    }

    #[test]
    fn insert_block_appends_without_files_marker() {
        let block = "[[AION_TEAM_MENTIONS]]\nX\n[[/AION_TEAM_MENTIONS]]";
        assert_eq!(
            insert_team_mentions_block("please ask w1", block),
            format!("please ask w1\n\n{block}")
        );
        assert_eq!(insert_team_mentions_block("", block), block);
    }

    #[test]
    fn insert_block_precedes_files_marker() {
        let block = "[[AION_TEAM_MENTIONS]]\nX\n[[/AION_TEAM_MENTIONS]]";
        let content = "see this\n\n[[AION_FILES]]\n/tmp/a.png\n/tmp/b.png";
        let out = insert_team_mentions_block(content, block);
        assert_eq!(
            out,
            format!("see this\n\n{block}\n\n[[AION_FILES]]\n/tmp/a.png\n/tmp/b.png")
        );
        let mentions_pos = out.find("[[AION_TEAM_MENTIONS]]").unwrap();
        let files_pos = out.find("[[AION_FILES]]").unwrap();
        assert!(
            mentions_pos < files_pos,
            "mentions block must precede [[AION_FILES]]: {out}"
        );
        assert!(
            out.split_once("[[AION_FILES]]\n").unwrap().1 == "/tmp/a.png\n/tmp/b.png",
            "only file paths may follow the files marker: {out}"
        );
    }

    #[test]
    fn insert_block_handles_files_only_content() {
        let block = "[[AION_TEAM_MENTIONS]]\nX\n[[/AION_TEAM_MENTIONS]]";
        let content = "\n\n[[AION_FILES]]\n/tmp/a.png";
        let out = insert_team_mentions_block(content, block);
        assert_eq!(out, format!("{block}\n\n[[AION_FILES]]\n/tmp/a.png"));
    }
}
