//! Embedded aionrs tool policy (BUG-122).
//!
//! AionCore delivers skills to the embedded aionrs backend through the
//! system-prompt skill index and the helper CLI (`injected` mode), not through
//! aionrs's native `Skill` tool. aionrs registers that tool unconditionally
//! with the skills loaded from the workspace, so without this policy it would
//! be advertised with an empty registry and fail every invocation. Denying
//! `Skill` hides it from the tool surface while keeping every other built-in
//! and dynamically registered MCP tool available.

use aion_agent::tool_policy::ToolPolicy;
use aionui_common::constants::{CUA_TOOL_NAMES, is_channel_conversation_source};

/// Tool policy applied to every embedded aionrs bootstrap (session agent and
/// provider health probe alike).
pub(crate) fn aionrs_embedded_tool_policy() -> ToolPolicy {
    aionrs_embedded_tool_policy_for_source(None)
}

/// Tool policy for one embedded aionrs session.
///
/// `source` is the conversation source stored on the conversation row
/// (`aionui`, `telegram`, `lark`, `dingtalk`, `weixin`). IM channel sessions
/// have no interactive question card, so `AskUserQuestion` is denied there
/// (REQ-045 decision 2) to avoid a turn that waits forever.
pub(crate) fn aionrs_embedded_tool_policy_for_source(source: Option<&str>) -> ToolPolicy {
    if is_channel_conversation_source(source) {
        // REQ-048: IM channel sessions have no plan-approval card either;
        // denying Enter/ExitPlanMode avoids a turn that waits forever for a
        // decision nobody can give.
        // REQ-052: the built-in CUA server drives the shared desktop and is
        // desktop-only; IM channels have no confirmation card to gate it, so
        // its tools are denied there as a second line of defence behind the
        // conversation MCP snapshot filter.
        let mut denied = vec!["Skill", "AskUserQuestion", "EnterPlanMode", "ExitPlanMode"];
        denied.extend(CUA_TOOL_NAMES);
        ToolPolicy::deny(denied)
    } else {
        ToolPolicy::deny(["Skill"])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn denies_skill_tool_and_keeps_other_tools_available() {
        let policy = aionrs_embedded_tool_policy();

        assert!(!policy.allows("Skill"), "native Skill tool must be excluded");
        for allowed in [
            "Read",
            "Write",
            "Edit",
            "ExecCommand",
            "ToolSearch",
            "Memory",
            "AskUserQuestion",
            "mcp__team__send",
        ] {
            assert!(policy.allows(allowed), "{allowed} must stay available");
        }
    }

    #[test]
    fn channel_sources_deny_ask_user_question() {
        for source in ["lark", "weixin", "telegram", "dingtalk", "Lark"] {
            let policy = aionrs_embedded_tool_policy_for_source(Some(source));
            assert!(!policy.allows("Skill"), "source={source}");
            assert!(!policy.allows("AskUserQuestion"), "source={source}");
            // REQ-048: no plan approval card in IM channels.
            assert!(!policy.allows("EnterPlanMode"), "source={source}");
            assert!(!policy.allows("ExitPlanMode"), "source={source}");
            assert!(policy.allows("Memory"), "source={source}");
            assert!(policy.allows("Read"), "source={source}");
        }
    }

    #[test]
    fn channel_sources_deny_cua_tools_desktop_allows_them() {
        for source in ["lark", "weixin", "telegram", "dingtalk", "Lark"] {
            let policy = aionrs_embedded_tool_policy_for_source(Some(source));
            for tool in CUA_TOOL_NAMES {
                assert!(!policy.allows(tool), "source={source} must deny {tool}");
            }
        }
        for source in [None, Some(""), Some("aionui"), Some("AionUI")] {
            let policy = aionrs_embedded_tool_policy_for_source(source);
            for tool in CUA_TOOL_NAMES {
                assert!(policy.allows(tool), "source={source:?} must allow {tool}");
            }
        }
    }

    #[test]
    fn apply_patch_and_read_are_governed_by_policy_not_denied() {
        // REQ-047: ApplyPatch rides the ordinary ToolPolicy / approval path
        // (Edit category); the embedded policy does not deny it.
        for policy in [
            aionrs_embedded_tool_policy(),
            aionrs_embedded_tool_policy_for_source(Some("lark")),
        ] {
            assert!(policy.allows("ApplyPatch"));
            assert!(policy.allows("Read"));
            assert!(policy.allows("Write"));
            assert!(policy.allows("Edit"));
        }
    }

    #[test]
    fn grep_glob_and_mcp_resource_tools_are_allowed_by_policy() {
        // REQ-051: new Grep/Glob parameters and the MCP resource tools ride the
        // ordinary ToolPolicy (phase B adds no channel-specific deny).
        for policy in [
            aionrs_embedded_tool_policy(),
            aionrs_embedded_tool_policy_for_source(Some("lark")),
        ] {
            for tool in ["Grep", "Glob", "ListMcpResources", "ReadMcpResource"] {
                assert!(policy.allows(tool), "{tool} must stay allowed by the embedded policy");
            }
        }
    }

    #[test]
    fn aionui_and_missing_sources_allow_ask_user_question() {
        for source in [None, Some(""), Some("aionui"), Some("AionUI")] {
            let policy = aionrs_embedded_tool_policy_for_source(source);
            assert!(policy.allows("AskUserQuestion"), "source={source:?}");
            assert!(!policy.allows("Skill"), "source={source:?}");
            // REQ-048: plan tools stay available for interactive aionui sessions.
            assert!(policy.allows("EnterPlanMode"), "source={source:?}");
            assert!(policy.allows("ExitPlanMode"), "source={source:?}");
        }
    }
}
