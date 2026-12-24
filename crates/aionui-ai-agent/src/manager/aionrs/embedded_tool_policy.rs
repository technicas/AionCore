//! Embedded aionrs tool policy (BUG-122).
//!
//! AionCore delivers skills to the embedded aionrs backend through the
//! system-prompt skill index and the helper CLI (`injected` mode). When direct
//! skill roots are available on a desktop session (BUG-122 option B), the
//! native `Skill` tool is enabled instead and the host keeps owning the prompt
//! index. Otherwise `Skill` is denied: aionrs would advertise it with an empty
//! registry and fail every invocation. Denying `Skill` hides it from the tool
//! surface while keeping every other built-in and dynamically registered MCP
//! tool available.

use aion_agent::tool_policy::ToolPolicy;
use aionui_common::constants::{CUA_TOOL_NAMES, is_channel_conversation};

/// Tool policy applied to every embedded aionrs bootstrap (session agent and
/// provider health probe alike).
pub(crate) fn aionrs_embedded_tool_policy() -> ToolPolicy {
    aionrs_embedded_tool_policy_for_conversation(None, None, false)
}

/// Tool policy for one embedded aionrs session, given only the row `source`.
///
/// Kept for callers/tests that only know the source; production callers also
/// pass the persisted `channel_chat_id` via
/// [`aionrs_embedded_tool_policy_for_conversation`] because Slack/Discord
/// channel rows have `source = "aionui"`.
#[cfg(test)]
pub(crate) fn aionrs_embedded_tool_policy_for_source(source: Option<&str>) -> ToolPolicy {
    aionrs_embedded_tool_policy_for_conversation(source, None, false)
}

/// Tool policy for one embedded aionrs session.
///
/// `source` is the conversation source stored on the conversation row
/// (`aionui`, `telegram`, `lark`, `dingtalk`, `weixin`) and `channel_chat_id`
/// its persisted per-chat channel binding. A conversation is a channel session
/// when either signal says so (REQ-045): Slack/Discord channel rows keep
/// `source = "aionui"` and are only identifiable through `channel_chat_id`.
/// IM channel sessions have no interactive question card, so `AskUserQuestion`
/// is denied there (REQ-045 decision 2) to avoid a turn that waits forever.
///
/// `allow_skill` enables the native `Skill` tool on desktop sessions when the
/// host provides direct skill roots (BUG-122 option B). Channel sessions
/// ignore it and always deny `Skill`.
pub(crate) fn aionrs_embedded_tool_policy_for_conversation(
    source: Option<&str>,
    channel_chat_id: Option<&str>,
    allow_skill: bool,
) -> ToolPolicy {
    if is_channel_conversation(source, channel_chat_id) {
        // REQ-048: IM channel sessions have no plan-approval card either;
        // denying Enter/ExitPlanMode avoids a turn that waits forever for a
        // decision nobody can give.
        // REQ-052: the built-in CUA server drives the shared desktop and is
        // desktop-only; IM channels have no confirmation card to gate it, so
        // its tools are denied there as a second line of defence behind the
        // conversation MCP snapshot filter.
        // P5-1071: channel sessions are forced to session_mode=yolo and have
        // no interactive confirmation UI, so arbitrary shell execution must
        // not be available there. The background-task tools only operate on
        // commands launched by ExecCommand (explicit `run_in_background=true`
        // or auto-promoted foreground, P5-1312), and Monitor reads the same
        // output stream, so they are denied with it.
        let mut denied = vec!["Skill", "AskUserQuestion", "EnterPlanMode", "ExitPlanMode"];
        // Single-source channel shell deny list (P5-1071, shared with the
        // other backends' channel policy in `aionui_common::channel_tool_policy`).
        denied.extend(
            aionui_common::channel_tool_policy::CHANNEL_DENIED_SHELL_TOOLS_AIONRS
                .iter()
                .copied(),
        );
        denied.extend(CUA_TOOL_NAMES);
        ToolPolicy::deny(denied)
    } else if allow_skill {
        ToolPolicy::default()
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
    fn source_aionui_channel_chat_conversations_still_deny_ask_user_question() {
        // REQ-045 channel deny boundary: Slack/Discord channel rows persist
        // source = "aionui" together with a channel_chat_id. They are channel
        // sessions and must hit the same deny as lark/weixin/telegram/dingtalk.
        for chat_id in ["chat:1", "channel:42", "  user:123  "] {
            let policy = aionrs_embedded_tool_policy_for_conversation(Some("aionui"), Some(chat_id), false);
            assert!(!policy.allows("AskUserQuestion"), "chat_id={chat_id}");
            assert!(!policy.allows("EnterPlanMode"), "chat_id={chat_id}");
            assert!(!policy.allows("ExitPlanMode"), "chat_id={chat_id}");
            for tool in CUA_TOOL_NAMES {
                assert!(!policy.allows(tool), "chat_id={chat_id} must deny {tool}");
            }
            assert!(!policy.allows("Skill"), "chat_id={chat_id}");
        }
        // An empty/whitespace chat binding does not make a desktop row a channel.
        for chat_id in [None, Some(""), Some("   ")] {
            let policy = aionrs_embedded_tool_policy_for_conversation(Some("aionui"), chat_id, false);
            assert!(policy.allows("AskUserQuestion"), "chat_id={chat_id:?}");
            assert!(policy.allows("EnterPlanMode"), "chat_id={chat_id:?}");
            assert!(policy.allows("ExitPlanMode"), "chat_id={chat_id:?}");
        }
        // Channel platforms still deny even when no chat binding is present.
        let policy = aionrs_embedded_tool_policy_for_conversation(Some("lark"), None, false);
        assert!(!policy.allows("AskUserQuestion"));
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

    // P5-1071 (user decision): channel sessions are forced to session_mode=yolo
    // with no interactive confirmation UI, so shell execution must be denied
    // there. BashOutput/KillShell/ListBackgroundTasks only operate on
    // ExecCommand(run_in_background=true) tasks, so they are denied together
    // with ExecCommand. Desktop sessions keep all of them.
    // P5-1258: TaskOutput/TaskStop are the unified background-task entry points
    // over the same commands and follow the same channel deny. P5-1312: Monitor
    // reads the same background task output stream and is denied as well.
    #[test]
    fn channel_sessions_deny_exec_and_background_shell_tools() {
        const SHELL_TOOLS: [&str; 7] = [
            "ExecCommand",
            "BashOutput",
            "KillShell",
            "ListBackgroundTasks",
            "TaskOutput",
            "TaskStop",
            "Monitor",
        ];

        for source in ["lark", "weixin", "telegram", "dingtalk", "Lark"] {
            let policy = aionrs_embedded_tool_policy_for_source(Some(source));
            for tool in SHELL_TOOLS {
                assert!(!policy.allows(tool), "source={source} must deny {tool}");
            }
            assert!(policy.allows("Read"), "source={source}");
            assert!(policy.allows("Write"), "source={source}");
            assert!(policy.allows("Edit"), "source={source}");
            assert!(policy.allows("ApplyPatch"), "source={source}");
            assert!(policy.allows("Memory"), "source={source}");
        }

        for chat_id in ["chat:1", "channel:42", "  user:123  "] {
            let policy = aionrs_embedded_tool_policy_for_conversation(Some("aionui"), Some(chat_id), false);
            for tool in SHELL_TOOLS {
                assert!(!policy.allows(tool), "chat_id={chat_id} must deny {tool}");
            }
        }

        for source in [None, Some(""), Some("aionui"), Some("AionUI")] {
            let policy = aionrs_embedded_tool_policy_for_source(source);
            for tool in SHELL_TOOLS {
                assert!(policy.allows(tool), "source={source:?} must allow {tool}");
            }
        }
        for chat_id in [None, Some(""), Some("   ")] {
            let policy = aionrs_embedded_tool_policy_for_conversation(Some("aionui"), chat_id, false);
            for tool in SHELL_TOOLS {
                assert!(policy.allows(tool), "chat_id={chat_id:?} must allow {tool}");
            }
        }
    }

    #[test]
    fn desktop_allow_skill_enables_native_skill_and_keeps_other_tools() {
        let policy = aionrs_embedded_tool_policy_for_conversation(Some("aionui"), None, true);
        assert!(
            policy.allows("Skill"),
            "desktop session with skill roots must allow Skill"
        );
        for allowed in [
            "Read",
            "Write",
            "Edit",
            "ExecCommand",
            "AskUserQuestion",
            "EnterPlanMode",
            "ExitPlanMode",
        ] {
            assert!(policy.allows(allowed), "{allowed} must stay available");
        }
        for tool in CUA_TOOL_NAMES {
            assert!(policy.allows(tool), "{tool} must stay available on desktop");
        }
    }

    #[test]
    fn desktop_without_skill_roots_keeps_skill_denied() {
        for chat_id in [None, Some(""), Some("   ")] {
            let policy = aionrs_embedded_tool_policy_for_conversation(Some("aionui"), chat_id, false);
            assert!(!policy.allows("Skill"), "chat_id={chat_id:?}");
        }
    }

    #[test]
    fn channel_sessions_deny_skill_even_when_allow_skill_is_true() {
        for (source, chat_id) in [
            (Some("lark"), None),
            (Some("weixin"), None),
            (Some("telegram"), None),
            (Some("dingtalk"), None),
            (Some("aionui"), Some("chat:1")),
            (Some("aionui"), Some("channel:42")),
        ] {
            let policy = aionrs_embedded_tool_policy_for_conversation(source, chat_id, true);
            assert!(!policy.allows("Skill"), "source={source:?} chat_id={chat_id:?}");
            assert!(
                !policy.allows("AskUserQuestion"),
                "source={source:?} chat_id={chat_id:?}"
            );
        }
    }

    #[test]
    fn health_probe_policy_keeps_skill_denied() {
        let policy = aionrs_embedded_tool_policy();
        assert!(!policy.allows("Skill"), "health probe must keep Skill denied");
        assert!(policy.allows("Read"));
    }
}
