//! Host-side shell/exec deny policy for IM channel sessions (BUG-182, P5-1073).
//!
//! Channel sessions are forced to yolo/full-auto and have no interactive
//! confirmation UI, so arbitrary shell execution must not be available there.
//! Write/Edit/ApplyPatch stay allowed so channel users can still produce files.
//!
//! The single source of truth for "is this a channel conversation" is
//! [`crate::constants::is_channel_conversation`]; this module maps that decision
//! to each backend's own shell tool names. Desktop sessions get an empty set.

use crate::constants::is_channel_conversation;

/// Which backend's tool vocabulary is being checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChannelShellBackend {
    /// Embedded aionrs runtime tool names (P5-1071, already enforced).
    Aionrs,
    /// Claude Code CLI tool names (`claude 2.1.347` init `tools[]` on Windows:
    /// `Bash` and `PowerShell`; verified live 2026-12-21).
    Claude,
    /// Antigravity (`agy`) PreToolUse hook tool names (`run_command`, verified
    /// against the captured sample in `aionui-api-types/src/antigravity_hook.rs`).
    Antigravity,
}

/// aionrs shell/exec tool names denied in channel sessions (P5-1071).
pub const CHANNEL_DENIED_SHELL_TOOLS_AIONRS: &[&str] =
    &["ExecCommand", "BashOutput", "KillShell", "ListBackgroundTasks"];

/// Claude Code CLI shell/exec tool names denied in channel sessions.
pub const CHANNEL_DENIED_SHELL_TOOLS_CLAUDE: &[&str] = &["Bash", "PowerShell"];

/// Antigravity hook tool names denied in channel sessions.
pub const CHANNEL_DENIED_SHELL_TOOLS_ANTIGRAVITY: &[&str] = &["run_command"];

/// ACP permission-request titles treated as shell tools (lowercase, matched
/// against the title head before `:`/`(`). ACP's protocol-level `ToolKind::Execute`
/// ("Running commands or code") is the primary signal; this list supplements
/// requests that carry a shell tool title without a kind.
pub const CHANNEL_DENIED_ACP_SHELL_TOOL_TITLES: &[&str] = &["bash", "powershell", "shell", "run_command"];

/// Shell/exec tool names denied for `backend` in this conversation.
///
/// Returns an empty slice for desktop conversations. Uses
/// [`is_channel_conversation`] so channel `source` and the persisted
/// `channel_chat_id` (Slack/Discord rows carry `source = "aionui"`) agree with
/// every other channel check in the app.
pub fn channel_denied_shell_tools_for(
    source: Option<&str>,
    channel_chat_id: Option<&str>,
    backend: ChannelShellBackend,
) -> &'static [&'static str] {
    if !is_channel_conversation(source, channel_chat_id) {
        return &[];
    }
    denied_shell_tools_for_backend(backend)
}

/// Backend-scoped shell/exec deny list, independent of the channel predicate.
/// For callers that already hold a channel decision (e.g. the Antigravity hook
/// token registry carries the flag minted from `is_channel_conversation`).
pub fn denied_shell_tools_for_backend(backend: ChannelShellBackend) -> &'static [&'static str] {
    match backend {
        ChannelShellBackend::Aionrs => CHANNEL_DENIED_SHELL_TOOLS_AIONRS,
        ChannelShellBackend::Claude => CHANNEL_DENIED_SHELL_TOOLS_CLAUDE,
        ChannelShellBackend::Antigravity => CHANNEL_DENIED_SHELL_TOOLS_ANTIGRAVITY,
    }
}

/// Whether `tool_name` is in `backend`'s shell/exec deny list.
pub fn is_denied_shell_tool_for_backend(backend: ChannelShellBackend, tool_name: &str) -> bool {
    denied_shell_tools_for_backend(backend).contains(&tool_name)
}

/// Whether `tool_name` is a denied shell/exec tool for this conversation.
pub fn is_channel_denied_shell_tool(
    source: Option<&str>,
    channel_chat_id: Option<&str>,
    backend: ChannelShellBackend,
    tool_name: &str,
) -> bool {
    is_channel_conversation(source, channel_chat_id) && is_denied_shell_tool_for_backend(backend, tool_name)
}

/// Comma-separated value for Claude's `--disallowed-tools` flag.
pub fn claude_channel_disallowed_tools_value() -> String {
    CHANNEL_DENIED_SHELL_TOOLS_CLAUDE.join(",")
}

/// Whether an ACP permission request title names a shell/exec tool.
pub fn is_channel_denied_acp_shell_tool_title(title: &str) -> bool {
    let normalized = title.trim().to_ascii_lowercase();
    let head = normalized.split([':', '(']).next().unwrap_or_default().trim();
    CHANNEL_DENIED_ACP_SHELL_TOOL_TITLES.contains(&head)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL_BACKENDS: [ChannelShellBackend; 3] = [
        ChannelShellBackend::Aionrs,
        ChannelShellBackend::Claude,
        ChannelShellBackend::Antigravity,
    ];

    #[test]
    fn desktop_conversations_are_never_denied() {
        for source in [None, Some(""), Some("aionui"), Some("AionUI")] {
            for chat_id in [None, Some(""), Some("   ")] {
                for backend in ALL_BACKENDS {
                    assert!(
                        channel_denied_shell_tools_for(source, chat_id, backend).is_empty(),
                        "desktop source={source:?} chat_id={chat_id:?} backend={backend:?}"
                    );
                }
                assert!(!is_channel_denied_shell_tool(
                    source,
                    chat_id,
                    ChannelShellBackend::Claude,
                    "Bash"
                ));
                assert!(!is_channel_denied_shell_tool(
                    source,
                    chat_id,
                    ChannelShellBackend::Antigravity,
                    "run_command"
                ));
                assert!(!is_channel_denied_shell_tool(
                    source,
                    chat_id,
                    ChannelShellBackend::Aionrs,
                    "ExecCommand"
                ));
            }
        }
    }

    #[test]
    fn channel_source_and_channel_chat_id_both_trigger_the_shell_deny() {
        // Channel platform source without a chat binding, and Slack/Discord
        // rows (source=aionui) carrying a non-empty channel_chat_id.
        let channel_signals: [(Option<&str>, Option<&str>); 4] = [
            (Some("lark"), None),
            (Some("weixin"), None),
            (Some("aionui"), Some("chat:1")),
            (None, Some("  user:123 ")),
        ];
        for (source, chat_id) in channel_signals {
            for tool in CHANNEL_DENIED_SHELL_TOOLS_AIONRS {
                assert!(
                    is_channel_denied_shell_tool(source, chat_id, ChannelShellBackend::Aionrs, tool),
                    "source={source:?} chat_id={chat_id:?} tool={tool}"
                );
            }
            for tool in CHANNEL_DENIED_SHELL_TOOLS_CLAUDE {
                assert!(
                    is_channel_denied_shell_tool(source, chat_id, ChannelShellBackend::Claude, tool),
                    "source={source:?} chat_id={chat_id:?} tool={tool}"
                );
            }
            assert!(is_channel_denied_shell_tool(
                source,
                chat_id,
                ChannelShellBackend::Antigravity,
                "run_command"
            ));
        }
    }

    #[test]
    fn non_shell_tools_stay_allowed_in_channel_sessions() {
        for tool in ["Write", "Edit", "ApplyPatch", "Read", "view_file", "edit_file"] {
            for backend in ALL_BACKENDS {
                assert!(
                    !is_channel_denied_shell_tool(Some("lark"), None, backend, tool),
                    "backend={backend:?} tool={tool}"
                );
            }
        }
    }

    #[test]
    fn claude_disallowed_tools_value_lists_every_shell_tool() {
        assert_eq!(claude_channel_disallowed_tools_value(), "Bash,PowerShell");
    }

    #[test]
    fn acp_shell_titles_match_known_shell_names_only() {
        for title in ["Bash", "bash", "Bash: rm -rf /", "PowerShell", "run_command", "shell"] {
            assert!(is_channel_denied_acp_shell_tool_title(title), "title={title}");
        }
        for title in ["Write file", "Edit", "mcp__aionui-team__team_members", "Read", ""] {
            assert!(!is_channel_denied_acp_shell_tool_title(title), "title={title}");
        }
    }
}
