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
///
/// P5-1258: `TaskOutput` / `TaskStop` are the unified background-task entry
/// points over the same commands as `BashOutput` / `KillShell`, so they belong
/// to the same deny group. P5-1312: `Monitor` reads the same background task
/// output stream and is denied in channels too.
pub const CHANNEL_DENIED_SHELL_TOOLS_AIONRS: &[&str] = &[
    "ExecCommand",
    "BashOutput",
    "KillShell",
    "ListBackgroundTasks",
    "TaskOutput",
    "TaskStop",
    "Monitor",
];

/// Claude Code CLI shell/exec tool names denied in channel sessions.
///
/// P5-1377 hardening (P5-1380 live probe): on claude 2.1.347, denying `Bash`
/// already cascades to remove `Monitor` from the session's `tools[]` (and
/// `PowerShell` under the default config). Listing `Monitor` explicitly is
/// defense-in-depth for versions or configurations without that cascade, since
/// its `command` input executes shell commands/scripts. `TaskStop` only stops
/// tasks and does not execute commands, so it stays out of this list.
pub const CHANNEL_DENIED_SHELL_TOOLS_CLAUDE: &[&str] = &["Bash", "PowerShell", "Monitor"];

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

// ---------------------------------------------------------------------------
// P5-1166 (BUG-182): fail-closed channel shell policy decision.
// ---------------------------------------------------------------------------

/// Marker embedded in the rejection message so the channel error mapper can
/// surface a clear user notice without parsing backend-specific text.
pub const CHANNEL_SHELL_POLICY_MARKER: &str = "channel shell policy";

/// Rejection reasons for backends/modes where the host cannot enforce a
/// shell/exec deny in channel sessions.
pub const CHANNEL_SHELL_POLICY_REASON_CODEX: &str = "codex has no verified host tool-deny control";
pub const CHANNEL_SHELL_POLICY_REASON_ACP_FULL_AUTO: &str =
    "generic ACP backend in full-auto mode may run shell without a permission request";
pub const CHANNEL_SHELL_POLICY_REASON_ACP_UNVERIFIED: &str =
    "generic ACP backend has no verified host shell-deny control";
pub const CHANNEL_SHELL_POLICY_REASON_ANTIGRAVITY_NO_HOOK: &str = "antigravity hook callback is not configured";

/// Which runtime route a channel backend configuration resolves to, mirroring
/// `factory/acp.rs::route_for_backend` and the channel agent config.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChannelBackendRoute {
    Aionrs,
    ClaudeDirect,
    CodexDirect,
    Antigravity,
    AcpGeneric,
}

impl ChannelBackendRoute {
    /// Derive the route from a channel agent configuration (`agent_type` plus
    /// the optional vendor `backend` slug).
    pub fn from_channel_config(agent_type: &str, backend: Option<&str>) -> Self {
        match agent_type.trim() {
            "aionrs" | "aion-cli" => Self::Aionrs,
            "antigravity" => Self::Antigravity,
            _ => match backend.map(str::trim) {
                Some("claude") => Self::ClaudeDirect,
                Some("codex") => Self::CodexDirect,
                Some("antigravity") => Self::Antigravity,
                _ => Self::AcpGeneric,
            },
        }
    }
}

/// Outcome of the host-side channel shell policy for one backend/mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChannelShellDenyPlan {
    /// A host-level control enforces the shell/exec deny.
    Enforced {
        mechanism: &'static str,
        denied_tools: &'static [&'static str],
    },
    /// The host cannot guarantee a shell/exec deny for this combination; a
    /// channel session must be rejected (fail-closed) instead of run.
    Unenforceable { reason: &'static str },
}

impl ChannelShellDenyPlan {
    pub fn is_enforced(&self) -> bool {
        matches!(self, Self::Enforced { .. })
    }

    pub fn rejection_reason(&self) -> Option<&'static str> {
        match self {
            Self::Enforced { .. } => None,
            Self::Unenforceable { reason } => Some(*reason),
        }
    }
}

/// Whether `mode` is one of the full-auto / no-prompt modes for a channel
/// session. `yolo_id` is the catalog row's native yolo mode id, if any.
pub fn is_full_auto_channel_mode(mode: Option<&str>, yolo_id: Option<&str>) -> bool {
    let Some(mode) = mode.map(str::trim).filter(|value| !value.is_empty()) else {
        return false;
    };
    const FULL_AUTO_ALIASES: &[&str] = &[
        "yolo",
        "yoloNoSandbox",
        "bypassPermissions",
        "full-access",
        "agent-full-access",
        ":danger-full-access",
    ];
    if FULL_AUTO_ALIASES.iter().any(|alias| mode.eq_ignore_ascii_case(alias)) {
        return true;
    }
    yolo_id
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .is_some_and(|native| mode.eq_ignore_ascii_case(native))
}

/// Decide whether a channel session can enforce the host shell/exec deny.
///
/// Desktop sessions are never restricted. Channel sessions are `Enforced` only
/// where the host has a real control surface; everything else is
/// `Unenforceable` so callers can fail closed.
pub fn channel_shell_deny_plan(
    route: ChannelBackendRoute,
    is_channel: bool,
    effective_mode: Option<&str>,
    yolo_id: Option<&str>,
    antigravity_hook_configured: bool,
) -> ChannelShellDenyPlan {
    if !is_channel {
        return ChannelShellDenyPlan::Enforced {
            mechanism: "desktop",
            denied_tools: &[],
        };
    }
    match route {
        ChannelBackendRoute::Aionrs => ChannelShellDenyPlan::Enforced {
            mechanism: "aionrs_tool_policy",
            denied_tools: CHANNEL_DENIED_SHELL_TOOLS_AIONRS,
        },
        ChannelBackendRoute::ClaudeDirect => ChannelShellDenyPlan::Enforced {
            mechanism: "claude_disallowed_tools",
            denied_tools: CHANNEL_DENIED_SHELL_TOOLS_CLAUDE,
        },
        ChannelBackendRoute::Antigravity => {
            if antigravity_hook_configured {
                ChannelShellDenyPlan::Enforced {
                    mechanism: "antigravity_hook",
                    denied_tools: CHANNEL_DENIED_SHELL_TOOLS_ANTIGRAVITY,
                }
            } else {
                ChannelShellDenyPlan::Unenforceable {
                    reason: CHANNEL_SHELL_POLICY_REASON_ANTIGRAVITY_NO_HOOK,
                }
            }
        }
        ChannelBackendRoute::CodexDirect => ChannelShellDenyPlan::Unenforceable {
            reason: CHANNEL_SHELL_POLICY_REASON_CODEX,
        },
        ChannelBackendRoute::AcpGeneric => {
            let reason = if is_full_auto_channel_mode(effective_mode, yolo_id) {
                CHANNEL_SHELL_POLICY_REASON_ACP_FULL_AUTO
            } else {
                CHANNEL_SHELL_POLICY_REASON_ACP_UNVERIFIED
            };
            ChannelShellDenyPlan::Unenforceable { reason }
        }
    }
}

/// Build the rejection message embedded in `AgentError` / `ChannelError`.
pub fn format_channel_shell_policy_rejection(reason: &str) -> String {
    format!("{CHANNEL_SHELL_POLICY_MARKER}: {reason}")
}

/// Whether an error message came from the channel shell policy rejection.
pub fn is_channel_shell_policy_rejection(message: &str) -> bool {
    message.contains(CHANNEL_SHELL_POLICY_MARKER)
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
            assert!(
                is_channel_denied_shell_tool(source, chat_id, ChannelShellBackend::Claude, "Monitor"),
                "source={source:?} chat_id={chat_id:?} tool=Monitor"
            );
            assert!(is_channel_denied_shell_tool(
                source,
                chat_id,
                ChannelShellBackend::Antigravity,
                "run_command"
            ));
        }
    }

    #[test]
    fn aionrs_channel_deny_includes_unified_task_output_and_stop() {
        for tool in ["TaskOutput", "TaskStop", "Monitor"] {
            assert!(
                CHANNEL_DENIED_SHELL_TOOLS_AIONRS.contains(&tool),
                "{tool} must be in the aionrs channel shell deny list"
            );
            assert!(
                is_channel_denied_shell_tool(Some("lark"), None, ChannelShellBackend::Aionrs, tool),
                "channel session must deny {tool}"
            );
            assert!(
                !is_channel_denied_shell_tool(None, None, ChannelShellBackend::Aionrs, tool),
                "desktop session must allow {tool}"
            );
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
        assert_eq!(claude_channel_disallowed_tools_value(), "Bash,PowerShell,Monitor");
    }

    #[test]
    fn claude_channel_deny_includes_monitor_and_desktop_allows_it() {
        assert!(
            CHANNEL_DENIED_SHELL_TOOLS_CLAUDE.contains(&"Monitor"),
            "Monitor must be in the Claude channel deny list"
        );
        assert_eq!(
            claude_channel_disallowed_tools_value(),
            "Bash,PowerShell,Monitor",
            "the --disallowed-tools value must carry Monitor"
        );
        assert!(is_channel_denied_shell_tool(
            Some("lark"),
            None,
            ChannelShellBackend::Claude,
            "Monitor"
        ));
        assert!(is_channel_denied_shell_tool(
            None,
            Some("chat:1"),
            ChannelShellBackend::Claude,
            "Monitor"
        ));
        assert!(
            !is_channel_denied_shell_tool(None, None, ChannelShellBackend::Claude, "Monitor"),
            "desktop sessions must keep Monitor"
        );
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

    // P5-1166: fail-closed channel shell policy decision.

    const ALL_ROUTES: [ChannelBackendRoute; 5] = [
        ChannelBackendRoute::Aionrs,
        ChannelBackendRoute::ClaudeDirect,
        ChannelBackendRoute::CodexDirect,
        ChannelBackendRoute::Antigravity,
        ChannelBackendRoute::AcpGeneric,
    ];

    #[test]
    fn desktop_sessions_are_never_rejected_by_the_channel_policy() {
        for route in ALL_ROUTES {
            for hook in [true, false] {
                let plan = channel_shell_deny_plan(route, false, Some("yolo"), Some("agent-full-access"), hook);
                assert!(plan.is_enforced(), "route={route:?} hook={hook} plan={plan:?}");
                assert_eq!(plan.rejection_reason(), None);
            }
        }
    }

    #[test]
    fn enforced_backends_keep_their_verified_deny_surface() {
        let aionrs = channel_shell_deny_plan(ChannelBackendRoute::Aionrs, true, Some("yolo"), None, false);
        assert_eq!(
            aionrs,
            ChannelShellDenyPlan::Enforced {
                mechanism: "aionrs_tool_policy",
                denied_tools: CHANNEL_DENIED_SHELL_TOOLS_AIONRS,
            }
        );
        let claude = channel_shell_deny_plan(
            ChannelBackendRoute::ClaudeDirect,
            true,
            Some("bypassPermissions"),
            None,
            false,
        );
        assert_eq!(
            claude,
            ChannelShellDenyPlan::Enforced {
                mechanism: "claude_disallowed_tools",
                denied_tools: CHANNEL_DENIED_SHELL_TOOLS_CLAUDE,
            }
        );
        let antigravity = channel_shell_deny_plan(ChannelBackendRoute::Antigravity, true, Some("yolo"), None, true);
        assert_eq!(
            antigravity,
            ChannelShellDenyPlan::Enforced {
                mechanism: "antigravity_hook",
                denied_tools: CHANNEL_DENIED_SHELL_TOOLS_ANTIGRAVITY,
            }
        );
    }

    #[test]
    fn codex_and_generic_acp_are_unenforceable_in_channel_sessions() {
        let codex = channel_shell_deny_plan(
            ChannelBackendRoute::CodexDirect,
            true,
            Some("agent-full-access"),
            None,
            true,
        );
        assert_eq!(
            codex,
            ChannelShellDenyPlan::Unenforceable {
                reason: CHANNEL_SHELL_POLICY_REASON_CODEX
            }
        );
        for mode in [
            "yolo",
            "yoloNoSandbox",
            "bypassPermissions",
            "full-access",
            "agent-full-access",
            ":danger-full-access",
        ] {
            let plan = channel_shell_deny_plan(ChannelBackendRoute::AcpGeneric, true, Some(mode), None, true);
            assert_eq!(
                plan,
                ChannelShellDenyPlan::Unenforceable {
                    reason: CHANNEL_SHELL_POLICY_REASON_ACP_FULL_AUTO
                },
                "mode={mode}"
            );
        }
        let native = channel_shell_deny_plan(
            ChannelBackendRoute::AcpGeneric,
            true,
            Some("build"),
            Some("build"),
            true,
        );
        assert_eq!(
            native,
            ChannelShellDenyPlan::Unenforceable {
                reason: CHANNEL_SHELL_POLICY_REASON_ACP_FULL_AUTO
            }
        );
        let default = channel_shell_deny_plan(ChannelBackendRoute::AcpGeneric, true, Some("default"), None, true);
        assert_eq!(
            default,
            ChannelShellDenyPlan::Unenforceable {
                reason: CHANNEL_SHELL_POLICY_REASON_ACP_UNVERIFIED
            }
        );
    }

    #[test]
    fn antigravity_channel_without_a_hook_callback_is_unenforceable() {
        let plan = channel_shell_deny_plan(ChannelBackendRoute::Antigravity, true, Some("yolo"), None, false);
        assert_eq!(
            plan,
            ChannelShellDenyPlan::Unenforceable {
                reason: CHANNEL_SHELL_POLICY_REASON_ANTIGRAVITY_NO_HOOK
            }
        );
    }

    #[test]
    fn full_auto_mode_detection_covers_aliases_and_catalog_yolo_id() {
        for mode in [
            Some("yolo"),
            Some("yoloNoSandbox"),
            Some("bypassPermissions"),
            Some("full-access"),
            Some("agent-full-access"),
            Some(":danger-full-access"),
        ] {
            assert!(is_full_auto_channel_mode(mode, None), "mode={mode:?}");
        }
        assert!(is_full_auto_channel_mode(Some("build"), Some("build")));
        assert!(!is_full_auto_channel_mode(Some("default"), Some("build")));
        assert!(!is_full_auto_channel_mode(None, Some("yolo")));
        assert!(!is_full_auto_channel_mode(Some("  "), Some("yolo")));
    }

    #[test]
    fn channel_config_route_mapping_matches_factory_routing() {
        assert_eq!(
            ChannelBackendRoute::from_channel_config("aionrs", None),
            ChannelBackendRoute::Aionrs
        );
        assert_eq!(
            ChannelBackendRoute::from_channel_config("acp", Some("claude")),
            ChannelBackendRoute::ClaudeDirect
        );
        assert_eq!(
            ChannelBackendRoute::from_channel_config("acp", Some("codex")),
            ChannelBackendRoute::CodexDirect
        );
        assert_eq!(
            ChannelBackendRoute::from_channel_config("antigravity", None),
            ChannelBackendRoute::Antigravity
        );
        assert_eq!(
            ChannelBackendRoute::from_channel_config("acp", Some("antigravity")),
            ChannelBackendRoute::Antigravity
        );
        assert_eq!(
            ChannelBackendRoute::from_channel_config("acp", Some("gemini")),
            ChannelBackendRoute::AcpGeneric
        );
        assert_eq!(
            ChannelBackendRoute::from_channel_config("acp", None),
            ChannelBackendRoute::AcpGeneric
        );
    }

    #[test]
    fn rejection_message_round_trips_the_policy_marker() {
        let message = format_channel_shell_policy_rejection(CHANNEL_SHELL_POLICY_REASON_CODEX);
        assert!(message.starts_with(CHANNEL_SHELL_POLICY_MARKER));
        assert!(message.contains(CHANNEL_SHELL_POLICY_REASON_CODEX));
        assert!(is_channel_shell_policy_rejection(&message));
        assert!(!is_channel_shell_policy_rejection("Bad request: unrelated"));
    }
}
