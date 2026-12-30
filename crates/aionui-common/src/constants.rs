// --- File processing ---

pub const AIONUI_TIMESTAMP_SEPARATOR: &str = "_aionui_";
pub const AIONUI_FILES_MARKER: &str = "[[AION_FILES]]";

// --- Cross-session messaging ---

/// Sender-side block appended to a user message that referenced other
/// conversations with `@@`. Carries name + id + workspace per target so the
/// agent knows whether relative paths are meaningful to the recipient.
pub const AIONUI_SESSIONS_MARKER: &str = "[[AION_SESSIONS]]";
pub const AIONUI_SESSIONS_END_MARKER: &str = "[[/AION_SESSIONS]]";

/// Agent-facing block appended to a team conversation user message that
/// mentioned members of the same team (REQ-027 option A). Lists the mentioned
/// members and points the receiving agent at the existing `team_send_message`
/// tool; the block alone delivers nothing.
pub const AIONUI_TEAM_MENTIONS_MARKER: &str = "[[AION_TEAM_MENTIONS]]";
pub const AIONUI_TEAM_MENTIONS_END_MARKER: &str = "[[/AION_TEAM_MENTIONS]]";

/// Recipient-side block prepended to a cross-session delivery. Tells the
/// receiving agent who sent it, whether the sender's workspace matches, and
/// the reply address.
pub const AIONUI_SESSION_MESSAGE_MARKER: &str = "[[AION_SESSION_MESSAGE]]";
pub const AIONUI_SESSION_MESSAGE_END_MARKER: &str = "[[/AION_SESSION_MESSAGE]]";

/// Notice code for a completed context compaction (BUG-045).
///
/// A compaction rewrites the context, but the CLI reports no non-zero usage for
/// it — the usage indicator holds the pre-compaction figure until the next real
/// turn. The claude adapter emits this notice on `compact_boundary` so the
/// conversation layer can surface a tip while no turn relay owns the stream;
/// the frontend may translate it by code.
pub const CODE_COMPACTION_COMPLETED: &str = "COMPACTION_COMPLETED";

// --- WebSocket ---

pub const HEARTBEAT_INTERVAL_MS: u64 = 30_000;
pub const HEARTBEAT_TIMEOUT_MS: u64 = 60_000;
pub const WS_CLOSE_NORMAL: u16 = 1000;
pub const WS_CLOSE_POLICY_VIOLATION: u16 = 1008;

// --- Authentication ---

/// Human-readable session lifetime label. Currently unused; kept consistent
/// with the real JWT/cookie lifetime (30 days).
pub const SESSION_EXPIRY: &str = "30d";
pub const COOKIE_NAME: &str = "aionui-session";
pub const COOKIE_MAX_AGE_DAYS: u32 = 30;
pub const CSRF_COOKIE_NAME: &str = "aionui-csrf-token";
pub const CSRF_HEADER_NAME: &str = "x-csrf-token";

/// Cookie carrying the refresh token.
///
/// Distinct from the access-token session cookie so the two credential roles
/// never share a container.
pub const REFRESH_COOKIE_NAME: &str = "aionui-refresh";
/// Path the refresh cookie is scoped to. The browser attaches it only when
/// calling the refresh endpoint, keeping the long-lived credential off every
/// ordinary API/WebSocket request.
pub const REFRESH_COOKIE_PATH: &str = "/api/auth/refresh";
/// Refresh-token / refresh-cookie lifetime in days. This is the window in which
/// a session can be renewed without re-authenticating.
pub const REFRESH_COOKIE_MAX_AGE_DAYS: u32 = 30;

// --- Server ---

pub const DEFAULT_HOST: &str = "127.0.0.1";
pub const REMOTE_HOST: &str = "0.0.0.0";
pub const DEFAULT_PORT: u16 = 25808;
/// Request body size limit (10 MB).
pub const BODY_LIMIT: usize = 10 * 1024 * 1024;
/// File upload size limit (30 MB).
pub const UPLOAD_MAX_SIZE: usize = 30 * 1024 * 1024;

// --- Team mode ---

/// Runtime backend that supports Team MCP without ACP capability metadata.
pub const AIONRS_RUNTIME_BACKEND: &str = "aionrs";

/// Determine if an agent supports team mode through MCP or CLI fallback.
pub fn is_team_capable(backend: &str, agent_capabilities: Option<&serde_json::Value>) -> bool {
    if backend.trim().is_empty() {
        return false;
    }
    supports_team_mcp(backend, agent_capabilities) || supports_team_cli_fallback(agent_capabilities)
}

/// Determine if an agent supports Team MCP injection.
pub fn supports_team_mcp(backend: &str, agent_capabilities: Option<&serde_json::Value>) -> bool {
    if backend == AIONRS_RUNTIME_BACKEND {
        return true;
    }
    has_enabled_team_mcp_transport(agent_capabilities)
}

/// Determine if an agent is eligible for shell/CLI fallback.
pub fn supports_team_cli_fallback(agent_capabilities: Option<&serde_json::Value>) -> bool {
    let Some(caps) = agent_capabilities else {
        return true;
    };
    !explicit_false(caps, &["shell"])
        && !explicit_false(caps, &["cli"])
        && !explicit_false(caps, &["supports_shell"])
        && !explicit_false(caps, &["supportsShell"])
        && !explicit_false(caps, &["supports_cli"])
        && !explicit_false(caps, &["supportsCli"])
        && !explicit_false(caps, &["execution", "shell"])
        && !explicit_false(caps, &["execution", "cli"])
}

fn explicit_false(value: &serde_json::Value, path: &[&str]) -> bool {
    let mut cursor = value;
    for key in path {
        let Some(next) = cursor.get(*key) else {
            return false;
        };
        cursor = next;
    }
    cursor.as_bool() == Some(false)
}

/// Check whether `agent_capabilities` JSON declares MCP capability metadata.
pub fn has_mcp_capability(agent_capabilities: Option<&serde_json::Value>) -> bool {
    mcp_capability_object(agent_capabilities).is_some()
}

/// Whether the agent actually implements MCP, judged from the transports it
/// advertises in `mcpCapabilities`.
///
/// ACP declares stdio mandatory and therefore has no `stdio` flag to read — but
/// LIVE evidence shows the declaration is not honoured uniformly: `omp`
/// (`http:true,sse:true`) loads a stdio MCP server, while `pi`
/// (`http:false,sse:false`) does not, both probed with the same stdio-launched
/// Sentry MCP server. So an agent that advertises NO optional transport is
/// treated as not implementing MCP at all, and Team falls back to the CLI
/// transport for it.
fn has_enabled_team_mcp_transport(agent_capabilities: Option<&serde_json::Value>) -> bool {
    let Some(caps) = mcp_capability_object(agent_capabilities) else {
        return false;
    };
    bool_field(caps, "http") || bool_field(caps, "sse")
}

fn mcp_capability_object(agent_capabilities: Option<&serde_json::Value>) -> Option<&serde_json::Value> {
    let caps = agent_capabilities?;
    caps.get("mcp_capabilities")
        .or_else(|| caps.get("mcpCapabilities"))
        .or_else(|| caps.get("mcp"))
}

fn bool_field(value: &serde_json::Value, key: &str) -> bool {
    value.get(key).and_then(serde_json::Value::as_bool) == Some(true)
}

// --- Image processing ---

pub const SUPPORTED_IMAGE_EXTENSIONS: &[&str] = &[".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp", ".tiff", ".svg"];
/// Remote image download size limit (5 MB).
pub const REMOTE_IMAGE_MAX_SIZE: usize = 5 * 1024 * 1024;
pub const REMOTE_IMAGE_MAX_REDIRECTS: u32 = 5;

// --- Built-in CUA (REQ-052) ---

/// Registered name of the built-in Computer Use MCP server (dsh cua-mcp).
///
/// Must match the AionUi constant `BUILTIN_CUA_MCP_NAME` verbatim: the desktop
/// seeds the MCP row under this name and AionCore filters it out for IM
/// channel sessions.
pub const CUA_MCP_SERVER_NAME: &str = "aionui-cua";

/// REQ-052 Phase B: upper bound for an MCP elicitation server prompt. Longer
/// prompts are truncated (chars) before they reach the wire/confirmation.
pub const MAX_ELICITATION_MESSAGE_CHARS: usize = 2_000;

/// REQ-052 Phase B: upper bound for the serialized `requested_schema` JSON.
/// Requests exceeding it are auto-declined (never rendered) and logged.
pub const MAX_ELICITATION_SCHEMA_BYTES: usize = 64 * 1024;

/// REQ-052 Phase B: defensive upper bound for the MCP server name shown on an
/// elicitation card.
pub const MAX_ELICITATION_SERVER_CHARS: usize = 256;
/// Tool names exposed by the built-in CUA MCP server (`dsh --profile cua-mcp`).
pub const CUA_TOOL_GET_API_REFERENCE: &str = "cua_get_api_reference";
pub const CUA_TOOL_RUN_CODE: &str = "cua_run_code";
pub const CUA_TOOL_RESET: &str = "cua_reset";
/// Every tool name the built-in CUA MCP server exposes.
pub const CUA_TOOL_NAMES: [&str; 3] = [CUA_TOOL_GET_API_REFERENCE, CUA_TOOL_RUN_CODE, CUA_TOOL_RESET];

/// Prefix aionrs MCP tool registration uses when a tool name collides with a
/// built-in or another MCP server (`mcp__{server}_{tool}`, see
/// `aion-mcp/src/tool_proxy.rs`).
const CUA_PREFIXED_TOOL_PREFIX: &str = "mcp__aionui-cua_";

/// Whether `name` is one of the built-in CUA server's tools, either under its
/// plain name or under the aionrs collision prefix.
pub fn is_cua_tool_name(name: &str) -> bool {
    CUA_TOOL_NAMES.contains(&name) || name.starts_with(CUA_PREFIXED_TOOL_PREFIX)
}

/// Whether a conversation `source` (stored on the conversation row) is an
/// external IM channel rather than the desktop (`aionui`) UI.
///
/// Missing/empty sources are treated as desktop. Shared by the embedded aionrs
/// tool policy and the MCP snapshot filter so both agree on what a channel is.
pub fn is_channel_conversation_source(source: Option<&str>) -> bool {
    let source = source.map(str::trim).filter(|value| !value.is_empty());
    source.is_some_and(|value| !value.eq_ignore_ascii_case("aionui"))
}

/// Whether a conversation is an external IM channel session (REQ-045).
///
/// Two independent signals, because the conversation `source` alone is not
/// sufficient: Slack/Discord channel conversations are persisted with
/// `source = "aionui"` (the enum has no variants for them; see
/// `aionui-channel` `platform_to_source`) while still carrying the per-chat
/// binding in `channel_chat_id`. A conversation is a channel session when its
/// source names a channel platform OR it has a non-empty `channel_chat_id`.
/// Desktop conversations have neither.
pub fn is_channel_conversation(source: Option<&str>, channel_chat_id: Option<&str>) -> bool {
    is_channel_conversation_source(source) || channel_chat_id.is_some_and(|value| !value.trim().is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn has_mcp_capability_requires_mcp_capability_field() {
        assert!(!has_mcp_capability(None));
        assert!(!has_mcp_capability(Some(&json!({}))));

        assert!(has_mcp_capability(Some(&json!({
            "mcp_capabilities": { "http": false, "sse": false }
        }))));
        assert!(has_mcp_capability(Some(&json!({
            "mcp_capabilities": {}
        }))));

        assert!(has_mcp_capability(Some(&json!({
            "mcp_capabilities": { "stdio": true }
        }))));
        assert!(has_mcp_capability(Some(&json!({
            "mcpCapabilities": { "http": true, "sse": false }
        }))));
        assert!(has_mcp_capability(Some(&json!({
            "mcp": { "http": false, "sse": true }
        }))));
    }

    #[test]
    fn team_mcp_builtin_backend_does_not_require_capability_metadata() {
        assert!(supports_team_mcp("aionrs", None));
        assert!(supports_team_mcp("aionrs", Some(&json!({}))));
    }

    /// LIVE-probed contract (2026-07-30, same stdio-launched Sentry MCP server on
    /// both): `omp` advertises `http:true,sse:true` and loads the server; `pi`
    /// advertises `http:false,sse:false` and does not. So an advertised optional
    /// transport — EITHER one — is the signal that the agent implements MCP at
    /// all, and advertising neither means Team must not route MCP to it. ACP has
    /// no `stdio` flag (the transport is mandatory in the spec and therefore never
    /// declared), so reading one only ever matched non-ACP payloads.
    #[test]
    fn acp_backends_require_an_advertised_mcp_transport_for_team_mcp() {
        assert!(supports_team_mcp(
            "codex",
            Some(&json!({ "mcp_capabilities": { "http": true, "sse": false } }))
        ));
        assert!(supports_team_mcp(
            "gemini",
            Some(&json!({ "mcp_capabilities": { "http": false, "sse": true } }))
        ));

        assert!(!supports_team_mcp(
            "codebuddy",
            Some(&json!({ "mcp_capabilities": { "http": false, "sse": false } }))
        ));
        // A spec-mandatory transport is never advertised, so it can never be the
        // evidence: claiming `stdio` must not by itself unlock Team MCP.
        assert!(!supports_team_mcp(
            "claude",
            Some(&json!({ "mcp_capabilities": { "stdio": true } }))
        ));
        assert!(!supports_team_mcp("acp", None));
        assert!(!supports_team_mcp("claude", Some(&json!({ "mcp_capabilities": {} }))));
    }

    #[test]
    fn cli_fallback_is_default_unless_capabilities_disable_shell_or_cli() {
        assert!(supports_team_cli_fallback(None));
        assert!(supports_team_cli_fallback(Some(&json!({}))));
        assert!(!supports_team_cli_fallback(Some(&json!({"shell": false}))));
        assert!(!supports_team_cli_fallback(Some(&json!({"execution": {"cli": false}}))));
    }

    #[test]
    fn cua_tool_name_matches_plain_and_collision_prefixed_names_only() {
        for name in CUA_TOOL_NAMES {
            assert!(is_cua_tool_name(name), "{name} must be recognised");
        }
        assert!(is_cua_tool_name("mcp__aionui-cua_cua_run_code"));
        // No over-matching: unrelated tools stay untouched.
        assert!(!is_cua_tool_name("ExecCommand"));
        assert!(!is_cua_tool_name("cua_other"));
        assert!(!is_cua_tool_name("mcp__aionui-websearch_web_search"));
        assert!(!is_cua_tool_name("mcp__other_cua_run_code"));
    }

    #[test]
    fn channel_source_detection_matches_embedded_policy_semantics() {
        for source in [None, Some(""), Some("  "), Some("aionui"), Some("AionUI")] {
            assert!(!is_channel_conversation_source(source), "source={source:?}");
        }
        for source in [
            Some("lark"),
            Some("weixin"),
            Some("telegram"),
            Some("dingtalk"),
            Some("Lark"),
        ] {
            assert!(is_channel_conversation_source(source), "source={source:?}");
        }
    }

    #[test]
    fn channel_conversation_detection_also_catches_source_aionui_chat_bindings() {
        // Slack/Discord channel rows: source=aionui + non-empty channel_chat_id.
        for chat_id in [Some("chat:1"), Some("  chat:2  "), Some("channel-42")] {
            assert!(
                is_channel_conversation(Some("aionui"), chat_id),
                "chat_id={chat_id:?} must classify as channel"
            );
        }
        // Known channel sources stay channels even without a chat binding.
        assert!(is_channel_conversation(Some("lark"), None));
        assert!(is_channel_conversation(Some("weixin"), None));
        // Desktop rows: aionui/absent source and no chat binding.
        for (source, chat_id) in [
            (None, None),
            (Some(""), None),
            (Some("aionui"), None),
            (Some("AionUI"), Some("")),
            (Some("aionui"), Some("   ")),
        ] {
            assert!(
                !is_channel_conversation(source, chat_id),
                "source={source:?} chat_id={chat_id:?} must stay desktop"
            );
        }
    }
}
