use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;

use aion_config::compat::OpenAiApiMode;
use aion_types::message::ImageInputCapability;
use serde::{Deserialize, Serialize};

use crate::session_context::AgentSessionContext;

/// Origin of a message handed to an agent task. Host-assigned, never taken
/// from a client request body. Default: `User` (backward compatible).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SendMessageOrigin {
    #[default]
    User,
    AutoContinue,
    TeamMailbox,
}

/// Data payload for sending a user message to an Agent.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SendMessageData {
    /// User message content.
    pub content: String,
    /// Client-generated message ID for correlation.
    pub msg_id: String,
    /// Runtime turn ID for backend logs and tests. Not part of the ACP wire protocol.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    /// File paths attached to the message.
    #[serde(default)]
    pub files: Vec<String>,
    /// Skills to inject into this message turn.
    #[serde(default)]
    pub inject_skills: Vec<String>,
    /// Who injected this turn. Host-assigned; absent/older payloads mean `User`.
    #[serde(default)]
    pub origin: SendMessageOrigin,
}

/// Prompt media capabilities an agent declared (ACP `promptCapabilities`
/// or the session backend's `prompt_blocks` support).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromptMediaCaps {
    pub image: bool,
    pub audio: bool,
}

/// Options for building (creating or resuming) an Agent task.
#[derive(Debug, Clone)]
pub struct BuildTaskOptions {
    pub context: AgentSessionContext,
    pub runtime_capabilities: RuntimeCapabilities,
}

impl BuildTaskOptions {
    pub fn new(context: AgentSessionContext) -> Self {
        Self {
            context,
            runtime_capabilities: RuntimeCapabilities::default(),
        }
    }

    pub fn conversation_id(&self) -> &str {
        self.context.conversation_id()
    }

    pub fn apply_conversation_runtime_context(
        &mut self,
        user_id: &str,
        conversation_id: &str,
        helper_bin: Option<&str>,
        base_url: Option<&str>,
        runtime_token: Option<&str>,
    ) {
        self.context.runtime_env.retain(|(key, _)| {
            !matches!(
                key.as_str(),
                AIONUI_USER_ID_ENV
                    | AIONUI_CONVERSATION_ID_ENV
                    | AIONUI_HELPER_BIN_ENV
                    | AIONUI_BASE_URL_ENV
                    | AIONUI_RUNTIME_TOKEN_ENV
            )
        });
        self.context
            .runtime_env
            .push((AIONUI_USER_ID_ENV.to_owned(), user_id.to_owned()));
        self.context
            .runtime_env
            .push((AIONUI_CONVERSATION_ID_ENV.to_owned(), conversation_id.to_owned()));
        if let Some(helper_bin) = helper_bin {
            self.context
                .runtime_env
                .push((AIONUI_HELPER_BIN_ENV.to_owned(), helper_bin.to_owned()));
        }
        if let Some(base_url) = base_url {
            self.context
                .runtime_env
                .push((AIONUI_BASE_URL_ENV.to_owned(), base_url.to_owned()));
        }
        if let Some(runtime_token) = runtime_token {
            self.context
                .runtime_env
                .push((AIONUI_RUNTIME_TOKEN_ENV.to_owned(), runtime_token.to_owned()));
        }
        self.runtime_capabilities.conversation_runtime_context_version = Some(CONVERSATION_RUNTIME_CONTEXT_VERSION);
    }
}

pub const AIONUI_USER_ID_ENV: &str = "AIONUI_USER_ID";
pub const AIONUI_CONVERSATION_ID_ENV: &str = "AIONUI_CONVERSATION_ID";
pub const AIONUI_HELPER_BIN_ENV: &str = "AIONUI_HELPER_BIN";
pub const AIONUI_BASE_URL_ENV: &str = "AIONUI_BASE_URL";
pub const AIONUI_RUNTIME_TOKEN_ENV: &str = "AIONUI_RUNTIME_TOKEN";
pub const CONVERSATION_RUNTIME_CONTEXT_VERSION: u32 = 2;

/// P5-268 (BUG-065/#4267): the `AIONUI_*` runtime context to hand to a
/// client-hosted terminal, extracted from the agent's own spawn env.
///
/// Only these five variables are inherited — the spawn env also carries
/// provider API keys, which must never reach a terminal. `RUNTIME_TOKEN` is
/// included because the in-conversation CLI (`aioncore config` / `diagnose`)
/// authenticates with it in AionPro mode, and the terminal executes work the
/// agent itself delegated (same trust domain as the agent holding the token).
pub fn conversation_runtime_env(spec: &aionui_common::CommandSpec) -> Vec<(String, String)> {
    const INHERITED: [&str; 5] = [
        AIONUI_USER_ID_ENV,
        AIONUI_CONVERSATION_ID_ENV,
        AIONUI_HELPER_BIN_ENV,
        AIONUI_BASE_URL_ENV,
        AIONUI_RUNTIME_TOKEN_ENV,
    ];
    spec.env
        .iter()
        .filter(|var| INHERITED.contains(&var.name.as_str()))
        .map(|var| (var.name.clone(), var.value.clone()))
        .collect()
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RuntimeCapabilities {
    pub conversation_runtime_context_version: Option<u32>,
    /// REQ-025: monotonically increasing revision of the assistant rules baked
    /// into this runtime. A build request with a newer revision forces a
    /// build-first swap at the next turn boundary.
    pub assistant_rules_revision: Option<u64>,
    /// REQ-036: monotonically increasing revision of the conversation's frozen
    /// skill snapshot (`conversation.extra.skills_revision`). A build request
    /// with a newer revision forces the same build-first swap so the new skill
    /// index / view is rebuilt at the next turn boundary without killing a
    /// serving runtime when the rebuild fails.
    pub skills_revision: Option<u64>,
}

impl RuntimeCapabilities {
    pub fn satisfies(&self, requested: &Self) -> bool {
        let context_ok = match requested.conversation_runtime_context_version {
            Some(version) => self
                .conversation_runtime_context_version
                .is_some_and(|actual| actual >= version),
            None => true,
        };
        if !context_ok {
            return false;
        }
        let rules_ok = match requested.assistant_rules_revision {
            Some(revision) => self.assistant_rules_revision.is_some_and(|actual| actual >= revision),
            None => true,
        };
        if !rules_ok {
            return false;
        }
        match requested.skills_revision {
            Some(revision) => self.skills_revision.is_some_and(|actual| actual >= revision),
            None => true,
        }
    }

    /// Whether the only unsatisfied requirements are runtime-config revisions
    /// (REQ-025 assistant rules and/or REQ-036 team skill snapshot). That path
    /// rebuilds build-first and keeps the old runtime if the new build fails;
    /// other capability changes keep the legacy kill-first semantics.
    pub fn differs_only_in_assistant_rules(&self, requested: &Self) -> bool {
        let context_ok = match requested.conversation_runtime_context_version {
            Some(version) => self
                .conversation_runtime_context_version
                .is_some_and(|actual| actual >= version),
            None => true,
        };
        if !context_ok {
            return false;
        }
        let rules_diff = requested
            .assistant_rules_revision
            .is_some_and(|revision| self.assistant_rules_revision.is_none_or(|actual| actual < revision));
        let skills_diff = requested
            .skills_revision
            .is_some_and(|revision| self.skills_revision.is_none_or(|actual| actual < revision));
        rules_diff || skills_diff
    }
}

/// Provider-specific compat overrides resolved in the factory.
#[derive(Debug, Clone, Default)]
pub struct AionrsCompatOverrides {
    pub(crate) openai_api_mode: Option<OpenAiApiMode>,
    pub(crate) image_input: Option<ImageInputCapability>,
    pub max_tokens_field: Option<String>,
    pub api_path: Option<String>,
    /// BUG-094: provider-level custom HTTP headers mapped onto aionrs
    /// `compat.transport.extra_headers` (Anthropic/OpenAI-compatible transports).
    pub extra_headers: Option<BTreeMap<String, String>>,
}

/// Fully resolved Aionrs configuration passed to the agent manager.
#[derive(Debug, Clone)]
pub struct AionrsResolvedConfig {
    /// LLM provider name (anthropic, openai, bedrock, vertex).
    pub provider: String,
    /// Decrypted API key.
    pub api_key: String,
    /// Model identifier.
    pub model: String,
    /// Provider base URL.
    pub base_url: Option<String>,
    /// System prompt override.
    pub system_prompt: Option<String>,
    /// Internal response cap for specialized flows such as provider health probes.
    /// Normal AionUi conversations leave this unset.
    pub max_tokens: Option<u32>,
    /// Max agentic turns.
    pub max_turns: Option<usize>,
    /// Max repeated malformed tool-call turns before stopping.
    pub max_tool_call_malformed_turns: Option<usize>,
    /// Max repeated tool-call failure turns before stopping.
    pub max_tool_call_failure_turns: Option<usize>,
    /// Provider-specific compat overrides.
    pub compat_overrides: AionrsCompatOverrides,
    /// Provider-configured context window in tokens (`> 0` when set). Used to
    /// size the engine's compaction thresholds; `None` keeps aionrs defaults.
    pub context_limit: Option<i64>,
    /// Directory for aionrs session persistence files.
    pub session_directory: PathBuf,
    /// Session mode (default, auto_edit, yolo).
    pub session_mode: Option<String>,
    /// Resolved skill names from the conversation snapshot.
    pub skills: Vec<String>,
    /// Direct skills roots for the native aionrs `Skill` tool (BUG-122
    /// option B). Empty keeps the legacy deny-Skill path.
    pub skill_roots: Vec<PathBuf>,
    /// Extra MCP servers to inject (team coordination or guide).
    pub extra_mcp_servers: HashMap<String, aion_config::config::McpServerConfig>,
    /// AWS Bedrock credentials (region + access key or profile).
    pub bedrock_config: Option<aion_config::config::BedrockConfig>,
    /// Per-turn environment values exposed to runtime tool execution.
    pub runtime_env: Vec<(String, String)>,
    /// Prompt dump directory when development prompt dumps are enabled.
    pub prompt_dump_dir: Option<PathBuf>,
    /// Stable memory directory passed to embedded aionrs (REQ-046 phase B).
    /// `None` lets aionrs fall back to its own `auto_memory_dir(workspace)`.
    pub memory_dir: Option<PathBuf>,
    /// Conversation source stored on the conversation row (`aionui`, `lark`,
    /// `weixin`, `telegram`, `dingtalk`). Channel sessions deny
    /// `AskUserQuestion` (REQ-045 decision 2).
    pub conversation_source: Option<String>,
    /// Persisted per-chat channel binding (`conversations.channel_chat_id`).
    ///
    /// Slack/Discord channel conversations are stored with `source = "aionui"`,
    /// so the channel deny paths must also treat a non-empty binding as a
    /// channel session (REQ-045 channel deny boundary).
    pub channel_chat_id: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use aionui_api_types::{AcpBuildExtra, AcpModelInfo, AionrsBuildExtra, SlashCommandItem};
    use serde_json::json;

    #[test]
    fn acp_build_extra_accepts_payload_without_skills() {
        let legacy = r#"{"backend":"claude"}"#;
        let parsed: AcpBuildExtra = serde_json::from_str(legacy).unwrap();
        assert!(parsed.skills.is_empty());
    }

    #[test]
    fn build_task_options_applies_conversation_runtime_context_once() {
        use crate::session_context::{
            AcpSessionBuildContext, AgentSessionContext, AgentSessionKind, ConversationContext, WorkspaceContext,
        };
        use aionui_common::{AgentType, ProviderWithModel};

        let context = AgentSessionContext {
            conversation: ConversationContext {
                conversation_id: "conv-old".into(),
                user_id: "user-old".into(),
                agent_type: AgentType::Acp,
                source: None,
                channel_chat_id: None,
            },
            workspace: WorkspaceContext {
                path: "/tmp/workspace".into(),
                stored_path: "/tmp/workspace".into(),
                is_custom: false,
            },
            model: ProviderWithModel {
                provider_id: "provider".into(),
                model: "model".into(),
                use_model: None,
            },
            skills: vec![],
            runtime_env: vec![
                (AIONUI_USER_ID_ENV.into(), "old-user".into()),
                (AIONUI_CONVERSATION_ID_ENV.into(), "old-conv".into()),
                (AIONUI_RUNTIME_TOKEN_ENV.into(), "old-token".into()),
                ("EXISTING".into(), "1".into()),
            ],
            team: None,
            kind: AgentSessionKind::Acp(Box::new(AcpSessionBuildContext {
                config: Default::default(),
                team: None,
                belongs_to_team: false,
                session_id: None,
                session_snapshot: None,
            })),
        };
        let mut options = BuildTaskOptions::new(context);

        options.apply_conversation_runtime_context(
            "user-1",
            "conv-1",
            Some("/Applications/AionUi/aioncore"),
            Some("http://127.0.0.1:25808"),
            Some("runtime-token-1"),
        );

        assert_eq!(
            options
                .context
                .runtime_env
                .iter()
                .filter(|(key, _)| key == AIONUI_USER_ID_ENV)
                .count(),
            1
        );
        assert!(
            options
                .context
                .runtime_env
                .contains(&(AIONUI_USER_ID_ENV.to_owned(), "user-1".to_owned()))
        );
        assert!(
            options
                .context
                .runtime_env
                .contains(&(AIONUI_CONVERSATION_ID_ENV.to_owned(), "conv-1".to_owned()))
        );
        assert!(options.context.runtime_env.contains(&(
            AIONUI_HELPER_BIN_ENV.to_owned(),
            "/Applications/AionUi/aioncore".to_owned()
        )));
        assert!(
            options
                .context
                .runtime_env
                .contains(&(AIONUI_BASE_URL_ENV.to_owned(), "http://127.0.0.1:25808".to_owned()))
        );
        assert!(
            options
                .context
                .runtime_env
                .contains(&(AIONUI_RUNTIME_TOKEN_ENV.to_owned(), "runtime-token-1".to_owned()))
        );
        assert_eq!(
            options
                .context
                .runtime_env
                .iter()
                .filter(|(key, _)| key == AIONUI_RUNTIME_TOKEN_ENV)
                .count(),
            1
        );
        assert!(options.context.runtime_env.contains(&("EXISTING".into(), "1".into())));
        assert_eq!(
            options.runtime_capabilities.conversation_runtime_context_version,
            Some(CONVERSATION_RUNTIME_CONTEXT_VERSION)
        );
    }

    #[test]
    fn acp_build_extra_accepts_skills() {
        let with_field = r#"{"backend":"claude","skills":["cron","pdf"]}"#;
        let parsed: AcpBuildExtra = serde_json::from_str(with_field).unwrap();
        assert_eq!(parsed.skills, vec!["cron".to_owned(), "pdf".to_owned()]);
    }

    #[test]
    fn acp_build_extra_accepts_thought_level_seed() {
        let with_field = r#"{"backend":"codex","thought_level":"high"}"#;
        let parsed: AcpBuildExtra = serde_json::from_str(with_field).unwrap();
        assert_eq!(parsed.thought_level.as_deref(), Some("high"));
    }

    #[test]
    fn acp_build_extra_missing_team_mcp_stdio_config_is_none() {
        let legacy = r#"{"backend":"claude","skills":["cron"]}"#;
        let parsed: AcpBuildExtra = serde_json::from_str(legacy).unwrap();
        assert!(parsed.team_mcp_stdio_config.is_none());
    }

    #[test]
    fn acp_build_extra_parses_team_mcp_stdio_config() {
        let with_cfg = r#"{
            "backend":"claude",
            "team_mcp_stdio_config":{
                "team_id":"team-42",
                "port":54321,
                "token":"tok-abc",
                "slot_id":"slot-lead",
                "binary_path":"/bin/backend"
            }
        }"#;
        let parsed: AcpBuildExtra = serde_json::from_str(with_cfg).unwrap();
        let cfg = parsed.team_mcp_stdio_config.expect("config present");
        assert_eq!(cfg.team_id, "team-42");
        assert_eq!(cfg.port, 54321);
        assert_eq!(cfg.token, "tok-abc");
        assert_eq!(cfg.slot_id, "slot-lead");
    }

    #[test]
    fn send_message_data_serde_roundtrip() {
        let data = SendMessageData {
            content: "Hello".into(),
            msg_id: "msg-001".into(),
            turn_id: Some("turn-001".into()),
            files: vec!["/tmp/a.txt".into()],
            inject_skills: vec!["review".into()],
            origin: SendMessageOrigin::AutoContinue,
        };
        let json = serde_json::to_value(&data).unwrap();
        assert_eq!(json["content"], "Hello");
        assert_eq!(json["msg_id"], "msg-001");
        assert_eq!(json["turn_id"], "turn-001");
        assert_eq!(json["files"], json!(["/tmp/a.txt"]));
        assert_eq!(json["inject_skills"], json!(["review"]));
        assert_eq!(json["origin"], "auto_continue");

        let parsed: SendMessageData = serde_json::from_value(json).unwrap();
        assert_eq!(parsed.content, "Hello");
        assert_eq!(parsed.msg_id, "msg-001");
        assert_eq!(parsed.turn_id.as_deref(), Some("turn-001"));
        assert_eq!(parsed.origin, SendMessageOrigin::AutoContinue);
    }

    #[test]
    fn send_message_data_defaults_optional_fields() {
        let json = json!({ "content": "Hi", "msg_id": "m1" });
        let data: SendMessageData = serde_json::from_value(json).unwrap();
        assert!(data.turn_id.is_none());
        assert!(data.files.is_empty());
        assert!(data.inject_skills.is_empty());
        assert_eq!(data.origin, SendMessageOrigin::User, "old payloads default to user");
    }

    #[test]
    fn send_message_origin_serializes_snake_case() {
        assert_eq!(serde_json::to_value(SendMessageOrigin::User).unwrap(), json!("user"));
        assert_eq!(
            serde_json::to_value(SendMessageOrigin::AutoContinue).unwrap(),
            json!("auto_continue")
        );
        assert_eq!(
            serde_json::to_value(SendMessageOrigin::TeamMailbox).unwrap(),
            json!("team_mailbox")
        );
        let parsed: SendMessageOrigin = serde_json::from_value(json!("team_mailbox")).unwrap();
        assert_eq!(parsed, SendMessageOrigin::TeamMailbox);
    }

    #[test]
    fn acp_model_info_serde() {
        let info = AcpModelInfo {
            model_id: "claude-sonnet-4".into(),
            model_name: Some("Claude Sonnet 4".into()),
            provider: Some("anthropic".into()),
        };
        let json = serde_json::to_value(&info).unwrap();
        assert_eq!(json["model_id"], "claude-sonnet-4");
        assert_eq!(json["model_name"], "Claude Sonnet 4");
    }

    #[test]
    fn slash_command_item_serde() {
        let cmd = SlashCommandItem {
            command: "/review".into(),
            description: "Code review".into(),
            completion_behavior: None,
            empty_turn_tip_code: None,
            empty_turn_tip_params: None,
        };
        let json = serde_json::to_value(&cmd).unwrap();
        assert_eq!(json["command"], "/review");
    }

    #[test]
    fn aionrs_build_extra_serde_defaults() {
        let json = json!({});
        let extra: AionrsBuildExtra = serde_json::from_value(json).unwrap();
        assert!(extra.system_prompt.is_none());
        assert!(extra.preset_rules.is_none());
        assert!(extra.max_turns.is_none());
        assert!(extra.max_tool_call_malformed_turns.is_none());
        assert!(extra.max_tool_call_failure_turns.is_none());
    }

    #[test]
    fn aionrs_build_extra_serde_with_overrides() {
        let json = json!({
            "system_prompt": "You are a helpful assistant.",
            "max_tokens": 4096,
            "max_turns": 10,
            "max_tool_call_malformed_turns": 2,
            "max_tool_call_failure_turns": 3
        });
        let extra: AionrsBuildExtra = serde_json::from_value(json).unwrap();
        assert_eq!(extra.system_prompt.as_deref(), Some("You are a helpful assistant."));
        assert_eq!(extra.max_turns.unwrap(), 10);
        assert_eq!(extra.max_tool_call_malformed_turns.unwrap(), 2);
        assert_eq!(extra.max_tool_call_failure_turns.unwrap(), 3);
        assert!(serde_json::to_value(extra).unwrap().get("max_tokens").is_none());
    }

    #[test]
    fn aionrs_build_extra_serde_with_preset_rules() {
        let json = json!({
            "preset_rules": "You are a data analyst."
        });
        let extra: AionrsBuildExtra = serde_json::from_value(json).unwrap();
        assert!(extra.system_prompt.is_none());
        assert_eq!(extra.preset_rules.unwrap(), "You are a data analyst.");
    }

    #[test]
    fn aionrs_build_extra_accepts_frozen_skills_snapshot() {
        let json = json!({
            "preset_rules": "Rules",
            "skills": ["pdf", "cron"]
        });
        let extra: AionrsBuildExtra = serde_json::from_value(json).unwrap();
        assert_eq!(extra.skills, vec!["pdf".to_owned(), "cron".to_owned()]);
    }
    // REQ-025: a newer assistant-rules revision is the only case routed to the
    // build-first swap; context-version upgrades keep the legacy kill-first path.
    #[test]
    fn runtime_capabilities_route_only_rule_revisions_to_build_first() {
        let current = RuntimeCapabilities {
            conversation_runtime_context_version: Some(2),
            assistant_rules_revision: Some(3),
            skills_revision: None,
        };

        let newer_rules = RuntimeCapabilities {
            conversation_runtime_context_version: Some(2),
            assistant_rules_revision: Some(4),
            skills_revision: None,
        };
        assert!(!current.satisfies(&newer_rules));
        assert!(current.differs_only_in_assistant_rules(&newer_rules));

        let newer_context = RuntimeCapabilities {
            conversation_runtime_context_version: Some(3),
            assistant_rules_revision: Some(4),
            skills_revision: None,
        };
        assert!(
            !current.differs_only_in_assistant_rules(&newer_context),
            "a context-version change must keep the legacy kill-first rebuild"
        );

        let same = RuntimeCapabilities {
            conversation_runtime_context_version: Some(2),
            assistant_rules_revision: Some(3),
            skills_revision: None,
        };
        assert!(current.satisfies(&same));
        assert!(!current.differs_only_in_assistant_rules(&same));

        let no_revision = RuntimeCapabilities {
            conversation_runtime_context_version: Some(2),
            assistant_rules_revision: None,
            skills_revision: None,
        };
        assert!(
            current.satisfies(&no_revision),
            "no rules requirement is always satisfied"
        );
    }

    #[test]
    fn skills_revision_uses_build_first_swap_path() {
        let current = RuntimeCapabilities {
            conversation_runtime_context_version: Some(2),
            assistant_rules_revision: Some(1),
            skills_revision: Some(1),
        };
        let newer_skills = RuntimeCapabilities {
            conversation_runtime_context_version: Some(2),
            assistant_rules_revision: Some(1),
            skills_revision: Some(2),
        };
        assert!(!current.satisfies(&newer_skills));
        assert!(
            current.differs_only_in_assistant_rules(&newer_skills),
            "a skills revision change must rebuild build-first"
        );

        let older_skills = RuntimeCapabilities {
            conversation_runtime_context_version: Some(2),
            assistant_rules_revision: Some(1),
            skills_revision: Some(0),
        };
        assert!(current.satisfies(&older_skills));
        assert!(!current.differs_only_in_assistant_rules(&older_skills));

        let missing_skills = RuntimeCapabilities {
            conversation_runtime_context_version: Some(2),
            assistant_rules_revision: Some(1),
            skills_revision: None,
        };
        assert!(current.satisfies(&missing_skills));

        let context_and_skills = RuntimeCapabilities {
            conversation_runtime_context_version: Some(3),
            assistant_rules_revision: Some(1),
            skills_revision: Some(2),
        };
        assert!(!current.differs_only_in_assistant_rules(&context_and_skills));
    }

    // P5-268 (BUG-065/#4267): only the five runtime variables reach a terminal.
    #[test]
    fn conversation_runtime_env_filters_out_provider_secrets() {
        use aionui_common::{CommandSpec, EnvVar};
        let spec = CommandSpec {
            command: "agent".into(),
            args: vec![],
            env: vec![
                EnvVar {
                    name: AIONUI_HELPER_BIN_ENV.into(),
                    value: "/opt/aioncore".into(),
                },
                EnvVar {
                    name: AIONUI_CONVERSATION_ID_ENV.into(),
                    value: "conv-1".into(),
                },
                EnvVar {
                    name: AIONUI_RUNTIME_TOKEN_ENV.into(),
                    value: "tok-1".into(),
                },
                EnvVar {
                    name: "ANTHROPIC_API_KEY".into(),
                    value: "secret".into(),
                },
            ],
            cwd: None,
        };

        let env = conversation_runtime_env(&spec);
        assert!(env.contains(&(AIONUI_HELPER_BIN_ENV.to_owned(), "/opt/aioncore".to_owned())));
        assert!(env.contains(&(AIONUI_CONVERSATION_ID_ENV.to_owned(), "conv-1".to_owned())));
        assert!(env.contains(&(AIONUI_RUNTIME_TOKEN_ENV.to_owned(), "tok-1".to_owned())));
        assert!(
            env.iter().all(|(key, _)| key.starts_with("AIONUI_")),
            "no non-runtime variable may reach a terminal: {env:?}"
        );
        assert!(
            !env.iter().any(|(key, _)| key == "ANTHROPIC_API_KEY"),
            "provider secrets must never be inherited by a terminal"
        );
    }
}
