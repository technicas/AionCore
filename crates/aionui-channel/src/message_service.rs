use std::sync::Arc;

use aionui_ai_agent::{AgentStreamEvent, IWorkerTaskManager};
use aionui_api_types::{AssistantConversationRequest, ChatFileRef, CreateConversationRequest, SendMessageRequest};
use aionui_common::{AgentType, ConversationSource};
use aionui_conversation::ConversationService;
use aionui_db::models::AssistantSessionRow;
use tokio::sync::broadcast;
use tracing::{debug, info, warn};

use crate::channel_settings::{ChannelSettingsService, resolved_model_to_provider};
use crate::constants::{CHANNEL_PLATFORM_EXTRA_KEY, STREAM_THROTTLE_INTERVAL, TOOL_CONFIRM_TIMEOUT};
use crate::error::ChannelError;
use crate::types::{ActionButton, OutgoingMessageType, PluginType, UnifiedOutgoingMessage, capabilities_for_platform};

/// P5-1166 (BUG-182): fail-closed check at channel conversation creation for
/// backends whose shell/exec deny cannot be enforced by the host.
///
/// Creation time does not know the assistant snapshot's overridden mode or the
/// Antigravity hook URL, so only the always-unenforceable routes (Codex and
/// generic ACP) are rejected here; the runtime build gate enforces the full
/// matrix (including the Antigravity hook requirement).
fn channel_creation_shell_policy_gate(agent_type: &str, backend: Option<&str>) -> Result<(), ChannelError> {
    use aionui_common::channel_tool_policy::{
        ChannelBackendRoute, channel_shell_deny_plan, format_channel_shell_policy_rejection,
    };
    let route = ChannelBackendRoute::from_channel_config(agent_type, backend);
    // Channel conversations default to yolo (BUG-182); snapshot overrides are
    // covered because generic ACP is rejected in every mode at stage 1.
    let plan = channel_shell_deny_plan(route, true, Some("yolo"), None, true);
    if let Some(reason) = plan.rejection_reason() {
        warn!(
            agent_type,
            backend = backend.unwrap_or(""),
            policy = "channel_shell_deny",
            reason,
            "channel shell policy rejected backend at conversation creation"
        );
        return Err(ChannelError::Unsupported(format_channel_shell_policy_rejection(reason)));
    }
    Ok(())
}

/// Builtin skill injected into channel conversations whose platform supports
/// file sending (BUG-152).
pub const CHANNEL_FILE_SEND_SKILL: &str = "channel-file-send";

const DEPRECATED_AGENT_TYPE_MESSAGE: &str = "This agent type is no longer supported for new conversations.";

/// Bridges channel messages to the conversation + AI agent layer.
///
/// Responsibilities:
/// - Creating conversations for channel sessions
/// - Sending user messages to the AI agent
/// - Receiving stream events and converting them to outgoing messages
/// - Throttling editMessage calls for streaming responses
/// - Handling tool confirmation with timeout
pub struct ChannelMessageService {
    conversation_svc: Arc<ConversationService>,
    task_manager: Arc<dyn IWorkerTaskManager>,
    settings: Arc<ChannelSettingsService>,
}

impl ChannelMessageService {
    pub fn new(
        conversation_svc: Arc<ConversationService>,
        task_manager: Arc<dyn IWorkerTaskManager>,
        settings: Arc<ChannelSettingsService>,
    ) -> Self {
        Self {
            conversation_svc,
            task_manager,
            settings,
        }
    }

    /// Sends a user message (optionally with materialized file attachments,
    /// BUG-189) from a channel user to the AI agent.
    ///
    /// 1. Ensures the session has a backing conversation (creates one if needed)
    /// 2. Warms up the backing agent task so stream subscription is available
    /// 3. Sends the message via ConversationService
    /// 4. Returns the conversation_id and stream receiver for relay
    ///
    /// The caller is responsible for subscribing to stream events and
    /// relaying them to the IM platform.
    pub async fn send_to_agent(
        &self,
        owner_user_id: &str,
        session: &AssistantSessionRow,
        text: &str,
        files: Vec<ChatFileRef>,
        platform: PluginType,
    ) -> Result<SendResult, ChannelError> {
        // Ensure conversation exists
        let conversation_id = match &session.conversation_id {
            Some(cid) => cid.clone(),
            None => {
                self.create_conversation_for_session(owner_user_id, session, platform)
                    .await?
            }
        };
        self.ensure_channel_file_send_skill(owner_user_id, &conversation_id, platform)
            .await;

        // Send message through ConversationService. `msg_id` is now
        // server-generated inside the service; channel plugins that need to
        // correlate the user message back to the conversation should use
        // `conversation_id` + stream events instead of a client-provided id.
        let file_count = files.len();
        let req = SendMessageRequest {
            content: text.to_owned(),
            files,
            // Channel traffic has no `@@` picker, so never any session refs.
            sessions: vec![],
            inject_skills: vec![],
            hidden: false,
        };

        let user_id = owner_user_id;
        // Channel relays need a stream subscription before the agent starts
        // emitting. `ConversationService::send_message` returns immediately
        // and builds cold agents in the background, so warm the conversation
        // explicitly for channel traffic.
        self.conversation_svc
            .warmup(user_id, &conversation_id, &self.task_manager)
            .await
            .map_err(|e| ChannelError::MessageSendFailed(e.to_string()))?;

        let stream_rx = self
            .task_manager
            .get_task(&conversation_id)
            .map(|handle| handle.subscribe())
            .ok_or_else(|| {
                ChannelError::MessageSendFailed(format!(
                    "Agent task missing after warmup for conversation {conversation_id}"
                ))
            })?;

        let response = self
            .conversation_svc
            .send_message_with_origin(
                user_id,
                &conversation_id,
                req,
                aionui_conversation::turn_delivery::SendOrigin::ChannelInbound,
                &self.task_manager,
            )
            .await
            .map_err(|e| ChannelError::MessageSendFailed(e.to_string()))?;

        // The subscription is always returned: whether it may spawn a relay is
        // decided by the orchestrator's per-chat registry, which knows whether
        // the active turn's relay is still alive. Dropping it here would lose
        // the reply when the previous relay had already exited.
        let delivered_midturn = response.delivered_midturn;
        // BUG-040 + BUG-023 P3: when this message merged into a running turn,
        // the turn's origin (recorded at claim time) decides whether the
        // channel relay may still spawn. The snapshot arrives atomically on
        // the response — reading runtime state again here raced a turn ending
        // between the two reads and double-delivered.
        let active_turn_origin =
            midturn_origin_from_snapshot(delivered_midturn, response.active_turn_origin.as_deref());

        info!(
            conversation_id = %conversation_id,
            session_id = %session.id,
            has_stream = true,
            delivered_midturn,
            file_count,
            "message sent to agent"
        );

        Ok(SendResult {
            conversation_id,
            stream_rx: Some(stream_rx),
            delivered_midturn,
            active_turn_origin,
        })
    }

    /// Creates a new conversation for a channel session.
    ///
    /// Sets `source` to the appropriate platform and `channel_chat_id`
    /// for per-chat isolation.
    async fn create_conversation_for_session(
        &self,
        owner_user_id: &str,
        session: &AssistantSessionRow,
        platform: PluginType,
    ) -> Result<String, ChannelError> {
        let source = platform_to_source(platform);
        let agent_config = self
            .settings
            .get_agent_config(owner_user_id, platform)
            .await
            .map_err(|e| ChannelError::MessageSendFailed(e.to_string()))?;
        let assistant_setting = self.settings.get_assistant_setting(owner_user_id, platform).await?;
        let assistant_id = assistant_setting
            .as_ref()
            .and_then(|setting| setting.assistant_id.as_deref())
            .map(ToOwned::to_owned);
        let assistant_name = assistant_setting
            .as_ref()
            .and_then(|setting| setting.name.as_deref())
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(ToOwned::to_owned);
        let model_config = self.settings.get_model_config(owner_user_id, platform).await?;
        let agent_type = parse_agent_type(&agent_config.agent_type)?;
        channel_creation_shell_policy_gate(&agent_config.agent_type, agent_config.backend.as_deref())?;
        let model = resolved_model_to_provider(model_config.as_ref());
        let mut extra = Self::build_channel_extra(if assistant_id.is_some() {
            None
        } else {
            agent_config.backend.as_deref()
        });
        Self::inject_channel_platform(&mut extra, platform);
        Self::inject_capability_skills(&mut extra, platform);
        let name = assistant_name.unwrap_or_else(|| {
            channel_conversation_name(
                platform,
                &agent_config.agent_type,
                agent_config.backend.as_deref(),
                session.chat_id.as_deref(),
            )
        });

        // Top-level `model` is only accepted for aionrs; other types pass via `extra`.
        let top_level_model = if agent_type == AgentType::Aionrs {
            Some(model)
        } else {
            extra["model"] = serde_json::to_value(&model).unwrap_or_default();
            None
        };

        let req = CreateConversationRequest {
            r#type: if assistant_id.is_some() { None } else { Some(agent_type) },
            name: Some(name),
            model: top_level_model,
            assistant: assistant_id.map(|assistant_id| AssistantConversationRequest {
                id: assistant_id,
                locale: None,
                conversation_overrides: None,
            }),
            source: Some(source),
            channel_chat_id: session.chat_id.clone(),
            extra,
            project_id: None,
        };

        let response = self
            .conversation_svc
            .create(owner_user_id, req)
            .await
            .map_err(|e| ChannelError::MessageSendFailed(e.to_string()))?;

        debug!(
            conversation_id = %response.id,
            session_id = %session.id,
            "conversation created for channel session"
        );

        Ok(response.id)
    }

    /// Add platform-capability skills to a new channel conversation's extra.
    /// Only platforms with `file_send` (Lark) get `channel-file-send`.
    pub fn inject_capability_skills(extra: &mut serde_json::Value, platform: PluginType) {
        if capabilities_for_platform(platform).file_send
            && let Some(obj) = extra.as_object_mut()
        {
            obj.insert(
                "preset_enabled_skills".to_owned(),
                serde_json::json!([CHANNEL_FILE_SEND_SKILL]),
            );
        }
    }

    /// Record the originating channel platform in the conversation's extra.
    /// External-turn delivery reads `extra.channel_platform` to bind
    /// Slack/Discord conversations, which persist `source = "aionui"`
    /// (BUG-179).
    pub fn inject_channel_platform(extra: &mut serde_json::Value, platform: PluginType) {
        if let Some(obj) = extra.as_object_mut() {
            obj.insert(
                CHANNEL_PLATFORM_EXTRA_KEY.to_owned(),
                serde_json::Value::String(platform.to_string()),
            );
        }
    }

    /// Backfill `channel-file-send` into an existing channel conversation's
    /// frozen `extra.skills` so the next session rebuild injects it (BUG-152).
    /// Best-effort: failures are logged and never fail the message send.
    async fn ensure_channel_file_send_skill(&self, owner_user_id: &str, conversation_id: &str, platform: PluginType) {
        if !capabilities_for_platform(platform).file_send {
            return;
        }
        // Single source of truth (BUG-152 L4): the conversation layer computes
        // the auto-inject baseline for legacy rows and merges the skill while
        // preserving every existing entry.
        match self
            .conversation_svc
            .ensure_frozen_skill(owner_user_id, conversation_id, CHANNEL_FILE_SEND_SKILL)
            .await
        {
            Ok(true) => {
                info!(
                    conversation_id,
                    "backfilled channel-file-send skill into channel conversation"
                );
            }
            Ok(false) => {}
            Err(error) => {
                warn!(
                    conversation_id,
                    error = %error,
                    "failed to backfill channel-file-send skill into conversation extra"
                );
            }
        }
    }

    /// Processes a stream event from the AI agent and converts it to
    /// an optional outgoing message for the IM platform.
    ///
    /// Returns `None` for events that don't need to be sent to the user
    /// (e.g., internal status updates, thinking traces).
    pub fn process_stream_event(event: &AgentStreamEvent) -> Option<StreamAction> {
        match event {
            AgentStreamEvent::Text(data) => Some(StreamAction::AppendText(data.content.clone())),
            AgentStreamEvent::Finish(_) => Some(StreamAction::Finish),
            AgentStreamEvent::Error(data) => Some(StreamAction::Error(data.message.clone())),
            AgentStreamEvent::Thinking(data) => Some(StreamAction::Thinking(data.content.clone())),
            AgentStreamEvent::ToolCall(data) => Some(StreamAction::ToolCall {
                name: data.name.clone(),
                status: format!("{:?}", data.status),
            }),
            // BUG boundary the inbound relay renders as a new message (REQ-028).
            // The app opened a fresh text bubble here, so the IM side must too;
            // relays only act on it when segmented delivery is enabled.
            AgentStreamEvent::SegmentBreak => Some(StreamAction::SegmentBreak),
            // Events that don't produce user-facing messages
            AgentStreamEvent::Start(_)
            | AgentStreamEvent::Tips(_)
            | AgentStreamEvent::ToolGroup(_)
            | AgentStreamEvent::AgentStatus(_)
            | AgentStreamEvent::Plan(_)
            | AgentStreamEvent::Permission(_)
            | AgentStreamEvent::AcpPermission(_)
            // IM channels have no interactive question card; the ask stays
            // pending in the app UI (same treatment as Permission).
            | AgentStreamEvent::Ask(_)
            // REQ-048: plan approvals are a web-UI card; channel sessions deny
            // EnterPlanMode/ExitPlanMode so this frame never fires there.
            | AgentStreamEvent::PlanApproval(_)
            // REQ-052 Phase B: elicitation cards are a web-UI interaction; CUA
            // is denied in channel sessions and IM has no card surface.
            | AgentStreamEvent::Elicitation(_)
            | AgentStreamEvent::AcpToolCall(_)
            | AgentStreamEvent::AvailableCommands(_)
            | AgentStreamEvent::SkillSuggest(_)
            | AgentStreamEvent::CronTrigger(_)
            | AgentStreamEvent::AcpModelInfo(_)
            | AgentStreamEvent::AcpModeInfo(_)
            | AgentStreamEvent::AcpConfigOption(_)
            | AgentStreamEvent::AcpSessionInfo(_)
            | AgentStreamEvent::AcpContextUsage(_)
            // Live terminal snapshots are a web-UI card refresh; the final
            // command outcome reaches the IM transcript via the tool result.
            | AgentStreamEvent::AcpTerminalOutput(_)
            | AgentStreamEvent::AcpPromptHookWarning(_)
            | AgentStreamEvent::System(_)
            | AgentStreamEvent::RequestTrace(_)
            | AgentStreamEvent::SlashCommandsUpdated(_)
            | AgentStreamEvent::SessionAssigned(_)
            | AgentStreamEvent::BackendTurnBound(_)
            // A workflow progress refresh is a live re-render of a card in the
            // web UI; an IM transcript has no card to update, and streaming one
            // message per refresh would spam the channel.
            | AgentStreamEvent::WorkflowProgress(_)
            // REQ-049 2b: sub-agent step lifecycle is a TurnActivity children
            // detail only; IM channels render no sub-agent step list.
            | AgentStreamEvent::SubagentStep(_)
            | AgentStreamEvent::AcpDialectSignal(_)
            // Internal-only correlation frame for mid-turn interjection; never
            // user-facing (consumed by the conversation layer's watcher).
            | AgentStreamEvent::MessageLifecycle(_)
            // BUG-069 internal-only final-text reconciliation candidate; never
            // user-facing (consumed by the conversation relay).
            | AgentStreamEvent::FinalTextCandidate(_)
            // REQ-009 next-prompt hint: a composer affordance in the desktop UI;
            // IM platforms have no input box to hint at.
            | AgentStreamEvent::ReplySuggestion(_)
            // REQ-037 internal-only permission/ask resolution frames; never
            // user-facing (consumed by the conversation relay).
            | AgentStreamEvent::PermissionResolved(_)
            | AgentStreamEvent::AskResolved(_)
            | AgentStreamEvent::PlanApprovalResolved(_)
            | AgentStreamEvent::ElicitationResolved(_)
            | AgentStreamEvent::ConfirmationRemoved(_) => None,
        }
    }

    /// Builds the "thinking" placeholder message sent immediately after
    /// receiving a user message, before the AI starts streaming.
    pub fn build_thinking_message() -> UnifiedOutgoingMessage {
        UnifiedOutgoingMessage {
            uuid: None,
            message_type: OutgoingMessageType::Text,
            text: Some("\u{23f3} Thinking...".into()),
            parse_mode: None,
            buttons: None,
            keyboard: None,
            image_url: None,
            file_url: None,
            file_name: None,
            media_actions: None,
            reply_to_message_id: None,
            silent: None,
        }
    }

    /// Builds the final message after streaming completes, including
    /// action buttons for the user.
    pub fn build_final_message(text: &str) -> UnifiedOutgoingMessage {
        UnifiedOutgoingMessage {
            uuid: None,
            message_type: OutgoingMessageType::Buttons,
            text: Some(text.to_owned()),
            parse_mode: None,
            buttons: Some(vec![vec![
                ActionButton {
                    label: "\u{1f504} Regenerate".into(),
                    action: "chat.regenerate".into(),
                    params: None,
                },
                ActionButton {
                    label: "\u{25b6}\u{fe0f} Continue".into(),
                    action: "chat.continue".into(),
                    params: None,
                },
                ActionButton {
                    label: "\u{2795} New Session".into(),
                    action: "session.new".into(),
                    params: None,
                },
            ]]),
            keyboard: None,
            image_url: None,
            file_url: None,
            file_name: None,
            media_actions: None,
            reply_to_message_id: None,
            silent: None,
        }
    }

    /// Builds an intermediate streaming message (for editMessage calls).
    pub fn build_streaming_message(text: &str) -> UnifiedOutgoingMessage {
        UnifiedOutgoingMessage {
            uuid: None,
            message_type: OutgoingMessageType::Text,
            text: Some(text.to_owned()),
            parse_mode: None,
            buttons: None,
            keyboard: None,
            image_url: None,
            file_url: None,
            file_name: None,
            media_actions: None,
            reply_to_message_id: None,
            silent: None,
        }
    }

    /// Returns the stream throttle interval for editMessage calls.
    pub fn throttle_interval() -> std::time::Duration {
        STREAM_THROTTLE_INTERVAL
    }

    /// Returns the tool confirmation timeout duration.
    pub fn confirm_timeout() -> std::time::Duration {
        TOOL_CONFIRM_TIMEOUT
    }

    /// Build the `extra` JSON for channel conversations.
    ///
    /// Sets `session_mode` to `"yolo"` so the agent auto-approves tool calls —
    /// channel users have no interactive UI for confirmations.
    pub fn build_channel_extra(backend: Option<&str>) -> serde_json::Value {
        let mut extra = serde_json::json!({
            "session_mode": "yolo",
        });
        if let Some(b) = backend {
            extra["backend"] = serde_json::Value::String(b.to_owned());
        }
        extra
    }
}

/// BUG-023 P3: resolve the mid-turn origin from the atomic snapshot carried by
/// `SendMessageResponse`. Never re-reads runtime state: the turn may already
/// have ended by the time the channel layer decides whether to spawn a relay.
pub(crate) fn midturn_origin_from_snapshot(
    delivered_midturn: bool,
    active_turn_origin: Option<&str>,
) -> Option<aionui_conversation::turn_delivery::SendOrigin> {
    if !delivered_midturn {
        return None;
    }
    active_turn_origin.and_then(aionui_conversation::turn_delivery::SendOrigin::from_wire_str)
}

/// Result of sending a message to the agent.
#[derive(Debug)]
pub struct SendResult {
    pub conversation_id: String,
    /// Agent event stream for the ChannelStreamRelay.
    /// `None` when the agent task could not be found after sending
    /// (should not happen in normal flow), or when the message was delivered
    /// into an already-running turn whose relay already owns the stream.
    pub stream_rx: Option<broadcast::Receiver<AgentStreamEvent>>,
    /// True when the message was merged into the active turn instead of
    /// opening a new one. Used for diagnostics; relay reuse is decided by the
    /// orchestrator's liveness registry, not by this flag.
    pub delivered_midturn: bool,
    /// BUG-040: origin of the RUNNING turn this message merged into (only set
    /// when `delivered_midturn`). `External` means the turn-completion outlet
    /// owns delivery, so the orchestrator must not spawn a relay.
    pub active_turn_origin: Option<aionui_conversation::turn_delivery::SendOrigin>,
}

/// Actions derived from agent stream events.
#[derive(Debug, Clone)]
pub enum StreamAction {
    /// Append text content to the current response.
    AppendText(String),
    /// Streaming finished.
    Finish,
    /// An error occurred.
    Error(String),
    /// Agent is thinking/reasoning.
    Thinking(String),
    /// Tool call status update.
    ToolCall { name: String, status: String },
    /// Intra-turn soft boundary: the next batch of text belongs to a new IM
    /// message (REQ-028). Relays ignore it when segmented delivery is off.
    SegmentBreak,
}

/// Maps a PluginType to the corresponding ConversationSource.
fn platform_to_source(platform: PluginType) -> ConversationSource {
    match platform {
        PluginType::Telegram => ConversationSource::Telegram,
        PluginType::Lark => ConversationSource::Lark,
        PluginType::Dingtalk => ConversationSource::Dingtalk,
        PluginType::Weixin => ConversationSource::Weixin,
        // Reserved variants default to Aionui
        PluginType::Slack | PluginType::Discord => ConversationSource::Aionui,
    }
}

/// Parses a top-level agent_type string to an AgentType enum.
///
/// Falls back to `AgentType::Acp` for unknown values.
fn parse_agent_type(s: &str) -> Result<AgentType, ChannelError> {
    let agent_type = match s {
        "acp" => AgentType::Acp,
        "gemini" => AgentType::Gemini,
        "openclaw-gateway" => AgentType::OpenclawGateway,
        "nanobot" => AgentType::Nanobot,
        "remote" => AgentType::Remote,
        "aionrs" => AgentType::Aionrs,
        // agy is a direct-CLI agent that does NOT speak ACP. Letting it reach
        // the `_` fallback below made a channel bot bound to Antigravity open
        // its conversation as `acp`, which routes it into the ACP manager and
        // fails to start — the fallback's "unknown" warning is the only trace.
        "antigravity" => AgentType::Antigravity,
        _ => {
            warn!(agent_type = %s, "unknown agent type, defaulting to Acp");
            AgentType::Acp
        }
    };

    if agent_type.is_deprecated_runtime() {
        return Err(ChannelError::InvalidConfig(DEPRECATED_AGENT_TYPE_MESSAGE.into()));
    }

    Ok(agent_type)
}

fn channel_conversation_name(
    platform: PluginType,
    agent_type: &str,
    backend: Option<&str>,
    chat_id: Option<&str>,
) -> String {
    let short = match platform {
        PluginType::Telegram => "tg",
        PluginType::Lark => "lark",
        PluginType::Dingtalk => "ding",
        PluginType::Weixin => "wx",
        PluginType::Slack => "slack",
        PluginType::Discord => "discord",
    };

    let mut parts = vec![short.to_owned()];
    if !agent_type.is_empty() {
        parts.push(agent_type.to_owned());
    }
    if agent_type == "acp"
        && let Some(b) = backend
    {
        parts.push(b.to_owned());
    }
    if let Some(cid) = chat_id {
        let end = cid.len().min(8);
        parts.push(cid[..end].to_owned());
    }
    parts.join("-")
}

#[cfg(test)]
mod tests {
    use super::*;
    use aionui_ai_agent::protocol::events::{
        ErrorEventData, FinishEventData, StartEventData, TextEventData, ThinkingEventData, ToolCallEventData,
        ToolCallStatus,
    };
    use aionui_common::ProviderWithModel;

    // ── platform_to_source ─────────────────────────────────────────────

    #[test]
    fn platform_to_source_telegram() {
        assert_eq!(platform_to_source(PluginType::Telegram), ConversationSource::Telegram);
    }

    #[test]
    fn platform_to_source_lark() {
        assert_eq!(platform_to_source(PluginType::Lark), ConversationSource::Lark);
    }

    #[test]
    fn platform_to_source_dingtalk() {
        assert_eq!(platform_to_source(PluginType::Dingtalk), ConversationSource::Dingtalk);
    }

    #[test]
    fn platform_to_source_weixin() {
        assert_eq!(platform_to_source(PluginType::Weixin), ConversationSource::Weixin);
    }

    #[test]
    fn platform_to_source_reserved_defaults_to_aionui() {
        assert_eq!(platform_to_source(PluginType::Slack), ConversationSource::Aionui);
        assert_eq!(platform_to_source(PluginType::Discord), ConversationSource::Aionui);
    }

    // ── parse_agent_type ───────────────────────────────────────────────

    #[test]
    fn parse_known_agent_types() {
        assert_eq!(parse_agent_type("acp").unwrap(), AgentType::Acp);
        assert_eq!(parse_agent_type("aionrs").unwrap(), AgentType::Aionrs);
    }

    #[test]
    fn antigravity_is_not_collapsed_into_acp() {
        // Falling through to the `_` arm would open the channel conversation as
        // `acp` and route agy into the ACP manager, which it does not speak.
        assert_eq!(parse_agent_type("antigravity").unwrap(), AgentType::Antigravity);
    }

    #[test]
    fn parse_agent_type_rejects_deprecated_channel_runtime_types() {
        for raw in ["openclaw-gateway", "nanobot", "remote", "gemini"] {
            let err = parse_agent_type(raw).unwrap_err();
            assert!(matches!(err, ChannelError::InvalidConfig(_)));
        }
    }

    #[test]
    fn parse_unknown_agent_type_defaults_to_acp() {
        assert_eq!(parse_agent_type("unknown").unwrap(), AgentType::Acp);
        assert_eq!(parse_agent_type("").unwrap(), AgentType::Acp);
    }

    #[test]
    fn channel_creation_gate_rejects_unenforceable_shell_backends_only() {
        for (agent_type, backend) in [
            ("acp", Some("codex")),
            ("acp", Some("gemini")),
            ("acp", Some("opencode")),
            ("acp", None),
        ] {
            let error = channel_creation_shell_policy_gate(agent_type, backend)
                .expect_err("unenforceable channel backend must be rejected at creation");
            match error {
                ChannelError::Unsupported(detail) => assert!(
                    aionui_common::channel_tool_policy::is_channel_shell_policy_rejection(&detail),
                    "expected policy marker, got: {detail}"
                ),
                other => panic!("expected Unsupported shell policy rejection, got: {other}"),
            }
        }
        for (agent_type, backend) in [
            ("aionrs", None),
            ("acp", Some("claude")),
            ("antigravity", Some("antigravity")),
        ] {
            channel_creation_shell_policy_gate(agent_type, backend)
                .unwrap_or_else(|error| panic!("{agent_type}/{backend:?} must be allowed: {error}"));
        }
    }

    // ── process_stream_event ───────────────────────────────────────────

    #[test]
    fn text_event_produces_append() {
        let event = AgentStreamEvent::Text(TextEventData {
            content: "Hello".into(),
        });
        let action = ChannelMessageService::process_stream_event(&event);
        match action {
            Some(StreamAction::AppendText(text)) => assert_eq!(text, "Hello"),
            _ => panic!("Expected AppendText"),
        }
    }

    #[test]
    fn finish_event_produces_finish() {
        let event = AgentStreamEvent::Finish(FinishEventData { session_id: None });
        let action = ChannelMessageService::process_stream_event(&event);
        assert!(matches!(action, Some(StreamAction::Finish)));
    }

    #[test]
    fn error_event_produces_error() {
        let event = AgentStreamEvent::Error(ErrorEventData::legacy("timeout", None));
        let action = ChannelMessageService::process_stream_event(&event);
        match action {
            Some(StreamAction::Error(msg)) => assert_eq!(msg, "timeout"),
            _ => panic!("Expected Error"),
        }
    }

    #[test]
    fn thinking_event_produces_thinking() {
        let event = AgentStreamEvent::Thinking(ThinkingEventData {
            content: "Analyzing...".into(),
            subject: None,
            duration: None,
            status: None,
        });
        let action = ChannelMessageService::process_stream_event(&event);
        match action {
            Some(StreamAction::Thinking(text)) => assert_eq!(text, "Analyzing..."),
            _ => panic!("Expected Thinking"),
        }
    }

    #[test]
    fn tool_call_event_produces_tool_call() {
        let event = AgentStreamEvent::ToolCall(ToolCallEventData {
            image: None,
            call_id: "c1".into(),
            name: "read_file".into(),
            args: serde_json::Value::Null,
            status: ToolCallStatus::Running,
            description: None,
            parent_call_id: None,
            input: None,
            output: None,
            label: None,
            progress: None,
            file_changes: None,
        });
        let action = ChannelMessageService::process_stream_event(&event);
        match action {
            Some(StreamAction::ToolCall { name, status }) => {
                assert_eq!(name, "read_file");
                assert_eq!(status, "Running");
            }
            _ => panic!("Expected ToolCall"),
        }
    }

    #[test]
    fn segment_break_maps_to_a_segment_break_action() {
        // REQ-028: the boundary must reach the relay instead of being dropped;
        // relays themselves decide whether to honour it (switch off = ignore).
        let action = ChannelMessageService::process_stream_event(&AgentStreamEvent::SegmentBreak);
        assert!(matches!(action, Some(StreamAction::SegmentBreak)));
    }

    #[test]
    fn subagent_step_event_produces_none() {
        let event = AgentStreamEvent::SubagentStep(aionui_ai_agent::protocol::events::SubagentStepEventData {
            subagent_id: "sa_1".into(),
            run_seq: 1,
            step_index: 0,
            call_id: "call_0".into(),
            tool_name: "Read".into(),
            status: aionui_ai_agent::protocol::events::SubagentStepStatus::Running,
            elapsed_ms: None,
        });
        assert!(ChannelMessageService::process_stream_event(&event).is_none());
    }

    #[test]
    fn start_event_produces_none() {
        let event = AgentStreamEvent::Start(StartEventData { session_id: None });
        assert!(ChannelMessageService::process_stream_event(&event).is_none());
    }

    // ── build_thinking_message ─────────────────────────────────────────

    #[test]
    fn thinking_message_has_text() {
        let msg = ChannelMessageService::build_thinking_message();
        assert_eq!(msg.message_type, OutgoingMessageType::Text);
        let text = msg.text.unwrap();
        assert!(text.contains("Thinking"));
    }

    // ── build_final_message ────────────────────────────────────────────

    #[test]
    fn final_message_has_buttons() {
        let msg = ChannelMessageService::build_final_message("Response text");
        assert_eq!(msg.message_type, OutgoingMessageType::Buttons);
        assert_eq!(msg.text.as_deref(), Some("Response text"));
        let buttons = msg.buttons.unwrap();
        assert!(!buttons.is_empty());
        assert!(buttons[0].len() >= 2);
    }

    // ── build_streaming_message ────────────────────────────────────────

    #[test]
    fn streaming_message_is_plain_text() {
        let msg = ChannelMessageService::build_streaming_message("partial...");
        assert_eq!(msg.message_type, OutgoingMessageType::Text);
        assert_eq!(msg.text.as_deref(), Some("partial..."));
        assert!(msg.buttons.is_none());
    }

    // ── throttle & timeout constants ───────────────────────────────────

    #[test]
    fn throttle_interval_is_500ms() {
        assert_eq!(
            ChannelMessageService::throttle_interval(),
            std::time::Duration::from_millis(500)
        );
    }

    #[test]
    fn confirm_timeout_is_15s() {
        assert_eq!(
            ChannelMessageService::confirm_timeout(),
            std::time::Duration::from_secs(15)
        );
    }

    // ── build_channel_extra ───────────────────────────────────────────

    #[test]
    fn lark_channel_extra_injects_channel_file_send_skill() {
        let mut extra = ChannelMessageService::build_channel_extra(None);
        ChannelMessageService::inject_capability_skills(&mut extra, PluginType::Lark);
        assert_eq!(extra["preset_enabled_skills"], serde_json::json!(["channel-file-send"]));
    }

    #[test]
    fn weixin_channel_extra_injects_channel_file_send_skill() {
        let mut extra = ChannelMessageService::build_channel_extra(None);
        ChannelMessageService::inject_capability_skills(&mut extra, PluginType::Weixin);
        assert_eq!(extra["preset_enabled_skills"], serde_json::json!(["channel-file-send"]));
    }

    #[test]
    fn text_only_channel_extra_does_not_inject_file_send_skill() {
        for platform in [
            PluginType::Telegram,
            PluginType::Dingtalk,
            PluginType::Slack,
            PluginType::Discord,
        ] {
            let mut extra = ChannelMessageService::build_channel_extra(None);
            ChannelMessageService::inject_capability_skills(&mut extra, platform);
            assert!(extra.get("preset_enabled_skills").is_none(), "{platform}");
        }
    }

    #[test]
    fn yolo_extra_contains_session_mode() {
        let extra = ChannelMessageService::build_channel_extra(None);
        assert_eq!(extra["session_mode"], "yolo");
        assert!(extra.get("backend").is_none());
    }

    #[test]
    fn build_channel_extra_records_platform_for_every_plugin_type() {
        for (platform, expected) in [
            (PluginType::Telegram, "telegram"),
            (PluginType::Lark, "lark"),
            (PluginType::Dingtalk, "dingtalk"),
            (PluginType::Weixin, "weixin"),
            (PluginType::Slack, "slack"),
            (PluginType::Discord, "discord"),
        ] {
            let mut extra = ChannelMessageService::build_channel_extra(None);
            ChannelMessageService::inject_channel_platform(&mut extra, platform);
            assert_eq!(extra["channel_platform"], serde_json::json!(expected));
            assert_eq!(extra["session_mode"], serde_json::json!("yolo"));
        }
    }

    #[test]
    fn create_extra_carries_channel_platform_for_slack_and_discord() {
        for (platform, expected) in [(PluginType::Slack, "slack"), (PluginType::Discord, "discord")] {
            let mut extra = ChannelMessageService::build_channel_extra(Some("claude"));
            ChannelMessageService::inject_channel_platform(&mut extra, platform);
            ChannelMessageService::inject_capability_skills(&mut extra, platform);
            assert_eq!(extra["channel_platform"], serde_json::json!(expected));
            assert_eq!(extra["session_mode"], serde_json::json!("yolo"));
            assert_eq!(extra["backend"], serde_json::json!("claude"));
            assert!(extra.get("preset_enabled_skills").is_none());
        }
    }

    #[test]
    fn yolo_extra_with_backend() {
        let extra = ChannelMessageService::build_channel_extra(Some("claude"));
        assert_eq!(extra["session_mode"], "yolo");
        assert_eq!(extra["backend"], "claude");
    }

    // ── model placement by agent_type (regression: non-aionrs must not
    //    use top-level model) ──────────────────────────────────────────

    #[test]
    fn acp_model_goes_into_extra_not_top_level() {
        let agent_type = AgentType::Acp;
        let model = ProviderWithModel {
            provider_id: "prov1".into(),
            model: "claude-sonnet".into(),
            use_model: Some("global.anthropic.claude-sonnet-4-6".into()),
        };
        let mut extra = ChannelMessageService::build_channel_extra(Some("codex"));

        let top_level_model = if agent_type == AgentType::Aionrs {
            Some(model.clone())
        } else {
            extra["model"] = serde_json::to_value(&model).unwrap();
            None
        };

        assert!(top_level_model.is_none(), "acp must not have top-level model");
        assert_eq!(extra["model"]["provider_id"], "prov1");
        assert_eq!(extra["model"]["use_model"], "global.anthropic.claude-sonnet-4-6");
    }

    #[test]
    fn aionrs_model_stays_at_top_level() {
        let agent_type = AgentType::Aionrs;
        let model = ProviderWithModel {
            provider_id: "prov2".into(),
            model: "gpt-4o".into(),
            use_model: None,
        };
        let mut extra = ChannelMessageService::build_channel_extra(None);

        let top_level_model = if agent_type == AgentType::Aionrs {
            Some(model.clone())
        } else {
            extra["model"] = serde_json::to_value(&model).unwrap();
            None
        };

        assert!(top_level_model.is_some(), "aionrs must use top-level model");
        assert!(extra.get("model").is_none() || extra["model"].is_null());
    }

    // ── channel_conversation_name ─────────────────────────────────────

    #[test]
    fn conv_name_telegram_acp_with_backend() {
        let name = channel_conversation_name(PluginType::Telegram, "acp", Some("claude"), Some("70880480"));
        assert_eq!(name, "tg-acp-claude-70880480");
    }

    #[test]
    fn conv_name_telegram_aionrs() {
        let name = channel_conversation_name(PluginType::Telegram, "aionrs", None, Some("70880480"));
        assert_eq!(name, "tg-aionrs-70880480");
    }

    #[test]
    fn conv_name_lark_acp_no_backend() {
        let name = channel_conversation_name(PluginType::Lark, "acp", None, Some("abcdef12"));
        assert_eq!(name, "lark-acp-abcdef12");
    }

    #[test]
    fn conv_name_dingtalk_truncates_long_chat_id() {
        let name = channel_conversation_name(PluginType::Dingtalk, "acp", Some("vertex"), Some("123456789abcdef"));
        assert_eq!(name, "ding-acp-vertex-12345678");
    }

    #[test]
    fn conv_name_weixin_no_chat_id() {
        let name = channel_conversation_name(PluginType::Weixin, "acp", Some("gemini"), None);
        assert_eq!(name, "wx-acp-gemini");
    }

    #[test]
    fn conv_name_non_acp_ignores_backend() {
        let name = channel_conversation_name(PluginType::Telegram, "aionrs", Some("claude"), Some("70880480"));
        assert_eq!(name, "tg-aionrs-70880480");
    }

    /// BUG-023 P3: the mid-turn origin comes from the atomic snapshot on
    /// `SendMessageResponse`; the orchestrator decision uses that same value,
    /// so a turn that ended between delivery and the relay decision cannot
    /// flip the answer into a second delivery.
    #[test]
    fn midturn_origin_comes_from_the_response_snapshot() {
        use aionui_conversation::turn_delivery::SendOrigin;

        assert_eq!(midturn_origin_from_snapshot(true, Some("rest")), Some(SendOrigin::Rest));
        assert_eq!(
            midturn_origin_from_snapshot(true, Some("external")),
            Some(SendOrigin::External)
        );
        assert_eq!(
            midturn_origin_from_snapshot(true, Some("channel_inbound")),
            Some(SendOrigin::ChannelInbound)
        );
        assert_eq!(
            midturn_origin_from_snapshot(true, Some("team_mailbox")),
            Some(SendOrigin::TeamMailbox)
        );
        // Ordinary new-turn response carries no snapshot.
        assert_eq!(midturn_origin_from_snapshot(false, Some("external")), None);
        // Missing/unknown wire value keeps today's "unknown origin" behaviour.
        assert_eq!(midturn_origin_from_snapshot(true, None), None);
        assert_eq!(midturn_origin_from_snapshot(true, Some("bogus")), None);

        // Orchestrator decision on the SAME snapshot: an outlet-delivered turn
        // must never spawn a relay, even if the turn has already ended by the
        // time the channel layer decides.
        let external = midturn_origin_from_snapshot(true, Some("external"));
        assert_eq!(external, Some(SendOrigin::External));
        assert!(
            !crate::orchestrator::should_spawn_relay(true, external),
            "external mid-turn snapshot must not spawn a channel relay"
        );
        let rest = midturn_origin_from_snapshot(true, Some("rest"));
        assert!(
            !crate::orchestrator::should_spawn_relay(true, rest),
            "rest mid-turn snapshot must not spawn a channel relay"
        );
        let inbound = midturn_origin_from_snapshot(true, Some("channel_inbound"));
        assert!(
            crate::orchestrator::should_spawn_relay(true, inbound),
            "inbound mid-turn keeps its relay path"
        );
    }
}
