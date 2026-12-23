use std::sync::Arc;

use aionui_api_types::ChatFileRef;
use tokio::sync::mpsc;
use tracing::{error, info, warn};

use crate::action::{ActionExecutor, MessageResult};
use crate::attachment::AttachmentResolver;
use crate::error::ChannelError;
use crate::inbound::{InboundAttachmentError, InboundAttachmentResolver, NOTICE_NO_CONTENT};
use crate::message_service::ChannelMessageService;
use crate::outbound::OutboundRegistry;
use crate::session::SessionManager;
use crate::stream_relay::{ChannelSender, ChannelStreamRelay, RelayConfig, throttle_ms_for_platform};
use crate::types::{
    ActionBehavior, OutgoingMessageType, PluginType, UnifiedAttachment, UnifiedIncomingMessage, UnifiedOutgoingMessage,
};
use aionui_conversation::turn_delivery::SendOrigin;

/// Orchestrates the full channel message lifecycle.
///
/// Consumes incoming IM messages from `message_rx` and tool confirmation
/// callbacks from `confirm_rx`, driving the pipeline:
/// 1. ActionExecutor routing (auth → action/AI dispatch)
/// 2. For Dispatched: send_to_agent + spawn ChannelStreamRelay
/// 3. For Action: reply via plugin
/// 4. Forward tool confirmations to the agent
pub struct ChannelOrchestrator {
    action_executor: Arc<ActionExecutor>,
    message_service: Arc<ChannelMessageService>,
    session_manager: Arc<SessionManager>,
    sender: Arc<dyn ChannelSender>,
    attachment_resolver: Option<Arc<dyn AttachmentResolver>>,
    /// Downloads platform media attached to incoming messages into local temp
    /// files (BUG-189). `None` keeps text-only dispatch behaviour.
    inbound_attachment_resolver: Option<Arc<dyn InboundAttachmentResolver>>,
    /// One delivery per chat, shared with the external-turn outlet (BUG-040).
    /// A chat maps to one channel conversation, so a second dispatch while a
    /// relay is alive must reuse it — two relays would both consume the same
    /// `Finish` and send the answer twice. The same registry is what makes the
    /// external-turn outlet skip a chat an inbound relay already owns.
    outbound: Arc<OutboundRegistry>,
}

impl ChannelOrchestrator {
    pub fn new(
        action_executor: Arc<ActionExecutor>,
        message_service: Arc<ChannelMessageService>,
        session_manager: Arc<SessionManager>,
        sender: Arc<dyn ChannelSender>,
        outbound: Arc<OutboundRegistry>,
    ) -> Self {
        Self {
            action_executor,
            message_service,
            session_manager,
            sender,
            attachment_resolver: None,
            inbound_attachment_resolver: None,
            outbound,
        }
    }

    /// Inject the app-layer attachment resolver (BUG-152).
    pub fn with_attachment_resolver(mut self, resolver: Option<Arc<dyn AttachmentResolver>>) -> Self {
        self.attachment_resolver = resolver;
        self
    }

    /// Inject the inbound attachment resolver (BUG-189: e.g. the channel
    /// manager, which delegates to the active plugin).
    pub fn with_inbound_attachment_resolver(mut self, resolver: Option<Arc<dyn InboundAttachmentResolver>>) -> Self {
        self.inbound_attachment_resolver = resolver;
        self
    }

    /// Start the message loop. Runs until both channels close.
    pub async fn run(
        self,
        mut message_rx: mpsc::Receiver<UnifiedIncomingMessage>,
        mut confirm_rx: mpsc::Receiver<(String, String)>,
    ) {
        info!("ChannelOrchestrator started");

        loop {
            tokio::select! {
                Some(msg) = message_rx.recv() => {
                    self.handle_message(msg).await;
                }
                Some((call_id, value)) = confirm_rx.recv() => {
                    handle_confirm(&call_id, &value);
                }
                else => break,
            }
        }

        info!("ChannelOrchestrator stopped (channels closed)");
    }

    async fn handle_message(&self, msg: UnifiedIncomingMessage) {
        let platform = msg.platform;
        let chat_id = msg.chat_id.clone();
        let plugin_id = platform.to_string();
        let message_id = msg.id.clone();
        let text = msg.content.text.clone();
        let attachments = msg.content.attachments.clone().unwrap_or_default();
        let message_owner_user_id = msg
            .owner_user_id
            .clone()
            .or_else(|| self.action_executor.owner_user_id().map(ToOwned::to_owned));

        let executor = Arc::clone(&self.action_executor);
        let msg_svc = Arc::clone(&self.message_service);
        let session_mgr = Arc::clone(&self.session_manager);
        let sender = Arc::clone(&self.sender);
        let attachment_resolver = self.attachment_resolver.clone();
        let inbound_attachment_resolver = self.inbound_attachment_resolver.clone();
        let outbound = Arc::clone(&self.outbound);

        tokio::spawn(async move {
            match executor.handle_incoming_message(&msg).await {
                Ok(MessageResult::Action(response)) => {
                    if let Some(owner_user_id) = message_owner_user_id.as_deref() {
                        send_action_response(&sender, owner_user_id, &plugin_id, &chat_id, &response).await;
                    } else {
                        warn!("dropping channel action response without owner user");
                    }
                }
                Ok(MessageResult::Dispatched {
                    owner_user_id,
                    session_id,
                    conversation_id,
                }) => {
                    handle_dispatched(
                        &msg_svc,
                        &session_mgr,
                        &sender,
                        attachment_resolver,
                        inbound_attachment_resolver,
                        &outbound,
                        &owner_user_id,
                        &session_id,
                        conversation_id.as_deref(),
                        &message_id,
                        &text,
                        &attachments,
                        platform,
                        &plugin_id,
                        &chat_id,
                    )
                    .await;
                }
                Ok(MessageResult::AlreadyProcessing) => {
                    info!(chat_id = %chat_id, "message ignored: already processing");
                }
                Ok(MessageResult::Ignored) => {
                    // Reason already logged in handle_incoming_message.
                }
                Err(e) => {
                    error!(error = %e, "failed to handle incoming message");
                }
            }
        });
    }
}

async fn send_action_response(
    sender: &Arc<dyn ChannelSender>,
    owner_user_id: &str,
    plugin_id: &str,
    chat_id: &str,
    response: &crate::types::ActionResponse,
) {
    if let Some(text) = &response.text {
        let outgoing = UnifiedOutgoingMessage {
            uuid: None,
            message_type: OutgoingMessageType::Text,
            text: Some(text.clone()),
            parse_mode: response.parse_mode,
            buttons: response.buttons.clone(),
            keyboard: response.keyboard.clone(),
            image_url: None,
            file_url: None,
            file_name: None,
            media_actions: None,
            reply_to_message_id: None,
            silent: None,
        };

        match response.behavior {
            ActionBehavior::Edit => {
                if let Some(ref edit_id) = response.edit_message_id {
                    let _ = sender
                        .edit_message(owner_user_id, plugin_id, chat_id, edit_id, outgoing)
                        .await;
                }
            }
            _ => {
                let _ = sender.send_message(owner_user_id, plugin_id, chat_id, outgoing).await;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_dispatched(
    msg_svc: &Arc<ChannelMessageService>,
    session_mgr: &Arc<SessionManager>,
    sender: &Arc<dyn ChannelSender>,
    attachment_resolver: Option<Arc<dyn AttachmentResolver>>,
    inbound_attachment_resolver: Option<Arc<dyn InboundAttachmentResolver>>,
    outbound: &Arc<OutboundRegistry>,
    owner_user_id: &str,
    session_id: &str,
    conversation_id: Option<&str>,
    message_id: &str,
    text: &str,
    attachments: &[UnifiedAttachment],
    platform: PluginType,
    plugin_id: &str,
    chat_id: &str,
) {
    let session = match session_mgr.get_session_by_id(owner_user_id, session_id).await {
        Ok(Some(s)) => s,
        Ok(None) => {
            warn!(session_id = %session_id, "session not found after dispatch");
            return;
        }
        Err(e) => {
            error!(error = %e, "failed to get session");
            return;
        }
    };

    // BUG-189: materialize platform attachments (e.g. a Lark image) into local
    // temp files before sending. An attachment-only message has empty text, so
    // without a file the send would hit the empty-content validation and show
    // an internal error card.
    let (files, attachment_notice) = materialize_inbound_files(
        inbound_attachment_resolver.as_deref(),
        owner_user_id,
        platform,
        message_id,
        attachments,
    )
    .await;

    if text.trim().is_empty() && files.is_empty() {
        let notice = attachment_notice.unwrap_or_else(|| NOTICE_NO_CONTENT.to_owned());
        warn!(
            platform = %platform,
            message_id = %message_id,
            "no deliverable text or attachment; replying with friendly notice"
        );
        send_text_notice(sender, owner_user_id, plugin_id, chat_id, notice).await;
        return;
    }

    let send_result = match msg_svc
        .send_to_agent(owner_user_id, &session, text, files, platform)
        .await
    {
        Ok(r) => r,
        Err(e) => {
            error!(error = %e, "failed to send to agent");
            // Never expose the internal error text to the user; the raw error
            // stays in the log line above.
            let err_msg = UnifiedOutgoingMessage {
                uuid: None,
                message_type: OutgoingMessageType::Text,
                text: Some(user_facing_send_error(&e)),
                parse_mode: None,
                buttons: None,
                keyboard: None,
                image_url: None,
                file_url: None,
                file_name: None,
                media_actions: None,
                reply_to_message_id: None,
                silent: None,
            };
            let _ = sender.send_message(owner_user_id, plugin_id, chat_id, err_msg).await;
            return;
        }
    };

    // Bind conversation to session if newly created
    if conversation_id.is_none()
        && let Err(e) = session_mgr
            .bind_conversation(owner_user_id, session_id, &send_result.conversation_id)
            .await
    {
        warn!(error = %e, "failed to bind conversation to session");
    }

    // BUG-040/BUG-047: a mid-turn interjection merged into a turn that the
    // turn-completion outlet delivers must not spawn a relay — both paths would
    // send the same answer. Since BUG-047 the outlet owns Rest and External
    // turns; an inbound turn and a team-mailbox turn keep their relay here.
    if !should_spawn_relay(send_result.delivered_midturn, send_result.active_turn_origin) {
        info!(
            conversation_id = %send_result.conversation_id,
            chat_id = %chat_id,
            "mid-turn delivery into an outlet-delivered turn; the turn-completion outlet owns delivery"
        );
        return;
    }

    // Spawn stream relay if we got a subscription. A live relay for this chat
    // already consumes the same broadcast stream (a mid-turn delivery or a
    // duplicate dispatch), so reuse it instead of double-delivering the turn.
    if let Some(rx) = send_result.stream_rx {
        let Some(guard) = outbound.try_acquire(owner_user_id, plugin_id, chat_id) else {
            info!(
                conversation_id = %send_result.conversation_id,
                chat_id = %chat_id,
                delivered_midturn = send_result.delivered_midturn,
                "stream relay already active for this chat; not spawning a duplicate"
            );
            return;
        };
        let relay_config = RelayConfig {
            owner_user_id: owner_user_id.to_owned(),
            platform,
            plugin_id: plugin_id.to_owned(),
            chat_id: chat_id.to_owned(),
            conversation_id: send_result.conversation_id.clone(),
            throttle_ms: throttle_ms_for_platform(platform),
        };
        let relay =
            ChannelStreamRelay::new(relay_config, Arc::clone(sender)).with_attachment_resolver(attachment_resolver);
        tokio::spawn(async move {
            relay.run(rx).await;
            // Released on task completion (including a panic in the relay).
            drop(guard);
        });
    } else {
        warn!(
            conversation_id = %send_result.conversation_id,
            "no agent task for stream subscription"
        );
    }
}

/// Materialize platform attachments into `ChatFileRef::Upload` entries.
///
/// Returns the successfully saved files and, when nothing was saved, the
/// friendly notice for the first failure.
async fn materialize_inbound_files(
    resolver: Option<&dyn InboundAttachmentResolver>,
    owner_user_id: &str,
    platform: PluginType,
    message_id: &str,
    attachments: &[UnifiedAttachment],
) -> (Vec<ChatFileRef>, Option<String>) {
    let mut files = Vec::new();
    if attachments.is_empty() {
        return (files, None);
    }
    let Some(resolver) = resolver else {
        warn!(
            platform = %platform,
            message_id = %message_id,
            "inbound attachment resolver not configured; cannot materialize attachments"
        );
        return (files, Some(InboundAttachmentError::Unsupported.notice()));
    };

    let mut first_error: Option<InboundAttachmentError> = None;
    for attachment in attachments {
        match resolver
            .materialize(owner_user_id, platform, message_id, attachment)
            .await
        {
            Ok(materialized) => {
                info!(
                    platform = %platform,
                    message_id = %message_id,
                    bytes = materialized.size,
                    mime_type = %materialized.mime_type,
                    "inbound attachment materialized"
                );
                files.push(ChatFileRef::Upload {
                    path: materialized.path.to_string_lossy().into_owned(),
                });
            }
            Err(error) => {
                warn!(
                    platform = %platform,
                    message_id = %message_id,
                    error = %error,
                    "failed to materialize inbound attachment"
                );
                first_error = Some(error);
                break;
            }
        }
    }
    let notice = if files.is_empty() {
        first_error.map(|error| error.notice())
    } else {
        None
    };
    (files, notice)
}

/// Send a plain text notice to the chat.
async fn send_text_notice(
    sender: &Arc<dyn ChannelSender>,
    owner_user_id: &str,
    plugin_id: &str,
    chat_id: &str,
    text: String,
) {
    let notice = UnifiedOutgoingMessage {
        uuid: None,
        message_type: OutgoingMessageType::Text,
        text: Some(text),
        parse_mode: None,
        buttons: None,
        keyboard: None,
        image_url: None,
        file_url: None,
        file_name: None,
        media_actions: None,
        reply_to_message_id: None,
        silent: None,
    };
    if let Err(error) = sender.send_message(owner_user_id, plugin_id, chat_id, notice).await {
        warn!(error = %error, "failed to send channel notice");
    }
}

/// Map a `send_to_agent` failure to a Chinese user-facing sentence.
///
/// The raw error is logged by the caller; users never see internal English
/// error text (BUG-189).
fn user_facing_send_error(error: &ChannelError) -> String {
    // P5-1166 (BUG-182): channel shell-policy rejections get one clear notice;
    // the raw reason (backend/mode) stays in logs only.
    let is_shell_policy_rejection = match error {
        ChannelError::MessageSendFailed(detail) | ChannelError::Unsupported(detail) => {
            aionui_common::channel_tool_policy::is_channel_shell_policy_rejection(detail)
        }
        _ => false,
    };
    if is_shell_policy_rejection {
        return "⚠️ 当前渠道不支持该后端：无法禁用命令执行".to_owned();
    }
    match error {
        ChannelError::MessageSendFailed(detail) if detail.contains("Message content must not be empty") => {
            "⚠️ 消息内容为空，未发送，请发送文字或图片".to_owned()
        }
        ChannelError::MessageSendFailed(detail) if is_attachment_failure(detail) => {
            "⚠️ 图片附件无效，未发送，请重新发送".to_owned()
        }
        ChannelError::Unsupported(_) => "⚠️ 当前渠道暂不支持该操作".to_owned(),
        _ => "⚠️ 消息处理失败，请稍后重试".to_owned(),
    }
}

fn is_attachment_failure(detail: &str) -> bool {
    [
        "outside the managed upload directory",
        "attached file does not exist",
        "local file path is not a readable file",
        "project service unavailable",
        "cannot resolve file attachments",
    ]
    .iter()
    .any(|needle| detail.contains(needle))
}

/// Whether this dispatch may start a channel relay.
///
/// `false` exactly when a channel user's message merged into a turn that the
/// turn-completion outlet delivers (Rest or External, BUG-047): a relay would
/// deliver that answer a second time. An inbound turn keeps its relay, and a
/// team-mailbox turn is not outlet-delivered, so both still spawn; an unknown
/// origin keeps today's behaviour.
pub(crate) fn should_spawn_relay(delivered_midturn: bool, active_turn_origin: Option<SendOrigin>) -> bool {
    !(delivered_midturn
        && active_turn_origin.is_some_and(|origin| matches!(origin, SendOrigin::Rest | SendOrigin::External)))
}

/// Forward a tool confirmation callback to the active agent.
fn handle_confirm(call_id: &str, value: &str) {
    // Channel conversations use yoloMode which auto-approves everything,
    // so this path is rarely hit. When needed, we can add a
    // call_id→conversation_id lookup via IWorkerTaskManager.
    info!(call_id = %call_id, value = %value, "forwarding tool confirmation");
}

#[cfg(test)]
mod tests {
    use super::{ChannelError, SendOrigin, should_spawn_relay, user_facing_send_error};

    #[test]
    fn send_errors_map_to_chinese_user_notices() {
        let empty = user_facing_send_error(&ChannelError::MessageSendFailed(
            "Bad request: Message content must not be empty".into(),
        ));
        assert!(empty.contains("消息内容为空"), "{empty}");
        assert!(!empty.contains("Bad request"), "{empty}");
        assert!(!empty.contains("Failed to process"), "{empty}");

        let attachment = user_facing_send_error(&ChannelError::MessageSendFailed(
            "Bad request: attached file does not exist: /tmp/x".into(),
        ));
        assert!(attachment.contains("图片附件无效"), "{attachment}");

        let unsupported = user_facing_send_error(&ChannelError::Unsupported("nope".into()));
        assert!(unsupported.contains("暂不支持"), "{unsupported}");

        let unknown = user_facing_send_error(&ChannelError::ConnectionFailed("network down".into()));
        assert!(unknown.contains("消息处理失败"), "{unknown}");
        assert!(
            !unknown.contains("network down"),
            "raw error must stay in logs: {unknown}"
        );
    }

    #[test]
    fn channel_shell_policy_rejection_maps_to_a_clear_notice() {
        let reason = aionui_common::channel_tool_policy::format_channel_shell_policy_rejection(
            aionui_common::channel_tool_policy::CHANNEL_SHELL_POLICY_REASON_CODEX,
        );
        for error in [
            ChannelError::Unsupported(reason.clone()),
            ChannelError::MessageSendFailed(format!("Forbidden: {reason}")),
        ] {
            let notice = user_facing_send_error(&error);
            assert!(notice.contains("当前渠道不支持该后端"), "{notice}");
            assert!(notice.contains("无法禁用命令执行"), "{notice}");
            assert!(
                !notice.contains("channel shell policy"),
                "raw reason must stay in logs: {notice}"
            );
            assert!(!notice.contains("codex"), "backend detail must stay in logs: {notice}");
        }
    }

    // BUG-040/BUG-047 double-delivery regression: a channel user's mid-turn
    // message merged into a turn the turn-completion outlet delivers must NOT
    // start a relay — that turn's answer is already sent by the outlet, and a
    // relay would send it a second time.
    #[test]
    fn midturn_delivery_into_an_outlet_turn_does_not_spawn_a_relay() {
        for origin in [SendOrigin::External, SendOrigin::Rest] {
            assert!(
                !should_spawn_relay(true, Some(origin)),
                "{origin:?} turn + mid-turn interjection: outlet owns delivery, no relay"
            );
        }
        assert!(
            should_spawn_relay(true, Some(SendOrigin::ChannelInbound)),
            "an inbound turn keeps its relay (the registry refuses a duplicate)"
        );
        assert!(
            should_spawn_relay(true, Some(SendOrigin::TeamMailbox)),
            "a team-mailbox turn is not outlet-delivered, so its relay must still spawn"
        );
        assert!(
            should_spawn_relay(false, Some(SendOrigin::External)),
            "a fresh dispatch always spawns"
        );
        assert!(should_spawn_relay(true, None), "unknown origin: keep today's behaviour");
    }
}
