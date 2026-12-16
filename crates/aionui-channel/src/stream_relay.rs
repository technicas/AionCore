use std::sync::Arc;
use std::time::{Duration, Instant};

use aionui_ai_agent::AgentStreamEvent;
use async_trait::async_trait;
use tokio::sync::broadcast;
use tracing::{debug, error, info, warn};

use crate::error::ChannelError;
use crate::formatter::format_text_for_platform;
use crate::message_service::{ChannelMessageService, StreamAction};
use crate::types::{ChannelCapabilities, OutboundAttachment, OutgoingMessageType, PluginType, UnifiedOutgoingMessage};

/// Configuration for a stream relay session.
#[derive(Debug, Clone)]
pub struct RelayConfig {
    pub owner_user_id: String,
    pub platform: PluginType,
    pub plugin_id: String,
    pub chat_id: String,
    pub throttle_ms: u64,
}

/// Per-platform minimum interval between streaming `edit_message` calls.
///
/// Slack's `chat.update` is rate-limited more aggressively than the other
/// editable platforms, so it uses a larger interval; Telegram/Lark/DingTalk
/// keep the original 500 ms cadence.
pub fn throttle_ms_for_platform(platform: PluginType) -> u64 {
    match platform {
        PluginType::Slack => 1200,
        PluginType::Discord => 1000,
        _ => 500,
    }
}

/// Abstraction for sending/editing messages through a channel plugin.
///
/// Decouples ChannelStreamRelay from ChannelManager for testability.
#[async_trait]
pub trait ChannelSender: Send + Sync {
    async fn send_message(
        &self,
        owner_user_id: &str,
        plugin_id: &str,
        chat_id: &str,
        message: UnifiedOutgoingMessage,
    ) -> Result<String, ChannelError>;

    async fn edit_message(
        &self,
        owner_user_id: &str,
        plugin_id: &str,
        chat_id: &str,
        message_id: &str,
        message: UnifiedOutgoingMessage,
    ) -> Result<(), ChannelError>;

    /// Outbound media capabilities of the target plugin (default text-only).
    fn capabilities(&self, _owner_user_id: &str, _plugin_id: &str) -> ChannelCapabilities {
        ChannelCapabilities::default()
    }

    /// Upload and send one attachment (default unsupported).
    async fn send_file(
        &self,
        _owner_user_id: &str,
        _plugin_id: &str,
        _chat_id: &str,
        _file: &OutboundAttachment,
        _uuid: Option<&str>,
    ) -> Result<String, ChannelError> {
        Err(ChannelError::Unsupported("file send not supported".into()))
    }
}

/// Relays agent stream events to an IM platform.
///
/// Responsibilities:
/// - Send "Thinking..." placeholder on start
/// - Accumulate text, throttled editMessage every N ms
/// - Send final message with action buttons on Finish
/// - Send error message on Error
pub struct ChannelStreamRelay {
    config: RelayConfig,
    sender: Arc<dyn ChannelSender>,
    /// REQ-028: render a channel-side `SegmentBreak` as a new IM message. Off
    /// by default (`AIONUI_CHANNEL_SEGMENTED_DELIVERY`); when off the relay
    /// ignores the action and edits one message for the whole turn.
    segmented_delivery: bool,
}

impl ChannelStreamRelay {
    pub fn new(config: RelayConfig, sender: Arc<dyn ChannelSender>) -> Self {
        Self {
            config,
            sender,
            segmented_delivery: aionui_common::feature_flags::channel_segmented_delivery_enabled(),
        }
    }

    /// Override the REQ-028 segmented-delivery switch (tests; production reads
    /// the environment in [`ChannelStreamRelay::new`]).
    pub fn with_segmented_delivery(mut self, enabled: bool) -> Self {
        self.segmented_delivery = enabled;
        self
    }

    /// Run the relay loop until the agent stream ends.
    pub async fn run(self, rx: broadcast::Receiver<AgentStreamEvent>) {
        if is_weixin_platform(self.config.platform) {
            self.run_weixin(rx).await;
        } else {
            self.run_editable(rx).await;
        }
    }

    /// WeChat-specific relay: no edit support, accumulate text then send once.
    async fn run_weixin(self, mut rx: broadcast::Receiver<AgentStreamEvent>) {
        let mut text_buffer = String::new();
        let mut has_content = false;
        let mut segments_used = 1usize;

        loop {
            match rx.recv().await {
                Ok(event) => match ChannelMessageService::process_stream_event(&event) {
                    Some(StreamAction::AppendText(chunk)) => {
                        text_buffer.push_str(&chunk);
                        has_content = true;
                    }
                    Some(StreamAction::Thinking(_)) => {}
                    Some(StreamAction::ToolCall { .. }) if has_content && !text_buffer.trim().is_empty() => {
                        let formatted = format_text_for_platform(&text_buffer, self.config.platform);
                        let flush_msg = ChannelMessageService::build_streaming_message(&formatted);
                        let _ = self
                            .sender
                            .send_message(
                                &self.config.owner_user_id,
                                &self.config.plugin_id,
                                &self.config.chat_id,
                                flush_msg,
                            )
                            .await;
                        text_buffer.clear();
                        has_content = false;
                    }
                    Some(StreamAction::ToolCall { .. }) => {}
                    Some(StreamAction::SegmentBreak) => {
                        if !self.segmented_delivery {
                            continue;
                        }
                        if segments_used >= aionui_common::feature_flags::CHANNEL_MAX_DELIVERY_SEGMENTS {
                            debug!(
                                plugin_id = %self.config.plugin_id,
                                chat_id = %self.config.chat_id,
                                "segment break ignored: segment cap reached (weixin)"
                            );
                            continue;
                        }
                        if has_content && !text_buffer.trim().is_empty() {
                            let formatted = format_text_for_platform(&text_buffer, self.config.platform);
                            let flush_msg = ChannelMessageService::build_streaming_message(&formatted);
                            if let Err(error) = self
                                .sender
                                .send_message(
                                    &self.config.owner_user_id,
                                    &self.config.plugin_id,
                                    &self.config.chat_id,
                                    flush_msg,
                                )
                                .await
                            {
                                warn!(error = %error, "failed to send a segment; continuing with the next one");
                            }
                        }
                        segments_used += 1;
                        text_buffer.clear();
                        has_content = false;
                    }
                    Some(StreamAction::Finish) => {
                        if has_content && !text_buffer.trim().is_empty() {
                            let formatted = format_text_for_platform(&text_buffer, self.config.platform);
                            let final_msg = ChannelMessageService::build_final_message(&formatted);
                            let _ = self
                                .sender
                                .send_message(
                                    &self.config.owner_user_id,
                                    &self.config.plugin_id,
                                    &self.config.chat_id,
                                    final_msg,
                                )
                                .await;
                        }
                        info!(
                            plugin_id = %self.config.plugin_id,
                            chat_id = %self.config.chat_id,
                            text_len = text_buffer.len(),
                            "channel stream relay finished (weixin)"
                        );
                        break;
                    }
                    Some(StreamAction::Error(msg)) => {
                        let error_msg = UnifiedOutgoingMessage {
                            uuid: None,
                            message_type: OutgoingMessageType::Text,
                            text: Some(format!("\u{274c} {msg}")),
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
                        let _ = self
                            .sender
                            .send_message(
                                &self.config.owner_user_id,
                                &self.config.plugin_id,
                                &self.config.chat_id,
                                error_msg,
                            )
                            .await;
                        break;
                    }
                    None => {}
                },
                Err(broadcast::error::RecvError::Closed) => {
                    if has_content && !text_buffer.trim().is_empty() {
                        let formatted = format_text_for_platform(&text_buffer, self.config.platform);
                        let final_msg = ChannelMessageService::build_final_message(&formatted);
                        let _ = self
                            .sender
                            .send_message(
                                &self.config.owner_user_id,
                                &self.config.plugin_id,
                                &self.config.chat_id,
                                final_msg,
                            )
                            .await;
                    }
                    break;
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    warn!(lagged = n, "channel stream relay lagged (weixin)");
                }
            }
        }

        debug!(
            plugin_id = %self.config.plugin_id,
            chat_id = %self.config.chat_id,
            "channel stream relay exited (weixin)"
        );
    }

    /// Standard relay for platforms that support edit (Telegram, Lark, DingTalk).
    async fn run_editable(self, mut rx: broadcast::Receiver<AgentStreamEvent>) {
        let throttle = Duration::from_millis(self.config.throttle_ms);

        let thinking_msg = ChannelMessageService::build_thinking_message();
        let mut thinking_msg_id: Option<String> = match self
            .sender
            .send_message(
                &self.config.owner_user_id,
                &self.config.plugin_id,
                &self.config.chat_id,
                thinking_msg,
            )
            .await
        {
            Ok(id) => Some(id),
            Err(e) => {
                error!(error = %e, "failed to send thinking message");
                return;
            }
        };

        let mut text_buffer = String::new();
        let mut last_edit = Instant::now() - throttle;
        let mut has_content = false;
        let mut segments_used = 1usize;

        loop {
            match rx.recv().await {
                Ok(event) => match ChannelMessageService::process_stream_event(&event) {
                    Some(StreamAction::AppendText(chunk)) => {
                        text_buffer.push_str(&chunk);
                        has_content = true;
                        if last_edit.elapsed() >= throttle {
                            let formatted = format_text_for_platform(&text_buffer, self.config.platform);
                            let msg = ChannelMessageService::build_streaming_message(&formatted);
                            match thinking_msg_id.as_deref() {
                                Some(msg_id) => {
                                    let _ = self
                                        .sender
                                        .edit_message(
                                            &self.config.owner_user_id,
                                            &self.config.plugin_id,
                                            &self.config.chat_id,
                                            msg_id,
                                            msg,
                                        )
                                        .await;
                                }
                                // REQ-028: a new segment opens on its first
                                // text chunk — no "thinking" placeholder card
                                // for the segment, just the body.
                                None => match self
                                    .sender
                                    .send_message(
                                        &self.config.owner_user_id,
                                        &self.config.plugin_id,
                                        &self.config.chat_id,
                                        msg,
                                    )
                                    .await
                                {
                                    Ok(msg_id) => thinking_msg_id = Some(msg_id),
                                    Err(error) => warn!(
                                        error = %error,
                                        "failed to open a segment message; retrying on the next text chunk"
                                    ),
                                },
                            }
                            last_edit = Instant::now();
                        }
                    }
                    Some(StreamAction::Thinking(_)) => {}
                    Some(StreamAction::ToolCall { name, .. }) => {
                        // New segments deliberately have no placeholder card, so
                        // a tool status before the segment's first text is
                        // dropped rather than opening a card for it.
                        if let Some(msg_id) = thinking_msg_id.as_deref() {
                            let msg = ChannelMessageService::build_streaming_message(&format!("\u{23f3} {name}..."));
                            let _ = self
                                .sender
                                .edit_message(
                                    &self.config.owner_user_id,
                                    &self.config.plugin_id,
                                    &self.config.chat_id,
                                    msg_id,
                                    msg,
                                )
                                .await;
                        }
                    }
                    Some(StreamAction::SegmentBreak) => {
                        if !self.segmented_delivery {
                            continue;
                        }
                        if segments_used >= aionui_common::feature_flags::CHANNEL_MAX_DELIVERY_SEGMENTS {
                            debug!(
                                plugin_id = %self.config.plugin_id,
                                chat_id = %self.config.chat_id,
                                "segment break ignored: segment cap reached"
                            );
                            continue;
                        }
                        // Close the current card with its content (no action
                        // buttons mid-turn; the buttons belong to the turn's
                        // final segment). A card without text is left as-is.
                        if has_content {
                            let formatted = format_text_for_platform(&text_buffer, self.config.platform);
                            let msg = ChannelMessageService::build_streaming_message(&formatted);
                            match thinking_msg_id.as_deref() {
                                Some(msg_id) => {
                                    if let Err(error) = self
                                        .sender
                                        .edit_message(
                                            &self.config.owner_user_id,
                                            &self.config.plugin_id,
                                            &self.config.chat_id,
                                            msg_id,
                                            msg,
                                        )
                                        .await
                                    {
                                        warn!(error = %error, "failed to close a segment; continuing with the next one");
                                    }
                                }
                                None => {
                                    if let Err(error) = self
                                        .sender
                                        .send_message(
                                            &self.config.owner_user_id,
                                            &self.config.plugin_id,
                                            &self.config.chat_id,
                                            msg,
                                        )
                                        .await
                                    {
                                        warn!(error = %error, "failed to close a segment; continuing with the next one");
                                    }
                                }
                            }
                        }
                        segments_used += 1;
                        text_buffer.clear();
                        has_content = false;
                        thinking_msg_id = None;
                        last_edit = Instant::now() - throttle;
                    }
                    Some(StreamAction::Finish) => {
                        self.send_final_edit(&text_buffer, has_content, thinking_msg_id.as_deref())
                            .await;
                        info!(
                            plugin_id = %self.config.plugin_id,
                            chat_id = %self.config.chat_id,
                            text_len = text_buffer.len(),
                            "channel stream relay finished"
                        );
                        break;
                    }
                    Some(StreamAction::Error(msg)) => {
                        let error_msg = UnifiedOutgoingMessage {
                            uuid: None,
                            message_type: OutgoingMessageType::Text,
                            text: Some(format!("\u{274c} {msg}")),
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
                        let result = match thinking_msg_id.as_deref() {
                            Some(msg_id) => {
                                self.sender
                                    .edit_message(
                                        &self.config.owner_user_id,
                                        &self.config.plugin_id,
                                        &self.config.chat_id,
                                        msg_id,
                                        error_msg,
                                    )
                                    .await
                            }
                            None => self
                                .sender
                                .send_message(
                                    &self.config.owner_user_id,
                                    &self.config.plugin_id,
                                    &self.config.chat_id,
                                    error_msg,
                                )
                                .await
                                .map(|_| ()),
                        };
                        if let Err(error) = result {
                            warn!(error = %error, "failed to deliver the stream error to the channel");
                        }
                        break;
                    }
                    None => {}
                },
                Err(broadcast::error::RecvError::Closed) => {
                    warn!("channel stream relay: broadcast closed without terminal event");
                    self.send_final_edit(&text_buffer, has_content, thinking_msg_id.as_deref())
                        .await;
                    break;
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    warn!(lagged = n, "channel stream relay lagged");
                }
            }
        }

        debug!(
            plugin_id = %self.config.plugin_id,
            chat_id = %self.config.chat_id,
            "channel stream relay exited"
        );
    }

    async fn send_final_edit(&self, text_buffer: &str, has_content: bool, msg_id: Option<&str>) {
        if !has_content {
            return;
        }
        let formatted = format_text_for_platform(text_buffer, self.config.platform);
        let final_msg = ChannelMessageService::build_final_message(&formatted);
        let result = match msg_id {
            Some(msg_id) => {
                self.sender
                    .edit_message(
                        &self.config.owner_user_id,
                        &self.config.plugin_id,
                        &self.config.chat_id,
                        msg_id,
                        final_msg,
                    )
                    .await
            }
            // No card was opened for this segment (its first send failed):
            // still deliver the text instead of losing it.
            None => self
                .sender
                .send_message(
                    &self.config.owner_user_id,
                    &self.config.plugin_id,
                    &self.config.chat_id,
                    final_msg,
                )
                .await
                .map(|_| ()),
        };
        if let Err(error) = result {
            warn!(error = %error, "failed to deliver the final channel message");
        }
    }
}

/// WeChat / WeCom channels cannot edit messages in place — each reply must be
/// a new send. The relay uses this predicate to flush pending assistant text
/// before rendering silent/non-text events (tool calls etc.) to avoid either
/// overwriting it with a tool-status indicator or deferring it until Finish.
fn is_weixin_platform(platform: PluginType) -> bool {
    matches!(platform, PluginType::Weixin)
}

// ── Test helpers (pub so integration tests can use them) ─────────

/// Records send/edit calls for test assertions.
pub struct MessageRecorder {
    sends: std::sync::Mutex<Vec<UnifiedOutgoingMessage>>,
    edits: std::sync::Mutex<Vec<UnifiedOutgoingMessage>>,
}

impl MessageRecorder {
    pub fn new() -> Self {
        Self {
            sends: std::sync::Mutex::new(Vec::new()),
            edits: std::sync::Mutex::new(Vec::new()),
        }
    }

    pub fn take_sends(&self) -> Vec<UnifiedOutgoingMessage> {
        std::mem::take(&mut self.sends.lock().unwrap())
    }

    pub fn take_edits(&self) -> Vec<UnifiedOutgoingMessage> {
        std::mem::take(&mut self.edits.lock().unwrap())
    }
}

impl Default for MessageRecorder {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl ChannelSender for MessageRecorder {
    async fn send_message(
        &self,
        _owner_user_id: &str,
        _plugin_id: &str,
        _chat_id: &str,
        message: UnifiedOutgoingMessage,
    ) -> Result<String, ChannelError> {
        self.sends.lock().unwrap().push(message);
        Ok("msg-1".into())
    }

    async fn edit_message(
        &self,
        _owner_user_id: &str,
        _plugin_id: &str,
        _chat_id: &str,
        _message_id: &str,
        message: UnifiedOutgoingMessage,
    ) -> Result<(), ChannelError> {
        self.edits.lock().unwrap().push(message);
        Ok(())
    }
}
