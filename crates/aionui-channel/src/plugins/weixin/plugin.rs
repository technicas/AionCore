use std::sync::Arc;
use std::time::Duration;

use dashmap::DashMap;
use reqwest::Client;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::constants::{WEIXIN_MAX_BACKOFF, WEIXIN_MAX_FILE_SIZE, WEIXIN_POLL_TIMEOUT};
use crate::error::ChannelError;
use crate::inbound::InboundAttachmentResolver;
use crate::plugin::{ChannelPlugin, PluginCallbacks};
use crate::types::{
    BotInfo, ChannelCapabilities, MediaKind, MessageContentType, OutboundAttachment, PluginConfig, PluginStatus,
    PluginType, UnifiedAttachment, UnifiedIncomingMessage, UnifiedMessageContent, UnifiedOutgoingMessage, UnifiedUser,
};

use super::api::{OutgoingMedia, WeixinApi};
use super::crypto;
use super::inbound::WeixinInboundResolver;
use super::types::{
    GetUploadUrlRequest, ITEM_TYPE_FILE, ITEM_TYPE_IMAGE, ITEM_TYPE_TEXT, ITEM_TYPE_VOICE, MediaItemData,
    UPLOAD_MEDIA_TYPE_FILE, UPLOAD_MEDIA_TYPE_IMAGE, WeixinRawItem, WeixinRawMessage,
};

/// Default base URL for the iLink Bot API.
const DEFAULT_BASE_URL: &str = "https://ilinkai.weixin.qq.com";

/// WeChat (iLink Bot) platform plugin.
///
/// Connects via long-polling (buffer-based `getupdates`), handles text/voice
/// messages. Does not support editing messages (WeChat limitation);
/// `edit_message` sends a new reply instead.
pub struct WeixinPlugin {
    status: PluginStatus,
    bot_info: Option<BotInfo>,
    last_error: Option<String>,
    api: Option<Arc<WeixinApi>>,
    poll_handle: Option<JoinHandle<()>>,
    shutdown_tx: Option<watch::Sender<bool>>,
    context_tokens: Arc<DashMap<String, String>>,
}

impl Default for WeixinPlugin {
    fn default() -> Self {
        Self {
            status: PluginStatus::Created,
            bot_info: None,
            last_error: None,
            api: None,
            poll_handle: None,
            shutdown_tx: None,
            context_tokens: Arc::new(DashMap::new()),
        }
    }
}

impl WeixinPlugin {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait::async_trait]
impl ChannelPlugin for WeixinPlugin {
    async fn initialize(&mut self, config: PluginConfig, callbacks: PluginCallbacks) -> Result<(), ChannelError> {
        self.status = PluginStatus::Initializing;

        let bot_token = config
            .credentials
            .bot_token
            .as_deref()
            .filter(|t| !t.is_empty())
            .ok_or_else(|| {
                self.status = PluginStatus::Error;
                self.last_error = Some("Missing WeChat bot_token".into());
                ChannelError::InvalidConfig("Missing WeChat bot_token".into())
            })?;

        let account_id = config
            .credentials
            .account_id
            .as_deref()
            .filter(|a| !a.is_empty())
            .ok_or_else(|| {
                self.status = PluginStatus::Error;
                self.last_error = Some("Missing WeChat account_id".into());
                ChannelError::InvalidConfig("Missing WeChat account_id".into())
            })?;

        let base_url = config
            .credentials
            .extra
            .get("baseUrl")
            .and_then(|v| v.as_str())
            .unwrap_or(DEFAULT_BASE_URL);

        let http_client = Client::builder()
            .timeout(Duration::from_secs(WEIXIN_POLL_TIMEOUT.as_secs() + 10))
            .build()
            .map_err(|e| {
                self.status = PluginStatus::Error;
                self.last_error = Some(format!("HTTP client init failed: {e}"));
                ChannelError::ConnectionFailed(format!("HTTP client init failed: {e}"))
            })?;

        let api = Arc::new(WeixinApi::new(http_client, base_url, bot_token));

        self.bot_info = Some(BotInfo {
            id: account_id.to_string(),
            username: None,
            display_name: format!("WeChat Bot ({account_id})"),
        });

        info!(account_id, "WeChat bot initialized");

        self.api = Some(api);

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        self.shutdown_tx = Some(shutdown_tx);

        let api_clone = Arc::clone(self.api.as_ref().expect("api just set"));
        let context_tokens = Arc::clone(&self.context_tokens);
        self.poll_handle = Some(tokio::spawn(poll_loop(
            api_clone,
            callbacks.message_tx,
            shutdown_rx,
            context_tokens,
        )));

        self.status = PluginStatus::Ready;
        Ok(())
    }

    async fn start(&mut self) -> Result<(), ChannelError> {
        self.status = PluginStatus::Starting;
        self.status = PluginStatus::Running;
        info!("WeChat plugin started");
        Ok(())
    }

    async fn stop(&mut self) -> Result<(), ChannelError> {
        self.status = PluginStatus::Stopping;

        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(true);
        }

        if let Some(handle) = self.poll_handle.take() {
            let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
        }

        self.api = None;
        self.context_tokens.clear();
        self.status = PluginStatus::Stopped;
        info!("WeChat plugin stopped");
        Ok(())
    }

    async fn send_message(&self, chat_id: &str, message: UnifiedOutgoingMessage) -> Result<String, ChannelError> {
        let api = self
            .api
            .as_ref()
            .ok_or_else(|| ChannelError::PlatformApi("Plugin not initialized".into()))?;

        let text = message.text.as_deref().unwrap_or("").to_string();
        let context_token = self.context_tokens.get(chat_id).map(|v| v.clone());

        api.send_message(chat_id, &text, context_token.as_deref()).await?;
        Ok(String::new())
    }

    /// WeChat does not support editing messages.
    async fn edit_message(
        &self,
        chat_id: &str,
        _message_id: &str,
        message: UnifiedOutgoingMessage,
    ) -> Result<(), ChannelError> {
        let _ = self.send_message(chat_id, message).await?;
        Ok(())
    }

    fn active_user_count(&self) -> usize {
        0
    }

    fn bot_info(&self) -> Option<&BotInfo> {
        self.bot_info.as_ref()
    }

    fn plugin_type(&self) -> PluginType {
        PluginType::Weixin
    }

    fn status(&self) -> PluginStatus {
        self.status
    }

    fn last_error(&self) -> Option<&str> {
        self.last_error.as_deref()
    }

    fn capabilities(&self) -> ChannelCapabilities {
        ChannelCapabilities {
            file_send: true,
            image_send: true,
        }
    }

    /// BUG-087 inbound: download incoming image/file media from the iLink CDN
    /// into the managed temp upload root before dispatch.
    fn inbound_attachment_resolver(&self) -> Option<Arc<dyn InboundAttachmentResolver>> {
        let api = self.api.as_ref()?;
        Some(Arc::new(WeixinInboundResolver::new(Arc::clone(api))))
    }

    /// Upload one attachment (AES-128-ECB ciphertext) to the iLink CDN and send
    /// a media item referencing it (BUG-087, legacy WeixinMonitor protocol).
    async fn send_file(
        &self,
        chat_id: &str,
        file: &OutboundAttachment,
        uuid: Option<&str>,
    ) -> Result<String, ChannelError> {
        validate_attachment_size(file.bytes.len())?;
        let api = self
            .api
            .as_ref()
            .ok_or_else(|| ChannelError::PlatformApi("Plugin not initialized".into()))?;
        let context_token = self.context_tokens.get(chat_id).map(|v| v.clone());

        let aes_key = crypto::random_aes_key()?;
        let aes_key_hex = hex::encode(aes_key);
        let file_key = crypto::random_file_key_hex()?;
        let upload_request =
            build_get_upload_url_request(chat_id, file.media_kind, &file_key, &aes_key_hex, &file.bytes);
        let upload = api.get_upload_url(&upload_request).await?;
        let ciphertext = crypto::encrypt_aes_ecb_pkcs7(&file.bytes, &aes_key)?;
        let encrypted_query_param = api.upload_encrypted_media(&upload, &file_key, &ciphertext).await?;
        let message_aes_key = crypto::message_aes_key(&aes_key_hex);

        let media = match file.media_kind {
            MediaKind::Image => OutgoingMedia::Image {
                encrypt_query_param: &encrypted_query_param,
                aes_key: &message_aes_key,
                mid_size: ciphertext.len() as u64,
            },
            MediaKind::File => OutgoingMedia::File {
                encrypt_query_param: &encrypted_query_param,
                aes_key: &message_aes_key,
                file_name: &file.file_name,
                raw_size: file.bytes.len() as u64,
            },
        };
        api.send_media_message(chat_id, media, context_token.as_deref(), uuid)
            .await?;

        info!(
            chat_id,
            media_kind = ?file.media_kind,
            bytes = file.bytes.len(),
            ciphertext_bytes = ciphertext.len(),
            "WeChat attachment sent"
        );
        Ok(String::new())
    }
}

/// Reject empty / oversized attachments before any upload work starts.
/// The app-layer attachment policy applies tighter per-kind limits
/// (10 MB image / 20 MB file); this mirrors the plugin-level WeChat ceiling.
fn validate_attachment_size(byte_len: usize) -> Result<(), ChannelError> {
    if byte_len == 0 {
        return Err(ChannelError::MessageSendFailed("attachment is empty".into()));
    }
    if byte_len as u64 > WEIXIN_MAX_FILE_SIZE {
        return Err(ChannelError::MessageSendFailed(format!(
            "attachment exceeds WeChat {} MB upload limit",
            WEIXIN_MAX_FILE_SIZE / (1024 * 1024)
        )));
    }
    Ok(())
}

/// Build the `getuploadurl` request body for one attachment.
fn build_get_upload_url_request(
    to_user_id: &str,
    media_kind: MediaKind,
    file_key: &str,
    aes_key_hex: &str,
    file_bytes: &[u8],
) -> GetUploadUrlRequest {
    let media_type = match media_kind {
        MediaKind::Image => UPLOAD_MEDIA_TYPE_IMAGE,
        MediaKind::File => UPLOAD_MEDIA_TYPE_FILE,
    };
    GetUploadUrlRequest {
        filekey: file_key.to_owned(),
        media_type,
        to_user_id: to_user_id.to_owned(),
        rawsize: file_bytes.len() as u64,
        rawfilemd5: crypto::raw_file_md5_hex(file_bytes),
        filesize: crypto::aes_ecb_padded_len(file_bytes.len()) as u64,
        no_need_thumb: true,
        aeskey: aes_key_hex.to_owned(),
        base_info: serde_json::json!({}),
    }
}

// ---------------------------------------------------------------------------
// Long-polling loop (buffer-based protocol)
// ---------------------------------------------------------------------------

async fn poll_loop(
    api: Arc<WeixinApi>,
    message_tx: tokio::sync::mpsc::Sender<UnifiedIncomingMessage>,
    mut shutdown_rx: watch::Receiver<bool>,
    context_tokens: Arc<DashMap<String, String>>,
) {
    let mut buf = String::new();
    let mut consecutive_failures: u32 = 0;

    loop {
        if *shutdown_rx.borrow() {
            debug!("WeChat poll loop received shutdown signal");
            break;
        }

        // Reduce each round to success or a failure reason. On success we also
        // advance the buffer and dispatch messages; on API error / transport
        // error we only record the reason.
        let outcome: Result<(), String> = match api.get_updates(&buf).await {
            Ok(resp) => {
                let is_api_error = resp.ret.unwrap_or(0) != 0 || resp.errcode.unwrap_or(0) != 0;
                if is_api_error {
                    Err(format!(
                        "getupdates API error ret={:?} errcode={:?}",
                        resp.ret, resp.errcode
                    ))
                } else {
                    if let Some(new_buf) = resp.get_updates_buf {
                        buf = new_buf;
                    }
                    for msg in resp.msgs.unwrap_or_default() {
                        handle_message(&msg, &message_tx, &context_tokens).await;
                    }
                    Ok(())
                }
            }
            Err(e) => Err(e.to_string()),
        };

        match outcome {
            Ok(()) => {
                if poll_log_action(consecutive_failures, true) == PollLogAction::Recovered {
                    info!(consecutive_failures, "WeChat poll recovered");
                }
                consecutive_failures = 0;
            }
            Err(reason) => {
                let action = poll_log_action(consecutive_failures, false);
                consecutive_failures += 1;
                let delay = backoff_delay(consecutive_failures);
                match action {
                    PollLogAction::StartedFailing => {
                        warn!(error = %reason, "WeChat poll started failing");
                    }
                    PollLogAction::StillFailing => {
                        debug!(
                            error = %reason,
                            consecutive_failures,
                            next_backoff_secs = delay.as_secs(),
                            "WeChat poll still failing"
                        );
                    }
                    // Silent / Recovered are not reachable on the failure branch.
                    _ => {}
                }
                tokio::select! {
                    _ = tokio::time::sleep(delay) => {}
                    _ = shutdown_rx.changed() => {
                        debug!("WeChat poll loop shutdown during backoff");
                        break;
                    }
                }
            }
        }
    }

    debug!("WeChat poll loop exited");
}

/// Exponential backoff delay for WeChat poll failures: `2^n` seconds,
/// capped at `WEIXIN_MAX_BACKOFF` (10 minutes). `saturating_pow` guards
/// against overflow on long failure streaks.
fn backoff_delay(consecutive_failures: u32) -> Duration {
    let secs = 2u64
        .saturating_pow(consecutive_failures)
        .min(WEIXIN_MAX_BACKOFF.as_secs());
    Duration::from_secs(secs)
}

/// What to log for a single WeChat poll outcome, decided from the failure
/// streak *before* this outcome is applied. Keeps the log-level policy in
/// one pure, testable place; the loop performs the actual logging.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PollLogAction {
    /// Success while healthy — log nothing.
    Silent,
    /// First failure after a healthy streak (0 -> 1) — log once at warn.
    StartedFailing,
    /// Repeated failure while already failing — log at debug only.
    StillFailing,
    /// First success after one or more failures — log once at info.
    Recovered,
}

fn poll_log_action(prev_failures: u32, succeeded: bool) -> PollLogAction {
    match (succeeded, prev_failures) {
        (true, 0) => PollLogAction::Silent,
        (true, _) => PollLogAction::Recovered,
        (false, 0) => PollLogAction::StartedFailing,
        (false, _) => PollLogAction::StillFailing,
    }
}

// ---------------------------------------------------------------------------
// Message handling
// ---------------------------------------------------------------------------

async fn handle_message(
    msg: &WeixinRawMessage,
    message_tx: &tokio::sync::mpsc::Sender<UnifiedIncomingMessage>,
    context_tokens: &DashMap<String, String>,
) {
    let from_user_id = match &msg.from_user_id {
        Some(id) if !id.is_empty() => id.clone(),
        _ => return,
    };

    // Store context_token for reply use
    if let Some(ctx) = &msg.context_token
        && !ctx.is_empty()
    {
        context_tokens.insert(from_user_id.clone(), ctx.clone());
    }

    let items = msg.item_list.as_deref().unwrap_or_default();
    let (content_type, text, attachments) = extract_content(items);

    if text.is_empty() && attachments.is_none() {
        return;
    }

    let display_name = if from_user_id.len() > 6 {
        from_user_id[from_user_id.len() - 6..].to_string()
    } else {
        from_user_id.clone()
    };

    let unified = UnifiedIncomingMessage {
        owner_user_id: None,
        id: msg.msg_id.clone().unwrap_or_default(),
        platform: PluginType::Weixin,
        chat_id: from_user_id.clone(),
        user: UnifiedUser {
            id: from_user_id,
            username: None,
            display_name,
            avatar_url: None,
        },
        content: UnifiedMessageContent {
            content_type,
            text,
            attachments,
        },
        timestamp: chrono_now(),
        reply_to_message_id: None,
        action: None,
        raw: None,
    };

    let _ = message_tx.send(unified).await;
}

/// Extract content from item_list.
///
/// Returns `(content_type, combined_text, attachments)`. Image (2) and file
/// (4) items become [`UnifiedAttachment`]s carrying the CDN
/// `encrypt_query_param` (`file_id`) and the normalized hex AES key
/// (`encryption_key`) needed by the inbound resolver; items without an
/// `encrypt_query_param` are skipped. Text/voice-transcript extraction is
/// unchanged.
fn extract_content(items: &[WeixinRawItem]) -> (MessageContentType, String, Option<Vec<UnifiedAttachment>>) {
    let mut text_parts: Vec<&str> = Vec::new();
    let mut attachments: Vec<UnifiedAttachment> = Vec::new();
    let mut has_image = false;
    let mut has_file = false;

    for item in items {
        match item.item_type {
            Some(ITEM_TYPE_TEXT) => {
                if let Some(ref ti) = item.text_item
                    && let Some(ref t) = ti.text
                {
                    let trimmed = t.trim();
                    if !trimmed.is_empty() {
                        text_parts.push(trimmed);
                    }
                }
            }
            Some(ITEM_TYPE_VOICE) => {
                if let Some(ref vi) = item.voice_item
                    && let Some(ref t) = vi.text
                {
                    let trimmed = t.trim();
                    if !trimmed.is_empty() {
                        text_parts.push(trimmed);
                    }
                }
            }
            Some(ITEM_TYPE_IMAGE) => {
                if let Some(attachment) = media_attachment(item.image_item.as_ref(), Some("image/jpeg")) {
                    has_image = true;
                    attachments.push(attachment);
                }
            }
            Some(ITEM_TYPE_FILE) => {
                if let Some(attachment) = media_attachment(item.file_item.as_ref(), None) {
                    has_file = true;
                    attachments.push(attachment);
                }
            }
            _ => {}
        }
    }

    let text = text_parts.join("\n\n");

    let content_type = if !text.is_empty() {
        if text.starts_with('/') {
            MessageContentType::Command
        } else {
            MessageContentType::Text
        }
    } else if has_image {
        MessageContentType::Photo
    } else if has_file {
        MessageContentType::Document
    } else {
        MessageContentType::Text
    };

    let attachments = (!attachments.is_empty()).then_some(attachments);
    (content_type, text, attachments)
}

/// Build one attachment from an image/file media item. `mime_type` is only a
/// placeholder hint; the resolver sniffs the decrypted bytes.
fn media_attachment(data: Option<&MediaItemData>, mime_type: Option<&str>) -> Option<UnifiedAttachment> {
    let data = data?;
    let encrypt_query_param = data
        .media
        .as_ref()
        .and_then(|media| media.encrypt_query_param.as_deref())
        .map(str::trim)
        .filter(|param| !param.is_empty())?;
    let encryption_key = crypto::decode_media_aes_key(
        data.aeskey.as_deref(),
        data.media.as_ref().and_then(|media| media.aes_key.as_deref()),
    )
    .map(hex::encode);
    Some(UnifiedAttachment {
        file_id: Some(encrypt_query_param.to_owned()),
        file_name: data
            .file_name
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(str::to_owned),
        mime_type: mime_type.map(str::to_owned),
        file_size: None,
        url: None,
        encryption_key,
    })
}

fn chrono_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ChannelCapabilities, MediaKind, OutboundAttachment, PluginCredentials};
    use std::collections::HashMap;

    use aes::cipher::{BlockDecryptMut, KeyInit};
    use reqwest::Client;

    use super::super::test_support::{MockWeixinState, spawn_mock_weixin};

    // -- backoff_delay ---------------------------------------------------------

    #[test]
    fn backoff_delay_exponential_curve() {
        assert_eq!(backoff_delay(1), Duration::from_secs(2));
        assert_eq!(backoff_delay(2), Duration::from_secs(4));
        assert_eq!(backoff_delay(3), Duration::from_secs(8));
        assert_eq!(backoff_delay(4), Duration::from_secs(16));
        assert_eq!(backoff_delay(5), Duration::from_secs(32));
        assert_eq!(backoff_delay(9), Duration::from_secs(512));
    }

    #[test]
    fn backoff_delay_caps_at_ten_minutes() {
        assert_eq!(backoff_delay(10), Duration::from_secs(600));
        assert_eq!(backoff_delay(20), Duration::from_secs(600));
        // Must not overflow on large counts.
        assert_eq!(backoff_delay(u32::MAX), Duration::from_secs(600));
    }

    // -- poll_log_action -------------------------------------------------------

    #[test]
    fn log_action_silent_when_healthy_success() {
        assert_eq!(poll_log_action(0, true), PollLogAction::Silent);
    }

    #[test]
    fn log_action_started_failing_on_first_failure() {
        assert_eq!(poll_log_action(0, false), PollLogAction::StartedFailing);
    }

    #[test]
    fn log_action_still_failing_on_repeat_failure() {
        assert_eq!(poll_log_action(1, false), PollLogAction::StillFailing);
        assert_eq!(poll_log_action(9, false), PollLogAction::StillFailing);
    }

    #[test]
    fn log_action_recovered_after_failures() {
        assert_eq!(poll_log_action(1, true), PollLogAction::Recovered);
        assert_eq!(poll_log_action(5, true), PollLogAction::Recovered);
    }

    // -- extract_content -------------------------------------------------------

    #[test]
    fn extract_text_only() {
        let items = vec![make_text_item("Hello world")];
        let (ct, text, attachments) = extract_content(&items);
        assert_eq!(ct, MessageContentType::Text);
        assert_eq!(text, "Hello world");
        assert!(attachments.is_none());
    }

    #[test]
    fn extract_command() {
        let items = vec![make_text_item("/start")];
        let (ct, text, _) = extract_content(&items);
        assert_eq!(ct, MessageContentType::Command);
        assert_eq!(text, "/start");
    }

    #[test]
    fn extract_voice_text() {
        let items = vec![WeixinRawItem {
            item_type: Some(ITEM_TYPE_VOICE),
            voice_item: Some(super::super::types::VoiceItem {
                text: Some("transcribed text".into()),
            }),
            ..Default::default()
        }];
        let (ct, text, _) = extract_content(&items);
        assert_eq!(ct, MessageContentType::Text);
        assert_eq!(text, "transcribed text");
    }

    #[test]
    fn extract_mixed_text_and_voice() {
        let items = vec![
            make_text_item("Hello"),
            WeixinRawItem {
                item_type: Some(ITEM_TYPE_VOICE),
                voice_item: Some(super::super::types::VoiceItem {
                    text: Some("voice part".into()),
                }),
                ..Default::default()
            },
        ];
        let (_, text, _) = extract_content(&items);
        assert_eq!(text, "Hello\n\nvoice part");
    }

    #[test]
    fn extract_media_items_detected() {
        let items = vec![WeixinRawItem {
            item_type: Some(2),
            image_item: Some(super::super::types::MediaItemData {
                media: Some(super::super::types::MediaEncryptInfo {
                    encrypt_query_param: Some("enc".into()),
                    aes_key: Some("key".into()),
                }),
                ..Default::default()
            }),
            ..Default::default()
        }];
        let (_, text, attachments) = extract_content(&items);
        assert!(text.is_empty());
        let attachments = attachments.expect("image item with encrypt_query_param yields an attachment");
        assert_eq!(attachments.len(), 1);
        assert_eq!(attachments[0].file_id.as_deref(), Some("enc"));
        assert_eq!(attachments[0].mime_type.as_deref(), Some("image/jpeg"));
    }

    #[test]
    fn extract_image_item_carries_encrypt_param_and_normalized_key() {
        let hex_key = "00112233445566778899aabbccddeeff";
        let items = vec![WeixinRawItem {
            item_type: Some(ITEM_TYPE_IMAGE),
            image_item: Some(MediaItemData {
                media: Some(super::super::types::MediaEncryptInfo {
                    encrypt_query_param: Some("enc-img".into()),
                    aes_key: Some(crypto::message_aes_key(hex_key)),
                }),
                aeskey: Some(hex_key.into()),
                file_name: None,
            }),
            ..Default::default()
        }];
        let (ct, text, attachments) = extract_content(&items);
        assert_eq!(ct, MessageContentType::Photo);
        assert!(text.is_empty());
        let attachments = attachments.expect("image attachment");
        assert_eq!(attachments.len(), 1);
        assert_eq!(attachments[0].file_id.as_deref(), Some("enc-img"));
        assert_eq!(attachments[0].mime_type.as_deref(), Some("image/jpeg"));
        assert_eq!(attachments[0].encryption_key.as_deref(), Some(hex_key));
        assert!(attachments[0].file_name.is_none());
        assert!(attachments[0].url.is_none());

        // media.aes_key (base64 of the ASCII hex key) normalizes without aeskey.
        let items = vec![WeixinRawItem {
            item_type: Some(ITEM_TYPE_IMAGE),
            image_item: Some(MediaItemData {
                media: Some(super::super::types::MediaEncryptInfo {
                    encrypt_query_param: Some("enc-img-2".into()),
                    aes_key: Some(crypto::message_aes_key(hex_key)),
                }),
                ..Default::default()
            }),
            ..Default::default()
        }];
        let (_, _, attachments) = extract_content(&items);
        assert_eq!(attachments.unwrap()[0].encryption_key.as_deref(), Some(hex_key));
    }

    #[test]
    fn extract_file_item_is_document_with_file_name() {
        let items = vec![WeixinRawItem {
            item_type: Some(ITEM_TYPE_FILE),
            file_item: Some(MediaItemData {
                media: Some(super::super::types::MediaEncryptInfo {
                    encrypt_query_param: Some("enc-file".into()),
                    aes_key: None,
                }),
                file_name: Some("report.pdf".into()),
                ..Default::default()
            }),
            ..Default::default()
        }];
        let (ct, text, attachments) = extract_content(&items);
        assert_eq!(ct, MessageContentType::Document);
        assert!(text.is_empty());
        let attachments = attachments.expect("file attachment");
        assert_eq!(attachments.len(), 1);
        assert_eq!(attachments[0].file_id.as_deref(), Some("enc-file"));
        assert_eq!(attachments[0].file_name.as_deref(), Some("report.pdf"));
        assert!(attachments[0].mime_type.is_none());
        assert!(attachments[0].encryption_key.is_none());
    }

    #[test]
    fn extract_mixed_text_and_media_keeps_text_and_attachments() {
        let items = vec![
            make_text_item("look at this"),
            WeixinRawItem {
                item_type: Some(ITEM_TYPE_IMAGE),
                image_item: Some(MediaItemData {
                    media: Some(super::super::types::MediaEncryptInfo {
                        encrypt_query_param: Some("enc-mixed".into()),
                        aes_key: None,
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            },
        ];
        let (ct, text, attachments) = extract_content(&items);
        assert_eq!(ct, MessageContentType::Text);
        assert_eq!(text, "look at this");
        assert_eq!(attachments.expect("attachment").len(), 1);
    }

    #[test]
    fn extract_media_without_encrypt_param_is_skipped() {
        let items = vec![WeixinRawItem {
            item_type: Some(ITEM_TYPE_IMAGE),
            image_item: Some(MediaItemData {
                media: Some(super::super::types::MediaEncryptInfo {
                    encrypt_query_param: Some("   ".into()),
                    aes_key: None,
                }),
                ..Default::default()
            }),
            ..Default::default()
        }];
        let (ct, text, attachments) = extract_content(&items);
        assert_eq!(ct, MessageContentType::Text);
        assert!(text.is_empty());
        assert!(attachments.is_none());
    }

    #[test]
    fn extract_empty_items() {
        let items: Vec<WeixinRawItem> = vec![];
        let (_, text, attachments) = extract_content(&items);
        assert!(text.is_empty());
        assert!(attachments.is_none());
    }

    // -- WeixinPlugin constructor -----------------------------------------------

    #[test]
    fn new_plugin_initial_state() {
        let plugin = WeixinPlugin::new();
        assert_eq!(plugin.status(), PluginStatus::Created);
        assert!(plugin.bot_info().is_none());
        assert!(plugin.last_error().is_none());
        assert_eq!(plugin.plugin_type(), PluginType::Weixin);
        assert_eq!(plugin.active_user_count(), 0);
    }

    // -- initialize validation --------------------------------------------------

    #[tokio::test]
    async fn initialize_missing_bot_token_fails() {
        let mut plugin = WeixinPlugin::new();
        let config = make_config(None, Some("acc_1"));
        let callbacks = make_callbacks();
        let result = plugin.initialize(config, callbacks).await;
        assert!(result.is_err());
        assert_eq!(plugin.status(), PluginStatus::Error);
        assert_eq!(plugin.last_error(), Some("Missing WeChat bot_token"));
    }

    #[tokio::test]
    async fn initialize_missing_account_id_fails() {
        let mut plugin = WeixinPlugin::new();
        let config = make_config(Some("tok_1"), None);
        let callbacks = make_callbacks();
        let result = plugin.initialize(config, callbacks).await;
        assert!(result.is_err());
        assert_eq!(plugin.status(), PluginStatus::Error);
        assert_eq!(plugin.last_error(), Some("Missing WeChat account_id"));
    }

    #[tokio::test]
    async fn initialize_empty_bot_token_fails() {
        let mut plugin = WeixinPlugin::new();
        let config = make_config(Some(""), Some("acc_1"));
        let callbacks = make_callbacks();
        let result = plugin.initialize(config, callbacks).await;
        assert!(result.is_err());
        assert_eq!(plugin.status(), PluginStatus::Error);
    }

    // -- outbound media (BUG-087) ----------------------------------------------

    #[test]
    fn capabilities_report_file_and_image_send() {
        assert_eq!(
            WeixinPlugin::new().capabilities(),
            ChannelCapabilities {
                file_send: true,
                image_send: true,
            }
        );
    }

    #[test]
    fn validate_attachment_size_boundaries() {
        assert!(matches!(
            validate_attachment_size(0),
            Err(ChannelError::MessageSendFailed(message)) if message == "attachment is empty"
        ));
        assert!(validate_attachment_size(1).is_ok());
        assert!(validate_attachment_size(WEIXIN_MAX_FILE_SIZE as usize).is_ok());
        let error = validate_attachment_size(WEIXIN_MAX_FILE_SIZE as usize + 1).expect_err("oversized");
        assert!(error.to_string().contains("200 MB"), "got: {error}");
    }

    #[test]
    fn build_get_upload_url_request_maps_media_type_hash_and_padding() {
        let raw = b"hello";
        let image = build_get_upload_url_request("user_1", MediaKind::Image, "filekey", "aeskey", raw);
        assert_eq!(image.media_type, UPLOAD_MEDIA_TYPE_IMAGE);
        assert_eq!(image.media_type, 1);
        assert_eq!(image.to_user_id, "user_1");
        assert_eq!(image.filekey, "filekey");
        assert_eq!(image.aeskey, "aeskey");
        assert_eq!(image.rawsize, 5);
        assert_eq!(image.filesize, 16);
        assert_eq!(image.rawfilemd5, crypto::raw_file_md5_hex(raw));
        assert!(image.no_need_thumb);

        let file = build_get_upload_url_request("user_1", MediaKind::File, "filekey", "aeskey", raw);
        assert_eq!(file.media_type, UPLOAD_MEDIA_TYPE_FILE);
        assert_eq!(file.media_type, 3);
        assert_eq!(file.rawsize, 5);
    }

    #[tokio::test]
    async fn send_file_rejects_empty_attachment_without_initialized_api() {
        let plugin = WeixinPlugin::new();
        let file = OutboundAttachment {
            file_name: "empty.txt".into(),
            media_kind: MediaKind::File,
            bytes: Vec::new(),
        };

        let error = plugin
            .send_file("user_1", &file, None)
            .await
            .expect_err("empty rejected");

        assert!(error.to_string().contains("attachment is empty"), "got: {error}");
    }

    #[tokio::test]
    async fn send_file_requires_initialized_plugin() {
        let plugin = WeixinPlugin::new();
        let file = OutboundAttachment {
            file_name: "note.txt".into(),
            media_kind: MediaKind::File,
            bytes: b"hello".to_vec(),
        };

        let error = plugin
            .send_file("user_1", &file, None)
            .await
            .expect_err("not initialized");

        assert!(error.to_string().contains("Plugin not initialized"), "got: {error}");
    }

    #[tokio::test]
    async fn send_file_propagates_missing_upload_url() {
        let state = MockWeixinState::new();
        let base = spawn_mock_weixin(state.clone()).await;
        let plugin = plugin_with_mock_api(&base);
        let file = OutboundAttachment {
            file_name: "note.txt".into(),
            media_kind: MediaKind::File,
            bytes: b"hello".to_vec(),
        };

        let error = plugin.send_file("user_1", &file, None).await.expect_err("missing url");

        assert!(error.to_string().contains("missing upload url"), "got: {error}");
        let paths: Vec<String> = state.requests().into_iter().map(|request| request.path).collect();
        assert_eq!(paths, vec!["/ilink/bot/getuploadurl"]);
    }

    #[tokio::test]
    async fn send_file_uploads_and_sends_image_item() {
        let state = MockWeixinState::new();
        let base = spawn_mock_weixin(state.clone()).await;
        state.set_upload_full_url(format!("{base}/cdn-upload"));
        state.set_cdn_encrypted_param("enc-image-1");
        let plugin = plugin_with_mock_api(&base);
        plugin.context_tokens.insert("user_1".into(), "ctx_1".into());
        let bytes = b"\x89PNG\r\n\x1a\nfake-image-bytes".to_vec();
        let file = OutboundAttachment {
            file_name: "photo.png".into(),
            media_kind: MediaKind::Image,
            bytes: bytes.clone(),
        };

        let message_id = plugin
            .send_file("user_1", &file, Some("att-uuid-1"))
            .await
            .expect("send image");

        assert_eq!(message_id, "");
        let requests = state.requests();
        let paths: Vec<&str> = requests.iter().map(|request| request.path.as_str()).collect();
        assert_eq!(
            paths,
            vec!["/ilink/bot/getuploadurl", "/cdn-upload", "/ilink/bot/sendmessage"]
        );

        let upload_body: serde_json::Value = serde_json::from_slice(&requests[0].body).expect("json");
        assert_eq!(upload_body["media_type"], 1);
        assert_eq!(upload_body["to_user_id"], "user_1");
        assert_eq!(upload_body["rawsize"], bytes.len());
        assert_eq!(upload_body["rawfilemd5"], crypto::raw_file_md5_hex(&bytes));
        assert_eq!(upload_body["filesize"], crypto::aes_ecb_padded_len(bytes.len()));
        assert_eq!(upload_body["no_need_thumb"], true);
        let aes_key_hex = upload_body["aeskey"].as_str().expect("aeskey").to_owned();
        let file_key = upload_body["filekey"].as_str().expect("filekey").to_owned();
        assert_eq!(aes_key_hex.len(), 32);
        assert_eq!(file_key.len(), 32);
        assert_eq!(
            requests[0].headers.get("Authorization").and_then(|v| v.to_str().ok()),
            Some("Bearer tok_1")
        );

        let cdn_body = &requests[1].body;
        assert_eq!(cdn_body.len(), crypto::aes_ecb_padded_len(bytes.len()));
        assert_eq!(
            requests[1].headers.get("Content-Type").and_then(|v| v.to_str().ok()),
            Some("application/octet-stream")
        );
        let key_bytes = hex::decode(&aes_key_hex).expect("hex key");
        let mut buf = cdn_body.clone();
        let decryptor = ecb::Decryptor::<aes::Aes128>::new_from_slice(&key_bytes).expect("key init");
        let plain = decryptor
            .decrypt_padded_mut::<aes::cipher::block_padding::Pkcs7>(&mut buf)
            .expect("decrypt");
        assert_eq!(plain, bytes.as_slice());

        let send_body: serde_json::Value = serde_json::from_slice(&requests[2].body).expect("json");
        assert_eq!(send_body["msg"]["to_user_id"], "user_1");
        assert_eq!(send_body["msg"]["client_id"], "att-uuid-1");
        assert_eq!(send_body["msg"]["context_token"], "ctx_1");
        let item = &send_body["msg"]["item_list"][0];
        assert_eq!(item["type"], 2);
        assert!(item.get("text_item").is_none());
        assert!(item.get("file_item").is_none());
        assert_eq!(item["image_item"]["media"]["encrypt_query_param"], "enc-image-1");
        assert_eq!(
            item["image_item"]["media"]["aes_key"],
            crypto::message_aes_key(&aes_key_hex)
        );
        assert_eq!(item["image_item"]["media"]["encrypt_type"], 1);
        assert_eq!(item["image_item"]["mid_size"], cdn_body.len());
    }

    #[tokio::test]
    async fn send_file_uploads_and_sends_file_item() {
        let state = MockWeixinState::new();
        let base = spawn_mock_weixin(state.clone()).await;
        state.set_upload_full_url(format!("{base}/cdn-upload"));
        state.set_cdn_encrypted_param("enc-file-1");
        let plugin = plugin_with_mock_api(&base);
        let bytes = b"hello wechat file".to_vec();
        let file = OutboundAttachment {
            file_name: "report.pdf".into(),
            media_kind: MediaKind::File,
            bytes: bytes.clone(),
        };

        plugin.send_file("user_2", &file, None).await.expect("send file");

        let requests = state.requests();
        assert_eq!(requests.len(), 3);
        let upload_body: serde_json::Value = serde_json::from_slice(&requests[0].body).expect("json");
        assert_eq!(upload_body["media_type"], 3);
        assert_eq!(upload_body["to_user_id"], "user_2");
        assert_eq!(upload_body["rawsize"], bytes.len());

        let send_body: serde_json::Value = serde_json::from_slice(&requests[2].body).expect("json");
        assert!(send_body["msg"].get("context_token").is_none());
        let client_id = send_body["msg"]["client_id"].as_str().expect("client id");
        assert!(!client_id.is_empty());
        let item = &send_body["msg"]["item_list"][0];
        assert_eq!(item["type"], 4);
        assert!(item.get("text_item").is_none());
        assert!(item.get("image_item").is_none());
        assert_eq!(item["file_item"]["media"]["encrypt_query_param"], "enc-file-1");
        assert_eq!(item["file_item"]["media"]["encrypt_type"], 1);
        assert_eq!(item["file_item"]["file_name"], "report.pdf");
        assert_eq!(item["file_item"]["len"], bytes.len().to_string());
    }

    fn plugin_with_mock_api(base_url: &str) -> WeixinPlugin {
        let mut plugin = WeixinPlugin::new();
        plugin.api = Some(Arc::new(WeixinApi::new(Client::new(), base_url, "tok_1")));
        plugin.status = PluginStatus::Ready;
        plugin
    }

    // -- Test helpers -----------------------------------------------------------

    fn make_text_item(text: &str) -> WeixinRawItem {
        WeixinRawItem {
            item_type: Some(ITEM_TYPE_TEXT),
            text_item: Some(super::super::types::TextItem {
                text: Some(text.into()),
            }),
            ..Default::default()
        }
    }

    fn make_config(bot_token: Option<&str>, account_id: Option<&str>) -> PluginConfig {
        PluginConfig {
            credentials: PluginCredentials {
                token: None,
                app_id: None,
                app_secret: None,
                encrypt_key: None,
                verification_token: None,
                domain: None,
                client_id: None,
                client_secret: None,
                account_id: account_id.map(String::from),
                bot_token: bot_token.map(String::from),
                app_token: None,
                extra: HashMap::new(),
            },
            config: None,
        }
    }

    fn make_callbacks() -> PluginCallbacks {
        let (message_tx, _) = tokio::sync::mpsc::channel(16);
        let (confirm_tx, _) = tokio::sync::mpsc::channel(16);
        PluginCallbacks { message_tx, confirm_tx }
    }
}
