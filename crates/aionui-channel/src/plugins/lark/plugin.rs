use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::Client;
use tokio::sync::{Mutex, mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

use crate::constants::{LARK_EVENT_DEDUP_TTL, LARK_MESSAGE_LIMIT};
use crate::error::ChannelError;
use crate::inbound::InboundAttachmentResolver;
use crate::plugin::{ChannelPlugin, PluginCallbacks};
use crate::types::{
    ActionCategory, ActionContext, BotInfo, ChannelCapabilities, MediaKind, MessageContentType, OutboundAttachment,
    PluginConfig, PluginStatus, PluginType, UnifiedAction, UnifiedAttachment, UnifiedIncomingMessage,
    UnifiedMessageContent, UnifiedOutgoingMessage, UnifiedUser,
};

use super::api::{LarkApi, LarkDomain};
use super::frame::{
    METHOD_CONTROL, METHOD_DATA, build_ack_frame, build_ping_frame, decode_frame, encode_frame, get_header,
};
use super::inbound::LarkInboundResolver;
use super::types::{BotMenuEvent, CardActionEvent, MessageEvent, build_interactive_card, parse_lark_callback};
use super::ws_session::{FragmentCache, parse_pong_config};

/// Maximum reconnect attempts before giving up.
const MAX_RECONNECT_ATTEMPTS: u32 = 10;

/// Maximum backoff delay between reconnection attempts.
const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(30);

/// Lark's hard upload limits (official docs, 2026-12-16).
const LARK_MAX_FILE_BYTES: usize = 30 * 1024 * 1024;
const LARK_MAX_IMAGE_BYTES: usize = 10 * 1024 * 1024;

/// Map a lowercase file extension to Lark's `file_type` enum
/// (`opus`/`mp4`/`pdf`/`doc`/`xls`/`ppt`/`stream`).
pub(crate) fn lark_file_type(ext: &str) -> &'static str {
    match ext.to_ascii_lowercase().as_str() {
        "pdf" => "pdf",
        "doc" | "docx" => "doc",
        "xls" | "xlsx" | "csv" => "xls",
        "ppt" | "pptx" => "ppt",
        "mp4" => "mp4",
        "opus" => "opus",
        _ => "stream",
    }
}

fn file_extension(file_name: &str) -> String {
    file_name
        .rsplit_once('.')
        .map(|(_, ext)| ext.to_ascii_lowercase())
        .unwrap_or_default()
}

/// Interval between event dedup cache cleanup sweeps.
const DEDUP_CLEANUP_INTERVAL: Duration = Duration::from_secs(60);

/// Lark (Feishu) platform plugin.
///
/// Connects via WebSocket long connection, handles message events,
/// card action triggers, and bot menu events. All responses use
/// interactive cards (Lark only supports editing card messages).
pub struct LarkPlugin {
    status: PluginStatus,
    bot_info: Option<BotInfo>,
    last_error: Option<String>,
    api: Option<Arc<LarkApi>>,
    callbacks: Option<PluginCallbacks>,
    ws_handle: Option<JoinHandle<()>>,
    cleanup_handle: Option<JoinHandle<()>>,
    shutdown_tx: Option<watch::Sender<bool>>,
    /// Shared event deduplication cache: event_id → received_at.
    dedup_cache: Arc<Mutex<HashMap<String, Instant>>>,
    /// Set by `ws_loop` when it gives up permanently (reconnect budget spent or
    /// the peer closed the stream). `status()` reports `Error` while set, so the
    /// manager/UI stop claiming "connected" and the periodic reconcile restarts
    /// the plugin. Cleared on `start()`.
    terminal_error: Arc<std::sync::Mutex<Option<String>>>,
}

impl Default for LarkPlugin {
    fn default() -> Self {
        Self {
            status: PluginStatus::Created,
            bot_info: None,
            last_error: None,
            api: None,
            callbacks: None,
            ws_handle: None,
            cleanup_handle: None,
            shutdown_tx: None,
            dedup_cache: Arc::new(Mutex::new(HashMap::new())),
            terminal_error: Arc::new(std::sync::Mutex::new(None)),
        }
    }
}

impl LarkPlugin {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait::async_trait]
impl ChannelPlugin for LarkPlugin {
    async fn initialize(&mut self, config: PluginConfig, callbacks: PluginCallbacks) -> Result<(), ChannelError> {
        self.status = PluginStatus::Initializing;

        let app_id = config
            .credentials
            .app_id
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                self.status = PluginStatus::Error;
                self.last_error = Some("Missing Lark app_id".into());
                ChannelError::InvalidConfig("Missing Lark app_id".into())
            })?;

        let app_secret = config
            .credentials
            .app_secret
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                self.status = PluginStatus::Error;
                self.last_error = Some("Missing Lark app_secret".into());
                ChannelError::InvalidConfig("Missing Lark app_secret".into())
            })?;

        // Select Feishu (default) or Lark international from stored config.
        let domain = LarkDomain::from_config(config.credentials.domain.as_deref());

        let http_client = Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| {
                self.status = PluginStatus::Error;
                self.last_error = Some(format!("HTTP client init failed: {e}"));
                ChannelError::ConnectionFailed(format!("HTTP client init failed: {e}"))
            })?;

        let api = Arc::new(LarkApi::new(http_client, app_id, app_secret, domain));

        // Validate credentials by getting bot info
        let bot_data = api.get_bot_info().await.map_err(|e| {
            self.status = PluginStatus::Error;
            self.last_error = Some(format!("Credential validation failed: {e}"));
            e
        })?;

        self.bot_info = Some(BotInfo {
            id: bot_data.open_id.clone(),
            username: None,
            display_name: bot_data.app_name.clone(),
        });

        info!(
            bot_name = bot_data.app_name,
            bot_id = bot_data.open_id,
            "Lark bot initialized"
        );

        self.api = Some(api);
        self.callbacks = Some(callbacks);
        self.status = PluginStatus::Ready;
        Ok(())
    }

    async fn start(&mut self) -> Result<(), ChannelError> {
        self.status = PluginStatus::Starting;
        // A fresh start clears the previous terminal failure; a dead instance is
        // replaced rather than revived.
        if let Ok(mut slot) = self.terminal_error.lock() {
            *slot = None;
        }

        let callbacks = self.callbacks.take().ok_or_else(|| {
            self.status = PluginStatus::Error;
            ChannelError::ConnectionFailed("Plugin not initialized".into())
        })?;

        // Set up shutdown channel
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        self.shutdown_tx = Some(shutdown_tx);

        // Spawn the WebSocket connection loop
        let api_clone = Arc::clone(self.api.as_ref().expect("api set in initialize"));
        let dedup_cache = Arc::clone(&self.dedup_cache);
        let terminal_error = Arc::clone(&self.terminal_error);
        self.ws_handle = Some(tokio::spawn(ws_loop(
            api_clone,
            callbacks.message_tx,
            callbacks.confirm_tx,
            dedup_cache.clone(),
            terminal_error,
            shutdown_rx,
        )));

        // Spawn the dedup cache cleanup task
        let dedup_for_cleanup = dedup_cache;
        let mut cleanup_shutdown = self.shutdown_tx.as_ref().expect("shutdown_tx just set").subscribe();
        self.cleanup_handle = Some(tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(DEDUP_CLEANUP_INTERVAL) => {
                        cleanup_expired_events(&dedup_for_cleanup).await;
                    }
                    _ = cleanup_shutdown.changed() => {
                        break;
                    }
                }
            }
        }));

        self.status = PluginStatus::Running;
        info!("Lark plugin started");
        Ok(())
    }

    async fn stop(&mut self) -> Result<(), ChannelError> {
        self.status = PluginStatus::Stopping;

        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(true);
        }

        if let Some(handle) = self.ws_handle.take() {
            let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
        }

        if let Some(handle) = self.cleanup_handle.take() {
            let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
        }

        self.api = None;
        self.status = PluginStatus::Stopped;
        info!("Lark plugin stopped");
        Ok(())
    }

    async fn send_message(&self, chat_id: &str, message: UnifiedOutgoingMessage) -> Result<String, ChannelError> {
        let api = self
            .api
            .as_ref()
            .ok_or_else(|| ChannelError::PlatformApi("Plugin not initialized".into()))?;

        let text = truncate_message(message.text.as_deref().unwrap_or(""), LARK_MESSAGE_LIMIT);

        let card_content = build_interactive_card(&text, message.buttons.as_deref());
        let data = api.send_card(chat_id, &card_content, message.uuid.as_deref()).await?;
        Ok(data.message_id)
    }

    async fn edit_message(
        &self,
        _chat_id: &str,
        message_id: &str,
        message: UnifiedOutgoingMessage,
    ) -> Result<(), ChannelError> {
        let api = self
            .api
            .as_ref()
            .ok_or_else(|| ChannelError::PlatformApi("Plugin not initialized".into()))?;

        let text = truncate_message(message.text.as_deref().unwrap_or(""), LARK_MESSAGE_LIMIT);

        let card_content = build_interactive_card(&text, message.buttons.as_deref());
        api.update_card(message_id, &card_content).await
    }

    fn active_user_count(&self) -> usize {
        0
    }

    fn bot_info(&self) -> Option<&BotInfo> {
        self.bot_info.as_ref()
    }

    fn plugin_type(&self) -> PluginType {
        PluginType::Lark
    }

    fn status(&self) -> PluginStatus {
        if self.terminal_error.lock().map(|slot| slot.is_some()).unwrap_or(false) {
            PluginStatus::Error
        } else {
            self.status
        }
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

    /// BUG-189: download incoming Lark message images to the managed temp root.
    fn inbound_attachment_resolver(&self) -> Option<Arc<dyn InboundAttachmentResolver>> {
        let api = self.api.as_ref()?;
        Some(Arc::new(LarkInboundResolver::new(Arc::clone(api))))
    }

    async fn send_file(
        &self,
        chat_id: &str,
        file: &OutboundAttachment,
        uuid: Option<&str>,
    ) -> Result<String, ChannelError> {
        let api = self
            .api
            .as_ref()
            .ok_or_else(|| ChannelError::PlatformApi("Plugin not initialized".into()))?;
        if file.bytes.is_empty() {
            return Err(ChannelError::MessageSendFailed("attachment is empty".into()));
        }
        match file.media_kind {
            MediaKind::Image => {
                if file.bytes.len() > LARK_MAX_IMAGE_BYTES {
                    return Err(ChannelError::MessageSendFailed(
                        "image exceeds Lark 10 MB upload limit".into(),
                    ));
                }
                let image_key = api.upload_image("message", file.bytes.clone()).await.map_err(|error| {
                    warn!(stage = "upload", kind = "image", error = %error, "Lark attachment upload failed");
                    error
                })?;
                self.send_with_retry(chat_id, file, &image_key, uuid, true).await
            }
            MediaKind::File => {
                if file.bytes.len() > LARK_MAX_FILE_BYTES {
                    return Err(ChannelError::MessageSendFailed(
                        "file exceeds Lark 30 MB upload limit".into(),
                    ));
                }
                let ext = file_extension(&file.file_name);
                let file_type = lark_file_type(&ext);
                let file_key = api
                    .upload_file(&file.file_name, file_type, file.bytes.clone())
                    .await
                    .map_err(|error| {
                        warn!(stage = "upload", kind = "file", error = %error, "Lark attachment upload failed");
                        error
                    })?;
                self.send_with_retry(chat_id, file, &file_key, uuid, false).await
            }
        }
    }
}

impl LarkPlugin {
    /// Send an uploaded file/image message; one retry with the same uuid when
    /// the message send fails (the upload already succeeded).
    async fn send_with_retry(
        &self,
        chat_id: &str,
        file: &OutboundAttachment,
        key: &str,
        uuid: Option<&str>,
        is_image: bool,
    ) -> Result<String, ChannelError> {
        let api = self
            .api
            .as_ref()
            .ok_or_else(|| ChannelError::PlatformApi("Plugin not initialized".into()))?;
        for attempt in 0..2 {
            let result = if is_image {
                api.send_image_message(chat_id, key, uuid).await
            } else {
                api.send_file_message(chat_id, key, uuid).await
            };
            match result {
                Ok(data) => {
                    info!(
                        stage = "send",
                        kind = if is_image { "image" } else { "file" },
                        size = file.bytes.len(),
                        message_id = %data.message_id,
                        "Lark attachment sent"
                    );
                    return Ok(data.message_id);
                }
                Err(error) if attempt == 0 => {
                    warn!(
                        stage = "send",
                        kind = if is_image { "image" } else { "file" },
                        size = file.bytes.len(),
                        error = %error,
                        "Lark attachment send failed; retrying once with the same uuid"
                    );
                }
                Err(error) => {
                    warn!(
                        stage = "send",
                        kind = if is_image { "image" } else { "file" },
                        size = file.bytes.len(),
                        error = %error,
                        "Lark attachment send failed after retry"
                    );
                    return Err(error);
                }
            }
        }
        Err(ChannelError::MessageSendFailed("Lark attachment send failed".into()))
    }
}

// ---------------------------------------------------------------------------
// WebSocket connection loop
// ---------------------------------------------------------------------------

/// Records why the WS loop stopped for good, so `status()` can report Error.
fn mark_terminal_error(state: &std::sync::Mutex<Option<String>>, message: &str) {
    if let Ok(mut slot) = state.lock() {
        *slot = Some(message.to_owned());
    }
}

/// Background task that maintains a WebSocket connection to Lark.
///
/// On disconnect, implements exponential backoff reconnection up to
/// `MAX_RECONNECT_ATTEMPTS`.
async fn ws_loop(
    api: Arc<LarkApi>,
    message_tx: mpsc::Sender<UnifiedIncomingMessage>,
    confirm_tx: mpsc::Sender<(String, String)>,
    dedup_cache: Arc<Mutex<HashMap<String, Instant>>>,
    terminal_error: Arc<std::sync::Mutex<Option<String>>>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut consecutive_errors: u32 = 0;

    loop {
        if *shutdown_rx.borrow() {
            debug!("Lark WS loop received shutdown signal");
            break;
        }

        let endpoint_data = match api.get_ws_endpoint().await {
            Ok(data) => data,
            Err(e) => {
                consecutive_errors += 1;
                warn!(error = %e, consecutive_errors, "Lark WS endpoint fetch failed");
                if consecutive_errors >= MAX_RECONNECT_ATTEMPTS {
                    error!("Lark max reconnect attempts reached");
                    mark_terminal_error(&terminal_error, "Lark WS endpoint fetch failed repeatedly");
                    break;
                }
                let delay = backoff_delay(consecutive_errors);
                tokio::select! {
                    _ = tokio::time::sleep(delay) => continue,
                    _ = shutdown_rx.changed() => break,
                }
            }
        };

        let ws_url = &endpoint_data.url;
        let initial_ping_secs = endpoint_data
            .client_config
            .as_ref()
            .and_then(|c| c.ping_interval)
            .unwrap_or(120);

        let service_id = extract_service_id(ws_url);
        debug!(url = %ws_url, service_id, initial_ping_secs, "Connecting to Lark WebSocket");

        match connect_and_listen(
            ws_url,
            service_id,
            initial_ping_secs,
            &message_tx,
            &confirm_tx,
            &dedup_cache,
            &mut shutdown_rx,
        )
        .await
        {
            Ok(()) => {
                debug!("Lark WS connection closed cleanly");
                // A clean close that was NOT requested by shutdown means the
                // peer ended the stream; report it as terminal so the manager
                // reconnects instead of advertising a dead channel.
                if !*shutdown_rx.borrow() {
                    mark_terminal_error(&terminal_error, "Lark WS closed by the peer");
                }
                break;
            }
            Err(e) => {
                consecutive_errors += 1;
                warn!(error = %e, consecutive_errors, "Lark WS connection error");
                if consecutive_errors >= MAX_RECONNECT_ATTEMPTS {
                    error!("Lark max reconnect attempts reached");
                    mark_terminal_error(&terminal_error, "Lark WS reconnect budget exhausted");
                    break;
                }
                let delay = backoff_delay(consecutive_errors);
                tokio::select! {
                    _ = tokio::time::sleep(delay) => {}
                    _ = shutdown_rx.changed() => break,
                }
            }
        }
    }

    debug!("Lark WS loop exited");
}

/// Connect to the WebSocket and listen for binary protobuf frames.
async fn connect_and_listen(
    ws_url: &str,
    service_id: i32,
    initial_ping_secs: u64,
    message_tx: &mpsc::Sender<UnifiedIncomingMessage>,
    confirm_tx: &mpsc::Sender<(String, String)>,
    dedup_cache: &Arc<Mutex<HashMap<String, Instant>>>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), ChannelError> {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::connect_async_tls_with_config;
    use tokio_tungstenite::tungstenite::Message as WsMessage;

    let connector = build_ws_tls_connector()?;
    let (ws_stream, _) = connect_async_tls_with_config(ws_url, None, false, Some(connector))
        .await
        .map_err(|e| ChannelError::ConnectionFailed(format!("Lark WS connect failed: {e}")))?;

    info!("Lark WebSocket connected");

    let (mut write, mut read) = ws_stream.split();
    let mut fragment_cache = FragmentCache::new();
    let mut ping_duration = Duration::from_secs(initial_ping_secs);
    let mut ping_deadline = tokio::time::Instant::now() + ping_duration;

    loop {
        tokio::select! {
            msg = read.next() => {
                match msg {
                    Some(Ok(WsMessage::Binary(data))) => {
                        let frame = match decode_frame(&data) {
                            Ok(f) => f,
                            Err(e) => {
                                warn!(error = %e, "Failed to decode Lark protobuf frame");
                                continue;
                            }
                        };

                        match frame.method {
                            METHOD_CONTROL => {
                                if let Some(new_duration) = handle_control_frame(&frame) {
                                    ping_duration = new_duration;
                                    ping_deadline = tokio::time::Instant::now() + ping_duration;
                                }
                            }
                            METHOD_DATA => {
                                let started = Instant::now();
                                let frame_type = get_header(&frame.headers, "type").unwrap_or("").to_owned();

                                let message_id = get_header(&frame.headers, "message_id")
                                    .unwrap_or("")
                                    .to_owned();
                                let sum: usize = get_header(&frame.headers, "sum")
                                    .and_then(|s| s.parse().ok())
                                    .unwrap_or(1);
                                let seq: usize = get_header(&frame.headers, "seq")
                                    .and_then(|s| s.parse().ok())
                                    .unwrap_or(0);

                                // Dispatch first so the ACK's biz_rt is the real
                                // handling time and can carry the handler's body.
                                let mut response = None;
                                if let Some(merged) = fragment_cache.push(&message_id, sum, seq, &frame.payload)
                                    && (frame_type == "event" || frame_type == "card")
                                {
                                    match String::from_utf8(merged) {
                                        Ok(text) => {
                                            response =
                                                handle_ws_text(&text, &frame_type, message_tx, confirm_tx, dedup_cache)
                                                    .await;
                                        }
                                        Err(_) => warn!("Lark frame payload is not valid UTF-8"),
                                    }
                                }

                                let biz_rt_ms = started.elapsed().as_millis() as u64;
                                if should_ack_data_frame(&frame_type) {
                                    let body = response.as_ref().map(|v| v.to_string());
                                    let ack = build_ack_frame(&frame, biz_rt_ms, body.as_deref());
                                    info!(
                                        frame_type = %frame_type,
                                        header_keys = ?ack.headers.iter().map(|h| h.key.as_str()).collect::<Vec<_>>(),
                                        "Lark ACK frame headers"
                                    );
                                    let ack_bytes = encode_frame(&ack);
                                    if let Err(e) = write.send(WsMessage::Binary(ack_bytes.into())).await {
                                        warn!(error = %e, "Failed to send Lark ack frame");
                                    }
                                    info!(frame_type = %frame_type, biz_rt_ms, acked = true, "Lark DATA frame acked");
                                } else {
                                    // Official SDKs answer a CARD message with nothing
                                    // (larksuite/oapi-sdk-python ws/client.py).
                                    info!(frame_type = %frame_type, biz_rt_ms, acked = false, "Lark DATA frame not acked");
                                }
                            }
                            _ => {
                                debug!(method = frame.method, "Lark unknown frame method");
                            }
                        }
                    }
                    Some(Ok(WsMessage::Close(_))) => {
                        debug!("Lark WS received close frame");
                        return Ok(());
                    }
                    Some(Err(e)) => {
                        return Err(ChannelError::ConnectionFailed(
                            format!("Lark WS read error: {e}")
                        ));
                    }
                    None => {
                        return Err(ChannelError::ConnectionFailed(
                            "Lark WS stream ended unexpectedly".into()
                        ));
                    }
                    _ => {}
                }
            }
            _ = tokio::time::sleep_until(ping_deadline) => {
                let ping = build_ping_frame(service_id);
                let ping_bytes = encode_frame(&ping);
                if let Err(e) = write.send(WsMessage::Binary(ping_bytes.into())).await {
                    warn!(error = %e, "Failed to send Lark ping frame");
                    return Err(ChannelError::ConnectionFailed("Lark ping send failed".into()));
                }
                debug!("Lark ping sent");
                ping_deadline = tokio::time::Instant::now() + ping_duration;
                fragment_cache.cleanup(Duration::from_secs(300));
            }
            _ = shutdown_rx.changed() => {
                debug!("Lark WS shutdown during listen");
                return Ok(());
            }
        }
    }
}

/// Handle a control frame (ping/pong). Returns updated ping duration if pong contains config.
fn handle_control_frame(frame: &super::frame::PbFrame) -> Option<Duration> {
    let frame_type = get_header(&frame.headers, "type").unwrap_or("");
    match frame_type {
        "pong" => {
            if !frame.payload.is_empty()
                && let Some(config) = parse_pong_config(&frame.payload)
            {
                debug!(
                    interval_secs = config.ping_interval_secs,
                    "Lark ping interval updated from pong"
                );
                return Some(Duration::from_secs(config.ping_interval_secs));
            }
            None
        }
        "ping" => None,
        _ => {
            debug!(frame_type, "Lark unknown control frame type");
            None
        }
    }
}

/// Whether a DATA frame must be acknowledged.
///
/// Official SDK semantics (source verified by the task lead):
/// `larksuite/oapi-sdk-go` `ws/client_message.go` dispatches only `type=event`
/// frames; `larksuite/oapi-sdk-python` `ws/client.py` returns for
/// `MessageType.CARD` without replying. Other frame types keep the pre-existing
/// ACK behaviour.
fn should_ack_data_frame(frame_type: &str) -> bool {
    !frame_type.eq_ignore_ascii_case("card")
}

/// Handle a decoded and reassembled Lark event payload.
///
/// Returns the handler's JSON response body for the ACK's `data` field
/// (`None` when the handler produces no body).
async fn handle_ws_text(
    text: &str,
    frame_type: &str,
    message_tx: &mpsc::Sender<UnifiedIncomingMessage>,
    confirm_tx: &mpsc::Sender<(String, String)>,
    dedup_cache: &Arc<Mutex<HashMap<String, Instant>>>,
) -> Option<serde_json::Value> {
    match frame_type {
        "event" => {
            let envelope: serde_json::Value = match serde_json::from_str(text) {
                Ok(v) => v,
                Err(e) => {
                    warn!(error = %e, "Failed to parse Lark event JSON");
                    return None;
                }
            };

            let event_id = envelope
                .get("header")
                .and_then(|h| h.get("event_id"))
                .and_then(|v| v.as_str());
            if let Some(eid) = event_id
                && is_duplicate(dedup_cache, eid).await
            {
                debug!(event_id = eid, "Lark duplicate event, skipping");
                return None;
            }

            let event_type = envelope
                .get("header")
                .and_then(|h| h.get("event_type"))
                .and_then(|v| v.as_str())
                .unwrap_or("");

            match event_type {
                "im.message.receive_v1" => {
                    if let Some(event_data) = envelope.get("event").cloned() {
                        handle_message_event(event_data, message_tx).await;
                    }
                    None
                }
                "application.bot.menu_v6" => {
                    if let Some(event_data) = envelope.get("event").cloned() {
                        handle_bot_menu_event(event_data, message_tx).await;
                    }
                    None
                }
                // Card actions arrive as an EVENT on the current long-connection
                // protocol (1.0 delivers them as `type=card` DATA frames, still
                // handled below). A card callback must return a valid body within
                // 3s or Feishu reports a timeout; `{}` is the documented minimal
                // toast-only response (no card update).
                "card.action.trigger" => {
                    if let Some(event_data) = envelope.get("event").cloned() {
                        let _ = handle_card_action(event_data, message_tx, confirm_tx, event_id).await;
                    }
                    Some(serde_json::json!({}))
                }
                _ => {
                    debug!(event_type, "Lark unhandled event type");
                    None
                }
            }
        }
        "card" => {
            let data: serde_json::Value = match serde_json::from_str(text) {
                Ok(v) => v,
                Err(e) => {
                    warn!(error = %e, "Failed to parse Lark card action JSON");
                    return None;
                }
            };
            handle_card_action(data, message_tx, confirm_tx, None).await
        }
        _ => {
            debug!(frame_type, "Lark unhandled payload type");
            None
        }
    }
}

// ---------------------------------------------------------------------------
// Event handlers
// ---------------------------------------------------------------------------

/// Handle an `im.message.receive_v1` event.
async fn handle_message_event(event_data: serde_json::Value, message_tx: &mpsc::Sender<UnifiedIncomingMessage>) {
    let evt: MessageEvent = match serde_json::from_value(event_data.clone()) {
        Ok(e) => e,
        Err(e) => {
            // Never log the raw event: it carries the user's message text,
            // sender and chat ids.
            warn!(
                error = %e,
                payload_bytes = event_data.to_string().len(),
                "Failed to parse Lark message event"
            );
            return;
        }
    };

    let user = UnifiedUser {
        id: evt.sender.sender_id.open_id.clone(),
        username: None,
        display_name: evt.sender.sender_id.open_id.clone(),
        avatar_url: None,
    };

    let (content_type, text, attachments) = extract_message_content(
        &evt.message.message_type,
        &evt.message.content,
        evt.message.mentions.as_deref(),
    );

    let timestamp = evt
        .message
        .create_time
        .as_deref()
        .and_then(|t| t.parse::<i64>().ok())
        .map(|ms| ms / 1000)
        .unwrap_or_else(chrono_now);

    let unified = UnifiedIncomingMessage {
        owner_user_id: None,
        id: evt.message.message_id.clone(),
        platform: PluginType::Lark,
        chat_id: evt.message.chat_id.clone(),
        user,
        content: UnifiedMessageContent {
            content_type,
            text,
            attachments,
        },
        timestamp,
        reply_to_message_id: evt.message.parent_id.clone(),
        action: None,
        raw: None,
    };

    let _ = message_tx.send(unified).await;
}

/// Handle a `card.action.trigger` payload.
///
/// Returns the response body for the ACK's `data` field. This handler only
/// enqueues the action, so it returns `None`; the event branch then answers
/// with the minimal `{}` toast-only body the card-callback contract requires.
async fn handle_card_action(
    data: serde_json::Value,
    message_tx: &mpsc::Sender<UnifiedIncomingMessage>,
    confirm_tx: &mpsc::Sender<(String, String)>,
    event_id: Option<&str>,
) -> Option<serde_json::Value> {
    let evt: CardActionEvent = match serde_json::from_value(data) {
        Ok(e) => e,
        Err(e) => {
            warn!(error = %e, "Failed to parse Lark card action");
            return None;
        }
    };

    // Extract action string from the card button value
    let action_str = evt
        .action
        .value
        .as_ref()
        .and_then(|v| v.get("action"))
        .and_then(|a| a.as_str())
        .unwrap_or("");

    let parsed = parse_lark_callback(action_str);

    // Check if this is a tool confirmation
    if let Some((_, ref action, ref params)) = parsed
        && action == "system.confirm"
        && let Some(p) = params
    {
        let call_id = p.get("callId").cloned().unwrap_or_default();
        let value = p.get("value").cloned().unwrap_or_default();
        if !call_id.is_empty() {
            let _ = confirm_tx.send((call_id, value)).await;
        }
    }

    // 2.0 events carry the ids under `context`; 1.0 payloads put them at the
    // top level. Accept both so the same handler serves either delivery.
    let context = evt.context.as_ref();
    let chat_id = evt
        .open_chat_id
        .clone()
        .or_else(|| context.and_then(|c| c.open_chat_id.clone()))
        .unwrap_or_default();

    let message_id = evt
        .open_message_id
        .clone()
        .or_else(|| context.and_then(|c| c.open_message_id.clone()));

    let user = UnifiedUser {
        id: evt.operator.open_id.clone(),
        username: None,
        display_name: evt.operator.open_id.clone(),
        avatar_url: None,
    };

    let unified_action = parsed.map(|(cat_str, action, params)| {
        let category = match cat_str.as_str() {
            "platform" => ActionCategory::Platform,
            "chat" => ActionCategory::Chat,
            _ => ActionCategory::System,
        };
        UnifiedAction {
            action,
            category,
            params,
            context: ActionContext {
                platform: PluginType::Lark,
                user_id: evt.operator.open_id.clone(),
                chat_id: chat_id.clone(),
                message_id: message_id.clone(),
                session_id: None,
            },
        }
    });

    let synthetic_id = card_action_message_id(event_id, message_id.as_deref(), &evt.operator.open_id, action_str);
    let msg = UnifiedIncomingMessage {
        owner_user_id: None,
        id: synthetic_id,
        platform: PluginType::Lark,
        chat_id,
        user,
        content: UnifiedMessageContent {
            content_type: MessageContentType::Action,
            text: action_str.to_string(),
            attachments: None,
        },
        timestamp: chrono_now(),
        reply_to_message_id: None,
        action: unified_action,
        raw: None,
    };

    let _ = message_tx.send(msg).await;
    None
}

/// Stable synthetic message id for a card action callback (BUG-023).
///
/// 2.0 `card.action.trigger` events carry an envelope `event_id`, which stays
/// the same when the platform redelivers the same callback and differs across
/// distinct callbacks. 1.0 `type=card` DATA frames have no envelope event id,
/// so fall back to a deterministic key over the card message id, operator and
/// callback action value: a replay of the same callback yields the same id,
/// while a different button/card/operator yields a different one.
fn card_action_message_id(
    event_id: Option<&str>,
    open_message_id: Option<&str>,
    operator_open_id: &str,
    action_value: &str,
) -> String {
    if let Some(event_id) = event_id.map(str::trim).filter(|value| !value.is_empty()) {
        return format!("card_evt_{event_id}");
    }
    fn fnv1a64(mut hash: u64, bytes: &[u8]) -> u64 {
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x100000001b3);
        }
        hash
    }
    let card = open_message_id
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("unknown");
    let mut hash = fnv1a64(0xcbf29ce484222325, card.as_bytes());
    hash = fnv1a64(hash, &[0x1f]);
    hash = fnv1a64(hash, operator_open_id.as_bytes());
    hash = fnv1a64(hash, &[0x1f]);
    hash = fnv1a64(hash, action_value.as_bytes());
    format!("card_msg_{card}_{hash:016x}")
}

/// Handle an `application.bot.menu_v6` event.
async fn handle_bot_menu_event(event_data: serde_json::Value, message_tx: &mpsc::Sender<UnifiedIncomingMessage>) {
    let evt: BotMenuEvent = match serde_json::from_value(event_data) {
        Ok(e) => e,
        Err(e) => {
            warn!(error = %e, "Failed to parse Lark bot menu event");
            return;
        }
    };

    let user = UnifiedUser {
        id: evt.operator.operator_id.open_id.clone(),
        username: None,
        display_name: evt.operator.operator_id.open_id.clone(),
        avatar_url: None,
    };

    let msg = UnifiedIncomingMessage {
        owner_user_id: None,
        id: format!("menu_{}", chrono_now()),
        platform: PluginType::Lark,
        chat_id: evt.operator.operator_id.open_id.clone(),
        user,
        content: UnifiedMessageContent {
            content_type: MessageContentType::Command,
            text: format!("/{}", evt.event_key),
            attachments: None,
        },
        timestamp: chrono_now(),
        reply_to_message_id: None,
        action: None,
        raw: None,
    };

    let _ = message_tx.send(msg).await;
}

// ---------------------------------------------------------------------------
// Message content extraction
// ---------------------------------------------------------------------------

/// Flatten a post (rich-text) message into plain text.
///
/// Feishu posts are paragraph rows of tagged elements; only elements with a
/// `text` field carry prose (plain text and link labels). The title, when
/// present, leads the text. Empty rows collapse so no blank lines are sent.
fn post_to_plain_text(post: &super::types::PostContent) -> String {
    let mut lines: Vec<String> = Vec::new();
    if let Some(title) = post.title.as_deref().map(str::trim).filter(|title| !title.is_empty()) {
        lines.push(title.to_owned());
    }
    for row in &post.content {
        let line: String = row
            .iter()
            .filter_map(|element| element.text.as_deref())
            .collect::<Vec<_>>()
            .join("");
        let line = line.trim();
        if !line.is_empty() {
            lines.push(line.to_owned());
        }
    }
    lines.join(
        "
",
    )
}

/// Extract content type, text, and attachments from a Lark message.
///
/// The `content` field is a JSON string; the structure depends on
/// `message_type` (text, image, file, audio, etc.).
fn extract_message_content(
    message_type: &str,
    content_json: &str,
    mentions: Option<&[super::types::Mention]>,
) -> (MessageContentType, String, Option<Vec<UnifiedAttachment>>) {
    match message_type {
        "text" => {
            let mut text = serde_json::from_str::<super::types::TextContent>(content_json)
                .map(|tc| tc.text)
                .unwrap_or_default();

            // Strip mention placeholders like @_user_1
            if let Some(ms) = mentions {
                for m in ms {
                    if m.key.is_empty() {
                        continue;
                    }
                    text = text.replace(&m.key, "").trim().to_string();
                }
            }

            if text.starts_with('/') {
                (MessageContentType::Command, text, None)
            } else {
                (MessageContentType::Text, text, None)
            }
        }
        "image" => {
            let image_key = serde_json::from_str::<super::types::ImageContent>(content_json)
                .map(|ic| ic.image_key)
                .unwrap_or_default();
            let attachments = vec![UnifiedAttachment {
                file_id: Some(image_key),
                file_name: None,
                mime_type: Some("image/jpeg".into()),
                file_size: None,
                url: None,
                encryption_key: None,
            }];
            (MessageContentType::Photo, String::new(), Some(attachments))
        }
        "file" => {
            let fc = serde_json::from_str::<super::types::FileContent>(content_json);
            let (file_key, file_name) = fc.map(|f| (f.file_key, f.file_name)).unwrap_or_default();
            let attachments = vec![UnifiedAttachment {
                file_id: Some(file_key),
                file_name,
                mime_type: None,
                file_size: None,
                url: None,
                encryption_key: None,
            }];
            (MessageContentType::Document, String::new(), Some(attachments))
        }
        "audio" => {
            let file_key = serde_json::from_str::<super::types::AudioContent>(content_json)
                .map(|ac| ac.file_key)
                .unwrap_or_default();
            let attachments = vec![UnifiedAttachment {
                file_id: Some(file_key),
                file_name: None,
                mime_type: Some("audio/opus".into()),
                file_size: None,
                url: None,
                encryption_key: None,
            }];
            (MessageContentType::Audio, String::new(), Some(attachments))
        }
        "post" => {
            // Rich-text posts used to fall through to the unsupported
            // placeholder, dropping the whole message (upstream #4362).
            let text = serde_json::from_str::<super::types::PostContent>(content_json)
                .map(|post| post_to_plain_text(&post))
                .unwrap_or_default();
            (MessageContentType::Text, text, None)
        }
        _ => {
            // Unsupported type — treat as text with the raw JSON
            (
                MessageContentType::Text,
                format!("[Unsupported message type: {message_type}]"),
                None,
            )
        }
    }
}

// ---------------------------------------------------------------------------
// Event deduplication
// ---------------------------------------------------------------------------

/// Check if an event ID has been seen recently. If not, mark it as seen.
async fn is_duplicate(cache: &Arc<Mutex<HashMap<String, Instant>>>, event_id: &str) -> bool {
    let mut map = cache.lock().await;
    if map.contains_key(event_id) {
        return true;
    }
    map.insert(event_id.to_string(), Instant::now());
    false
}

/// Remove expired entries from the dedup cache.
async fn cleanup_expired_events(cache: &Arc<Mutex<HashMap<String, Instant>>>) {
    cleanup_expired_events_at(cache, Instant::now()).await
}

/// Cleanup against an explicit "now" so tests can exercise the retention rule
/// without fabricating a past instant. `saturating_duration_since` never
/// panics — a future timestamp (impossible in production) simply counts as
/// "recent" instead of underflowing.
async fn cleanup_expired_events_at(cache: &Arc<Mutex<HashMap<String, Instant>>>, now: Instant) {
    let mut map = cache.lock().await;
    let before = map.len();
    map.retain(|_, instant| now.saturating_duration_since(*instant) < LARK_EVENT_DEDUP_TTL);
    let removed = before - map.len();
    if removed > 0 {
        debug!(removed, remaining = map.len(), "Lark dedup cache cleanup");
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Truncate a message to the platform limit, appending "..." if truncated.
fn truncate_message(text: &str, limit: usize) -> String {
    if text.len() <= limit {
        return text.to_string();
    }
    let truncated: String = text.chars().take(limit - 3).collect();
    format!("{truncated}...")
}

/// Calculate exponential backoff delay, capped at the maximum.
fn backoff_delay(attempt: u32) -> Duration {
    let delay_secs = 2u64.saturating_pow(attempt).min(MAX_RECONNECT_DELAY.as_secs());
    Duration::from_secs(delay_secs)
}

/// Current unix timestamp in seconds.
fn chrono_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Build a TLS connector for WebSocket connections.
///
/// Explicitly sets ALPN to `http/1.1` only — WebSocket requires an HTTP/1.1
/// upgrade handshake and is incompatible with h2. Without this, some servers
/// negotiate h2 via ALPN and the WebSocket upgrade never completes.
fn build_ws_tls_connector() -> Result<tokio_tungstenite::Connector, ChannelError> {
    use std::sync::Arc;
    use tokio_tungstenite::Connector;

    let certs = rustls_native_certs::load_native_certs();
    let mut root_store = rustls::RootCertStore::empty();
    root_store.add_parsable_certificates(certs.certs);

    let provider = rustls::crypto::CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(rustls::crypto::ring::default_provider()));

    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| ChannelError::ConnectionFailed(format!("TLS config error: {e}")))?
        .with_root_certificates(root_store)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];

    Ok(Connector::Rustls(Arc::new(config)))
}

/// Extract service_id from a WebSocket URL query string.
fn extract_service_id(url: &str) -> i32 {
    url.split('?')
        .nth(1)
        .unwrap_or("")
        .split('&')
        .find_map(|param| {
            let (k, v) = param.split_once('=')?;
            if k == "service_id" { v.parse().ok() } else { None }
        })
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    // -- truncate_message ---------------------------------------------------

    #[test]
    fn truncate_within_limit() {
        assert_eq!(truncate_message("Hello", 100), "Hello");
    }

    #[test]
    fn truncate_at_limit() {
        assert_eq!(truncate_message("abc", 3), "abc");
    }

    #[test]
    fn truncate_exceeds_limit() {
        let result = truncate_message("Hello, world!", 10);
        assert_eq!(result, "Hello, ...");
    }

    #[test]
    fn truncate_unicode() {
        let result = truncate_message("你好世界测试文本", 5);
        assert_eq!(result, "你好...");
    }

    // -- backoff_delay ------------------------------------------------------

    #[test]
    fn backoff_exponential() {
        assert_eq!(backoff_delay(1), Duration::from_secs(2));
        assert_eq!(backoff_delay(2), Duration::from_secs(4));
        assert_eq!(backoff_delay(3), Duration::from_secs(8));
    }

    #[test]
    fn backoff_capped() {
        assert_eq!(backoff_delay(5), Duration::from_secs(30));
        assert_eq!(backoff_delay(10), Duration::from_secs(30));
    }

    // -- extract_message_content --------------------------------------------

    #[test]
    fn extract_text_content() {
        let (ct, text, att) = extract_message_content("text", r#"{"text":"Hello"}"#, None);
        assert_eq!(ct, MessageContentType::Text);
        assert_eq!(text, "Hello");
        assert!(att.is_none());
    }

    #[test]
    fn extract_text_command() {
        let (ct, text, _) = extract_message_content("text", r#"{"text":"/start"}"#, None);
        assert_eq!(ct, MessageContentType::Command);
        assert_eq!(text, "/start");
    }

    #[test]
    fn extract_text_strips_mentions() {
        use super::super::types::{Mention, MentionId};
        let mentions = vec![Mention {
            key: "@_user_1".into(),
            id: Some(MentionId {
                open_id: "ou_bot".into(),
                user_id: String::new(),
                union_id: String::new(),
            }),
            name: "Bot".into(),
        }];
        let (ct, text, _) = extract_message_content("text", r#"{"text":"@_user_1 Hello bot"}"#, Some(&mentions));
        assert_eq!(ct, MessageContentType::Text);
        assert_eq!(text, "Hello bot");
    }

    #[test]
    fn extract_image_content() {
        let (ct, _, att) = extract_message_content("image", r#"{"image_key":"img_123"}"#, None);
        assert_eq!(ct, MessageContentType::Photo);
        let atts = att.unwrap();
        assert_eq!(atts[0].file_id.as_deref(), Some("img_123"));
    }

    #[test]
    fn extract_file_content() {
        let (ct, _, att) = extract_message_content("file", r#"{"file_key":"file_123","file_name":"doc.pdf"}"#, None);
        assert_eq!(ct, MessageContentType::Document);
        let atts = att.unwrap();
        assert_eq!(atts[0].file_id.as_deref(), Some("file_123"));
        assert_eq!(atts[0].file_name.as_deref(), Some("doc.pdf"));
    }

    #[test]
    fn extract_audio_content() {
        let (ct, _, att) = extract_message_content("audio", r#"{"file_key":"audio_123"}"#, None);
        assert_eq!(ct, MessageContentType::Audio);
        let atts = att.unwrap();
        assert_eq!(atts[0].file_id.as_deref(), Some("audio_123"));
    }

    #[test]
    fn extract_post_content_returns_plain_text() {
        // Feishu post: {title, content: [[{tag:"text",text:...},...]]}
        let post = r#"{"title":"Daily report","content":[[{"tag":"text","text":"Line one. "},{"tag":"a","text":"Link","href":"https://example.com"}],[{"tag":"text","text":"Line two."}]]}"#;
        let (ct, text, att) = extract_message_content("post", post, None);
        assert_eq!(ct, MessageContentType::Text);
        assert!(text.contains("Daily report"), "title is part of the text: {text}");
        assert!(text.contains("Line one."), "text nodes are extracted: {text}");
        assert!(text.contains("Link"), "rich-text link label is kept: {text}");
        assert!(text.contains("Line two."), "every paragraph is kept: {text}");
        assert!(
            !text.contains("[Unsupported message type"),
            "post must not fall back: {text}"
        );
        assert!(att.is_none());
    }

    #[test]
    fn extract_file_content_keeps_attachment_and_empty_text() {
        let (ct, text, att) = extract_message_content("file", r#"{"file_key":"file_123","file_name":"doc.pdf"}"#, None);
        assert_eq!(ct, MessageContentType::Document);
        assert!(text.is_empty(), "file messages carry the payload as an attachment");
        assert_eq!(att.as_ref().map(Vec::len), Some(1));
    }

    #[test]
    fn extract_unsupported_type() {
        let (ct, text, _) = extract_message_content("sticker", "{}", None);
        assert_eq!(ct, MessageContentType::Text);
        assert!(text.contains("Unsupported"));
    }

    // -- is_duplicate -------------------------------------------------------

    #[tokio::test]
    async fn dedup_first_seen_not_duplicate() {
        let cache = Arc::new(Mutex::new(HashMap::new()));
        assert!(!is_duplicate(&cache, "ev_1").await);
    }

    #[tokio::test]
    async fn dedup_second_seen_is_duplicate() {
        let cache = Arc::new(Mutex::new(HashMap::new()));
        is_duplicate(&cache, "ev_1").await;
        assert!(is_duplicate(&cache, "ev_1").await);
    }

    #[tokio::test]
    async fn dedup_different_ids_not_duplicate() {
        let cache = Arc::new(Mutex::new(HashMap::new()));
        is_duplicate(&cache, "ev_1").await;
        assert!(!is_duplicate(&cache, "ev_2").await);
    }

    // -- cleanup_expired_events ---------------------------------------------

    #[tokio::test]
    async fn cleanup_removes_expired_entries() {
        let cache = Arc::new(Mutex::new(HashMap::new()));
        // Drive the clock forward instead of subtracting 24h from `now`:
        // Windows `Instant` is measured from boot, so on a freshly booted
        // machine `Instant::now() - TTL` underflows and panics. Advancing
        // "now" exercises the same retention rule without that dependency.
        let base = Instant::now();
        let now = base + LARK_EVENT_DEDUP_TTL + Duration::from_secs(1);
        {
            let mut map = cache.lock().await;
            // Inserted at `base`, so it is older than the TTL at `now`.
            map.insert("old".into(), base);
            // Only one second short of the TTL at `now` — must be retained.
            map.insert("recent".into(), base + LARK_EVENT_DEDUP_TTL);
        }
        cleanup_expired_events_at(&cache, now).await;
        let map = cache.lock().await;
        assert!(!map.contains_key("old"));
        assert!(map.contains_key("recent"));
    }

    // -- extract_service_id ---------------------------------------------------

    #[test]
    fn extract_service_id_from_url() {
        let url = "wss://open.feishu.cn/ws/abc?service_id=7&device_id=xxx";
        assert_eq!(extract_service_id(url), 7);
    }

    #[test]
    fn extract_service_id_missing_returns_zero() {
        let url = "wss://open.feishu.cn/ws/abc";
        assert_eq!(extract_service_id(url), 0);
    }

    // -- handle_control_frame -------------------------------------------------

    #[test]
    fn control_frame_pong_with_config_returns_duration() {
        use super::super::frame::PbFrame;
        let frame = PbFrame {
            seq_id: 0,
            log_id: 0,
            service: 1,
            method: 0,
            headers: vec![super::super::frame::PbHeader {
                key: "type".into(),
                value: "pong".into(),
            }],
            payload_encoding: String::new(),
            payload_type: String::new(),
            payload: br#"{"PingInterval":60,"ReconnectCount":5,"ReconnectInterval":30,"ReconnectNonce":10}"#.to_vec(),
            log_id_new: String::new(),
        };
        let result = handle_control_frame(&frame);
        assert_eq!(result, Some(Duration::from_secs(60)));
    }

    #[test]
    fn control_frame_pong_empty_payload_returns_none() {
        use super::super::frame::PbFrame;
        let frame = PbFrame {
            seq_id: 0,
            log_id: 0,
            service: 1,
            method: 0,
            headers: vec![super::super::frame::PbHeader {
                key: "type".into(),
                value: "pong".into(),
            }],
            payload_encoding: String::new(),
            payload_type: String::new(),
            payload: Vec::new(),
            log_id_new: String::new(),
        };
        let result = handle_control_frame(&frame);
        assert_eq!(result, None);
    }

    #[test]
    fn control_frame_ping_returns_none() {
        use super::super::frame::PbFrame;
        let frame = PbFrame {
            seq_id: 0,
            log_id: 0,
            service: 1,
            method: 0,
            headers: vec![super::super::frame::PbHeader {
                key: "type".into(),
                value: "ping".into(),
            }],
            payload_encoding: String::new(),
            payload_type: String::new(),
            payload: Vec::new(),
            log_id_new: String::new(),
        };
        let result = handle_control_frame(&frame);
        assert_eq!(result, None);
    }

    // -- handle_ws_text integration -------------------------------------------

    #[tokio::test]
    async fn ws_text_event_dispatches_message() {
        let (message_tx, mut message_rx) = mpsc::channel(16);
        let (confirm_tx, _confirm_rx) = mpsc::channel(16);
        let dedup_cache = Arc::new(Mutex::new(HashMap::new()));

        let payload = r#"{
            "header": {
                "event_id": "ev_test_1",
                "event_type": "im.message.receive_v1"
            },
            "event": {
                "sender": {
                    "sender_id": { "open_id": "ou_user1", "user_id": "", "union_id": "" },
                    "sender_type": "user",
                    "tenant_key": "t1"
                },
                "message": {
                    "message_id": "msg_test_1",
                    "chat_id": "oc_chat1",
                    "chat_type": "p2p",
                    "message_type": "text",
                    "content": "{\"text\":\"Hello bot\"}"
                }
            }
        }"#;

        handle_ws_text(payload, "event", &message_tx, &confirm_tx, &dedup_cache).await;

        let msg = message_rx.try_recv().unwrap();
        assert_eq!(msg.id, "msg_test_1");
        assert_eq!(msg.chat_id, "oc_chat1");
        assert_eq!(msg.content.text, "Hello bot");
        assert_eq!(msg.user.id, "ou_user1");
        assert_eq!(msg.platform, PluginType::Lark);
    }

    #[tokio::test]
    async fn ws_text_event_deduplicates() {
        let (message_tx, mut message_rx) = mpsc::channel(16);
        let (confirm_tx, _confirm_rx) = mpsc::channel(16);
        let dedup_cache = Arc::new(Mutex::new(HashMap::new()));

        let payload = r#"{
            "header": {
                "event_id": "ev_dup_1",
                "event_type": "im.message.receive_v1"
            },
            "event": {
                "sender": {
                    "sender_id": { "open_id": "ou_x", "user_id": "", "union_id": "" },
                    "sender_type": "user",
                    "tenant_key": "t1"
                },
                "message": {
                    "message_id": "msg_dup",
                    "chat_id": "oc_1",
                    "chat_type": "p2p",
                    "message_type": "text",
                    "content": "{\"text\":\"hi\"}"
                }
            }
        }"#;

        handle_ws_text(payload, "event", &message_tx, &confirm_tx, &dedup_cache).await;
        handle_ws_text(payload, "event", &message_tx, &confirm_tx, &dedup_cache).await;

        assert!(message_rx.try_recv().is_ok());
        assert!(message_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn ws_text_card_dispatches_action() {
        let (message_tx, mut message_rx) = mpsc::channel(16);
        let (confirm_tx, _confirm_rx) = mpsc::channel(16);
        let dedup_cache = Arc::new(Mutex::new(HashMap::new()));

        let payload = r#"{
            "operator": { "open_id": "ou_actor", "user_id": null },
            "action": { "tag": "button", "value": {"action": "chat:help.show"} },
            "open_message_id": "om_card1",
            "open_chat_id": "oc_chat2"
        }"#;

        handle_ws_text(payload, "card", &message_tx, &confirm_tx, &dedup_cache).await;

        let msg = message_rx.try_recv().unwrap();
        assert_eq!(msg.chat_id, "oc_chat2");
        assert_eq!(msg.user.id, "ou_actor");
        assert!(msg.action.is_some());
        let action = msg.action.unwrap();
        assert_eq!(action.action, "help.show");
    }

    #[tokio::test]
    async fn ws_text_card_confirm_sends_to_confirm_channel() {
        let (message_tx, _message_rx) = mpsc::channel(16);
        let (confirm_tx, mut confirm_rx) = mpsc::channel(16);
        let dedup_cache = Arc::new(Mutex::new(HashMap::new()));

        // NOTE: handle_card_action checks `action == "system.confirm"` but
        // parse_lark_callback splits "system:confirm:..." into category="system",
        // action="confirm". This means the confirm path requires the action field
        // to literally contain "system.confirm" as a dotted string within the
        // "system" category. The format "system:system.confirm:k=v" satisfies this.
        let payload = r#"{
            "operator": { "open_id": "ou_actor" },
            "action": { "tag": "button", "value": {"action": "system:system.confirm:callId=call_123,value=approve"} },
            "open_message_id": "om_1",
            "open_chat_id": "oc_1"
        }"#;

        handle_ws_text(payload, "card", &message_tx, &confirm_tx, &dedup_cache).await;

        let (call_id, value) = confirm_rx.try_recv().unwrap();
        assert_eq!(call_id, "call_123");
        assert_eq!(value, "approve");
    }

    #[tokio::test]
    async fn ws_text_unknown_type_does_not_dispatch() {
        let (message_tx, mut message_rx) = mpsc::channel(16);
        let (confirm_tx, _confirm_rx) = mpsc::channel(16);
        let dedup_cache = Arc::new(Mutex::new(HashMap::new()));

        handle_ws_text("{}", "unknown_type", &message_tx, &confirm_tx, &dedup_cache).await;

        assert!(message_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn card_action_ids_are_stable_across_restarts_and_distinct_per_event() {
        let (message_tx, mut message_rx) = mpsc::channel(32);
        let (confirm_tx, _confirm_rx) = mpsc::channel(16);

        let event_payload = r#"{
            "header": { "event_id": "ev_card_stable", "event_type": "card.action.trigger" },
            "event": {
                "operator": { "open_id": "ou_actor" },
                "action": { "tag": "button", "value": {"action": "chat:help.show"} },
                "context": { "open_message_id": "om_card1", "open_chat_id": "oc_chat1" }
            }
        }"#;
        let card_frame_payload = r#"{
            "operator": { "open_id": "ou_actor" },
            "action": { "tag": "button", "value": {"action": "chat:help.show"} },
            "open_message_id": "om_card1",
            "open_chat_id": "oc_chat1"
        }"#;
        let other_event_payload = r#"{
            "header": { "event_id": "ev_card_other", "event_type": "card.action.trigger" },
            "event": {
                "operator": { "open_id": "ou_actor" },
                "action": { "tag": "button", "value": {"action": "chat:help.show"} },
                "context": { "open_message_id": "om_card1", "open_chat_id": "oc_chat1" }
            }
        }"#;
        let other_card_payload = r#"{
            "operator": { "open_id": "ou_actor" },
            "action": { "tag": "button", "value": {"action": "chat:help.hide"} },
            "open_message_id": "om_card1",
            "open_chat_id": "oc_chat1"
        }"#;

        let cache = Arc::new(Mutex::new(HashMap::new()));
        handle_ws_text(event_payload, "event", &message_tx, &confirm_tx, &cache).await;
        let first = message_rx.try_recv().expect("first card event dispatches");
        handle_ws_text(event_payload, "event", &message_tx, &confirm_tx, &cache).await;
        assert!(
            message_rx.try_recv().is_err(),
            "a duplicate card event callback must not dispatch twice"
        );

        let frame_cache = Arc::new(Mutex::new(HashMap::new()));
        handle_ws_text(card_frame_payload, "card", &message_tx, &confirm_tx, &frame_cache).await;
        let first_frame = message_rx.try_recv().expect("card frame dispatches");

        let distinct_cache = Arc::new(Mutex::new(HashMap::new()));
        handle_ws_text(other_event_payload, "event", &message_tx, &confirm_tx, &distinct_cache).await;
        let other_event = message_rx.try_recv().expect("other card event dispatches");
        assert_ne!(
            first.id, other_event.id,
            "different card events must not share a synthetic id"
        );

        let other_frame_cache = Arc::new(Mutex::new(HashMap::new()));
        handle_ws_text(other_card_payload, "card", &message_tx, &confirm_tx, &other_frame_cache).await;
        let other_frame = message_rx.try_recv().expect("other card frame dispatches");
        assert_ne!(
            first_frame.id, other_frame.id,
            "different card actions on the same card must not share a synthetic id"
        );

        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;

        // Fresh dedup caches simulate a process restart: the DB dedup table
        // still relies on the synthetic id, which must stay identical.
        let restarted_cache = Arc::new(Mutex::new(HashMap::new()));
        handle_ws_text(event_payload, "event", &message_tx, &confirm_tx, &restarted_cache).await;
        let replayed = message_rx
            .try_recv()
            .expect("a fresh cache dispatches the replayed event until DB dedup sees it");
        assert_eq!(
            first.id, replayed.id,
            "the same card event must keep the same synthetic id across restarts"
        );

        let restarted_frame_cache = Arc::new(Mutex::new(HashMap::new()));
        handle_ws_text(
            card_frame_payload,
            "card",
            &message_tx,
            &confirm_tx,
            &restarted_frame_cache,
        )
        .await;
        let replayed_frame = message_rx.try_recv().expect("replayed card frame dispatches");
        assert_eq!(
            first_frame.id, replayed_frame.id,
            "the same card frame must keep the same fallback id across restarts"
        );
    }

    // -- ACK policy (official SDK semantics) ----------------------------------

    #[test]
    fn ack_policy_events_yes_cards_no() {
        assert!(should_ack_data_frame("event"));
        assert!(
            !should_ack_data_frame("card"),
            "official SDKs send no response for CARD frames"
        );
        assert!(
            should_ack_data_frame("other"),
            "unknown types keep the pre-existing ACK"
        );
        assert!(
            !should_ack_data_frame("CARD"),
            "the header value must be compared case-insensitively"
        );
    }

    #[tokio::test]
    async fn ws_text_event_card_action_trigger_routes_to_handler() {
        let (message_tx, mut message_rx) = mpsc::channel(16);
        let (confirm_tx, _confirm_rx) = mpsc::channel(16);
        let dedup_cache = Arc::new(Mutex::new(HashMap::new()));

        // 2.0 delivery: the ids live under `event.context`, not at the top level.
        let payload = r#"{
            "schema": "2.0",
            "header": {
                "event_id": "ev_card_1",
                "event_type": "card.action.trigger"
            },
            "event": {
                "operator": { "open_id": "ou_actor" },
                "action": { "tag": "button", "value": {"action": "chat:help.show"} },
                "context": { "open_message_id": "om_ctx", "open_chat_id": "oc_ctx" }
            }
        }"#;

        let response = handle_ws_text(payload, "event", &message_tx, &confirm_tx, &dedup_cache).await;

        assert_eq!(
            response,
            Some(serde_json::json!({})),
            "a card callback must answer {{}} so Feishu does not time out"
        );
        let msg = message_rx.try_recv().unwrap();
        assert_eq!(msg.chat_id, "oc_ctx", "ids must fall back to event.context");
        assert!(msg.action.is_some(), "the card action must reach the handler");
        assert_eq!(msg.action.unwrap().action, "help.show");
    }

    #[tokio::test]
    async fn card_action_trigger_ack_data_is_base64_empty_object() {
        use super::super::frame::PbFrame;
        let (message_tx, _message_rx) = mpsc::channel(16);
        let (confirm_tx, _confirm_rx) = mpsc::channel(16);
        let dedup_cache = Arc::new(Mutex::new(HashMap::new()));

        let payload = r#"{
            "header": { "event_id": "ev_card_2", "event_type": "card.action.trigger" },
            "event": {
                "operator": { "open_id": "ou_actor" },
                "action": { "tag": "button", "value": {"action": "chat:help.show"} }
            }
        }"#;
        let response = handle_ws_text(payload, "event", &message_tx, &confirm_tx, &dedup_cache).await;

        let frame = PbFrame {
            seq_id: 1,
            log_id: 2,
            service: 1,
            method: METHOD_DATA,
            headers: vec![super::super::frame::PbHeader {
                key: "type".into(),
                value: "event".into(),
            }],
            payload_encoding: String::new(),
            payload_type: String::new(),
            payload: Vec::new(),
            log_id_new: String::new(),
        };
        let body = response.as_ref().map(|value| value.to_string());
        let ack = build_ack_frame(&frame, 0, body.as_deref());
        let payload: serde_json::Value = serde_json::from_slice(&ack.payload).unwrap();
        use base64::Engine as _;
        assert_eq!(
            payload["data"],
            base64::engine::general_purpose::STANDARD.encode("{}"),
            "card ACK data must be base64(\"{{}}\")"
        );
    }

    #[tokio::test]
    async fn ordinary_event_ack_data_stays_null() {
        use super::super::frame::PbFrame;
        let (message_tx, _message_rx) = mpsc::channel(16);
        let (confirm_tx, _confirm_rx) = mpsc::channel(16);
        let dedup_cache = Arc::new(Mutex::new(HashMap::new()));

        let payload = r#"{
            "header": { "event_id": "ev_msg_9", "event_type": "im.message.receive_v1" },
            "event": {
                "sender": {
                    "sender_id": { "open_id": "ou_user1", "user_id": "", "union_id": "" },
                    "sender_type": "user",
                    "tenant_key": "t1"
                },
                "message": {
                    "message_id": "msg_9",
                    "chat_id": "oc_1",
                    "chat_type": "p2p",
                    "message_type": "text",
                    "content": "{\"text\":\"hi\"}"
                }
            }
        }"#;
        let response = handle_ws_text(payload, "event", &message_tx, &confirm_tx, &dedup_cache).await;
        assert!(response.is_none(), "ordinary events carry no body");

        let frame = PbFrame {
            seq_id: 1,
            log_id: 2,
            service: 1,
            method: METHOD_DATA,
            headers: vec![super::super::frame::PbHeader {
                key: "type".into(),
                value: "event".into(),
            }],
            payload_encoding: String::new(),
            payload_type: String::new(),
            payload: Vec::new(),
            log_id_new: String::new(),
        };
        let ack = build_ack_frame(&frame, 0, None);
        let payload: serde_json::Value = serde_json::from_slice(&ack.payload).unwrap();
        assert_eq!(payload["data"], serde_json::Value::Null);
    }

    // -- LarkPlugin constructor ---------------------------------------------

    #[test]
    fn new_plugin_initial_state() {
        let plugin = LarkPlugin::new();
        assert_eq!(plugin.status(), PluginStatus::Created);
        assert!(plugin.bot_info().is_none());
        assert!(plugin.last_error().is_none());
        assert_eq!(plugin.plugin_type(), PluginType::Lark);
        assert_eq!(plugin.active_user_count(), 0);
    }

    #[test]
    fn terminal_ws_error_is_reported_as_error_status() {
        let plugin = LarkPlugin::new();
        assert_eq!(plugin.status(), PluginStatus::Created);

        mark_terminal_error(&plugin.terminal_error, "Lark WS reconnect budget exhausted");

        assert_eq!(
            plugin.status(),
            PluginStatus::Error,
            "a permanently dead WS loop must not keep advertising a live status"
        );
    }
}

#[cfg(test)]
mod bug152_tests {
    use super::*;
    use crate::types::{ChannelCapabilities, capabilities_for_platform};

    #[test]
    fn lark_file_type_mapping_follows_contract() {
        assert_eq!(lark_file_type("pdf"), "pdf");
        assert_eq!(lark_file_type("doc"), "doc");
        assert_eq!(lark_file_type("docx"), "doc");
        assert_eq!(lark_file_type("xls"), "xls");
        assert_eq!(lark_file_type("xlsx"), "xls");
        assert_eq!(lark_file_type("csv"), "xls");
        assert_eq!(lark_file_type("ppt"), "ppt");
        assert_eq!(lark_file_type("pptx"), "ppt");
        assert_eq!(lark_file_type("mp4"), "mp4");
        assert_eq!(lark_file_type("opus"), "opus");
        for ext in ["txt", "md", "json", "zip", "7z", "rar", ""] {
            assert_eq!(lark_file_type(ext), "stream", "ext={ext}");
        }
        assert_eq!(lark_file_type("DOCX"), "doc");
    }

    #[test]
    fn capability_matrix_enables_lark_and_weixin() {
        let enabled = ChannelCapabilities {
            file_send: true,
            image_send: true,
        };
        assert_eq!(capabilities_for_platform(PluginType::Lark), enabled);
        assert_eq!(capabilities_for_platform(PluginType::Weixin), enabled);
        for platform in [
            PluginType::Telegram,
            PluginType::Dingtalk,
            PluginType::Slack,
            PluginType::Discord,
        ] {
            assert_eq!(
                capabilities_for_platform(platform),
                ChannelCapabilities::default(),
                "{platform}"
            );
        }
        assert_eq!(LarkPlugin::new().capabilities(), enabled);
    }
}
