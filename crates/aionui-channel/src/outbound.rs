//! Channel outbound deliveries (BUG-040 / REQ-028 seam).
//!
//! Two responsibilities live here so the inbound relay and the external-turn
//! delivery path share them:
//!
//! * [`OutboundRegistry`] — the per-chat "one delivery at a time" lock. The
//!   inbound relay acquires it for the turn it streams; an external-turn
//!   delivery acquires it before sending and SKIPS when it is held (that turn
//!   is already being delivered by a relay — the BUG-023 double-send guard).
//! * [`deliver_segments`] — the one send primitive: format for the platform,
//!   send each segment in order, retry a failed segment once, warn and move on.
//!   REQ-028 will make both paths pass more than one segment.
//!
//! [`ChannelTurnDelivery`] implements the conversation layer's
//! [`ExternalTurnDeliveryPort`]: it resolves whether a conversation is bound to
//! a channel and, if so, delivers the finished turn to that chat.

use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::time::{Duration, Instant};

use aionui_conversation::turn_delivery::{ExternalTurnDeliveryPort, SendOrigin, TurnOutputDelivery, TurnOutputSegment};
use aionui_db::{IChannelRepository, IConversationRepository};
use async_trait::async_trait;
use dashmap::DashMap;
use tracing::{info, warn};

use crate::attachment::{AttachmentDeliveryTarget, AttachmentResolver, deliver_attachments};
use crate::constants::CHANNEL_PLATFORM_EXTRA_KEY;
use crate::error::ChannelError;
use crate::formatter::format_text_for_platform;
use crate::stream_relay::ChannelSender;
use crate::types::{OutgoingMessageType, PluginType, UnifiedOutgoingMessage};

/// One retry before a failed segment is logged and skipped.
const SEGMENT_RETRY_DELAY: Duration = Duration::from_millis(300);

/// Policy name carried by the BUG-023 P2 ownership-skip logs.
const CHANNEL_SESSION_OWNERSHIP_POLICY: &str = "channel_session_ownership";

/// Suppression window for an identical segment already delivered to the same
/// chat by the same turn. Covers "send succeeded but the response was lost,
/// then the caller retried": the retry lands here and is dropped instead of
/// double-posting to the group. Deliberately short — a user can legitimately
/// ask for the same text twice, and a new turn always gets a fresh key.
const SEGMENT_DEDUP_WINDOW: Duration = Duration::from_secs(2);

/// Entries above this count trigger an opportunistic sweep of expired keys so
/// a long-lived service does not accumulate one timestamp per delivered
/// segment forever.
const SEGMENT_DEDUP_SWEEP_THRESHOLD: usize = 1024;

/// Short-window idempotency for the external-turn send path.
///
/// Keyed by `(owner, chat, turn, text-hash)`: the same text from a *different*
/// turn, or a different text from the same turn, is always delivered.
#[derive(Clone, Default)]
pub struct SegmentDeduper {
    recent: Arc<DashMap<String, Instant>>,
}

impl SegmentDeduper {
    fn key(owner_user_id: &str, chat_id: &str, turn_id: &str, segment_index: u32, text_hash: u64) -> String {
        // `segment_index` is part of the key: two bubbles of one turn may hold
        // identical text and must both be delivered, while a replay of the same
        // bubble keeps its index and is still suppressed.
        format!("{owner_user_id}\u{1f}{chat_id}\u{1f}{turn_id}\u{1f}{segment_index}\u{1f}{text_hash:016x}")
    }

    /// Whether this exact segment was delivered within the dedup window.
    pub fn is_duplicate(
        &self,
        owner_user_id: &str,
        chat_id: &str,
        turn_id: &str,
        segment_index: u32,
        text_hash: u64,
    ) -> bool {
        let key = Self::key(owner_user_id, chat_id, turn_id, segment_index, text_hash);
        match self.recent.get(&key) {
            Some(at) => at.elapsed() < SEGMENT_DEDUP_WINDOW,
            None => false,
        }
    }

    /// Record a successful delivery. Expired entries are swept opportunistically.
    pub fn record(&self, owner_user_id: &str, chat_id: &str, turn_id: &str, segment_index: u32, text_hash: u64) {
        if self.recent.len() > SEGMENT_DEDUP_SWEEP_THRESHOLD {
            self.recent.retain(|_, at| at.elapsed() < SEGMENT_DEDUP_WINDOW);
        }
        self.recent.insert(
            Self::key(owner_user_id, chat_id, turn_id, segment_index, text_hash),
            Instant::now(),
        );
    }
}

fn text_hash(text: &str) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    text.hash(&mut hasher);
    hasher.finish()
}

/// Per-`(owner, plugin, chat)` delivery lock shared by the inbound relay and the
/// external-turn outlet.
#[derive(Clone, Default)]
pub struct OutboundRegistry {
    active: Arc<DashMap<String, ()>>,
}

impl OutboundRegistry {
    fn key(owner_user_id: &str, plugin_id: &str, chat_id: &str) -> String {
        format!("{owner_user_id}\u{1f}{plugin_id}\u{1f}{chat_id}")
    }

    /// Returns a guard when this caller acquired the slot, `None` when another
    /// delivery is already active for the chat. Dropping the guard releases it.
    pub fn try_acquire(&self, owner_user_id: &str, plugin_id: &str, chat_id: &str) -> Option<OutboundGuard> {
        let key = Self::key(owner_user_id, plugin_id, chat_id);
        if self.active.insert(key.clone(), ()).is_some() {
            return None;
        }
        Some(OutboundGuard {
            registry: self.clone(),
            key,
        })
    }
}

/// Releases the registry slot on drop (including early returns and panics).
pub struct OutboundGuard {
    registry: OutboundRegistry,
    key: String,
}

impl Drop for OutboundGuard {
    fn drop(&mut self) {
        self.registry.active.remove(&self.key);
    }
}

fn plugin_type_from_source(source: &str) -> Option<PluginType> {
    match source {
        "telegram" => Some(PluginType::Telegram),
        "lark" => Some(PluginType::Lark),
        "dingtalk" => Some(PluginType::Dingtalk),
        "weixin" => Some(PluginType::Weixin),
        _ => None,
    }
}

fn channel_platform_from_extra(extra: Option<&str>) -> Option<PluginType> {
    let value: serde_json::Value = serde_json::from_str(extra?).ok()?;
    let raw = value.get(CHANNEL_PLATFORM_EXTRA_KEY)?.as_str()?.trim();
    PluginType::from_str_opt(raw)
}

/// Resolve the channel binding of a conversation.
///
/// `source` names the platform for the four original channels. Slack/Discord
/// conversations are stored with `source = "aionui"` (the `ConversationSource`
/// enum has no variants for them) plus a non-empty `channel_chat_id`; for
/// those the platform is recorded in `extra.channel_platform` at creation
/// (BUG-179). Rows without that key (created before BUG-179) cannot be
/// resolved without guessing, so they stay undelivered.
///
/// Team-internal conversations carry no binding (their source is `aionui`/
/// absent, no chat id and no channel platform), which keeps team traffic out
/// of the channel.
pub(crate) fn channel_binding(
    source: Option<&str>,
    channel_chat_id: Option<&str>,
    extra: Option<&str>,
) -> Option<(PluginType, String)> {
    let source = source?;
    let chat_id = channel_chat_id?.trim();
    if chat_id.is_empty() {
        return None;
    }
    let platform = if let Some(platform) = plugin_type_from_source(source) {
        platform
    } else if source == "aionui" {
        channel_platform_from_extra(extra)?
    } else {
        return None;
    };
    Some((platform, chat_id.to_owned()))
}

/// Deterministic request UUID for one outbound segment. Same
/// `(owner, plugin, chat, turn, segment)` always yields the same UUID, so the
/// immediate retry reuses the first request's idempotency key; different turns
/// or segment indexes differ. Formatted as a 36-char UUID string.
fn segment_uuid(owner_user_id: &str, plugin_id: &str, chat_id: &str, turn_id: &str, segment_index: u32) -> String {
    fn fnv1a64(mut hash: u64, bytes: &[u8]) -> u64 {
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x100000001b3);
        }
        hash
    }
    let mut high = 0xcbf29ce484222325u64;
    let mut low = 0x84222325cbf29ce4u64;
    for field in [owner_user_id, plugin_id, chat_id, turn_id] {
        high = fnv1a64(high, field.as_bytes());
        high = fnv1a64(high, &[0x1f]);
        low = fnv1a64(low, field.as_bytes());
        low = fnv1a64(low, &[0x1f]);
    }
    let index = segment_index.to_le_bytes();
    high = fnv1a64(high, &index);
    low = fnv1a64(low, &index);
    format!(
        "{:08x}-{:04x}-4{:03x}-a{:03x}-{:012x}",
        (high >> 32) as u32,
        (high & 0xffff) as u16,
        (high >> 16) & 0x0fff,
        (low >> 48) & 0x0fff,
        low & 0x0000_ffff_ffff_ffff
    )
}

fn segment_message(text: String, uuid: Option<String>) -> UnifiedOutgoingMessage {
    UnifiedOutgoingMessage {
        uuid,
        message_type: OutgoingMessageType::Text,
        text: Some(text),
        parse_mode: None,
        // External event turns are not the user's own question; the
        // Regenerate/Continue/New Session buttons would be meaningless there.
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

/// Where a turn's output is delivered, plus the idempotency state shared by
/// every delivery through this path.
pub struct DeliveryTarget<'a> {
    pub deduper: &'a SegmentDeduper,
    pub owner_user_id: &'a str,
    pub platform: PluginType,
    pub plugin_id: &'a str,
    pub chat_id: &'a str,
    pub turn_id: &'a str,
}

/// Send one turn's segments to a chat, in order.
///
/// One retry per segment for transient provider errors; a segment that still
/// fails is warned and skipped so the remaining segments are not lost. A
/// segment already delivered by this turn within [`SEGMENT_DEDUP_WINDOW`] is
/// skipped with an info log (idempotency for ambiguous retries); the retry
/// path itself is unchanged because a send is only recorded once it succeeds.
pub async fn deliver_segments(
    sender: &dyn ChannelSender,
    target: &DeliveryTarget<'_>,
    segments: &[TurnOutputSegment],
) -> Result<(), ChannelError> {
    let deduper = target.deduper;
    let owner_user_id = target.owner_user_id;
    let platform = target.platform;
    let plugin_id = target.plugin_id;
    let chat_id = target.chat_id;
    let turn_id = target.turn_id;
    let mut last_error: Option<ChannelError> = None;
    for segment in segments {
        let formatted = format_text_for_platform(&segment.text, platform);
        if formatted.trim().is_empty() {
            continue;
        }
        let text_hash = text_hash(&formatted);
        if deduper.is_duplicate(owner_user_id, chat_id, turn_id, segment.index, text_hash) {
            info!(
                plugin_id,
                chat_id,
                turn_id,
                segment_index = segment.index,
                "duplicate channel segment suppressed within dedup window"
            );
            continue;
        }
        let request_uuid = segment_uuid(owner_user_id, plugin_id, chat_id, turn_id, segment.index);
        let send_result = match sender
            .send_message(
                owner_user_id,
                plugin_id,
                chat_id,
                segment_message(formatted.clone(), Some(request_uuid.clone())),
            )
            .await
        {
            Ok(message_id) => Some(message_id),
            Err(first) => {
                warn!(
                    plugin_id,
                    chat_id,
                    segment_index = segment.index,
                    error = %first,
                    "channel segment send failed; retrying once"
                );
                tokio::time::sleep(SEGMENT_RETRY_DELAY).await;
                match sender
                    .send_message(
                        owner_user_id,
                        plugin_id,
                        chat_id,
                        segment_message(formatted, Some(request_uuid)),
                    )
                    .await
                {
                    Ok(message_id) => Some(message_id),
                    Err(second) => {
                        warn!(
                            plugin_id,
                            chat_id,
                            segment_index = segment.index,
                            error = %second,
                            "channel segment send failed after retry; skipping segment"
                        );
                        last_error = Some(second);
                        None
                    }
                }
            }
        };
        if let Some(message_id) = send_result {
            deduper.record(owner_user_id, chat_id, turn_id, segment.index, text_hash);
            info!(
                plugin_id,
                chat_id,
                turn_id,
                segment_index = segment.index,
                message_id = %message_id,
                "channel segment delivered"
            );
        }
    }
    match last_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// BUG-040: delivers externally triggered turns to a channel-bound conversation.
pub struct ChannelTurnDelivery {
    repo: Arc<dyn IConversationRepository>,
    sender: Arc<dyn ChannelSender>,
    registry: OutboundRegistry,
    /// Idempotency for this delivery path. Shared across turns so an ambiguous
    /// retry of the same turn is suppressed; the per-turn key keeps new turns
    /// unaffected.
    deduper: SegmentDeduper,
    /// BUG-152: app-layer path-policy resolver for attachment blocks. `None`
    /// fails attachments closed with a failure notice.
    attachment_resolver: Option<Arc<dyn AttachmentResolver>>,
    /// BUG-023 P2: channel repository used to re-validate that the conversation
    /// is still the current session of its `(platform, chat_id)` chat before
    /// delivering to a chat. `None` fails channel-bound deliveries closed.
    channel_repo: Option<Arc<dyn IChannelRepository>>,
}

impl ChannelTurnDelivery {
    pub fn new(
        repo: Arc<dyn IConversationRepository>,
        sender: Arc<dyn ChannelSender>,
        registry: OutboundRegistry,
    ) -> Self {
        Self {
            repo,
            sender,
            registry,
            deduper: SegmentDeduper::default(),
            attachment_resolver: None,
            channel_repo: None,
        }
    }

    /// Inject the app-layer attachment resolver (BUG-152).
    pub fn with_attachment_resolver(mut self, resolver: Option<Arc<dyn AttachmentResolver>>) -> Self {
        self.attachment_resolver = resolver;
        self
    }

    /// Inject the channel repository for the BUG-023 P2 outbound ownership
    /// re-validation. Without it, channel-bound deliveries are skipped.
    pub fn with_channel_repo(mut self, channel_repo: Arc<dyn IChannelRepository>) -> Self {
        self.channel_repo = Some(channel_repo);
        self
    }
}

#[async_trait]
impl ExternalTurnDeliveryPort for ChannelTurnDelivery {
    async fn deliver_turn_output(&self, delivery: TurnOutputDelivery) {
        // Double insurance (BUG-040/BUG-047): only REST/desktop and external
        // turns are deliverable to a chat. An INBOUND channel turn is streamed
        // by its own relay (sending it here would duplicate the answer), and a
        // team-mailbox wake-up stays internal to the team.
        if !matches!(delivery.origin, SendOrigin::Rest | SendOrigin::External) {
            warn!(
                conversation_id = %delivery.conversation_id,
                turn_id = %delivery.turn_id,
                origin = ?delivery.origin,
                "origin not deliverable to a channel chat; dropping"
            );
            return;
        }
        if delivery.segments.is_empty() && delivery.attachments.is_empty() && delivery.issues.is_empty() {
            return;
        }
        let row = match self.repo.get(&delivery.user_id, &delivery.conversation_id).await {
            Ok(Some(row)) => row,
            Ok(None) => {
                warn!(
                    conversation_id = %delivery.conversation_id,
                    turn_id = %delivery.turn_id,
                    "external turn delivery skipped: conversation not found"
                );
                return;
            }
            Err(error) => {
                warn!(
                    conversation_id = %delivery.conversation_id,
                    turn_id = %delivery.turn_id,
                    error = %error,
                    "external turn delivery skipped: conversation lookup failed"
                );
                return;
            }
        };
        let Some((platform, chat_id)) = channel_binding(
            row.source.as_deref(),
            row.channel_chat_id.as_deref(),
            Some(row.extra.as_str()),
        ) else {
            // Team-internal conversations and unbound app conversations land
            // here. Warn (not debug) so a misconfigured channel binding —
            // including legacy Slack/Discord rows without
            // extra.channel_platform — is visible in production logs (BUG-179).
            warn!(
                conversation_id = %delivery.conversation_id,
                turn_id = %delivery.turn_id,
                source = ?row.source,
                has_channel_chat_id = row.channel_chat_id.as_deref().is_some_and(|v| !v.trim().is_empty()),
                "external turn not delivered: conversation is not channel-bound"
            );
            return;
        };
        let plugin_id = platform.to_string();
        // BUG-023 P2 (strict ownership): a Rest/External turn may only be
        // delivered to a chat when the conversation is STILL the current
        // session of that (owner, platform, chat). Legacy conversations whose
        // session binding was replaced (or never existed) must not post into
        // the group. Archived conversations go through the same check; no
        // platform-user mapping fails closed.
        let Some(channel_repo) = self.channel_repo.as_ref() else {
            warn!(
                conversation_id = %delivery.conversation_id,
                turn_id = %delivery.turn_id,
                plugin_id,
                chat_id,
                policy = CHANNEL_SESSION_OWNERSHIP_POLICY,
                "external turn delivery skipped: channel repository not wired (fail-closed)"
            );
            return;
        };
        match channel_repo
            .session_binding_matches(&delivery.user_id, &plugin_id, &chat_id, &delivery.conversation_id)
            .await
        {
            Ok(true) => {}
            Ok(false) => {
                warn!(
                    conversation_id = %delivery.conversation_id,
                    turn_id = %delivery.turn_id,
                    plugin_id,
                    chat_id,
                    policy = CHANNEL_SESSION_OWNERSHIP_POLICY,
                    "external turn delivery skipped: conversation is not the current session of this chat"
                );
                return;
            }
            Err(error) => {
                warn!(
                    conversation_id = %delivery.conversation_id,
                    turn_id = %delivery.turn_id,
                    plugin_id,
                    chat_id,
                    policy = CHANNEL_SESSION_OWNERSHIP_POLICY,
                    error = %error,
                    "external turn delivery skipped: session ownership lookup failed (fail-closed)"
                );
                return;
            }
        }
        let Some(_guard) = self.registry.try_acquire(&delivery.user_id, &plugin_id, &chat_id) else {
            info!(
                conversation_id = %delivery.conversation_id,
                turn_id = %delivery.turn_id,
                plugin_id,
                chat_id,
                "channel relay is already delivering this chat; skipping external turn"
            );
            return;
        };
        let target = DeliveryTarget {
            deduper: &self.deduper,
            owner_user_id: &delivery.user_id,
            platform,
            plugin_id: &plugin_id,
            chat_id: &chat_id,
            turn_id: &delivery.turn_id,
        };
        match deliver_segments(self.sender.as_ref(), &target, &delivery.segments).await {
            Ok(()) => {}
            Err(error) => warn!(
                conversation_id = %delivery.conversation_id,
                turn_id = %delivery.turn_id,
                plugin_id,
                chat_id,
                error = %error,
                "external turn delivery failed"
            ),
        }

        // BUG-152: order is final text card(s) → file messages → caption cards
        // → notices. Files are sent by `deliver_attachments`; captions/notices
        // follow as extra segments (and a short summary for a silent
        // attachment-only turn).
        if !delivery.attachments.is_empty() || !delivery.issues.is_empty() {
            let attachment_target = AttachmentDeliveryTarget {
                owner_user_id: &delivery.user_id,
                platform,
                plugin_id: &plugin_id,
                chat_id: &chat_id,
                turn_id: &delivery.turn_id,
                conversation_id: &delivery.conversation_id,
            };
            let outcome = deliver_attachments(
                self.sender.as_ref(),
                self.attachment_resolver.as_deref(),
                &attachment_target,
                &delivery.attachments,
                &delivery.issues,
            )
            .await;
            let mut followups: Vec<String> = outcome.captions.clone();
            followups.extend(outcome.notices.iter().cloned());
            if delivery.segments.is_empty() && outcome.captions.is_empty() && outcome.sent > 0 {
                followups.insert(0, format!("已发送文件：{}", outcome.sent_names.join("、")));
            }
            if !followups.is_empty() {
                let start_index = delivery.segments.len() as u32;
                let extra_segments: Vec<TurnOutputSegment> = followups
                    .into_iter()
                    .enumerate()
                    .map(|(offset, text)| TurnOutputSegment {
                        index: start_index + offset as u32,
                        text,
                    })
                    .collect();
                if let Err(error) = deliver_segments(self.sender.as_ref(), &target, &extra_segments).await {
                    warn!(
                        conversation_id = %delivery.conversation_id,
                        turn_id = %delivery.turn_id,
                        plugin_id,
                        chat_id,
                        error = %error,
                        "attachment caption/notice delivery failed"
                    );
                }
            }
            info!(
                conversation_id = %delivery.conversation_id,
                turn_id = %delivery.turn_id,
                plugin_id,
                chat_id,
                segments = delivery.segments.len(),
                attachments = delivery.attachments.len(),
                sent = outcome.sent,
                failed = outcome.failed,
                "external turn delivered to channel"
            );
        } else {
            info!(
                conversation_id = %delivery.conversation_id,
                turn_id = %delivery.turn_id,
                plugin_id,
                chat_id,
                segments = delivery.segments.len(),
                "external turn delivered to channel"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stream_relay::MessageRecorder;
    use aionui_common::now_ms;
    use aionui_db::models::{AssistantSessionRow, AssistantUserRow, ConversationRow};
    use aionui_db::{
        IChannelRepository, ISidebarStore, IUserRepository, SqliteChannelRepository, SqliteConversationRepository,
        SqliteSidebarStore, SqliteUserRepository, init_database_memory,
    };

    fn segment(index: u32, text: &str) -> TurnOutputSegment {
        TurnOutputSegment {
            index,
            text: text.to_owned(),
        }
    }

    #[test]
    fn outbound_registry_is_exclusive_per_chat() {
        let registry = OutboundRegistry::default();
        let guard = registry.try_acquire("user-1", "lark", "oc_1").expect("first acquire");
        assert!(
            registry.try_acquire("user-1", "lark", "oc_1").is_none(),
            "a second delivery for the same chat must be refused"
        );
        assert!(
            registry.try_acquire("user-1", "lark", "oc_2").is_some(),
            "different chats are independent"
        );
        drop(guard);
        assert!(
            registry.try_acquire("user-1", "lark", "oc_1").is_some(),
            "the slot must be released on drop"
        );
    }

    #[test]
    fn channel_binding_requires_platform_and_chat() {
        assert_eq!(
            channel_binding(Some("lark"), Some("oc_1"), None),
            Some((PluginType::Lark, "oc_1".to_owned()))
        );
        assert_eq!(
            channel_binding(
                Some("telegram"),
                Some("chat_9"),
                Some(r#"{"channel_platform":"slack"}"#)
            ),
            Some((PluginType::Telegram, "chat_9".to_owned())),
            "a known source keeps its platform even if extra disagrees"
        );
        assert!(
            channel_binding(Some("aionui"), Some("oc_1"), None).is_none(),
            "app conversations without a channel platform are not channels"
        );
        assert!(
            channel_binding(Some("aionui"), Some("oc_1"), Some("{}")).is_none(),
            "legacy rows without channel_platform stay unresolved"
        );
        assert!(
            channel_binding(Some("aionui"), Some("oc_1"), Some(r#"{"channel_platform":"teams"}"#)).is_none(),
            "unknown platform values are ignored"
        );
        assert!(
            channel_binding(Some("aionui"), Some("oc_1"), Some("not-json")).is_none(),
            "malformed extra is ignored"
        );
        assert!(channel_binding(Some("lark"), None, None).is_none(), "missing chat id");
        assert!(
            channel_binding(Some("lark"), Some("  "), None).is_none(),
            "blank chat id"
        );
        assert!(channel_binding(Some("unknown"), Some("oc_1"), None).is_none());
        assert!(
            channel_binding(None, Some("oc_1"), Some(r#"{"channel_platform":"slack"}"#)).is_none(),
            "team/internal conversations have no source"
        );
    }

    #[test]
    fn channel_binding_resolves_slack_and_discord_from_extra_platform() {
        assert_eq!(
            channel_binding(
                Some("aionui"),
                Some("C123"),
                Some(r#"{"session_mode":"yolo","channel_platform":"slack"}"#)
            ),
            Some((PluginType::Slack, "C123".to_owned()))
        );
        assert_eq!(
            channel_binding(
                Some("aionui"),
                Some(" 987654321 "),
                Some(r#"{"channel_platform":"discord"}"#)
            ),
            Some((PluginType::Discord, "987654321".to_owned()))
        );
        assert!(
            channel_binding(Some("aionui"), None, Some(r#"{"channel_platform":"slack"}"#)).is_none(),
            "a platform without a chat id has no binding"
        );
        assert!(
            channel_binding(Some("aionui"), Some("  "), Some(r#"{"channel_platform":"slack"}"#)).is_none(),
            "a blank chat id has no binding"
        );
    }

    fn target<'a>(deduper: &'a SegmentDeduper, turn_id: &'a str) -> DeliveryTarget<'a> {
        DeliveryTarget {
            deduper,
            owner_user_id: "user-1",
            platform: PluginType::Lark,
            plugin_id: "lark",
            chat_id: "oc_1",
            turn_id,
        }
    }

    #[tokio::test]
    async fn deliver_segments_sends_each_segment_in_order_without_buttons() {
        let sender = Arc::new(MessageRecorder::new());
        let deduper = SegmentDeduper::default();
        deliver_segments(
            sender.as_ref(),
            &target(&deduper, "turn-1"),
            &[segment(0, "first"), segment(1, "second")],
        )
        .await
        .expect("segments delivered");
        let sends = sender.take_sends();
        assert_eq!(sends.len(), 2);
        assert_eq!(sends[0].text.as_deref(), Some("first"));
        assert_eq!(sends[1].text.as_deref(), Some("second"));
        assert!(sends[0].buttons.is_none(), "external turns carry no action buttons");
        assert!(sends[1].buttons.is_none());
    }

    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Sends the first `failures` attempts as transient errors, then succeeds.
    struct FlakySender {
        attempts: AtomicUsize,
        failures: usize,
    }

    impl FlakySender {
        fn new(failures: usize) -> Self {
            Self {
                attempts: AtomicUsize::new(0),
                failures,
            }
        }

        fn attempts(&self) -> usize {
            self.attempts.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl ChannelSender for FlakySender {
        async fn send_message(
            &self,
            _owner_user_id: &str,
            _plugin_id: &str,
            _chat_id: &str,
            _message: UnifiedOutgoingMessage,
        ) -> Result<String, ChannelError> {
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
            if attempt <= self.failures {
                Err(ChannelError::MessageSendFailed("transient failure".into()))
            } else {
                Ok(format!("msg-{attempt}"))
            }
        }

        async fn edit_message(
            &self,
            _owner_user_id: &str,
            _plugin_id: &str,
            _chat_id: &str,
            _message_id: &str,
            _message: UnifiedOutgoingMessage,
        ) -> Result<(), ChannelError> {
            Ok(())
        }
    }

    /// Fails the given 1-based call numbers; records the text of successful calls.
    struct PlannedSender {
        calls: AtomicUsize,
        sends: std::sync::Mutex<Vec<String>>,
        uuids: std::sync::Mutex<Vec<Option<String>>>,
        failing_calls: Vec<usize>,
    }

    impl PlannedSender {
        fn new(failing_calls: Vec<usize>) -> Self {
            Self {
                calls: AtomicUsize::new(0),
                sends: std::sync::Mutex::new(Vec::new()),
                uuids: std::sync::Mutex::new(Vec::new()),
                failing_calls,
            }
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }

        fn sent_texts(&self) -> Vec<String> {
            self.sends.lock().unwrap().clone()
        }

        fn uuids(&self) -> Vec<Option<String>> {
            self.uuids.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl ChannelSender for PlannedSender {
        async fn send_message(
            &self,
            _owner_user_id: &str,
            _plugin_id: &str,
            _chat_id: &str,
            message: UnifiedOutgoingMessage,
        ) -> Result<String, ChannelError> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            self.uuids.lock().unwrap().push(message.uuid.clone());
            if self.failing_calls.contains(&call) {
                Err(ChannelError::MessageSendFailed("planned failure".into()))
            } else {
                self.sends.lock().unwrap().push(message.text.unwrap_or_default());
                Ok(format!("msg-{call}"))
            }
        }

        async fn edit_message(
            &self,
            _owner_user_id: &str,
            _plugin_id: &str,
            _chat_id: &str,
            _message_id: &str,
            _message: UnifiedOutgoingMessage,
        ) -> Result<(), ChannelError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_failed_middle_segment_is_retried_once_then_skipped() {
        // Calls: seg0 ok, seg1 fail, seg1 retry fail, seg2 ok.
        let sender = Arc::new(PlannedSender::new(vec![2, 3]));
        let deduper = SegmentDeduper::default();
        let result = deliver_segments(
            sender.as_ref(),
            &target(&deduper, "turn-1"),
            &[segment(0, "alpha"), segment(1, "beta"), segment(2, "gamma")],
        )
        .await;

        assert!(result.is_err(), "the skipped segment must be reported");
        assert_eq!(sender.sent_texts(), vec!["alpha".to_owned(), "gamma".to_owned()]);
        assert_eq!(sender.calls(), 4, "one retry for the failed segment only");
    }

    #[tokio::test]
    async fn identical_segment_from_the_same_turn_is_sent_once() {
        let sender = Arc::new(MessageRecorder::new());
        let deduper = SegmentDeduper::default();
        let segments = [segment(0, "same body")];
        for _ in 0..2 {
            deliver_segments(sender.as_ref(), &target(&deduper, "turn-1"), &segments)
                .await
                .expect("delivery succeeds");
        }
        assert_eq!(
            sender.take_sends().len(),
            1,
            "the same turn must not post identical text twice"
        );
    }

    #[tokio::test]
    async fn identical_text_at_different_segment_indexes_is_sent_twice() {
        let sender = Arc::new(MessageRecorder::new());
        let deduper = SegmentDeduper::default();
        deliver_segments(
            sender.as_ref(),
            &target(&deduper, "turn-1"),
            &[segment(0, "same body"), segment(1, "same body")],
        )
        .await
        .unwrap();
        assert_eq!(
            sender.take_sends().len(),
            2,
            "two bubbles of one turn may share text; each index is its own message"
        );
    }

    #[tokio::test]
    async fn a_replay_after_the_window_is_delivered_again() {
        let sender = Arc::new(MessageRecorder::new());
        let deduper = SegmentDeduper::default();
        let segments = [segment(0, "same body")];
        deliver_segments(sender.as_ref(), &target(&deduper, "turn-1"), &segments)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(2100)).await;
        deliver_segments(sender.as_ref(), &target(&deduper, "turn-1"), &segments)
            .await
            .unwrap();
        assert_eq!(
            sender.take_sends().len(),
            2,
            "the suppression window is short by design; later deliveries go through"
        );
    }

    #[tokio::test]
    async fn different_segments_from_the_same_turn_are_all_sent() {
        let sender = Arc::new(MessageRecorder::new());
        let deduper = SegmentDeduper::default();
        deliver_segments(sender.as_ref(), &target(&deduper, "turn-1"), &[segment(0, "body A")])
            .await
            .unwrap();
        deliver_segments(sender.as_ref(), &target(&deduper, "turn-1"), &[segment(0, "body B")])
            .await
            .unwrap();
        assert_eq!(sender.take_sends().len(), 2);
    }

    #[tokio::test]
    async fn identical_text_from_a_different_turn_is_sent() {
        let sender = Arc::new(MessageRecorder::new());
        let deduper = SegmentDeduper::default();
        for turn_id in ["turn-1", "turn-2"] {
            deliver_segments(sender.as_ref(), &target(&deduper, turn_id), &[segment(0, "same body")])
                .await
                .unwrap();
        }
        assert_eq!(
            sender.take_sends().len(),
            2,
            "a new turn asking for the same text must still be delivered"
        );
    }

    #[tokio::test]
    async fn failed_segment_is_retried_exactly_once() {
        let sender = Arc::new(FlakySender::new(1));
        let deduper = SegmentDeduper::default();
        deliver_segments(sender.as_ref(), &target(&deduper, "turn-1"), &[segment(0, "retry me")])
            .await
            .expect("the single retry succeeds");
        assert_eq!(sender.attempts(), 2, "one initial attempt plus one retry");

        // The successful retry is recorded, so an ambiguous outer retry of the
        // same turn is suppressed instead of posting a second copy.
        deliver_segments(sender.as_ref(), &target(&deduper, "turn-1"), &[segment(0, "retry me")])
            .await
            .unwrap();
        assert_eq!(sender.attempts(), 2, "the recovered segment must not be re-sent");
    }

    #[tokio::test]
    async fn failed_segment_retry_reuses_same_uuid_and_segments_differ() {
        // Call 1 (alpha first attempt) fails; call 2 (alpha retry) and call 3
        // (beta) succeed; call 4 is the same segment text on a different turn.
        let sender = Arc::new(PlannedSender::new(vec![1]));
        let deduper = SegmentDeduper::default();
        deliver_segments(
            sender.as_ref(),
            &target(&deduper, "turn-1"),
            &[segment(0, "alpha"), segment(1, "beta")],
        )
        .await
        .expect("retry recovers the failed segment");
        deliver_segments(sender.as_ref(), &target(&deduper, "turn-2"), &[segment(0, "alpha")])
            .await
            .expect("a new turn is delivered");

        let uuids = sender.uuids();
        assert_eq!(uuids.len(), 4);
        let first = uuids[0].clone().expect("first attempt must carry a request uuid");
        assert!(!first.is_empty());
        assert_eq!(
            uuids[1].as_deref(),
            Some(first.as_str()),
            "the retry of the same turn/segment must reuse the first uuid"
        );
        assert_ne!(
            uuids[2].as_deref(),
            Some(first.as_str()),
            "a different segment index must get a different uuid"
        );
        assert_ne!(
            uuids[3].as_deref(),
            Some(first.as_str()),
            "a different turn must get a different uuid"
        );
    }

    /// One in-memory DB backing the conversation, channel and sidebar repos
    /// the outbound port needs (BUG-023 P2 ownership check).
    struct OutboundFixture {
        conv: Arc<dyn aionui_db::IConversationRepository>,
        channel: Arc<dyn IChannelRepository>,
        sidebar: Arc<dyn ISidebarStore>,
        user_id: String,
    }

    impl OutboundFixture {
        async fn add_conversation(&self, id: &str, source: Option<&str>, chat: Option<&str>, extra: &str) {
            self.conv
                .create(&ConversationRow {
                    id: id.into(),
                    user_id: self.user_id.clone(),
                    name: "test".into(),
                    r#type: "claude".into(),
                    extra: extra.into(),
                    model: None,
                    status: Some("running".into()),
                    source: source.map(str::to_owned),
                    channel_chat_id: chat.map(str::to_owned),
                    pinned: false,
                    pinned_at: None,
                    created_at: now_ms(),
                    updated_at: now_ms(),
                    project_id: None,
                    folder_id: None,
                    name_source: None,
                })
                .await
                .unwrap();
        }

        /// Seed an authorized platform user on `platform` plus the per-chat
        /// session bound to `conversation_id` (what an inbound message leaves
        /// behind).
        async fn bind_session(&self, platform: &str, platform_user_id: &str, chat_id: &str, conversation_id: &str) {
            let channel_user_id = format!("au-{platform}-{platform_user_id}");
            self.channel
                .create_user(
                    &self.user_id,
                    &AssistantUserRow {
                        id: channel_user_id.clone(),
                        owner_user_id: self.user_id.clone(),
                        platform_user_id: platform_user_id.into(),
                        platform_type: platform.into(),
                        display_name: None,
                        authorized_at: now_ms(),
                        last_active: None,
                        session_id: None,
                    },
                )
                .await
                .unwrap();
            let new_session = AssistantSessionRow {
                id: format!("sess-{platform}-{platform_user_id}-{chat_id}"),
                user_id: channel_user_id.clone(),
                agent_type: "acp".into(),
                conversation_id: Some(conversation_id.to_owned()),
                workspace: None,
                chat_id: Some(chat_id.to_owned()),
                created_at: now_ms(),
                last_activity: now_ms(),
            };
            self.channel
                .get_or_create_session(&self.user_id, &channel_user_id, chat_id, &new_session)
                .await
                .unwrap();
        }

        async fn archive(&self, conversation_id: &str) {
            assert!(
                self.sidebar
                    .set_conversation_archived(&self.user_id, conversation_id, Some(now_ms()))
                    .await
                    .unwrap(),
                "archive must update the conversation row"
            );
        }

        fn channel_repo(&self) -> Arc<dyn IChannelRepository> {
            Arc::clone(&self.channel)
        }

        fn port(&self, sender: Arc<dyn ChannelSender>) -> ChannelTurnDelivery {
            ChannelTurnDelivery::new(Arc::clone(&self.conv), sender, OutboundRegistry::default())
                .with_channel_repo(self.channel_repo())
        }

        fn port_with(&self, sender: Arc<dyn ChannelSender>, registry: OutboundRegistry) -> ChannelTurnDelivery {
            ChannelTurnDelivery::new(Arc::clone(&self.conv), sender, registry).with_channel_repo(self.channel_repo())
        }
    }

    async fn repo_with_conversation(
        id: &str,
        source: Option<&str>,
        chat: Option<&str>,
        extra: &str,
    ) -> OutboundFixture {
        let db = init_database_memory().await.unwrap();
        let users = SqliteUserRepository::new(db.pool().clone());
        let user = users.create_user("user-1", "hash").await.unwrap();
        let fixture = OutboundFixture {
            conv: Arc::new(SqliteConversationRepository::new(db.pool().clone())),
            channel: Arc::new(SqliteChannelRepository::new(db.pool().clone())),
            sidebar: Arc::new(SqliteSidebarStore::new(db.pool().clone())),
            user_id: user.id,
        };
        fixture.add_conversation(id, source, chat, extra).await;
        fixture
    }

    fn delivery(user_id: &str, conversation_id: &str) -> TurnOutputDelivery {
        TurnOutputDelivery {
            conversation_id: conversation_id.into(),
            user_id: user_id.into(),
            turn_id: "turn-1".into(),
            msg_id: "msg-1".into(),
            origin: SendOrigin::External,
            segments: vec![segment(0, "report body")],
            attachments: Vec::new(),
            issues: Vec::new(),
        }
    }

    // BUG-040 hard requirement: an External turn on a team-internal (unbound)
    // conversation must NOT reach any channel.
    #[tokio::test]
    async fn external_turn_on_unbound_conversation_delivers_nothing() {
        let fx = repo_with_conversation("conv-team", Some("aionui"), None, "{}").await;
        let sender = Arc::new(MessageRecorder::new());
        let port = ChannelTurnDelivery::new(
            Arc::clone(&fx.conv),
            sender.clone() as Arc<dyn ChannelSender>,
            OutboundRegistry::default(),
        );
        port.deliver_turn_output(delivery(&fx.user_id, "conv-team")).await;
        assert!(
            sender.take_sends().is_empty(),
            "a team-internal conversation must never be delivered to a channel"
        );
    }

    // BUG-040 hard requirement: the team communication path goes through
    // session-message with origin=External. A team-owned conversation (teamId in
    // `extra`, no channel binding) must be filtered out — team traffic must not
    // leak into Feishu just because the origin says "external".
    #[tokio::test]
    async fn external_team_session_message_is_not_delivered_to_a_channel() {
        let fx = repo_with_conversation(
            "conv-team-session",
            None,
            None,
            r#"{"teamId":"team-1","slot_id":"slot-1"}"#,
        )
        .await;
        let sender = Arc::new(MessageRecorder::new());
        let port = ChannelTurnDelivery::new(
            Arc::clone(&fx.conv),
            sender.clone() as Arc<dyn ChannelSender>,
            OutboundRegistry::default(),
        );
        port.deliver_turn_output(delivery(&fx.user_id, "conv-team-session"))
            .await;
        assert!(
            sender.take_sends().is_empty(),
            "External + team-owned conversation (no channel binding) must deliver 0 times"
        );
    }

    // The report conversation: bound to Lark → exactly one delivery.
    #[tokio::test]
    async fn external_turn_on_bound_conversation_delivers_once() {
        let fx = repo_with_conversation("conv-report", Some("lark"), Some("oc_1"), "{}").await;
        fx.bind_session("lark", "ou_1", "oc_1", "conv-report").await;
        let sender = Arc::new(MessageRecorder::new());
        let port = fx.port(sender.clone() as Arc<dyn ChannelSender>);
        port.deliver_turn_output(delivery(&fx.user_id, "conv-report")).await;
        let sends = sender.take_sends();
        assert_eq!(sends.len(), 1, "one turn → one message");
        assert_eq!(sends[0].text.as_deref(), Some("report body"));
    }

    // BUG-047 double insurance: the port itself refuses an INBOUND channel
    // turn, even if a future caller bypassed the relay gate — its own relay
    // already streams that answer.
    #[tokio::test]
    async fn inbound_channel_delivery_is_dropped_by_the_port() {
        let fx = repo_with_conversation("conv-report", Some("lark"), Some("oc_1"), "{}").await;
        let sender = Arc::new(MessageRecorder::new());
        let port = ChannelTurnDelivery::new(
            Arc::clone(&fx.conv),
            sender.clone() as Arc<dyn ChannelSender>,
            OutboundRegistry::default(),
        );
        let mut inbound = delivery(&fx.user_id, "conv-report");
        inbound.origin = SendOrigin::ChannelInbound;
        port.deliver_turn_output(inbound).await;
        assert!(
            sender.take_sends().is_empty(),
            "an inbound channel turn is delivered by its relay, never this port"
        );
    }

    // A team-mailbox wake-up is internal team traffic: it must not leak into a
    // chat even when the conversation happens to be channel-bound.
    #[tokio::test]
    async fn team_mailbox_delivery_is_dropped_by_the_port() {
        let fx = repo_with_conversation("conv-report", Some("lark"), Some("oc_1"), "{}").await;
        let sender = Arc::new(MessageRecorder::new());
        let port = ChannelTurnDelivery::new(
            Arc::clone(&fx.conv),
            sender.clone() as Arc<dyn ChannelSender>,
            OutboundRegistry::default(),
        );
        let mut mailbox = delivery(&fx.user_id, "conv-report");
        mailbox.origin = SendOrigin::TeamMailbox;
        port.deliver_turn_output(mailbox).await;
        assert!(
            sender.take_sends().is_empty(),
            "a team-mailbox turn must stay inside the team"
        );
    }

    // BUG-047: a desktop (REST) turn on a channel-bound conversation now
    // reaches the IM chat — that is the point of the fix, and the binding
    // check above is what keeps it confined to bound conversations.
    #[tokio::test]
    async fn rest_turn_on_bound_conversation_delivers_once() {
        let fx = repo_with_conversation("conv-report", Some("lark"), Some("oc_1"), "{}").await;
        fx.bind_session("lark", "ou_1", "oc_1", "conv-report").await;
        let sender = Arc::new(MessageRecorder::new());
        let port = fx.port(sender.clone() as Arc<dyn ChannelSender>);
        let mut rest = delivery(&fx.user_id, "conv-report");
        rest.origin = SendOrigin::Rest;
        port.deliver_turn_output(rest).await;
        let sends = sender.take_sends();
        assert_eq!(sends.len(), 1, "one REST turn → one channel message");
        assert_eq!(sends[0].text.as_deref(), Some("report body"));
    }

    // BUG-047 hard requirement: a REST turn on an unbound conversation still
    // delivers nothing — the binding check, not the origin gate, is the
    // security boundary.
    #[tokio::test]
    async fn rest_turn_on_unbound_conversation_delivers_nothing() {
        let fx = repo_with_conversation("conv-team", Some("aionui"), None, "{}").await;
        let sender = Arc::new(MessageRecorder::new());
        let port = ChannelTurnDelivery::new(
            Arc::clone(&fx.conv),
            sender.clone() as Arc<dyn ChannelSender>,
            OutboundRegistry::default(),
        );
        let mut rest = delivery(&fx.user_id, "conv-team");
        rest.origin = SendOrigin::Rest;
        port.deliver_turn_output(rest).await;
        assert!(
            sender.take_sends().is_empty(),
            "an unbound conversation must never reach a channel"
        );
    }

    // ── BUG-179: Slack/Discord channel conversations use extra.channel_platform ──

    #[derive(Default)]
    struct RoutingRecorder {
        sends: std::sync::Mutex<Vec<(String, String, String)>>,
    }

    impl RoutingRecorder {
        fn sends(&self) -> Vec<(String, String, String)> {
            self.sends.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl ChannelSender for RoutingRecorder {
        async fn send_message(
            &self,
            _owner_user_id: &str,
            plugin_id: &str,
            chat_id: &str,
            message: UnifiedOutgoingMessage,
        ) -> Result<String, ChannelError> {
            self.sends.lock().unwrap().push((
                plugin_id.to_owned(),
                chat_id.to_owned(),
                message.text.unwrap_or_default(),
            ));
            Ok("msg-1".into())
        }

        async fn edit_message(
            &self,
            _owner_user_id: &str,
            _plugin_id: &str,
            _chat_id: &str,
            _message_id: &str,
            _message: UnifiedOutgoingMessage,
        ) -> Result<(), ChannelError> {
            Ok(())
        }
    }

    async fn deliver_slack_or_discord(
        conversation_id: &str,
        platform: &str,
        chat_id: &str,
        origin: SendOrigin,
    ) -> Vec<(String, String, String)> {
        let extra = format!(r#"{{"session_mode":"yolo","channel_platform":"{platform}"}}"#);
        let fx = repo_with_conversation(conversation_id, Some("aionui"), Some(chat_id), &extra).await;
        fx.bind_session(platform, "ou_1", chat_id, conversation_id).await;
        let sender = Arc::new(RoutingRecorder::default());
        let port = fx.port(sender.clone() as Arc<dyn ChannelSender>);
        let mut d = delivery(&fx.user_id, conversation_id);
        d.origin = origin;
        port.deliver_turn_output(d).await;
        sender.sends()
    }

    #[tokio::test]
    async fn slack_channel_external_turn_delivers_to_slack() {
        let sends = deliver_slack_or_discord("conv-slack-ext", "slack", "C123", SendOrigin::External).await;
        assert_eq!(
            sends,
            vec![("slack".to_owned(), "C123".to_owned(), "report body".to_owned())]
        );
    }

    #[tokio::test]
    async fn slack_channel_rest_turn_delivers_to_slack() {
        let sends = deliver_slack_or_discord("conv-slack-rest", "slack", "C456", SendOrigin::Rest).await;
        assert_eq!(
            sends,
            vec![("slack".to_owned(), "C456".to_owned(), "report body".to_owned())]
        );
    }

    #[tokio::test]
    async fn discord_channel_external_turn_delivers_to_discord() {
        let sends = deliver_slack_or_discord("conv-discord-ext", "discord", "987654321", SendOrigin::External).await;
        assert_eq!(
            sends,
            vec![("discord".to_owned(), "987654321".to_owned(), "report body".to_owned())]
        );
    }

    #[tokio::test]
    async fn discord_channel_rest_turn_delivers_to_discord() {
        let sends = deliver_slack_or_discord("conv-discord-rest", "discord", "555555555", SendOrigin::Rest).await;
        assert_eq!(
            sends,
            vec![("discord".to_owned(), "555555555".to_owned(), "report body".to_owned())]
        );
    }

    // Old Slack/Discord rows created before BUG-179 have no
    // extra.channel_platform; the platform cannot be inferred from
    // source=aionui, so delivery stays off rather than guessing.
    #[tokio::test]
    async fn legacy_aionui_channel_row_without_platform_stays_undelivered() {
        let fx = repo_with_conversation("conv-legacy-slack", Some("aionui"), Some("C123"), "{}").await;
        let sender = Arc::new(RoutingRecorder::default());
        let port = ChannelTurnDelivery::new(
            Arc::clone(&fx.conv),
            sender.clone() as Arc<dyn ChannelSender>,
            OutboundRegistry::default(),
        );
        port.deliver_turn_output(delivery(&fx.user_id, "conv-legacy-slack"))
            .await;
        assert!(
            sender.sends().is_empty(),
            "without extra.channel_platform the binding must not guess a platform"
        );
    }

    // BUG-040 double-delivery regression at the channel seam: while an inbound
    // relay holds the chat, the external outlet must skip (the relay is already
    // delivering), so the chat receives exactly one message.
    #[tokio::test]
    async fn external_turn_is_skipped_while_a_relay_holds_the_chat() {
        let fx = repo_with_conversation("conv-report", Some("lark"), Some("oc_1"), "{}").await;
        fx.bind_session("lark", "ou_1", "oc_1", "conv-report").await;
        let sender = Arc::new(MessageRecorder::new());
        let registry = OutboundRegistry::default();
        let relay_guard = registry
            .try_acquire(&fx.user_id, "lark", "oc_1")
            .expect("inbound relay acquired");
        let port = fx.port_with(sender.clone() as Arc<dyn ChannelSender>, registry.clone());
        port.deliver_turn_output(delivery(&fx.user_id, "conv-report")).await;
        assert!(
            sender.take_sends().is_empty(),
            "the outlet must not double-deliver while a relay owns the chat"
        );
        drop(relay_guard);
        port.deliver_turn_output(delivery(&fx.user_id, "conv-report")).await;
        assert_eq!(
            sender.take_sends().len(),
            1,
            "after the relay releases, the outlet delivers once"
        );
    }

    // ── BUG-152: attachment delivery through the external-turn outlet ──

    #[derive(Default)]
    struct AttachmentOrderRecorder {
        calls: std::sync::Mutex<Vec<(String, String)>>,
    }

    impl AttachmentOrderRecorder {
        fn calls(&self) -> Vec<(String, String)> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[async_trait::async_trait]
    impl ChannelSender for AttachmentOrderRecorder {
        async fn send_message(
            &self,
            _owner: &str,
            _plugin: &str,
            _chat: &str,
            message: UnifiedOutgoingMessage,
        ) -> Result<String, ChannelError> {
            self.calls.lock().unwrap().push((
                "send".into(),
                format!(
                    "{}|{}",
                    message.text.unwrap_or_default(),
                    message.uuid.unwrap_or_default()
                ),
            ));
            Ok("msg-send".into())
        }

        async fn edit_message(
            &self,
            _owner: &str,
            _plugin: &str,
            _chat: &str,
            _message_id: &str,
            _message: UnifiedOutgoingMessage,
        ) -> Result<(), ChannelError> {
            Ok(())
        }

        fn capabilities(&self, _owner: &str, _plugin: &str) -> crate::types::ChannelCapabilities {
            crate::types::ChannelCapabilities {
                file_send: true,
                image_send: true,
            }
        }

        async fn send_file(
            &self,
            _owner: &str,
            _plugin: &str,
            _chat: &str,
            file: &crate::types::OutboundAttachment,
            uuid: Option<&str>,
        ) -> Result<String, ChannelError> {
            self.calls.lock().unwrap().push((
                "file".into(),
                format!("{}|{}|{}", file.file_name, file.bytes.len(), uuid.unwrap_or("")),
            ));
            Ok("msg-file".into())
        }
    }

    struct FixedResolver {
        result: Result<crate::types::OutboundAttachment, crate::attachment::AttachmentError>,
    }

    #[async_trait::async_trait]
    impl crate::attachment::AttachmentResolver for FixedResolver {
        async fn resolve(
            &self,
            _user_id: &str,
            _conversation_id: &str,
            block: &aionui_common::channel_send::ChannelSendBlock,
        ) -> Result<crate::types::OutboundAttachment, crate::attachment::AttachmentError> {
            self.result.clone().map(|mut attachment| {
                if let Some(name) = &block.file_name {
                    attachment.file_name = name.clone();
                }
                attachment
            })
        }
    }

    fn attachment_block(caption: Option<&str>) -> aionui_common::channel_send::ChannelSendBlock {
        aionui_common::channel_send::ChannelSendBlock {
            kind: aionui_common::channel_send::ChannelSendKind::File,
            path: "out/a.pdf".into(),
            file_name: Some("report.pdf".into()),
            caption: caption.map(str::to_owned),
        }
    }

    fn ok_resolver() -> Arc<dyn crate::attachment::AttachmentResolver> {
        Arc::new(FixedResolver {
            result: Ok(crate::types::OutboundAttachment {
                file_name: "report.pdf".into(),
                media_kind: crate::types::MediaKind::File,
                bytes: vec![1, 2, 3],
            }),
        })
    }

    #[tokio::test]
    async fn external_turn_sends_text_then_file_then_caption() {
        let fx = repo_with_conversation("conv-lark", Some("lark"), Some("oc_1"), "{}").await;
        fx.bind_session("lark", "ou_1", "oc_1", "conv-lark").await;
        let sender = Arc::new(AttachmentOrderRecorder::default());
        let port = fx
            .port(sender.clone() as Arc<dyn ChannelSender>)
            .with_attachment_resolver(Some(ok_resolver()));
        let mut d = delivery(&fx.user_id, "conv-lark");
        d.attachments = vec![attachment_block(Some("周报"))];
        port.deliver_turn_output(d).await;

        let calls = sender.calls();
        assert!(calls.iter().all(|(_, detail)| !detail.contains("AIONUI_CHANNEL_SEND")));
        let text_at = calls
            .iter()
            .position(|(kind, detail)| kind == "send" && detail.starts_with("report body|"))
            .expect("text segment sent");
        let file_at = calls.iter().position(|(kind, _)| kind == "file").expect("file sent");
        let caption_at = calls
            .iter()
            .position(|(kind, detail)| kind == "send" && detail.starts_with("周报|"))
            .expect("caption sent");
        assert!(text_at < file_at, "final text before file: {calls:?}");
        assert!(file_at < caption_at, "file before caption: {calls:?}");
        let file_detail = &calls[file_at].1;
        let uuid = file_detail.split('|').nth(2).unwrap();
        assert_eq!(uuid.len(), 36, "uuid: {uuid}");
    }

    #[tokio::test]
    async fn attachment_only_external_turn_still_delivers_with_summary() {
        let fx = repo_with_conversation("conv-lark-only", Some("lark"), Some("oc_1"), "{}").await;
        fx.bind_session("lark", "ou_1", "oc_1", "conv-lark-only").await;
        let sender = Arc::new(AttachmentOrderRecorder::default());
        let port = fx
            .port(sender.clone() as Arc<dyn ChannelSender>)
            .with_attachment_resolver(Some(ok_resolver()));
        let mut d = delivery(&fx.user_id, "conv-lark-only");
        d.segments = Vec::new();
        d.attachments = vec![attachment_block(None)];
        port.deliver_turn_output(d).await;

        let calls = sender.calls();
        assert_eq!(
            calls.iter().filter(|(kind, _)| kind == "file").count(),
            1,
            "attachment-only turn must still send the file: {calls:?}"
        );
        assert!(
            calls
                .iter()
                .any(|(kind, detail)| kind == "send" && detail.starts_with("已发送文件：report.pdf|")),
            "silent attachment-only turn gets a short summary: {calls:?}"
        );
    }

    #[tokio::test]
    async fn unsupported_channel_with_attachment_only_turn_emits_notice() {
        let fx = repo_with_conversation("conv-tg", Some("telegram"), Some("chat_9"), "{}").await;
        fx.bind_session("telegram", "ou_1", "chat_9", "conv-tg").await;
        let sender = Arc::new(MessageRecorder::new());
        let port = fx
            .port(sender.clone() as Arc<dyn ChannelSender>)
            .with_attachment_resolver(Some(ok_resolver()));
        let mut d = delivery(&fx.user_id, "conv-tg");
        d.segments = Vec::new();
        d.attachments = vec![attachment_block(None)];
        port.deliver_turn_output(d).await;

        let sends = sender.take_sends();
        assert!(
            sends.iter().any(|m| m
                .text
                .as_deref()
                .is_some_and(|t| t.contains("当前渠道暂不支持发送文件：report.pdf"))),
            "expected unsupported notice even with empty segments: {sends:?}"
        );
        for message in sends {
            let text = message.text.unwrap_or_default();
            assert!(!text.contains("AIONUI_CHANNEL_SEND"), "{text}");
        }
    }

    #[tokio::test]
    async fn inbound_origin_attachments_never_reach_the_chat() {
        let fx = repo_with_conversation("conv-lark-inbound", Some("lark"), Some("oc_1"), "{}").await;
        let sender = Arc::new(AttachmentOrderRecorder::default());
        let port = ChannelTurnDelivery::new(
            Arc::clone(&fx.conv),
            sender.clone() as Arc<dyn ChannelSender>,
            OutboundRegistry::default(),
        )
        .with_attachment_resolver(Some(ok_resolver()));
        let mut d = delivery(&fx.user_id, "conv-lark-inbound");
        d.origin = SendOrigin::ChannelInbound;
        d.attachments = vec![attachment_block(None)];
        port.deliver_turn_output(d).await;
        assert!(sender.calls().is_empty(), "inbound origin must not deliver attachments");
    }

    #[tokio::test]
    async fn external_turn_issues_emit_format_notice() {
        let fx = repo_with_conversation("conv-lark-issues", Some("lark"), Some("oc_1"), "{}").await;
        fx.bind_session("lark", "ou_1", "oc_1", "conv-lark-issues").await;
        let sender = Arc::new(MessageRecorder::new());
        let port = fx.port(sender.clone() as Arc<dyn ChannelSender>);
        let mut d = delivery(&fx.user_id, "conv-lark-issues");
        d.segments = Vec::new();
        d.attachments = Vec::new();
        d.issues = vec![aionui_common::channel_send::ChannelSendIssue::InvalidJson];
        port.deliver_turn_output(d).await;
        let sends = sender.take_sends();
        assert!(
            sends
                .iter()
                .any(|m| m.text.as_deref() == Some("⚠️ 附件发送指令格式有误，未发送")),
            "issue-only Rest/External turn must emit the format notice: {sends:?}"
        );

        // With a text segment, the notice follows the final text.
        let fx = repo_with_conversation("conv-lark-issues2", Some("lark"), Some("oc_1"), "{}").await;
        fx.bind_session("lark", "ou_1", "oc_1", "conv-lark-issues2").await;
        let sender = Arc::new(MessageRecorder::new());
        let port = fx.port(sender.clone() as Arc<dyn ChannelSender>);
        let mut d = delivery(&fx.user_id, "conv-lark-issues2");
        d.issues = vec![aionui_common::channel_send::ChannelSendIssue::Unclosed];
        port.deliver_turn_output(d).await;
        let sends = sender.take_sends();
        assert_eq!(sends.len(), 2, "text then notice: {sends:?}");
        assert_eq!(sends[0].text.as_deref(), Some("report body"));
        assert_eq!(sends[1].text.as_deref(), Some("⚠️ 附件发送指令格式有误，未发送"));
    }

    // ── BUG-023 P2: strict session-ownership re-validation before delivery ──

    // The legacy rows: lark/chat flagged on the conversation, but no session
    // currently points at it. External/Rest turns must not post into the group.
    #[tokio::test]
    async fn legacy_unbound_channel_conversation_is_not_delivered() {
        let fx = repo_with_conversation("conv-legacy-lark", Some("lark"), Some("oc_1"), "{}").await;
        let sender = Arc::new(MessageRecorder::new());
        let port = fx.port(sender.clone() as Arc<dyn ChannelSender>);
        port.deliver_turn_output(delivery(&fx.user_id, "conv-legacy-lark"))
            .await;
        assert!(
            sender.take_sends().is_empty(),
            "a channel-bound conversation with no current session binding must not deliver"
        );
    }

    // The chat's current session points at ANOTHER conversation: the stale
    // conversation must not deliver into that chat.
    #[tokio::test]
    async fn session_bound_to_another_conversation_blocks_delivery() {
        let fx = repo_with_conversation("conv-old", Some("lark"), Some("oc_1"), "{}").await;
        fx.add_conversation("conv-current", Some("lark"), Some("oc_1"), "{}")
            .await;
        fx.bind_session("lark", "ou_1", "oc_1", "conv-current").await;
        let sender = Arc::new(MessageRecorder::new());
        let port = fx.port(sender.clone() as Arc<dyn ChannelSender>);
        port.deliver_turn_output(delivery(&fx.user_id, "conv-old")).await;
        assert!(
            sender.take_sends().is_empty(),
            "a conversation that is no longer the chat's current session must not deliver"
        );
    }

    // No authorized platform-user mapping for this platform: fail closed even
    // when a session row exists under another platform.
    #[tokio::test]
    async fn missing_platform_user_mapping_fails_closed() {
        let fx = repo_with_conversation("conv-report", Some("lark"), Some("oc_1"), "{}").await;
        // A session exists for this chat/conversation, but under telegram only.
        fx.bind_session("telegram", "ou_1", "oc_1", "conv-report").await;
        let sender = Arc::new(MessageRecorder::new());
        let port = fx.port(sender.clone() as Arc<dyn ChannelSender>);
        port.deliver_turn_output(delivery(&fx.user_id, "conv-report")).await;
        assert!(
            sender.take_sends().is_empty(),
            "a session under a different platform must not authorize this platform's delivery"
        );
    }

    // Without the channel repository wired, the ownership check cannot run —
    // fail closed rather than skipping the security boundary.
    #[tokio::test]
    async fn delivery_without_channel_repo_fails_closed() {
        let fx = repo_with_conversation("conv-report", Some("lark"), Some("oc_1"), "{}").await;
        fx.bind_session("lark", "ou_1", "oc_1", "conv-report").await;
        let sender = Arc::new(MessageRecorder::new());
        let port = ChannelTurnDelivery::new(
            Arc::clone(&fx.conv),
            sender.clone() as Arc<dyn ChannelSender>,
            OutboundRegistry::default(),
        );
        port.deliver_turn_output(delivery(&fx.user_id, "conv-report")).await;
        assert!(
            sender.take_sends().is_empty(),
            "an unwired channel repo must fail closed"
        );
    }

    // Archived conversations go through the same ownership check: no automatic
    // allow (archived without a binding is blocked) and no automatic block
    // (archived with a live session binding still delivers).
    #[tokio::test]
    async fn archived_conversation_uses_the_same_ownership_check() {
        let fx = repo_with_conversation("conv-archived", Some("lark"), Some("oc_1"), "{}").await;
        fx.archive("conv-archived").await;

        let sender = Arc::new(MessageRecorder::new());
        let port = fx.port(sender.clone() as Arc<dyn ChannelSender>);
        port.deliver_turn_output(delivery(&fx.user_id, "conv-archived")).await;
        assert!(
            sender.take_sends().is_empty(),
            "an archived conversation without a session binding must not deliver"
        );

        fx.bind_session("lark", "ou_1", "oc_1", "conv-archived").await;
        let sender = Arc::new(MessageRecorder::new());
        let port = fx.port(sender.clone() as Arc<dyn ChannelSender>);
        port.deliver_turn_output(delivery(&fx.user_id, "conv-archived")).await;
        assert_eq!(
            sender.take_sends().len(),
            1,
            "an archived conversation with the matching session binding still delivers"
        );
    }
}
