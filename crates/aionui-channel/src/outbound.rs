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

use std::sync::Arc;
use std::time::Duration;

use aionui_conversation::turn_delivery::{ExternalTurnDeliveryPort, SendOrigin, TurnOutputDelivery, TurnOutputSegment};
use aionui_db::IConversationRepository;
use async_trait::async_trait;
use dashmap::DashMap;
use tracing::{debug, info, warn};

use crate::error::ChannelError;
use crate::formatter::format_text_for_platform;
use crate::stream_relay::ChannelSender;
use crate::types::{OutgoingMessageType, PluginType, UnifiedOutgoingMessage};

/// One retry before a failed segment is logged and skipped.
const SEGMENT_RETRY_DELAY: Duration = Duration::from_millis(300);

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

/// Resolve the channel binding of a conversation.
///
/// The binding is persisted on the conversation row: `source` names the
/// platform and `channel_chat_id` the chat. Team-internal conversations carry
/// no channel binding (their source is `aionui`/absent), which is what keeps
/// team traffic out of the channel — deliberately explicit so the rule is
/// testable instead of an implicit "source check".
pub(crate) fn channel_binding(source: Option<&str>, channel_chat_id: Option<&str>) -> Option<(PluginType, String)> {
    let platform = match source? {
        "telegram" => PluginType::Telegram,
        "lark" => PluginType::Lark,
        "dingtalk" => PluginType::Dingtalk,
        "weixin" => PluginType::Weixin,
        // `aionui`, team conversations and unknown sources are not channels.
        _ => return None,
    };
    let chat_id = channel_chat_id?.trim();
    if chat_id.is_empty() {
        return None;
    }
    Some((platform, chat_id.to_owned()))
}

fn segment_message(text: String) -> UnifiedOutgoingMessage {
    UnifiedOutgoingMessage {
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

/// Send one turn's segments to a chat, in order.
///
/// One retry per segment for transient provider errors; a segment that still
/// fails is warned and skipped so the remaining segments are not lost.
pub async fn deliver_segments(
    sender: &dyn ChannelSender,
    owner_user_id: &str,
    platform: PluginType,
    plugin_id: &str,
    chat_id: &str,
    segments: &[TurnOutputSegment],
) -> Result<(), ChannelError> {
    let mut last_error: Option<ChannelError> = None;
    for segment in segments {
        let formatted = format_text_for_platform(&segment.text, platform);
        if formatted.trim().is_empty() {
            continue;
        }
        if let Err(first) = sender
            .send_message(owner_user_id, plugin_id, chat_id, segment_message(formatted.clone()))
            .await
        {
            warn!(
                plugin_id,
                chat_id,
                segment_index = segment.index,
                error = %first,
                "channel segment send failed; retrying once"
            );
            tokio::time::sleep(SEGMENT_RETRY_DELAY).await;
            match sender
                .send_message(owner_user_id, plugin_id, chat_id, segment_message(formatted))
                .await
            {
                Ok(_) => {}
                Err(second) => {
                    warn!(
                        plugin_id,
                        chat_id,
                        segment_index = segment.index,
                        error = %second,
                        "channel segment send failed after retry; skipping segment"
                    );
                    last_error = Some(second);
                }
            }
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
}

impl ChannelTurnDelivery {
    pub fn new(
        repo: Arc<dyn IConversationRepository>,
        sender: Arc<dyn ChannelSender>,
        registry: OutboundRegistry,
    ) -> Self {
        Self { repo, sender, registry }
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
        if delivery.segments.is_empty() {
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
        let Some((platform, chat_id)) = channel_binding(row.source.as_deref(), row.channel_chat_id.as_deref()) else {
            // Team-internal conversations live here: no channel binding, so
            // their traffic must never reach an IM chat. Normal cross-session
            // traffic between app conversations also lands here — debug, not
            // info, so production logs stay quiet.
            debug!(
                conversation_id = %delivery.conversation_id,
                turn_id = %delivery.turn_id,
                source = ?row.source,
                "external turn not delivered: conversation is not channel-bound"
            );
            return;
        };
        let plugin_id = platform.to_string();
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
        match deliver_segments(
            self.sender.as_ref(),
            &delivery.user_id,
            platform,
            &plugin_id,
            &chat_id,
            &delivery.segments,
        )
        .await
        {
            Ok(()) => info!(
                conversation_id = %delivery.conversation_id,
                turn_id = %delivery.turn_id,
                plugin_id,
                chat_id,
                segments = delivery.segments.len(),
                "external turn delivered to channel"
            ),
            Err(error) => warn!(
                conversation_id = %delivery.conversation_id,
                turn_id = %delivery.turn_id,
                plugin_id,
                chat_id,
                error = %error,
                "external turn delivery failed"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stream_relay::MessageRecorder;
    use aionui_common::now_ms;
    use aionui_db::models::ConversationRow;
    use aionui_db::{IUserRepository, SqliteConversationRepository, SqliteUserRepository, init_database_memory};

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
            channel_binding(Some("lark"), Some("oc_1")),
            Some((PluginType::Lark, "oc_1".to_owned()))
        );
        assert!(
            channel_binding(Some("aionui"), Some("oc_1")).is_none(),
            "app conversations are not channels"
        );
        assert!(
            channel_binding(None, Some("oc_1")).is_none(),
            "team/internal conversations have no source"
        );
        assert!(channel_binding(Some("lark"), None).is_none(), "missing chat id");
        assert!(channel_binding(Some("lark"), Some("  ")).is_none(), "blank chat id");
        assert!(channel_binding(Some("unknown"), Some("oc_1")).is_none());
    }

    #[tokio::test]
    async fn deliver_segments_sends_each_segment_in_order_without_buttons() {
        let sender = Arc::new(MessageRecorder::new());
        deliver_segments(
            sender.as_ref(),
            "user-1",
            PluginType::Lark,
            "lark",
            "oc_1",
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

    async fn repo_with_conversation(
        id: &str,
        source: Option<&str>,
        chat: Option<&str>,
        extra: &str,
    ) -> (Arc<SqliteConversationRepository>, String) {
        let db = init_database_memory().await.unwrap();
        let users = SqliteUserRepository::new(db.pool().clone());
        let user = users.create_user("user-1", "hash").await.unwrap();
        let repo = Arc::new(SqliteConversationRepository::new(db.pool().clone()));
        repo.create(&ConversationRow {
            id: id.into(),
            user_id: user.id.clone(),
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
        (repo, user.id)
    }

    fn delivery(user_id: &str, conversation_id: &str) -> TurnOutputDelivery {
        TurnOutputDelivery {
            conversation_id: conversation_id.into(),
            user_id: user_id.into(),
            turn_id: "turn-1".into(),
            msg_id: "msg-1".into(),
            origin: SendOrigin::External,
            segments: vec![segment(0, "report body")],
        }
    }

    // BUG-040 hard requirement: an External turn on a team-internal (unbound)
    // conversation must NOT reach any channel.
    #[tokio::test]
    async fn external_turn_on_unbound_conversation_delivers_nothing() {
        let (repo, user_id) = repo_with_conversation("conv-team", Some("aionui"), None, "{}").await;
        let sender = Arc::new(MessageRecorder::new());
        let port = ChannelTurnDelivery::new(
            repo,
            sender.clone() as Arc<dyn ChannelSender>,
            OutboundRegistry::default(),
        );
        port.deliver_turn_output(delivery(&user_id, "conv-team")).await;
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
        let (repo, user_id) = repo_with_conversation(
            "conv-team-session",
            None,
            None,
            r#"{"teamId":"team-1","slot_id":"slot-1"}"#,
        )
        .await;
        let sender = Arc::new(MessageRecorder::new());
        let port = ChannelTurnDelivery::new(
            repo,
            sender.clone() as Arc<dyn ChannelSender>,
            OutboundRegistry::default(),
        );
        port.deliver_turn_output(delivery(&user_id, "conv-team-session")).await;
        assert!(
            sender.take_sends().is_empty(),
            "External + team-owned conversation (no channel binding) must deliver 0 times"
        );
    }

    // The report conversation: bound to Lark → exactly one delivery.
    #[tokio::test]
    async fn external_turn_on_bound_conversation_delivers_once() {
        let (repo, user_id) = repo_with_conversation("conv-report", Some("lark"), Some("oc_1"), "{}").await;
        let sender = Arc::new(MessageRecorder::new());
        let port = ChannelTurnDelivery::new(
            repo,
            sender.clone() as Arc<dyn ChannelSender>,
            OutboundRegistry::default(),
        );
        port.deliver_turn_output(delivery(&user_id, "conv-report")).await;
        let sends = sender.take_sends();
        assert_eq!(sends.len(), 1, "one turn → one message");
        assert_eq!(sends[0].text.as_deref(), Some("report body"));
    }

    // BUG-047 double insurance: the port itself refuses an INBOUND channel
    // turn, even if a future caller bypassed the relay gate — its own relay
    // already streams that answer.
    #[tokio::test]
    async fn inbound_channel_delivery_is_dropped_by_the_port() {
        let (repo, user_id) = repo_with_conversation("conv-report", Some("lark"), Some("oc_1"), "{}").await;
        let sender = Arc::new(MessageRecorder::new());
        let port = ChannelTurnDelivery::new(
            repo,
            sender.clone() as Arc<dyn ChannelSender>,
            OutboundRegistry::default(),
        );
        let mut inbound = delivery(&user_id, "conv-report");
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
        let (repo, user_id) = repo_with_conversation("conv-report", Some("lark"), Some("oc_1"), "{}").await;
        let sender = Arc::new(MessageRecorder::new());
        let port = ChannelTurnDelivery::new(
            repo,
            sender.clone() as Arc<dyn ChannelSender>,
            OutboundRegistry::default(),
        );
        let mut mailbox = delivery(&user_id, "conv-report");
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
        let (repo, user_id) = repo_with_conversation("conv-report", Some("lark"), Some("oc_1"), "{}").await;
        let sender = Arc::new(MessageRecorder::new());
        let port = ChannelTurnDelivery::new(
            repo,
            sender.clone() as Arc<dyn ChannelSender>,
            OutboundRegistry::default(),
        );
        let mut rest = delivery(&user_id, "conv-report");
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
        let (repo, user_id) = repo_with_conversation("conv-team", Some("aionui"), None, "{}").await;
        let sender = Arc::new(MessageRecorder::new());
        let port = ChannelTurnDelivery::new(
            repo,
            sender.clone() as Arc<dyn ChannelSender>,
            OutboundRegistry::default(),
        );
        let mut rest = delivery(&user_id, "conv-team");
        rest.origin = SendOrigin::Rest;
        port.deliver_turn_output(rest).await;
        assert!(
            sender.take_sends().is_empty(),
            "an unbound conversation must never reach a channel"
        );
    }

    // BUG-040 double-delivery regression at the channel seam: while an inbound
    // relay holds the chat, the external outlet must skip (the relay is already
    // delivering), so the chat receives exactly one message.
    #[tokio::test]
    async fn external_turn_is_skipped_while_a_relay_holds_the_chat() {
        let (repo, user_id) = repo_with_conversation("conv-report", Some("lark"), Some("oc_1"), "{}").await;
        let sender = Arc::new(MessageRecorder::new());
        let registry = OutboundRegistry::default();
        let relay_guard = registry
            .try_acquire(&user_id, "lark", "oc_1")
            .expect("inbound relay acquired");
        let port = ChannelTurnDelivery::new(repo, sender.clone() as Arc<dyn ChannelSender>, registry.clone());
        port.deliver_turn_output(delivery(&user_id, "conv-report")).await;
        assert!(
            sender.take_sends().is_empty(),
            "the outlet must not double-deliver while a relay owns the chat"
        );
        drop(relay_guard);
        port.deliver_turn_output(delivery(&user_id, "conv-report")).await;
        assert_eq!(
            sender.take_sends().len(),
            1,
            "after the relay releases, the outlet delivers once"
        );
    }
}
