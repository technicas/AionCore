//! External turn-completion delivery (BUG-040, widened by BUG-047).
//!
//! A channel conversation gets an inbound answer through the channel layer's
//! `ChannelStreamRelay`, which is only spawned for an INBOUND channel message
//! (see `aionui-channel::orchestrator`). Every other turn that may reach a chat
//! — a desktop/REST message, a cross-session message, or a CLI-initiated orphan
//! turn (which defaults to REST) — runs through a per-turn relay or the
//! background watcher and previously stopped at the local DB/WebSocket: the
//! channel never saw it. A team-mailbox wake-up is deliberately excluded: it is
//! internal team traffic.
//!
//! This module defines the composition seam: those relays hand the finalised
//! answer to a [`ExternalTurnDeliveryPort`] for REST/external turns only. The
//! implementation lives in the channel layer, so this crate never depends on
//! channel plugins or HTTP, and it re-checks the conversation's channel binding
//! before sending.

use aionui_common::channel_send::{ChannelSendBlock, ChannelSendIssue};
use async_trait::async_trait;

/// Who started this turn. Server-assigned at the send call site; NEVER taken
/// from a request body (`SendMessageRequest`), so a REST client cannot make its
/// own text reach a channel.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SendOrigin {
    /// A user message from the desktop UI / REST API.
    #[default]
    Rest,
    /// An inbound IM message. Its reply is streamed by the channel relay that
    /// the orchestrator spawns for the dispatch; the turn-completion outlet
    /// must stay out of the way.
    ChannelInbound,
    /// An event-triggered turn that no channel relay is watching (cross-session
    /// message, team report). Like REST it uses the delivery outlet (BUG-047).
    External,
    /// A teammate mailbox message woke this turn (BUG-044). It is not a user
    /// message from the desktop UI, so the client must not raise a desktop
    /// notification for its completion (or for the team page's own user
    /// message, which shares this origin by design).
    TeamMailbox,
    /// REQ-055: a watchdog-scheduled auto-continue turn for a team whose task
    /// board still has actionable work (or an active long-running mode). Not a
    /// user message; clients must not raise a desktop notification. It uses the
    /// same external delivery outlet as other team turns.
    AutoContinue,
}

impl SendOrigin {
    /// Stable wire value carried by `message.stream` and `turn.completed`.
    /// Adding a variant must extend this match so the contract stays explicit.
    pub fn as_wire_str(self) -> &'static str {
        match self {
            Self::Rest => "rest",
            Self::ChannelInbound => "channel_inbound",
            Self::External => "external",
            Self::TeamMailbox => "team_mailbox",
            Self::AutoContinue => "auto_continue",
        }
    }

    /// Parse the stable wire value produced by [`Self::as_wire_str`].
    /// Unknown values return `None` so callers keep the "unknown origin"
    /// fallback behaviour instead of guessing.
    pub fn from_wire_str(raw: &str) -> Option<Self> {
        match raw {
            "rest" => Some(Self::Rest),
            "channel_inbound" => Some(Self::ChannelInbound),
            "external" => Some(Self::External),
            "team_mailbox" => Some(Self::TeamMailbox),
            "auto_continue" => Some(Self::AutoContinue),
            _ => None,
        }
    }
}

/// One deliverable piece of a turn's answer. `index` preserves render order;
/// BUG-040 v1 always carries a single segment, REQ-028 will carry one per
/// `SegmentBreak`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnOutputSegment {
    pub index: u32,
    pub text: String,
}

/// The finalised answer of one turn, handed to the channel layer.
#[derive(Debug, Clone)]
pub struct TurnOutputDelivery {
    pub conversation_id: String,
    pub user_id: String,
    pub turn_id: String,
    pub msg_id: String,
    pub origin: SendOrigin,
    pub segments: Vec<TurnOutputSegment>,
    /// BUG-152: attachments parsed from `[AIONUI_CHANNEL_SEND]` blocks.
    /// Carried only by Rest/External outbound turns (an inbound channel turn
    /// is streamed by its own relay and must not deliver twice).
    pub attachments: Vec<ChannelSendBlock>,
    /// BUG-152 review L1: parser issues (malformed/unclosed blocks) stripped
    /// from a Rest/External turn so the channel layer can show the format
    /// notice. Empty for inbound turns (their own relay reports issues).
    pub issues: Vec<ChannelSendIssue>,
}

/// Implemented by the channel layer (wired in `aionui-app`).
///
/// `deliver_turn_output` is fire-and-forget from the relay's point of view: it
/// must not fail the turn, and it logs its own warning on a channel error.
#[async_trait]
pub trait ExternalTurnDeliveryPort: Send + Sync {
    async fn deliver_turn_output(&self, delivery: TurnOutputDelivery);
}

#[cfg(test)]
mod tests {
    use super::SendOrigin;

    #[test]
    fn send_origin_wire_values_roundtrip_including_auto_continue() {
        for origin in [
            SendOrigin::Rest,
            SendOrigin::ChannelInbound,
            SendOrigin::External,
            SendOrigin::TeamMailbox,
            SendOrigin::AutoContinue,
        ] {
            assert_eq!(SendOrigin::from_wire_str(origin.as_wire_str()), Some(origin));
        }
        assert_eq!(SendOrigin::AutoContinue.as_wire_str(), "auto_continue");
        assert_eq!(SendOrigin::from_wire_str("bogus"), None);
    }
}
