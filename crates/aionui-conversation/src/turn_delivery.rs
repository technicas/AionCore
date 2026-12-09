//! External turn-completion delivery (BUG-040).
//!
//! A channel conversation gets its answers through the channel layer's
//! `ChannelStreamRelay`, which is only spawned for an INBOUND channel message
//! (see `aionui-channel::orchestrator`). Turns triggered by any other event —
//! cross-session messages, for example — run through the per-turn relay in this
//! crate and previously stopped at the local DB/WebSocket: the channel never
//! saw them.
//!
//! This module defines the composition seam: the per-turn relay hands the
//! finalised answer to a [`ExternalTurnDeliveryPort`] when (and only when) the
//! turn was triggered by an external event. The implementation lives in the
//! channel layer, so this crate never depends on channel plugins or HTTP.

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
    /// message, team report). Only these turns use the delivery outlet.
    External,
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
}

/// Implemented by the channel layer (wired in `aionui-app`).
///
/// `deliver_turn_output` is fire-and-forget from the relay's point of view: it
/// must not fail the turn, and it logs its own warning on a channel error.
#[async_trait]
pub trait ExternalTurnDeliveryPort: Send + Sync {
    async fn deliver_turn_output(&self, delivery: TurnOutputDelivery);
}
