use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use aionui_ai_agent::protocol::events::{ErrorEventData, TextEventData, TipType, TipsEventData};
use aionui_ai_agent::{AgentSendError, AgentStreamEvent, protocol::events::ThinkingEventData};

use crate::response_middleware::{ISkillLoadService, MessageMiddleware, MiddlewareResult};
use crate::skill_resolver::{LoadedAgentSkill, SkillResolver};
use aionui_api_types::{
    AgentErrorCode, TURN_ACTIVITY_WS_EVENT, TurnActivity, TurnActivityStatus, TurnActivityStreamKind,
    TurnActivityStreamPayload, WebSocketMessage,
};
use aionui_common::channel_send::{ChannelSendBlock, ChannelSendFilter, ChannelSendIssue};
use aionui_common::{ErrorChain, normalize_keys_to_snake_case, now_ms};

use crate::runtime_persistence::RuntimePersistenceCoordinator;
use crate::runtime_state::ConversationRuntimeStateService;
use crate::service::ConversationService;
use crate::stream_persistence::{
    PersistedTextSegment, StreamPersistenceAdapter, TextSegmentState, ThinkingSegmentState,
};
use crate::turn_activity::{ActivityClock, TurnActivitySeed, TurnActivityTracker};
use crate::turn_activity_persistence::TurnActivityDbWriter;
use aionui_ai_agent::protocol::events::ResolutionDecision;
use aionui_db::{IConversationRepository, ITurnActivityRepository};
use aionui_realtime::EventBroadcaster;
use serde_json::json;
use tokio::sync::broadcast::error::TryRecvError;
use tokio::sync::{broadcast, oneshot};
use tracing::{debug, info, warn};

/// Number of text chunks to accumulate before flushing to the database.
const FLUSH_INTERVAL: u32 = 20;

/// Running totals for tips that supersede themselves, kept for the whole turn.
///
/// A superseding tip is one card the user watches update — codex's retry card
/// is the first — and what it measures is the turn, not the agent process. A
/// stalled prompt can be replayed against a freshly spawned CLI, and a counter
/// living in that process restarts at 1 halfway through the card. The relay
/// outlives those attempts, so the totals belong here.
///
/// The two params are added to whatever the producer already sent, so a locale
/// body can use them (`CODEX_RETRYING`) or ignore them.
///
/// Shared by handle: the turn orchestrator builds a FRESH relay per attempt, so
/// state living in one relay resets on exactly the boundary this is meant to
/// span. The orchestrator makes one of these per turn and hands every attempt
/// the same handle.
#[derive(Debug, Clone, Default)]
pub struct SupersedingTipTotals {
    seen: Arc<std::sync::Mutex<std::collections::HashMap<String, (u64, i64)>>>,
}

impl SupersedingTipTotals {
    /// Returns the tip with `attempts`/`elapsed` filled in, or `None` when it
    /// carries no merge key and therefore has no history to report.
    fn annotate(&self, data: &TipsEventData, now_ms: i64) -> Option<TipsEventData> {
        let key = data.supersedes_key.as_deref()?;
        let (attempts, first_ms) = {
            let mut seen = self.seen.lock().unwrap_or_else(|e| e.into_inner());
            let entry = seen.entry(key.to_owned()).or_insert((0, now_ms));
            entry.0 += 1;
            *entry
        };

        let mut params = match data.params.clone() {
            Some(serde_json::Value::Object(map)) => map,
            _ => serde_json::Map::new(),
        };
        params.insert("attempts".into(), serde_json::Value::from(attempts));
        params.insert(
            "elapsed".into(),
            serde_json::Value::String(humanize_ms(now_ms.saturating_sub(first_ms))),
        );

        Some(TipsEventData {
            params: Some(serde_json::Value::Object(params)),
            ..data.clone()
        })
    }
}

/// Compact, locale-neutral duration: `45s`, `7m41s`, `1h02m`.
fn humanize_ms(ms: i64) -> String {
    let total = (ms.max(0) / 1000) as u64;
    match (total / 3600, (total % 3600) / 60, total % 60) {
        (0, 0, s) => format!("{s}s"),
        (0, m, s) => format!("{m}m{s:02}s"),
        (h, m, _) => format!("{h}h{m:02}m"),
    }
}

/// Conservative summary of what happened during one agent send attempt.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TurnAttemptSummary {
    pub saw_visible_output: bool,
    pub saw_tool_or_side_effect: bool,
    pub persisted_assistant_output: bool,
    pub terminal_error: Option<ErrorEventData>,
    pub terminal_error_deferred: bool,
}

impl TurnAttemptSummary {
    pub fn safe_to_auto_replay(&self) -> bool {
        !self.saw_visible_output && !self.saw_tool_or_side_effect && !self.persisted_assistant_output
    }

    pub fn merge(&mut self, other: &TurnAttemptSummary) {
        self.saw_visible_output |= other.saw_visible_output;
        self.saw_tool_or_side_effect |= other.saw_tool_or_side_effect;
        self.persisted_assistant_output |= other.persisted_assistant_output;
        if other.terminal_error.is_some() {
            self.terminal_error = other.terminal_error.clone();
        }
        self.terminal_error_deferred |= other.terminal_error_deferred;
    }
}

/// Result returned after a relay turn has fully drained and finalized.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RelayOutcome {
    pub system_responses: Vec<String>,
    pub terminal: RelayTerminal,
    pub attempt: TurnAttemptSummary,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum RelayTerminal {
    #[default]
    Finish,
    Error {
        code: Option<AgentErrorCode>,
        retryable: Option<bool>,
    },
    ChannelClosed,
}

impl RelayTerminal {
    pub fn is_error(&self) -> bool {
        matches!(self, Self::Error { .. })
    }

    pub fn code(&self) -> Option<AgentErrorCode> {
        match self {
            Self::Error { code, .. } => *code,
            Self::Finish | Self::ChannelClosed => None,
        }
    }

    pub fn retryable(&self) -> Option<bool> {
        match self {
            Self::Error { retryable, .. } => *retryable,
            Self::Finish | Self::ChannelClosed => None,
        }
    }
}

/// Build the channel-delivery segments for a finished turn (REQ-028).
///
/// `segment_texts` are the texts of the app text bubbles, in close order.
/// The turn collapses to one segment with `final_text` — which is what the app
/// shows — when segmented delivery is off, the middleware rewrote the turn, or
/// the bubbles no longer concatenate to the turn text (an event path opened a
/// bubble we failed to capture). Extra bubbles beyond the cap are merged into
/// the last segment instead of being dropped.
fn build_channel_segments(
    segmented_delivery: bool,
    rewrite_segments: bool,
    segment_texts: &[String],
    full_text: &str,
    final_text: &str,
) -> Vec<crate::turn_delivery::TurnOutputSegment> {
    let single = || {
        vec![crate::turn_delivery::TurnOutputSegment {
            index: 0,
            text: final_text.to_owned(),
        }]
    };
    if !segmented_delivery || rewrite_segments || segment_texts.len() <= 1 {
        return single();
    }

    let concatenated: String = segment_texts.concat();
    if concatenated != full_text {
        warn!(
            bubbles = segment_texts.len(),
            concat_len = concatenated.len(),
            full_len = full_text.len(),
            "channel segment texts do not cover the turn text; falling back to a single segment"
        );
        return single();
    }

    let mut texts: Vec<String> = segment_texts
        .iter()
        .map(|text| text.trim().to_owned())
        .filter(|text| !text.is_empty())
        .collect();
    if texts.is_empty() {
        return single();
    }

    let max = aionui_common::feature_flags::CHANNEL_MAX_DELIVERY_SEGMENTS;
    if texts.len() > max {
        let tail = texts.split_off(max - 1);
        warn!(
            segments = texts.len() + tail.len(),
            cap = max,
            "channel delivery exceeded the segment cap; merging trailing bubbles"
        );
        texts.push(tail.join("\n\n"));
    }

    texts
        .into_iter()
        .enumerate()
        .map(|(index, text)| crate::turn_delivery::TurnOutputSegment {
            index: index as u32,
            text,
        })
        .collect()
}

/// Channel-send outputs collected for one finished turn (BUG-152): parsed
/// attachment blocks plus parser issues, forwarded to the channel outlet.
struct FinalizeChannelOutput<'a> {
    attachments: &'a [ChannelSendBlock],
    issues: &'a [ChannelSendIssue],
    /// BUG-069 H2: a reconciled FinalTextCandidate replaced the streamed text,
    /// so finalize must rewrite the message from the full authoritative buffer.
    authoritative_result_text: bool,
}

/// Relays agent stream events to WebSocket and persists messages.
///
/// This struct is created for each `send_message` call and runs as a
/// background tokio task until the agent finishes or errors out.
pub struct StreamRelay {
    conversation_id: String,
    msg_id: String,
    turn_id: String,
    user_id: String,
    repo: Arc<dyn IConversationRepository>,
    broadcaster: Arc<dyn EventBroadcaster>,
    skill_resolver: Option<Arc<dyn SkillResolver>>,
    allowed_skill_names: Vec<String>,
    runtime_state: Option<Arc<ConversationRuntimeStateService>>,
    persistence: Option<RuntimePersistenceCoordinator>,
    adapter: StreamPersistenceAdapter,
    complete_turn: bool,
    defer_clean_terminal_errors: bool,
    superseding_tips: SupersedingTipTotals,
    /// Who started this turn. REST and external origins hand their final answer
    /// to the channel delivery outlet (BUG-047); an inbound channel turn is
    /// streamed by its own relay, and a team-mailbox turn stays inside the team.
    send_origin: crate::turn_delivery::SendOrigin,
    /// BUG-040: channel-side delivery outlet (absent when no channel module is
    /// wired).
    turn_delivery: Option<Arc<dyn crate::turn_delivery::ExternalTurnDeliveryPort>>,
    /// REQ-028: deliver one IM message per app text bubble. Off by default
    /// (`AIONUI_CHANNEL_SEGMENTED_DELIVERY`); when off the outlet always gets a
    /// single segment, identical to the pre-REQ-028 behaviour.
    segmented_delivery: bool,
    /// REQ-037 stage 1: fold and push `message.turnActivity` snapshots.
    /// Enabled by default (`AIONUI_TURN_ACTIVITY=0` disables both folding and
    /// WebSocket emission).
    turn_activity_enabled: bool,
    /// Hidden turn (channel/cron/team consult): no user-visible activity.
    hidden: bool,
    /// Turn start time override (user message `created_at`); defaults to the
    /// relay's `Start` time.
    activity_started_at_ms: Option<i64>,
    /// Test seam for deterministic throttle deadlines.
    activity_clock: Option<Arc<dyn ActivityClock>>,
    /// Shared across every attempt/continuation of the same turn so the
    /// tracker's revision continues monotonically instead of restarting at 1.
    activity_revision_counter: Option<Arc<AtomicU64>>,
    /// Persistence sink for TurnActivity snapshots (absent when not wired,
    /// e.g. lightweight unit tests).
    turn_activity_repo: Option<Arc<dyn ITurnActivityRepository>>,
}

impl StreamRelay {
    pub fn new(
        conversation_id: String,
        msg_id: String,
        turn_id: String,
        user_id: String,
        repo: Arc<dyn IConversationRepository>,
        broadcaster: Arc<dyn EventBroadcaster>,
    ) -> Self {
        let adapter = StreamPersistenceAdapter::new(
            user_id.clone(),
            conversation_id.clone(),
            msg_id.clone(),
            repo.clone(),
            None,
        );
        Self {
            conversation_id,
            msg_id,
            turn_id,
            user_id,
            repo,
            broadcaster,
            skill_resolver: None,
            allowed_skill_names: Vec::new(),
            runtime_state: None,
            persistence: None,
            adapter,
            complete_turn: true,
            defer_clean_terminal_errors: false,
            superseding_tips: SupersedingTipTotals::default(),
            send_origin: crate::turn_delivery::SendOrigin::Rest,
            turn_delivery: None,
            segmented_delivery: aionui_common::feature_flags::channel_segmented_delivery_enabled(),
            turn_activity_enabled: aionui_common::feature_flags::turn_activity_enabled(),
            hidden: false,
            activity_started_at_ms: None,
            activity_clock: None,
            activity_revision_counter: None,
            turn_activity_repo: None,
        }
    }

    pub fn with_runtime_state(mut self, runtime_state: Arc<ConversationRuntimeStateService>) -> Self {
        self.runtime_state = Some(runtime_state);
        self
    }

    pub fn with_skill_resolver(mut self, skill_resolver: Arc<dyn SkillResolver>) -> Self {
        self.skill_resolver = Some(skill_resolver);
        self
    }

    pub fn with_allowed_skill_names(mut self, skill_names: Vec<String>) -> Self {
        self.allowed_skill_names = skill_names;
        self
    }

    pub fn with_persistence(mut self, persistence: RuntimePersistenceCoordinator) -> Self {
        self.persistence = Some(persistence.clone());
        self.adapter = self.adapter.with_persistence(persistence);
        self
    }

    pub fn with_turn_completion(mut self, enabled: bool) -> Self {
        self.complete_turn = enabled;
        self
    }

    /// Share this turn's superseding-tip totals across its replay attempts.
    /// Without it each attempt counts from one, and the card the user is
    /// watching restarts mid-stall.
    pub fn with_superseding_tip_totals(mut self, totals: SupersedingTipTotals) -> Self {
        self.superseding_tips = totals;
        self
    }

    pub fn with_defer_clean_terminal_errors(mut self, enabled: bool) -> Self {
        self.defer_clean_terminal_errors = enabled;
        self
    }

    /// Mark who started this turn. `Rest` and `External` reach the delivery
    /// outlet; an inbound channel turn keeps its own relay, and a team-mailbox
    /// turn stays inside the team.
    pub fn with_send_origin(mut self, origin: crate::turn_delivery::SendOrigin) -> Self {
        self.send_origin = origin;
        self
    }

    pub fn with_turn_delivery(mut self, port: Option<Arc<dyn crate::turn_delivery::ExternalTurnDeliveryPort>>) -> Self {
        self.turn_delivery = port;
        self
    }

    /// Override the REQ-028 segmented-delivery switch (tests; production reads
    /// the environment in [`StreamRelay::new`]).
    pub fn with_segmented_delivery(mut self, enabled: bool) -> Self {
        self.segmented_delivery = enabled;
        self
    }

    /// Override the REQ-037 turn-activity switch (tests; production reads
    /// `AIONUI_TURN_ACTIVITY` in [`StreamRelay::new`]).
    pub fn with_turn_activity_enabled(mut self, enabled: bool) -> Self {
        self.turn_activity_enabled = enabled;
        self
    }

    /// Mark this turn as hidden: it produces no user-visible TurnActivity.
    pub fn with_hidden(mut self, hidden: bool) -> Self {
        self.hidden = hidden;
        self
    }

    /// Override the activity start timestamp (user message `created_at`).
    pub fn with_activity_started_at_ms(mut self, started_at_ms: Option<i64>) -> Self {
        self.activity_started_at_ms = started_at_ms;
        self
    }

    /// Inject a clock for turn-activity throttling (tests).
    pub fn with_activity_clock(mut self, clock: Arc<dyn ActivityClock>) -> Self {
        self.activity_clock = Some(clock);
        self
    }

    /// Share the last emitted revision across attempts of one turn.
    pub fn with_activity_revision_counter(mut self, counter: Arc<AtomicU64>) -> Self {
        self.activity_revision_counter = Some(counter);
        self
    }

    /// Wire the TurnActivity persistence repository (REQ-037 stage 2).
    pub fn with_turn_activity_repo(mut self, repo: Option<Arc<dyn ITurnActivityRepository>>) -> Self {
        self.turn_activity_repo = repo;
        self
    }

    /// Run the relay loop. Consumes `self` and runs until the agent stream ends.
    #[tracing::instrument(
        skip_all,
        fields(
            conversation_id = %self.conversation_id,
            msg_id = %self.msg_id,
            turn_id = %self.turn_id,
        )
    )]
    pub async fn consume(self, rx: broadcast::Receiver<AgentStreamEvent>) -> RelayOutcome {
        self.consume_inner(rx, None).await
    }

    /// Run the relay loop while also accepting a typed send failure from the
    /// task that called `IAgentTask::send_message`.
    #[tracing::instrument(
        skip_all,
        fields(
            conversation_id = %self.conversation_id,
            msg_id = %self.msg_id,
            turn_id = %self.turn_id,
        )
    )]
    pub async fn consume_with_send_error(
        self,
        rx: broadcast::Receiver<AgentStreamEvent>,
        send_error_rx: oneshot::Receiver<AgentSendError>,
    ) -> RelayOutcome {
        self.consume_inner(rx, Some(send_error_rx)).await
    }

    async fn consume_inner(
        self,
        mut rx: broadcast::Receiver<AgentStreamEvent>,
        mut send_error_rx: Option<oneshot::Receiver<AgentSendError>>,
    ) -> RelayOutcome {
        let started_at = now_ms();
        let mut tracker = self.turn_activity_enabled.then(|| {
            let mut tracker = TurnActivityTracker::new(TurnActivitySeed {
                conversation_id: self.conversation_id.clone(),
                turn_id: self.turn_id.clone(),
                assistant_msg_id: Some(self.msg_id.clone()),
                started_at_ms: self.activity_started_at_ms.or(Some(started_at)),
                hidden: self.hidden,
            });
            if let Some(clock) = self.activity_clock.clone() {
                tracker = tracker.with_clock(clock);
            }
            if let Some(counter) = self.activity_revision_counter.clone() {
                tracker = tracker.with_revision_base(counter.load(Ordering::SeqCst));
            }
            tracker
        });
        let mut activity_db = TurnActivityDbWriter::new(
            self.conversation_id.clone(),
            self.turn_id.clone(),
            self.user_id.clone(),
            self.turn_activity_repo.clone(),
            self.hidden,
        );
        info!(
            target: "aionui_feedback_diagnostics",
            diagnostic_event = "feedback.runtime.turn_start",
            conversation_id = %self.conversation_id,
            turn_id = %self.turn_id,
            msg_id = %self.msg_id,
            "feedback.runtime.turn_start"
        );

        let mut full_text_buffer = String::new();
        // BUG-069 H2: set once a FinalTextCandidate (the engine's authoritative
        // final answer) differed from the streamed text and replaced the buffer.
        // Forces finalize to rewrite the persisted/live message from the full
        // authoritative text instead of the truncated stream.
        let mut authoritative_result_text = false;
        let mut text_segments: Vec<PersistedTextSegment> = Vec::new();
        // REQ-028: text of each closed bubble, parallel to `text_segments`.
        // Only used to build channel delivery segments; never persisted.
        let mut segment_texts: Vec<String> = Vec::new();
        let mut active_text: Option<TextSegmentState> = None;
        let mut active_thinking: Option<ThinkingSegmentState> = None;
        let mut used_primary_segment_msg_id = false;
        let mut first_agent_event_logged = false;
        let mut first_visible_output_logged = false;
        let mut send_error_done = send_error_rx.is_none();
        let mut pending_send_error: Option<AgentSendError> = None;
        let mut attempt = TurnAttemptSummary::default();
        // Upstream #4314 / BUG-069: a long, fast stream can overflow the
        // broadcast buffer; every dropped frame is permanently lost. Count both
        // the lag events and the dropped frames so the per-turn terminal log
        // shows whether the final text could have been truncated in transit.
        let mut lagged_events: u64 = 0;
        let mut lagged_dropped_frames: u64 = 0;
        // BUG-152: strip `[AIONUI_CHANNEL_SEND]` blocks from every text chunk
        // BEFORE WebSocket forwarding and persistence, and collect blocks for
        // the channel delivery outlet.
        let mut channel_send_filter = ChannelSendFilter::new();
        let mut channel_send_blocks: Vec<ChannelSendBlock> = Vec::new();
        let mut channel_send_issues: Vec<ChannelSendIssue> = Vec::new();

        loop {
            let recv_result: Option<Result<AgentStreamEvent, broadcast::error::RecvError>> = if send_error_done {
                if let Some(send_error) = pending_send_error.take() {
                    Some(match rx.try_recv() {
                        Ok(event) => {
                            if !matches!(event, AgentStreamEvent::Finish(_) | AgentStreamEvent::Error(_)) {
                                pending_send_error = Some(send_error);
                            } else {
                                debug!("Runtime terminal event won race with fallback send error");
                            }
                            Ok(event)
                        }
                        Err(TryRecvError::Empty) | Err(TryRecvError::Closed) => {
                            warn!(
                                code = ?send_error.code(),
                                ownership = ?send_error.ownership(),
                                "Injecting stream error for failed agent send"
                            );
                            Ok(AgentStreamEvent::Error(send_error.into_stream_error()))
                        }
                        Err(TryRecvError::Lagged(n)) => Err(broadcast::error::RecvError::Lagged(n)),
                    })
                } else {
                    tokio::select! {
                        recv = rx.recv() => Some(recv),
                        _ = Self::activity_deadline(tracker.as_ref(), &activity_db) => None,
                    }
                }
            } else {
                tokio::select! {
                    recv = rx.recv() => Some(recv),
                    send_error = send_error_rx.as_mut().expect("send_error_rx exists while pending") => {
                        send_error_done = true;
                        match send_error {
                            Ok(send_error) => {
                                pending_send_error = Some(send_error);
                                continue;
                            }
                            Err(_) => continue,
                        }
                    }
                    _ = Self::activity_deadline(tracker.as_ref(), &activity_db) => None,
                }
            };
            let recv_result = match recv_result {
                Some(result) => result,
                None => {
                    self.flush_turn_activity(&mut tracker, &mut activity_db).await;
                    continue;
                }
            };

            match recv_result {
                Ok(event) => {
                    let deleting = self.is_deleting();
                    if deleting && !matches!(event, AgentStreamEvent::Finish(_) | AgentStreamEvent::Error(_)) {
                        debug!(
                            event_type = Self::event_kind(&event),
                            "Skipping non-terminal stream event because conversation is deleting"
                        );
                        continue;
                    }

                    if !matches!(
                        event,
                        AgentStreamEvent::Finish(_)
                            | AgentStreamEvent::Error(_)
                            | AgentStreamEvent::BackendTurnBound(_)
                            | AgentStreamEvent::Text(_)
                            | AgentStreamEvent::Thinking(_)
                            | AgentStreamEvent::FinalTextCandidate(_)
                            | AgentStreamEvent::PermissionResolved(_)
                            | AgentStreamEvent::AskResolved(_)
                            | AgentStreamEvent::PlanApprovalResolved(_)
                            | AgentStreamEvent::ElicitationResolved(_)
                            | AgentStreamEvent::ConfirmationRemoved(_)
                            // REQ-049 2b: consumed explicitly below (observe +
                            // flush only); exempt here to avoid observing twice.
                            | AgentStreamEvent::SubagentStep(_)
                    ) {
                        if let Some(tracker) = tracker.as_mut() {
                            tracker.observe(&event);
                        }
                        self.flush_turn_activity(&mut tracker, &mut activity_db).await;
                    }

                    if !first_agent_event_logged {
                        first_agent_event_logged = true;
                        info!(
                            target: "aionui_feedback_diagnostics",
                            diagnostic_event = "feedback.runtime.turn_first_agent_event",
                            conversation_id = %self.conversation_id,
                            turn_id = %self.turn_id,
                            msg_id = %self.msg_id,
                            event_type = %Self::event_kind(&event),
                            elapsed_ms = now_ms().saturating_sub(started_at),
                            "feedback.runtime.turn_first_agent_event"
                        );
                    }

                    match &event {
                        AgentStreamEvent::SegmentBreak => {
                            // Intra-turn soft boundary (see AgentStreamEvent::SegmentBreak):
                            // close the current text/thinking segment so the next batch of
                            // text starts a fresh bubble, but do NOT terminate the relay and
                            // do NOT forward this event to the WebSocket.
                            self.complete_active_thinking(&mut active_thinking).await;
                            self.close_active_text_segment(&mut active_text, &mut text_segments, &mut segment_texts, "finish")
                                .await;
                        }
                        AgentStreamEvent::AcpDialectSignal(_) => {
                            // Internal-only turn/near-window signal (see
                            // AgentStreamEvent::AcpDialectSignal): consumed by the ACP
                            // empty-turn judgment, never rendered. Explicitly dropped here so
                            // the catch-all below does not forward it to the WebSocket, and
                            // it is never persisted.
                        }
                        AgentStreamEvent::BackendTurnBound(backend_turn_id) => {
                            // Internal-only fork anchor (codex Turn.id): stamp it on the
                            // adapter so every message row persisted for this turn carries
                            // `messages.backend_turn_id` — the `thread/fork` lastTurnId
                            // lookup key. Never forwarded to the WS, never persisted as an
                            // event itself.
                            self.adapter.set_backend_turn_id(backend_turn_id.clone());
                            if let Some(tracker) = tracker.as_mut() {
                                tracker.observe(&event);
                            }
                            self.flush_turn_activity(&mut tracker, &mut activity_db).await;
                        }
                        AgentStreamEvent::Thinking(data) => {
                            if data.status.as_deref() == Some("done") {
                                self.complete_active_thinking(&mut active_thinking).await;
                                if let Some(tracker) = tracker.as_mut() {
                                    tracker.observe(&event);
                                }
                                self.flush_turn_activity(&mut tracker, &mut activity_db).await;
                                continue;
                            }

                            // POLICY — one place, every backend: a thinking chunk with no
                            // text carries nothing to render, so it must never open a
                            // segment. Letting it through mints a "thinking done · 0s" card
                            // that expands to nothing, and once that segment is persisted the
                            // user gets one such card per chunk on every reload.
                            //
                            // Backends manufacture empty thoughts from several INDEPENDENT
                            // places — claude's consolidated `thinking` block, the ACP
                            // `agent_thought_chunk` translate path, codex's `unwrap_or("")`
                            // delta, aionrs `emit_thinking` — so guarding them one by one is
                            // whack-a-mole. They all converge here.
                            //
                            // This also delivers the live/reload parity that
                            // `persist_thinking_segment` used to chase by STORING the empty
                            // row: both sides now agree, with no blank card on either.
                            if data.content.is_empty() && data.subject.is_none() {
                                continue;
                            }

                            self.close_active_text_segment(&mut active_text, &mut text_segments, &mut segment_texts, "finish")
                                .await;
                            if !first_visible_output_logged && !data.content.is_empty() {
                                first_visible_output_logged = true;
                                info!(
                                    target: "aionui_feedback_diagnostics",
                                    diagnostic_event = "feedback.runtime.turn_first_visible_output",
                                    conversation_id = %self.conversation_id,
                                    turn_id = %self.turn_id,
                                    msg_id = %self.msg_id,
                                    event_type = "Thinking",
                                    elapsed_ms = now_ms().saturating_sub(started_at),
                                    "feedback.runtime.turn_first_visible_output"
                                );
                            }
                            if !data.content.is_empty() {
                                attempt.saw_visible_output = true;
                            }

                            let segment = active_thinking.get_or_insert_with(|| ThinkingSegmentState {
                                id: Self::mint_segment_msg_id(&mut used_primary_segment_msg_id, &self.msg_id),
                                buffer: String::new(),
                                started_at: now_ms(),
                            });
                            segment.buffer.push_str(&data.content);
                            let segment_id = segment.id.clone();
                            if let Some(tracker) = tracker.as_mut() {
                                tracker.observe_with_segment(&event, Some(&segment_id));
                            }
                            self.flush_turn_activity(&mut tracker, &mut activity_db).await;
                            self.forward_to_websocket_with_msg_id(&segment.id, &event);
                        }
                        AgentStreamEvent::FinalTextCandidate(data) => {
                            // Internal-only (BUG-069 H2): the manager hands over
                            // the engine's authoritative final answer right
                            // before Finish. If a broadcast overflow (Lagged)
                            // dropped text frames, the streamed buffer is short;
                            // adopt the authoritative text so finalize rewrites
                            // the persisted and live message in full. Never
                            // forwarded to the WebSocket and never persisted as
                            // an event of its own.
                            if data.text == full_text_buffer {
                                debug!(
                                    conversation_id = %self.conversation_id,
                                    bytes = data.text.len(),
                                    "FinalTextCandidate matches the streamed text"
                                );
                            } else {
                                warn!(
                                    conversation_id = %self.conversation_id,
                                    turn_id = %self.turn_id,
                                    streamed_bytes = full_text_buffer.len(),
                                    authoritative_bytes = data.text.len(),
                                    lagged_events,
                                    lagged_dropped_frames,
                                    "FinalTextCandidate differs from streamed text; reconciling final text"
                                );
                                full_text_buffer = data.text.clone();
                                authoritative_result_text = true;
                                attempt.saw_visible_output = true;
                            }
                        }
                        AgentStreamEvent::Text(data) => {
                            self.complete_active_thinking(&mut active_thinking).await;
                            let cleaned = channel_send_filter.filter(&data.content);
                            if cleaned.is_empty() {
                                // Invisible chunk (protocol marker / empty): do not close
                                // the active thinking block or touch activity state.
                                continue;
                            }
                            if !first_visible_output_logged {
                                first_visible_output_logged = true;
                                info!(
                                    target: "aionui_feedback_diagnostics",
                                    diagnostic_event = "feedback.runtime.turn_first_visible_output",
                                    conversation_id = %self.conversation_id,
                                    turn_id = %self.turn_id,
                                    msg_id = %self.msg_id,
                                    event_type = "Text",
                                    elapsed_ms = now_ms().saturating_sub(started_at),
                                    "feedback.runtime.turn_first_visible_output"
                                );
                            }
                            attempt.saw_visible_output = true;
                            self.push_clean_text(
                                cleaned,
                                &mut active_text,
                                &mut full_text_buffer,
                                &mut used_primary_segment_msg_id,
                                &mut tracker,
                                &mut activity_db,
                            )
                            .await;
                        }
                        AgentStreamEvent::Finish(_) | AgentStreamEvent::Error(_) => {
                            let elapsed_ms = now_ms() - started_at;
                            let event_type = if matches!(event, AgentStreamEvent::Finish(_)) {
                                "Finish"
                            } else {
                                "Error"
                            };
                            let terminal = Self::terminal_from_event(&event);
                            info!(
                                target: "aionui_feedback_diagnostics",
                                diagnostic_event = "feedback.runtime.turn_terminal",
                                conversation_id = %self.conversation_id,
                                turn_id = %self.turn_id,
                                msg_id = %self.msg_id,
                                event_type = %event_type,
                                elapsed_ms,
                                text_len = full_text_buffer.len(),
                                error_code = ?terminal.code(),
                                retryable = ?terminal.retryable(),
                                saw_visible_output = attempt.saw_visible_output,
                                saw_tool_or_side_effect = attempt.saw_tool_or_side_effect,
                                persisted_assistant_output = !full_text_buffer.is_empty(),
                                // The real write result is not known until
                                // finalize() runs; see turn_terminal_final.
                                persisted_assistant_output_source = "buffer",
                                lagged_events,
                                lagged_dropped_frames,
                                "feedback.runtime.turn_terminal"
                            );

                            let defer_clean_error = self.defer_clean_terminal_errors
                                && matches!(
                                    terminal,
                                    RelayTerminal::Error {
                                        retryable: Some(true),
                                        ..
                                    }
                                )
                                && terminal.code() != Some(AgentErrorCode::UserLlmProviderModelNotFound)
                                && attempt.safe_to_auto_replay();

                            if defer_clean_error {
                                if let AgentStreamEvent::Error(data) = &event {
                                    attempt.terminal_error = Some(data.clone());
                                    attempt.terminal_error_deferred = true;
                                }
                                info!(
                                    event_type,
                                    elapsed_ms,
                                    lagged_events,
                                    lagged_dropped_frames,
                                    "StreamRelay deferred clean terminal error for possible auto replay"
                                );
                                break RelayOutcome {
                                    system_responses: Vec::new(),
                                    terminal,
                                    attempt,
                                };
                            }

                            if deleting {
                                debug!("Skipping terminal DB finalization because conversation is deleting");
                            } else {
                                self.complete_active_thinking(&mut active_thinking).await;
                                let tail = channel_send_filter.finish();
                                if !tail.is_empty() {
                                    attempt.saw_visible_output = true;
                                    self.push_clean_text(
                                        tail,
                                        &mut active_text,
                                        &mut full_text_buffer,
                                        &mut used_primary_segment_msg_id,
                                        &mut tracker,
                                        &mut activity_db,
                                    )
                                    .await;
                                }
                                channel_send_blocks.extend(channel_send_filter.take_blocks());
                                channel_send_issues.extend(channel_send_filter.take_issues());
                                self.close_active_text_segment(
                                    &mut active_text,
                                    &mut text_segments,
                                    &mut segment_texts,
                                    if matches!(event, AgentStreamEvent::Error(_)) {
                                        "error"
                                    } else {
                                        "finish"
                                    },
                                )
                                .await;
                            }
                            // Observe the terminal event AFTER the filter tail was
                            // folded into text_note, so the final snapshot includes it.
                            if let Some(tracker) = tracker.as_mut() {
                                tracker.observe(&event);
                            }
                            self.flush_turn_activity(&mut tracker, &mut activity_db).await;
                            if let AgentStreamEvent::Error(data) = &event {
                                attempt.terminal_error = Some(data.clone());
                            }
                            let (mut outcome, persisted) = if deleting {
                                (
                                    RelayOutcome {
                                        system_responses: Vec::new(),
                                        terminal,
                                        attempt: attempt.clone(),
                                    },
                                    false,
                                )
                            } else {
                                self.finalize(
                                    &full_text_buffer,
                                    &text_segments,
                                    &segment_texts,
                                    FinalizeChannelOutput {
                                        attachments: &channel_send_blocks,
                                        issues: &channel_send_issues,
                                        authoritative_result_text,
                                    },
                                    &event,
                                    terminal,
                                )
                                .await
                            };
                            outcome.attempt = attempt.clone();
                            // upstream #4399: derived from the write that just
                            // happened, not from the in-memory buffer.
                            outcome.attempt.persisted_assistant_output = persisted;
                            if !channel_send_issues.is_empty() {
                                warn!(
                                    conversation_id = %self.conversation_id,
                                    turn_id = %self.turn_id,
                                    issues = channel_send_issues.len(),
                                    "channel send protocol blocks were stripped with issues"
                                );
                            }
                            info!(
                                target: "aionui_feedback_diagnostics",
                                diagnostic_event = "feedback.runtime.turn_terminal_final",
                                conversation_id = %self.conversation_id,
                                turn_id = %self.turn_id,
                                msg_id = %self.msg_id,
                                terminal_event = %event_type,
                                elapsed_ms,
                                text_len = full_text_buffer.len(),
                                persisted_assistant_output = persisted,
                                persisted_assistant_output_source = "write",
                                reconciled = authoritative_result_text,
                                lagged_events,
                                lagged_dropped_frames,
                                "feedback.runtime.turn_terminal_final"
                            );
                            // BUG-069 H4: forward the terminal frame AFTER
                            // finalize so any final-text replace override is
                            // broadcast before Finish/Error. A replace frame
                            // arriving after the terminal made the live UI
                            // briefly show stale/truncated text before the
                            // rewrite landed.
                            self.forward_to_websocket(&event);
                            if self.complete_turn && !deleting {
                                self.adapter
                                    .complete_conversation(
                                        &self.broadcaster,
                                        &self.turn_id,
                                        None,
                                        self.send_origin,
                                    )
                                    .await;
                            }
                            break outcome;
                        }
                        AgentStreamEvent::ToolCall(data) => {
                            attempt.saw_tool_or_side_effect = true;
                            self.complete_active_thinking(&mut active_thinking).await;
                            self.close_active_text_segment(&mut active_text, &mut text_segments, &mut segment_texts, "finish")
                                .await;
                            self.forward_to_websocket(&event);
                            self.adapter.persist_tool_call(data).await;
                        }
                        AgentStreamEvent::AcpToolCall(data) => {
                            attempt.saw_tool_or_side_effect = true;
                            self.complete_active_thinking(&mut active_thinking).await;
                            self.close_active_text_segment(&mut active_text, &mut text_segments, &mut segment_texts, "finish")
                                .await;
                            self.forward_to_websocket(&event);
                            self.adapter.persist_acp_tool_call(data).await;
                        }
                        AgentStreamEvent::ToolGroup(entries) => {
                            attempt.saw_tool_or_side_effect = true;
                            self.complete_active_thinking(&mut active_thinking).await;
                            self.close_active_text_segment(&mut active_text, &mut text_segments, &mut segment_texts, "finish")
                                .await;
                            self.forward_to_websocket(&event);
                            self.adapter.persist_tool_group(entries).await;
                        }
                        AgentStreamEvent::WorkflowProgress(data) if data.settle_only => {
                            // Update-only settle for a card this pump never
                            // opened (post-resume terminal). Forward ONLY if the
                            // stored row existed — otherwise the frontend would
                            // append a junk nameless card for a workflow-internal
                            // ref that never had one.
                            if self.adapter.settle_tool_call_if_present(&data.card).await {
                                self.forward_workflow_progress(data);
                            }
                        }
                        AgentStreamEvent::WorkflowProgress(data) => {
                            // A running workflow refreshes its progress roughly once a
                            // second, WHILE the assistant is still streaming its "workflow
                            // started" reply (claude runs with --include-partial-messages,
                            // so that reply arrives as deltas). Every other tool-ish arm
                            // above closes the active text segment first — doing that here
                            // would shatter that one reply into a fresh bubble per refresh.
                            //
                            // So this arm deliberately does NOT touch `active_text` /
                            // `active_thinking`. It projects the snapshot into the two
                            // frames the frontend already renders and persists them, and
                            // is otherwise invisible to the turn: no `saw_tool_or_side_effect`
                            // either, since a progress refresh is not the turn doing work.
                            self.forward_workflow_progress(data);
                            self.adapter.persist_tool_call(&data.card).await;
                            if !data.agents.is_empty() {
                                self.adapter.persist_tool_group(&data.agents).await;
                            }
                        }
                        AgentStreamEvent::Tips(data) => {
                            // Only a Success tip blocks auto-replay: it can represent
                            // completed work product. Warning/Info tips are system
                            // diagnostics (e.g. codex rejecting a mode seed against a
                            // dead thread, ELECTRON-3Q0) — counting them as visible
                            // output made every such failed attempt "unsafe to
                            // replay", so the transparent dead-anchor recovery never
                            // fired on cron turns.
                            if matches!(data.tip_type, TipType::Success) {
                                attempt.saw_visible_output = true;
                            }
                            // NOTE (upstream #4399): `ACP_EMPTY_TURN_NEEDS_AUTH`
                            // is only a *possible* auth hint — it is emitted from
                            // the agent's advertised authMethods, without any real
                            // `-32000 AuthRequired` signal. Treating it as
                            // confirmation flipped the agent to unavailable and
                            // fed the "not signed in" state back into the next
                            // turn. Only explicit error codes may do that; see
                            // `terminal_is_auth_failure`.
                            // A card that supersedes itself gets this turn's
                            // running totals before it goes anywhere, so the
                            // live frame and the persisted row agree.
                            let annotated = self.superseding_tips.annotate(data, now_ms());
                            let forwarded = match &annotated {
                                Some(data) => std::borrow::Cow::Owned(AgentStreamEvent::Tips(data.clone())),
                                None => std::borrow::Cow::Borrowed(&event),
                            };
                            self.forward_to_websocket(&forwarded);
                            if matches!(data.tip_type, TipType::Success | TipType::Warning | TipType::Info) {
                                self.adapter.persist_tip(annotated.as_ref().unwrap_or(data)).await;
                            }
                        }
                        AgentStreamEvent::CronTrigger(_)
                        | AgentStreamEvent::Permission(_)
                        | AgentStreamEvent::AcpPermission(_)
                        // Ask rides the permission lane: a raised question is a
                        // side-effect (blocks auto-replay) and must reach the ws
                        // live for the card to pop mid-turn.
                        | AgentStreamEvent::Ask(_)
                        // Plan approval rides the same lane: a submitted plan
                        // blocks the turn on the user's decision and must reach
                        // the ws live for the plan card to pop mid-turn.
                        | AgentStreamEvent::PlanApproval(_)
                        // REQ-052 Phase B: an MCP elicitation request blocks
                        // the turn on the user's answer and must reach the ws
                        // live for the elicitation card to pop mid-turn.
                        | AgentStreamEvent::Elicitation(_) => {
                            attempt.saw_tool_or_side_effect = true;
                            self.forward_to_websocket(&event);
                        }
                        AgentStreamEvent::PermissionResolved(data) => {
                            self.apply_activity_resolution(&mut tracker, &mut activity_db, &data.request_id, data.decision).await;
                        }
                        AgentStreamEvent::AskResolved(data) => {
                            self.apply_activity_resolution(&mut tracker, &mut activity_db, &data.request_id, data.decision).await;
                            // BUG-174 + BUG-201: AskResolved is internal-only
                            // (never a `message.stream` frame). Normal answers
                            // (Allow/Deny) are removed by the HTTP answer route
                            // which broadcasts `confirmation.remove`; only a
                            // stop/cancel/retract (`Unknown`, no HTTP call)
                            // needs the relay-side broadcast.
                            if data.decision == ResolutionDecision::Unknown {
                                self.broadcast_confirmation_removed(&data.request_id, None);
                            }
                        }
                        AgentStreamEvent::PlanApprovalResolved(data) => {
                            self.apply_activity_resolution(&mut tracker, &mut activity_db, &data.request_id, data.decision).await;
                            // BUG-174 + BUG-201: same contract as AskResolved —
                            // the HTTP decision route owns normal Allow/Deny
                            // removals; only Unknown (stop/cancel) broadcasts
                            // here.
                            if data.decision == ResolutionDecision::Unknown {
                                self.broadcast_confirmation_removed(&data.request_id, None);
                            }
                        }
                        AgentStreamEvent::ElicitationResolved(data) => {
                            self.apply_activity_resolution(&mut tracker, &mut activity_db, &data.request_id, data.decision).await;
                            // REQ-052 Phase B + BUG-174 + BUG-201: same removal
                            // contract — the answer route owns normal answers;
                            // only Unknown (stop/cancel) broadcasts here.
                            if data.decision == ResolutionDecision::Unknown {
                                self.broadcast_confirmation_removed(&data.request_id, None);
                            }
                        }
                        AgentStreamEvent::ConfirmationRemoved(data) => {
                            // Internal-only removal (approval cancelled / stop):
                            // broadcast `confirmation.remove` only; never a
                            // `message.stream` frame, never persisted. The
                            // producing path emits `PermissionResolved` with
                            // `Unknown` alongside it (cancelled → stopped).
                            self.broadcast_confirmation_removed(&data.id, Some(&data.call_id));
                        }
                        AgentStreamEvent::SubagentStep(_) => {
                            // REQ-049 2b: sub-agent tool-call steps only feed
                            // the TurnActivity snapshot (children of the
                            // sub-agent card). Never forward a message.stream
                            // frame, never persist a message row.
                            if let Some(tracker) = tracker.as_mut() {
                                tracker.observe(&event);
                            }
                            self.flush_turn_activity(&mut tracker, &mut activity_db).await;
                        }
                        AgentStreamEvent::MessageLifecycle(_) => {
                            // Internal-only correlation frame (mid-turn interjection
                            // Task 3): consumed by the BackgroundStreamWatcher between
                            // turns; inside a turn it is pure bookkeeping. Never
                            // forwarded to the WebSocket.
                        }
                        // Agent session titles. The BackgroundStreamWatcher is the
                        // between-turns consumer, but while it lends its receiver to
                        // an orphan-turn relay THIS relay is the only consumer — live
                        // 2026-08-19 (conv a7f2838a): claude's generate_session_title
                        // reply landed 0.6s after a CLI-initiated turn opened, the
                        // frame was dropped here, and the one-shot latch was already
                        // completed (no retry) — the placeholder name stuck forever.
                        // apply_agent_title is idempotent (same-title no-op) and
                        // name_source-guarded, so watcher+relay double-apply is safe.
                        AgentStreamEvent::AcpSessionInfo(payload) => {
                            if let Some(title) = payload
                                .get("title")
                                .and_then(serde_json::Value::as_str)
                                .map(str::trim)
                                .filter(|t| !t.is_empty())
                                && let Err(e) = crate::service::apply_agent_title(
                                    &self.repo,
                                    &self.broadcaster,
                                    &self.user_id,
                                    &self.conversation_id,
                                    title,
                                    "relay",
                                )
                                .await
                            {
                                warn!(
                                    conversation_id = %self.conversation_id,
                                    error = %e,
                                    "agent session title apply failed (relay)"
                                );
                            }
                            // The raw frame still reaches the frontend via message.stream.
                            self.forward_to_websocket(&event);
                        }
                        AgentStreamEvent::Plan(data) => {
                            // A plan is a side-channel SNAPSHOT, not turn work. It
                            // deliberately does NOT set `saw_tool_or_side_effect` (that
                            // would make an otherwise-replayable turn look unsafe to
                            // retry) and does NOT close the active text segment — a plan
                            // refresh lands mid-reply and would otherwise shatter that
                            // reply into a fresh bubble, the same reasoning as the
                            // WorkflowProgress arm above.
                            self.forward_to_websocket(&event);
                            self.adapter.persist_plan(data, &self.turn_id).await;
                        }
                        _ => {
                            self.forward_to_websocket(&event);
                        }
                    }
                }
                Err(broadcast::error::RecvError::Closed) => {
                    let elapsed_ms = now_ms() - started_at;
                    warn!(
                        target: "aionui_feedback_diagnostics",
                        diagnostic_event = "feedback.runtime.turn_terminal",
                        conversation_id = %self.conversation_id,
                        turn_id = %self.turn_id,
                        msg_id = %self.msg_id,
                        event_type = "ChannelClosed",
                        elapsed_ms,
                        text_len = full_text_buffer.len(),
                        error_code = ?RelayTerminal::ChannelClosed.code(),
                        retryable = ?RelayTerminal::ChannelClosed.retryable(),
                        saw_visible_output = attempt.saw_visible_output,
                        saw_tool_or_side_effect = attempt.saw_tool_or_side_effect,
                        persisted_assistant_output = !full_text_buffer.is_empty(),
                        // The real write result is not known until finalize()
                        // runs; see turn_terminal_final.
                        persisted_assistant_output_source = "buffer",
                        lagged_events,
                        lagged_dropped_frames,
                        "feedback.runtime.turn_terminal"
                    );

                    let deleting = self.is_deleting();
                    if deleting {
                        debug!("Skipping channel-closed DB finalization because conversation is deleting");
                    } else {
                        self.complete_active_thinking(&mut active_thinking).await;
                        let tail = channel_send_filter.finish();
                        if !tail.is_empty() {
                            attempt.saw_visible_output = true;
                            self.push_clean_text(
                                tail,
                                &mut active_text,
                                &mut full_text_buffer,
                                &mut used_primary_segment_msg_id,
                                &mut tracker,
                                &mut activity_db,
                            )
                            .await;
                        }
                        channel_send_blocks.extend(channel_send_filter.take_blocks());
                        channel_send_issues.extend(channel_send_filter.take_issues());
                        self.close_active_text_segment(
                            &mut active_text,
                            &mut text_segments,
                            &mut segment_texts,
                            "finish",
                        )
                        .await;
                    }
                    // Channel closed without finish/error — still finalize
                    let (mut outcome, persisted) = if deleting {
                        (
                            RelayOutcome {
                                system_responses: Vec::new(),
                                terminal: RelayTerminal::ChannelClosed,
                                attempt: attempt.clone(),
                            },
                            false,
                        )
                    } else {
                        self.finalize(
                            &full_text_buffer,
                            &text_segments,
                            &segment_texts,
                            FinalizeChannelOutput {
                                attachments: &channel_send_blocks,
                                issues: &channel_send_issues,
                                authoritative_result_text: false,
                            },
                            &AgentStreamEvent::Finish(aionui_ai_agent::protocol::events::FinishEventData::default()),
                            RelayTerminal::ChannelClosed,
                        )
                        .await
                    };
                    outcome.attempt = attempt.clone();
                    // upstream #4399: derived from the write that just happened,
                    // not from the in-memory buffer.
                    outcome.attempt.persisted_assistant_output = persisted;
                    info!(
                        target: "aionui_feedback_diagnostics",
                        diagnostic_event = "feedback.runtime.turn_terminal_final",
                        conversation_id = %self.conversation_id,
                        turn_id = %self.turn_id,
                        msg_id = %self.msg_id,
                        terminal_event = "ChannelClosed",
                        elapsed_ms,
                        text_len = full_text_buffer.len(),
                        persisted_assistant_output = persisted,
                        persisted_assistant_output_source = "write",
                        lagged_events,
                        lagged_dropped_frames,
                        "feedback.runtime.turn_terminal_final"
                    );
                    if let Some(tracker) = tracker.as_mut() {
                        tracker.finish(TurnActivityStatus::Stopped);
                    }
                    self.flush_turn_activity(&mut tracker, &mut activity_db).await;
                    if self.complete_turn && !deleting {
                        self.adapter
                            .complete_conversation(&self.broadcaster, &self.turn_id, None, self.send_origin)
                            .await;
                    }
                    break outcome;
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    lagged_events += 1;
                    lagged_dropped_frames += n;
                    warn!(lagged = n, "Stream relay lagged, some events dropped");
                }
            }
        }
    }

    fn is_deleting(&self) -> bool {
        self.runtime_state
            .as_ref()
            .is_some_and(|state| state.is_deleting(&self.conversation_id))
    }

    fn event_kind(event: &AgentStreamEvent) -> &'static str {
        match event {
            AgentStreamEvent::Start(_) => "Start",
            AgentStreamEvent::Text(_) => "Text",
            AgentStreamEvent::Tips(_) => "Tips",
            AgentStreamEvent::Thinking(_) => "Thinking",
            AgentStreamEvent::ToolCall(_) => "ToolCall",
            AgentStreamEvent::AcpToolCall(_) => "AcpToolCall",
            AgentStreamEvent::ToolGroup(_) => "ToolGroup",
            AgentStreamEvent::AgentStatus(_) => "AgentStatus",
            AgentStreamEvent::Plan(_) => "Plan",
            AgentStreamEvent::Permission(_) => "Permission",
            AgentStreamEvent::AcpPermission(_) => "AcpPermission",
            AgentStreamEvent::Ask(_) => "Ask",
            AgentStreamEvent::PlanApproval(_) => "PlanApproval",
            AgentStreamEvent::Elicitation(_) => "Elicitation",
            AgentStreamEvent::PermissionResolved(_) => "PermissionResolved",
            AgentStreamEvent::AskResolved(_) => "AskResolved",
            AgentStreamEvent::PlanApprovalResolved(_) => "PlanApprovalResolved",
            AgentStreamEvent::ElicitationResolved(_) => "ElicitationResolved",
            AgentStreamEvent::ConfirmationRemoved(_) => "ConfirmationRemoved",
            AgentStreamEvent::SkillSuggest(_) => "SkillSuggest",
            AgentStreamEvent::CronTrigger(_) => "CronTrigger",
            AgentStreamEvent::AcpModelInfo(_) => "AcpModelInfo",
            AgentStreamEvent::AcpModeInfo(_) => "AcpModeInfo",
            AgentStreamEvent::AcpConfigOption(_) => "AcpConfigOption",
            AgentStreamEvent::AcpSessionInfo(_) => "AcpSessionInfo",
            AgentStreamEvent::AcpContextUsage(_) => "AcpContextUsage",
            AgentStreamEvent::AcpTerminalOutput(_) => "AcpTerminalOutput",
            AgentStreamEvent::AcpPromptHookWarning(_) => "AcpPromptHookWarning",
            AgentStreamEvent::SlashCommandsUpdated(_) => "SlashCommandsUpdated",
            AgentStreamEvent::AvailableCommands(_) => "AvailableCommands",
            AgentStreamEvent::Finish(_) => "Finish",
            AgentStreamEvent::Error(_) => "Error",
            AgentStreamEvent::System(_) => "System",
            AgentStreamEvent::RequestTrace(_) => "RequestTrace",
            AgentStreamEvent::SessionAssigned(_) => "SessionAssigned",
            AgentStreamEvent::SegmentBreak => "SegmentBreak",
            AgentStreamEvent::BackendTurnBound(_) => "BackendTurnBound",
            AgentStreamEvent::WorkflowProgress(_) => "WorkflowProgress",
            AgentStreamEvent::AcpDialectSignal(_) => "AcpDialectSignal",
            AgentStreamEvent::MessageLifecycle(_) => "MessageLifecycle",
            AgentStreamEvent::ReplySuggestion(_) => "ReplySuggestion",
            AgentStreamEvent::FinalTextCandidate(_) => "FinalTextCandidate",
            AgentStreamEvent::SubagentStep(_) => "SubagentStep",
        }
    }

    fn terminal_from_event(event: &AgentStreamEvent) -> RelayTerminal {
        match event {
            AgentStreamEvent::Error(data) => RelayTerminal::Error {
                code: data.code,
                retryable: data.retryable,
            },
            AgentStreamEvent::Finish(_) => RelayTerminal::Finish,
            _ => RelayTerminal::ChannelClosed,
        }
    }

    fn mint_segment_msg_id(used_primary: &mut bool, primary_msg_id: &str) -> String {
        if !*used_primary {
            *used_primary = true;
            primary_msg_id.to_owned()
        } else {
            ConversationService::mint_msg_id()
        }
    }

    /// Sleep until the earliest of the WS throttle deadline and the DB
    /// debounce deadline (or never when idle).
    async fn activity_deadline(tracker: Option<&TurnActivityTracker>, db: &TurnActivityDbWriter) {
        let deadline_ms = match (
            tracker.and_then(TurnActivityTracker::next_deadline_ms),
            db.next_deadline_ms(),
        ) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        match deadline_ms {
            Some(deadline_ms) => {
                let now = tracker.map(TurnActivityTracker::now_ms).unwrap_or_else(now_ms);
                let wait = (deadline_ms - now).max(0) as u64;
                tokio::time::sleep(std::time::Duration::from_millis(wait)).await;
            }
            None => std::future::pending::<()>().await,
        }
    }

    /// Apply an explicit allow/deny/cancel decision to the tracker. `Unknown`
    /// means the permission was cancelled/retracted without a user choice, so
    /// its block closes as `Stopped` instead of lingering `Blocked`.
    async fn apply_activity_resolution(
        &self,
        tracker: &mut Option<TurnActivityTracker>,
        activity_db: &mut TurnActivityDbWriter,
        request_id: &str,
        decision: ResolutionDecision,
    ) {
        let Some(tracker_ref) = tracker.as_mut() else {
            return;
        };
        match decision {
            ResolutionDecision::Allow => tracker_ref.resolve_permission(request_id, true),
            ResolutionDecision::Deny => tracker_ref.resolve_permission(request_id, false),
            ResolutionDecision::Unknown => tracker_ref.cancel_permission(request_id),
        }
        self.flush_turn_activity(tracker, activity_db).await;
    }

    async fn flush_turn_activity(
        &self,
        tracker: &mut Option<TurnActivityTracker>,
        activity_db: &mut TurnActivityDbWriter,
    ) {
        if let Some(tracker_ref) = tracker.as_mut() {
            if let Some(snapshot) = tracker_ref.poll() {
                self.broadcast_turn_activity(snapshot.clone());
                let now = now_ms();
                if let Some(immediate) = activity_db.offer(snapshot, now) {
                    activity_db.persist(immediate, now).await;
                }
            }
            if let Some(counter) = &self.activity_revision_counter {
                counter.store(tracker_ref.revision(), Ordering::SeqCst);
            }
        }
        let now = now_ms();
        if let Some(due) = activity_db.take_due(now) {
            activity_db.persist(due, now).await;
        }
    }

    fn broadcast_turn_activity(&self, activity: TurnActivity) {
        let payload = TurnActivityStreamPayload {
            conversation_id: self.conversation_id.clone(),
            turn_id: self.turn_id.clone(),
            msg_id: self.msg_id.clone(),
            user_id: self.user_id.clone(),
            origin: self.send_origin.as_wire_str().to_owned(),
            backend_turn_id: self.adapter.current_backend_turn_id(),
            hidden: self.hidden,
            kind: TurnActivityStreamKind::Snapshot,
            activity,
        };
        match serde_json::to_value(&payload) {
            Ok(value) => self
                .broadcaster
                .broadcast(WebSocketMessage::new(TURN_ACTIVITY_WS_EVENT, value)),
            Err(e) => warn!(error = %ErrorChain(&e), "Failed to serialize turn activity payload"),
        }
    }

    /// Forward an agent event to connected WebSocket clients.
    #[tracing::instrument(skip_all)]
    fn forward_to_websocket(&self, event: &AgentStreamEvent) {
        self.forward_to_websocket_with_msg_id(&self.msg_id, event);
    }

    #[tracing::instrument(skip_all)]
    fn forward_to_websocket_with_msg_id(&self, msg_id: &str, event: &AgentStreamEvent) {
        let mut event_data = match serde_json::to_value(event) {
            Ok(v) => v,
            Err(e) => {
                warn!(error = %ErrorChain(&e), "Failed to serialize agent event for WebSocket");
                return;
            }
        };
        // Nested ACP SDK payloads serialise as camelCase on their own;
        // force every object key down the tree to snake_case so the
        // wire contract stays uniform.
        normalize_keys_to_snake_case(&mut event_data);

        let payload = json!({
            "conversation_id": self.conversation_id,
            "msg_id": msg_id,
            "turn_id": self.turn_id,
            "type": event_data.get("type").cloned().unwrap_or(json!("unknown")),
            "data": event_data.get("data").cloned().unwrap_or(json!({})),
            "hidden": false,
        });

        self.broadcast_stream_payload(payload);
    }

    /// BUG-174: broadcast `confirmation.remove` for a resolved internal
    /// confirmation (Ask / PlanApproval) so live cards and the sidebar waiting
    /// badge clear even when the resolution did not come from the HTTP answer
    /// route (e.g. stop/cancel emits `ResolutionDecision::Unknown`).
    ///
    /// `id == call_id == request_id` for these cards; the payload matches the
    /// service routes' `confirmation.remove` shape and only broadcasts; no
    /// `message.stream` frame is emitted (resolution frames stay internal).
    fn broadcast_confirmation_removed(&self, request_id: &str, call_id: Option<&str>) {
        let mut payload = serde_json::json!({
            "user_id": self.user_id.clone(),
            "conversation_id": self.conversation_id.clone(),
            "id": request_id,
        });
        if let Some(call_id) = call_id {
            payload["call_id"] = json!(call_id);
        }
        self.broadcaster
            .broadcast(WebSocketMessage::new("confirmation.remove", payload));
    }

    /// Push already-filtered visible text through the normal WS + persistence
    /// path (shared by the Text arm and the end-of-stream tail flush).
    async fn push_clean_text(
        &self,
        content: String,
        active_text: &mut Option<TextSegmentState>,
        full_text_buffer: &mut String,
        used_primary_segment_msg_id: &mut bool,
        tracker: &mut Option<TurnActivityTracker>,
        activity_db: &mut TurnActivityDbWriter,
    ) {
        let event = AgentStreamEvent::Text(TextEventData {
            content: content.clone(),
        });
        let segment = active_text.get_or_insert_with(|| TextSegmentState {
            id: Self::mint_segment_msg_id(used_primary_segment_msg_id, &self.msg_id),
            buffer: String::new(),
            created_at: now_ms(),
            record_created: false,
            flush_counter: 0,
        });
        if let Some(tracker) = tracker.as_mut() {
            tracker.observe(&event);
        }
        self.flush_turn_activity(tracker, activity_db).await;
        self.forward_to_websocket_with_msg_id(&segment.id, &event);
        segment.buffer.push_str(&content);
        full_text_buffer.push_str(&content);
        segment.flush_counter += 1;
        if segment.flush_counter >= FLUSH_INTERVAL {
            self.adapter.flush_text_segment(segment).await;
            segment.flush_counter = 0;
        }
    }

    /// Finalize assistant text on stream end and apply middleware rewrites.
    ///
    /// Returns the outcome plus whether the assistant's final text actually
    /// reached the DB (`persisted_assistant_output`). The caller owns the
    /// attempt summary, so the flag is handed back rather than written into
    /// `outcome.attempt` here.
    #[tracing::instrument(skip_all)]
    async fn finalize(
        &self,
        text: &str,
        text_segments: &[PersistedTextSegment],
        segment_texts: &[String],
        channel_output: FinalizeChannelOutput<'_>,
        event: &AgentStreamEvent,
        terminal: RelayTerminal,
    ) -> (RelayOutcome, bool) {
        let authoritative_result_text = channel_output.authoritative_result_text;
        let mut outcome = RelayOutcome {
            system_responses: Vec::new(),
            terminal,
            attempt: TurnAttemptSummary::default(),
        };
        let status = match event {
            AgentStreamEvent::Error(_) => "error",
            _ => "finish",
        };
        let mut persisted = false;
        let mut final_text = String::new();
        let mut rewrite_segments = false;

        if !text.is_empty() {
            let processed = self.process_final_text(text).await;
            final_text = processed.message.trim().to_owned();
            let hidden = final_text.is_empty();

            // BUG-069 H3: `text_segments` only holds bubbles whose finalize
            // write succeeded; `segment_texts` holds each bubble's raw buffer.
            // When a segment write failed (or a final-text candidate replaced
            // the turn text), the closed bubbles no longer concatenate to the
            // full turn text. Force a rewrite from the full buffer so the
            // persisted and live answer is complete instead of silently partial.
            let segments_cover_text = if text_segments.is_empty() {
                true
            } else {
                segment_texts.concat() == text
            };
            if !segments_cover_text {
                warn!(
                    conversation_id = %self.conversation_id,
                    turn_id = %self.turn_id,
                    text_len = text.len(),
                    segment_count = text_segments.len(),
                    segment_text_len = segment_texts.concat().len(),
                    authoritative_result_text,
                    "Finalized text segments do not cover the turn text; rewriting from the full buffer"
                );
            }

            rewrite_segments = processed.message != text || hidden || authoritative_result_text || !segments_cover_text;
            let write = self
                .adapter
                .persist_final_text(text_segments, status, &final_text, hidden, rewrite_segments)
                .await;
            persisted = write.wrote_primary;
            for override_event in write.overrides {
                self.send_final_text_override(&override_event.msg_id, &override_event.text, override_event.hidden);
            }

            self.send_system_responses(&processed.system_responses);
            outcome.system_responses = processed.system_responses;
        } else if let AgentStreamEvent::Error(data) = event {
            self.adapter.persist_error_tip(data).await;
        }

        // BUG-040/BUG-047: a turn that no channel relay is watching (REST /
        // desktop UI, cross-session report, or a CLI-initiated orphan turn,
        // which defaults to Rest) has its final answer handed to the channel
        // outlet so a channel-bound conversation reaches the IM side. Inbound
        // channel turns keep their own relay, and a team-mailbox wake-up stays
        // internal to the team — neither may reach a chat. The outlet repeats
        // this filter as a second guard.
        //
        // BUG-152: an attachment-only turn (visible text empty, blocks present)
        // still reaches the outlet; its segments are empty and the channel
        // layer sends the files + notices.
        if matches!(
            self.send_origin,
            crate::turn_delivery::SendOrigin::Rest | crate::turn_delivery::SendOrigin::External
        ) && matches!(outcome.terminal, RelayTerminal::Finish)
            && (!final_text.is_empty() || !channel_output.attachments.is_empty() || !channel_output.issues.is_empty())
            && let Some(port) = self.turn_delivery.as_ref()
        {
            let segments = if final_text.is_empty() {
                Vec::new()
            } else {
                build_channel_segments(
                    self.segmented_delivery,
                    rewrite_segments,
                    segment_texts,
                    text,
                    &final_text,
                )
            };
            let delivery = crate::turn_delivery::TurnOutputDelivery {
                conversation_id: self.conversation_id.clone(),
                user_id: self.user_id.clone(),
                turn_id: self.turn_id.clone(),
                msg_id: self.msg_id.clone(),
                origin: self.send_origin,
                segments,
                attachments: channel_output.attachments.to_vec(),
                issues: channel_output.issues.to_vec(),
            };
            let port = Arc::clone(port);
            // Fire-and-forget: a slow IM API must never hold the turn's
            // claim release open. The port logs its own failure.
            tokio::spawn(async move {
                port.deliver_turn_output(delivery).await;
            });
        }

        (outcome, persisted)
    }

    #[tracing::instrument(skip_all)]
    async fn complete_active_thinking(&self, active_thinking: &mut Option<ThinkingSegmentState>) {
        let Some(segment) = active_thinking.take() else {
            return;
        };
        let duration_ms = (now_ms() - segment.started_at).max(0);
        self.send_thinking_done(&segment.id, duration_ms as u64);
        self.adapter.persist_thinking_segment(segment, duration_ms as u64).await;
    }

    #[tracing::instrument(skip_all)]
    async fn close_active_text_segment(
        &self,
        active_text: &mut Option<TextSegmentState>,
        text_segments: &mut Vec<PersistedTextSegment>,
        segment_texts: &mut Vec<String>,
        status: &str,
    ) {
        let Some(text_segment) = active_text.take() else {
            return;
        };
        let buffer = text_segment.buffer.clone();
        if let Some(segment) = self.adapter.finalize_text_segment(text_segment, status).await {
            text_segments.push(segment);
            // REQ-028: one delivered segment per persisted bubble. Keep the
            // raw buffer so `finalize` can verify that the concatenation still
            // equals the turn text before it trusts the split.
            if !buffer.trim().is_empty() {
                segment_texts.push(buffer);
            }
        }
    }

    /// Send a `thinking` event with `status: "done"` to close the thinking UI.
    fn send_thinking_done(&self, msg_id: &str, duration: u64) {
        let thinking_done = AgentStreamEvent::Thinking(ThinkingEventData {
            content: String::new(),
            subject: None,
            duration: Some(duration),
            status: Some("done".into()),
        });
        self.forward_to_websocket_with_msg_id(msg_id, &thinking_done);
    }

    async fn process_final_text(&self, text: &str) -> MiddlewareResult {
        let middleware = MessageMiddleware::new_with_skill_loader(self.skill_resolver.as_ref().map(|resolver| {
            Box::new(SharedSkillResolver {
                resolver: Arc::clone(resolver),
                user_id: self.user_id.clone(),
                allowed_skill_names: self.allowed_skill_names.clone(),
            }) as Box<dyn ISkillLoadService>
        }));

        let mut processed = middleware.process(text, &self.user_id, &self.conversation_id).await;
        // Second-layer guard (BUG-152): never let a protocol marker survive a
        // middleware rewrite into the persisted/final text. Idempotent.
        let stripped = aionui_common::channel_send::strip_channel_send(&processed.message);
        if stripped != processed.message {
            processed.message = stripped;
        }
        processed
    }

    fn send_final_text_override(&self, msg_id: &str, text: &str, hidden: bool) {
        self.broadcast_stream_payload(json!({
            "conversation_id": self.conversation_id,
            "msg_id": msg_id,
            "turn_id": self.turn_id,
            "type": "content",
            "data": { "content": text },
            "hidden": hidden,
            "replace": true,
        }));
    }

    fn send_system_responses(&self, responses: &[String]) {
        for response in responses {
            self.broadcast_stream_payload(json!({
                "conversation_id": self.conversation_id,
                "msg_id": ConversationService::mint_msg_id(),
                "turn_id": self.turn_id,
                "type": "system",
                "data": response,
                "hidden": true,
            }));
        }
    }

    /// Project a workflow snapshot onto the wire as the two frame types the
    /// frontend already renders, so no new renderer is needed:
    ///
    /// - `tool_call` — the container row, keyed by the Workflow tool call's own
    ///   `call_id`, so it updates the card the user is already looking at.
    /// - `tool_group` — one entry per workflow agent, each with its own status
    ///   badge.
    ///
    /// Hand-built rather than routed through `forward_to_websocket`, which derives
    /// the wire `type` from the event's own serde tag — that would put
    /// `workflow_progress` on the wire, which no frontend arm handles (it would
    /// land in `useAcpMessage`'s `default:` and light a spurious turn timer).
    fn forward_workflow_progress(&self, data: &aionui_ai_agent::protocol::events::WorkflowProgressData) {
        let mut frames = vec![("tool_call", serde_json::to_value(&data.card))];
        // A background-task card has no per-agent roster; an EMPTY tool_group
        // would persist a junk row under a freshly minted id.
        if !data.agents.is_empty() {
            frames.push(("tool_group", serde_json::to_value(&data.agents)));
        }
        for (kind, body) in frames {
            let mut body = match body {
                Ok(v) => v,
                Err(e) => {
                    warn!(error = %ErrorChain(&e), kind, "Failed to serialize workflow progress frame");
                    continue;
                }
            };
            normalize_keys_to_snake_case(&mut body);
            self.broadcast_stream_payload(json!({
                "conversation_id": self.conversation_id,
                "msg_id": self.msg_id,
                "turn_id": self.turn_id,
                "type": kind,
                "data": body,
                "hidden": false,
            }));
        }
    }

    fn broadcast_stream_payload(&self, mut payload: serde_json::Value) {
        if let Some(obj) = payload.as_object_mut() {
            obj.entry("user_id")
                .or_insert_with(|| serde_json::Value::String(self.user_id.clone()));
            obj.entry("turn_id")
                .or_insert_with(|| serde_json::Value::String(self.turn_id.clone()));
            // BUG-044: every frame names its turn's origin so the client can
            // suppress desktop notifications for teammate-mailbox wake-ups.
            obj.entry("origin")
                .or_insert_with(|| serde_json::Value::String(self.send_origin.as_wire_str().to_owned()));
            // Fork anchoring parity with persistence: live frames carry the
            // backend turn anchor so the UI can show mid-history fork entries
            // during the session, not only after a history reload.
            if let Some(anchor) = self.adapter.current_backend_turn_id() {
                obj.entry("backend_turn_id")
                    .or_insert_with(|| serde_json::Value::String(anchor));
            }
        }
        let msg = WebSocketMessage::new("message.stream", payload);
        self.broadcaster.broadcast(msg);
    }
}

struct SharedSkillResolver {
    resolver: Arc<dyn SkillResolver>,
    user_id: String,
    allowed_skill_names: Vec<String>,
}

#[async_trait::async_trait]
impl ISkillLoadService for SharedSkillResolver {
    async fn load_skill_bodies(&self, names: &[String]) -> Vec<LoadedAgentSkill> {
        if self.allowed_skill_names.is_empty() {
            return Vec::new();
        }
        let filtered: Vec<String> = names
            .iter()
            .filter(|name| self.allowed_skill_names.iter().any(|allowed| allowed == *name))
            .cloned()
            .collect();
        self.resolver.load_skill_bodies_for_user(&self.user_id, &filtered).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stream_persistence::StreamPersistenceAdapter;
    use aionui_ai_agent::AgentError;
    use aionui_ai_agent::protocol::events::{ErrorEventData, FinishEventData, TextEventData, ThinkingEventData};
    use aionui_db::DbError;
    use aionui_db::models::MessageRow;
    use std::io::Write;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tracing::Level;
    use tracing_subscriber::fmt;

    // ── run() async tests ─────────────────────────────────────────

    #[derive(Clone)]
    struct SharedLogBuffer(Arc<Mutex<Vec<u8>>>);

    impl Write for SharedLogBuffer {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("log buffer lock").extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn capture_logs(level: Level, f: impl FnOnce()) -> String {
        let buffer = Arc::new(Mutex::new(Vec::<u8>::new()));
        let make_writer = {
            let buffer = Arc::clone(&buffer);
            move || SharedLogBuffer(Arc::clone(&buffer))
        };
        let subscriber = fmt::Subscriber::builder()
            .with_max_level(level)
            .with_writer(make_writer)
            .with_ansi(false)
            .finish();

        tracing::subscriber::with_default(subscriber, f);
        String::from_utf8(buffer.lock().expect("log buffer lock").clone()).expect("utf8 logs")
    }

    #[derive(Default)]
    struct RecordingSkillResolverForRelay {
        requested: Mutex<Vec<String>>,
        requested_user_ids: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl SkillResolver for RecordingSkillResolverForRelay {
        async fn auto_inject_names(&self) -> Vec<String> {
            Vec::new()
        }

        async fn resolve_skills(&self, _names: &[String]) -> Vec<aionui_extension::ResolvedAgentSkill> {
            Vec::new()
        }

        async fn load_skill_bodies_for_user(&self, user_id: &str, names: &[String]) -> Vec<LoadedAgentSkill> {
            self.requested_user_ids.lock().unwrap().push(user_id.to_owned());
            self.requested.lock().unwrap().extend(names.iter().cloned());
            names
                .iter()
                .map(|name| LoadedAgentSkill {
                    name: name.clone(),
                    body: format!("{name} body"),
                    source_path: std::path::PathBuf::from(format!("/src/{name}")),
                })
                .collect()
        }
    }

    #[tokio::test]
    async fn shared_skill_resolver_filters_requests_to_allowed_skill_names() {
        let concrete = Arc::new(RecordingSkillResolverForRelay::default());
        let resolver: Arc<dyn SkillResolver> = concrete.clone();
        let loader = SharedSkillResolver {
            resolver,
            user_id: "system_default_user".into(),
            allowed_skill_names: vec!["cron".into()],
        };

        let loaded = loader.load_skill_bodies(&["cron".to_owned(), "pdf".to_owned()]).await;

        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].name, "cron");
        assert_eq!(concrete.requested.lock().unwrap().as_slice(), ["cron"]);
        assert_eq!(
            concrete.requested_user_ids.lock().unwrap().as_slice(),
            ["system_default_user"]
        );
    }

    #[tokio::test]
    async fn run_text_then_finish_persists_message() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );

        let rx = tx.subscribe();

        // Send text events then finish
        tx.send(AgentStreamEvent::Text(TextEventData {
            content: "Hello ".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Text(TextEventData {
            content: "World".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let outcome = relay.consume(rx).await;
        assert!(outcome.system_responses.is_empty());
        assert_eq!(outcome.terminal, RelayTerminal::Finish);

        // Should have inserted a message with accumulated text
        let inserts = repo.take_inserts();
        assert_eq!(inserts.len(), 1);
        let msg = &inserts[0];
        assert_eq!(msg.conversation_id, "conv-1");
        assert_eq!(msg.id, "asst-1");
        assert_eq!(msg.r#type, "text");
        assert_eq!(msg.status.as_deref(), Some("finish"));

        let content: serde_json::Value = serde_json::from_str(&msg.content).unwrap();
        assert_eq!(content["content"], "Hello World");
    }

    fn agent_title_test_row(name: &str, name_source: Option<&str>) -> aionui_db::models::ConversationRow {
        let now = aionui_common::now_ms();
        aionui_db::models::ConversationRow {
            id: "conv-1".into(),
            user_id: "user-1".into(),
            name: name.into(),
            r#type: "acp".into(),
            extra: "{}".into(),
            model: None,
            status: None,
            source: None,
            channel_chat_id: None,
            pinned: false,
            pinned_at: None,
            created_at: now,
            updated_at: now,
            project_id: None,
            folder_id: None,
            name_source: name_source.map(str::to_owned),
        }
    }

    /// Live 2026-08-19 (conv a7f2838a): claude's `generate_session_title` reply
    /// landed 0.6s after the BackgroundStreamWatcher lent its receiver to a
    /// CLI-initiated orphan turn — the relay was the ONLY consumer of the title
    /// frame and dropped it, and the one-shot latch was already completed, so
    /// the conversation kept its placeholder name forever. The relay must apply
    /// titles itself (apply_agent_title is idempotent and name_source-guarded,
    /// so watcher+relay double-apply is a harmless no-op).
    #[tokio::test]
    async fn acp_session_info_applies_agent_title_at_relay_level() {
        let repo = Arc::new(RecordingRepo::new());
        *repo.conversation.lock().unwrap() = Some(agent_title_test_row("first message placeholder", None));
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );
        let rx = tx.subscribe();
        tx.send(AgentStreamEvent::AcpSessionInfo(serde_json::json!({
            "title": "Fix login bug"
        })))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        let outcome = relay.consume(rx).await;
        assert_eq!(outcome.terminal, RelayTerminal::Finish);

        let renamed = repo.conversation_updates.lock().unwrap().iter().any(|(id, u)| {
            id == "conv-1" && u.name.as_deref() == Some("Fix login bug") && u.name_source.as_deref() == Some("agent")
        });
        assert!(
            renamed,
            "relay must apply the agent title (rename + name_source='agent')"
        );
        // The raw frame still reaches the frontend via message.stream.
        let mut saw_forward = false;
        while let Ok(msg) = ws_rx.try_recv() {
            if msg.name == "message.stream" && msg.data["data"]["title"] == "Fix login bug" {
                saw_forward = true;
            }
        }
        assert!(saw_forward, "AcpSessionInfo frame must still be forwarded");
    }

    #[tokio::test]
    async fn acp_session_info_never_renames_user_owned_name() {
        let repo = Arc::new(RecordingRepo::new());
        *repo.conversation.lock().unwrap() = Some(agent_title_test_row("my name", Some("user")));
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );
        let rx = tx.subscribe();
        tx.send(AgentStreamEvent::AcpSessionInfo(serde_json::json!({
            "title": "Fix login bug"
        })))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        relay.consume(rx).await;

        assert!(
            repo.conversation_updates
                .lock()
                .unwrap()
                .iter()
                .all(|(_, u)| u.name.is_none()),
            "a user-owned name must never be overwritten by an agent title"
        );
    }

    #[tokio::test]
    async fn acp_session_info_null_title_never_renames() {
        let repo = Arc::new(RecordingRepo::new());
        *repo.conversation.lock().unwrap() = Some(agent_title_test_row("kept name", None));
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );
        let rx = tx.subscribe();
        tx.send(AgentStreamEvent::AcpSessionInfo(serde_json::json!({ "title": null })))
            .unwrap();
        tx.send(AgentStreamEvent::AcpSessionInfo(serde_json::json!({ "title": "   " })))
            .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        relay.consume(rx).await;

        assert!(
            repo.conversation_updates
                .lock()
                .unwrap()
                .iter()
                .all(|(_, u)| u.name.is_none()),
            "null/blank titles must not rename"
        );
    }

    // upstream #4399: an `ACP_EMPTY_TURN_NEEDS_AUTH` tip is a *possible* auth
    // hint, not a confirmed failure. It must still reach the user (soft copy on
    // the frontend) and must stay a benign Finish, but it may no longer be
    // upgraded into a summary-level auth signal — that self-reinforcing path
    // marked the agent unavailable and fed the state into later turns.
    #[tokio::test]
    async fn needs_auth_tip_is_forwarded_without_upgrading_the_turn() {
        use aionui_ai_agent::protocol::events::{TipType, TipsEventData};

        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );
        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::Tips(TipsEventData {
            content: String::new(),
            tip_type: TipType::Info,
            code: Some("ACP_EMPTY_TURN_NEEDS_AUTH".into()),
            params: Some(serde_json::json!({ "hint": "Run `kilo auth login` in the terminal" })),
            supersedes_key: None,
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let outcome = relay.consume(rx).await;
        assert_eq!(
            outcome.terminal,
            RelayTerminal::Finish,
            "the hint is a benign finish, not an auth error"
        );
        assert!(
            !outcome.attempt.saw_visible_output && !outcome.attempt.saw_tool_or_side_effect,
            "an informational hint is neither visible output nor a side effect"
        );

        let mut saw_tip = false;
        while let Ok(evt) = ws_rx.try_recv() {
            if evt.name == "message.stream"
                && evt.data["type"] == "tips"
                && evt.data["data"]["code"] == "ACP_EMPTY_TURN_NEEDS_AUTH"
            {
                saw_tip = true;
            }
        }
        assert!(
            saw_tip,
            "the hint must still be forwarded so the user sees the soft copy"
        );
    }

    #[tokio::test]
    async fn plain_empty_turn_tip_is_a_benign_finish() {
        use aionui_ai_agent::protocol::events::{TipType, TipsEventData};

        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);
        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );
        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::Tips(TipsEventData {
            content: String::new(),
            tip_type: TipType::Info,
            code: Some("ACP_EMPTY_TURN".into()),
            params: None,
            supersedes_key: None,
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let outcome = relay.consume(rx).await;
        assert_eq!(outcome.terminal, RelayTerminal::Finish);
        assert!(!outcome.attempt.saw_visible_output);
        assert!(!outcome.attempt.saw_tool_or_side_effect);
    }

    // issue 136586749 (F4): the new ACP_EMPTY_TURN_TOKEN_LIMIT tip is a
    // token/context-class outcome. It must still be forwarded + persisted like
    // any other Info tip, and it must remain a benign Finish.
    #[tokio::test]
    async fn token_limit_tip_is_forwarded() {
        use aionui_ai_agent::protocol::events::{TipType, TipsEventData};

        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );
        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::Tips(TipsEventData {
            content: String::new(),
            tip_type: TipType::Info,
            code: Some("ACP_EMPTY_TURN_TOKEN_LIMIT".into()),
            params: None,
            supersedes_key: None,
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let outcome = relay.consume(rx).await;
        assert_eq!(outcome.terminal, RelayTerminal::Finish);

        let inserts = repo.take_inserts();
        assert!(
            inserts.iter().any(|m| m.r#type == "tips"),
            "the token-limit Info tip is persisted"
        );

        let mut saw_tip = false;
        while let Ok(evt) = ws_rx.try_recv() {
            if evt.name == "message.stream" && evt.data["type"] == "tips" {
                saw_tip |= evt.data["data"]["code"] == "ACP_EMPTY_TURN_TOKEN_LIMIT";
            }
        }
        assert!(saw_tip, "the token-limit tip must be forwarded to the WS");
    }

    /// A workflow refreshes its progress ~1×/s WHILE the assistant is still
    /// streaming its "workflow started" reply (claude runs with
    /// `--include-partial-messages`, so that reply arrives as deltas). Every other
    /// tool-ish arm closes the active text segment first, which would shatter that
    /// one reply into a fresh bubble per refresh — a worse regression than showing
    /// nothing at all. This arm must leave the text segment alone.
    ///
    /// The `ToolCall` control below proves the test actually exercises the
    /// splitting path, rather than passing because no split could occur anyway.
    #[tokio::test]
    async fn workflow_progress_does_not_split_the_streaming_reply() {
        use aionui_ai_agent::protocol::events::tool_call::{ToolGroupEntry, ToolGroupStatus};
        use aionui_ai_agent::protocol::events::{
            TextEventData, ToolCallEventData, ToolCallStatus, WorkflowProgressData,
        };

        async fn run_with(interruption: AgentStreamEvent) -> (Vec<MessageRow>, Vec<serde_json::Value>) {
            let repo = Arc::new(RecordingRepo::new());
            let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
            let mut ws_rx = bus.subscribe();
            let (tx, _) = broadcast::channel(64);
            let relay = StreamRelay::new(
                "conv-1".into(),
                "asst-1".into(),
                "turn-1".into(),
                "user-1".into(),
                repo.clone(),
                bus.clone(),
            );
            let rx = tx.subscribe();

            tx.send(AgentStreamEvent::Text(TextEventData {
                content: "Workflow started, ".into(),
            }))
            .unwrap();
            tx.send(interruption).unwrap();
            tx.send(AgentStreamEvent::Text(TextEventData {
                content: "running in the background.".into(),
            }))
            .unwrap();
            tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
            relay.consume(rx).await;

            let mut frames = Vec::new();
            while let Ok(evt) = ws_rx.try_recv() {
                if evt.name == "message.stream" {
                    frames.push(evt.data.clone());
                }
            }
            (repo.take_inserts(), frames)
        }

        fn progress_event() -> AgentStreamEvent {
            AgentStreamEvent::WorkflowProgress(WorkflowProgressData {
                card: ToolCallEventData {
                    image: None,
                    call_id: "toolu_wf".into(),
                    name: "Workflow".into(),
                    args: serde_json::json!({"script": "phase('Run')"}),
                    status: ToolCallStatus::Running,
                    input: None,
                    output: Some("Phase 1  Run   [0/1]".into()),
                    description: Some("Run [0/1] · run:A · 1 agents".into()),
                    parent_call_id: None,
                    label: None,
                    progress: None,
                    file_changes: None,
                },
                agents: vec![ToolGroupEntry {
                    call_id: "1".into(),
                    name: "run:A".into(),
                    status: ToolGroupStatus::Executing,
                    description: Some("[P1 Run] · opus-4-8".into()),
                    progress: None,
                    file_changes: None,
                }],
                settle_only: false,
            })
        }

        let (inserts, frames) = run_with(progress_event()).await;
        let texts = inserts.iter().filter(|m| m.r#type == "text").count();
        assert_eq!(
            texts, 1,
            "the streaming reply must stay ONE message; a progress refresh may not close its segment"
        );

        // Both projections must still reach the WS, under the frame types the
        // frontend already renders — never the internal `workflow_progress` tag.
        let kinds: Vec<&str> = frames.iter().filter_map(|f| f["type"].as_str()).collect();
        assert!(
            kinds.contains(&"tool_call"),
            "container row must be forwarded: {kinds:?}"
        );
        assert!(kinds.contains(&"tool_group"), "agent rows must be forwarded: {kinds:?}");
        assert!(
            !kinds.contains(&"workflow_progress"),
            "the internal variant must never hit the wire: {kinds:?}"
        );
        let card = frames.iter().find(|f| f["type"] == "tool_call").unwrap();
        assert_eq!(card["data"]["call_id"], "toolu_wf");
        assert_eq!(
            card["data"]["name"], "Workflow",
            "identity fields survive the projection"
        );
        let group = frames.iter().find(|f| f["type"] == "tool_group").unwrap();
        assert_eq!(
            group["data"][0]["status"], "Executing",
            "tool_group's PascalCase vocabulary"
        );

        // Control: a plain ToolCall DOES split the reply. Without this, the
        // assertion above could pass simply because nothing ever splits.
        let (control_inserts, _) = run_with(AgentStreamEvent::ToolCall(ToolCallEventData {
            image: None,
            call_id: "toolu_other".into(),
            name: "Bash".into(),
            args: serde_json::Value::Null,
            status: ToolCallStatus::Running,
            input: None,
            output: None,
            description: None,
            parent_call_id: None,
            label: None,
            progress: None,
            file_changes: None,
        }))
        .await;
        assert_eq!(
            control_inserts.iter().filter(|m| m.r#type == "text").count(),
            2,
            "control: an ordinary tool call splits the reply, so the test does exercise that path"
        );
    }

    // issue 136586749 (B-3): AcpDialectSignal is an internal-only turn/near-window
    // signal. Like SegmentBreak it must never reach the WS and must not persist.
    #[tokio::test]
    async fn acp_dialect_signal_is_not_forwarded_or_persisted() {
        use aionui_ai_agent::protocol::events::{AcpDialectSignalData, AcpDialectSignalKind};

        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );
        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::AcpDialectSignal(AcpDialectSignalData {
            kind: AcpDialectSignalKind::TokenPressure,
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        relay.consume(rx).await;

        let mut saw_dialect_frame = false;
        while let Ok(evt) = ws_rx.try_recv() {
            if evt.name == "message.stream" && evt.data["type"] == "acp_dialect_signal" {
                saw_dialect_frame = true;
            }
        }
        assert!(!saw_dialect_frame, "AcpDialectSignal must never be forwarded to the WS");
        assert!(
            repo.take_inserts().is_empty(),
            "AcpDialectSignal must not be persisted as a message"
        );
    }

    #[tokio::test]
    async fn run_text_tool_text_splits_text_segments() {
        use aionui_ai_agent::protocol::events::tool_call::{ToolCallEventData, ToolCallStatus};

        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );

        let mut ws_rx = bus.subscribe();
        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::Text(TextEventData {
            content: "Alpha".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::ToolCall(ToolCallEventData {
            image: None,
            call_id: "tc-001".into(),
            name: "read_file".into(),
            args: json!({"path": "a.ts"}),
            status: ToolCallStatus::Running,
            description: None,
            parent_call_id: None,
            input: None,
            output: None,
            label: None,
            progress: None,
            file_changes: None,
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Text(TextEventData { content: "Beta".into() }))
            .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        relay.consume(rx).await;

        let inserts = repo.take_inserts();
        let text_msgs: Vec<_> = inserts.iter().filter(|msg| msg.r#type == "text").collect();
        assert_eq!(text_msgs.len(), 2, "text should split across tool boundaries");
        assert_eq!(text_msgs[0].id, "asst-1");
        assert_ne!(text_msgs[0].id, text_msgs[1].id);

        let mut text_event_msg_ids = Vec::new();
        while let Ok(evt) = ws_rx.try_recv() {
            if evt.name == "message.stream" && (evt.data["type"] == "text" || evt.data["type"] == "content") {
                text_event_msg_ids.push(evt.data["msg_id"].as_str().unwrap_or_default().to_owned());
            }
        }
        assert_eq!(text_event_msg_ids.len(), 2);
        assert_eq!(text_event_msg_ids[0], "asst-1");
        assert_ne!(text_event_msg_ids[0], text_event_msg_ids[1]);
    }

    // A SegmentBreak (emitted by the direct-CLI pump when it suppresses a
    // non-blocking Workflow's launch result) must split text into two bubbles
    // just like a tool call does — but WITHOUT terminating the relay and
    // WITHOUT being forwarded to the WebSocket as its own frame.
    #[tokio::test]
    async fn segment_break_splits_text_without_forwarding_or_terminating() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );

        let mut ws_rx = bus.subscribe();
        let rx = tx.subscribe();

        // launch reply -> SegmentBreak -> completion reply -> Finish
        tx.send(AgentStreamEvent::Text(TextEventData {
            content: "launching workflow".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::SegmentBreak).unwrap();
        tx.send(AgentStreamEvent::Text(TextEventData {
            content: "workflow done".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        relay.consume(rx).await;

        // Two persisted text segments under two different msg_ids.
        let inserts = repo.take_inserts();
        let text_msgs: Vec<_> = inserts.iter().filter(|msg| msg.r#type == "text").collect();
        assert_eq!(text_msgs.len(), 2, "SegmentBreak should split text into two segments");
        assert_eq!(text_msgs[0].id, "asst-1");
        assert_ne!(text_msgs[0].id, text_msgs[1].id);

        // The two text frames reach the WS under two msg_ids, and no
        // `segment_break` frame is ever forwarded.
        let mut text_event_msg_ids = Vec::new();
        let mut saw_segment_break_frame = false;
        while let Ok(evt) = ws_rx.try_recv() {
            if evt.name == "message.stream" {
                if evt.data["type"] == "text" || evt.data["type"] == "content" {
                    text_event_msg_ids.push(evt.data["msg_id"].as_str().unwrap_or_default().to_owned());
                }
                if evt.data["type"] == "segment_break" {
                    saw_segment_break_frame = true;
                }
            }
        }
        assert!(
            !saw_segment_break_frame,
            "SegmentBreak must never be forwarded to the WS"
        );
        assert_eq!(text_event_msg_ids.len(), 2);
        assert_eq!(text_event_msg_ids[0], "asst-1");
        assert_ne!(text_event_msg_ids[0], text_event_msg_ids[1]);
    }

    #[tokio::test]
    async fn run_error_with_no_text_stores_tips_message() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );

        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::Error(ErrorEventData::legacy(
            "Something went wrong",
            None,
        )))
        .unwrap();

        let outcome = relay.consume(rx).await;
        assert!(outcome.system_responses.is_empty());
        assert_eq!(
            outcome.terminal,
            RelayTerminal::Error {
                code: None,
                retryable: None
            }
        );

        let inserts = repo.take_inserts();
        assert_eq!(inserts.len(), 1);
        let msg = &inserts[0];
        assert_eq!(msg.r#type, "tips");
        assert_eq!(msg.status.as_deref(), Some("error"));

        let content: serde_json::Value = serde_json::from_str(&msg.content).unwrap();
        assert_eq!(content["content"], "Something went wrong");
        assert_eq!(content["type"], "error");
    }

    #[test]
    fn stream_relay_emits_feedback_runtime_terminal_log() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let captured = capture_logs(Level::INFO, || {
            runtime.block_on(async {
                let repo = Arc::new(RecordingRepo::new());
                let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
                let (tx, rx) = broadcast::channel(64);

                let relay = StreamRelay::new(
                    "conv-1".into(),
                    "asst-1".into(),
                    "turn-1".into(),
                    "user-1".into(),
                    repo,
                    bus,
                );

                tx.send(AgentStreamEvent::Error(ErrorEventData::legacy(
                    "Something went wrong",
                    None,
                )))
                .unwrap();
                drop(tx);

                relay.consume(rx).await;
            });
        });

        assert!(captured.contains("aionui_feedback_diagnostics"), "{captured}");
        assert!(captured.contains("feedback.runtime.turn_terminal"), "{captured}");
        assert!(captured.contains("conversation_id=conv-1"), "{captured}");
        assert!(captured.contains("turn_id=turn-1"), "{captured}");
        assert!(captured.contains("msg_id=asst-1"), "{captured}");
        assert!(captured.contains("event_type=Error"), "{captured}");
        assert!(captured.contains("text_len=0"), "{captured}");
    }

    #[tokio::test]
    async fn clean_retryable_error_can_be_deferred_for_replay() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let mut ws_rx = bus.subscribe();
        let (tx, rx) = broadcast::channel(8);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "msg-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        )
        .with_turn_completion(false)
        .with_defer_clean_terminal_errors(true);

        tx.send(AgentStreamEvent::Error(ErrorEventData {
            message: "temporary provider failure".into(),
            code: Some(AgentErrorCode::UnknownUpstreamError),
            ownership: None,
            detail: None,
            workspace_path: None,
            retryable: Some(true),
            feedback_recommended: None,
            resolution: None,
        }))
        .unwrap();
        drop(tx);

        let outcome = relay.consume(rx).await;

        assert_eq!(
            outcome.terminal,
            RelayTerminal::Error {
                code: Some(AgentErrorCode::UnknownUpstreamError),
                retryable: Some(true),
            }
        );
        assert!(outcome.attempt.safe_to_auto_replay());
        assert!(
            ws_rx.try_recv().is_err(),
            "clean first-attempt errors stay hidden before replay"
        );
        assert!(
            repo.take_inserts().is_empty(),
            "no assistant error tip is persisted before replay"
        );
    }

    #[tokio::test]
    async fn text_before_retryable_error_is_not_clean_for_replay() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let mut ws_rx = bus.subscribe();
        let (tx, rx) = broadcast::channel(8);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "msg-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        )
        .with_turn_completion(false)
        .with_defer_clean_terminal_errors(true);

        tx.send(AgentStreamEvent::Text(TextEventData {
            content: "partial".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Error(ErrorEventData {
            message: "temporary provider failure".into(),
            code: Some(AgentErrorCode::UnknownUpstreamError),
            ownership: None,
            detail: None,
            workspace_path: None,
            retryable: Some(true),
            feedback_recommended: None,
            resolution: None,
        }))
        .unwrap();
        drop(tx);

        let outcome = relay.consume(rx).await;

        assert!(outcome.attempt.saw_visible_output);
        assert!(!outcome.attempt.safe_to_auto_replay());
        let mut saw_error = false;
        while let Ok(event) = ws_rx.try_recv() {
            saw_error |= event.data["type"] == "error";
        }
        assert!(saw_error, "unsafe errors are still broadcast");
    }

    // ELECTRON-3Q0: a Warning/Info tip is a system diagnostic (e.g. codex
    // rejecting a mode seed against a dead thread), NOT assistant output — it
    // must not make a failed attempt unsafe to auto-replay, or the dead-anchor
    // recovery never fires on cron turns (the mode seed always precedes the send).
    #[tokio::test]
    async fn warning_tip_before_retryable_error_stays_clean_for_replay() {
        use aionui_ai_agent::protocol::events::{TipType, TipsEventData};

        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, rx) = broadcast::channel(8);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "msg-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        )
        .with_turn_completion(false)
        .with_defer_clean_terminal_errors(true);

        tx.send(AgentStreamEvent::Tips(TipsEventData {
            content: "Codex rejected mode change".into(),
            tip_type: TipType::Warning,
            code: None,
            params: None,
            supersedes_key: None,
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Error(ErrorEventData {
            message: "codex rejected the turn request: thread not found: 0199-dead".into(),
            code: Some(AgentErrorCode::UserAgentSessionNotFound),
            ownership: None,
            detail: None,
            workspace_path: None,
            retryable: Some(true),
            feedback_recommended: None,
            resolution: None,
        }))
        .unwrap();
        drop(tx);

        let outcome = relay.consume(rx).await;

        assert!(
            !outcome.attempt.saw_visible_output,
            "a Warning tip is not assistant output"
        );
        assert!(
            outcome.attempt.safe_to_auto_replay(),
            "the failed attempt must stay eligible for the dead-anchor auto-replay"
        );
    }

    #[tokio::test]
    async fn tool_call_before_retryable_error_is_not_clean_for_replay() {
        use aionui_ai_agent::protocol::events::tool_call::{ToolCallEventData, ToolCallStatus};

        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, rx) = broadcast::channel(8);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "msg-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        )
        .with_turn_completion(false)
        .with_defer_clean_terminal_errors(true);

        tx.send(AgentStreamEvent::ToolCall(ToolCallEventData {
            image: None,
            call_id: "call-1".into(),
            name: "write_file".into(),
            args: serde_json::json!({}),
            status: ToolCallStatus::Running,
            input: None,
            output: None,
            description: None,
            parent_call_id: None,
            label: None,
            progress: None,
            file_changes: None,
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Error(ErrorEventData {
            message: "temporary provider failure".into(),
            code: Some(AgentErrorCode::UnknownUpstreamError),
            ownership: None,
            detail: None,
            workspace_path: None,
            retryable: Some(true),
            feedback_recommended: None,
            resolution: None,
        }))
        .unwrap();
        drop(tx);

        let outcome = relay.consume(rx).await;

        assert!(outcome.attempt.saw_tool_or_side_effect);
        assert!(!outcome.attempt.safe_to_auto_replay());
    }

    #[tokio::test]
    async fn run_warning_tip_with_finish_persists_warning_tip() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );

        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::Tips(
            aionui_ai_agent::protocol::events::TipsEventData {
                content: String::new(),
                tip_type: aionui_ai_agent::protocol::events::TipType::Warning,
                code: Some("ACP_EMPTY_TURN".into()),
                params: None,
                supersedes_key: None,
            },
        ))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let outcome = relay.consume(rx).await;
        assert!(outcome.system_responses.is_empty());
        assert_eq!(outcome.terminal, RelayTerminal::Finish);

        let inserts = repo.take_inserts();
        assert_eq!(inserts.len(), 1);
        let msg = &inserts[0];
        assert_eq!(msg.r#type, "tips");
        assert_eq!(msg.status.as_deref(), Some("finish"));

        let content: serde_json::Value = serde_json::from_str(&msg.content).unwrap();
        assert_eq!(content["content"], "");
        assert_eq!(content["type"], "warning");
        assert_eq!(content["code"], "ACP_EMPTY_TURN");
    }

    #[tokio::test]
    async fn run_send_error_injects_error_and_completes_turn() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );

        let mut ws_rx = bus.subscribe();
        let rx = tx.subscribe();
        let (send_error_tx, send_error_rx) = tokio::sync::oneshot::channel();
        send_error_tx
            .send(AgentSendError::from_agent_error(AgentError::bad_gateway(
                "provider returned 401 invalid api key",
            )))
            .unwrap();

        let outcome = relay.consume_with_send_error(rx, send_error_rx).await;
        assert!(outcome.system_responses.is_empty());
        assert_eq!(
            outcome.terminal,
            RelayTerminal::Error {
                code: Some(aionui_api_types::AgentErrorCode::UserLlmProviderAuthFailed),
                retryable: Some(false)
            }
        );

        let inserts = repo.take_inserts();
        assert_eq!(inserts.len(), 1);
        assert_eq!(inserts[0].r#type, "tips");
        assert_eq!(inserts[0].status.as_deref(), Some("error"));
        let content: serde_json::Value = serde_json::from_str(&inserts[0].content).unwrap();
        assert_eq!(content["content"], "The model provider rejected the request");
        assert_eq!(content["type"], "error");
        assert_eq!(content["error"]["code"], "USER_LLM_PROVIDER_AUTH_FAILED");
        assert_eq!(content["error"]["ownership"], "user_llm_provider");
        assert_eq!(content["error"]["retryable"], false);
        assert_eq!(content["error"]["feedback_recommended"], false);
        assert_eq!(content["error"]["detail"], "provider returned 401 invalid api key");
        assert_eq!(content["error"]["resolution"]["kind"], "check_provider_credentials");
        assert_eq!(content["error"]["resolution"]["target"], "provider_settings");

        let mut ws_events = vec![];
        while let Ok(evt) = ws_rx.try_recv() {
            ws_events.push(evt);
        }

        let error_event = ws_events
            .iter()
            .find(|evt| evt.name == "message.stream" && evt.data["type"] == "error")
            .expect("send error should be forwarded as message.stream error");
        assert_eq!(error_event.data["data"]["code"], "USER_LLM_PROVIDER_AUTH_FAILED");
        assert_eq!(error_event.data["data"]["ownership"], "user_llm_provider");
        assert!(ws_events.iter().any(|evt| evt.name == "turn.completed"));
    }

    #[tokio::test]
    async fn run_send_error_keeps_existing_stream_error_when_it_arrives_first() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );

        let rx = tx.subscribe();
        let send_error =
            AgentSendError::from_agent_error(AgentError::bad_gateway("provider returned 401 invalid api key"));
        tx.send(AgentStreamEvent::Error(ErrorEventData::legacy(
            "stream already emitted",
            None,
        )))
        .unwrap();
        let (send_error_tx, send_error_rx) = tokio::sync::oneshot::channel();
        let delayed_send_error = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let _ = send_error_tx.send(send_error);
        });

        let outcome = relay.consume_with_send_error(rx, send_error_rx).await;
        delayed_send_error.await.unwrap();
        assert!(outcome.system_responses.is_empty());

        let inserts = repo.take_inserts();
        assert_eq!(inserts.len(), 1);
        assert_eq!(inserts[0].r#type, "tips");
        let content: serde_json::Value = serde_json::from_str(&inserts[0].content).unwrap();
        assert_eq!(content["content"], "stream already emitted");
        assert_eq!(content["type"], "error");
    }

    #[tokio::test]
    async fn run_send_error_uses_send_error_when_it_arrives_first() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );

        let rx = tx.subscribe();
        let (send_error_tx, send_error_rx) = tokio::sync::oneshot::channel();
        send_error_tx
            .send(AgentSendError::from_agent_error(AgentError::bad_gateway(
                "provider returned 401 invalid api key",
            )))
            .unwrap();
        let delayed_stream_error = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let _ = tx.send(AgentStreamEvent::Error(ErrorEventData::legacy(
                "stream already emitted",
                None,
            )));
        });

        let outcome = relay.consume_with_send_error(rx, send_error_rx).await;
        delayed_stream_error.await.unwrap();
        assert!(outcome.system_responses.is_empty());
        assert_eq!(
            outcome.terminal,
            RelayTerminal::Error {
                code: Some(aionui_api_types::AgentErrorCode::UserLlmProviderAuthFailed),
                retryable: Some(false)
            }
        );

        let inserts = repo.take_inserts();
        assert_eq!(inserts.len(), 1);
        assert_eq!(inserts[0].r#type, "tips");
        let content: serde_json::Value = serde_json::from_str(&inserts[0].content).unwrap();
        assert_eq!(content["content"], "The model provider rejected the request");
        assert_eq!(content["type"], "error");
        assert_eq!(content["error"]["resolution"]["kind"], "check_provider_credentials");
        assert_eq!(content["error"]["resolution"]["target"], "provider_settings");
    }

    #[tokio::test]
    async fn run_drops_empty_thinking_segment_without_persisting() {
        // A thinking chunk with no text must not open a segment at all: it has
        // nothing to render, and persisting it is what produced the column of blank
        // "thinking done · 0s" cards on reload. Live and reload agree because
        // NEITHER shows a card — not because both show an empty one.
        use aionui_ai_agent::protocol::events::tool_call::{ToolCallEventData, ToolCallStatus};

        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );

        let mut ws_rx = bus.subscribe();
        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::Thinking(ThinkingEventData {
            content: String::new(),
            subject: None,
            duration: None,
            status: Some("thinking".into()),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::ToolCall(ToolCallEventData {
            image: None,
            call_id: "tc-001".into(),
            name: "read_file".into(),
            args: json!({"path": "a.ts"}),
            status: ToolCallStatus::Running,
            description: None,
            parent_call_id: None,
            input: None,
            output: None,
            label: None,
            progress: None,
            file_changes: None,
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        relay.consume(rx).await;

        let inserts = repo.take_inserts();
        let thinking_msgs: Vec<_> = inserts.iter().filter(|msg| msg.r#type == "thinking").collect();
        assert!(
            thinking_msgs.is_empty(),
            "an empty thinking chunk must persist nothing, got: {thinking_msgs:?}"
        );
        // The tool row is untouched — dropping the blank thought must not swallow
        // the real content that followed it.
        assert_eq!(
            inserts.iter().filter(|msg| msg.r#type == "tool_call").count(),
            1,
            "the tool row must still be persisted"
        );

        // Nothing thinking-shaped reaches the live stream either, so the reloaded
        // view and the live view agree: no card on either side.
        let mut thinking_frames = 0;
        while let Ok(evt) = ws_rx.try_recv() {
            if evt.name == "message.stream" && evt.data["type"] == "thinking" {
                thinking_frames += 1;
            }
        }
        assert_eq!(thinking_frames, 0, "no thinking frame should reach the WebSocket");
    }

    #[tokio::test]
    async fn run_thinking_tool_thinking_splits_thinking_segments() {
        use aionui_ai_agent::protocol::events::tool_call::{ToolCallEventData, ToolCallStatus};

        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );

        let mut ws_rx = bus.subscribe();
        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::Thinking(ThinkingEventData {
            content: "Plan A".into(),
            subject: None,
            duration: None,
            status: Some("thinking".into()),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::ToolCall(ToolCallEventData {
            image: None,
            call_id: "tc-001".into(),
            name: "read_file".into(),
            args: json!({"path": "a.ts"}),
            status: ToolCallStatus::Running,
            description: None,
            parent_call_id: None,
            input: None,
            output: None,
            label: None,
            progress: None,
            file_changes: None,
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Thinking(ThinkingEventData {
            content: "Plan B".into(),
            subject: None,
            duration: None,
            status: Some("thinking".into()),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        relay.consume(rx).await;

        let inserts = repo.take_inserts();
        let thinking_msgs: Vec<_> = inserts.iter().filter(|msg| msg.r#type == "thinking").collect();
        assert_eq!(thinking_msgs.len(), 2, "thinking should split across tool boundaries");
        assert_eq!(thinking_msgs[0].msg_id.as_deref(), Some("asst-1"));
        assert_ne!(thinking_msgs[0].msg_id, thinking_msgs[1].msg_id);

        let mut done_msg_ids = Vec::new();
        while let Ok(evt) = ws_rx.try_recv() {
            if evt.name == "message.stream" && evt.data["type"] == "thinking" && evt.data["data"]["status"] == "done" {
                done_msg_ids.push(evt.data["msg_id"].as_str().unwrap_or_default().to_owned());
            }
        }
        assert_eq!(done_msg_ids.len(), 2);
        assert_eq!(done_msg_ids[0], "asst-1");
        assert_ne!(done_msg_ids[0], done_msg_ids[1]);
    }

    #[tokio::test]
    async fn run_thinking_then_text_uses_distinct_segment_ids() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );

        let mut ws_rx = bus.subscribe();
        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::Thinking(ThinkingEventData {
            content: "Plan first".into(),
            subject: None,
            duration: None,
            status: Some("thinking".into()),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Text(TextEventData {
            content: "Final answer".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        relay.consume(rx).await;

        let inserts = repo.take_inserts();
        let thinking_msgs: Vec<_> = inserts.iter().filter(|msg| msg.r#type == "thinking").collect();
        let text_msgs: Vec<_> = inserts.iter().filter(|msg| msg.r#type == "text").collect();

        assert_eq!(thinking_msgs.len(), 1);
        assert_eq!(text_msgs.len(), 1);
        assert_eq!(thinking_msgs[0].id, "asst-1");
        assert_ne!(thinking_msgs[0].id, text_msgs[0].id);

        let mut text_msg_ids = Vec::new();
        let mut thinking_done_ids = Vec::new();
        while let Ok(evt) = ws_rx.try_recv() {
            if evt.name != "message.stream" {
                continue;
            }
            if evt.data["type"] == "text" || evt.data["type"] == "content" {
                text_msg_ids.push(evt.data["msg_id"].as_str().unwrap_or_default().to_owned());
            }
            if evt.data["type"] == "thinking" && evt.data["data"]["status"] == "done" {
                thinking_done_ids.push(evt.data["msg_id"].as_str().unwrap_or_default().to_owned());
            }
        }

        assert_eq!(thinking_done_ids, vec!["asst-1".to_string()]);
        assert_eq!(text_msg_ids.len(), 1);
        assert_ne!(text_msg_ids[0], "asst-1");
    }

    #[tokio::test]
    async fn run_channel_closed_finalizes() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );

        let rx = tx.subscribe();

        // Send text then drop sender (channel closes without Finish)
        tx.send(AgentStreamEvent::Text(TextEventData {
            content: "partial".into(),
        }))
        .unwrap();
        drop(tx);

        let outcome = relay.consume(rx).await;
        assert!(outcome.system_responses.is_empty());
        assert_eq!(outcome.terminal, RelayTerminal::ChannelClosed);

        // Should still persist the partial text
        let inserts = repo.take_inserts();
        assert_eq!(inserts.len(), 1);
        let content: serde_json::Value = serde_json::from_str(&inserts[0].content).unwrap();
        assert_eq!(content["content"], "partial");
    }

    #[tokio::test]
    async fn run_broadcasts_turn_completed() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );

        // Subscribe to the bus before relay runs
        let mut ws_rx = bus.subscribe();
        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let outcome = relay.consume(rx).await;
        assert!(outcome.system_responses.is_empty());

        // Collect WebSocket events
        let mut ws_events = vec![];
        while let Ok(evt) = ws_rx.try_recv() {
            ws_events.push(evt);
        }

        // Should have turn.completed event
        let turn_event = ws_events.iter().find(|e| e.name == "turn.completed");
        assert!(turn_event.is_some());
        let data = &turn_event.unwrap().data;
        assert_eq!(data["conversation_id"], "conv-1");
        assert_eq!(data["session_id"], "conv-1");
        assert_eq!(data["turn_id"], "turn-1");
        assert_eq!(data["status"], "finished");
        assert_eq!(data["canSendMessage"], true);
        assert_eq!(data["origin"], "rest");

        let stream_event = ws_events
            .iter()
            .find(|e| e.name == "message.stream")
            .expect("finish should be forwarded as message.stream");
        assert_eq!(stream_event.data["turn_id"], "turn-1");
        assert_eq!(stream_event.data["origin"], "rest");
    }

    /// BUG-044: a turn a teammate mailbox woke up must be identifiable from both
    /// carriers the client sees — the `message.stream` finish frame and
    /// `turn.completed` — so it does not raise a desktop notification.
    #[tokio::test]
    async fn mailbox_turn_stamps_team_mailbox_origin_on_finish_and_turn_completed() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        )
        .with_send_origin(crate::turn_delivery::SendOrigin::TeamMailbox);

        let mut ws_rx = bus.subscribe();
        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        relay.consume(rx).await;

        let mut ws_events = vec![];
        while let Ok(evt) = ws_rx.try_recv() {
            ws_events.push(evt);
        }

        let turn_event = ws_events
            .iter()
            .find(|e| e.name == "turn.completed")
            .expect("turn.completed must be emitted");
        assert_eq!(turn_event.data["origin"], "team_mailbox");

        let finish_event = ws_events
            .iter()
            .find(|e| e.name == "message.stream" && e.data["type"] == "finish")
            .expect("finish must be forwarded as message.stream");
        assert_eq!(finish_event.data["origin"], "team_mailbox");
    }

    // ── Tool persistence tests ────────────────────────────────────

    /// A plan snapshot must reach the DB, not just the WebSocket: a turn that
    /// keeps running in the background has to rehydrate its plan bar when the
    /// user comes back to the conversation.
    ///
    /// One row per turn, upserted — a plan is a FULL-REPLACEMENT snapshot, so a
    /// second frame overwrites the first rather than stacking a second card.
    #[tokio::test]
    async fn run_plan_persists_message() {
        use aionui_ai_agent::protocol::events::session_updates::PlanEventData;

        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );

        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::Plan(PlanEventData {
            session_id: None,
            entries: vec![json!({"content": "step one", "status": "pending"})],
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Plan(PlanEventData {
            session_id: None,
            entries: vec![json!({"content": "step one", "status": "completed"})],
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        relay.consume(rx).await;

        let inserts = repo.take_inserts();
        let plans: Vec<_> = inserts.iter().filter(|m| m.r#type == "plan").collect();
        assert_eq!(plans.len(), 1, "one row per turn, not one per frame: {inserts:?}");

        let row = plans[0];
        assert_eq!(row.id, "plan:asst-1");
        // BARE msg_id: the live WS frame carries the turn msg_id, and the
        // renderer dedupes history against live frames on `${type}:${msg_id}`.
        assert_eq!(row.msg_id.as_deref(), Some("asst-1"));

        let updates = repo.take_updates();
        let (_, upd) = updates
            .iter()
            .find(|(id, _)| id == "plan:asst-1")
            .expect("the second frame must upsert the same row");

        let content: serde_json::Value = serde_json::from_str(upd.content.as_deref().unwrap()).unwrap();
        assert_eq!(content["entries"][0]["status"], "completed");
        // turn_id rides inside content (the column set is fixed); the plan bar
        // gates on it matching the running turn.
        assert_eq!(content["turn_id"], "turn-1");
    }

    #[tokio::test]
    async fn run_tool_call_persists_message() {
        use aionui_ai_agent::protocol::events::tool_call::{ToolCallEventData, ToolCallStatus};

        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );

        let rx = tx.subscribe();

        // First event: Running with input but no output
        tx.send(AgentStreamEvent::ToolCall(ToolCallEventData {
            image: None,
            call_id: "tc-001".into(),
            name: "image_gen".into(),
            args: json!({"prompt": "a cat"}),
            status: ToolCallStatus::Running,
            input: Some(json!({"prompt": "a cat", "size": "1024x1024"})),
            output: None,
            description: Some("Generate image".into()),
            parent_call_id: None,
            label: None,
            progress: None,
            file_changes: None,
        }))
        .unwrap();
        // Second event: Completed with output but no input
        tx.send(AgentStreamEvent::ToolCall(ToolCallEventData {
            image: None,
            call_id: "tc-001".into(),
            name: "image_gen".into(),
            args: json!({"prompt": "a cat"}),
            status: ToolCallStatus::Completed,
            input: None,
            output: Some("image.png".into()),
            description: None,
            parent_call_id: None,
            label: None,
            progress: None,
            file_changes: None,
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        relay.consume(rx).await;

        let inserts = repo.take_inserts();
        let tool_msg = inserts.iter().find(|m| m.r#type == "tool_call");
        assert!(tool_msg.is_some());
        let msg = tool_msg.unwrap();
        assert_eq!(msg.id, "tc-001");
        assert_eq!(msg.status.as_deref(), Some("work"));

        let updates = repo.take_updates();
        let tool_update = updates.iter().find(|(id, _)| id == "tc-001");
        assert!(tool_update.is_some());
        let (_, upd) = tool_update.unwrap();
        assert_eq!(upd.status, Some(Some("finish".to_owned())));

        // Verify merge: input from first event preserved, output from second event added
        let merged: serde_json::Value = serde_json::from_str(upd.content.as_deref().unwrap()).unwrap();
        assert_eq!(merged["name"], "image_gen");
        assert_eq!(merged["status"], "completed");
        assert!(
            merged.get("input").is_some() && !merged["input"].is_null(),
            "input must be preserved after merge"
        );
        assert_eq!(merged["input"]["prompt"], "a cat");
        assert_eq!(merged["output"], "image.png");
        assert_eq!(merged["description"], "Generate image");
    }

    #[tokio::test]
    async fn run_acp_tool_call_inserts_then_updates() {
        use aionui_ai_agent::protocol::events::tool_call::{
            AcpToolCallEventData, AcpToolCallSessionUpdateKind, AcpToolCallStatus, AcpToolCallUpdateData,
        };

        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );

        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::AcpToolCall(AcpToolCallEventData {
            session_id: "sess-1".into(),
            update: AcpToolCallUpdateData {
                session_update: AcpToolCallSessionUpdateKind::ToolCall,
                tool_call_id: "atc-001".into(),
                status: Some(AcpToolCallStatus::InProgress),
                title: Some("Bash".into()),
                kind: None,
                raw_input: Some(json!({"command": "mv /tmp/a /tmp/b", "description": "Move file"})),
                raw_output: None,
                content: None,
                locations: None,
            },
            meta: None,
        }))
        .unwrap();

        tx.send(AgentStreamEvent::AcpToolCall(AcpToolCallEventData {
            session_id: "sess-1".into(),
            update: AcpToolCallUpdateData {
                session_update: AcpToolCallSessionUpdateKind::ToolCallUpdate,
                tool_call_id: "atc-001".into(),
                status: Some(AcpToolCallStatus::Completed),
                title: None,
                kind: None,
                raw_input: None,
                raw_output: Some(json!("Exit code: 0\nSTDOUT:\nSTDERR:")),
                content: None,
                locations: None,
            },
            meta: None,
        }))
        .unwrap();

        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        relay.consume(rx).await;

        let inserts = repo.take_inserts();
        let acp_msg = inserts.iter().find(|m| m.r#type == "acp_tool_call");
        assert!(acp_msg.is_some());
        let msg = acp_msg.unwrap();
        assert_eq!(msg.id, "atc-001");
        assert_eq!(msg.status.as_deref(), Some("work"));

        let updates = repo.take_updates();
        let acp_update = updates.iter().find(|(id, _)| id == "atc-001");
        assert!(acp_update.is_some());
        let (_, upd) = acp_update.unwrap();
        assert_eq!(upd.status, Some(Some("finish".to_owned())));

        // Verify merge: raw_input from ToolCall is preserved, raw_output from ToolCallUpdate is added
        let merged: serde_json::Value = serde_json::from_str(upd.content.as_deref().unwrap()).unwrap();
        let update_obj = merged.get("update").unwrap();
        assert!(
            update_obj.get("raw_input").is_some(),
            "raw_input must be preserved after merge"
        );
        assert_eq!(
            update_obj
                .get("raw_input")
                .unwrap()
                .get("command")
                .unwrap()
                .as_str()
                .unwrap(),
            "mv /tmp/a /tmp/b"
        );
        assert!(
            update_obj.get("raw_output").is_some(),
            "raw_output must be present after merge"
        );
    }

    #[tokio::test]
    async fn run_acp_image_tool_call_update_persists_finish_without_base64() {
        use aionui_ai_agent::protocol::events::tool_call::{
            AcpToolCallEventData, AcpToolCallKind, AcpToolCallSessionUpdateKind, AcpToolCallStatus,
            AcpToolCallUpdateData,
        };

        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );

        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::AcpToolCall(AcpToolCallEventData {
            session_id: "sess-1".into(),
            update: AcpToolCallUpdateData {
                session_update: AcpToolCallSessionUpdateKind::ToolCall,
                tool_call_id: "ig_test_image".into(),
                status: Some(AcpToolCallStatus::InProgress),
                title: Some("Image generation".into()),
                kind: Some(AcpToolCallKind::Execute),
                raw_input: Some(json!({"prompt": "一只小猫"})),
                raw_output: None,
                content: None,
                locations: None,
            },
            meta: None,
        }))
        .unwrap();

        tx.send(AgentStreamEvent::AcpToolCall(AcpToolCallEventData {
            session_id: "sess-1".into(),
            update: AcpToolCallUpdateData {
                session_update: AcpToolCallSessionUpdateKind::ToolCallUpdate,
                tool_call_id: "ig_test_image".into(),
                status: Some(AcpToolCallStatus::Completed),
                title: None,
                kind: Some(AcpToolCallKind::Execute),
                raw_input: None,
                raw_output: Some(json!({
                    "saved_path": "/Users/test/.codex/generated_images/session/ig_test_image.png",
                    "image": {
                        "path": "/Users/test/.codex/generated_images/session/ig_test_image.png",
                        "mime_type": "image/png",
                        "source": "codex_image_generation"
                    },
                    "result_omitted": true,
                    "result_omitted_reason": "image_base64",
                    "result_bytes": 131_083
                })),
                content: None,
                locations: None,
            },
            meta: None,
        }))
        .unwrap();

        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        relay.consume(rx).await;

        let updates = repo.take_updates();
        let acp_update = updates.iter().find(|(id, _)| id == "ig_test_image");
        assert!(acp_update.is_some());
        let (_, upd) = acp_update.unwrap();
        assert_eq!(upd.status, Some(Some("finish".to_owned())));

        let content = upd.content.as_deref().unwrap();
        assert!(!content.contains("iVBORw0KGgo"));
        assert!(content.contains("result_omitted"));

        let merged: serde_json::Value = serde_json::from_str(content).unwrap();
        assert_eq!(
            merged["update"]["raw_output"]["image"]["path"],
            "/Users/test/.codex/generated_images/session/ig_test_image.png"
        );
    }

    #[tokio::test]
    async fn run_tool_group_persists_message() {
        use aionui_ai_agent::protocol::events::tool_call::{ToolGroupEntry, ToolGroupStatus};

        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);

        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );

        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::ToolGroup(vec![
            ToolGroupEntry {
                call_id: "tg-001".into(),
                name: "search".into(),
                status: ToolGroupStatus::Success,
                description: Some("Web search".into()),
                progress: None,
                file_changes: None,
            },
            ToolGroupEntry {
                call_id: "tg-002".into(),
                name: "read_file".into(),
                status: ToolGroupStatus::Success,
                description: None,
                progress: None,
                file_changes: None,
            },
        ]))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        relay.consume(rx).await;

        let inserts = repo.take_inserts();
        let group_msg = inserts.iter().find(|m| m.r#type == "tool_group");
        assert!(group_msg.is_some());
        let msg = group_msg.unwrap();
        assert_eq!(msg.id, "tg-001");
        assert_eq!(msg.status.as_deref(), Some("finish"));

        let content: serde_json::Value = serde_json::from_str(&msg.content).unwrap();
        assert!(content.is_array());
        assert_eq!(content.as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn close_active_text_segment_treats_not_found_as_deleted_conversation() {
        let repo = Arc::new(RecordingRepo::new());
        repo.set_not_found(true);
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));

        let relay = StreamRelay::new(
            "deleted-conv".into(),
            "assistant-msg".into(),
            "turn-1".into(),
            "user-1".into(),
            repo,
            bus,
        );
        let mut active_text = Some(TextSegmentState {
            id: "missing-segment".into(),
            buffer: "partial answer".into(),
            created_at: now_ms(),
            record_created: true,
            flush_counter: 0,
        });
        let mut text_segments = Vec::new();
        let mut segment_texts = Vec::new();

        relay
            .close_active_text_segment(&mut active_text, &mut text_segments, &mut segment_texts, "finish")
            .await;

        assert!(active_text.is_none());
        assert!(
            text_segments.is_empty(),
            "missing DB rows should not be treated as persisted text segments"
        );
    }

    #[tokio::test]
    async fn complete_conversation_ignores_not_found_after_delete() {
        let repo = Arc::new(RecordingRepo::new());
        repo.set_not_found(true);
        let repo: Arc<dyn IConversationRepository> = repo;
        let bus: Arc<dyn EventBroadcaster> = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let adapter =
            StreamPersistenceAdapter::new("user-test".into(), "deleted-conv".into(), "msg-1".into(), repo, None);

        adapter
            .complete_conversation(&bus, "turn-1", None, crate::turn_delivery::SendOrigin::Rest)
            .await;
    }

    #[tokio::test]
    async fn run_skips_db_finalization_when_conversation_is_deleting() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let runtime_state = Arc::new(ConversationRuntimeStateService::default());
        runtime_state.mark_deleting("deleted-conv");
        let (tx, _) = broadcast::channel(16);

        let relay = StreamRelay::new(
            "deleted-conv".into(),
            "assistant-msg".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus,
        )
        .with_runtime_state(runtime_state);
        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::Text(TextEventData {
            content: "partial answer".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let outcome = relay.consume(rx).await;

        assert_eq!(outcome.terminal, RelayTerminal::Finish);
        assert!(repo.take_inserts().is_empty());
        assert!(repo.take_updates().is_empty());
    }

    #[tokio::test]
    async fn finalize_treats_foreign_key_failure_as_deleted_conversation() {
        let repo = Arc::new(RecordingRepo::new());
        repo.set_foreign_key_failure(true);
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let relay = StreamRelay::new(
            "deleted-conv".into(),
            "assistant-msg".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus,
        );

        let (outcome, persisted) = relay
            .finalize(
                "partial answer",
                &[],
                &[],
                FinalizeChannelOutput {
                    attachments: &[],
                    issues: &[],
                    authoritative_result_text: false,
                },
                &AgentStreamEvent::Finish(FinishEventData::default()),
                RelayTerminal::Finish,
            )
            .await;

        assert_eq!(outcome.terminal, RelayTerminal::Finish);
        assert!(
            !persisted,
            "a failed fallback write must not be reported as persisted assistant output"
        );
        assert!(
            repo.take_inserts().is_empty(),
            "failed fallback writes must not be recorded as persisted messages"
        );
    }

    // upstream #4399: `persisted_assistant_output` gates `safe_to_auto_replay`,
    // so it must reflect the actual DB write, not the in-memory buffer.

    #[tokio::test]
    async fn persisted_output_is_true_when_the_write_succeeds() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);
        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );
        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::Text(TextEventData {
            content: "Hello".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let outcome = relay.consume(rx).await;
        assert_eq!(outcome.terminal, RelayTerminal::Finish);
        assert!(
            outcome.attempt.persisted_assistant_output,
            "text that reached the DB must be reported as persisted"
        );
    }

    #[tokio::test]
    async fn persisted_output_is_false_when_the_write_fails() {
        let repo = Arc::new(RecordingRepo::new());
        // Every message write fails from here on.
        repo.set_not_found(true);
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);
        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );
        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::Text(TextEventData {
            content: "Hello".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let outcome = relay.consume(rx).await;
        assert_eq!(outcome.terminal, RelayTerminal::Finish);
        assert!(
            !outcome.attempt.persisted_assistant_output,
            "a buffer that never reached the DB must not count as persisted output"
        );
    }

    #[tokio::test]
    async fn empty_turn_is_not_persisted_output() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);
        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );
        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        let outcome = relay.consume(rx).await;
        assert!(!outcome.attempt.persisted_assistant_output);
    }

    #[tokio::test]
    async fn complete_active_thinking_treats_foreign_key_failure_as_deleted_conversation() {
        let repo = Arc::new(RecordingRepo::new());
        repo.set_foreign_key_failure(true);
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let relay = StreamRelay::new(
            "deleted-conv".into(),
            "assistant-msg".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus,
        );
        let mut active_thinking = Some(ThinkingSegmentState {
            id: "thinking-1".into(),
            buffer: "working".into(),
            started_at: now_ms(),
        });

        relay.complete_active_thinking(&mut active_thinking).await;

        assert!(active_thinking.is_none());
        assert!(
            repo.take_inserts().is_empty(),
            "failed thinking writes must not be recorded as persisted messages"
        );
    }

    // ── REQ-037 turn activity ───────────────────────────────────

    fn base_relay(repo: Arc<RecordingRepo>, bus: Arc<aionui_realtime::BroadcastEventBus>) -> StreamRelay {
        StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo,
            bus,
        )
    }

    #[tokio::test]
    async fn turn_activity_ws_event_is_emitted_independently_from_message_stream() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(128));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = base_relay(repo.clone(), bus.clone())
            .with_turn_activity_enabled(true)
            .with_activity_started_at_ms(Some(12_345));
        let rx = tx.subscribe();
        tx.send(AgentStreamEvent::Thinking(ThinkingEventData {
            content: "Let me look".into(),
            subject: None,
            duration: None,
            status: None,
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Text(TextEventData {
            content: "Hello".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let outcome = relay.consume(rx).await;
        assert_eq!(outcome.terminal, RelayTerminal::Finish);

        let mut stream_names = 0usize;
        let mut activity_messages = Vec::new();
        while let Ok(msg) = ws_rx.try_recv() {
            if msg.name == "message.stream" {
                stream_names += 1;
            } else if msg.name == "message.turnActivity" {
                activity_messages.push(msg);
            }
        }
        assert!(stream_names > 0, "legacy message.stream frames must stay intact");
        assert!(!activity_messages.is_empty(), "turn activity snapshots must be emitted");

        let first = &activity_messages[0];
        let data = &first.data;
        assert_eq!(data["conversation_id"], "conv-1");
        assert_eq!(data["turn_id"], "turn-1");
        assert_eq!(data["msg_id"], "asst-1");
        assert_eq!(data["user_id"], "user-1");
        assert_eq!(data["origin"], "rest");
        assert_eq!(data["hidden"], false);
        assert_eq!(data["kind"], "snapshot");
        assert_eq!(data["activity"]["schema_version"], 1);
        assert_eq!(data["activity"]["assistant_msg_id"], "asst-1");
        assert_eq!(data["activity"]["started_at_ms"], 12_345);
        let blocks = data["activity"]["blocks"].as_array().unwrap();
        let thinking = blocks
            .iter()
            .find(|b| b["kind"] == "thinking")
            .expect("thinking block must be present");
        assert_eq!(thinking["id"], "think:asst-1");
        assert_eq!(thinking["detail_ref"]["message_id"], "asst-1");

        let last = activity_messages.last().unwrap();
        assert_eq!(last.data["activity"]["status"], "done");
        assert_eq!(last.data["activity"]["header"]["title_kind"], "WorkedFor");
        assert!(last.data["activity"]["ended_at_ms"].is_i64());

        let mut revisions: Vec<u64> = activity_messages
            .iter()
            .map(|m| m.data["activity"]["revision"].as_u64().unwrap())
            .collect();
        revisions.dedup();
        assert!(
            revisions.windows(2).all(|w| w[0] < w[1]),
            "revisions must increase: {revisions:?}"
        );
        let serialized = serde_json::to_string(first).unwrap();
        assert!(!serialized.contains(":null"), "no null fields allowed: {serialized}");
    }

    #[tokio::test]
    async fn turn_activity_feature_flag_disabled_emits_nothing() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(128));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = base_relay(repo, bus).with_turn_activity_enabled(false);
        let rx = tx.subscribe();
        tx.send(AgentStreamEvent::Text(TextEventData {
            content: "Hello".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        let outcome = relay.consume(rx).await;
        assert_eq!(outcome.terminal, RelayTerminal::Finish);
        let mut saw_stream = false;
        while let Ok(msg) = ws_rx.try_recv() {
            assert_ne!(msg.name, "message.turnActivity", "flag off must disable activity WS");
            if msg.name == "message.stream" {
                saw_stream = true;
            }
        }
        assert!(saw_stream, "legacy stream remains when activity is off");
    }

    #[tokio::test]
    async fn hidden_turn_emits_no_turn_activity() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(128));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = base_relay(repo, bus).with_turn_activity_enabled(true).with_hidden(true);
        let rx = tx.subscribe();
        tx.send(AgentStreamEvent::Text(TextEventData {
            content: "Hello".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        let _ = relay.consume(rx).await;
        let mut saw_stream = false;
        while let Ok(msg) = ws_rx.try_recv() {
            assert_ne!(msg.name, "message.turnActivity", "hidden turns emit no activity");
            if msg.name == "message.stream" {
                saw_stream = true;
            }
        }
        assert!(saw_stream);
    }

    #[tokio::test]
    async fn turn_activity_payload_carries_backend_turn_anchor() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(128));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = base_relay(repo, bus).with_turn_activity_enabled(true);
        let rx = tx.subscribe();
        tx.send(AgentStreamEvent::BackendTurnBound("turn-abc".into())).unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        let _ = relay.consume(rx).await;
        let mut found = false;
        while let Ok(msg) = ws_rx.try_recv() {
            if msg.name == "message.turnActivity" {
                assert_eq!(msg.data["backend_turn_id"], "turn-abc");
                found = true;
            }
        }
        assert!(found);
    }

    #[tokio::test]
    async fn turn_activity_revision_continues_across_attempts_of_same_turn() {
        let counter = Arc::new(AtomicU64::new(0));
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(128));
        let mut ws_rx = bus.subscribe();

        let repo1 = Arc::new(RecordingRepo::new());
        let (tx1, _) = broadcast::channel(64);
        let relay1 = base_relay(repo1, bus.clone())
            .with_turn_activity_enabled(true)
            .with_activity_revision_counter(Arc::clone(&counter));
        let rx1 = tx1.subscribe();
        tx1.send(AgentStreamEvent::Text(TextEventData {
            content: "first attempt".into(),
        }))
        .unwrap();
        tx1.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        relay1.consume(rx1).await;

        let repo2 = Arc::new(RecordingRepo::new());
        let (tx2, _) = broadcast::channel(64);
        let relay2 = base_relay(repo2, bus.clone())
            .with_turn_activity_enabled(true)
            .with_activity_revision_counter(Arc::clone(&counter));
        let rx2 = tx2.subscribe();
        tx2.send(AgentStreamEvent::Thinking(ThinkingEventData {
            content: "second attempt".into(),
            subject: None,
            duration: None,
            status: None,
        }))
        .unwrap();
        tx2.send(AgentStreamEvent::Text(TextEventData {
            content: "final".into(),
        }))
        .unwrap();
        tx2.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        relay2.consume(rx2).await;

        let mut revisions = Vec::new();
        let mut statuses = Vec::new();
        while let Ok(msg) = ws_rx.try_recv() {
            if msg.name == "message.turnActivity" {
                revisions.push(msg.data["activity"]["revision"].as_u64().unwrap());
                statuses.push(msg.data["activity"]["status"].as_str().unwrap().to_owned());
            }
        }
        assert!(
            revisions.len() >= 2,
            "expected snapshots from both attempts: {revisions:?}"
        );
        assert!(
            revisions.windows(2).all(|w| w[0] < w[1]),
            "revision must stay monotonic across attempts: {revisions:?}"
        );
        let final_status = statuses.last().unwrap();
        assert_eq!(final_status, "done", "final terminal snapshot must be delivered");
        assert_eq!(revisions.last().copied(), Some(counter.load(Ordering::SeqCst)));
    }

    async fn run_activity_events(events: Vec<AgentStreamEvent>) -> Vec<serde_json::Value> {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(128));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = base_relay(repo, bus).with_turn_activity_enabled(true);
        let rx = tx.subscribe();
        for event in events {
            tx.send(event).unwrap();
        }
        let _ = relay.consume(rx).await;
        let mut snapshots = Vec::new();
        while let Ok(msg) = ws_rx.try_recv() {
            if msg.name == "message.turnActivity" {
                snapshots.push(msg.data["activity"].clone());
            }
        }
        snapshots
    }

    #[tokio::test]
    async fn empty_cleaned_text_does_not_close_thinking_in_relay() {
        let snapshots = run_activity_events(vec![
            AgentStreamEvent::Thinking(ThinkingEventData {
                content: "looking".into(),
                subject: None,
                duration: None,
                status: None,
            }),
            // A complete channel-send protocol block filters to empty visible text.
            AgentStreamEvent::Text(TextEventData {
                content: "[AIONUI_CHANNEL_SEND]\n{\"type\":\"file\",\"path\":\"a.txt\"}\n[/AIONUI_CHANNEL_SEND]".into(),
            }),
            AgentStreamEvent::Finish(FinishEventData::default()),
        ])
        .await;
        assert_eq!(
            snapshots.len(),
            2,
            "empty cleaned text must not emit a snapshot: {snapshots:?}"
        );
        assert_eq!(snapshots[0]["status"], "running");
        let thinking = snapshots[0]["blocks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|b| b["kind"] == "thinking")
            .unwrap();
        assert_eq!(thinking["status"], "running");
        assert_eq!(snapshots[1]["status"], "done");
        let thinking_done = snapshots[1]["blocks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|b| b["kind"] == "thinking")
            .unwrap();
        assert_eq!(thinking_done["status"], "done");
    }

    #[tokio::test]
    async fn finish_tail_is_folded_into_text_note() {
        let snapshots = run_activity_events(vec![
            AgentStreamEvent::Thinking(ThinkingEventData {
                content: "looking".into(),
                subject: None,
                duration: None,
                status: None,
            }),
            // Partial marker prefix is held by the filter and released as tail on Finish.
            AgentStreamEvent::Text(TextEventData {
                content: "hello [AIONUI".into(),
            }),
            AgentStreamEvent::Finish(FinishEventData::default()),
        ])
        .await;
        let last = snapshots.last().expect("terminal snapshot");
        assert_eq!(last["status"], "done");
        let text_block = last["blocks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|b| b["kind"] == "text_note")
            .expect("text_note block");
        assert_eq!(text_block["status"], "done");
        let description = text_block["description"].as_str().unwrap_or_default();
        assert!(
            description.contains("hello [AIONUI"),
            "finish tail must enter text_note description: {description:?}"
        );
    }

    fn permission_request_event(request_id: &str) -> AgentStreamEvent {
        AgentStreamEvent::Permission(serde_json::json!({
            "request_id": request_id,
            "title": "Write file"
        }))
    }

    fn permission_resolved_event(
        request_id: &str,
        decision: aionui_ai_agent::protocol::events::ResolutionDecision,
    ) -> AgentStreamEvent {
        AgentStreamEvent::PermissionResolved(aionui_ai_agent::protocol::events::PermissionResolvedEventData {
            request_id: request_id.into(),
            decision,
        })
    }

    fn ask_resolved_event(
        request_id: &str,
        decision: aionui_ai_agent::protocol::events::ResolutionDecision,
    ) -> AgentStreamEvent {
        AgentStreamEvent::AskResolved(aionui_ai_agent::protocol::events::AskResolvedEventData {
            request_id: request_id.into(),
            decision,
        })
    }

    #[tokio::test]
    async fn permission_resolved_allow_restores_running_and_done_in_turn_activity() {
        use aionui_ai_agent::protocol::events::ResolutionDecision;
        let snapshots = run_activity_events(vec![
            permission_request_event("req-1"),
            permission_resolved_event("req-1", ResolutionDecision::Allow),
            AgentStreamEvent::Finish(FinishEventData::default()),
        ])
        .await;
        assert!(snapshots.len() >= 3, "expected blocked → running → done: {snapshots:?}");
        let blocked = snapshots
            .iter()
            .find(|s| s["status"] == "blocked")
            .expect("blocked snapshot");
        assert_eq!(blocked["header"]["title_kind"], "WaitingApproval");
        let perm = blocked["blocks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|b| b["id"] == "perm:req-1")
            .unwrap();
        assert_eq!(perm["status"], "blocked");

        let running = snapshots
            .iter()
            .find(|s| s["status"] == "running" && s["blocks"][0]["status"] == "done")
            .expect("allowed snapshot restoring running");
        assert_eq!(running["blocks"][0]["status"], "done");
        assert_ne!(running["header"]["title_kind"], "WaitingApproval");

        let last = snapshots.last().unwrap();
        assert_eq!(last["status"], "done");
        assert_eq!(last["blocks"][0]["status"], "done");
        let revisions: Vec<u64> = snapshots.iter().map(|s| s["revision"].as_u64().unwrap()).collect();
        assert!(revisions.windows(2).all(|w| w[0] < w[1]));
        let serialized = serde_json::to_string(&snapshots).unwrap();
        assert!(!serialized.contains(":null"));
    }

    #[tokio::test]
    async fn permission_resolved_deny_marks_denied_and_counts() {
        use aionui_ai_agent::protocol::events::ResolutionDecision;
        let snapshots = run_activity_events(vec![
            permission_request_event("req-2"),
            permission_resolved_event("req-2", ResolutionDecision::Deny),
            AgentStreamEvent::Finish(FinishEventData::default()),
        ])
        .await;
        let denied = snapshots
            .iter()
            .find(|s| s["blocks"][0]["status"] == "denied")
            .expect("denied snapshot");
        assert_eq!(denied["blocks"][0]["id"], "perm:req-2");
        assert_eq!(denied["header"]["counts"]["denied"], 1);
        assert_eq!(denied["status"], "running");
        let last = snapshots.last().unwrap();
        assert_eq!(last["status"], "done");
        assert_eq!(last["blocks"][0]["status"], "denied");
        assert_eq!(last["header"]["counts"]["denied"], 1);
    }

    #[tokio::test]
    async fn permission_resolved_unknown_marks_stopped_and_finish_keeps_stopped() {
        use aionui_ai_agent::protocol::events::ResolutionDecision;
        let snapshots = run_activity_events(vec![
            permission_request_event("req-3"),
            permission_resolved_event("req-3", ResolutionDecision::Unknown),
            AgentStreamEvent::Finish(FinishEventData::default()),
        ])
        .await;
        let last = snapshots.last().unwrap();
        assert_eq!(last["status"], "done");
        assert_eq!(last["blocks"][0]["id"], "perm:req-3");
        assert_eq!(
            last["blocks"][0]["status"], "stopped",
            "unknown decision is a cancel/retraction and must close the permission block as stopped: {snapshots:?}"
        );
        assert_eq!(last["header"]["counts"]["stopped"], 1);
        assert_eq!(last["header"]["counts"]["blocked"], 0);
        assert!(
            snapshots.iter().any(|s| s["status"] == "blocked"),
            "the permission request itself still starts blocked: {snapshots:?}"
        );
    }

    #[tokio::test]
    async fn ask_resolved_unknown_marks_permission_stopped() {
        use aionui_ai_agent::protocol::events::ResolutionDecision;
        let snapshots = run_activity_events(vec![
            AgentStreamEvent::Ask(serde_json::json!({
                "request_id": "ask-cancel",
                "questions": [{"question": "Continue?", "options": []}]
            })),
            ask_resolved_event("ask-cancel", ResolutionDecision::Unknown),
            AgentStreamEvent::Finish(FinishEventData::default()),
        ])
        .await;
        let last = snapshots.last().unwrap();
        let perm = last["blocks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|b| b["id"] == "perm:ask-cancel")
            .expect("ask permission block");
        assert_eq!(perm["status"], "stopped");
        assert_eq!(last["status"], "done");
        assert_eq!(last["header"]["counts"]["stopped"], 1);
        assert_eq!(last["header"]["counts"]["blocked"], 0);
    }

    #[tokio::test]
    async fn permission_cancelled_then_late_allow_keeps_stopped() {
        use aionui_ai_agent::protocol::events::ResolutionDecision;
        let snapshots = run_activity_events(vec![
            permission_request_event("req-late"),
            permission_resolved_event("req-late", ResolutionDecision::Unknown),
            permission_resolved_event("req-late", ResolutionDecision::Allow),
            AgentStreamEvent::Finish(FinishEventData::default()),
        ])
        .await;
        let last = snapshots.last().unwrap();
        assert_eq!(last["status"], "done");
        assert_eq!(last["blocks"][0]["id"], "perm:req-late");
        assert_eq!(
            last["blocks"][0]["status"], "stopped",
            "a late allow must not flip a cancelled permission back: {snapshots:?}"
        );
        assert_eq!(last["header"]["counts"]["stopped"], 1);
        assert_eq!(last["header"]["counts"]["blocked"], 0);
    }

    #[tokio::test]
    async fn ask_resolved_allow_resolves_ask_permission_block() {
        use aionui_ai_agent::protocol::events::ResolutionDecision;
        let snapshots = run_activity_events(vec![
            AgentStreamEvent::Ask(serde_json::json!({
                "request_id": "ask-1",
                "questions": [{"question": "Continue?", "options": []}]
            })),
            ask_resolved_event("ask-1", ResolutionDecision::Allow),
            AgentStreamEvent::Finish(FinishEventData::default()),
        ])
        .await;
        let resolved = snapshots
            .iter()
            .find(|s| s["status"] == "running" && s["blocks"][0]["status"] == "done")
            .expect("ask resolved snapshot");
        assert_eq!(resolved["blocks"][0]["id"], "perm:ask-1");
        assert_eq!(snapshots.last().unwrap()["status"], "done");
    }

    #[tokio::test]
    async fn resolution_frames_are_not_forwarded_to_message_stream() {
        use aionui_ai_agent::protocol::events::ResolutionDecision;
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(128));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = base_relay(repo, bus).with_turn_activity_enabled(true);
        let rx = tx.subscribe();
        tx.send(permission_request_event("req-4")).unwrap();
        tx.send(permission_resolved_event("req-4", ResolutionDecision::Allow))
            .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        let _ = relay.consume(rx).await;
        let mut saw_activity = false;
        while let Ok(msg) = ws_rx.try_recv() {
            if msg.name == "message.turnActivity" {
                saw_activity = true;
            }
            if msg.name == "message.stream" {
                let ty = msg.data["type"].as_str().unwrap_or_default();
                assert_ne!(ty, "permission_resolved");
                assert_ne!(ty, "ask_resolved");
            }
        }
        assert!(saw_activity);
    }

    #[tokio::test]
    async fn unknown_ask_plan_elicitation_resolution_broadcasts_confirmation_remove_once() {
        use aionui_ai_agent::protocol::events::{AskResolvedEventData, ResolutionDecision};
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(128));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = base_relay(repo, bus).with_turn_activity_enabled(true);
        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::Ask(serde_json::json!({
            "session_id": "conv-1",
            "request_id": "ask-stop",
            "questions": [{"question": "停止测试", "options": []}]
        })))
        .unwrap();
        tx.send(AgentStreamEvent::AskResolved(AskResolvedEventData {
            request_id: "ask-stop".into(),
            decision: ResolutionDecision::Unknown,
        }))
        .unwrap();
        tx.send(AgentStreamEvent::PlanApproval(serde_json::json!({
            "session_id": "conv-1",
            "request_id": "plan-stop",
            "plan": "# plan"
        })))
        .unwrap();
        tx.send(AgentStreamEvent::PlanApprovalResolved(AskResolvedEventData {
            request_id: "plan-stop".into(),
            decision: ResolutionDecision::Unknown,
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Elicitation(serde_json::json!({
            "session_id": "conv-1",
            "request_id": "elicit-stop",
            "message": "Provide credentials"
        })))
        .unwrap();
        tx.send(AgentStreamEvent::ElicitationResolved(AskResolvedEventData {
            request_id: "elicit-stop".into(),
            decision: ResolutionDecision::Unknown,
        }))
        .unwrap();
        // Normal answers (Allow/Deny) are broadcast by the HTTP answer route,
        // not by the relay (BUG-201).
        tx.send(AgentStreamEvent::AskResolved(AskResolvedEventData {
            request_id: "ask-allow".into(),
            decision: ResolutionDecision::Allow,
        }))
        .unwrap();
        tx.send(AgentStreamEvent::PlanApprovalResolved(AskResolvedEventData {
            request_id: "plan-deny".into(),
            decision: ResolutionDecision::Deny,
        }))
        .unwrap();
        tx.send(AgentStreamEvent::ElicitationResolved(AskResolvedEventData {
            request_id: "elicit-allow".into(),
            decision: ResolutionDecision::Allow,
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let _ = relay.consume(rx).await;

        let mut removed = Vec::new();
        while let Ok(msg) = ws_rx.try_recv() {
            if msg.name == "confirmation.remove" {
                assert_eq!(msg.data["user_id"], "user-1");
                assert_eq!(msg.data["conversation_id"], "conv-1");
                removed.push(msg.data["id"].as_str().unwrap_or_default().to_owned());
            }
            if msg.name == "message.stream" {
                let ty = msg.data["type"].as_str().unwrap_or_default();
                assert_ne!(ty, "ask_resolved");
                assert_ne!(ty, "plan_approval_resolved");
                assert_ne!(ty, "elicitation_resolved");
            }
        }
        assert_eq!(
            removed,
            vec!["ask-stop".to_owned(), "plan-stop".to_owned(), "elicit-stop".to_owned()],
            "only Unknown (cancel/retract) resolutions broadcast confirmation.remove; normal Allow/Deny answers are left to the answer route"
        );
    }

    #[tokio::test]
    async fn confirmation_removed_broadcasts_remove_and_is_internal_only() {
        use aionui_ai_agent::protocol::events::ConfirmationRemovedData;
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(128));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = base_relay(repo, bus);
        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::ConfirmationRemoved(ConfirmationRemovedData {
            id: "c1".into(),
            call_id: "call-1".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let _ = relay.consume(rx).await;

        let mut removed = 0;
        while let Ok(msg) = ws_rx.try_recv() {
            if msg.name == "confirmation.remove" {
                assert_eq!(msg.data["user_id"], "user-1");
                assert_eq!(msg.data["conversation_id"], "conv-1");
                assert_eq!(msg.data["id"], "c1");
                assert_eq!(msg.data["call_id"], "call-1");
                removed += 1;
            }
            if msg.name == "message.stream" {
                let ty = msg.data["type"].as_str().unwrap_or_default();
                assert_ne!(ty, "confirmation_removed", "internal event must never reach the wire");
                assert_ne!(ty, "acp_permission");
            }
        }
        assert_eq!(
            removed, 1,
            "exactly one confirmation.remove for the removed confirmation"
        );
    }

    #[derive(Default)]
    struct RecordingActivityRepo {
        rows: Mutex<Vec<aionui_db::TurnActivityRow>>,
        fail: AtomicBool,
    }

    #[async_trait::async_trait]
    impl aionui_db::ITurnActivityRepository for RecordingActivityRepo {
        async fn upsert(&self, _user_id: &str, row: &aionui_db::TurnActivityRow) -> Result<bool, aionui_db::DbError> {
            if self.fail.load(Ordering::SeqCst) {
                return Err(aionui_db::DbError::Init("simulated failure".into()));
            }
            self.rows.lock().unwrap().push(row.clone());
            Ok(true)
        }
        async fn get(
            &self,
            _user_id: &str,
            _conversation_id: &str,
            _turn_id: &str,
        ) -> Result<Option<aionui_db::TurnActivityRow>, aionui_db::DbError> {
            Ok(None)
        }
        async fn list_page(
            &self,
            _user_id: &str,
            _conversation_id: &str,
            _params: &aionui_db::TurnActivityPageParams,
        ) -> Result<aionui_db::TurnActivityPageResult, aionui_db::DbError> {
            Ok(Default::default())
        }
        async fn list_unfinished(&self) -> Result<Vec<aionui_db::UnfinishedTurnActivityRow>, aionui_db::DbError> {
            Ok(Vec::new())
        }
        async fn find_by_block_ref(
            &self,
            _user_id: &str,
            _conversation_id: &str,
            _block_ref: &str,
        ) -> Result<Option<aionui_db::TurnActivityRow>, aionui_db::DbError> {
            Ok(None)
        }
    }

    #[tokio::test]
    async fn turn_activity_persists_snapshots_with_terminal_immediate() {
        let repo = Arc::new(RecordingActivityRepo::default());
        let activity_repo: Arc<dyn aionui_db::ITurnActivityRepository> = repo.clone();
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(128));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = base_relay(Arc::new(RecordingRepo::new()), bus)
            .with_turn_activity_enabled(true)
            .with_turn_activity_repo(Some(activity_repo));
        let rx = tx.subscribe();
        tx.send(AgentStreamEvent::Thinking(ThinkingEventData {
            content: "persisting".into(),
            subject: None,
            duration: None,
            status: None,
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Text(TextEventData {
            content: "final answer".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        let _ = relay.consume(rx).await;

        let mut last_ws_revision = 0u64;
        while let Ok(msg) = ws_rx.try_recv() {
            if msg.name == "message.turnActivity" {
                last_ws_revision = msg.data["activity"]["revision"].as_u64().unwrap();
            }
        }
        let rows = repo.rows.lock().unwrap().clone();
        assert!(!rows.is_empty(), "snapshots must be persisted");
        let last = rows.last().unwrap();
        assert_eq!(last.status, "done");
        assert_eq!(last.revision, last_ws_revision as i64, "DB matches last WS snapshot");
        assert!(last.ended_at_ms.is_some());
        let header: serde_json::Value = serde_json::from_str(&last.header_json).unwrap();
        assert_eq!(header["title_kind"], "WorkedFor");
        let blocks: serde_json::Value = serde_json::from_str(&last.blocks_json).unwrap();
        assert!(blocks.as_array().unwrap().iter().any(|b| b["kind"] == "text_note"));
    }

    #[tokio::test]
    async fn hidden_turn_activity_is_not_persisted() {
        let repo = Arc::new(RecordingActivityRepo::default());
        let activity_repo: Arc<dyn aionui_db::ITurnActivityRepository> = repo.clone();
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);
        let relay = base_relay(Arc::new(RecordingRepo::new()), bus)
            .with_turn_activity_enabled(true)
            .with_hidden(true)
            .with_turn_activity_repo(Some(activity_repo));
        let rx = tx.subscribe();
        tx.send(AgentStreamEvent::Text(TextEventData {
            content: "secret".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        let _ = relay.consume(rx).await;
        assert!(
            repo.rows.lock().unwrap().is_empty(),
            "hidden turns must not persist activity"
        );
    }

    #[tokio::test]
    async fn turn_activity_persist_failure_does_not_block_stream() {
        let repo = Arc::new(RecordingActivityRepo::default());
        repo.fail.store(true, Ordering::SeqCst);
        let activity_repo: Arc<dyn aionui_db::ITurnActivityRepository> = repo.clone();
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(128));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = base_relay(Arc::new(RecordingRepo::new()), bus)
            .with_turn_activity_enabled(true)
            .with_turn_activity_repo(Some(activity_repo));
        let rx = tx.subscribe();
        tx.send(AgentStreamEvent::Text(TextEventData {
            content: "still streams".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        let outcome = relay.consume(rx).await;
        assert_eq!(outcome.terminal, RelayTerminal::Finish);
        let mut saw_done_activity = false;
        while let Ok(msg) = ws_rx.try_recv() {
            if msg.name == "message.turnActivity" && msg.data["activity"]["status"] == "done" {
                saw_done_activity = true;
            }
        }
        assert!(saw_done_activity, "WS activity still delivered when DB write fails");
    }

    // ── Helpers ──────────────────────────────────────────────────

    /// Recording repo that captures insert/update calls for assertions.
    struct RecordingRepo {
        inserts: Mutex<Vec<MessageRow>>,
        updates: Mutex<Vec<(String, aionui_db::MessageRowUpdate)>>,
        /// Optional conversation row served by `get` (agent-title tests).
        conversation: Mutex<Option<aionui_db::models::ConversationRow>>,
        /// Conversation-level updates recorded by `update` (agent-title tests).
        conversation_updates: Mutex<Vec<(String, aionui_db::ConversationRowUpdate)>>,
        not_found: AtomicBool,
        foreign_key_failure: AtomicBool,
        /// BUG-069 H3 failure injection: one-shot update_message failure.
        fail_next_update_message: AtomicBool,
        /// BUG-069 H3 failure injection: every update_message call fails.
        fail_update_message: AtomicBool,
        /// BUG-069 H3 failure injection: one-shot insert_message failure.
        fail_next_insert_message: AtomicBool,
    }

    impl RecordingRepo {
        fn new() -> Self {
            Self {
                inserts: Mutex::new(vec![]),
                updates: Mutex::new(vec![]),
                conversation: Mutex::new(None),
                conversation_updates: Mutex::new(vec![]),
                not_found: AtomicBool::new(false),
                foreign_key_failure: AtomicBool::new(false),
                fail_next_update_message: AtomicBool::new(false),
                fail_update_message: AtomicBool::new(false),
                fail_next_insert_message: AtomicBool::new(false),
            }
        }

        fn set_not_found(&self, value: bool) {
            self.not_found.store(value, Ordering::Release);
        }

        fn set_foreign_key_failure(&self, value: bool) {
            self.foreign_key_failure.store(value, Ordering::Release);
        }

        fn set_fail_next_update_message(&self, value: bool) {
            self.fail_next_update_message.store(value, Ordering::Release);
        }

        fn set_fail_update_message(&self, value: bool) {
            self.fail_update_message.store(value, Ordering::Release);
        }

        fn set_fail_next_insert_message(&self, value: bool) {
            self.fail_next_insert_message.store(value, Ordering::Release);
        }

        fn take_inserts(&self) -> Vec<MessageRow> {
            std::mem::take(&mut self.inserts.lock().unwrap())
        }

        #[allow(dead_code)]
        fn take_updates(&self) -> Vec<(String, aionui_db::MessageRowUpdate)> {
            std::mem::take(&mut self.updates.lock().unwrap())
        }

        fn merged_row(existing: &MessageRow, incoming: &MessageRow) -> MessageRow {
            let preserve_terminal_status = matches!(existing.status.as_deref(), Some("finish" | "error"))
                && incoming.status.as_deref() == Some("work");
            let mut content = Self::merge_json_content(&existing.content, &incoming.content);
            if preserve_terminal_status {
                content = Self::preserve_json_status(&content, &existing.content, &existing.r#type);
            }

            let mut merged = existing.clone();
            merged.content = content;
            merged.status = if preserve_terminal_status {
                existing.status.clone()
            } else {
                incoming.status.clone()
            };
            merged.hidden = incoming.hidden;
            merged
        }

        fn merge_json_content(existing_json: &str, incoming_json: &str) -> String {
            let mut existing: serde_json::Value = serde_json::from_str(existing_json).unwrap_or_default();
            let incoming: serde_json::Value = serde_json::from_str(incoming_json).unwrap_or_default();
            Self::merge_json_value(&mut existing, incoming);
            existing.to_string()
        }

        fn merge_json_value(existing: &mut serde_json::Value, incoming: serde_json::Value) {
            match (existing, incoming) {
                (serde_json::Value::Object(existing_obj), serde_json::Value::Object(incoming_obj)) => {
                    for (key, value) in incoming_obj {
                        if !value.is_null() {
                            if let Some(existing_value) = existing_obj.get_mut(&key) {
                                Self::merge_json_value(existing_value, value);
                            } else {
                                existing_obj.insert(key, value);
                            }
                        }
                    }
                }
                (existing_value, incoming_value) => {
                    if !incoming_value.is_null() {
                        *existing_value = incoming_value;
                    }
                }
            }
        }

        fn preserve_json_status(merged_json: &str, existing_json: &str, msg_type: &str) -> String {
            let mut merged: serde_json::Value = serde_json::from_str(merged_json).unwrap_or_default();
            let existing: serde_json::Value = serde_json::from_str(existing_json).unwrap_or_default();
            let status = if msg_type == "acp_tool_call" {
                existing.pointer("/update/status").cloned()
            } else {
                existing.get("status").cloned()
            };

            if let Some(status) = status {
                if msg_type == "acp_tool_call" {
                    if let Some(update) = merged.get_mut("update").and_then(|value| value.as_object_mut()) {
                        update.insert("status".into(), status);
                    }
                } else if let Some(object) = merged.as_object_mut() {
                    object.insert("status".into(), status);
                }
            }

            merged.to_string()
        }
    }

    #[async_trait::async_trait]
    impl IConversationRepository for RecordingRepo {
        async fn get(&self, _user_id: &str, _id: &str) -> Result<Option<aionui_db::models::ConversationRow>, DbError> {
            Ok(self.conversation.lock().unwrap().clone())
        }
        async fn owner_user_id(&self, _id: &str) -> Result<Option<String>, DbError> {
            Ok(Some("user-1".into()))
        }
        async fn create(&self, _row: &aionui_db::models::ConversationRow) -> Result<(), DbError> {
            Ok(())
        }
        async fn update(
            &self,
            _user_id: &str,
            id: &str,
            updates: &aionui_db::ConversationRowUpdate,
        ) -> Result<(), DbError> {
            if self.not_found.load(Ordering::Acquire) {
                return Err(DbError::NotFound("Conversation deleted-conv not found".into()));
            }
            self.conversation_updates
                .lock()
                .unwrap()
                .push((id.to_string(), updates.clone()));
            Ok(())
        }
        async fn delete(&self, _user_id: &str, _id: &str) -> Result<(), DbError> {
            Ok(())
        }
        async fn list_paginated(
            &self,
            _user_id: &str,
            _filters: &aionui_db::ConversationFilters,
        ) -> Result<aionui_common::PaginatedResult<aionui_db::models::ConversationRow>, DbError> {
            Ok(aionui_common::PaginatedResult {
                items: vec![],
                total: 0,
                has_more: false,
            })
        }
        async fn find_by_source_and_chat(
            &self,
            _user_id: &str,
            _source: &str,
            _chat_id: &str,
            _agent_type: &str,
        ) -> Result<Option<aionui_db::models::ConversationRow>, DbError> {
            Ok(None)
        }
        async fn list_by_cron_job(
            &self,
            _user_id: &str,
            _cron_job_id: &str,
        ) -> Result<Vec<aionui_db::models::ConversationRow>, DbError> {
            Ok(vec![])
        }
        async fn list_associated(
            &self,
            _user_id: &str,
            _conversation_id: &str,
        ) -> Result<Vec<aionui_db::models::ConversationRow>, DbError> {
            Ok(vec![])
        }
        async fn list_messages_page(
            &self,
            _user_id: &str,
            _conv_id: &str,
            _params: &aionui_db::MessagePageParams,
        ) -> Result<aionui_db::MessagePageResult, DbError> {
            Ok(aionui_db::MessagePageResult {
                items: vec![],
                has_more_before: false,
                has_more_after: false,
            })
        }
        async fn insert_message(&self, _user_id: &str, row: &MessageRow) -> Result<(), DbError> {
            if self.not_found.load(Ordering::Acquire) {
                return Err(DbError::NotFound(format!("Message '{}'", row.id)));
            }
            if self.foreign_key_failure.load(Ordering::Acquire) {
                return Err(DbError::Init("FOREIGN KEY constraint failed".into()));
            }
            if self.fail_next_insert_message.swap(false, Ordering::AcqRel) {
                return Err(DbError::Init("simulated insert_message failure".into()));
            }
            self.inserts.lock().unwrap().push(row.clone());
            Ok(())
        }
        async fn upsert_message(&self, _user_id: &str, row: &MessageRow) -> Result<(), DbError> {
            if self.not_found.load(Ordering::Acquire) {
                return Err(DbError::NotFound(format!("Message '{}'", row.id)));
            }
            if self.foreign_key_failure.load(Ordering::Acquire) {
                return Err(DbError::Init("FOREIGN KEY constraint failed".into()));
            }

            let mut inserts = self.inserts.lock().unwrap();
            if let Some(existing) = inserts.iter().find(|message| message.id == row.id) {
                let merged = Self::merged_row(existing, row);
                self.updates.lock().unwrap().push((
                    row.id.clone(),
                    aionui_db::MessageRowUpdate {
                        content: Some(merged.content),
                        status: Some(merged.status),
                        hidden: Some(merged.hidden),
                    },
                ));
            } else {
                inserts.push(row.clone());
            }
            Ok(())
        }
        async fn update_message(
            &self,
            _user_id: &str,
            _conversation_id: &str,
            id: &str,
            updates: &aionui_db::MessageRowUpdate,
        ) -> Result<(), DbError> {
            if self.not_found.load(Ordering::Acquire) {
                return Err(DbError::NotFound(format!("Message '{id}' not found")));
            }
            if self.fail_update_message.load(Ordering::Acquire)
                || self.fail_next_update_message.swap(false, Ordering::AcqRel)
            {
                return Err(DbError::Init(format!("simulated update_message failure for '{id}'")));
            }
            self.updates.lock().unwrap().push((id.to_owned(), updates.clone()));
            Ok(())
        }
        async fn delete_messages_by_conversation(&self, _user_id: &str, _conv_id: &str) -> Result<(), DbError> {
            Ok(())
        }
        async fn get_message_by_msg_id(
            &self,
            _user_id: &str,
            _conv_id: &str,
            msg_id: &str,
            msg_type: &str,
        ) -> Result<Option<MessageRow>, DbError> {
            let inserts = self.inserts.lock().unwrap();
            Ok(inserts
                .iter()
                .find(|m| m.msg_id.as_deref() == Some(msg_id) && m.r#type == msg_type)
                .cloned())
        }
        async fn search_messages(
            &self,
            _params: aionui_db::SearchMessagesParams<'_>,
        ) -> Result<aionui_common::PaginatedResult<aionui_db::MessageSearchRow>, DbError> {
            Ok(aionui_common::PaginatedResult {
                items: vec![],
                total: 0,
                has_more: false,
            })
        }
    }

    // ── BUG-040: external-turn channel delivery ────────────────────

    #[derive(Default)]
    struct RecordingDeliveryPort {
        deliveries: Mutex<Vec<crate::turn_delivery::TurnOutputDelivery>>,
    }

    #[async_trait::async_trait]
    impl crate::turn_delivery::ExternalTurnDeliveryPort for RecordingDeliveryPort {
        async fn deliver_turn_output(&self, delivery: crate::turn_delivery::TurnOutputDelivery) {
            self.deliveries.lock().unwrap().push(delivery);
        }
    }

    async fn run_relay_with_origin(origin: crate::turn_delivery::SendOrigin) -> Arc<RecordingDeliveryPort> {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let port = Arc::new(RecordingDeliveryPort::default());
        let (tx, rx) = broadcast::channel(8);
        let relay = StreamRelay::new(
            "conv-1".into(),
            "msg-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo,
            bus,
        )
        .with_send_origin(origin)
        .with_turn_delivery(Some(port.clone()));
        tx.send(AgentStreamEvent::Text(TextEventData {
            content: "report body".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        drop(tx);
        relay.consume(rx).await;
        // The delivery is fire-and-forget; give the spawned task a moment.
        for _ in 0..40 {
            if !port.deliveries.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        port
    }

    #[tokio::test]
    async fn external_turn_is_delivered_to_the_channel_port_once() {
        let port = run_relay_with_origin(crate::turn_delivery::SendOrigin::External).await;
        let deliveries = port.deliveries.lock().unwrap();
        assert_eq!(deliveries.len(), 1, "one external turn → one delivery");
        assert_eq!(deliveries[0].turn_id, "turn-1");
        assert_eq!(deliveries[0].msg_id, "msg-1");
        assert_eq!(deliveries[0].origin, crate::turn_delivery::SendOrigin::External);
        assert_eq!(deliveries[0].segments.len(), 1);
        assert_eq!(deliveries[0].segments[0].text, "report body");
    }

    #[tokio::test]
    async fn rest_and_external_origins_reach_the_channel_port() {
        // BUG-047: a channel-bound conversation must deliver answers started by
        // the desktop (REST) or by an external caller, including a
        // CLI-initiated orphan turn, which defaults to Rest.
        for origin in [
            crate::turn_delivery::SendOrigin::Rest,
            crate::turn_delivery::SendOrigin::External,
        ] {
            let port = run_relay_with_origin(origin).await;
            let deliveries = port.deliveries.lock().unwrap();
            assert_eq!(deliveries.len(), 1, "{origin:?} turn → exactly one delivery");
            assert_eq!(deliveries[0].origin, origin);
        }
    }

    #[tokio::test]
    async fn team_mailbox_turn_never_reaches_the_channel_port() {
        // A team-mailbox wake-up is internal team traffic: it must not leak to
        // an IM chat even when the conversation is channel-bound.
        let port = run_relay_with_origin(crate::turn_delivery::SendOrigin::TeamMailbox).await;
        assert!(
            port.deliveries.lock().unwrap().is_empty(),
            "a team-mailbox turn must stay inside the team"
        );
    }

    // ── REQ-028: segmented channel delivery ────────────────────────

    fn text_event(content: &str) -> AgentStreamEvent {
        AgentStreamEvent::Text(TextEventData {
            content: content.into(),
        })
    }

    fn tool_call_event() -> AgentStreamEvent {
        use aionui_ai_agent::protocol::events::tool_call::{ToolCallEventData, ToolCallStatus};
        AgentStreamEvent::ToolCall(ToolCallEventData {
            image: None,
            call_id: "call-1".into(),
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
        })
    }

    async fn run_relay_with_events(segmented: bool, events: Vec<AgentStreamEvent>) -> Arc<RecordingDeliveryPort> {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let port = Arc::new(RecordingDeliveryPort::default());
        let (tx, rx) = broadcast::channel(16);
        let relay = StreamRelay::new(
            "conv-1".into(),
            "msg-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo,
            bus,
        )
        .with_send_origin(crate::turn_delivery::SendOrigin::External)
        .with_turn_delivery(Some(port.clone()))
        .with_segmented_delivery(segmented);
        for event in events {
            tx.send(event).unwrap();
        }
        drop(tx);
        relay.consume(rx).await;
        for _ in 0..40 {
            if !port.deliveries.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        port
    }

    #[tokio::test]
    async fn segmented_delivery_sends_one_channel_segment_per_app_bubble() {
        let port = run_relay_with_events(
            true,
            vec![
                text_event("first bubble"),
                tool_call_event(),
                text_event("second bubble"),
                AgentStreamEvent::Finish(FinishEventData::default()),
            ],
        )
        .await;
        let deliveries = port.deliveries.lock().unwrap();
        assert_eq!(deliveries.len(), 1);
        let segments = &deliveries[0].segments;
        assert_eq!(segments.len(), 2, "text→tool→text must become two IM messages");
        assert_eq!(segments[0].index, 0);
        assert_eq!(segments[0].text, "first bubble");
        assert_eq!(segments[1].index, 1);
        assert_eq!(segments[1].text, "second bubble");
    }

    #[tokio::test]
    async fn segmented_delivery_off_collapses_the_turn_to_one_segment() {
        let port = run_relay_with_events(
            false,
            vec![
                text_event("first bubble"),
                tool_call_event(),
                text_event("second bubble"),
                AgentStreamEvent::Finish(FinishEventData::default()),
            ],
        )
        .await;
        let deliveries = port.deliveries.lock().unwrap();
        assert_eq!(deliveries.len(), 1);
        let segments = &deliveries[0].segments;
        assert_eq!(segments.len(), 1, "switch off keeps the pre-REQ-028 behaviour");
        assert_eq!(segments[0].text, "first bubblesecond bubble");
    }

    #[test]
    fn channel_segments_skip_empty_bubbles() {
        let bubbles = vec!["  ".to_owned(), "alpha".to_owned(), String::new(), "beta".to_owned()];
        let segments = build_channel_segments(true, false, &bubbles, "  alphabeta", "alphabeta");
        // concat is "  alphabeta" == full_text, so the split is trusted; empty
        // bubbles produce no IM message and indices stay contiguous.
        assert_eq!(segments.len(), 2);
        assert_eq!(
            segments[0],
            crate::turn_delivery::TurnOutputSegment {
                index: 0,
                text: "alpha".into()
            }
        );
        assert_eq!(
            segments[1],
            crate::turn_delivery::TurnOutputSegment {
                index: 1,
                text: "beta".into()
            }
        );
    }

    #[test]
    fn channel_segments_fall_back_to_one_when_the_middleware_rewrote_the_turn() {
        let bubbles = vec!["first".to_owned(), "second".to_owned()];
        let segments = build_channel_segments(true, true, &bubbles, "firstsecond", "rewritten");
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].text, "rewritten");
    }

    #[test]
    fn channel_segments_fall_back_when_bubbles_do_not_cover_the_turn() {
        let bubbles = vec!["first".to_owned()];
        let segments = build_channel_segments(true, false, &bubbles, "firstsecond", "firstsecond");
        assert_eq!(
            segments.len(),
            1,
            "one captured bubble for two bubbles' text is untrusted"
        );
        assert_eq!(segments[0].text, "firstsecond");
    }

    #[test]
    fn channel_segments_merge_trailing_bubbles_past_the_cap() {
        let bubbles: Vec<String> = (0..10).map(|index| format!("b{index}")).collect();
        let full: String = bubbles.concat();
        let segments = build_channel_segments(true, false, &bubbles, &full, &full);
        let cap = aionui_common::feature_flags::CHANNEL_MAX_DELIVERY_SEGMENTS;
        assert_eq!(segments.len(), cap);
        assert_eq!(
            segments.last().unwrap().text,
            "b7

b8

b9"
        );
        assert!(segments.windows(2).all(|pair| pair[1].index == pair[0].index + 1));
    }

    #[tokio::test]
    async fn inbound_channel_turn_never_reaches_the_channel_port() {
        let port = run_relay_with_origin(crate::turn_delivery::SendOrigin::ChannelInbound).await;
        assert!(
            port.deliveries.lock().unwrap().is_empty(),
            "an inbound channel turn is streamed by its own relay, never the outlet"
        );
    }

    // ── BUG-152: AIONUI_CHANNEL_SEND stripping + attachment delivery ──

    fn channel_send_block_json(path: &str, caption: &str) -> String {
        format!(
            "[AIONUI_CHANNEL_SEND]\n{{\"type\":\"file\",\"path\":\"{path}\",\"fileName\":\"report.pdf\",\"caption\":\"{caption}\"}}\n[/AIONUI_CHANNEL_SEND]"
        )
    }

    #[tokio::test]
    async fn channel_send_markers_never_reach_ws_or_persistence() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let mut ws_rx = bus.subscribe();
        let port = Arc::new(RecordingDeliveryPort::default());
        let (tx, rx) = broadcast::channel(16);
        let relay = StreamRelay::new(
            "conv-1".into(),
            "msg-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus,
        )
        .with_send_origin(crate::turn_delivery::SendOrigin::External)
        .with_turn_delivery(Some(port.clone()));
        let block = channel_send_block_json("out/a.pdf", "周报");
        tx.send(text_event(&format!("before {block} after"))).unwrap();
        // The marker split across two chunks must not flash mid-stream either.
        let split = block.len() / 2;
        tx.send(text_event(&format!("x{}", &block[..split]))).unwrap();
        tx.send(text_event(&block[split..])).unwrap();
        tx.send(text_event("\nfinal line")).unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        drop(tx);
        let _outcome = relay.consume(rx).await;

        // No live WS frame ever carried the marker or block body.
        let mut frames = Vec::new();
        while let Ok(evt) = ws_rx.try_recv() {
            let serialized = serde_json::to_string(&evt.data).unwrap();
            assert!(
                !serialized.contains("AIONUI_CHANNEL_SEND") && !serialized.contains("out/a.pdf"),
                "marker leaked on WS: {serialized}"
            );
            frames.push(serialized);
        }
        assert!(!frames.is_empty(), "expected live WS frames");

        // Persisted rows contain clean visible text only.
        let inserts = repo.take_inserts();
        for row in &inserts {
            assert!(
                !row.content.contains("AIONUI_CHANNEL_SEND"),
                "marker persisted: {}",
                row.content
            );
        }
        assert!(
            inserts
                .iter()
                .any(|row| row.content.contains("before") && row.content.contains("final line")),
            "clean text must still persist: {inserts:?}"
        );

        // Attachments + clean text reach the channel outlet.
        for _ in 0..40 {
            if !port.deliveries.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        let deliveries = port.deliveries.lock().unwrap();
        assert_eq!(deliveries.len(), 1, "one delivery for the turn");
        assert_eq!(deliveries[0].attachments.len(), 1);
        assert_eq!(deliveries[0].attachments[0].path, "out/a.pdf");
        assert_eq!(deliveries[0].attachments[0].caption.as_deref(), Some("周报"));
        let text = deliveries[0].segments[0].text.clone();
        assert!(
            text.contains("before") && text.contains("after") && text.contains("final line"),
            "{text}"
        );
        assert!(!text.contains("AIONUI_CHANNEL_SEND"), "{text}");
    }

    #[tokio::test]
    async fn attachment_only_turn_still_triggers_outlet_for_rest_and_external() {
        let block = channel_send_block_json("out/only.pdf", "仅附件");
        for origin in [
            crate::turn_delivery::SendOrigin::Rest,
            crate::turn_delivery::SendOrigin::External,
        ] {
            let port = run_relay_with_origin(origin).await;
            // run_relay_with_origin sends plain text; build the attachment-only
            // turn explicitly below.
            drop(port);
            let repo = Arc::new(RecordingRepo::new());
            let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
            let port = Arc::new(RecordingDeliveryPort::default());
            let (tx, rx) = broadcast::channel(8);
            let relay = StreamRelay::new(
                "conv-1".into(),
                "msg-1".into(),
                "turn-1".into(),
                "user-1".into(),
                repo.clone(),
                bus,
            )
            .with_send_origin(origin)
            .with_turn_delivery(Some(port.clone()));
            tx.send(text_event(&block)).unwrap();
            tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
            drop(tx);
            relay.consume(rx).await;
            for _ in 0..40 {
                if !port.deliveries.lock().unwrap().is_empty() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
            let deliveries = port.deliveries.lock().unwrap();
            assert_eq!(deliveries.len(), 1, "{origin:?}: attachment-only turn must deliver");
            assert_eq!(deliveries[0].segments.len(), 0, "no visible text → empty segments");
            assert_eq!(deliveries[0].attachments.len(), 1);
            assert_eq!(deliveries[0].attachments[0].path, "out/only.pdf");
            for row in repo.take_inserts() {
                assert!(!row.content.contains("AIONUI_CHANNEL_SEND"), "{}", row.content);
            }
        }
    }

    #[tokio::test]
    async fn inbound_and_team_mailbox_turns_do_not_carry_attachments_to_outlet() {
        for origin in [
            crate::turn_delivery::SendOrigin::ChannelInbound,
            crate::turn_delivery::SendOrigin::TeamMailbox,
        ] {
            let repo = Arc::new(RecordingRepo::new());
            let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
            let port = Arc::new(RecordingDeliveryPort::default());
            let (tx, rx) = broadcast::channel(8);
            let relay = StreamRelay::new(
                "conv-1".into(),
                "msg-1".into(),
                "turn-1".into(),
                "user-1".into(),
                repo.clone(),
                bus,
            )
            .with_send_origin(origin)
            .with_turn_delivery(Some(port.clone()));
            tx.send(text_event(&format!(
                "hi {}",
                channel_send_block_json("out/a.pdf", "cap")
            )))
            .unwrap();
            tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
            drop(tx);
            relay.consume(rx).await;
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            assert!(
                port.deliveries.lock().unwrap().is_empty(),
                "{origin:?} must not use the external delivery outlet"
            );
            // Markers are still stripped from persistence for every origin.
            for row in repo.take_inserts() {
                assert!(!row.content.contains("AIONUI_CHANNEL_SEND"), "{}", row.content);
            }
        }
    }

    #[tokio::test]
    async fn process_final_text_fallback_strips_channel_send_blocks() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(8));
        let relay = StreamRelay::new(
            "conv-1".into(),
            "msg-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo,
            bus,
        );
        let input = format!("hello {}", channel_send_block_json("out/a.pdf", "cap"));
        let result = relay.process_final_text(&input).await;
        assert!(!result.message.contains("AIONUI_CHANNEL_SEND"), "{}", result.message);
        assert_eq!(result.message.trim(), "hello");
        // Idempotent on clean text.
        let again = relay.process_final_text(&result.message).await;
        assert_eq!(again.message, result.message);
    }

    #[tokio::test]
    async fn malformed_channel_send_blocks_forward_issues_to_outlet() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let port = Arc::new(RecordingDeliveryPort::default());
        let (tx, rx) = broadcast::channel(8);
        let relay = StreamRelay::new(
            "conv-1".into(),
            "msg-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus,
        )
        .with_send_origin(crate::turn_delivery::SendOrigin::Rest)
        .with_turn_delivery(Some(port.clone()));
        tx.send(text_event(
            "bad [AIONUI_CHANNEL_SEND]{not json[/AIONUI_CHANNEL_SEND] tail",
        ))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
        drop(tx);
        relay.consume(rx).await;
        for _ in 0..40 {
            if !port.deliveries.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        let deliveries = port.deliveries.lock().unwrap();
        assert_eq!(deliveries.len(), 1);
        assert_eq!(
            deliveries[0].issues,
            vec![aionui_common::channel_send::ChannelSendIssue::InvalidJson],
            "issue must reach the channel outlet (L1)"
        );
        let text = deliveries[0].segments[0].text.clone();
        assert!(text.contains("bad") && text.contains("tail"), "{text}");
        assert!(!text.contains("AIONUI_CHANNEL_SEND"), "{text}");
        for row in repo.take_inserts() {
            assert!(!row.content.contains("AIONUI_CHANNEL_SEND"), "{}", row.content);
        }
    }

    // ── BUG-069 H1–H4: final-text reconciliation, write retry, terminal order ──

    #[tokio::test]
    async fn final_text_candidate_reconciles_lagged_stream_text_and_precedes_terminal() {
        use aionui_ai_agent::protocol::events::FinalTextCandidateData;

        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );
        let rx = tx.subscribe();

        tx.send(text_event("partial streamed ")).unwrap();
        tx.send(AgentStreamEvent::FinalTextCandidate(FinalTextCandidateData {
            text: "partial streamed answer".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let outcome = relay.consume(rx).await;
        assert_eq!(outcome.terminal, RelayTerminal::Finish);
        assert!(
            outcome.attempt.saw_visible_output,
            "authoritative final text counts as visible output"
        );
        assert!(outcome.attempt.persisted_assistant_output);

        let inserts = repo.take_inserts();
        assert_eq!(inserts.len(), 1, "only the primary segment row is inserted");
        assert_eq!(inserts[0].id, "asst-1");
        // The segment is first inserted with the streamed partial buffer, then
        // rewritten in place with the reconciled complete text.
        let updates = repo.take_updates();
        let rewritten = updates
            .iter()
            .find(|(id, update)| {
                id == "asst-1"
                    && update
                        .content
                        .as_deref()
                        .and_then(|content| serde_json::from_str::<serde_json::Value>(content).ok())
                        .and_then(|value| value["content"].as_str().map(str::to_owned))
                        .as_deref()
                        == Some("partial streamed answer")
            })
            .expect("the primary segment must be rewritten with the authoritative text");
        let rewritten_content: serde_json::Value =
            serde_json::from_str(rewritten.1.content.as_deref().unwrap()).unwrap();
        assert_eq!(
            rewritten_content["content"], "partial streamed answer",
            "the persisted row must carry the reconciled complete text"
        );

        let mut frames: Vec<serde_json::Value> = Vec::new();
        while let Ok(evt) = ws_rx.try_recv() {
            if evt.name == "message.stream" {
                frames.push(evt.data.clone());
            }
        }
        let override_pos = frames
            .iter()
            .position(|frame| {
                frame["type"] == "content"
                    && frame["replace"] == true
                    && frame["data"]["content"] == "partial streamed answer"
            })
            .expect("reconciled final-text replace override must be broadcast");
        let finish_pos = frames
            .iter()
            .position(|frame| frame["type"] == "finish")
            .expect("finish frame must be forwarded");
        assert!(
            override_pos < finish_pos,
            "final-text override must precede Finish (H4); frames: {frames:?}"
        );
        assert!(
            !frames.iter().any(|frame| frame["type"] == "final_text_candidate"),
            "the internal candidate event must never reach the WebSocket"
        );
    }

    #[tokio::test]
    async fn final_text_candidate_matching_stream_text_does_not_override() {
        use aionui_ai_agent::protocol::events::FinalTextCandidateData;

        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );
        let rx = tx.subscribe();

        tx.send(text_event("Hello World")).unwrap();
        tx.send(AgentStreamEvent::FinalTextCandidate(FinalTextCandidateData {
            text: "Hello World".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let outcome = relay.consume(rx).await;
        assert_eq!(outcome.terminal, RelayTerminal::Finish);
        assert!(outcome.attempt.persisted_assistant_output);

        let inserts = repo.take_inserts();
        assert_eq!(inserts.len(), 1);
        let content: serde_json::Value = serde_json::from_str(&inserts[0].content).unwrap();
        assert_eq!(content["content"], "Hello World");

        let mut saw_override = false;
        while let Ok(evt) = ws_rx.try_recv() {
            if evt.name == "message.stream" && evt.data["replace"] == true {
                saw_override = true;
            }
        }
        assert!(
            !saw_override,
            "matching stream text must not trigger a rewrite override"
        );
    }

    #[tokio::test]
    async fn final_text_candidate_without_streamed_text_inserts_and_overrides() {
        use aionui_ai_agent::protocol::events::FinalTextCandidateData;

        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );
        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::FinalTextCandidate(FinalTextCandidateData {
            text: "answer from engine".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let outcome = relay.consume(rx).await;
        assert_eq!(outcome.terminal, RelayTerminal::Finish);
        assert!(outcome.attempt.saw_visible_output);
        assert!(outcome.attempt.persisted_assistant_output);

        let inserts = repo.take_inserts();
        assert_eq!(inserts.len(), 1);
        assert_eq!(inserts[0].id, "asst-1");
        let content: serde_json::Value = serde_json::from_str(&inserts[0].content).unwrap();
        assert_eq!(content["content"], "answer from engine");

        let mut frames: Vec<serde_json::Value> = Vec::new();
        while let Ok(evt) = ws_rx.try_recv() {
            if evt.name == "message.stream" {
                frames.push(evt.data.clone());
            }
        }
        let override_pos = frames
            .iter()
            .position(|frame| {
                frame["type"] == "content"
                    && frame["replace"] == true
                    && frame["msg_id"] == "asst-1"
                    && frame["data"]["content"] == "answer from engine"
            })
            .expect("live UI must receive an override with the inserted answer");
        let finish_pos = frames
            .iter()
            .position(|frame| frame["type"] == "finish")
            .expect("finish frame must be forwarded");
        assert!(override_pos < finish_pos, "override must precede Finish");
    }

    #[tokio::test]
    async fn final_text_candidate_insert_retries_once_when_first_insert_fails() {
        use aionui_ai_agent::protocol::events::FinalTextCandidateData;

        let repo = Arc::new(RecordingRepo::new());
        repo.set_fail_next_insert_message(true);
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );
        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::FinalTextCandidate(FinalTextCandidateData {
            text: "answer after retry".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let outcome = relay.consume(rx).await;
        assert_eq!(outcome.terminal, RelayTerminal::Finish);
        assert!(
            outcome.attempt.persisted_assistant_output,
            "the retry must persist the answer"
        );

        let inserts = repo.take_inserts();
        assert_eq!(inserts.len(), 1);
        let retried_id = inserts[0].id.clone();
        assert_ne!(retried_id, "asst-1", "retry inserts under a fresh message id");
        let content: serde_json::Value = serde_json::from_str(&inserts[0].content).unwrap();
        assert_eq!(content["content"], "answer after retry");

        let mut saw_override = false;
        while let Ok(evt) = ws_rx.try_recv() {
            if evt.name == "message.stream"
                && evt.data["replace"] == true
                && evt.data["msg_id"] == retried_id
                && evt.data["data"]["content"] == "answer after retry"
            {
                saw_override = true;
            }
        }
        assert!(
            saw_override,
            "override must point at the row that was actually inserted"
        );
    }

    #[tokio::test]
    async fn final_text_candidate_rewrite_retries_once_on_transient_update_failure() {
        use aionui_ai_agent::protocol::events::FinalTextCandidateData;

        let repo = Arc::new(RecordingRepo::new());
        repo.set_fail_next_update_message(true);
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);
        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );
        let rx = tx.subscribe();

        tx.send(text_event("partial")).unwrap();
        tx.send(AgentStreamEvent::FinalTextCandidate(FinalTextCandidateData {
            text: "partial complete".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let outcome = relay.consume(rx).await;
        assert_eq!(outcome.terminal, RelayTerminal::Finish);
        assert!(outcome.attempt.persisted_assistant_output);

        let inserts = repo.take_inserts();
        assert_eq!(inserts.len(), 1, "no fallback row when the retry succeeds");
        let updates = repo.take_updates();
        assert_eq!(updates.len(), 1, "one successful update after the failed attempt");
        assert_eq!(updates[0].0, "asst-1");
        let update = &updates[0].1;
        assert!(
            update
                .content
                .as_deref()
                .is_some_and(|content| content.contains("partial complete"))
        );
    }

    #[tokio::test]
    async fn final_text_candidate_rewrite_falls_back_to_insert_when_updates_fail() {
        use aionui_ai_agent::protocol::events::FinalTextCandidateData;

        let repo = Arc::new(RecordingRepo::new());
        repo.set_fail_update_message(true);
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );
        let rx = tx.subscribe();

        tx.send(text_event("partial")).unwrap();
        tx.send(AgentStreamEvent::FinalTextCandidate(FinalTextCandidateData {
            text: "partial complete".into(),
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let outcome = relay.consume(rx).await;
        assert_eq!(outcome.terminal, RelayTerminal::Finish);
        assert!(
            outcome.attempt.persisted_assistant_output,
            "fallback insert still persists the complete answer"
        );

        let inserts = repo.take_inserts();
        assert_eq!(inserts.len(), 2, "segment row plus fallback row");
        let fallback = &inserts[1];
        assert_ne!(fallback.id, "asst-1");
        let content: serde_json::Value = serde_json::from_str(&fallback.content).unwrap();
        assert_eq!(content["content"], "partial complete");

        let mut saw_override = false;
        while let Ok(evt) = ws_rx.try_recv() {
            if evt.name == "message.stream"
                && evt.data["replace"] == true
                && evt.data["msg_id"] == fallback.id
                && evt.data["data"]["content"] == "partial complete"
            {
                saw_override = true;
            }
        }
        assert!(
            saw_override,
            "override must target the fallback row carrying the complete text"
        );
    }

    #[tokio::test]
    async fn segment_finalize_failure_still_persists_and_overrides_final_text() {
        let repo = Arc::new(RecordingRepo::new());
        // The active segment's finalize insert fails once → no persisted
        // segment → finalize inserts the full text as the final message.
        repo.set_fail_next_insert_message(true);
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );
        let rx = tx.subscribe();

        tx.send(text_event("answer body")).unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let outcome = relay.consume(rx).await;
        assert_eq!(outcome.terminal, RelayTerminal::Finish);
        assert!(outcome.attempt.persisted_assistant_output);

        let inserts = repo.take_inserts();
        assert_eq!(inserts.len(), 1);
        assert_eq!(inserts[0].id, "asst-1");
        let content: serde_json::Value = serde_json::from_str(&inserts[0].content).unwrap();
        assert_eq!(content["content"], "answer body");

        let mut saw_override = false;
        while let Ok(evt) = ws_rx.try_recv() {
            if evt.name == "message.stream"
                && evt.data["replace"] == true
                && evt.data["data"]["content"] == "answer body"
            {
                saw_override = true;
            }
        }
        assert!(
            saw_override,
            "the final answer inserted without a streamed segment must also reach the live UI"
        );
    }

    #[tokio::test]
    async fn warning_tip_does_not_mark_visible_output() {
        use aionui_ai_agent::protocol::events::{TipType, TipsEventData};

        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let (tx, _) = broadcast::channel(64);
        let relay = StreamRelay::new(
            "conv-1".into(),
            "asst-1".into(),
            "turn-1".into(),
            "user-1".into(),
            repo.clone(),
            bus.clone(),
        );
        let rx = tx.subscribe();

        tx.send(AgentStreamEvent::Tips(TipsEventData {
            content: "Cache full miss: TtlExpiry".into(),
            tip_type: TipType::Warning,
            code: None,
            params: None,
            supersedes_key: None,
        }))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let outcome = relay.consume(rx).await;
        assert_eq!(outcome.terminal, RelayTerminal::Finish);
        assert!(
            !outcome.attempt.saw_visible_output,
            "a Warning-level engine diagnostic must not count as visible output"
        );
    }

    // ── REQ-049 2b: sub-agent step events ─────────────────────────

    fn subagent_step_event(
        step_index: u32,
        status: aionui_ai_agent::protocol::events::SubagentStepStatus,
        elapsed_ms: Option<u64>,
    ) -> AgentStreamEvent {
        AgentStreamEvent::SubagentStep(aionui_ai_agent::protocol::events::SubagentStepEventData {
            subagent_id: "sa_1".into(),
            run_seq: 1,
            step_index,
            call_id: format!("call_{step_index}"),
            tool_name: "Read".into(),
            status,
            elapsed_ms,
        })
    }

    fn subagent_parent_progress() -> AgentStreamEvent {
        use aionui_ai_agent::protocol::events::tool_call::{BackgroundTaskKind, ToolProgress};
        AgentStreamEvent::WorkflowProgress(aionui_ai_agent::protocol::events::WorkflowProgressData {
            card: aionui_ai_agent::protocol::events::ToolCallEventData {
                call_id: "sa_1".into(),
                name: "Spawn".into(),
                args: serde_json::Value::Null,
                status: aionui_ai_agent::protocol::events::ToolCallStatus::Running,
                input: None,
                output: None,
                description: Some("worker · subagent sa_1".into()),
                parent_call_id: None,
                image: None,
                label: None,
                progress: Some(ToolProgress::BackgroundTask {
                    task_kind: BackgroundTaskKind::Subagent,
                    task_id: "sa_1".into(),
                    description: Some("worker".into()),
                    elapsed_ms: 10,
                    note: None,
                    subagent: Some(aionui_api_types::TurnActivitySubagent {
                        status: aionui_api_types::TurnActivitySubagentStatus::Running,
                        turns: Some(1),
                        tokens_in: Some(1),
                        tokens_out: Some(1),
                        elapsed_ms: Some(10),
                        result_excerpt: None,
                        error_excerpt: None,
                        steps_total: Some(2),
                        parent_call_id: None,
                        agent_type: None,
                    }),
                }),
                file_changes: None,
            },
            agents: Vec::new(),
            settle_only: false,
        })
    }

    #[tokio::test]
    async fn subagent_step_alone_is_neither_forwarded_nor_persisted() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(128));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = base_relay(repo.clone(), bus)
            .with_turn_activity_enabled(true)
            .with_activity_started_at_ms(Some(10_000));
        let rx = tx.subscribe();
        tx.send(subagent_step_event(
            0,
            aionui_ai_agent::protocol::events::SubagentStepStatus::Running,
            None,
        ))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let outcome = relay.consume(rx).await;
        assert_eq!(outcome.terminal, RelayTerminal::Finish);

        while let Ok(msg) = ws_rx.try_recv() {
            let serialized = serde_json::to_string(&msg).unwrap();
            assert!(
                !serialized.contains("subagent_step") && !serialized.contains("substep:"),
                "SubagentStep must never reach the WebSocket: {serialized}"
            );
        }
        let inserts = serde_json::to_string(&repo.take_inserts()).unwrap();
        assert!(
            !inserts.contains("subagent_step") && !inserts.contains("substep:"),
            "{inserts}"
        );
        let updates = format!("{:?}", repo.take_updates());
        assert!(
            !updates.contains("subagent_step") && !updates.contains("substep:"),
            "{updates}"
        );
    }

    #[tokio::test]
    async fn subagent_step_feeds_turn_activity_children_without_message_stream_frames() {
        let repo = Arc::new(RecordingRepo::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(128));
        let mut ws_rx = bus.subscribe();
        let (tx, _) = broadcast::channel(64);
        let relay = base_relay(repo.clone(), bus)
            .with_turn_activity_enabled(true)
            .with_activity_started_at_ms(Some(10_000));
        let rx = tx.subscribe();
        tx.send(subagent_parent_progress()).unwrap();
        tx.send(subagent_step_event(
            0,
            aionui_ai_agent::protocol::events::SubagentStepStatus::Running,
            None,
        ))
        .unwrap();
        tx.send(subagent_step_event(
            0,
            aionui_ai_agent::protocol::events::SubagentStepStatus::Done,
            Some(40),
        ))
        .unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

        let outcome = relay.consume(rx).await;
        assert_eq!(outcome.terminal, RelayTerminal::Finish);

        let mut latest_activity: Option<TurnActivity> = None;
        while let Ok(msg) = ws_rx.try_recv() {
            if msg.name == "message.stream" {
                let serialized = serde_json::to_string(&msg).unwrap();
                assert!(
                    !serialized.contains("subagent_step") && !serialized.contains("substep:"),
                    "SubagentStep must never be forwarded as message.stream: {serialized}"
                );
            } else if msg.name == "message.turnActivity" {
                let activity: TurnActivity =
                    serde_json::from_value(msg.data["activity"].clone()).expect("activity payload");
                latest_activity = Some(activity);
            }
        }
        let activity = latest_activity.expect("turnActivity snapshot");
        let parent = activity
            .blocks
            .iter()
            .find(|b| b.id == "sa_1")
            .expect("subagent parent block");
        let child = parent
            .children
            .iter()
            .find(|c| c.id == "substep:sa_1:0")
            .expect("substep child under subagent card");
        assert_eq!(child.kind, aionui_api_types::TurnActivityBlockKind::ToolCall);
        assert_eq!(child.status, aionui_api_types::TurnActivityBlockStatus::Done);
        assert_eq!(child.parent_id.as_deref(), Some("sa_1"));
        assert_eq!(child.raw_name.as_deref(), Some("Read"));

        let inserts = serde_json::to_string(&repo.take_inserts()).unwrap();
        assert!(
            !inserts.contains("subagent_step") && !inserts.contains("substep:"),
            "{inserts}"
        );
        let updates = format!("{:?}", repo.take_updates());
        assert!(
            !updates.contains("subagent_step") && !updates.contains("substep:"),
            "{updates}"
        );
    }
}
