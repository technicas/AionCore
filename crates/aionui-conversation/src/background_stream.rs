//! Out-of-turn stream delivery for direct-CLI (Session) conversations.
//!
//! The per-turn [`StreamRelay`] breaks at the turn's Finish — but a claude
//! session keeps talking after that:
//!
//! - **CLI-initiated turns.** When a background task (bash / Task subagent /
//!   workflow) completes, the CLI starts an UNPROMPTED turn to report the result
//!   (live 2026-08-03: BackendBound → tool check → MessageDelta ~30s after the
//!   launch turn ended). With only per-turn relays, that entire report was
//!   dropped: no WebSocket frames, no DB rows — the conversation looked dead.
//! - **Progress-card refreshes.** A background task's card ticks and settles
//!   between turns. Un-persisted settles left the stored row `running` forever,
//!   so the View Steps spinner never stopped after a reload.
//!
//! One watcher per live Session instance closes both gaps. It subscribes to the
//! instance's broadcast channel permanently and acts ONLY while no user turn is
//! active (the per-turn relay owns everything else):
//!
//! - `WorkflowProgress` → forwarded + persisted inline (a card refresh is not a
//!   turn).
//! - Turn content (text / thinking / tool calls / permissions…) → an **orphan
//!   turn**: a standard [`StreamRelay`] with freshly minted msg/turn ids, fed
//!   until the unprompted turn's own Finish. Full parity — segments,
//!   persistence, `turn.completed` — because it IS the normal relay.

use std::sync::Arc;

use aionui_ai_agent::protocol::events::MessageLifecyclePhase;
use aionui_ai_agent::protocol::events::tool_call::ToolProgress;
use aionui_ai_agent::protocol::events::{AgentStreamEvent, TipsEventData, ToolCallEventData, WorkflowProgressData};
use aionui_api_types::{TURN_ACTIVITY_WS_EVENT, TurnActivityStreamKind, TurnActivityStreamPayload, WebSocketMessage};
use aionui_common::constants::CODE_COMPACTION_COMPLETED;
use aionui_common::{ErrorChain, normalize_keys_to_snake_case};
use aionui_db::IConversationRepository;
use aionui_realtime::EventBroadcaster;
use serde_json::json;
use tokio::sync::broadcast;
use tracing::{debug, info, warn};

use crate::runtime_persistence::RuntimePersistenceCoordinator;
use crate::runtime_state::ConversationRuntimeStateService;
use crate::service::ConversationService;
use crate::stream_persistence::StreamPersistenceAdapter;
use crate::stream_relay::StreamRelay;
use crate::turn_delivery::SendOrigin;

/// An orphan turn with NO frame for this long is presumed abandoned (a stray
/// content frame with no terminal); the feeder closes and the relay finalizes
/// with what it has, so the watcher can never be wedged forever.
const ORPHAN_TURN_IDLE_MS: u64 = 180_000;

/// How long a `MessageLifecycle{Started}` echo stays armed as "the next
/// agent-started turn serves a user message" before it is presumed lost.
///
/// The design spec's measured data (docs/superpowers/specs/
/// 2026-08-12-midturn-interjection-design.md §6.1, real claude 2.1.226 run)
/// shows `started` firing at the boundary where the message is consumed into a
/// turn, with that turn's content following within seconds (12.24s started →
/// 16.74s assistant text); the pure-text follow-up turn opens immediately after
/// the current turn's `result` (§五 table). 30s is an order of magnitude of
/// headroom over that, while staying far below the minutes a detached exec can
/// run — so a Started whose terminal `completed`/`cancelled` echo was lost
/// (broadcast lag, CLI crash between phases) cannot claim an unrelated
/// background continuation and lock the input box (#758's design intent).
pub(crate) const PENDING_STARTED_TTL: std::time::Duration = std::time::Duration::from_secs(30);

pub(crate) struct BackgroundStreamWatcher {
    pub conversation_id: String,
    pub user_id: String,
    pub repo: Arc<dyn IConversationRepository>,
    pub broadcaster: Arc<dyn EventBroadcaster>,
    pub persistence: RuntimePersistenceCoordinator,
    pub runtime_state: Arc<ConversationRuntimeStateService>,
    /// True for non-Session (ACP manager) instances: consume ONLY agent
    /// session titles and leave every other frame to the existing ACP
    /// delivery paths (orphan turns / card refreshes are Session semantics).
    pub title_only: bool,
    /// True for in-process aionrs instances: consume ONLY out-of-turn
    /// `WorkflowProgress` card refreshes (e.g. a background sub-agent settling
    /// after the parent turn's Finish, BUG-176). aionrs emits no CLI-initiated
    /// turns and no agent titles, so everything else is ignored.
    pub card_refresh_only: bool,
    /// Expiry for a pending `MessageLifecycle{Started}` (see
    /// [`PENDING_STARTED_TTL`]); injectable so tests can use a short bound.
    pub pending_started_ttl: std::time::Duration,
    /// BUG-047: channel outlet for CLI-initiated turns. A conversation bound to
    /// an IM chat receives these turns through no other path, so the orphan
    /// relay must hand its final answer to the same outlet as a per-turn relay.
    pub turn_delivery: Option<Arc<dyn crate::turn_delivery::ExternalTurnDeliveryPort>>,
    /// REQ-037 stage 2: persisted turn activity sink for CLI-initiated turns.
    pub turn_activity_repo: Option<Arc<dyn aionui_db::ITurnActivityRepository>>,
}

impl BackgroundStreamWatcher {
    /// Is this frame the start of CLI-initiated turn CONTENT (as opposed to a
    /// card refresh or bookkeeping noise)?
    fn is_orphan_turn_content(ev: &AgentStreamEvent) -> bool {
        matches!(
            ev,
            AgentStreamEvent::Text(_)
                | AgentStreamEvent::Thinking(_)
                | AgentStreamEvent::ToolCall(_)
                | AgentStreamEvent::AcpToolCall(_)
                | AgentStreamEvent::ToolGroup(_)
                | AgentStreamEvent::Plan(_)
                | AgentStreamEvent::Permission(_)
                | AgentStreamEvent::AcpPermission(_)
                | AgentStreamEvent::Ask(_)
                | AgentStreamEvent::PlanApproval(_)
                | AgentStreamEvent::Elicitation(_)
                | AgentStreamEvent::Error(_)
        )
        // Deliberately absent: Tips. Tips are OUR pump-side diagnostics, never
        // how a CLI-initiated turn begins (those open with thinking/tool/text) —
        // a stray out-of-turn tip fabricating a whole orphan turn is exactly how
        // the duplicate-terminal ACP_EMPTY_TURN bubble reached the user. A tip
        // INSIDE a running orphan turn still flows: the feeder forwards
        // everything once a turn is open.
    }

    pub async fn run(self, mut rx: broadcast::Receiver<AgentStreamEvent>) {
        info!(
            conversation_id = %self.conversation_id,
            "background stream watcher started"
        );
        // Mid-turn interjection (Task 3): the client_msg_id of the user message
        // the NEXT agent-started turn serves, taken from the most recent
        // `MessageLifecycle{Started}` echo and consumed by exactly one orphan
        // turn (or cleared by the message's Completed/Cancelled echo). The
        // arming instant bounds its lifetime: a Started whose terminal echo was
        // lost must not claim an unrelated later turn (see PENDING_STARTED_TTL).
        let mut pending_user_msg: Option<(String, std::time::Instant)> = None;
        loop {
            let ev = match rx.recv().await {
                Ok(ev) => ev,
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    warn!(
                        conversation_id = %self.conversation_id,
                        lagged = n,
                        "background stream watcher lagged; frames dropped"
                    );
                    continue;
                }
                // Instance torn down (conversation deleted / process replaced).
                Err(broadcast::error::RecvError::Closed) => break,
            };
            // Agent session titles are consumed HERE unconditionally — the
            // active-turn gate below must NOT apply:
            // - claude: the generate_session_title reply lands seconds AFTER the
            //   first turn's Finish (live 2026-08-04: TurnResult 07:21:33 →
            //   title frame 07:21:36) — the per-turn relay is already gone.
            // - ACP agents (pi/omp, live 2026-08-04): session_info_update fires
            //   at session-open (no turn yet) and ~1ms BEFORE the turn's Finish
            //   — racing the relay's exit.
            // The StreamRelay ALSO applies titles (live 2026-08-19, conv
            // a7f2838a: a reply landing 0.6s into an orphan turn — while this
            // watcher's receiver was lent to `run_orphan_turn` — was otherwise
            // lost with the latch already completed). apply_agent_title is
            // guarded (name_source) and idempotent (same-title no-op), so the
            // watcher/relay overlap is never harmful.
            if let AgentStreamEvent::AcpSessionInfo(payload) = &ev {
                if let Some(title) = payload
                    .get("title")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|t| !t.is_empty())
                {
                    if let Err(e) = crate::service::apply_agent_title(
                        &self.repo,
                        &self.broadcaster,
                        &self.user_id,
                        &self.conversation_id,
                        title,
                        "watcher",
                    )
                    .await
                    {
                        warn!(
                            conversation_id = %self.conversation_id,
                            error = %e,
                            "agent session title apply failed (background)"
                        );
                    }
                } else {
                    tracing::debug!(
                        conversation_id = %self.conversation_id,
                        "session info frame without title ignored"
                    );
                }
                continue;
            }
            // Lifecycle echoes are pure bookkeeping, handled BEFORE the
            // active-turn gate: `Started` can race the previous turn claim's
            // release by a frame, and missing it would leave claude's
            // follow-up turn unclaimed. Only Session instances emit these.
            if let AgentStreamEvent::MessageLifecycle(data) = &ev {
                // BUG-046: resolve a waiting team steer (its ack hinges on the
                // CLI's `queued` echo) and keep a telemetry line for
                // started/completed. Runs before the active-turn gate below, so
                // a steer into the live turn is observed too.
                self.runtime_state
                    .notify_steer_receipt(&self.conversation_id, &data.client_msg_id, data.phase);
                info!(
                    conversation_id = %self.conversation_id,
                    client_msg_id = %data.client_msg_id,
                    phase = ?data.phase,
                    "message lifecycle echo"
                );
                // B5 receipt badge (Task 4): any consumption/terminal echo means
                // the agent TOOK the message — flip its persisted status from
                // "pending" (待接收) to "finish" (已接收) and broadcast
                // message.statusChanged. Guarded to rows currently "pending", so
                // an echo can never touch an ordinary message. Cancelled also
                // counts: claude only cancels an echo it had already started
                // (still-queued messages are unaffected by an interrupt and
                // self-start later — spec §6甲.7).
                if !matches!(data.phase, MessageLifecyclePhase::Queued) {
                    crate::service::apply_message_receipt(
                        &self.repo,
                        &self.broadcaster,
                        &self.user_id,
                        &self.conversation_id,
                        &data.client_msg_id,
                        crate::service::MIDTURN_STATUS_RECEIVED,
                        true,
                    )
                    .await;
                }
                match data.phase {
                    MessageLifecyclePhase::Started => {
                        // P5-125: only a real persisted user message can be
                        // served by an agent-started turn. Synthetic ids (the
                        // compact worker's `compact-<ms>`) have no message row;
                        // arming one let a later background continuation be
                        // claimed as if it served a user message, and chained
                        // overwrites whenever two compactions ran.
                        if !self.is_real_user_message(&data.client_msg_id).await {
                            continue;
                        }
                        if let Some((prev, _)) = pending_user_msg.as_ref()
                            && prev != &data.client_msg_id
                        {
                            // A Started should be terminated by its own
                            // Completed/Cancelled before the next one arrives.
                            // While a turn is live an overwrite is a real
                            // anomaly; with no turn running the previous turn
                            // already ended and the missing terminal echo is
                            // this CLI's observed behaviour — log at debug so
                            // ordinary back-to-back turns stay quiet.
                            if overwrite_is_warn(self.runtime_state.is_claimed(&self.conversation_id)) {
                                warn!(
                                    conversation_id = %self.conversation_id,
                                    prev_client_msg_id = %prev,
                                    client_msg_id = %data.client_msg_id,
                                    "background stream: pending Started overwritten without a terminal echo"
                                );
                            } else {
                                debug!(
                                    conversation_id = %self.conversation_id,
                                    prev_client_msg_id = %prev,
                                    client_msg_id = %data.client_msg_id,
                                    "background stream: pending Started overwritten after the previous turn ended"
                                );
                            }
                        }
                        pending_user_msg = Some((data.client_msg_id.clone(), std::time::Instant::now()));
                    }
                    MessageLifecyclePhase::Completed | MessageLifecyclePhase::Cancelled => {
                        if pending_user_msg
                            .as_ref()
                            .is_some_and(|(id, _)| id == &data.client_msg_id)
                        {
                            pending_user_msg = None;
                        }
                    }
                    // Not yet consumed into a turn — nothing to correlate.
                    MessageLifecyclePhase::Queued => {}
                }
                continue;
            }
            // Title-only watchers (ACP manager instances) still consume ORPHAN
            // TURN CONTENT: agent-internal background work (e.g. an
            // image-generator subagent) completes after the prompt's Finish and
            // no relay is alive, so these frames would otherwise be dropped
            // forever (#4383 Bug2). Titles are handled above; every other
            // out-of-turn frame keeps the old title-only behaviour.
            if self.title_only && !Self::is_orphan_turn_content(&ev) {
                continue;
            }
            // card-refresh-only watchers (aionrs): aionrs emits neither
            // agent titles nor CLI-initiated turns. Only out-of-turn
            // WorkflowProgress refreshes matter (a background sub-agent / task
            // settling after the parent relay exited). While a turn is live
            // and still relaying, its relay owns the frame; once the turn is
            // draining (relay finished, claim held for live background work),
            // the watcher must consume it or the settle frame is lost
            // (BUG-176).
            if self.card_refresh_only {
                let claimed = self.runtime_state.active_turn_id_for(&self.conversation_id).is_some();
                let draining = self.runtime_state.is_turn_draining(&self.conversation_id);
                match &ev {
                    AgentStreamEvent::WorkflowProgress(data) if !claimed || draining => {
                        self.handle_card_refresh(data).await;
                    }
                    AgentStreamEvent::Tips(tip) if tip.code.as_deref() == Some(CODE_COMPACTION_COMPLETED) => {
                        // BUG-037 Phase 2: an aionrs post-terminal consultation
                        // compaction emits this coded tip after the turn relay has
                        // exited. Persist + forward it like the generic out-of-turn
                        // branch below; ordinary stray tips stay ignored.
                        self.persist_out_of_turn_tip(tip).await;
                        self.forward_out_of_turn_frame(&ev);
                    }
                    // P5-1237 / P5-1236 P0-1: a background sub-agent's
                    // approval card raised after the parent relay exited
                    // (or while its claim is draining) must still reach the
                    // UI live. No orphan turn: forward the frame only.
                    AgentStreamEvent::AcpPermission(_) if !claimed || draining => {
                        self.forward_out_of_turn_frame(&ev);
                    }
                    // Internal-only removal: same ownership gating as the
                    // permission card so an active relay owns its own
                    // remove broadcast and the card never double-removes.
                    AgentStreamEvent::ConfirmationRemoved(data) if !claimed || draining => {
                        self.broadcast_confirmation_removed(&data.id, &data.call_id);
                    }
                    _ => {}
                }
                continue;
            }
            // While a user turn is active its own relay owns the stream.
            if let Some(active_turn_id) = self.runtime_state.active_turn_id_for(&self.conversation_id) {
                // BUG-176: once the relay has finished and the claim is held
                // only to drain live background containers, the watcher is the
                // only consumer left — forward/persist card refreshes here.
                if let AgentStreamEvent::WorkflowProgress(data) = &ev
                    && self.runtime_state.is_turn_draining(&self.conversation_id)
                {
                    self.handle_card_refresh(data).await;
                    continue;
                }
                // REQ-009 bisect: a late `prompt_suggestion` arriving before the
                // turn claim is released would be dropped here permanently.
                if matches!(ev, AgentStreamEvent::ReplySuggestion(_)) {
                    info!(
                        conversation_id = %self.conversation_id,
                        active_turn_id = %active_turn_id,
                        "reply suggestion skipped: turn still active"
                    );
                }
                continue;
            }
            match &ev {
                AgentStreamEvent::WorkflowProgress(data) => self.handle_card_refresh(data).await,
                // Config snapshots / mode confirmations arriving BETWEEN turns. These are
                // exactly the frames that carry "the switch actually took effect" for the
                // backends that apply one only from the next turn, plus an agent's own
                // autonomous mode change — and by then no relay exists to carry them.
                // Dropping them left the picker showing a mode the agent was not in.
                AgentStreamEvent::AcpConfigOption(_) | AgentStreamEvent::AcpModeInfo(_) => {
                    self.forward_out_of_turn_frame(&ev)
                }
                // REQ-009: the CLI emits this 0.6–1.6 s AFTER the turn's terminal,
                // i.e. no relay exists any more. Forward it like a config frame so
                // the composer can show the grey hint; never persist it.
                AgentStreamEvent::ReplySuggestion(_) => {
                    self.forward_out_of_turn_frame(&ev);
                    info!(
                        conversation_id = %self.conversation_id,
                        "reply suggestion forwarded out of turn"
                    );
                }
                // BUG-045: the `/compact` worker dispatches outside the
                // orchestrator, so no per-turn relay exists when the CLI reports
                // the completed compaction. Persist a tip so the user learns the
                // context was rewritten and that the usage indicator refreshes on
                // the next turn. An ordinary stray tip still falls through to `_`
                // — a tip never fabricates an orphan turn (see
                // `is_orphan_turn_content`).
                AgentStreamEvent::Tips(tip) if tip.code.as_deref() == Some(CODE_COMPACTION_COMPLETED) => {
                    self.persist_out_of_turn_tip(tip).await;
                    self.forward_out_of_turn_frame(&ev);
                }
                ev_ref if Self::is_orphan_turn_content(ev_ref) => {
                    // A serving turn's first frame follows its Started within
                    // seconds (spec §6.1); anything armed longer than the TTL
                    // is a leftover from a lost terminal echo and must not
                    // claim this (unrelated) turn.
                    let serving_client_msg_id = pending_user_msg.take().and_then(|(id, armed_at)| {
                        if armed_at.elapsed() <= self.pending_started_ttl {
                            Some(id)
                        } else {
                            warn!(
                                conversation_id = %self.conversation_id,
                                client_msg_id = %id,
                                armed_for_ms = armed_at.elapsed().as_millis() as u64,
                                "background stream: stale pending Started discarded (terminal echo lost)"
                            );
                            None
                        }
                    });
                    self.run_orphan_turn(ev.clone(), &mut rx, serving_client_msg_id).await;
                }
                // Start/Finish strays, usage (the pump broadcasts usage itself),
                // internal signals — nothing to deliver.
                _ => {}
            }
        }
        info!(
            conversation_id = %self.conversation_id,
            "background stream watcher stopped (stream closed)"
        );
    }

    /// P5-125: a Started may only arm for an id that is actually a persisted
    /// message. Synthetic ids (the compact worker's `compact-<ms>`) have no row
    /// and must never claim a turn, nor overwrite a real pending id.
    ///
    /// Deliberately type-agnostic: user messages are normally `text`, but the
    /// check must not depend on that (attachments or a future message type must
    /// not silently stop a real turn from being claimed). Any row for the
    /// `msg_id` in this conversation is enough.
    async fn is_real_user_message(&self, client_msg_id: &str) -> bool {
        match self
            .repo
            .get_message_by_msg_id_any(&self.user_id, &self.conversation_id, client_msg_id)
            .await
        {
            Ok(Some(_)) => true,
            Ok(None) => false,
            Err(error) => {
                // The receipt flip uses the same read and also gives up on
                // error; never arm on an unknown state.
                warn!(
                    conversation_id = %self.conversation_id,
                    client_msg_id,
                    error = %error,
                    "background stream: message lookup failed; not arming Started"
                );
                false
            }
        }
    }

    /// A between-turns card refresh: forward the two frames the frontend already
    /// renders, and persist them so a reload shows the truth (the un-persisted
    /// settle was exactly the "View Steps spinner never ends" bug).
    async fn handle_card_refresh(&self, data: &WorkflowProgressData) {
        if data.settle_only {
            // Update-only settle for a card the pump has no memory of (see the
            // field's docs): apply to an EXISTING stored row and forward, or
            // drop silently. Never insert — the same unknown-terminal shape
            // fires for workflow-internal refs that never had a row, and
            // inserting for those would conjure junk cards.
            let adapter = StreamPersistenceAdapter::new(
                self.user_id.clone(),
                self.conversation_id.clone(),
                String::new(),
                self.repo.clone(),
                Some(self.persistence.clone()),
            );
            if adapter.settle_tool_call_if_present(&data.card).await {
                self.forward_card_frames(data);
                self.write_back_turn_activity_card_refresh(data).await;
            }
            return;
        }
        self.forward_card_frames(data);
        let adapter = StreamPersistenceAdapter::new(
            self.user_id.clone(),
            self.conversation_id.clone(),
            // Only text segments read the adapter's msg_id; tool rows key by call_id.
            String::new(),
            self.repo.clone(),
            Some(self.persistence.clone()),
        );
        adapter.persist_tool_call(&data.card).await;
        if !data.agents.is_empty() {
            adapter.persist_tool_group(&data.agents).await;
        }
        self.write_back_turn_activity_card_refresh(data).await;
    }

    /// REQ-044 ③: reflect an out-of-turn card refresh into the persisted
    /// TurnActivity snapshot of the turn that owns the card (the card's
    /// `call_id` block, or its `bg:{task_id}` block for a background task).
    ///
    /// Only the matched block's status/ended_at change; header counts are
    /// recomputed and the snapshot is upserted with `revision = stored + 1`
    /// so the repository's strict revision guard rejects stale writers. This
    /// path never touches a live tracker: the watcher only handles card frames
    /// no per-turn relay owns, so the live turn and its tracker are untouched.
    async fn write_back_turn_activity_card_refresh(&self, data: &WorkflowProgressData) {
        if !aionui_common::feature_flags::turn_activity_enabled() {
            return;
        }
        let Some(repo) = self.turn_activity_repo.as_ref() else {
            return;
        };
        let block_refs = card_block_refs(&data.card);
        if block_refs.is_empty() {
            return;
        }
        let status = crate::turn_activity::map_tool_status(data.card.status);
        let now = aionui_common::now_ms();
        let Some(activity) = crate::turn_activity_persistence::write_back_card_refresh(
            repo,
            &self.user_id,
            &self.conversation_id,
            &block_refs,
            status,
            now,
        )
        .await
        else {
            return;
        };
        let payload = TurnActivityStreamPayload {
            conversation_id: self.conversation_id.clone(),
            turn_id: activity.turn_id.clone(),
            msg_id: activity.assistant_msg_id.clone().unwrap_or_default(),
            user_id: self.user_id.clone(),
            // `origin` is not persisted in turn_activity rows; the frame only
            // updates an existing turn summary (never a completion notice), so
            // the default REST wire value is used.
            origin: SendOrigin::Rest.as_wire_str().to_owned(),
            // The fork anchor (`backend_turn_id`) is not persisted in
            // turn_activity rows either; omitted from the payload.
            backend_turn_id: None,
            hidden: false,
            kind: TurnActivityStreamKind::Snapshot,
            activity,
        };
        match serde_json::to_value(&payload) {
            Ok(value) => self
                .broadcaster
                .broadcast(WebSocketMessage::new(TURN_ACTIVITY_WS_EVENT, value)),
            Err(error) => warn!(
                error = %ErrorChain(&error),
                "background stream: turn activity payload serialize failed"
            ),
        }
    }

    fn forward_card_frames(&self, data: &WorkflowProgressData) {
        for (kind, msg_id, body) in [
            ("tool_call", data.card.call_id.clone(), serde_json::to_value(&data.card)),
            (
                "tool_group",
                data.agents.first().map(|a| a.call_id.clone()).unwrap_or_default(),
                serde_json::to_value(&data.agents),
            ),
        ] {
            // A background-task card has no roster; an empty tool_group would
            // persist a junk row under a minted id.
            if kind == "tool_group" && data.agents.is_empty() {
                continue;
            }
            let mut body = match body {
                Ok(v) => v,
                Err(e) => {
                    warn!(error = %ErrorChain(&e), kind, "background stream: serialize failed");
                    continue;
                }
            };
            normalize_keys_to_snake_case(&mut body);
            self.broadcaster.broadcast(aionui_api_types::WebSocketMessage::new(
                "message.stream",
                json!({
                    "conversation_id": self.conversation_id,
                    "user_id": self.user_id,
                    "msg_id": msg_id,
                    "turn_id": "",
                    "type": kind,
                    "data": body,
                    "hidden": false,
                }),
            ));
        }
    }

    /// Forward an out-of-turn frame to the frontend, projected EXACTLY as the per-turn
    /// relay would project it (`type`/`data` read off the event's own serde tag, keys
    /// normalized to snake_case — see `StreamRelay::forward_to_websocket_with_msg_id`),
    /// so the frontend cannot tell which path delivered it.
    ///
    /// `msg_id`/`turn_id` are empty: a config snapshot belongs to no message and no
    /// turn — that is precisely why it has no relay to ride.
    fn forward_out_of_turn_frame(&self, ev: &AgentStreamEvent) {
        let mut event_data = match serde_json::to_value(ev) {
            Ok(v) => v,
            Err(e) => {
                warn!(error = %ErrorChain(&e), "background stream: out-of-turn frame serialize failed");
                return;
            }
        };
        normalize_keys_to_snake_case(&mut event_data);
        self.broadcaster.broadcast(aionui_api_types::WebSocketMessage::new(
            "message.stream",
            json!({
                "conversation_id": self.conversation_id,
                "user_id": self.user_id,
                "msg_id": "",
                "turn_id": "",
                "type": event_data.get("type").cloned().unwrap_or(json!("unknown")),
                "data": event_data.get("data").cloned().unwrap_or(json!({})),
                "hidden": false,
            }),
        ));
    }

    /// P5-1237: broadcast `confirmation.remove` for a pending card removed by a
    /// cancel/stop while no per-turn relay is consuming the stream. Payload
    /// matches `service.confirm` / `StreamRelay::broadcast_confirmation_removed`
    /// plus the optional `call_id` alignment field.
    fn broadcast_confirmation_removed(&self, id: &str, call_id: &str) {
        let payload = json!({
            "user_id": self.user_id,
            "conversation_id": self.conversation_id,
            "id": id,
            "call_id": call_id,
        });
        self.broadcaster
            .broadcast(aionui_api_types::WebSocketMessage::new("confirmation.remove", payload));
    }

    /// Persist a between-turns tip (BUG-045 compaction notice). The relay's
    /// persistence adapter owns in-turn tips; with no relay alive this transient
    /// adapter is the same writer, so the row survives a reload exactly like a
    /// relay-persisted tip. The write gate still applies (a deleting conversation
    /// drops it).
    async fn persist_out_of_turn_tip(&self, tip: &TipsEventData) {
        StreamPersistenceAdapter::new(
            self.user_id.clone(),
            self.conversation_id.clone(),
            String::new(),
            Arc::clone(&self.repo),
            Some(self.persistence.clone()),
        )
        .persist_tip(tip)
        .await;
    }

    /// Run a CLI-initiated turn through a REGULAR relay so it gets everything a
    /// user turn gets: WS forwarding, text segments, persistence, and the
    /// `turn.completed` bookkeeping (the relay's default `complete_turn`).
    async fn run_orphan_turn(
        &self,
        first: AgentStreamEvent,
        rx: &mut broadcast::Receiver<AgentStreamEvent>,
        serving_client_msg_id: Option<String>,
    ) {
        let msg_id = ConversationService::mint_msg_id();
        let turn_id = ConversationService::mint_turn_id();
        // Claim ONLY when this agent-started turn serves a user message (claude
        // opens a follow-up turn for a mid-turn message it could not fold into the
        // running one — design spec §6甲.2). A pure background continuation (a
        // detached exec still streaming) must NOT be claimed: #758's whole point is
        // that the user keeps working while it runs.
        //
        // Bind by name — `let _ = …` would drop the claim immediately.
        let _agent_claim = serving_client_msg_id
            .is_some()
            .then(|| self.runtime_state.claim_for_agent_turn(&self.conversation_id, &turn_id))
            .flatten();
        info!(
            conversation_id = %self.conversation_id,
            turn_id = %turn_id,
            first_frame = frame_kind(&first),
            serving_client_msg_id = serving_client_msg_id.as_deref(),
            claimed = _agent_claim.is_some(),
            "background stream: CLI-initiated turn started"
        );
        let relay = StreamRelay::new(
            self.conversation_id.clone(),
            msg_id,
            turn_id.clone(),
            self.user_id.clone(),
            self.repo.clone(),
            self.broadcaster.clone(),
        )
        .with_runtime_state(Arc::clone(&self.runtime_state))
        .with_persistence(self.persistence.clone())
        .with_turn_delivery(self.turn_delivery.clone())
        .with_turn_activity_repo(self.turn_activity_repo.clone());

        let (feed_tx, feed_rx) = broadcast::channel::<AgentStreamEvent>(256);
        let mut relay_task = tokio::spawn(relay.consume(feed_rx));
        let _ = feed_tx.send(first);

        let idle = std::time::Duration::from_millis(ORPHAN_TURN_IDLE_MS);
        let outcome = loop {
            tokio::select! {
                joined = &mut relay_task => break joined,
                next = tokio::time::timeout(idle, rx.recv()) => match next {
                    Ok(Ok(ev)) => {
                        // A user turn starting mid-orphan-turn takes the stream
                        // over; stop feeding so two relays never double-process.
                        // Our OWN claim (an agent turn serving a user message)
                        // must not trip this — only a FOREIGN turn id counts.
                        if self
                            .runtime_state
                            .active_turn_id_for(&self.conversation_id)
                            .is_some_and(|active| active != turn_id)
                        {
                            warn!(
                                conversation_id = %self.conversation_id,
                                turn_id = %turn_id,
                                "background stream: user turn started mid CLI-initiated turn; closing orphan feed"
                            );
                            drop(feed_tx);
                            break relay_task.await;
                        }
                        let _ = feed_tx.send(ev);
                    }
                    // Source closed (instance torn down) or idle too long: close
                    // the feed so the relay finalizes with what it has.
                    Ok(Err(broadcast::error::RecvError::Closed)) | Err(_) => {
                        drop(feed_tx);
                        break relay_task.await;
                    }
                    Ok(Err(broadcast::error::RecvError::Lagged(n))) => {
                        warn!(lagged = n, "background stream: orphan turn feed lagged");
                        continue;
                    }
                },
            }
        };
        match outcome {
            Ok(outcome) => info!(
                conversation_id = %self.conversation_id,
                turn_id = %turn_id,
                terminal = ?outcome.terminal,
                "background stream: CLI-initiated turn finished"
            ),
            Err(e) => warn!(
                conversation_id = %self.conversation_id,
                turn_id = %turn_id,
                error = %e,
                "background stream: orphan relay task failed"
            ),
        }
    }
}

/// Block refs an out-of-turn card refresh may match in a stored TurnActivity
/// snapshot: the card's own `call_id` (the workflow/background card block id)
/// and, for a `BackgroundTask` progress, the `bg:{task_id}` block id.
fn card_block_refs(card: &ToolCallEventData) -> Vec<String> {
    let mut refs = Vec::new();
    let call_id = card.call_id.trim();
    if !call_id.is_empty() {
        refs.push(call_id.to_owned());
    }
    if let Some(ToolProgress::BackgroundTask { task_id, .. }) = &card.progress {
        let task_id = task_id.trim();
        if !task_id.is_empty() {
            let id = format!("bg:{task_id}");
            if !refs.contains(&id) {
                refs.push(id);
            }
        }
    }
    refs
}

/// P5-125: an overwritten Started is a WARN only while a turn is still live.
/// With no turn running, the previous turn already ended and the missing
/// terminal echo is this CLI's observed behaviour — ordinary back-to-back turns
/// must not spam WARN.
fn overwrite_is_warn(conversation_busy: bool) -> bool {
    conversation_busy
}

fn frame_kind(ev: &AgentStreamEvent) -> &'static str {
    match ev {
        AgentStreamEvent::Text(_) => "text",
        AgentStreamEvent::Thinking(_) => "thinking",
        AgentStreamEvent::ToolCall(_) => "tool_call",
        AgentStreamEvent::AcpToolCall(_) => "acp_tool_call",
        AgentStreamEvent::ToolGroup(_) => "tool_group",
        AgentStreamEvent::Plan(_) => "plan",
        AgentStreamEvent::Permission(_) => "permission",
        AgentStreamEvent::AcpPermission(_) => "acp_permission",
        AgentStreamEvent::Ask(_) => "ask",
        AgentStreamEvent::PlanApproval(_) => "plan_approval",
        AgentStreamEvent::Elicitation(_) => "elicitation",
        AgentStreamEvent::Tips(_) => "tips",
        AgentStreamEvent::Error(_) => "error",
        _ => "other",
    }
}

/// Handle for one spawned watcher, used to detect instance replacement.
pub(crate) struct BackgroundWatcherHandle {
    pub instance_ptr: usize,
    pub join: tokio::task::JoinHandle<()>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use aionui_ai_agent::protocol::events::tool_call::{
        BackgroundTaskKind, ToolCallEventData, ToolCallStatus, ToolGroupEntry, ToolGroupStatus, ToolProgress,
    };
    use aionui_ai_agent::protocol::events::{FinishEventData, MessageLifecycleData, TextEventData, TipType};
    use aionui_api_types::{TURN_ACTIVITY_WS_EVENT, TurnActivityBlockStatus};
    use aionui_common::now_ms;
    use aionui_db::models::ConversationRow;
    use aionui_db::{
        IConversationRepository, ITurnActivityRepository, IUserRepository, SqliteConversationRepository,
        SqliteTurnActivityRepository, SqliteUserRepository, init_database_memory,
    };

    struct Rig {
        user_id: String,
        repo: Arc<SqliteConversationRepository>,
        bus: Arc<aionui_realtime::BroadcastEventBus>,
        runtime_state: Arc<ConversationRuntimeStateService>,
        tx: broadcast::Sender<AgentStreamEvent>,
        activity_repo: Option<Arc<SqliteTurnActivityRepository>>,
        _watcher: tokio::task::JoinHandle<()>,
    }

    async fn rig() -> Rig {
        rig_with_opts(false, PENDING_STARTED_TTL).await
    }

    async fn rig_with(title_only: bool) -> Rig {
        rig_with_opts(title_only, PENDING_STARTED_TTL).await
    }

    async fn rig_with_opts(title_only: bool, pending_started_ttl: std::time::Duration) -> Rig {
        rig_with_delivery(title_only, pending_started_ttl, None).await
    }

    async fn rig_with_delivery(
        title_only: bool,
        pending_started_ttl: std::time::Duration,
        turn_delivery: Option<Arc<dyn crate::turn_delivery::ExternalTurnDeliveryPort>>,
    ) -> Rig {
        rig_full(title_only, false, pending_started_ttl, turn_delivery).await
    }

    async fn rig_card_refresh_only() -> Rig {
        rig_full(false, true, PENDING_STARTED_TTL, None).await
    }

    async fn rig_with_activity() -> Rig {
        rig_full_inner(false, false, PENDING_STARTED_TTL, None, true).await
    }

    async fn rig_full(
        title_only: bool,
        card_refresh_only: bool,
        pending_started_ttl: std::time::Duration,
        turn_delivery: Option<Arc<dyn crate::turn_delivery::ExternalTurnDeliveryPort>>,
    ) -> Rig {
        rig_full_inner(title_only, card_refresh_only, pending_started_ttl, turn_delivery, false).await
    }

    async fn rig_full_inner(
        title_only: bool,
        card_refresh_only: bool,
        pending_started_ttl: std::time::Duration,
        turn_delivery: Option<Arc<dyn crate::turn_delivery::ExternalTurnDeliveryPort>>,
        with_turn_activity: bool,
    ) -> Rig {
        let db = init_database_memory().await.unwrap();
        let user_repo = SqliteUserRepository::new(db.pool().clone());
        let user = user_repo.create_user("user-1", "hash").await.unwrap();
        let repo = Arc::new(SqliteConversationRepository::new(db.pool().clone()));
        repo.create(&ConversationRow {
            id: "conv-1".into(),
            user_id: user.id.clone(),
            name: "test".into(),
            r#type: "claude".into(),
            extra: "{}".into(),
            model: None,
            status: Some("running".into()),
            source: Some("aionui".into()),
            channel_chat_id: None,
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
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(64));
        let runtime_state = Arc::new(ConversationRuntimeStateService::default());
        let (tx, _) = broadcast::channel(64);
        let activity_repo = with_turn_activity.then(|| Arc::new(SqliteTurnActivityRepository::new(db.pool().clone())));
        let turn_activity_repo: Option<Arc<dyn aionui_db::ITurnActivityRepository>> = activity_repo
            .clone()
            .map(|repo| repo as Arc<dyn aionui_db::ITurnActivityRepository>);
        let watcher = BackgroundStreamWatcher {
            conversation_id: "conv-1".into(),
            user_id: user.id.clone(),
            repo: repo.clone(),
            broadcaster: bus.clone(),
            persistence: RuntimePersistenceCoordinator::new(Arc::clone(&runtime_state)),
            runtime_state: Arc::clone(&runtime_state),
            title_only,
            card_refresh_only,
            pending_started_ttl,
            turn_delivery,
            turn_activity_repo,
        };
        let handle = tokio::spawn(watcher.run(tx.subscribe()));
        Rig {
            user_id: user.id,
            repo,
            bus,
            runtime_state,
            tx,
            activity_repo,
            _watcher: handle,
        }
    }

    async fn rows_of_type(rig: &Rig, ty: &str) -> Vec<aionui_db::models::MessageRow> {
        rig.repo
            .list_messages_page(
                &rig.user_id,
                "conv-1",
                &aionui_db::MessagePageParams {
                    limit: 100,
                    direction: aionui_db::MessagePageDirection::InitialLatest,
                },
            )
            .await
            .unwrap()
            .items
            .into_iter()
            .filter(|m| m.r#type == ty)
            .collect()
    }

    /// Poll until `check` yields Some or ~2s passes.
    async fn eventually<T>(mut check: impl AsyncFnMut() -> Option<T>) -> Option<T> {
        for _ in 0..40 {
            if let Some(v) = check().await {
                return Some(v);
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        None
    }

    fn settled_card_with(call_id: &str, status: ToolCallStatus) -> AgentStreamEvent {
        AgentStreamEvent::WorkflowProgress(WorkflowProgressData {
            card: ToolCallEventData {
                image: None,
                call_id: call_id.into(),
                name: "Bash".into(),
                args: serde_json::json!({"command": "sleep 30"}),
                status,
                input: None,
                output: None,
                description: Some("sleep 30 · bg task b1 · 00:01".into()),
                parent_call_id: None,
                label: None,
                progress: None,
                file_changes: None,
            },
            agents: vec![],
            settle_only: false,
        })
    }

    fn settled_card() -> AgentStreamEvent {
        AgentStreamEvent::WorkflowProgress(WorkflowProgressData {
            card: ToolCallEventData {
                image: None,
                call_id: "toolu_bg".into(),
                name: "Bash".into(),
                args: serde_json::json!({"command": "sleep 30"}),
                status: ToolCallStatus::Completed,
                input: None,
                output: None,
                description: Some("sleep 30 · bg task b1 · 00:30".into()),
                parent_call_id: None,
                label: None,
                progress: None,
                file_changes: None,
            },
            agents: vec![ToolGroupEntry {
                call_id: "toolu_bg:1".into(),
                name: "run:A".into(),
                status: ToolGroupStatus::Success,
                description: None,
                progress: None,
                file_changes: None,
            }],
            settle_only: false,
        })
    }

    /// The spinner bug: an out-of-turn card settle used to reach only the live
    /// WebSocket. After a reload the stored row still said `running`, so the
    /// View Steps spinner never ended. The watcher must PERSIST the settle.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn out_of_turn_card_settle_is_persisted_and_forwarded() {
        let rig = rig().await;
        let mut ws = rig.bus.subscribe();
        rig.tx.send(settled_card()).unwrap();

        let row = eventually(async || {
            rows_of_type(&rig, "tool_call")
                .await
                .into_iter()
                .find(|m| m.id == "toolu_bg")
        })
        .await
        .expect("the settled card must be persisted");
        assert_eq!(row.status.as_deref(), Some("finish"), "settled → finish, spinner ends");
        assert!(row.content.contains("00:30"), "latest headline stored: {}", row.content);

        let group = rows_of_type(&rig, "tool_group").await;
        assert_eq!(group.len(), 1, "agent rows persisted too");
        assert_eq!(group[0].id, "toolu_bg:1");
        assert_eq!(group[0].status.as_deref(), Some("finish"));

        // And the live view got both frames.
        let mut kinds = Vec::new();
        while let Ok(evt) = ws.try_recv() {
            if evt.name == "message.stream" {
                kinds.push(evt.data["type"].as_str().unwrap_or("").to_owned());
            }
        }
        assert!(kinds.contains(&"tool_call".to_owned()), "got {kinds:?}");
        assert!(kinds.contains(&"tool_group".to_owned()), "got {kinds:?}");
    }

    /// The dead-conversation bug: after a background task completes, the CLI
    /// starts an unprompted turn to report the result — previously dropped
    /// wholesale. The watcher must run it through a REAL relay: text persisted,
    /// forwarded, and the turn completed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cli_initiated_turn_is_delivered_persisted_and_completed() {
        let rig = rig().await;
        let mut ws = rig.bus.subscribe();
        rig.tx
            .send(AgentStreamEvent::Text(TextEventData {
                content: "BG_DONE — the sleep finished.".into(),
            }))
            .unwrap();
        rig.tx
            .send(AgentStreamEvent::Finish(FinishEventData::default()))
            .unwrap();

        let row = eventually(async || rows_of_type(&rig, "text").await.into_iter().next())
            .await
            .expect("the report text must be persisted");
        assert!(row.content.contains("BG_DONE"), "stored: {}", row.content);

        // Live view saw the content, and the turn was properly closed out. Wait
        // for both events under a generous ceiling instead of a 2 s deadline
        // with 200 ms recv timeouts (which flaked under load).
        let (saw_content, saw_completed) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let mut saw_content = false;
            let mut saw_completed = false;
            while !(saw_content && saw_completed) {
                match ws.recv().await {
                    Ok(evt) => {
                        saw_content |= evt.name == "message.stream" && evt.data["type"] == "content";
                        saw_completed |= evt.name == "turn.completed";
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => break,
                }
            }
            (saw_content, saw_completed)
        })
        .await
        .expect("live-view events must arrive within the bounded wait");
        assert!(saw_content, "the report streams to the live view");
        assert!(saw_completed, "the orphan turn is book-kept like a real turn");
    }

    /// BUG-047: a CLI-initiated turn on a channel-bound conversation is watched
    /// by no channel relay, so the orphan relay must hand its final answer to
    /// the delivery outlet — otherwise the IM chat never learns a background
    /// task finished.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cli_initiated_turn_is_handed_to_the_channel_outlet() {
        #[derive(Default)]
        struct RecordingPort {
            deliveries: std::sync::Mutex<Vec<crate::turn_delivery::TurnOutputDelivery>>,
        }
        #[async_trait::async_trait]
        impl crate::turn_delivery::ExternalTurnDeliveryPort for RecordingPort {
            async fn deliver_turn_output(&self, delivery: crate::turn_delivery::TurnOutputDelivery) {
                self.deliveries.lock().unwrap().push(delivery);
            }
        }

        let port = Arc::new(RecordingPort::default());
        let rig = rig_with_delivery(false, PENDING_STARTED_TTL, Some(port.clone())).await;
        rig.tx
            .send(AgentStreamEvent::Text(TextEventData {
                content: "BG_DONE — the sleep finished.".into(),
            }))
            .unwrap();
        rig.tx
            .send(AgentStreamEvent::Finish(FinishEventData::default()))
            .unwrap();

        for _ in 0..80 {
            if !port.deliveries.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        let deliveries = port.deliveries.lock().unwrap();
        assert_eq!(deliveries.len(), 1, "one orphan turn → one channel delivery");
        assert_eq!(deliveries[0].segments.len(), 1);
        assert!(
            deliveries[0].segments[0].text.contains("BG_DONE"),
            "delivered: {:?}",
            deliveries[0].segments[0].text
        );
    }

    /// A `settle_only` frame updates an EXISTING row and forwards; for an
    /// unknown row it is dropped silently — never inserted, never forwarded
    /// (the same unknown-terminal shape fires for workflow-internal refs that
    /// never had a row; inserting would conjure junk cards).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn settle_only_updates_existing_rows_and_drops_unknown_ones() {
        let rig = rig().await;
        // Seed a live card row the normal way.
        rig.tx
            .send(settled_card_with("toolu_seed", ToolCallStatus::Running))
            .unwrap();
        eventually(async || {
            rows_of_type(&rig, "tool_call")
                .await
                .into_iter()
                .find(|m| m.id == "toolu_seed" && m.status.as_deref() == Some("work"))
        })
        .await
        .expect("seed row persisted as running");

        let mut ws = rig.bus.subscribe();
        // Status-only settle for the seeded row…
        rig.tx
            .send(AgentStreamEvent::WorkflowProgress(WorkflowProgressData {
                card: ToolCallEventData {
                    image: None,
                    call_id: "toolu_seed".into(),
                    name: String::new(),
                    args: serde_json::Value::Null,
                    status: ToolCallStatus::Canceled,
                    input: None,
                    output: None,
                    description: None,
                    parent_call_id: None,
                    label: None,
                    progress: None,
                    file_changes: None,
                },
                agents: vec![],
                settle_only: true,
            }))
            .unwrap();
        // …and one for a row that never existed.
        rig.tx
            .send(AgentStreamEvent::WorkflowProgress(WorkflowProgressData {
                card: ToolCallEventData {
                    image: None,
                    call_id: "toolu_ghost".into(),
                    name: String::new(),
                    args: serde_json::Value::Null,
                    status: ToolCallStatus::Canceled,
                    input: None,
                    output: None,
                    description: None,
                    parent_call_id: None,
                    label: None,
                    progress: None,
                    file_changes: None,
                },
                agents: vec![],
                settle_only: true,
            }))
            .unwrap();

        let row = eventually(async || {
            rows_of_type(&rig, "tool_call")
                .await
                .into_iter()
                .find(|m| m.id == "toolu_seed" && m.status.as_deref() == Some("finish"))
        })
        .await
        .expect("the existing row must settle to finish");
        // Merge-patch kept the row's own identity: name survives a status-only frame.
        assert!(row.content.contains("\"name\":\"Bash\""), "name kept: {}", row.content);

        // The ghost never materialized — no row, no WS frame.
        assert!(
            !rows_of_type(&rig, "tool_call")
                .await
                .iter()
                .any(|m| m.id == "toolu_ghost"),
            "a settle-only frame must never insert"
        );
        let mut ghost_forwarded = false;
        while let Ok(evt) = ws.try_recv() {
            if evt.name == "message.stream" && evt.data["data"]["call_id"] == "toolu_ghost" {
                ghost_forwarded = true;
            }
        }
        assert!(
            !ghost_forwarded,
            "a settle-only frame for an unknown row must not reach the UI"
        );
    }

    /// BUG-176: an aionrs background sub-agent settling after the parent
    /// turn's Finish must still be forwarded and persisted. The parent turn's
    /// relay has exited while the claim stays held for background draining, so
    /// the watcher must consume WorkflowProgress both while draining and after
    /// release — but not while the live turn's relay is still streaming.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn card_refresh_only_watcher_settles_background_card_during_drain() {
        let rig = rig_card_refresh_only().await;
        let claim = rig
            .runtime_state
            .try_claim_turn("conv-1", "turn-parent")
            .expect("claimed");
        let mut ws = rig.bus.subscribe();

        // While the turn is still relaying (claimed, not draining) the
        // watcher leaves the frame to the per-turn relay.
        rig.tx
            .send(settled_card_with("toolu_early", ToolCallStatus::Running))
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(
            rows_of_type(&rig, "tool_call").await.is_empty(),
            "a frame owned by the live relay must not be persisted by the watcher"
        );

        // Once the relay has finished and the claim is draining, the settle
        // frame (emitted by aionrs after the parent Finish) is the watcher's.
        rig.runtime_state.mark_turn_draining("conv-1");
        rig.tx
            .send(settled_card_with("toolu_subagent", ToolCallStatus::Running))
            .unwrap();
        rig.tx
            .send(settled_card_with("toolu_subagent", ToolCallStatus::Completed))
            .unwrap();

        let row = eventually(async || {
            rows_of_type(&rig, "tool_call")
                .await
                .into_iter()
                .find(|m| m.id == "toolu_subagent" && m.status.as_deref() == Some("finish"))
        })
        .await
        .expect("the settle frame during drain must persist as finished");

        let mut forwarded = false;
        while let Ok(evt) = ws.try_recv() {
            if evt.name == "message.stream"
                && evt.data["type"] == "tool_call"
                && evt.data["data"]["call_id"] == "toolu_subagent"
            {
                forwarded = true;
            }
        }
        assert!(forwarded, "the settle frame during drain must reach the UI");

        // After the claim is released (drain completed) a late settle is still
        // consumed as an out-of-turn card refresh.
        drop(claim);
        rig.tx
            .send(settled_card_with("toolu_late", ToolCallStatus::Running))
            .unwrap();
        eventually(async || {
            rows_of_type(&rig, "tool_call")
                .await
                .into_iter()
                .find(|m| m.id == "toolu_late")
        })
        .await
        .expect("a card refresh after claim release must still be persisted");
        assert!(row.content.contains("\"name\":\"Bash\""));
    }

    /// BUG-176: the aionrs watcher is card-refresh-only — stray content frames
    /// must never fabricate an orphan turn.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn card_refresh_only_watcher_ignores_non_card_frames() {
        let rig = rig_card_refresh_only().await;
        let mut ws = rig.bus.subscribe();
        rig.tx
            .send(AgentStreamEvent::Text(TextEventData {
                content: "stray".into(),
            }))
            .unwrap();
        rig.tx
            .send(AgentStreamEvent::Finish(FinishEventData::default()))
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        assert!(
            rows_of_type(&rig, "text").await.is_empty(),
            "card-refresh-only watcher must not open an orphan turn"
        );
        while let Ok(evt) = ws.try_recv() {
            assert_ne!(evt.name, "turn.completed", "no orphan turn may complete");
        }
    }

    /// BUG-037 Phase 2: the aionrs card-refresh-only watcher must persist and
    /// forward the coded COMPACTION_COMPLETED tip produced by the post-terminal
    /// consultation worker, while still dropping ordinary stray tips.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn card_refresh_only_watcher_forwards_compaction_completed_tip() {
        let rig = rig_card_refresh_only().await;
        let mut ws = rig.bus.subscribe();
        rig.tx
            .send(AgentStreamEvent::Tips(TipsEventData {
                content: "Context compacted: 70000 → 12000 tokens".into(),
                tip_type: TipType::Success,
                code: Some(CODE_COMPACTION_COMPLETED.into()),
                params: None,
                supersedes_key: None,
            }))
            .unwrap();
        rig.tx
            .send(AgentStreamEvent::Tips(TipsEventData {
                content: "ordinary stray tip".into(),
                tip_type: TipType::Info,
                code: None,
                params: None,
                supersedes_key: None,
            }))
            .unwrap();

        let row = eventually(async || rows_of_type(&rig, "tips").await.into_iter().next())
            .await
            .expect("the compaction tip must be persisted");
        assert!(row.content.contains(CODE_COMPACTION_COMPLETED), "{}", row.content);

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        let mut forwarded: Option<aionui_api_types::WebSocketMessage<serde_json::Value>> = None;
        while std::time::Instant::now() < deadline && forwarded.is_none() {
            while let Ok(msg) = ws.try_recv() {
                if msg.name == "message.stream" && msg.data["type"] == "tips" {
                    forwarded = Some(msg);
                    break;
                }
            }
            if forwarded.is_none() {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
        let msg = forwarded.expect("the compaction tip must be forwarded to the frontend");
        assert_eq!(msg.data["data"]["code"], CODE_COMPACTION_COMPLETED);

        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        let rows = rows_of_type(&rig, "tips").await;
        assert_eq!(rows.len(), 1, "ordinary stray tips must still be dropped: {rows:?}");
    }

    fn card_refresh_permission_fixture() -> aionui_common::Confirmation {
        aionui_common::Confirmation {
            id: "c1".into(),
            call_id: "call_1".into(),
            title: Some("edit wants to use: Edit".into()),
            action: Some("Edit".into()),
            description: "[subagent worker] Edit file".into(),
            command_type: Some("edit".into()),
            options: Vec::new(),
            questions: None,
            plan: None,
            elicitation: None,
        }
    }

    async fn wait_for_ws_message(
        ws: &mut broadcast::Receiver<aionui_api_types::WebSocketMessage<serde_json::Value>>,
        predicate: impl Fn(&aionui_api_types::WebSocketMessage<serde_json::Value>) -> bool,
    ) -> Option<aionui_api_types::WebSocketMessage<serde_json::Value>> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        while std::time::Instant::now() < deadline {
            while let Ok(msg) = ws.try_recv() {
                if predicate(&msg) {
                    return Some(msg);
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        None
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn card_refresh_only_watcher_forwards_acp_permission_without_turn() {
        use aionui_ai_agent::protocol::events::AcpPermissionEventData;
        let rig = rig_card_refresh_only().await;
        let mut ws = rig.bus.subscribe();
        rig.tx
            .send(AgentStreamEvent::AcpPermission(AcpPermissionEventData::Confirmation(
                card_refresh_permission_fixture(),
            )))
            .unwrap();

        let msg = wait_for_ws_message(&mut ws, |msg| {
            msg.name == "message.stream" && msg.data["type"] == "acp_permission"
        })
        .await
        .expect("out-of-turn acp_permission frame must reach the WebSocket");
        assert_eq!(msg.data["msg_id"], "");
        assert_eq!(msg.data["turn_id"], "");
        assert_eq!(msg.data["data"]["call_id"], "call_1");
        assert_eq!(msg.data["data"]["id"], "c1");
        assert!(!rig.runtime_state.is_claimed("conv-1"));

        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert!(rows_of_type(&rig, "text").await.is_empty(), "no orphan turn text row");
        assert!(
            rows_of_type(&rig, "tool_call").await.is_empty(),
            "no synthetic tool_call row"
        );
        while let Ok(msg) = ws.try_recv() {
            assert_ne!(msg.name, "turn.completed", "no orphan turn may complete");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn card_refresh_only_watcher_leaves_acp_permission_to_active_relay() {
        use aionui_ai_agent::protocol::events::AcpPermissionEventData;
        let rig = rig_card_refresh_only().await;
        let claim = rig
            .runtime_state
            .try_claim_turn("conv-1", "turn-parent")
            .expect("claimed");
        let mut ws = rig.bus.subscribe();
        rig.tx
            .send(AgentStreamEvent::AcpPermission(AcpPermissionEventData::Confirmation(
                card_refresh_permission_fixture(),
            )))
            .unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        while let Ok(msg) = ws.try_recv() {
            assert!(
                !(msg.name == "message.stream" && msg.data["type"] == "acp_permission"),
                "the live relay owns the permission frame while the turn is claimed"
            );
        }
        drop(claim);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn card_refresh_only_watcher_forwards_acp_permission_while_draining() {
        use aionui_ai_agent::protocol::events::AcpPermissionEventData;
        let rig = rig_card_refresh_only().await;
        let claim = rig
            .runtime_state
            .try_claim_turn("conv-1", "turn-parent")
            .expect("claimed");
        rig.runtime_state.mark_turn_draining("conv-1");
        let mut ws = rig.bus.subscribe();
        rig.tx
            .send(AgentStreamEvent::AcpPermission(AcpPermissionEventData::Confirmation(
                card_refresh_permission_fixture(),
            )))
            .unwrap();

        let msg = wait_for_ws_message(&mut ws, |msg| {
            msg.name == "message.stream" && msg.data["type"] == "acp_permission"
        })
        .await
        .expect("a draining turn's watcher must forward the permission frame");
        assert_eq!(msg.data["msg_id"], "");
        assert_eq!(msg.data["data"]["call_id"], "call_1");
        drop(claim);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn card_refresh_only_watcher_broadcasts_remove_for_removed_confirmation() {
        use aionui_ai_agent::protocol::events::ConfirmationRemovedData;
        let rig = rig_card_refresh_only().await;
        let mut ws = rig.bus.subscribe();
        rig.tx
            .send(AgentStreamEvent::ConfirmationRemoved(ConfirmationRemovedData {
                id: "c1".into(),
                call_id: "call-1".into(),
            }))
            .unwrap();

        let msg = wait_for_ws_message(&mut ws, |msg| msg.name == "confirmation.remove")
            .await
            .expect("out-of-turn ConfirmationRemoved must broadcast confirmation.remove");
        assert_eq!(msg.data["conversation_id"], "conv-1");
        assert_eq!(msg.data["id"], "c1");
        assert_eq!(msg.data["call_id"], "call-1");

        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert!(rows_of_type(&rig, "text").await.is_empty(), "no orphan turn text row");
        while let Ok(msg) = ws.try_recv() {
            assert_ne!(msg.name, "turn.completed", "no orphan turn may complete");
            assert!(
                !(msg.name == "message.stream" && msg.data["type"] == "confirmation_removed"),
                "internal ConfirmationRemoved must never be forwarded as a stream frame"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn card_refresh_only_watcher_leaves_confirmation_removed_to_active_relay() {
        use aionui_ai_agent::protocol::events::ConfirmationRemovedData;
        let rig = rig_card_refresh_only().await;
        let claim = rig
            .runtime_state
            .try_claim_turn("conv-1", "turn-parent")
            .expect("claimed");
        let mut ws = rig.bus.subscribe();
        rig.tx
            .send(AgentStreamEvent::ConfirmationRemoved(ConfirmationRemovedData {
                id: "c1".into(),
                call_id: "call-1".into(),
            }))
            .unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        while let Ok(msg) = ws.try_recv() {
            assert_ne!(
                msg.name, "confirmation.remove",
                "the active relay owns the remove broadcast while the turn is claimed"
            );
        }
        drop(claim);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn card_refresh_only_watcher_broadcasts_remove_while_draining() {
        use aionui_ai_agent::protocol::events::ConfirmationRemovedData;
        let rig = rig_card_refresh_only().await;
        let claim = rig
            .runtime_state
            .try_claim_turn("conv-1", "turn-parent")
            .expect("claimed");
        rig.runtime_state.mark_turn_draining("conv-1");
        let mut ws = rig.bus.subscribe();
        rig.tx
            .send(AgentStreamEvent::ConfirmationRemoved(ConfirmationRemovedData {
                id: "c1".into(),
                call_id: "call-1".into(),
            }))
            .unwrap();

        let msg = wait_for_ws_message(&mut ws, |msg| msg.name == "confirmation.remove")
            .await
            .expect("a draining turn's watcher must broadcast confirmation.remove");
        assert_eq!(msg.data["id"], "c1");
        assert_eq!(msg.data["call_id"], "call-1");
        drop(claim);
    }

    /// BUG-176: the same drain-window card refresh works for the full Session
    /// watcher (its per-turn relay is equally gone while the claim drains).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn session_watcher_settles_card_refresh_while_turn_draining() {
        let rig = rig().await;
        let claim = rig
            .runtime_state
            .try_claim_turn("conv-1", "turn-parent")
            .expect("claimed");
        rig.runtime_state.mark_turn_draining("conv-1");
        rig.tx
            .send(settled_card_with("toolu_session_drain", ToolCallStatus::Running))
            .unwrap();
        rig.tx
            .send(settled_card_with("toolu_session_drain", ToolCallStatus::Completed))
            .unwrap();
        eventually(async || {
            rows_of_type(&rig, "tool_call")
                .await
                .into_iter()
                .find(|m| m.id == "toolu_session_drain" && m.status.as_deref() == Some("finish"))
        })
        .await
        .expect("the settle frame during drain must persist for the full watcher too");
        drop(claim);
    }

    /// P5-131: a Started arms only when the id names a persisted message.
    async fn seed_user_message(rig: &Rig, id: &str) {
        seed_user_message_with_content(rig, id, "queued while running").await;
    }

    async fn seed_user_message_with_content(rig: &Rig, id: &str, content: &str) {
        seed_message(rig, id, "text", content).await;
    }

    async fn seed_message(rig: &Rig, id: &str, msg_type: &str, content: &str) {
        rig.repo
            .insert_message(
                &rig.user_id,
                &aionui_db::models::MessageRow {
                    id: id.into(),
                    conversation_id: "conv-1".into(),
                    msg_id: Some(id.into()),
                    r#type: msg_type.into(),
                    content: serde_json::json!({ "content": content }).to_string(),
                    position: Some("right".into()),
                    status: Some("finish".into()),
                    hidden: false,
                    created_at: now_ms(),
                    backend_turn_id: None,
                },
            )
            .await
            .unwrap();
    }

    /// Mid-turn interjection (Task 3): claude opens a follow-up turn for a
    /// queued user message and announces it with `MessageLifecycle{Started}`.
    /// That turn SERVES a user message, so the watcher must claim it — the UI
    /// keeps showing `running` instead of flashing idle while the answer
    /// streams — and release the claim when the turn finishes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn agent_turn_serving_a_user_message_is_claimed() {
        let rig = rig().await;
        seed_user_message(&rig, "cmsg-1").await;
        rig.tx
            .send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
                client_msg_id: "cmsg-1".into(),
                phase: MessageLifecyclePhase::Started,
            }))
            .unwrap();
        rig.tx
            .send(AgentStreamEvent::Text(TextEventData {
                content: "answer to the interjected message".into(),
            }))
            .unwrap();

        // The orphan turn must hold the conversation claim while it streams.
        let turn = eventually(async || rig.runtime_state.active_turn_id_for("conv-1"))
            .await
            .expect("agent-started turn serving a user message must be claimed");
        assert!(!turn.is_empty());

        // …and release it once the turn ends.
        rig.tx
            .send(AgentStreamEvent::Finish(FinishEventData::default()))
            .unwrap();
        eventually(async || (!rig.runtime_state.is_claimed("conv-1")).then_some(()))
            .await
            .expect("the claim must be released after the turn finished");
    }

    /// P5-131 regression guard: a user message WITH attachments is still one
    /// `type="text"` row (attachments are inlined into its content — there is no
    /// file/image message row), so the new existence check must not treat it as
    /// synthetic. The turn is claimed exactly like a text-only message.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn attachment_user_message_still_arms_and_is_claimed() {
        let rig = rig().await;
        seed_user_message_with_content(
            &rig,
            "cmsg-files",
            "please check these\n[[AION_FILES]]\n/tmp/a.png\n/tmp/b.pdf",
        )
        .await;
        rig.tx
            .send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
                client_msg_id: "cmsg-files".into(),
                phase: MessageLifecyclePhase::Started,
            }))
            .unwrap();
        rig.tx
            .send(AgentStreamEvent::Text(TextEventData {
                content: "answer to the attachment message".into(),
            }))
            .unwrap();

        let turn = eventually(async || rig.runtime_state.active_turn_id_for("conv-1"))
            .await
            .expect("an attachment message must still arm and claim the turn");
        assert!(!turn.is_empty());

        rig.tx
            .send(AgentStreamEvent::Finish(FinishEventData::default()))
            .unwrap();
        eventually(async || (!rig.runtime_state.is_claimed("conv-1")).then_some(()))
            .await
            .expect("the claim must be released after the turn finished");
    }

    /// P5-131: the existence check is type-agnostic — a msg_id that only has a
    /// non-text row (e.g. a `tool_call` row) still counts as persisted, so the
    /// Started arms and claims. Guards against a future message type silently
    /// disabling the mid-turn claim.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn any_persisted_message_type_still_arms_a_started() {
        let rig = rig().await;
        seed_message(&rig, "cmsg-tool", "tool_call", "{}").await;
        rig.tx
            .send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
                client_msg_id: "cmsg-tool".into(),
                phase: MessageLifecyclePhase::Started,
            }))
            .unwrap();
        rig.tx
            .send(AgentStreamEvent::Text(TextEventData {
                content: "answer tied to a non-text row".into(),
            }))
            .unwrap();

        let turn = eventually(async || rig.runtime_state.active_turn_id_for("conv-1"))
            .await
            .expect("any persisted row for the msg_id must arm the Started");
        assert!(!turn.is_empty());

        rig.tx
            .send(AgentStreamEvent::Finish(FinishEventData::default()))
            .unwrap();
        eventually(async || (!rig.runtime_state.is_claimed("conv-1")).then_some(()))
            .await
            .expect("the claim must be released after the turn finished");
    }

    /// B5 receipt badge (Task 4): a `MessageLifecycle{Started}` echo for a
    /// mid-turn user message flips its persisted status "pending" → "finish"
    /// and broadcasts `message.statusChanged`, so the 待接收 badge resolves.
    /// A second echo (Completed) or an echo for an unknown/ordinary message
    /// must not produce further updates.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn lifecycle_started_flips_pending_user_message_and_broadcasts() {
        let rig = rig().await;
        // Seed the mid-turn user row exactly as deliver_midturn_message writes it.
        rig.repo
            .insert_message(
                &rig.user_id,
                &aionui_db::models::MessageRow {
                    id: "um-1".into(),
                    conversation_id: "conv-1".into(),
                    msg_id: Some("um-1".into()),
                    r#type: "text".into(),
                    content: serde_json::json!({"content": "mid-turn interjection"}).to_string(),
                    position: Some("right".into()),
                    status: Some("pending".into()),
                    hidden: false,
                    created_at: now_ms(),
                    backend_turn_id: None,
                },
            )
            .await
            .unwrap();
        // An ordinary (finish) user row an echo must never touch.
        rig.repo
            .insert_message(
                &rig.user_id,
                &aionui_db::models::MessageRow {
                    id: "um-2".into(),
                    conversation_id: "conv-1".into(),
                    msg_id: Some("um-2".into()),
                    r#type: "text".into(),
                    content: serde_json::json!({"content": "ordinary"}).to_string(),
                    position: Some("right".into()),
                    status: Some("finish".into()),
                    hidden: false,
                    created_at: now_ms(),
                    backend_turn_id: None,
                },
            )
            .await
            .unwrap();
        let mut ws = rig.bus.subscribe();
        rig.tx
            .send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
                client_msg_id: "um-1".into(),
                phase: MessageLifecyclePhase::Started,
            }))
            .unwrap();

        let row = eventually(async || {
            rows_of_type(&rig, "text")
                .await
                .into_iter()
                .find(|m| m.id == "um-1" && m.status.as_deref() == Some("finish"))
        })
        .await
        .expect("Started echo must flip the pending user row to finish");
        assert_eq!(row.status.as_deref(), Some("finish"));

        let saw_status_changed = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                match ws.recv().await {
                    Ok(evt) => {
                        if evt.name == "message.statusChanged" {
                            assert_eq!(evt.data["conversation_id"], "conv-1");
                            assert_eq!(evt.data["msg_id"], "um-1");
                            assert_eq!(evt.data["status"], "finish");
                            return true;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => return false,
                }
            }
        })
        .await
        .expect("message.statusChanged must arrive within the bounded wait");
        assert!(saw_status_changed, "message.statusChanged must be broadcast");

        // An echo for an already-finish row is a no-op (guarded flip).
        rig.tx
            .send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
                client_msg_id: "um-2".into(),
                phase: MessageLifecyclePhase::Completed,
            }))
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let mut extra = 0;
        while let Ok(evt) = ws.try_recv() {
            if evt.name == "message.statusChanged" {
                extra += 1;
            }
        }
        assert_eq!(extra, 0, "an echo for an ordinary message must not broadcast");
    }

    /// #758 design intent: a pure background continuation (a detached exec
    /// still streaming, with NO client_msg_id association) must stay UNCLAIMED
    /// so the user keeps working — claiming it would lock the input box.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pure_background_continuation_is_not_claimed() {
        let rig = rig().await;
        rig.tx
            .send(AgentStreamEvent::Text(TextEventData {
                content: "BG_DONE — the sleep finished.".into(),
            }))
            .unwrap();
        // Assert WHILE the turn is still open — a wrongly taken claim would
        // already be released again after Finish, hiding the bug.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(
            !rig.runtime_state.is_claimed("conv-1"),
            "a pure background continuation must not be claimed"
        );
        rig.tx
            .send(AgentStreamEvent::Finish(FinishEventData::default()))
            .unwrap();
        // And the turn is still delivered (persisted) as before.
        eventually(async || rows_of_type(&rig, "text").await.into_iter().next())
            .await
            .expect("background turn content must still be delivered");
    }

    /// Review fix (Task 3): a `Started` whose terminal echo was LOST (broadcast
    /// lag dropping frames, a CLI crash between phases) must not stay armed
    /// forever — a LATER background continuation is not the turn that Started
    /// announced (a serving turn's first frame follows Started within seconds)
    /// and must NOT be claimed, or the input box locks for the whole detached
    /// exec (#758's regression).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stale_started_without_terminal_echo_does_not_claim_a_later_turn() {
        let rig = rig_with_opts(false, std::time::Duration::from_millis(50)).await;
        seed_user_message(&rig, "cmsg-lost").await;
        rig.tx
            .send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
                client_msg_id: "cmsg-lost".into(),
                phase: MessageLifecyclePhase::Started,
            }))
            .unwrap();
        // No Completed/Cancelled ever arrives; wait past the pending TTL.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        rig.tx
            .send(AgentStreamEvent::Text(TextEventData {
                content: "much later background report".into(),
            }))
            .unwrap();
        // Assert WHILE the turn is still open (a wrongly taken claim would be
        // released again after Finish, hiding the bug).
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(
            !rig.runtime_state.is_claimed("conv-1"),
            "a stale Started must not claim a later background continuation"
        );
        rig.tx
            .send(AgentStreamEvent::Finish(FinishEventData::default()))
            .unwrap();
        eventually(async || rows_of_type(&rig, "text").await.into_iter().next())
            .await
            .expect("background turn content must still be delivered");
    }

    /// P5-125/P5-131: the compact worker's synthetic `compact-<ms>` id has no
    /// persisted user message, so its Started must not arm — a later background
    /// continuation must never be claimed as if it served that message.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn synthetic_compact_started_does_not_arm_a_pending_user_message() {
        let rig = rig().await;
        rig.tx
            .send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
                client_msg_id: "compact-1796832871374".into(),
                phase: MessageLifecyclePhase::Started,
            }))
            .unwrap();
        rig.tx
            .send(AgentStreamEvent::Text(TextEventData {
                content: "background report after a compaction".into(),
            }))
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(
            !rig.runtime_state.is_claimed("conv-1"),
            "a synthetic compact id must never claim a turn"
        );
        rig.tx
            .send(AgentStreamEvent::Finish(FinishEventData::default()))
            .unwrap();
        eventually(async || rows_of_type(&rig, "text").await.into_iter().next())
            .await
            .expect("the background turn is still delivered");
    }

    /// P5-131: only a live turn makes an overwritten Started a WARN; ordinary
    /// back-to-back turns (previous turn already ended, terminal echo absent in
    /// this CLI) stay at debug.
    #[test]
    fn overwrite_is_a_warn_only_while_a_turn_is_live() {
        assert!(overwrite_is_warn(true), "an overwrite during a live turn is a warning");
        assert!(!overwrite_is_warn(false), "a finished-turn overwrite is expected noise");
    }
    /// a LATER agent-started turn with no fresh association is a pure
    /// background continuation again and must not inherit a stale claim.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn completed_lifecycle_clears_the_pending_user_message() {
        let rig = rig().await;
        seed_user_message(&rig, "cmsg-1").await;
        rig.tx
            .send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
                client_msg_id: "cmsg-1".into(),
                phase: MessageLifecyclePhase::Started,
            }))
            .unwrap();
        rig.tx
            .send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
                client_msg_id: "cmsg-1".into(),
                phase: MessageLifecyclePhase::Completed,
            }))
            .unwrap();
        rig.tx
            .send(AgentStreamEvent::Text(TextEventData {
                content: "later unrelated background report".into(),
            }))
            .unwrap();
        // Assert WHILE the turn is still open (see the test above).
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(
            !rig.runtime_state.is_claimed("conv-1"),
            "a consumed lifecycle must not leave a stale claim behind"
        );
        rig.tx
            .send(AgentStreamEvent::Finish(FinishEventData::default()))
            .unwrap();
        eventually(async || rows_of_type(&rig, "text").await.into_iter().next())
            .await
            .expect("background turn content must still be delivered");
    }

    /// While a USER turn is active, its own relay owns every frame — the watcher
    /// must not double-deliver.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn frames_during_an_active_turn_are_left_to_the_turn_relay() {
        let rig = rig().await;
        let claim = rig
            .runtime_state
            .try_claim_turn("conv-1", "turn-user")
            .expect("claimed");
        rig.tx
            .send(AgentStreamEvent::Text(TextEventData {
                content: "in-turn text the relay owns".into(),
            }))
            .unwrap();
        rig.tx
            .send(AgentStreamEvent::Finish(FinishEventData::default()))
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        assert!(
            rows_of_type(&rig, "text").await.is_empty(),
            "the watcher must stay out of an active turn"
        );
        drop(claim);
    }

    /// A title-only (ACP manager) watcher applies titles even while a user
    /// turn is ACTIVE — pi/omp fire session_info_update ~1ms before the turn's
    /// Finish, racing the per-turn relay's exit; the gate-free consumer is the
    /// only one that reliably sees it.
    ///
    /// Since #4383 Bug2 the title-only whitelist also lets orphan CONTENT
    /// frames through, but the active-turn gate still keeps the watcher out of
    /// a turn the per-turn relay owns.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn title_only_watcher_applies_title_even_during_active_turn() {
        let rig = rig_with(true).await;
        let claim = rig
            .runtime_state
            .try_claim_turn("conv-1", "turn-user")
            .expect("claimed");
        rig.tx
            .send(AgentStreamEvent::AcpSessionInfo(serde_json::json!({
                "title": "创建带时间戳的JSON文件"
            })))
            .unwrap();
        rig.tx
            .send(AgentStreamEvent::Text(TextEventData {
                content: "acp content the manager path owns".into(),
            }))
            .unwrap();

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        loop {
            let row = rig.repo.get(&rig.user_id, "conv-1").await.unwrap().unwrap();
            if row.name == "创建带时间戳的JSON文件" {
                assert_eq!(row.name_source.as_deref(), Some("agent"));
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "title-only watcher must apply mid-turn titles, name still {:?}",
                row.name
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        // The content frame must not be delivered while a user turn owns the
        // stream; that is the active-turn gate, not the title-only whitelist.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(
            rows_of_type(&rig, "text").await.is_empty(),
            "an active turn must keep the watcher out of content delivery"
        );
        drop(claim);
    }

    /// #4383 Bug2: an ACP background turn that completes after the prompt's
    /// Finish (image-generator subagent, CLI-initiated unprompted turn) must
    /// open an orphan turn and persist its content, even though ACP watchers
    /// are title-only.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn title_only_watcher_delivers_acp_orphan_content() {
        use aionui_ai_agent::protocol::events::tool_call::{
            AcpToolCallEventData, AcpToolCallSessionUpdateKind, AcpToolCallStatus, AcpToolCallUpdateData,
        };

        let rig = rig_with(true).await;
        let mut ws = rig.bus.subscribe();
        rig.tx
            .send(AgentStreamEvent::AcpToolCall(AcpToolCallEventData {
                session_id: "sess-1".into(),
                update: AcpToolCallUpdateData {
                    session_update: AcpToolCallSessionUpdateKind::ToolCall,
                    tool_call_id: "atc-bg-1".into(),
                    status: Some(AcpToolCallStatus::InProgress),
                    title: Some("Bash".into()),
                    kind: None,
                    raw_input: Some(serde_json::json!({"command": "generate-image"})),
                    raw_output: None,
                    content: None,
                    locations: None,
                },
                meta: None,
            }))
            .unwrap();
        rig.tx
            .send(AgentStreamEvent::Text(TextEventData {
                content: "background subagent finished".into(),
            }))
            .unwrap();
        rig.tx
            .send(AgentStreamEvent::Finish(FinishEventData::default()))
            .unwrap();

        let texts = eventually(|| async {
            let rows = rows_of_type(&rig, "text").await;
            (!rows.is_empty()).then_some(rows)
        })
        .await
        .expect("ACP orphan turn must persist its text");
        assert_eq!(texts.len(), 1, "one assistant message per orphan turn");
        let text_body: serde_json::Value = serde_json::from_str(&texts[0].content).unwrap();
        assert_eq!(text_body["content"], "background subagent finished");

        let tools = rows_of_type(&rig, "acp_tool_call").await;
        assert_eq!(tools.len(), 1, "the ACP tool card must be persisted");

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        let mut completed = 0;
        while std::time::Instant::now() < deadline && completed == 0 {
            while let Ok(msg) = ws.try_recv() {
                if msg.name == "turn.completed" {
                    completed += 1;
                }
            }
            if completed == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
        // Drain anything that arrives just after the first completion.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        while let Ok(msg) = ws.try_recv() {
            if msg.name == "turn.completed" {
                completed += 1;
            }
        }
        assert!(completed > 0, "the orphan turn must emit turn.completed");
        assert_eq!(completed, 1, "turn.completed must fire exactly once");
    }

    /// The active-turn gate still wins over the title-only content whitelist:
    /// no orphan turn may be created while a user turn is claimed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn title_only_watcher_skips_orphan_content_during_active_turn() {
        let rig = rig_with(true).await;
        let claim = rig
            .runtime_state
            .try_claim_turn("conv-1", "turn-user")
            .expect("claimed");
        rig.tx
            .send(AgentStreamEvent::Text(TextEventData {
                content: "content owned by the per-turn relay".into(),
            }))
            .unwrap();
        rig.tx
            .send(AgentStreamEvent::Finish(FinishEventData::default()))
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;

        assert!(
            rows_of_type(&rig, "text").await.is_empty(),
            "no orphan turn while a user turn is active"
        );
        drop(claim);
    }

    /// The title-only whitelist must not widen beyond orphan-turn content:
    /// config/mode snapshots keep the old dropped behaviour for ACP watchers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn title_only_watcher_still_drops_config_and_mode_frames() {
        let rig = rig_with(true).await;
        let mut ws = rig.bus.subscribe();
        rig.tx
            .send(AgentStreamEvent::AcpConfigOption(serde_json::json!({
                "config_options": [{"id": "mode", "category": "mode", "current_value": "plan"}]
            })))
            .unwrap();
        rig.tx
            .send(AgentStreamEvent::AcpModeInfo(serde_json::json!({
                "current_mode_id": "plan"
            })))
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;

        while let Ok(msg) = ws.try_recv() {
            assert_ne!(
                msg.data["type"], "acp_config_option",
                "title-only watchers must keep dropping config snapshots"
            );
            assert_ne!(
                msg.data["type"], "acp_mode_info",
                "title-only watchers must keep dropping mode snapshots"
            );
        }
        assert!(rows_of_type(&rig, "text").await.is_empty());
    }

    /// ACP permission requests raised by background work must reach the
    /// frontend, but the relay forwards them without persisting a row
    /// (`stream_relay.rs:770-780`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn title_only_watcher_forwards_acp_permission_without_persisting() {
        use aionui_ai_agent::protocol::events::{
            AcpPermissionEventData, AcpPermissionOptionData, AcpPermissionOptionKind, AcpPermissionRequestData,
            AcpPermissionToolCall,
        };

        let rig = rig_with(true).await;
        let mut ws = rig.bus.subscribe();
        rig.tx
            .send(AgentStreamEvent::AcpPermission(AcpPermissionEventData::Request(
                AcpPermissionRequestData {
                    session_id: "sess-1".into(),
                    tool_call: AcpPermissionToolCall {
                        tool_call_id: "atc-perm-1".into(),
                        status: None,
                        title: Some("Bash".into()),
                        kind: None,
                        raw_input: None,
                        raw_output: None,
                        content: None,
                        locations: None,
                        meta: None,
                    },
                    options: vec![AcpPermissionOptionData {
                        option_id: "allow-once".into(),
                        name: "Allow once".into(),
                        kind: AcpPermissionOptionKind::AllowOnce,
                        meta: None,
                    }],
                    meta: None,
                },
            )))
            .unwrap();

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        let mut forwarded = None;
        while std::time::Instant::now() < deadline && forwarded.is_none() {
            while let Ok(msg) = ws.try_recv() {
                if msg.name == "message.stream" && msg.data["type"] == "acp_permission" {
                    forwarded = Some(msg);
                    break;
                }
            }
            if forwarded.is_none() {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
        let forwarded = forwarded.expect("an out-of-turn ACP permission must reach the frontend");
        assert_eq!(forwarded.data["conversation_id"], "conv-1");

        assert!(
            rows_of_type(&rig, "acp_permission").await.is_empty(),
            "permission frames are forwarded, never persisted"
        );
        assert!(rows_of_type(&rig, "permission").await.is_empty());
    }

    /// Repeated updates for one ACP tool call must update the same row, not
    /// append a second one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn title_only_watcher_upserts_repeated_acp_tool_updates() {
        use aionui_ai_agent::protocol::events::tool_call::{
            AcpToolCallEventData, AcpToolCallSessionUpdateKind, AcpToolCallStatus, AcpToolCallUpdateData,
        };

        let rig = rig_with(true).await;
        let send_update = |kind, status| {
            let event = AgentStreamEvent::AcpToolCall(AcpToolCallEventData {
                session_id: "sess-1".into(),
                update: AcpToolCallUpdateData {
                    session_update: kind,
                    tool_call_id: "atc-upsert-1".into(),
                    status: Some(status),
                    title: None,
                    kind: None,
                    raw_input: None,
                    raw_output: None,
                    content: None,
                    locations: None,
                },
                meta: None,
            });
            rig.tx.send(event).unwrap();
        };
        send_update(AcpToolCallSessionUpdateKind::ToolCall, AcpToolCallStatus::InProgress);
        send_update(
            AcpToolCallSessionUpdateKind::ToolCallUpdate,
            AcpToolCallStatus::Completed,
        );
        rig.tx
            .send(AgentStreamEvent::Finish(FinishEventData::default()))
            .unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        assert_eq!(
            rows_of_type(&rig, "acp_tool_call").await.len(),
            1,
            "updates for one call_id must not create extra rows"
        );
    }

    /// The claude generate_session_title reply lands seconds AFTER the first
    /// turn's Finish (live 2026-08-04), between turns — the watcher must apply
    /// it (guarded rename + nameUpdated broadcast), since the per-turn relay is
    /// already gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn between_turns_agent_title_renames_and_broadcasts() {
        let rig = rig().await;
        let mut ws = rig.bus.subscribe();
        rig.tx
            .send(AgentStreamEvent::AcpSessionInfo(serde_json::json!({
                "title": "Fix login bug"
            })))
            .unwrap();

        // Poll until the watcher applies the rename (bounded).
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        loop {
            let row = rig.repo.get(&rig.user_id, "conv-1").await.unwrap().unwrap();
            if row.name == "Fix login bug" {
                assert_eq!(row.name_source.as_deref(), Some("agent"));
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "watcher did not apply the between-turns title, name still {:?}",
                row.name
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }

        let mut saw_name_updated = false;
        while let Ok(msg) = ws.try_recv() {
            if msg.name == "conversation.nameUpdated" {
                saw_name_updated = true;
                assert_eq!(msg.data["conversation_id"], "conv-1");
                assert_eq!(msg.data["name"], "Fix login bug");
            }
        }
        assert!(saw_name_updated, "nameUpdated must be broadcast");
    }

    /// Live 2026-08-19 (conv a7f2838a): the title reply landed 0.6s AFTER the
    /// watcher had lent its receiver to a CLI-initiated orphan turn
    /// (`run_orphan_turn`), so the watcher's own gate-free title arm never saw
    /// the frame — the nested relay was the only consumer, dropped it, and the
    /// one-shot claude latch was already completed (no retry). A title frame
    /// arriving MID-orphan-turn must still rename the conversation.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn title_arriving_mid_orphan_turn_still_renames() {
        let rig = rig().await;
        // Orphan-turn content first: the watcher claims the turn and hands its
        // receiver to the nested relay before the title frame arrives.
        rig.tx
            .send(AgentStreamEvent::Text(TextEventData {
                content: "background continuation".into(),
            }))
            .unwrap();
        rig.tx
            .send(AgentStreamEvent::AcpSessionInfo(serde_json::json!({
                "title": "Fix login bug"
            })))
            .unwrap();
        rig.tx
            .send(AgentStreamEvent::Finish(FinishEventData::default()))
            .unwrap();

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        loop {
            let row = rig.repo.get(&rig.user_id, "conv-1").await.unwrap().unwrap();
            if row.name == "Fix login bug" {
                assert_eq!(row.name_source.as_deref(), Some("agent"));
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "a title arriving mid-orphan-turn must still be applied, name still {:?}",
                row.name
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    /// A config-options snapshot arriving BETWEEN turns must still reach the frontend.
    ///
    /// This is exactly when a mode confirmation lands for the backends that apply a
    /// switch only from the next turn (codex: "for subsequent turns", verified in
    /// samples/codex-cli/0.146.0/schema/v2/ThreadSettingsUpdateParams.json), and also
    /// when an agent changes mode on its own (claude's autonomous plan-exit emits a
    /// `system/status{permissionMode}` while idle). The per-turn relay is gone by then,
    /// so the watcher is the only path left — dropping the frame here left the picker
    /// showing a mode the agent was no longer in, with no way to notice.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn between_turns_config_option_snapshot_is_forwarded() {
        let rig = rig().await;
        let mut ws = rig.bus.subscribe();
        rig.tx
            .send(AgentStreamEvent::AcpConfigOption(serde_json::json!({
                "config_options": [{
                    "id": "mode",
                    "category": "mode",
                    "type": "select",
                    "current_value": "plan",
                    "options": [{"value": "plan"}, {"value": "default"}]
                }]
            })))
            .unwrap();

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        let mut forwarded: Option<aionui_api_types::WebSocketMessage<serde_json::Value>> = None;
        while std::time::Instant::now() < deadline && forwarded.is_none() {
            while let Ok(msg) = ws.try_recv() {
                if msg.name == "message.stream" && msg.data["type"] == "acp_config_option" {
                    forwarded = Some(msg);
                    break;
                }
            }
            if forwarded.is_none() {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
        let msg = forwarded.expect("an out-of-turn acp_config_option must be forwarded to the frontend");
        assert_eq!(msg.data["conversation_id"], "conv-1");
        assert_eq!(
            msg.data["data"]["config_options"][0]["current_value"], "plan",
            "the confirmed value must survive the hop"
        );
    }

    /// The ACP analogue of the test above. An ACP agent reports an applied mode via
    /// `current_mode_update`, which translates to `AcpModeInfo` — and per the ACP schema
    /// the agent may change mode on its own ("Agents may also change modes autonomously
    /// and notify the client via `current_mode_update`",
    /// agent-client-protocol-schema-1.5.0/src/v1/agent.rs), i.e. with no turn in flight.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn between_turns_acp_mode_info_is_forwarded() {
        let rig = rig().await;
        let mut ws = rig.bus.subscribe();
        rig.tx
            .send(AgentStreamEvent::AcpModeInfo(serde_json::json!({
                "current_mode_id": "plan"
            })))
            .unwrap();

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        let mut forwarded: Option<aionui_api_types::WebSocketMessage<serde_json::Value>> = None;
        while std::time::Instant::now() < deadline && forwarded.is_none() {
            while let Ok(msg) = ws.try_recv() {
                if msg.name == "message.stream" && msg.data["type"] == "acp_mode_info" {
                    forwarded = Some(msg);
                    break;
                }
            }
            if forwarded.is_none() {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
        let msg = forwarded.expect("an out-of-turn acp_mode_info must be forwarded to the frontend");
        assert_eq!(msg.data["data"]["current_mode_id"], "plan");
    }

    /// BUG-045: the `/compact` worker dispatches outside the orchestrator, so the
    /// completed-compaction notice arrives with no turn relay. It must reach the
    /// user ANYWAY — persisted (survives reload) and forwarded (live).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn between_turns_compaction_tip_is_persisted_and_forwarded() {
        let rig = rig().await;
        let mut ws = rig.bus.subscribe();
        rig.tx
            .send(AgentStreamEvent::Tips(TipsEventData {
                content: "Context compacted. The usage indicator refreshes on the next turn.".into(),
                tip_type: TipType::Info,
                code: Some(CODE_COMPACTION_COMPLETED.into()),
                params: None,
                supersedes_key: None,
            }))
            .unwrap();

        let row = eventually(async || rows_of_type(&rig, "tips").await.into_iter().next())
            .await
            .expect("the compaction tip must be persisted");
        assert!(
            row.content.contains(CODE_COMPACTION_COMPLETED),
            "stored tip keeps its code: {}",
            row.content
        );

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        let mut forwarded: Option<aionui_api_types::WebSocketMessage<serde_json::Value>> = None;
        while std::time::Instant::now() < deadline && forwarded.is_none() {
            while let Ok(msg) = ws.try_recv() {
                if msg.name == "message.stream" && msg.data["type"] == "tips" {
                    forwarded = Some(msg);
                    break;
                }
            }
            if forwarded.is_none() {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
        let msg = forwarded.expect("the compaction tip must be forwarded to the frontend");
        assert_eq!(msg.data["data"]["code"], CODE_COMPACTION_COMPLETED);
    }

    /// The guard must stay narrow: an ordinary stray tip between turns is still
    /// dropped — it is how a duplicate-terminal ACP_EMPTY_TURN bubble once
    /// fabricated a whole orphan turn.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stray_out_of_turn_tip_is_still_ignored() {
        let rig = rig().await;
        let mut ws = rig.bus.subscribe();
        rig.tx
            .send(AgentStreamEvent::Tips(TipsEventData {
                content: String::new(),
                tip_type: TipType::Info,
                code: Some("ACP_EMPTY_TURN".into()),
                params: None,
                supersedes_key: None,
            }))
            .unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        assert!(
            rows_of_type(&rig, "tips").await.is_empty(),
            "a stray tip must not be persisted"
        );
        assert!(ws.try_recv().is_err(), "a stray tip must not be broadcast out-of-turn");
    }

    /// REQ-035 Part 2 stage B: an out-of-turn workflow refresh persists the
    /// structured `progress` inside the card row (merge-patch) and inside the
    /// tool_group array (full replacement), keeps the legacy description, and
    /// broadcasts both with their progress intact.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn workflow_progress_is_persisted_and_forwarded_for_card_and_tool_group() {
        use aionui_ai_agent::protocol::events::tool_call::{
            ToolGroupEntryProgress, ToolProgress, WorkflowAgentProgress, WorkflowPhaseProgress, WorkflowToolSummary,
        };
        let rig = rig().await;
        let mut ws = rig.bus.subscribe();
        let progress = ToolProgress::Workflow {
            phase: Some(WorkflowPhaseProgress {
                index: Some(1),
                title: Some("Run".into()),
                done: 0,
                known: 1,
            }),
            agent_label: Some("run:A".into()),
            agents_count: 1,
            tokens: Some(2_000),
            elapsed_ms: 9_000,
            phases: vec![WorkflowPhaseProgress {
                index: Some(1),
                title: Some("Run".into()),
                done: 0,
                known: 1,
            }],
            agents: vec![WorkflowAgentProgress {
                label: Some("run:A".into()),
                model: Some("opus-4-8".into()),
                done: false,
                tokens: Some(2_000),
                tool_calls: Some(3),
                last_tool: Some(WorkflowToolSummary {
                    name: "Read".into(),
                    summary: Some("/a/b/x.ts".into()),
                }),
                duration_ms: Some(1_234),
                phase_index: Some(1),
                phase_title: Some("Run".into()),
            }],
        };
        let entry_progress = ToolGroupEntryProgress {
            label: Some("run:A".into()),
            model: Some("opus-4-8".into()),
            done: false,
            tokens: Some(2_000),
            tool_calls: Some(3),
            last_tool: Some(WorkflowToolSummary {
                name: "Read".into(),
                summary: Some("/a/b/x.ts".into()),
            }),
            duration_ms: Some(1_234),
            phase_index: Some(1),
            phase_title: Some("Run".into()),
        };
        rig.tx
            .send(AgentStreamEvent::WorkflowProgress(WorkflowProgressData {
                card: ToolCallEventData {
                    image: None,
                    call_id: "toolu_wf".into(),
                    name: "Workflow".into(),
                    args: serde_json::json!({"script": "phase('Run')"}),
                    status: ToolCallStatus::Running,
                    input: None,
                    output: Some("Phase 1  Run   [0/1]\n  ⋯ run:A".into()),
                    description: Some("Run [0/1] · run:A · 1 agents · 2.0k tok · 00:09".into()),
                    parent_call_id: None,
                    label: None,
                    progress: Some(progress.clone()),
                    file_changes: None,
                },
                agents: vec![ToolGroupEntry {
                    call_id: "toolu_wf:1".into(),
                    name: "run:A".into(),
                    status: ToolGroupStatus::Executing,
                    description: Some("[P1 Run] · opus-4-8 · 2.0k tok · 3 tools · Read: /a/b/x.ts · 1.2s".into()),
                    progress: Some(entry_progress.clone()),
                    file_changes: None,
                }],
                settle_only: false,
            }))
            .unwrap();

        let row = eventually(async || {
            rows_of_type(&rig, "tool_call")
                .await
                .into_iter()
                .find(|m| m.id == "toolu_wf")
        })
        .await
        .expect("the workflow card must be persisted");
        assert_eq!(row.status.as_deref(), Some("work"));
        let content: serde_json::Value = serde_json::from_str(&row.content).unwrap();
        assert_eq!(
            content["progress"],
            serde_json::to_value(&progress).unwrap(),
            "structured progress persisted with the card"
        );
        assert_eq!(content["name"], "Workflow", "legacy name kept");
        assert_eq!(
            content["description"], "Run [0/1] · run:A · 1 agents · 2.0k tok · 00:09",
            "legacy description kept byte-for-byte"
        );
        assert!(!row.content.contains(":null"), "stored card null-free: {}", row.content);

        let group = eventually(async || {
            let rows = rows_of_type(&rig, "tool_group").await;
            (!rows.is_empty()).then_some(rows)
        })
        .await
        .expect("the tool_group must be persisted");
        assert_eq!(group.len(), 1, "one group row keyed by the first entry's call_id");
        assert_eq!(group[0].id, "toolu_wf:1");
        assert_eq!(group[0].status.as_deref(), Some("work"));
        let entries_json: serde_json::Value = serde_json::from_str(&group[0].content).unwrap();
        let first = &entries_json.as_array().unwrap()[0];
        assert_eq!(first["name"], "run:A", "legacy entry name kept");
        assert!(first["description"].as_str().unwrap().starts_with("[P1 Run]"));
        assert_eq!(
            first["progress"],
            serde_json::to_value(&entry_progress).unwrap(),
            "structured progress persisted in the tool_group array"
        );
        assert!(
            !group[0].content.contains(":null"),
            "stored group null-free: {}",
            group[0].content
        );

        // Live view received both frames with the progress field attached.
        let (saw_card, saw_group) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let mut saw_card = false;
            let mut saw_group = false;
            while !(saw_card && saw_group) {
                match ws.recv().await {
                    Ok(evt) if evt.name == "message.stream" => match evt.data["type"].as_str() {
                        Some("tool_call") if evt.data["data"]["call_id"] == "toolu_wf" => {
                            assert_eq!(evt.data["data"]["progress"]["kind"], "workflow");
                            assert_eq!(evt.data["data"]["progress"]["agents_count"], 1);
                            assert_eq!(
                                evt.data["data"]["description"],
                                "Run [0/1] · run:A · 1 agents · 2.0k tok · 00:09"
                            );
                            saw_card = true;
                        }
                        Some("tool_group") => {
                            assert_eq!(evt.data["data"][0]["progress"]["phase_index"], 1);
                            assert_eq!(evt.data["data"][0]["progress"]["phase_title"], "Run");
                            saw_group = true;
                        }
                        _ => {}
                    },
                    Ok(_) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => break,
                }
            }
            (saw_card, saw_group)
        })
        .await
        .expect("card and tool_group frames must reach the live view");
        assert!(saw_card && saw_group);
    }

    // ── P5-1080 REQ-044 ③: out-of-turn card refresh → old turn activity ──

    fn seed_activity_row(
        turn_id: &str,
        started_at_ms: i64,
        revision: i64,
        block_id: &str,
        block_status: &str,
    ) -> aionui_db::TurnActivityRow {
        let counts = match block_status {
            "done" => serde_json::json!({"running":0,"done":1,"failed":0,"denied":0,"blocked":0,"stopped":0}),
            "failed" => serde_json::json!({"running":0,"done":0,"failed":1,"denied":0,"blocked":0,"stopped":0}),
            "stopped" => serde_json::json!({"running":0,"done":0,"failed":0,"denied":0,"blocked":0,"stopped":1}),
            _ => serde_json::json!({"running":1,"done":0,"failed":0,"denied":0,"blocked":0,"stopped":0}),
        };
        let header = serde_json::json!({
            "title_kind": "WorkedFor",
            "title_source": "Status",
            "elapsed_ms": 10,
            "step_count": 1,
            "counts": counts,
            "title_rev": 1
        });
        let blocks = serde_json::json!([{
            "id": block_id,
            "seq": 1,
            "kind": "tool_call",
            "status": block_status,
            "started_at_ms": started_at_ms,
            "children": []
        }]);
        aionui_db::TurnActivityRow {
            conversation_id: "conv-1".into(),
            turn_id: turn_id.into(),
            assistant_msg_id: Some(format!("msg-{turn_id}")),
            schema_version: 1,
            status: "done".into(),
            started_at_ms,
            ended_at_ms: Some(started_at_ms + 10),
            revision,
            header_json: header.to_string(),
            blocks_json: blocks.to_string(),
            truncated: false,
            created_at_ms: started_at_ms,
            updated_at_ms: started_at_ms,
        }
    }

    /// REQ-044 ③: a between-turns card settle that matches a block in an old
    /// turn's persisted TurnActivity snapshot must update that block (status,
    /// ended_at), recompute the header counts, bump the revision, persist it
    /// and push the full snapshot as `message.turnActivity`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn card_refresh_updates_old_turn_activity_snapshot_and_broadcasts() {
        let rig = rig_with_activity().await;
        let repo = rig.activity_repo.as_ref().unwrap().clone();
        repo.upsert(
            &rig.user_id,
            &seed_activity_row("turn-old", 1_000, 1, "toolu_bg", "running"),
        )
        .await
        .unwrap();
        let mut ws = rig.bus.subscribe();

        rig.tx
            .send(settled_card_with("toolu_bg", ToolCallStatus::Completed))
            .unwrap();

        let row = eventually(async || {
            let row = repo.get(&rig.user_id, "conv-1", "turn-old").await.unwrap()?;
            (row.revision == 2).then_some(row)
        })
        .await
        .expect("old turn activity row must be updated to revision 2");
        let snapshot = crate::turn_activity_persistence::activity_from_row(&row).expect("stored snapshot parses");
        assert_eq!(snapshot.revision, 2, "revision = stored + 1");
        assert_eq!(snapshot.blocks.len(), 1);
        assert_eq!(snapshot.blocks[0].id, "toolu_bg");
        assert_eq!(snapshot.blocks[0].status, TurnActivityBlockStatus::Done);
        assert!(snapshot.blocks[0].ended_at_ms.is_some(), "terminal block gets ended_at");
        assert_eq!(snapshot.header.counts.running, 0);
        assert_eq!(snapshot.header.counts.done, 1);
        assert_eq!(snapshot.header.step_count, 1);

        let payload = eventually(async || {
            while let Ok(evt) = ws.try_recv() {
                if evt.name == TURN_ACTIVITY_WS_EVENT {
                    return Some(evt);
                }
            }
            None
        })
        .await
        .expect("turnActivity snapshot must be broadcast");
        assert_eq!(payload.data["conversation_id"], "conv-1");
        assert_eq!(payload.data["turn_id"], "turn-old");
        assert_eq!(payload.data["msg_id"], "msg-turn-old");
        assert_eq!(payload.data["user_id"], rig.user_id);
        assert_eq!(payload.data["origin"], "rest", "origin default for old rows");
        assert_eq!(payload.data["hidden"], false);
        assert_eq!(payload.data["kind"], "snapshot");
        assert!(
            payload.data.get("backend_turn_id").is_none(),
            "backend turn anchor is not persisted; omitted"
        );
        assert_eq!(payload.data["activity"]["turn_id"], "turn-old");
        assert_eq!(payload.data["activity"]["revision"], 2);
        assert_eq!(payload.data["activity"]["blocks"][0]["status"], "done");
        assert_eq!(payload.data["activity"]["header"]["counts"]["done"], 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn card_refresh_marks_old_turn_block_failed_and_cancelled() {
        let rig = rig_with_activity().await;
        let repo = rig.activity_repo.as_ref().unwrap().clone();
        repo.upsert(
            &rig.user_id,
            &seed_activity_row("turn-fail", 1_000, 1, "toolu_fail", "running"),
        )
        .await
        .unwrap();
        repo.upsert(
            &rig.user_id,
            &seed_activity_row("turn-cancel", 2_000, 1, "toolu_cancel", "running"),
        )
        .await
        .unwrap();

        rig.tx
            .send(settled_card_with("toolu_fail", ToolCallStatus::Error))
            .unwrap();
        rig.tx
            .send(settled_card_with("toolu_cancel", ToolCallStatus::Canceled))
            .unwrap();

        let fail_row = eventually(async || {
            let row = repo.get(&rig.user_id, "conv-1", "turn-fail").await.unwrap()?;
            (row.revision == 2).then_some(row)
        })
        .await
        .expect("failed settle must update the old turn");
        let fail_snapshot = crate::turn_activity_persistence::activity_from_row(&fail_row).unwrap();
        assert_eq!(fail_snapshot.blocks[0].status, TurnActivityBlockStatus::Failed);
        assert!(fail_snapshot.blocks[0].ended_at_ms.is_some());
        assert_eq!(fail_snapshot.header.counts.running, 0);
        assert_eq!(fail_snapshot.header.counts.failed, 1);

        let cancel_row = eventually(async || {
            let row = repo.get(&rig.user_id, "conv-1", "turn-cancel").await.unwrap()?;
            (row.revision == 2).then_some(row)
        })
        .await
        .expect("cancelled settle must update the old turn");
        let cancel_snapshot = crate::turn_activity_persistence::activity_from_row(&cancel_row).unwrap();
        assert_eq!(cancel_snapshot.blocks[0].status, TurnActivityBlockStatus::Stopped);
        assert!(cancel_snapshot.blocks[0].ended_at_ms.is_some());
        assert_eq!(cancel_snapshot.header.counts.running, 0);
        assert_eq!(cancel_snapshot.header.counts.stopped, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn card_refresh_matches_bg_task_block_ref_from_card_progress() {
        let rig = rig_with_activity().await;
        let repo = rig.activity_repo.as_ref().unwrap().clone();
        repo.upsert(
            &rig.user_id,
            &seed_activity_row("turn-bg", 1_000, 1, "bg:task-9", "running"),
        )
        .await
        .unwrap();
        rig.tx
            .send(AgentStreamEvent::WorkflowProgress(WorkflowProgressData {
                card: ToolCallEventData {
                    image: None,
                    call_id: "toolu_launch".into(),
                    name: "ExecCommand".into(),
                    args: serde_json::Value::Null,
                    status: ToolCallStatus::Error,
                    input: None,
                    output: None,
                    description: Some("sleep 30 · bg task task-9 · 00:02".into()),
                    parent_call_id: None,
                    label: None,
                    progress: Some(ToolProgress::BackgroundTask {
                        task_kind: BackgroundTaskKind::BgTask,
                        task_id: "task-9".into(),
                        description: Some("sleep 30".into()),
                        elapsed_ms: 900,
                        subagent: None,
                        note: None,
                    }),
                    file_changes: None,
                },
                agents: vec![],
                settle_only: false,
            }))
            .unwrap();

        let row = eventually(async || {
            let row = repo.get(&rig.user_id, "conv-1", "turn-bg").await.unwrap()?;
            (row.revision == 2).then_some(row)
        })
        .await
        .expect("the `bg:{task_id}` block ref must match the old turn snapshot");
        let snapshot = crate::turn_activity_persistence::activity_from_row(&row).unwrap();
        assert_eq!(snapshot.blocks[0].id, "bg:task-9");
        assert_eq!(snapshot.blocks[0].status, TurnActivityBlockStatus::Failed);
        assert_eq!(snapshot.header.counts.failed, 1);
    }

    /// No matching old turn (or no matching block) must never insert a new
    /// TurnActivity row and must not broadcast a snapshot.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn card_refresh_without_matching_block_does_not_create_turn_activity() {
        let rig = rig_with_activity().await;
        let repo = rig.activity_repo.as_ref().unwrap().clone();
        repo.upsert(
            &rig.user_id,
            &seed_activity_row("turn-other", 1_000, 1, "call-other", "running"),
        )
        .await
        .unwrap();
        let mut ws = rig.bus.subscribe();
        rig.tx
            .send(settled_card_with("toolu_orphan", ToolCallStatus::Completed))
            .unwrap();

        // Wait until the card refresh itself was processed (its tool_call row
        // is persisted before the writeback runs).
        eventually(async || {
            rows_of_type(&rig, "tool_call")
                .await
                .into_iter()
                .find(|m| m.id == "toolu_orphan")
        })
        .await
        .expect("card refresh must still persist the tool_call row");
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        let page = repo
            .list_page(
                &rig.user_id,
                "conv-1",
                &aionui_db::TurnActivityPageParams {
                    limit: 50,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(page.items.len(), 1, "no new turn activity row may be inserted");
        assert_eq!(page.items[0].turn_id, "turn-other");
        assert_eq!(page.items[0].revision, 1, "unrelated turn untouched");
        assert!(page.items[0].blocks_json.contains("call-other"));
        while let Ok(evt) = ws.try_recv() {
            assert_ne!(
                evt.name, TURN_ACTIVITY_WS_EVENT,
                "no turnActivity snapshot for an unmatched card refresh"
            );
        }
    }

    /// The writeback touches ONLY the matched old turn's stored snapshot: a
    /// different turn row stays byte-identical, no row is inserted, and no
    /// orphan turn / relay is started for the card frame.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn card_refresh_writeback_leaves_other_turns_untouched() {
        let rig = rig_with_activity().await;
        let repo = rig.activity_repo.as_ref().unwrap().clone();
        repo.upsert(
            &rig.user_id,
            &seed_activity_row("turn-old", 1_000, 1, "toolu_bg", "running"),
        )
        .await
        .unwrap();
        let live_seed = seed_activity_row("turn-live", 5_000, 1, "live-call", "running");
        repo.upsert(&rig.user_id, &live_seed).await.unwrap();
        let mut ws = rig.bus.subscribe();

        rig.tx
            .send(settled_card_with("toolu_bg", ToolCallStatus::Completed))
            .unwrap();
        eventually(async || {
            let row = repo.get(&rig.user_id, "conv-1", "turn-old").await.unwrap()?;
            (row.revision == 2).then_some(())
        })
        .await
        .expect("old turn must update");

        let live_row = repo
            .get(&rig.user_id, "conv-1", "turn-live")
            .await
            .unwrap()
            .expect("live turn row still present");
        assert_eq!(live_row, live_seed, "the other/live turn row must stay untouched");
        let page = repo
            .list_page(
                &rig.user_id,
                "conv-1",
                &aionui_db::TurnActivityPageParams {
                    limit: 50,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(page.items.len(), 2, "no extra turn activity row");
        assert!(
            rows_of_type(&rig, "text").await.is_empty(),
            "no orphan turn content may be fabricated"
        );
        let mut broadcast_turns = Vec::new();
        while let Ok(evt) = ws.try_recv() {
            if evt.name == TURN_ACTIVITY_WS_EVENT {
                broadcast_turns.push(evt.data["turn_id"].as_str().unwrap_or("").to_owned());
            }
            assert_ne!(evt.name, "turn.completed", "a card refresh is not a turn");
        }
        assert_eq!(broadcast_turns, vec!["turn-old".to_string()]);
    }

    /// While a live turn owns the stream (claim held, not draining) the
    /// watcher must leave the WorkflowProgress frame to the per-turn relay and
    /// never double-write the old persisted snapshot; once the claim is gone
    /// the same refresh writes back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn card_refresh_while_live_turn_active_is_not_written_back() {
        let rig = rig_with_activity().await;
        let repo = rig.activity_repo.as_ref().unwrap().clone();
        repo.upsert(
            &rig.user_id,
            &seed_activity_row("turn-old", 1_000, 1, "toolu_bg", "running"),
        )
        .await
        .unwrap();
        let claim = rig.runtime_state.try_claim_turn("conv-1", "turn-live").expect("claim");
        let mut ws = rig.bus.subscribe();

        rig.tx
            .send(settled_card_with("toolu_bg", ToolCallStatus::Completed))
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        let untouched = repo.get(&rig.user_id, "conv-1", "turn-old").await.unwrap().unwrap();
        assert_eq!(untouched.revision, 1, "live relay owns the frame; no watcher writeback");
        assert!(untouched.blocks_json.contains("\"status\":\"running\""));
        while let Ok(evt) = ws.try_recv() {
            assert_ne!(
                evt.name, TURN_ACTIVITY_WS_EVENT,
                "no turnActivity writeback while the live turn owns the stream"
            );
        }

        drop(claim);
        rig.tx
            .send(settled_card_with("toolu_bg", ToolCallStatus::Completed))
            .unwrap();
        let updated = eventually(async || {
            let row = repo.get(&rig.user_id, "conv-1", "turn-old").await.unwrap()?;
            (row.revision == 2).then_some(row)
        })
        .await
        .expect("after the live turn ends the refresh writes back");
        let snapshot = crate::turn_activity_persistence::activity_from_row(&updated).unwrap();
        assert_eq!(snapshot.blocks[0].status, TurnActivityBlockStatus::Done);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn settle_only_card_refresh_updates_old_turn_activity() {
        let rig = rig_with_activity().await;
        let repo = rig.activity_repo.as_ref().unwrap().clone();
        // Seed the stored tool_call row the settle-only frame requires.
        rig.tx
            .send(settled_card_with("toolu_seed", ToolCallStatus::Running))
            .unwrap();
        eventually(async || {
            rows_of_type(&rig, "tool_call")
                .await
                .into_iter()
                .find(|m| m.id == "toolu_seed")
        })
        .await
        .expect("seed card row");
        repo.upsert(
            &rig.user_id,
            &seed_activity_row("turn-old", 1_000, 1, "toolu_seed", "running"),
        )
        .await
        .unwrap();

        rig.tx
            .send(AgentStreamEvent::WorkflowProgress(WorkflowProgressData {
                card: ToolCallEventData {
                    image: None,
                    call_id: "toolu_seed".into(),
                    name: String::new(),
                    args: serde_json::Value::Null,
                    status: ToolCallStatus::Canceled,
                    input: None,
                    output: None,
                    description: None,
                    parent_call_id: None,
                    label: None,
                    progress: None,
                    file_changes: None,
                },
                agents: vec![],
                settle_only: true,
            }))
            .unwrap();

        let row = eventually(async || {
            let row = repo.get(&rig.user_id, "conv-1", "turn-old").await.unwrap()?;
            (row.revision == 2).then_some(row)
        })
        .await
        .expect("settle-only card refresh must also write back the old turn");
        let snapshot = crate::turn_activity_persistence::activity_from_row(&row).unwrap();
        assert_eq!(snapshot.blocks[0].status, TurnActivityBlockStatus::Stopped);
        assert_eq!(snapshot.header.counts.stopped, 1);
    }
}
