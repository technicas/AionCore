//! REQ-049 bridge: project aionrs sub-agent lifecycle events onto the
//! existing background-task card pipeline.
//!
//! aionrs background sub-agents (`Spawn run_in_background`, `ListAgents`,
//! `WaitAgent`, `SendMessage`, …) emit `OutputSink::emit_subagent_update`
//! lifecycle snapshots. This bridge turns them into
//! [`WorkflowCard::new_subagent`] progress frames (`ToolProgress::BackgroundTask`
//! with `task_kind = subagent`), so the relay, persistence and turn-activity
//! projections stay on the one existing background-task path.

use std::collections::HashMap;
use std::sync::Mutex;

use aion_agent::output::SubagentUpdateEvent;
use aion_protocol::events::SubagentStatus;
use aionui_api_types::{TurnActivitySubagent, TurnActivitySubagentStatus};

use crate::protocol::events::WorkflowProgressData;
use crate::workflow_progress::{CardStatus, WorkflowCard};

/// REQ-049 2a/2b: project one aionrs sub-agent lifecycle update onto the wire
/// metadata embedded in the card's `ToolProgress::BackgroundTask`.
///
/// `result_excerpt`, `error_excerpt` and `steps_total` come straight from the
/// upstream event (the excerpts are plain-text summaries, never prompt input);
/// `.normalized()` bounds them to 1000 chars and drops empty excerpts.
fn subagent_meta(event: &SubagentUpdateEvent) -> TurnActivitySubagent {
    let status = match event.status {
        SubagentStatus::Running => TurnActivitySubagentStatus::Running,
        SubagentStatus::Completed => TurnActivitySubagentStatus::Completed,
        SubagentStatus::Failed => TurnActivitySubagentStatus::Failed,
        SubagentStatus::Interrupted => TurnActivitySubagentStatus::Interrupted,
        SubagentStatus::Closed => TurnActivitySubagentStatus::Closed,
    };
    TurnActivitySubagent {
        status,
        turns: event.turns.map(|turns| turns as u64),
        tokens_in: event.tokens_in,
        tokens_out: event.tokens_out,
        elapsed_ms: event.elapsed_ms,
        result_excerpt: event.result_excerpt.clone(),
        error_excerpt: event.error_excerpt.clone(),
        steps_total: event.steps_total,
        parent_call_id: event.parent_call_id.clone(),
        agent_type: event.agent_type.clone(),
    }
    .normalized()
}

#[derive(Debug)]
struct ActiveSubagent {
    card: WorkflowCard,
    last_activity_ms: i64,
    ttl_warned: bool,
}

#[derive(Debug, Default)]
struct BridgeState {
    cards: HashMap<String, ActiveSubagent>,
}

/// Tracks live aionrs sub-agent cards keyed by `subagent_id`.
pub(crate) struct SubagentBridge {
    state: Mutex<BridgeState>,
}

impl SubagentBridge {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(BridgeState::default()),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, BridgeState> {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Number of sub-agents still represented by a running card.
    pub(crate) fn live_count(&self) -> usize {
        self.state().cards.len()
    }

    /// Same idle-protection TTL defense as the background shell bridge: a
    /// sub-agent card with no lifecycle update for longer than `ttl_ms` stops
    /// blocking idle reclaim (warned once) while still remaining settleable.
    pub(crate) fn live_count_within_ttl(&self, now_ms: i64, ttl_ms: i64) -> usize {
        if ttl_ms <= 0 {
            return self.live_count();
        }
        let mut state = self.state();
        let mut live = 0usize;
        for (subagent_id, active) in state.cards.iter_mut() {
            let age_ms = now_ms.saturating_sub(active.last_activity_ms);
            if age_ms > ttl_ms {
                if !active.ttl_warned {
                    active.ttl_warned = true;
                    tracing::warn!(
                        target: "aionui_ai_agent::subagent",
                        subagent_id = %subagent_id,
                        age_ms,
                        ttl_ms,
                        "subagent card exceeded idle-protection TTL; idle reclaim no longer blocked by it"
                    );
                }
            } else {
                live += 1;
            }
        }
        live
    }

    /// Observe one sub-agent lifecycle update and return any card frames to
    /// emit.
    pub(crate) fn on_update(&self, event: &SubagentUpdateEvent, now_ms: i64) -> Vec<WorkflowProgressData> {
        if event.status == SubagentStatus::Running {
            return self.emit_running(event, now_ms);
        }
        self.emit_terminal(event, now_ms)
    }

    fn emit_running(&self, event: &SubagentUpdateEvent, now_ms: i64) -> Vec<WorkflowProgressData> {
        let meta = subagent_meta(event);
        let mut state = self.state();
        if let Some(active) = state.cards.get_mut(&event.subagent_id) {
            active.last_activity_ms = now_ms;
            active.card.set_subagent_meta(Some(meta));
            return active
                .card
                .take_emission(now_ms, true)
                .map(|(card, agents)| {
                    vec![WorkflowProgressData {
                        card,
                        agents,
                        settle_only: false,
                    }]
                })
                .unwrap_or_default();
        }
        let mut card = new_subagent_card(event, now_ms);
        card.set_subagent_meta(Some(meta));
        let Some((frame_card, agents)) = card.take_emission(now_ms, true) else {
            return Vec::new();
        };
        state.cards.insert(
            event.subagent_id.clone(),
            ActiveSubagent {
                card,
                last_activity_ms: now_ms,
                ttl_warned: false,
            },
        );
        tracing::info!(
            target: "aionui_ai_agent::subagent",
            subagent_id = %event.subagent_id,
            name = %event.name,
            "aionrs subagent card opened"
        );
        vec![WorkflowProgressData {
            card: frame_card,
            agents,
            settle_only: false,
        }]
    }

    fn emit_terminal(&self, event: &SubagentUpdateEvent, now_ms: i64) -> Vec<WorkflowProgressData> {
        let status = terminal_card_status(event.status);
        let meta = subagent_meta(event);
        let mut state = self.state();
        if let Some(mut active) = state.cards.remove(&event.subagent_id) {
            active.card.set_subagent_meta(Some(meta));
            active.card.settle(status);
            let frames = active
                .card
                .take_emission(now_ms, true)
                .map(|(card, agents)| {
                    vec![WorkflowProgressData {
                        card,
                        agents,
                        settle_only: false,
                    }]
                })
                .unwrap_or_default();
            tracing::info!(
                target: "aionui_ai_agent::subagent",
                subagent_id = %event.subagent_id,
                name = %event.name,
                ?status,
                "aionrs subagent card settled"
            );
            return frames;
        }

        // A terminal update for a sub-agent this bridge never saw open (e.g. a
        // resumed session after an idle rebuild): emit a settle-only frame so
        // an existing stored row closes, and never insert a fresh card.
        let mut card = new_subagent_card(event, now_ms);
        card.set_subagent_meta(Some(meta));
        card.settle(status);
        let Some((frame_card, agents)) = card.take_emission(now_ms, true) else {
            return Vec::new();
        };
        tracing::info!(
            target: "aionui_ai_agent::subagent",
            subagent_id = %event.subagent_id,
            name = %event.name,
            ?status,
            "aionrs subagent settle-only frame emitted"
        );
        vec![WorkflowProgressData {
            card: frame_card,
            agents,
            settle_only: true,
        }]
    }

    /// Settle every running sub-agent card (turn error/cancel or session
    /// teardown).
    pub(crate) fn settle_all(&self, status: CardStatus, now_ms: i64) -> Vec<WorkflowProgressData> {
        let mut state = self.state();
        let ids: Vec<String> = state.cards.keys().cloned().collect();
        let mut frames = Vec::new();
        for id in ids {
            let Some(mut active) = state.cards.remove(&id) else {
                continue;
            };
            active.card.settle(status);
            if let Some((card, agents)) = active.card.take_emission(now_ms, true) {
                frames.push(WorkflowProgressData {
                    card,
                    agents,
                    settle_only: false,
                });
            }
        }
        frames
    }
}

fn new_subagent_card(event: &SubagentUpdateEvent, now_ms: i64) -> WorkflowCard {
    let desc = event
        .description
        .clone()
        .filter(|description| !description.trim().is_empty())
        .or_else(|| {
            let name = event.name.trim();
            (!name.is_empty()).then(|| name.to_owned())
        });
    let args = serde_json::json!({
        "name": event.name,
        "description": event.description,
    });
    WorkflowCard::new_subagent(
        event.subagent_id.clone(),
        "Spawn".to_owned(),
        args,
        &event.subagent_id,
        desc,
        now_ms,
    )
}

fn terminal_card_status(status: SubagentStatus) -> CardStatus {
    match status {
        SubagentStatus::Completed => CardStatus::Completed,
        SubagentStatus::Failed => CardStatus::Errored,
        SubagentStatus::Interrupted | SubagentStatus::Closed => CardStatus::Cancelled,
        SubagentStatus::Running => CardStatus::Running,
    }
}

#[cfg(test)]
#[path = "subagent_bridge_test.rs"]
mod subagent_bridge_test;
