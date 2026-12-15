use std::sync::Arc;

use tracing::{debug, info};

use super::{TeammateManager, is_settled};
use crate::error::TeamError;
use crate::types::{MailboxMessageType, TeamAgent, TeammateRole, TeammateStatus};

impl TeammateManager {
    pub async fn set_status(&self, slot_id: &str, status: TeammateStatus) -> Result<(), TeamError> {
        self.set_status_with_reason(slot_id, status, "unspecified").await
    }

    /// #4269: change one slot's role in the live scheduler and re-arm its role
    /// prompt so the next wake states the new duties. The caller persists the
    /// same change; this keeps the in-memory roster consistent with the DB.
    pub async fn set_role(&self, slot_id: &str, role: TeammateRole) -> Result<TeamAgent, TeamError> {
        let mut slots = self.slots.lock().await;
        let slot = slots
            .get_mut(slot_id)
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        slot.agent.role = role;
        slot.needs_role_prompt = true;
        slot.last_task_board_summary = None;
        slot.pending_task_board_summary = None;
        Ok(slot.agent.clone())
    }

    /// P5-251 (BUG-086): `reason` names the transition for the production log
    /// (`batch_start` / `steer` / `orphan_start` / `turn_end` / `reconcile`).
    ///
    /// The status STORED here stays authoritative. Only the broadcast is
    /// merged: while the conversation still has a running turn (a CLI-initiated
    /// turn or a user turn the scheduler never started), an `Idle` write is
    /// announced as `Working`, so the status dot cannot go idle mid-execution.
    pub async fn set_status_with_reason(
        &self,
        slot_id: &str,
        status: TeammateStatus,
        reason: &'static str,
    ) -> Result<(), TeamError> {
        let conversation_id = {
            let mut slots = self.slots.lock().await;
            let slot = slots
                .get_mut(slot_id)
                .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
            slot.status = status;
            slot.agent.status = Some(status);
            slot.agent.conversation_id.clone()
        };
        let effective = self.effective_status(&conversation_id, status);
        self.events.broadcast_agent_status(slot_id, effective);
        info!(
            team_id = %self.team_id,
            slot_id,
            stored_status = %status,
            effective_status = %effective,
            reason,
            "agent status changed"
        );
        Ok(())
    }

    /// The status a status outlet should REPORT for `stored`: `Idle` becomes
    /// `Working` while the conversation's turn is still running (P5-251).
    pub(crate) fn effective_status(&self, conversation_id: &str, stored: TeammateStatus) -> TeammateStatus {
        if stored == TeammateStatus::Idle && self.is_turn_active(conversation_id) {
            TeammateStatus::Working
        } else {
            stored
        }
    }

    pub async fn get_status(&self, slot_id: &str) -> Result<TeammateStatus, TeamError> {
        let slots = self.slots.lock().await;
        let slot = slots
            .get(slot_id)
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        Ok(slot.status)
    }

    pub async fn try_wake(&self, slot_id: &str) -> Result<Option<super::WakePayload>, TeamError> {
        let current = self.get_status(slot_id).await?;
        if current != TeammateStatus::Idle {
            debug!(
                team_id = %self.team_id,
                slot_id,
                current_status = %current,
                "skip wake: agent not idle"
            );
            return Ok(None);
        }
        self.set_status_with_reason(slot_id, TeammateStatus::Working, "wake")
            .await?;
        let payload = self.build_wake_payload(slot_id).await?;
        Ok(Some(payload))
    }

    /// P5-251 (BUG-086): a batch was folded into a turn the scheduler is NOT
    /// running (`event_loop` `steer` branch), so no team terminal will settle
    /// this slot. Poll the active-turn probe and mark Idle once that turn ends
    /// (reason `reconcile`). Without a probe (unit tests) the settle is
    /// immediate, preserving the pre-fix behavior.
    pub fn spawn_idle_reconcile(self: &Arc<Self>, slot_id: String, conversation_id: String) {
        let manager = Arc::clone(self);
        tokio::spawn(async move {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30 * 60);
            loop {
                if !manager.is_turn_active(&conversation_id) {
                    if manager
                        .get_status(&slot_id)
                        .await
                        .is_ok_and(|status| status == TeammateStatus::Working)
                    {
                        let _ = manager
                            .set_status_with_reason(&slot_id, TeammateStatus::Idle, "reconcile")
                            .await;
                    }
                    return;
                }
                if std::time::Instant::now() >= deadline {
                    tracing::warn!(
                        team_id = %manager.team_id,
                        slot_id,
                        conversation_id,
                        "steer idle reconcile timed out; status left unchanged"
                    );
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            }
        });
    }

    pub async fn mark_idle(&self, slot_id: &str, summary: Option<&str>) -> Result<Option<String>, TeamError> {
        self.set_status_with_reason(slot_id, TeammateStatus::Idle, "turn_end")
            .await?;

        let is_lead = {
            let slots = self.slots.lock().await;
            let slot = slots
                .get(slot_id)
                .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
            slot.agent.role == TeammateRole::Lead
        };

        if is_lead {
            return Ok(None);
        }

        if let Some(lead_slot_id) = self.find_lead_slot_id().await
            && lead_slot_id != slot_id
        {
            // BUG-146: idle notifications are signal projections, so keep at
            // most one unread row per sender (the latest). Older rows remain
            // in history and are simply marked read.
            let stale_idle_ids = self
                .mailbox
                .peek_unread(&self.team_id, &lead_slot_id)
                .await?
                .into_iter()
                .filter(|message| {
                    message.from_agent_id == slot_id && message.msg_type == MailboxMessageType::IdleNotification
                })
                .map(|message| message.id)
                .collect::<Vec<_>>();
            if !stale_idle_ids.is_empty() {
                self.mailbox.mark_read_batch(&self.team_id, &stale_idle_ids).await?;
            }
            self.mailbox
                .write(
                    &self.team_id,
                    &lead_slot_id,
                    slot_id,
                    MailboxMessageType::IdleNotification,
                    summary.unwrap_or("idle"),
                    summary,
                )
                .await?;
        }

        self.maybe_wake_leader_when_all_idle().await
    }

    pub async fn take_needs_role_prompt(&self, slot_id: &str) -> bool {
        let mut slots = self.slots.lock().await;
        if let Some(slot) = slots.get_mut(slot_id) {
            let needed = slot.needs_role_prompt;
            slot.needs_role_prompt = false;
            needed
        } else {
            false
        }
    }

    /// Ensure the next real wake re-injects Team Governance and the member's
    /// role prompt after its backend context was reset to a Fresh session.
    pub async fn require_role_prompt(&self, slot_id: &str) -> Result<(), TeamError> {
        let mut slots = self.slots.lock().await;
        let slot = slots
            .get_mut(slot_id)
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        slot.needs_role_prompt = true;
        // BUG-146: the backend context is fresh, so the next wake must resend
        // the full task-board summary as well.
        slot.last_task_board_summary = None;
        slot.pending_task_board_summary = None;
        Ok(())
    }

    /// BUG-146: the last task-board summary committed to this slot's backend
    /// context (`None` = cold start / reset, next wake must send it in full).
    pub(crate) async fn task_board_summary_cache(&self, slot_id: &str) -> Option<String> {
        let slots = self.slots.lock().await;
        slots.get(slot_id).and_then(|slot| slot.last_task_board_summary.clone())
    }

    /// BUG-146: record the summary claimed by the in-flight batch. Pass `None`
    /// when the board was omitted so the previous committed value is kept.
    pub(crate) async fn set_pending_task_board_summary(&self, slot_id: &str, summary: Option<String>) {
        let mut slots = self.slots.lock().await;
        if let Some(slot) = slots.get_mut(slot_id) {
            slot.pending_task_board_summary = summary;
        }
    }

    /// BUG-146: promote the pending summary once the turn actually started.
    pub(crate) async fn commit_pending_task_board_summary(&self, slot_id: &str) {
        let mut slots = self.slots.lock().await;
        if let Some(slot) = slots.get_mut(slot_id)
            && let Some(summary) = slot.pending_task_board_summary.take()
        {
            slot.last_task_board_summary = Some(summary);
        }
    }

    pub(crate) async fn maybe_wake_leader_when_all_idle(&self) -> Result<Option<String>, TeamError> {
        let slots = self.slots.lock().await;

        let mut lead_slot_id = None;
        let mut all_teammates_settled = true;
        let mut has_teammates = false;

        for slot in slots.values() {
            if slot.agent.role == TeammateRole::Lead {
                lead_slot_id = Some(slot.agent.slot_id.clone());
                continue;
            }
            has_teammates = true;
            if !is_settled(slot.status) {
                all_teammates_settled = false;
                break;
            }
        }

        let Some(lead_id) = lead_slot_id else {
            return Ok(None);
        };

        if !has_teammates {
            return Ok(None);
        }

        if !all_teammates_settled {
            return Ok(None);
        }

        let lead_is_idle = slots
            .get(&lead_id)
            .map(|s| s.status == TeammateStatus::Idle)
            .unwrap_or(false);

        if !lead_is_idle {
            return Ok(None);
        }

        drop(slots);

        debug!(
            team_id = %self.team_id,
            lead_slot_id = %lead_id,
            "all teammates settled — signaling to wake leader"
        );

        Ok(Some(lead_id))
    }
}

// ---------------------------------------------------------------------------
// REQ-033: context-reset advisory turn counters
// ---------------------------------------------------------------------------

impl TeammateManager {
    /// Count one successful terminal turn for `slot_id` and return a trigger
    /// when the next advisory threshold (first `config.turns`, then every
    /// `config.step`) is crossed. `turns == 0` disables counting entirely.
    pub(crate) async fn record_successful_turn(
        &self,
        slot_id: &str,
    ) -> Result<Option<super::ContextAdvisoryTrigger>, TeamError> {
        let config = self.context_advisory_config();
        if !config.enabled() {
            return Ok(None);
        }
        let mut slots = self.slots.lock().await;
        let slot = slots
            .get_mut(slot_id)
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        slot.completed_turns = slot.completed_turns.saturating_add(1);
        let next_threshold = if slot.last_context_advisory_turn == 0 {
            config.turns
        } else {
            slot.last_context_advisory_turn.saturating_add(config.step)
        };
        if slot.completed_turns >= next_threshold {
            slot.last_context_advisory_turn = next_threshold;
            Ok(Some(super::ContextAdvisoryTrigger {
                turns: slot.completed_turns,
                threshold: next_threshold,
            }))
        } else {
            Ok(None)
        }
    }

    /// Reset both the successful-turn counter and the last-advised threshold
    /// (called after a Completed context reset). Returns the previous count.
    pub(crate) async fn reset_context_advisory_counter(&self, slot_id: &str) -> Result<u32, TeamError> {
        let mut slots = self.slots.lock().await;
        let slot = slots
            .get_mut(slot_id)
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        let previous = slot.completed_turns;
        slot.completed_turns = 0;
        slot.last_context_advisory_turn = 0;
        Ok(previous)
    }

    #[cfg(test)]
    pub(crate) async fn context_advisory_state(&self, slot_id: &str) -> Option<(u32, u32)> {
        let slots = self.slots.lock().await;
        slots
            .get(slot_id)
            .map(|slot| (slot.completed_turns, slot.last_context_advisory_turn))
    }
}
