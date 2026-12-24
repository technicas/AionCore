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
        let mut updated = self.swap_roles(&[(slot_id.to_owned(), role)]).await?;
        updated
            .pop()
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))
    }

    /// Atomically change several slots' roles under one scheduler lock.
    ///
    /// Every slot is validated before any mutation, so a missing slot yields
    /// `AgentNotFound` with zero changes; on success each slot is re-armed for
    /// its role prompt and its task-board summary snapshots are cleared (same
    /// as `set_role`). Returns the updated agents in the order requested.
    pub async fn swap_roles(&self, changes: &[(String, TeammateRole)]) -> Result<Vec<TeamAgent>, TeamError> {
        #[cfg(test)]
        if self
            .swap_roles_fail_next
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(TeamError::AgentNotFound(
                changes.first().map(|(slot_id, _)| slot_id.clone()).unwrap_or_default(),
            ));
        }
        let mut slots = self.slots.lock().await;
        for (slot_id, _) in changes {
            if !slots.contains_key(slot_id) {
                return Err(TeamError::AgentNotFound(slot_id.clone()));
            }
        }
        let mut updated = Vec::with_capacity(changes.len());
        for (slot_id, role) in changes {
            let slot = slots
                .get_mut(slot_id)
                .ok_or_else(|| TeamError::AgentNotFound(slot_id.clone()))?;
            slot.agent.role = *role;
            slot.needs_role_prompt = true;
            slot.last_task_board_summary = None;
            slot.pending_task_board_summary = None;
            updated.push(slot.agent.clone());
        }
        Ok(updated)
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
        {
            // BUG-193: remember what we announced so the background reconcile
            // loop does not re-broadcast the same effective status. Guarded on
            // `slot.status == status` so a newer concurrent writer keeps its
            // own bookkeeping.
            let mut slots = self.slots.lock().await;
            if let Some(slot) = slots.get_mut(slot_id)
                && slot.status == status
            {
                slot.last_announced_status = effective;
            }
        }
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
    /// `Working` while the conversation is busy (P5-251; BUG-193 extends the
    /// probe to live background work, which outlives its launching turn).
    pub(crate) fn effective_status(&self, conversation_id: &str, stored: TeammateStatus) -> TeammateStatus {
        if stored == TeammateStatus::Idle && self.is_conversation_busy(conversation_id) {
            TeammateStatus::Working
        } else {
            stored
        }
    }

    /// BUG-193: reconcile every slot's *display* status against the live
    /// conversation probe and broadcast `team.agentStatusChanged` on real
    /// transitions only. The stored status stays authoritative and is never
    /// rewritten here (P5-251 contract); this is what turns a CLI-initiated
    /// turn (or live background work) after a batch's `turn_end` back into
    /// `working` on the wire, and back to `idle` when it finishes.
    pub async fn reconcile_turn_activity_statuses(&self) {
        let slot_ids: Vec<String> = {
            let slots = self.slots.lock().await;
            slots.keys().cloned().collect()
        };
        for slot_id in slot_ids {
            self.reconcile_slot_turn_activity_status(&slot_id).await;
        }
    }

    async fn reconcile_slot_turn_activity_status(&self, slot_id: &str) {
        let Some((conversation_id, stored, last_announced)) = ({
            let slots = self.slots.lock().await;
            slots.get(slot_id).map(|slot| {
                (
                    slot.agent.conversation_id.clone(),
                    slot.status,
                    slot.last_announced_status,
                )
            })
        }) else {
            return;
        };

        let busy = self.is_conversation_busy(&conversation_id);
        let (effective, reason) = if stored == TeammateStatus::Idle && busy {
            let reason = if self.is_turn_active(&conversation_id) {
                "orphan_start"
            } else {
                "background_busy"
            };
            (TeammateStatus::Working, reason)
        } else if stored == TeammateStatus::Idle && !busy && last_announced == TeammateStatus::Working {
            (TeammateStatus::Idle, "orphan_end")
        } else {
            (stored, "reconcile")
        };
        if effective == last_announced {
            return;
        }

        // Re-check under the lock so a concurrent `set_status_with_reason` /
        // another reconcile tick owns the transition instead of us.
        let committed = {
            let mut slots = self.slots.lock().await;
            match slots.get_mut(slot_id) {
                Some(slot) if slot.status == stored && slot.last_announced_status == last_announced => {
                    slot.last_announced_status = effective;
                    true
                }
                _ => false,
            }
        };
        if !committed {
            return;
        }
        self.events.broadcast_agent_status(slot_id, effective);
        info!(
            team_id = %self.team_id,
            slot_id,
            stored_status = %stored,
            effective_status = %effective,
            reason,
            "agent status changed"
        );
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
