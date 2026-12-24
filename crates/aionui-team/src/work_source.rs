use crate::work_coordinator::WorkPriority;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WorkSource {
    UserMessage,
    /// A user message recognized as a native backend slash command (e.g.
    /// `/compact`). Aligned with `UserMessage` semantics (same `Foreground`
    /// lane → FIFO, no preemption) but flagged so the coordinator batches it as
    /// a single-message turn and the wake path sends the bare command (ELECTRON-3RN).
    UserCommand,
    UserIntervention,
    LeadIntervention,
    McpSendMessage,
    McpShutdownRequest,
    SpawnWelcome,
    TeamMembershipChanged,
    SpawnAttachFailure,
    /// A teammate exhausted its mailbox delivery retries and was paused. Wakes
    /// the lead so a stalled teammate cannot go unnoticed. Deliberately does not
    /// resume a paused slot: it is addressed to the lead, not the stalled slot.
    DeliveryFailureNotification,
    /// REQ-026: a message was re-woken once but its turn still did not start.
    /// Wakes the lead with the message correlation id so it does not have to
    /// poll the slot. Mirrors `DeliveryFailureNotification`: lead-addressed,
    /// background lane, never resumes a paused slot.
    DeliveryAcceptTimeout,
    /// BUG-048: a task-assigned notice's turn finished without executing the
    /// task (replied only, or the single retry was already spent). Wakes the
    /// lead with the message/task correlation ids for manual confirmation.
    TaskExecutionNotAccepted,
    /// BUG-071: a turn failed after producing output or side effects, or after
    /// exhausting its independent start-retry budget. The batch was abandoned
    /// without retrying to avoid duplicate side effects; wakes the lead with
    /// the message/task correlation ids for manual follow-up. Lead-addressed,
    /// background lane, never resumes a paused slot.
    DeliveryFailedAfterSideEffect,
    IdleNotification,
    InterruptedNotification,
    ShutdownRejected,
    RecoveryDrain,
    /// REQ-055: watchdog-scheduled auto-continue turn for the lead. Background
    /// lane, no mailbox row; the wake payload carries the task board.
    AutoContinue,
    /// REQ-057: the user approved or declined a long-running request. Wakes
    /// the lead with the `team_system` guidance message bound to its mailbox
    /// row. Lead-addressed, background lane, never resumes a paused slot.
    LongRunningDecision,
}

impl WorkSource {
    pub(crate) fn priority(self) -> WorkPriority {
        match self {
            Self::UserMessage | Self::UserCommand | Self::UserIntervention | Self::LeadIntervention => {
                WorkPriority::Foreground
            }
            Self::McpShutdownRequest | Self::ShutdownRejected => WorkPriority::Control,
            Self::McpSendMessage => WorkPriority::Directed,
            Self::SpawnWelcome
            | Self::TeamMembershipChanged
            | Self::SpawnAttachFailure
            | Self::DeliveryFailureNotification
            | Self::DeliveryAcceptTimeout
            | Self::TaskExecutionNotAccepted
            | Self::DeliveryFailedAfterSideEffect
            | Self::IdleNotification
            | Self::InterruptedNotification
            | Self::RecoveryDrain
            | Self::AutoContinue
            | Self::LongRunningDecision => WorkPriority::Background,
        }
    }

    pub(crate) fn resumes_paused_slot(self) -> bool {
        matches!(
            self,
            Self::UserMessage | Self::UserCommand | Self::UserIntervention | Self::LeadIntervention
        )
    }

    pub(crate) fn requires_mailbox_message(self) -> bool {
        matches!(
            self,
            Self::UserMessage
                | Self::UserCommand
                | Self::UserIntervention
                | Self::LeadIntervention
                | Self::McpSendMessage
                | Self::McpShutdownRequest
                | Self::SpawnWelcome
                | Self::SpawnAttachFailure
                | Self::DeliveryFailureNotification
                | Self::DeliveryAcceptTimeout
                | Self::TaskExecutionNotAccepted
                | Self::DeliveryFailedAfterSideEffect
                | Self::InterruptedNotification
                | Self::ShutdownRejected
                | Self::RecoveryDrain
                | Self::LongRunningDecision
        )
    }
}

impl fmt::Display for WorkSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value = match self {
            Self::UserMessage => "user_message",
            Self::UserCommand => "user_command",
            Self::UserIntervention => "user_intervention",
            Self::LeadIntervention => "lead_intervention",
            Self::McpSendMessage => "mcp_send_message",
            Self::McpShutdownRequest => "mcp_shutdown_request",
            Self::SpawnWelcome => "spawn_welcome",
            Self::TeamMembershipChanged => "team_membership_changed",
            Self::SpawnAttachFailure => "spawn_attach_failure",
            Self::DeliveryFailureNotification => "delivery_failure_notification",
            Self::DeliveryAcceptTimeout => "delivery_accept_timeout",
            Self::TaskExecutionNotAccepted => "task_execution_not_accepted",
            Self::DeliveryFailedAfterSideEffect => "delivery_failed_after_side_effect",
            Self::IdleNotification => "idle_notification",
            Self::InterruptedNotification => "interrupted_notification",
            Self::ShutdownRejected => "shutdown_rejected",
            Self::RecoveryDrain => "recovery_drain",
            Self::AutoContinue => "auto_continue",
            Self::LongRunningDecision => "long_running_decision",
        };
        formatter.write_str(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// AC3 (ELECTRON-3RN): `UserCommand` is aligned with `UserMessage` so it
    /// shares the Foreground lane (FIFO, no preemption) and mailbox/paused
    /// semantics, but carries its own `as_str` for the recognition log.
    #[test]
    fn user_command_matches_user_message_semantics() {
        assert_eq!(WorkSource::UserCommand.priority(), WorkPriority::Foreground);
        assert_eq!(WorkSource::UserCommand.priority(), WorkSource::UserMessage.priority());
        assert!(WorkSource::UserCommand.resumes_paused_slot());
        assert!(WorkSource::UserCommand.requires_mailbox_message());
        assert_eq!(WorkSource::UserCommand.to_string(), "user_command");
    }

    #[test]
    fn mcp_send_message_uses_the_directed_lane() {
        assert_eq!(WorkSource::McpSendMessage.priority(), WorkPriority::Directed);
    }

    #[test]
    fn delivery_failure_notification_wakes_the_lead_without_resuming_a_paused_slot() {
        assert_eq!(
            WorkSource::DeliveryFailureNotification.priority(),
            WorkPriority::Background
        );
        assert!(WorkSource::DeliveryFailureNotification.requires_mailbox_message());
        assert!(
            !WorkSource::DeliveryFailureNotification.resumes_paused_slot(),
            "the notice is addressed to the lead; it must not un-pause the stalled slot"
        );
        assert_eq!(
            WorkSource::DeliveryFailureNotification.to_string(),
            "delivery_failure_notification"
        );
    }

    #[test]
    fn delivery_accept_timeout_wakes_the_lead_without_resuming_a_paused_slot() {
        assert_eq!(WorkSource::DeliveryAcceptTimeout.priority(), WorkPriority::Background);
        assert!(WorkSource::DeliveryAcceptTimeout.requires_mailbox_message());
        assert!(!WorkSource::DeliveryAcceptTimeout.resumes_paused_slot());
        assert_eq!(WorkSource::DeliveryAcceptTimeout.to_string(), "delivery_accept_timeout");
    }

    #[test]
    fn delivery_failed_after_side_effect_wakes_lead_without_resuming_a_paused_slot() {
        assert_eq!(
            WorkSource::DeliveryFailedAfterSideEffect.priority(),
            WorkPriority::Background
        );
        assert!(WorkSource::DeliveryFailedAfterSideEffect.requires_mailbox_message());
        assert!(!WorkSource::DeliveryFailedAfterSideEffect.resumes_paused_slot());
        assert_eq!(
            WorkSource::DeliveryFailedAfterSideEffect.to_string(),
            "delivery_failed_after_side_effect"
        );
    }

    #[test]
    fn lead_intervention_is_foreground_mailbox_work_that_resumes_pause() {
        assert_eq!(WorkSource::LeadIntervention.priority(), WorkPriority::Foreground);
        assert!(WorkSource::LeadIntervention.resumes_paused_slot());
        assert!(WorkSource::LeadIntervention.requires_mailbox_message());
    }

    #[test]
    fn long_running_decision_wakes_the_lead_from_its_mailbox_row() {
        assert_eq!(WorkSource::LongRunningDecision.priority(), WorkPriority::Background);
        assert!(WorkSource::LongRunningDecision.requires_mailbox_message());
        assert!(!WorkSource::LongRunningDecision.resumes_paused_slot());
        assert_eq!(WorkSource::LongRunningDecision.to_string(), "long_running_decision");
    }
}
