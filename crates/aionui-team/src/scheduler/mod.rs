use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use aionui_realtime::EventBroadcaster;
use dashmap::{DashMap, DashSet};
use tokio::sync::Mutex;

use crate::error::TeamError;
use crate::events::TeamEventEmitter;
use crate::mailbox::Mailbox;
use crate::task_board::TaskBoard;
use crate::types::{MailboxMessage, TeamAgent, TeamTask, TeammateRole, TeammateStatus};

mod actions;
mod agent_lifecycle;
mod crash_recovery;
mod dedup;
mod state;
mod wake;

#[cfg(test)]
mod tests;

pub use crash_recovery::format_crash_testament;

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

pub const WAKE_TIMEOUT_MS: u64 = 60_000;

pub(crate) const FINALIZE_DEDUP_WINDOW: Duration = Duration::from_secs(5);

// ---------------------------------------------------------------------------
// normalize_name — canonical form for agent-name conflict checks
// ---------------------------------------------------------------------------

/// Normalize an agent name to its canonical form for conflict detection.
///
/// Rules (see interface-contracts 15.1):
/// 1. Trim leading/trailing whitespace.
/// 2. Drop control characters (`char::is_control`).
/// 3. Lowercase (Unicode-aware via `to_lowercase`).
pub fn normalize_name(name: &str) -> String {
    name.trim()
        .chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .to_lowercase()
}

// ---------------------------------------------------------------------------
// is_settled — helper for "all teammates settled" transitions
// ---------------------------------------------------------------------------

/// Status set that counts as "settled" for the purpose of
/// "all teammates settled -> wake leader" transitions.
///
/// Expanded beyond `Idle` to match the AionUi reference implementation
/// (TeammateManager.ts:440-452): `Completed` and `Error` teammates are
/// terminal and should not block the leader from being woken up.
/// `Pending` is not in the set because the backend currently serde-aliases
/// `"pending"` to `Idle`; it will be reintroduced when the variant is split.
pub(crate) fn is_settled(status: TeammateStatus) -> bool {
    matches!(
        status,
        TeammateStatus::Idle | TeammateStatus::Completed | TeammateStatus::Error
    )
}

// ---------------------------------------------------------------------------
// WakeTimeoutHandler type alias
// ---------------------------------------------------------------------------

/// Callback invoked when the wake-timeout watchdog elapses without seeing
/// any stream activity for a slot.
///
/// Reason: `arm_wake_timeout` is written against `origin/main`, where
/// `handle_inactivity_timeout` (W4-D22, PR #99) does not yet exist. Taking
/// the recovery action as an injected closure keeps this module decoupled --
/// once D22 lands, callers just pass `mgr.handle_inactivity_timeout(...)`
/// through this slot without touching `arm_wake_timeout` itself.
pub type WakeTimeoutHandler = Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

// ---------------------------------------------------------------------------
// WakePayload — context assembled for an agent when it is woken up
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct WakePayload {
    pub agent: TeamAgent,
    pub tasks: Vec<TeamTask>,
    pub unread_messages: Vec<MailboxMessage>,
}

// ---------------------------------------------------------------------------
// AgentSlot — per-agent runtime state tracked by the scheduler
// ---------------------------------------------------------------------------

pub(crate) const DEFAULT_CONTEXT_ADVISORY_TURNS: u32 = 15;
pub(crate) const DEFAULT_CONTEXT_ADVISORY_STEP: u32 = 10;

/// REQ-033: successful-turn counter thresholds that trigger one context-reset
/// advisory to the lead. `turns == 0` disables counting and advisories.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ContextAdvisoryConfig {
    pub(crate) turns: u32,
    pub(crate) step: u32,
}

impl Default for ContextAdvisoryConfig {
    fn default() -> Self {
        Self {
            turns: DEFAULT_CONTEXT_ADVISORY_TURNS,
            step: DEFAULT_CONTEXT_ADVISORY_STEP,
        }
    }
}

impl ContextAdvisoryConfig {
    /// `AIONUI_TEAM_CONTEXT_ADVISORY_TURNS` (default 15; 0 disables; invalid
    /// values fall back to the default) and
    /// `AIONUI_TEAM_CONTEXT_ADVISORY_STEP` (default 10; values < 1 or invalid
    /// fall back to the default).
    pub(crate) fn from_env() -> Self {
        Self::from_values(
            std::env::var("AIONUI_TEAM_CONTEXT_ADVISORY_TURNS").ok().as_deref(),
            std::env::var("AIONUI_TEAM_CONTEXT_ADVISORY_STEP").ok().as_deref(),
        )
    }

    pub(crate) fn from_values(turns: Option<&str>, step: Option<&str>) -> Self {
        let defaults = Self::default();
        let turns = match turns.map(str::trim) {
            None | Some("") => defaults.turns,
            Some(value) => value.parse::<u32>().unwrap_or(defaults.turns),
        };
        let step = match step.map(str::trim) {
            None | Some("") => defaults.step,
            Some(value) => value
                .parse::<u32>()
                .ok()
                .filter(|value| *value >= 1)
                .unwrap_or(defaults.step),
        };
        Self { turns, step }
    }

    pub(crate) fn enabled(&self) -> bool {
        self.turns > 0
    }
}

/// REQ-033: returned by the scheduler when a successful teammate turn crosses
/// the next advisory threshold. The caller writes/queues the lead notice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ContextAdvisoryTrigger {
    pub(crate) turns: u32,
    pub(crate) threshold: u32,
}

#[derive(Debug, Clone)]
pub(crate) struct AgentSlot {
    pub(crate) agent: TeamAgent,
    pub(crate) status: TeammateStatus,
    /// True until the first wake completes — used to inject role prompt on cold start.
    pub(crate) needs_role_prompt: bool,
    /// BUG-146: full rendered task-board summary last delivered (committed on
    /// accepted turn start). `None` forces the next wake to include the board.
    pub(crate) last_task_board_summary: Option<String>,
    /// BUG-146: summary claimed for the in-flight batch; promoted to
    /// `last_task_board_summary` once the turn starts successfully.
    pub(crate) pending_task_board_summary: Option<String>,
    /// REQ-033: successful terminal turns counted since the last reset (or
    /// session start). Failed/cancelled turns never increment it.
    pub(crate) completed_turns: u32,
    /// REQ-033: highest advisory threshold already emitted (`0` = none yet).
    pub(crate) last_context_advisory_turn: u32,
}

// ---------------------------------------------------------------------------
// TeammateManager
// ---------------------------------------------------------------------------

pub struct TeammateManager {
    pub(crate) team_id: String,
    pub(crate) slots: Mutex<HashMap<String, AgentSlot>>,
    pub(crate) mailbox: Arc<Mailbox>,
    pub(crate) task_board: Arc<TaskBoard>,
    pub(crate) events: TeamEventEmitter,
    pub(crate) active_wakes: DashSet<String>,
    // Reason: Finish / Error events may fire back-to-back for the same
    // conversation; without this dedup window, finalize_turn would run twice
    // and double-write the IdleNotification (aionui-audit 4.3, 8 #3).
    pub(crate) finalized_turns: Arc<DashMap<String, Instant>>,
    pub(crate) wake_timeouts: Arc<DashMap<String, tokio::task::JoinHandle<()>>>,
    /// P5-251 (BUG-086): live view of each conversation's turn. Used only at
    /// the status OUTLETS (broadcast / query) to report Working while a turn
    /// the scheduler never started is running; the stored status stays
    /// authoritative. `None` keeps the stored status authoritative everywhere.
    pub(crate) active_turn_probe: Option<Arc<dyn crate::ports::ActiveTurnProbe>>,
    /// REQ-033: resolved at construction from env; tests can override.
    pub(crate) context_advisory: std::sync::Mutex<ContextAdvisoryConfig>,
}

impl TeammateManager {
    pub fn new(
        team_id: String,
        user_id: String,
        agents: &[TeamAgent],
        mailbox: Arc<Mailbox>,
        task_board: Arc<TaskBoard>,
        broadcaster: Arc<dyn EventBroadcaster>,
    ) -> Self {
        Self::with_active_turn_probe(team_id, user_id, agents, mailbox, task_board, broadcaster, None)
    }

    /// P5-251: same as [`Self::new`] plus the conversation turn probe used to
    /// merge orphan/user turns into the status outlets. Production wires this
    /// from `TeamSession`; tests that do not exercise the merge pass `None`.
    pub fn with_active_turn_probe(
        team_id: String,
        user_id: String,
        agents: &[TeamAgent],
        mailbox: Arc<Mailbox>,
        task_board: Arc<TaskBoard>,
        broadcaster: Arc<dyn EventBroadcaster>,
        active_turn_probe: Option<Arc<dyn crate::ports::ActiveTurnProbe>>,
    ) -> Self {
        let mut slots = HashMap::new();
        for agent in agents {
            let mut a = agent.clone();
            a.status = Some(TeammateStatus::Idle);
            slots.insert(
                a.slot_id.clone(),
                AgentSlot {
                    agent: a,
                    status: TeammateStatus::Idle,
                    needs_role_prompt: true,
                    last_task_board_summary: None,
                    pending_task_board_summary: None,
                    completed_turns: 0,
                    last_context_advisory_turn: 0,
                },
            );
        }
        let events = TeamEventEmitter::new(team_id.clone(), user_id, broadcaster);
        Self {
            team_id,
            slots: Mutex::new(slots),
            mailbox,
            task_board,
            events,
            active_wakes: DashSet::new(),
            finalized_turns: Arc::new(DashMap::new()),
            wake_timeouts: Arc::new(DashMap::new()),
            active_turn_probe,
            context_advisory: std::sync::Mutex::new(ContextAdvisoryConfig::from_env()),
        }
    }

    pub(crate) fn context_advisory_config(&self) -> ContextAdvisoryConfig {
        *self
            .context_advisory
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[cfg(test)]
    pub(crate) fn set_context_advisory_config(&self, config: ContextAdvisoryConfig) {
        *self
            .context_advisory
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = config;
    }

    /// P5-251 (BUG-086): does this conversation have a turn running right now,
    /// including turns the scheduler never started? `false` when no probe was
    /// wired (tests) — the stored status is then authoritative.
    pub fn is_turn_active(&self, conversation_id: &str) -> bool {
        self.active_turn_probe
            .as_ref()
            .is_some_and(|probe| probe.is_turn_active(conversation_id))
    }

    pub async fn get_agent(&self, slot_id: &str) -> Result<TeamAgent, TeamError> {
        let slots = self.slots.lock().await;
        let slot = slots
            .get(slot_id)
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        Ok(slot.agent.clone())
    }

    pub async fn list_agents(&self) -> Vec<TeamAgent> {
        let slots = self.slots.lock().await;
        slots.values().map(|s| s.agent.clone()).collect()
    }

    pub async fn list_tasks(&self) -> Result<Vec<TeamTask>, TeamError> {
        self.task_board.list_tasks(&self.team_id).await
    }

    pub async fn find_lead_slot_id(&self) -> Option<String> {
        let slots = self.slots.lock().await;
        slots
            .values()
            .find(|s| s.agent.role == TeammateRole::Lead)
            .map(|s| s.agent.slot_id.clone())
    }
}
