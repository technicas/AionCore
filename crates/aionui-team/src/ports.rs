use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use aionui_api_types::{ConversationRuntimeSummary, TeamRunTargetRole};
use aionui_common::ResolvedBackendCapabilities;
use async_trait::async_trait;

use crate::error::TeamError;

/// Resolves Team tool capability without exposing backend-specific descriptors
/// or persisted handshake shapes to the Team domain.
#[async_trait]
pub trait TeamToolCapabilityPort: Send + Sync {
    async fn resolve(
        &self,
        user_id: &str,
        backend: &str,
        agent_id: Option<&str>,
    ) -> Result<ResolvedBackendCapabilities, TeamError>;
}

/// Safe default for test-only/service construction that does not inject the
/// composition resolver: unknown backends retain the CLI fallback.
pub struct UnknownTeamToolCapabilityPort;

#[async_trait]
impl TeamToolCapabilityPort for UnknownTeamToolCapabilityPort {
    async fn resolve(
        &self,
        _user_id: &str,
        _backend: &str,
        _agent_id: Option<&str>,
    ) -> Result<ResolvedBackendCapabilities, TeamError> {
        Ok(ResolvedBackendCapabilities {
            cli_fallback: true,
            ..Default::default()
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TeamConversationBindingLookup {
    pub conversation_id: String,
    pub user_id: String,
    pub team_id: Option<String>,
    pub slot_id: Option<String>,
    pub role: Option<String>,
}

#[async_trait]
pub trait TeamConversationLookupPort: Send + Sync {
    async fn lookup_team_binding_by_conversation(
        &self,
        conversation_id: &str,
    ) -> Result<Option<TeamConversationBindingLookup>, TeamError>;
}

/// Which tier of the recognition degradation chain produced a slash catalog.
/// All three point at the same `capabilities().slash_commands` source; they
/// differ only in freshness/liveness (see the fix spec §8-1 degradation chain).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlashCatalogSource {
    /// Read from a live backend session's current capabilities.
    Live,
    /// Read from the persisted `agent_metadata.available_commands` snapshot.
    Cached,
    /// Read from a static backend catalog (e.g. codex builtin commands).
    Static,
}

impl SlashCatalogSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Cached => "cached",
            Self::Static => "static",
        }
    }
}

/// Result of asking whether a user message is a native backend slash command.
///
/// Carries the source tag (not a bare `bool`) so the team layer can emit the
/// structured recognition log required by the fix spec (§14/AC11) while staying
/// backend-agnostic — it only consumes this enum, never a concrete backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlashCommandRecognition {
    /// `content` is a single command this member's backend advertises. `command`
    /// is the name without the leading `/`.
    Recognized {
        command: String,
        source: SlashCatalogSource,
    },
    /// Leading `/` with a non-empty name, but the name is not in the advertised
    /// catalog → ordinary body text (§14 debug: `not_in_catalog`).
    NotInCatalog { name: String },
    /// Leading `/` with a non-empty name, but the catalog RESOLVED to an EMPTY
    /// list (e.g. a live backend returned no commands). Distinct from
    /// `NotInCatalog` (a populated catalog that simply lacks this name): an empty
    /// catalog is an anomaly that silently disables every team command, so it is
    /// surfaced separately and logged at `warn` (§14 warn: `catalog_empty`).
    /// Still falls back to the wrapped wake turn (zero regression).
    CatalogEmpty { name: String },
    /// Leading `/` with a non-empty name, but the catalog could not be resolved
    /// (degradation chain exhausted) → fall back to the wrapped wake turn
    /// (§14 warn: `catalog_unavailable`).
    CatalogUnavailable { name: String },
    /// First character is not `/` (leading whitespace included) or the name is
    /// empty → not a command at all.
    NotCommand,
}

/// Recognizes whether a raw user message is a native backend slash command for a
/// given conversation. Backend-agnostic contract owned by the team layer; the
/// composition layer supplies an implementation that consults the backend's
/// self-advertised command catalog (live → cached → static degradation chain).
#[async_trait]
pub trait NativeSlashCommandPort: Send + Sync {
    async fn recognize(&self, conversation_id: &str, content: &str) -> SlashCommandRecognition;
}

/// No-op recognizer: every message is `NotCommand`, so team behaviour is
/// byte-identical to the pre-fix wrapped-wake path. Used as the default when no
/// composition-layer recognizer is wired (e.g. unit tests that don't exercise
/// command recognition).
pub struct NoopNativeSlashCommandPort;

#[async_trait]
impl NativeSlashCommandPort for NoopNativeSlashCommandPort {
    async fn recognize(&self, _conversation_id: &str, _content: &str) -> SlashCommandRecognition {
        SlashCommandRecognition::NotCommand
    }
}

#[async_trait]
pub trait TeamAssistantCatalogPort: Send + Sync {
    async fn list_team_selectable_assistants(&self, user_id: &str)
    -> Result<Vec<TeamAssistantCatalogEntry>, TeamError>;

    async fn resolve_team_selectable_assistant(
        &self,
        user_id: &str,
        assistant_id: &str,
    ) -> Result<Option<TeamAssistantCatalogEntry>, TeamError> {
        Ok(self
            .list_team_selectable_assistants(user_id)
            .await?
            .into_iter()
            .find(|assistant| assistant.assistant_id == assistant_id))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TeamAssistantCatalogEntry {
    pub assistant_id: String,
    pub name: String,
    pub backend: String,
    pub description: String,
    pub skills: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentTurnSource {
    Mailbox {
        unread_message_ids: Vec<String>,
        unread_count: usize,
    },
    /// REQ-055: watchdog-scheduled auto-continue turn (no mailbox message).
    AutoContinue,
}

#[derive(Clone)]
pub struct AgentTurnRequest {
    pub team_run_id: Option<String>,
    pub team_id: String,
    pub slot_id: String,
    pub role: TeamRunTargetRole,
    pub conversation_id: String,
    pub user_id: String,
    pub content: String,
    pub files: Vec<String>,
    pub source: AgentTurnSource,
    pub on_started: Option<AgentTurnStartedCallback>,
}

impl fmt::Debug for AgentTurnRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentTurnRequest")
            .field("team_run_id", &self.team_run_id)
            .field("team_id", &self.team_id)
            .field("slot_id", &self.slot_id)
            .field("role", &self.role)
            .field("conversation_id", &self.conversation_id)
            .field("user_id", &self.user_id)
            .field("files", &self.files)
            .field("source", &self.source)
            .field("has_on_started", &self.on_started.is_some())
            .finish_non_exhaustive()
    }
}

pub type AgentTurnStartedCallback =
    Arc<dyn Fn(AgentTurnStarted) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// P5-251 (BUG-086): synchronous "is this conversation's turn running right
/// now?" probe. The scheduler's stored status only reflects the work IT
/// started — a CLI-initiated (orphan) turn or a user turn is invisible to it
/// while the agent is visibly executing tools. The composition layer backs this
/// with `IAgentTask::status()`, which the agent pump drives off turn boundaries
/// for every turn. `None` (unit tests / no live task) keeps the stored status
/// authoritative.
pub trait ActiveTurnProbe: Send + Sync {
    fn is_turn_active(&self, conversation_id: &str) -> bool;

    /// BUG-193: "should this member read as busy?" for status outlets.
    /// Defaults to the turn probe so tests/doubles that only model a turn
    /// keep the pre-BUG-193 semantics; the production probe also counts live
    /// background tasks (which outlive their launching turn by design).
    fn is_conversation_busy(&self, conversation_id: &str) -> bool {
        self.is_turn_active(conversation_id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentTurnStarted {
    pub team_run_id: Option<String>,
    pub slot_id: String,
    pub role: TeamRunTargetRole,
    pub conversation_id: String,
    pub turn_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentTurnStatus {
    Completed,
    Failed,
    Skipped,
}

impl AgentTurnStatus {
    pub fn is_success(self) -> bool {
        matches!(self, Self::Completed)
    }
}

#[derive(Debug, Clone)]
pub struct AgentTurnOutcome {
    pub conversation_id: String,
    pub turn_id: String,
    pub status: AgentTurnStatus,
    pub runtime: Option<ConversationRuntimeSummary>,
    /// BUG-048: whether the turn invoked a tool or raised a permission/ask.
    /// False means the model replied without doing any observable work.
    pub saw_tool_or_side_effect: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum AgentTurnExecutionError {
    #[error("agent turn skipped: {reason}")]
    Skipped { reason: String },
    #[error("agent turn failed: {reason}")]
    Failed { reason: String },
}

/// BUG-046: how the backend acknowledged a steered message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SteerAck {
    /// The CLI echoed `command_lifecycle{state:"queued"}` — it accepted the
    /// message into its input queue. The team layer marks the mailbox row read
    /// on this signal.
    Queued,
}

/// BUG-046: the result of trying to fold a mailbox batch into the
/// conversation's ACTIVE turn. Only `Steered` tells the caller "do not open a
/// turn"; every other variant falls back to `run_agent_turn`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SteerTurnOutcome {
    Steered {
        active_turn_id: String,
        ack: SteerAck,
    },
    /// No turn is running right now (or the live task vanished).
    NoActiveTurn,
    /// The target backend has no mid-turn delivery (ACP / aionrs).
    Unsupported,
    /// A permission/question card is pending — steering would bypass the
    /// required answer channel.
    RequiresAction,
    /// The backend rejected the steer because the turn ended mid-race.
    TurnEnded,
    /// The steer was written but never confirmed by a lifecycle echo (or was
    /// cancelled first). The caller MUST restore the normal queue path.
    Unconfirmed,
}

#[async_trait]
pub trait AgentTurnExecutionPort: Send + Sync {
    async fn run_agent_turn(&self, request: AgentTurnRequest) -> Result<AgentTurnOutcome, AgentTurnExecutionError>;

    /// BUG-046: try to deliver the request's content into the conversation's
    /// already-running turn instead of opening a new one. Default: unsupported
    /// (a port must opt in explicitly).
    async fn try_steer_turn(&self, _request: &AgentTurnRequest) -> Result<SteerTurnOutcome, AgentTurnExecutionError> {
        Ok(SteerTurnOutcome::Unsupported)
    }
}

#[async_trait]
pub trait AgentTurnCancellationPort: Send + Sync {
    async fn cancel_agent_turn(
        &self,
        user_id: &str,
        conversation_id: &str,
        turn_id: &str,
    ) -> Result<(), AgentTurnExecutionError>;
}
