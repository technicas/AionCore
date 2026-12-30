use aionui_common::TimestampMs;
use serde::{Deserialize, Deserializer, Serialize};

use crate::TeamMcpStdioConfig;
use crate::chat_file::ChatFileRef;
use crate::{ConversationMcpStatus, SessionMcpServer};

// ---------------------------------------------------------------------------
// A. Team management — Request DTOs
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// B. Team MCP selection
// ---------------------------------------------------------------------------

/// One assistant's explicitly selected MCP servers, ready to freeze into a
/// team member conversation's final runtime snapshot fields.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamMcpSelection {
    /// Complete explicit selection, including builtin ids. This preserves the
    /// assistant binding fingerprint even when a selected row is malformed or
    /// currently unavailable.
    pub selected_ids: Vec<String>,
    /// Selected non-builtin MCP row ids.
    pub mcp_server_ids: Vec<String>,
    /// Selected builtin MCP servers in neutral form (stdio launch commands
    /// already resolved).
    pub session_mcp_servers: Vec<SessionMcpServer>,
    /// Preclassified failures for selected builtin rows that could not be
    /// converted into a runtime server. Valid rows are classified per agent
    /// when the full runtime snapshot is built.
    pub mcp_statuses: Vec<ConversationMcpStatus>,
}

/// Stable representation used to deduplicate assistant MCP binding refreshes.
pub fn assistant_mcp_binding_fingerprint(ids: &[String]) -> String {
    let mut ids = ids.to_vec();
    ids.sort();
    ids.dedup();
    serde_json::to_string(&ids).unwrap_or_else(|_| "[]".to_owned())
}

/// P5-1572: compose the effective rules text for a team member session.
///
/// `assistant` is right-trimmed and `member` is trimmed; an empty member
/// returns the assistant text unchanged, an empty assistant returns the member
/// text, and both present are joined with a blank line (`"{a}\n\n{m}"`).
/// Shared by the team composer and conversation/listener write paths.
pub fn compose_effective_rules(assistant_rules: &str, member_rules: Option<&str>) -> String {
    let assistant = assistant_rules.trim_end();
    let member = member_rules.unwrap_or("").trim();
    if member.is_empty() {
        return assistant.to_owned();
    }
    if assistant.is_empty() {
        return member.to_owned();
    }
    format!("{assistant}\n\n{member}")
}

/// Input for a single agent when creating a team or adding an agent.
///
/// Each agent gets its own conversation. Create requests must include exactly
/// one agent with role `lead` or `leader`; that explicit role becomes the team
/// lead.
#[derive(Debug, Clone)]
pub struct TeamAgentInput {
    pub name: String,
    pub role: String,
    pub backend: Option<String>,
    pub model: String,
    pub assistant_id: Option<String>,
    /// Deprecated request-side field retained so old clients receive a clear
    /// validation error instead of silently reusing a solo conversation.
    ///
    /// New Team creation requests must omit this field or set it to null/empty.
    pub conversation_id: Option<String>,
    /// P5-1572: optional per-member rules prefilled when creating a team.
    pub member_rules: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct TeamAgentInputCompat {
    #[serde(default)]
    pub assistant_id: Option<String>,
    pub name: String,
    pub role: String,
    pub model: String,
    #[serde(default)]
    pub conversation_id: Option<String>,
    #[serde(default)]
    pub member_rules: Option<String>,
}

fn normalize_assistant_id(assistant_id: Option<String>) -> Option<String> {
    assistant_id
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

impl<'de> Deserialize<'de> for TeamAgentInput {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = TeamAgentInputCompat::deserialize(deserializer)?;
        let assistant_id =
            normalize_assistant_id(raw.assistant_id).ok_or_else(|| serde::de::Error::missing_field("assistant_id"))?;

        Ok(Self {
            name: raw.name,
            role: raw.role,
            backend: None,
            model: raw.model,
            assistant_id: Some(assistant_id),
            conversation_id: raw.conversation_id,
            member_rules: raw.member_rules,
        })
    }
}

/// Request body for `POST /api/teams`.
///
/// Creates a team with the given name and agent list.
/// Exactly one agent with role `lead` or `leader` is designated as the lead.
#[derive(Debug, Deserialize)]
pub struct CreateTeamRequest {
    pub name: String,
    #[serde(alias = "assistants")]
    pub agents: Vec<TeamAgentInput>,
    #[serde(default)]
    pub workspace: Option<String>,
}

/// Request body for `PATCH /api/teams/:id/name`.
#[derive(Debug, Deserialize)]
pub struct RenameTeamRequest {
    pub name: String,
}

// ---------------------------------------------------------------------------
// B. Agent management — Request DTOs
// ---------------------------------------------------------------------------

/// Request body for `POST /api/teams/:id/agents`.
///
/// Adds a new agent to an existing team. A conversation is
/// created automatically for the new agent.
#[derive(Debug)]
pub struct AddAgentRequest {
    pub name: String,
    pub role: String,
    pub backend: Option<String>,
    pub model: String,
    pub assistant_id: Option<String>,
    /// P5-1572: optional per-member rules prefilled when adding a member.
    pub member_rules: Option<String>,
}

/// Request body for `PATCH /api/teams/:id/agents/:slot_id/role`.
///
/// Only `{"role": "leader"}` is accepted: the target is promoted and the
/// current leader is demoted in the same operation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SetAgentRoleRequest {
    pub role: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AddAgentRequestCompat {
    #[serde(default)]
    assistant: Option<TeamAgentInput>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    role: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    assistant_id: Option<String>,
    #[serde(default)]
    member_rules: Option<String>,
}

impl<'de> Deserialize<'de> for AddAgentRequest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = AddAgentRequestCompat::deserialize(deserializer)?;
        if let Some(assistant) = raw.assistant {
            return Ok(Self {
                name: assistant.name,
                role: assistant.role,
                backend: None,
                model: assistant.model,
                assistant_id: assistant.assistant_id,
                member_rules: assistant.member_rules.or(raw.member_rules),
            });
        }

        let name = raw.name.ok_or_else(|| serde::de::Error::missing_field("name"))?;
        let role = raw.role.ok_or_else(|| serde::de::Error::missing_field("role"))?;
        let model = raw.model.ok_or_else(|| serde::de::Error::missing_field("model"))?;
        let assistant_id =
            normalize_assistant_id(raw.assistant_id).ok_or_else(|| serde::de::Error::missing_field("assistant_id"))?;

        Ok(Self {
            name,
            role,
            backend: None,
            model,
            assistant_id: Some(assistant_id),
            member_rules: raw.member_rules,
        })
    }
}

/// Request body for `PATCH /api/teams/:id/agents/:slotId/name`.
#[derive(Debug, Deserialize)]
pub struct RenameAgentRequest {
    pub name: String,
}

// ---------------------------------------------------------------------------
// C. Team runtime context — persisted conversation.extra contract
// ---------------------------------------------------------------------------

/// Typed Team binding decoded from a team-owned conversation's `extra`.
///
/// This is the runtime-build contract consumed after `SessionContextBuilder`
/// has parsed persisted JSON. `team_id` is the ownership marker; `slot_id`
/// and `role` identify the agent slot when the conversation is attached to an
/// active Team session.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamSessionBinding {
    pub team_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default)]
    pub runtime_seed: TeamRuntimeSeed,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp: Option<TeamMcpRuntimeConfig>,
}

impl TeamSessionBinding {
    pub fn from_extra_str(extra: &str) -> Result<Option<Self>, serde_json::Error> {
        let value: serde_json::Value = serde_json::from_str(extra)?;
        Self::from_extra_value(&value)
    }

    pub fn from_extra_value(extra: &serde_json::Value) -> Result<Option<Self>, serde_json::Error> {
        let Some(team_id) = extra_string_field(extra, "teamId") else {
            return Ok(None);
        };

        let mcp = match extra.get("team_mcp_stdio_config").cloned() {
            Some(value) if !value.is_null() => Some(TeamMcpRuntimeConfig {
                stdio: serde_json::from_value(value)?,
            }),
            _ => None,
        };

        Ok(Some(Self {
            team_id,
            slot_id: extra_string_field(extra, "slot_id"),
            role: extra_string_field(extra, "role"),
            runtime_seed: TeamRuntimeSeed {
                backend: extra_string_field(extra, "backend"),
                session_mode: extra_string_field(extra, "session_mode"),
                current_model_id: extra_string_field(extra, "current_model_id"),
            },
            mcp,
        }))
    }

    pub fn team_id_marker_from_extra_str(extra: &str) -> Option<String> {
        let value: serde_json::Value = serde_json::from_str(extra).ok()?;
        extra_string_field(&value, "teamId")
    }
}

fn extra_string_field(extra: &serde_json::Value, key: &str) -> Option<String> {
    extra
        .get(key)
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .map(str::to_owned)
}

/// Startup seed values Team provisioning persists for runtime build.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamRuntimeSeed {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_model_id: Option<String>,
}

/// Typed Team MCP runtime configuration.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamMcpRuntimeConfig {
    pub stdio: TeamMcpStdioConfig,
}

// ---------------------------------------------------------------------------
// D. Message & session — Request DTOs
// ---------------------------------------------------------------------------

/// Request body for `POST /api/teams/:id/messages`.
///
/// Sends a user message to the team lead's mailbox, triggering a
/// wake cycle. `files` is optional and — when present — forwarded
/// to the underlying agent together with the wake payload.
#[derive(Debug, Deserialize)]
pub struct SendTeamMessageRequest {
    pub content: String,
    #[serde(default)]
    pub files: Option<Vec<ChatFileRef>>,
    /// REQ-027 option A: team member slot ids mentioned in the input box
    /// (`@@`). Validated against the team roster; an agent-facing
    /// `[[AION_TEAM_MENTIONS]]` hint block is injected into the delivered
    /// message. Absent/empty keeps the legacy behavior.
    #[serde(default)]
    pub mentions: Vec<String>,
}

/// Request body for `POST /api/teams/:id/agents/:slotId/messages`.
///
/// Sends a user message directly to a specific agent's mailbox.
/// `files` and `mentions` semantics match [`SendTeamMessageRequest`].
#[derive(Debug, Deserialize)]
pub struct SendAgentMessageRequest {
    pub content: String,
    #[serde(default)]
    pub files: Option<Vec<ChatFileRef>>,
    /// REQ-027 option A: see [`SendTeamMessageRequest::mentions`].
    #[serde(default)]
    pub mentions: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamQueuedPolicy {
    #[default]
    Retain,
    Discard,
}

#[derive(Debug, Deserialize)]
pub struct InterruptTeamAgentRequest {
    pub message: String,
    #[serde(default)]
    pub files: Option<Vec<ChatFileRef>>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub queued_policy: TeamQueuedPolicy,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamInterruptOutcome {
    Interrupted,
    QueuedNoActiveTurn,
    CompletedRace,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamRunTargetRole {
    Lead,
    Teammate,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamRunStatus {
    Accepted,
    Running,
    Cancelling,
    Completed,
    Cancelled,
    Failed,
    /// BUG-046: a mailbox batch was folded into an ALREADY-RUNNING turn
    /// (`team.childTurnSteered`). Not a terminal run status — the steered turn
    /// keeps running under its own owner; this only tells the UI the message
    /// was inserted instead of queued.
    Steered,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamRunSource {
    UserMessage,
    /// A team run opened by a system/lifecycle wake (member add/remove,
    /// recovery drain, idle settle, spawn welcome) rather than a user message,
    /// so every agent turn runs inside exactly one run and run-scoped tools are
    /// always permitted. Distinguished from `UserMessage` for observability.
    SystemLifecycle,
}

#[derive(Debug, Deserialize)]
pub struct CancelTeamRunRequest {
    #[serde(default)]
    pub target_slot_id: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct CancelTeamChildTurnRequest {
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct PauseTeamSlotRequest {
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamRunAckResponse {
    pub enqueue_status: TeamMessageEnqueueStatus,
    pub message_id: String,
    pub run: TeamRunPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamSlotWorkState {
    Idle,
    Queued,
    Starting,
    Running,
    Paused,
    Blocked,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamSlotBlockedReason {
    RuntimeStarting,
    RuntimeFailed,
    Removing,
    SessionStopped,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamMessageEnqueueStatus {
    Accepted,
    Queued,
    /// BUG-046: folded into an already-running turn instead of being queued.
    Steered,
    BlockedRuntimeStarting,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamSlotWorkPayload {
    pub slot_id: String,
    pub role: TeamRunTargetRole,
    pub state: TeamSlotWorkState,
    pub queued_foreground_count: usize,
    pub queued_background_count: usize,
    pub active_turn_id: Option<String>,
    pub active_turn_started_at_ms: Option<TimestampMs>,
    pub active_turn_elapsed_ms: Option<u64>,
    pub active_turn_slow: Option<bool>,
    pub active_turn_slow_threshold_ms: Option<u64>,
    pub blocked_reason: Option<TeamSlotBlockedReason>,
    pub team_run_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamRunPayload {
    pub team_id: String,
    pub team_run_id: String,
    pub source: TeamRunSource,
    pub has_user_intervention: bool,
    pub target_slot_id: String,
    pub target_role: TeamRunTargetRole,
    pub status: TeamRunStatus,
    pub queued_intent_count: usize,
    pub starting_batch_count: usize,
    pub running_batch_count: usize,
    pub active_enqueue_lease_count: usize,
    pub slot_work: Vec<TeamSlotWorkPayload>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamRunStateResponse {
    pub session_generation: Option<String>,
    pub active_run: Option<TeamRunPayload>,
    pub slot_work: Vec<TeamSlotWorkPayload>,
}

/// Event name: assistant rules were edited and are pending for the team's
/// members at their next turn boundary (REQ-025).
pub const TEAM_ASSISTANT_RULES_UPDATED_EVENT: &str = "team.assistantRulesUpdated";

/// Payload of `team.assistantRulesUpdated`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamAssistantRulesUpdatedPayload {
    pub team_id: String,
    pub assistant_id: String,
    pub updated_at: TimestampMs,
    pub members: Vec<AssistantRulesMemberStatus>,
}

/// Per-member rules-application status inside a team.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AssistantRulesMemberStatus {
    pub slot_id: String,
    pub conversation_id: String,
    /// `pending_next_turn` when the edit was saved; later conversation-level
    /// events report `applied` / `failed`.
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamChildTurnPayload {
    pub team_id: String,
    pub team_run_id: String,
    pub slot_id: String,
    pub role: TeamRunTargetRole,
    pub conversation_id: String,
    pub turn_id: String,
    pub status: TeamRunStatus,
    /// Mailbox rows this turn delivered (REQ-026). Additive and optional so
    /// older frontends keep working; it is the programmatic correlation id the
    /// sender uses to know which message was accepted/finished.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub message_ids: Vec<String>,
    /// Tasks promoted by this turn (REQ-026), same correlation contract.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub task_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replacement_message_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamInterruptAgentResponse {
    pub outcome: TeamInterruptOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interrupted_turn_id: Option<String>,
    pub message_id: String,
    pub target: TeamSlotWorkPayload,
}

/// Per-target skill application summary returned by `team_send_message` when
/// the Lead passed `skills`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamSkillAppliedSummary {
    #[serde(default)]
    pub added: Vec<String>,
    #[serde(default)]
    pub already_present: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamSendMessageQueuedResponse {
    pub team_run_id: Option<String>,
    pub target: TeamSlotWorkPayload,
    /// Mailbox row id of the delivered message (REQ-026 correlation id).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    /// Task bound to the delivery, when the caller supplied one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    /// BUG-046: the message was folded into the target's already-running turn
    /// instead of being queued; `active_turn_id` (when present) names that turn.
    #[serde(default)]
    pub steered: bool,
    /// Only present when `await_started_ms` was supplied: whether the target
    /// entered `Running` within the wait window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at_ms: Option<TimestampMs>,
    /// REQ-036: present only when the Lead passed `skills` to the message;
    /// reports which skills were applied to (or already present on) the target.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skills_applied: Option<TeamSkillAppliedSummary>,
}

/// Per-slot work-state broadcast, emitted whenever a single slot's work state
/// transitions — independently of any team run.
///
/// `team.run*` events carry `slot_work` only for slots bound to the active
/// tracked run, so a slot that starts/finishes work outside a run (e.g. a
/// leader self-wake draining its mailbox for a membership-change notice) would
/// otherwise leave the frontend's per-slot view stale until a full reconcile.
/// This event closes that gap: the frontend updates the one slot verbatim.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamSlotWorkChangedPayload {
    pub team_id: String,
    pub slot_work: TeamSlotWorkPayload,
}

// ---------------------------------------------------------------------------
// E. Team management — Response DTOs
// ---------------------------------------------------------------------------

/// Whether a team member can start a fresh backend context right now.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamContextResetAvailability {
    Ready,
    Initializing,
    Busy,
    Dormant,
    Failed,
    Removing,
    SessionStopped,
    Unsupported,
    LeaderNotTargetable,
}

/// Server-authoritative context-reset capability for one team member.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamContextResetCapability {
    pub supported: bool,
    pub availability: TeamContextResetAvailability,
}

/// Whether clearing the persisted backend session anchor took effect.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamContextResetStatus {
    Completed,
    NotApplied,
}

/// Terminal replacement-runtime state after a context-reset attempt.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamContextResetRuntimeStatus {
    Ready,
    Failed,
}

/// Structured outcome returned by both the HTTP and Lead-only MCP reset paths.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamContextResetResponse {
    pub reset_status: TeamContextResetStatus,
    pub runtime_status: TeamContextResetRuntimeStatus,
    pub preserved_unread_count: usize,
}

/// Semantic payload persisted for a localized team context-reset system notice.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamContextResetNotice {
    pub kind: String,
    pub member_name: String,
    pub runtime_status: TeamContextResetRuntimeStatus,
}

/// Discriminator for the structured long-running guidance notice (P5-1390).
pub const TEAM_LONG_RUN_GUIDANCE_KIND: &str = "long_running_guidance";

/// Structured `team_notice` payload (P5-1390 / P5-1399) attached to the
/// team_system long-running guidance message. Additive: the message content
/// keeps the readable fallback text, and older clients ignore this payload.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamLongRunGuidanceNotice {
    pub kind: String,
    /// `"approved"` or `"declined"`.
    pub decision: String,
    /// Present for approvals: a clone of the approved budget.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub budget: Option<TeamAutonomyBudget>,
    /// Decision time (epoch ms).
    pub decided_at: TimestampMs,
    /// Present for approvals: `decided_at + max_wall_clock_hours * 3_600_000`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deadline_at: Option<TimestampMs>,
}

impl TeamLongRunGuidanceNotice {
    pub fn approved(decided_at: TimestampMs, budget: TeamAutonomyBudget) -> Self {
        let window_ms = i64::from(budget.max_wall_clock_hours.saturating_mul(3_600_000));
        Self {
            kind: TEAM_LONG_RUN_GUIDANCE_KIND.to_owned(),
            decision: "approved".to_owned(),
            budget: Some(budget),
            decided_at,
            deadline_at: Some(decided_at.saturating_add(window_ms)),
        }
    }

    pub fn declined(decided_at: TimestampMs) -> Self {
        Self {
            kind: TEAM_LONG_RUN_GUIDANCE_KIND.to_owned(),
            decision: "declined".to_owned(),
            budget: None,
            decided_at,
            deadline_at: None,
        }
    }
}

/// Single agent within a team response.
///
/// Corresponds to the `TeamAgent` shared type in the API Spec.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamAgentResponse {
    pub slot_id: String,
    #[serde(default)]
    pub assistant_name: String,
    pub name: String,
    pub role: String,
    pub conversation_id: String,
    #[serde(default)]
    pub assistant_backend: String,
    pub backend: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub icon: Option<String>,
    pub model: String,
    #[serde(
        skip_serializing_if = "Option::is_none",
        alias = "custom_agent_id",
        alias = "customAgentId"
    )]
    pub assistant_id: Option<String>,
    /// P5-1572: per-member rules text (None when unset).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_rules: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default)]
    pub pending_confirmations: usize,
    pub context_reset: TeamContextResetCapability,
}

/// Full team response returned by create, get, and list endpoints.
///
/// Corresponds to the `TTeam` shared type in the API Spec.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamResponse {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub workspace: String,
    #[serde(alias = "agents")]
    pub assistants: Vec<TeamAgentResponse>,
    #[serde(skip_serializing_if = "Option::is_none", alias = "lead_agent_id")]
    pub leader_assistant_id: Option<String>,
    pub created_at: TimestampMs,
    pub updated_at: TimestampMs,
}

/// Type alias for team list responses.
pub type TeamListResponse = Vec<TeamResponse>;

// ---------------------------------------------------------------------------
// F. WebSocket event payloads
// ---------------------------------------------------------------------------

/// Payload for `team.agentStatusChanged` WebSocket event.
///
/// Pushed when an agent's runtime status changes (e.g., idle → working).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamAgentStatusPayload {
    pub team_id: String,
    pub slot_id: String,
    pub status: String,
}

/// Payload for `team.agentSpawned` WebSocket event.
///
/// Pushed when the lead dynamically creates a new agent via
/// `team_spawn_agent`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamAgentSpawnedPayload {
    pub team_id: String,
    #[serde(alias = "agent")]
    pub assistant: TeamAgentResponse,
}

/// Payload for `team.agentRemoved` WebSocket event.
///
/// Pushed when an agent is removed from the team.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamAgentRemovedPayload {
    pub team_id: String,
    pub slot_id: String,
}

/// Payload for `team.agentRenamed` WebSocket event.
///
/// Pushed when an agent's display name is changed.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamAgentRenamedPayload {
    pub team_id: String,
    pub slot_id: String,
    pub name: String,
}

/// Runtime attach/warmup status for a team agent.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TeamAgentRuntimeStatus {
    /// Never triggered — the teammate has not yet been lazily woken and does
    /// not block team Ready.
    Dormant,
    Pending,
    Ready,
    Failed,
}

/// Payload for `team.agentRuntimeStatusChanged` WebSocket event.
///
/// Pushed when a team member's runtime attach/warmup lifecycle changes.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamAgentRuntimeStatusPayload {
    pub team_id: String,
    pub slot_id: String,
    pub conversation_id: String,
    pub status: TeamAgentRuntimeStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Team-level session availability status for `team.sessionStatusChanged`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TeamSessionStatus {
    Starting,
    Ready,
    Failed,
    Stopped,
}

/// Diagnostic phase for team session startup.
///
/// Frontend gating must use [`TeamSessionStatus`]. This phase identifies
/// which ensure-session step is currently running or failed.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TeamSessionPhase {
    LoadingTeam,
    StartingBridge,
    AttachingAgents,
    Recovering,
}

/// Payload for `team.sessionStatusChanged` WebSocket event.
///
/// Pushed when the whole team session moves through startup, ready, or
/// failed states. Member runtime details are reported separately through
/// `team.agentRuntimeStatusChanged`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamSessionStatusPayload {
    pub team_id: String,
    pub status: TeamSessionStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<TeamSessionPhase>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub server_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Payload for `team.teammateMessage` WebSocket event.
///
/// Pushed when a teammate sends a message to another agent within the
/// team; identifies both the sender (`from_slot_id` / `from_name`) and
/// the conversation the message belongs to.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TeammateMessagePayload {
    pub conversation_id: String,
    pub content: String,
    pub from_slot_id: String,
    pub from_name: String,
}

// ---------------------------------------------------------------------------
// G. Team activity (mailbox & tasks) — read DTOs & event payloads
// ---------------------------------------------------------------------------

/// Read-only projection of a `mailbox` row for the team activity view.
///
/// Returned by `GET /api/teams/{id}/mailbox` and embedded in
/// [`TeamMailboxChangedPayload`]. `files` is normalized to a plain list
/// (empty when the row had none or the stored JSON was malformed).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamMailboxMessageResponse {
    pub id: String,
    pub team_id: String,
    pub from_agent_id: String,
    pub to_agent_id: String,
    pub msg_type: String,
    pub content: String,
    pub summary: Option<String>,
    pub files: Vec<String>,
    pub read: bool,
    pub created_at: TimestampMs,
}

/// Read-only projection of a `team_tasks` row for the team activity view.
///
/// Returned by `GET /api/teams/{id}/tasks` and embedded in
/// [`TeamTaskChangedPayload`]. `metadata` is intentionally omitted (not
/// needed by the v1 activity view).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamTaskResponse {
    pub id: String,
    pub team_id: String,
    pub subject: String,
    pub description: Option<String>,
    pub status: String,
    pub owner: Option<String>,
    pub blocked_by: Vec<String>,
    pub blocks: Vec<String>,
    /// REQ-036: skills required by this task, derived from
    /// `metadata.skills`. Missing/empty means the task carries no skill list.
    #[serde(default)]
    pub skills: Vec<String>,
    pub created_at: TimestampMs,
    pub updated_at: TimestampMs,
}

/// Discriminates a unified activity item.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamActivityKind {
    Message,
    Task,
}

/// One entry of the unified team activity feed. `created_at`/`id` are surfaced
/// at top level so the client can sort/cursor without unwrapping the payload.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamActivityItemResponse {
    pub kind: TeamActivityKind,
    pub created_at: TimestampMs,
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<TeamMailboxMessageResponse>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task: Option<TeamTaskResponse>,
}

/// Keyset cursor echoed back for the next page.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamActivityCursor {
    pub ts: TimestampMs,
    pub id: String,
}

/// Response of `GET /api/teams/{id}/activity`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamActivityPageResponse {
    pub items: Vec<TeamActivityItemResponse>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<TeamActivityCursor>,
    pub has_more: bool,
}

/// Kind of mailbox change carried by `team.mailboxChanged`.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamMailboxChange {
    /// A new message was written to the mailbox.
    Created,
    /// An existing message was marked as read.
    Read,
}

/// Kind of task change carried by `team.taskChanged`.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamTaskChange {
    /// A new task was created.
    Created,
    /// An existing task was updated (deletion is an update to `status=deleted`).
    Updated,
}

/// Payload for the `team.taskChanged` WebSocket event.
///
/// Pushed after a task is created or updated so the activity view can
/// upsert it by id in real time.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamTaskChangedPayload {
    pub team_id: String,
    pub task: TeamTaskResponse,
    pub change: TeamTaskChange,
}

// ---------------------------------------------------------------------------
// G2. Team skills (REQ-036) — catalog, membership skills, requests
// ---------------------------------------------------------------------------

/// Lifecycle status of a team skill request (`team_skill_requests.status`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TeamSkillRequestStatus {
    Pending,
    Approved,
    Rejected,
    Cancelled,
    Expired,
}

impl TeamSkillRequestStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Approved => "approved",
            Self::Rejected => "rejected",
            Self::Cancelled => "cancelled",
            Self::Expired => "expired",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "pending" => Self::Pending,
            "approved" => Self::Approved,
            "rejected" => Self::Rejected,
            "cancelled" => Self::Cancelled,
            "expired" => Self::Expired,
            _ => return None,
        })
    }
}

/// One member skill request (P5-1064 §9.5 `TeamSkillRequestResponse`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TeamSkillRequestResponse {
    pub id: String,
    pub team_id: String,
    pub requester_slot_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requester_name: Option<String>,
    /// Normalized bare skill names, sorted and deduplicated.
    pub skills: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub status: TeamSkillRequestStatus,
    pub created_at: TimestampMs,
    pub updated_at: TimestampMs,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_at: Option<TimestampMs>,
    /// `"user"` or `"lead"` when decided.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_by_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_by_slot_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_by_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied_skills: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub already_present_skills: Option<Vec<String>>,
}

/// Response returned by the `team_request_skills` MCP tool.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TeamSkillRequestCreatedResponse {
    pub request_id: String,
    pub status: TeamSkillRequestStatus,
    pub skills: Vec<String>,
    pub created_at: TimestampMs,
}

/// Response of `GET /api/teams/{id}/skill-requests` and
/// `team_list_skill_requests`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TeamSkillRequestListResponse {
    pub requests: Vec<TeamSkillRequestResponse>,
    pub pending_count: usize,
}

/// Body of `POST /api/teams/{id}/skill-requests/{request_id}/decision`.
#[derive(Debug, Clone, Deserialize)]
pub struct TeamSkillRequestDecisionRequest {
    /// `"approve"` or `"reject"`.
    pub decision: String,
    #[serde(default)]
    pub reason: Option<String>,
}

/// Response of `POST /api/teams/{id}/skill-requests/{request_id}/decision`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TeamSkillRequestDecisionResponse {
    pub request: TeamSkillRequestResponse,
    #[serde(default)]
    pub applied: Vec<String>,
    #[serde(default)]
    pub already_present: Vec<String>,
    #[serde(default)]
    pub member_skills: Vec<String>,
    #[serde(default)]
    pub assigned_skills: Vec<String>,
}

/// Kind of change carried by `team.skillRequestChanged`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TeamSkillRequestChange {
    Created,
    Decided,
    Cancelled,
}

/// Payload for the `team.skillRequestChanged` WebSocket event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TeamSkillRequestChangedPayload {
    pub team_id: String,
    pub request: TeamSkillRequestResponse,
    pub change: TeamSkillRequestChange,
}

/// Payload for the `team.agentSkillsChanged` WebSocket event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TeamAgentSkillsChangedPayload {
    pub team_id: String,
    pub slot_id: String,
    pub conversation_id: String,
    pub skills: Vec<String>,
    pub assigned_skills: Vec<String>,
    /// `"lead"`, `"user"` or `"member_request"`.
    pub actor_kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor_slot_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
}

/// One entry of the user's skill catalog exposed to the team UI/tools.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamSkillCatalogEntry {
    pub name: String,
    pub description: String,
    pub source: String,
    pub auto_inject: bool,
}

/// Response of `GET /api/teams/{id}/skills` (optional skill catalog).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamSkillCatalogResponse {
    pub skills: Vec<TeamSkillCatalogEntry>,
}

/// Body of `POST /api/teams/{id}/agent-skills`.
#[derive(Debug, Clone, Deserialize)]
pub struct SetAgentSkillsRequest {
    pub slot_id: String,
    #[serde(default)]
    pub add: Option<Vec<String>>,
    #[serde(default)]
    pub remove: Option<Vec<String>>,
}

/// Response of `POST /api/teams/{id}/agent-skills`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetAgentSkillsResponse {
    pub team_id: String,
    pub slot_id: String,
    pub conversation_id: String,
    pub skills: Vec<String>,
    pub assigned_skills: Vec<String>,
    #[serde(default)]
    pub added: Vec<String>,
    #[serde(default)]
    pub already_present: Vec<String>,
    #[serde(default)]
    pub removed: Vec<String>,
}

/// Body of `POST /api/teams/{id}/tasks/{task_id}/skills/remove`.
#[derive(Debug, Clone, Deserialize)]
pub struct RemoveTaskSkillRequest {
    pub skill: String,
}

/// Payload for the `team.mailboxChanged` WebSocket event.
///
/// Pushed after a message is written (`created`) or marked read (`read`) so
/// the activity view can upsert it by id and keep read badges accurate.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamMailboxChangedPayload {
    pub team_id: String,
    pub message: TeamMailboxMessageResponse,
    pub change: TeamMailboxChange,
}

// ---------------------------------------------------------------------------
// REQ-055: team long-running auto-continue (autonomy)
// ---------------------------------------------------------------------------

/// Budget limits shared by auto-continue and long-running mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamAutonomyBudget {
    pub max_turns: u32,
    pub max_wall_clock_hours: u32,
    pub max_no_progress: u32,
}

/// Client-preference keys for the team auto-continue settings
/// (`GET/PUT /api/settings/client`).
pub const TEAM_AUTONOMY_SETTING_ENABLED: &str = "team.autoContinue.enabled";
pub const TEAM_AUTONOMY_SETTING_MAX_TURNS: &str = "team.autoContinue.maxTurns";
pub const TEAM_AUTONOMY_SETTING_MAX_WALL_CLOCK_HOURS: &str = "team.autoContinue.maxWallClockHours";
pub const TEAM_AUTONOMY_SETTING_MAX_NO_PROGRESS: &str = "team.autoContinue.maxNoProgress";

impl TeamAutonomyBudget {
    pub const DEFAULT_MAX_TURNS: u32 = 50;
    pub const DEFAULT_MAX_WALL_CLOCK_HOURS: u32 = 4;
    pub const DEFAULT_MAX_NO_PROGRESS: u32 = 3;
    pub const MIN_MAX_TURNS: u32 = 1;
    pub const MAX_MAX_TURNS: u32 = 500;
    pub const MIN_MAX_WALL_CLOCK_HOURS: u32 = 1;
    pub const MAX_MAX_WALL_CLOCK_HOURS: u32 = 72;
    pub const MIN_MAX_NO_PROGRESS: u32 = 1;
    pub const MAX_MAX_NO_PROGRESS: u32 = 20;

    /// True when `key` is one of the four team auto-continue setting keys.
    pub fn is_setting_key(key: &str) -> bool {
        matches!(
            key,
            TEAM_AUTONOMY_SETTING_ENABLED
                | TEAM_AUTONOMY_SETTING_MAX_TURNS
                | TEAM_AUTONOMY_SETTING_MAX_WALL_CLOCK_HOURS
                | TEAM_AUTONOMY_SETTING_MAX_NO_PROGRESS
        )
    }

    /// Validate one non-null setting value for a recognized key. Returns a
    /// human-readable reason on failure (HTTP 400 from the settings route).
    pub fn validate_setting(key: &str, value: &serde_json::Value) -> Result<(), String> {
        match key {
            TEAM_AUTONOMY_SETTING_ENABLED => {
                if value.is_boolean() {
                    Ok(())
                } else {
                    Err(format!("{key} must be a boolean"))
                }
            }
            TEAM_AUTONOMY_SETTING_MAX_TURNS => validate_u32_range(key, value, Self::MIN_MAX_TURNS, Self::MAX_MAX_TURNS),
            TEAM_AUTONOMY_SETTING_MAX_WALL_CLOCK_HOURS => validate_u32_range(
                key,
                value,
                Self::MIN_MAX_WALL_CLOCK_HOURS,
                Self::MAX_MAX_WALL_CLOCK_HOURS,
            ),
            TEAM_AUTONOMY_SETTING_MAX_NO_PROGRESS => {
                validate_u32_range(key, value, Self::MIN_MAX_NO_PROGRESS, Self::MAX_MAX_NO_PROGRESS)
            }
            _ => Ok(()),
        }
    }

    /// Effective budget from stored client preferences. Missing or invalid
    /// values fall back to the documented defaults (writes are validated at the
    /// settings route, so this only salvages legacy/hand-edited rows).
    pub fn from_client_preferences(prefs: &std::collections::HashMap<String, serde_json::Value>) -> Self {
        Self {
            max_turns: prefs
                .get(TEAM_AUTONOMY_SETTING_MAX_TURNS)
                .and_then(|v| v.as_u64())
                .and_then(|n| u32::try_from(n).ok())
                .filter(|n| (Self::MIN_MAX_TURNS..=Self::MAX_MAX_TURNS).contains(n))
                .unwrap_or(Self::DEFAULT_MAX_TURNS),
            max_wall_clock_hours: prefs
                .get(TEAM_AUTONOMY_SETTING_MAX_WALL_CLOCK_HOURS)
                .and_then(|v| v.as_u64())
                .and_then(|n| u32::try_from(n).ok())
                .filter(|n| (Self::MIN_MAX_WALL_CLOCK_HOURS..=Self::MAX_MAX_WALL_CLOCK_HOURS).contains(n))
                .unwrap_or(Self::DEFAULT_MAX_WALL_CLOCK_HOURS),
            max_no_progress: prefs
                .get(TEAM_AUTONOMY_SETTING_MAX_NO_PROGRESS)
                .and_then(|v| v.as_u64())
                .and_then(|n| u32::try_from(n).ok())
                .filter(|n| (Self::MIN_MAX_NO_PROGRESS..=Self::MAX_MAX_NO_PROGRESS).contains(n))
                .unwrap_or(Self::DEFAULT_MAX_NO_PROGRESS),
        }
    }

    pub fn max_wall_clock_ms(self) -> i64 {
        i64::from(self.max_wall_clock_hours).saturating_mul(60 * 60 * 1000)
    }
}

/// Effective global auto-continue switch (default `true` when unset/invalid).
pub fn team_autonomy_enabled_from_preferences(prefs: &std::collections::HashMap<String, serde_json::Value>) -> bool {
    prefs
        .get(TEAM_AUTONOMY_SETTING_ENABLED)
        .and_then(|v| v.as_bool())
        .unwrap_or(true)
}

fn validate_u32_range(key: &str, value: &serde_json::Value, min: u32, max: u32) -> Result<(), String> {
    let Some(number) = value.as_u64() else {
        return Err(format!("{key} must be an integer between {min} and {max}"));
    };
    if number < u64::from(min) || number > u64::from(max) {
        return Err(format!("{key} must be between {min} and {max}"));
    }
    Ok(())
}

/// Pending user confirmation for enabling long-running mode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamAutonomyPendingLongRunning {
    pub request_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub requested_at: TimestampMs,
}

/// Why auto-continue stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AutonomyStopReason {
    GoalComplete,
    MaxTurns,
    MaxWallClock,
    NoProgress,
    ErrorTerminal,
    UserStop,
    UserCancel,
    LongRunningDeclined,
}

impl AutonomyStopReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::GoalComplete => "goal_complete",
            Self::MaxTurns => "max_turns",
            Self::MaxWallClock => "max_wall_clock",
            Self::NoProgress => "no_progress",
            Self::ErrorTerminal => "error_terminal",
            Self::UserStop => "user_stop",
            Self::UserCancel => "user_cancel",
            Self::LongRunningDeclined => "long_running_declined",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        Some(match raw {
            "goal_complete" => Self::GoalComplete,
            "max_turns" => Self::MaxTurns,
            "max_wall_clock" => Self::MaxWallClock,
            "no_progress" => Self::NoProgress,
            "error_terminal" => Self::ErrorTerminal,
            "user_stop" => Self::UserStop,
            "user_cancel" => Self::UserCancel,
            "long_running_declined" => Self::LongRunningDeclined,
            _ => return None,
        })
    }
}

/// Effective team autonomy state (API response and `autonomy.stateChanged`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamAutonomyStateResponse {
    pub team_id: String,
    /// Effective switch: team-level `enabled && global_enabled`.
    pub enabled: bool,
    /// Global auto-continue switch (`team.autoContinue.enabled`, default true).
    /// Lets clients tell "global feature off" apart from "team not opted in".
    #[serde(default)]
    pub global_enabled: bool,
    pub paused: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause_reason: Option<String>,
    pub long_running_mode: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_stop_reason: Option<AutonomyStopReason>,
    pub turns_used: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wall_clock_started_at: Option<TimestampMs>,
    pub no_progress_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_continue_at: Option<TimestampMs>,
    pub budget: TeamAutonomyBudget,
    /// Convenience shorthand for the pending request id (also present inside
    /// `pending_long_running_request`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_long_running_request: Option<TeamAutonomyPendingLongRunning>,
    pub updated_at: TimestampMs,
}

/// Body of `PATCH /api/teams/{id}/autonomy`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct UpdateTeamAutonomyRequest {
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub paused: Option<bool>,
}

/// Body of `POST /api/teams/{id}/autonomy/long-running/decision`.
#[derive(Debug, Clone, Deserialize)]
pub struct TeamAutonomyLongRunningDecisionRequest {
    pub request_id: String,
    pub approve: bool,
}

/// Payload for the `autonomy.continued` WebSocket event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamAutonomyContinuedPayload {
    pub team_id: String,
    pub conversation_id: String,
    pub slot_id: String,
    /// Turn id once known; `None` at scheduling time (the turn itself carries
    /// `origin = "auto_continue"` on `message.stream` / `turn.completed`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub turns_used: u32,
    pub max_turns: u32,
    pub long_running_mode: bool,
    pub continued_at: TimestampMs,
}

/// Payload for the `autonomy.stopped` WebSocket event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamAutonomyStoppedPayload {
    pub team_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation_id: Option<String>,
    pub reason: AutonomyStopReason,
    pub turns_used: u32,
    pub max_turns: u32,
    pub long_running_mode: bool,
    pub stopped_at: TimestampMs,
}

/// Payload for the `autonomy.longRunningRequested` WebSocket event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamAutonomyLongRunningRequestedPayload {
    pub team_id: String,
    pub conversation_id: String,
    pub request_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub requested_at: TimestampMs,
}

/// Payload for the `autonomy.stateChanged` WebSocket event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamAutonomyStateChangedPayload {
    pub team_id: String,
    pub state: TeamAutonomyStateResponse,
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // -- Unified team activity feed -------------------------------------------

    #[test]
    fn team_activity_item_serializes_with_kind_tag() {
        let item = TeamActivityItemResponse {
            kind: TeamActivityKind::Message,
            created_at: 1000,
            id: "m1".into(),
            message: Some(TeamMailboxMessageResponse {
                id: "m1".into(),
                team_id: "t1".into(),
                from_agent_id: "a".into(),
                to_agent_id: "b".into(),
                msg_type: "message".into(),
                content: "hi".into(),
                summary: None,
                files: vec![],
                read: false,
                created_at: 1000,
            }),
            task: None,
        };
        let v = serde_json::to_value(&item).unwrap();
        assert_eq!(v["kind"], "message");
        assert_eq!(v["id"], "m1");
        assert!(v.get("task").is_none() || v["task"].is_null());
    }

    #[test]
    fn team_activity_page_roundtrips() {
        let page = TeamActivityPageResponse {
            items: vec![],
            next_cursor: Some(TeamActivityCursor { ts: 42, id: "x".into() }),
            has_more: true,
        };
        let json = serde_json::to_string(&page).unwrap();
        let back: TeamActivityPageResponse = serde_json::from_str(&json).unwrap();
        assert!(back.has_more);
        assert_eq!(back.next_cursor.unwrap().ts, 42);
    }

    // -- A. Team management requests ------------------------------------------

    #[test]
    fn deserialize_create_team_request_full() {
        let raw = json!({
            "name": "Team Alpha",
            "agents": [
                {
                    "name": "Lead",
                    "role": "lead",
                    "model": "claude",
                    "assistant_id": "assistant-x"
                },
                {
                    "name": "Worker",
                    "role": "teammate",
                    "model": "claude",
                    "assistant_id": "assistant-y"
                }
            ]
        });
        let req: CreateTeamRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(req.name, "Team Alpha");
        assert_eq!(req.agents.len(), 2);
        assert_eq!(req.agents[0].name, "Lead");
        assert_eq!(req.agents[0].role, "lead");
        assert!(req.agents[0].backend.is_none());
        assert_eq!(req.agents[0].model, "claude");
        assert_eq!(req.agents[0].assistant_id.as_deref(), Some("assistant-x"));
        assert_eq!(req.agents[1].name, "Worker");
        assert_eq!(req.agents[1].assistant_id.as_deref(), Some("assistant-y"));
    }

    #[test]
    fn deserialize_create_team_request_from_assistants_field() {
        let raw = json!({
            "name": "Team Alpha",
            "assistants": [
                {
                    "name": "Lead",
                    "role": "lead",
                    "model": "claude",
                    "assistant_id": "assistant-x"
                }
            ]
        });
        let req: CreateTeamRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(req.name, "Team Alpha");
        assert_eq!(req.agents.len(), 1);
        assert_eq!(req.agents[0].name, "Lead");
        assert_eq!(req.agents[0].assistant_id.as_deref(), Some("assistant-x"));
        assert!(req.agents[0].backend.is_none());
    }

    #[test]
    fn deserialize_team_agent_input_with_conversation_id() {
        let raw = json!({
            "name": "Lead",
            "role": "lead",
            "model": "claude",
            "assistant_id": "assistant-x",
            "conversation_id": "existing-conv-123"
        });
        let input: TeamAgentInput = serde_json::from_value(raw).unwrap();
        assert_eq!(input.conversation_id.as_deref(), Some("existing-conv-123"));
    }

    #[test]
    fn deserialize_team_agent_input_rejects_legacy_custom_agent_id() {
        let raw = json!({
            "name": "Lead",
            "role": "lead",
            "backend": "acp",
            "model": "claude",
            "custom_agent_id": "assistant-legacy"
        });
        let result = serde_json::from_value::<TeamAgentInput>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_team_agent_input_conversation_id_defaults_to_none() {
        let raw = json!({
            "name": "Lead",
            "role": "lead",
            "model": "claude",
            "assistant_id": "assistant-x"
        });
        let input: TeamAgentInput = serde_json::from_value(raw).unwrap();
        assert!(input.conversation_id.is_none());
    }

    #[test]
    fn deserialize_team_agent_input_allows_missing_backend_when_assistant_id_present() {
        let raw = json!({
            "name": "Lead",
            "role": "lead",
            "model": "claude",
            "assistant_id": "assistant-x"
        });
        let input: TeamAgentInput = serde_json::from_value(raw).unwrap();
        assert!(input.backend.is_none());
        assert_eq!(input.assistant_id.as_deref(), Some("assistant-x"));
    }

    #[test]
    fn deserialize_team_agent_input_rejects_backend_field() {
        let raw = json!({
            "name": "Lead",
            "role": "lead",
            "backend": "acp",
            "model": "claude",
            "assistant_id": "assistant-x"
        });
        let result = serde_json::from_value::<TeamAgentInput>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_team_agent_input_requires_assistant_id() {
        let raw = json!({
            "name": "Lead",
            "role": "lead",
            "backend": "acp",
            "model": "claude"
        });
        let result = serde_json::from_value::<TeamAgentInput>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_create_team_request_empty_agents() {
        let raw = json!({ "name": "Empty", "agents": [] });
        let req: CreateTeamRequest = serde_json::from_value(raw).unwrap();
        assert!(req.agents.is_empty());
    }

    #[test]
    fn deserialize_create_team_request_missing_name() {
        let raw = json!({ "agents": [] });
        let result = serde_json::from_value::<CreateTeamRequest>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_create_team_request_missing_agents() {
        let raw = json!({ "name": "Team" });
        let result = serde_json::from_value::<CreateTeamRequest>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_rename_team_request() {
        let raw = json!({ "name": "New Name" });
        let req: RenameTeamRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(req.name, "New Name");
    }

    #[test]
    fn deserialize_rename_team_request_missing_name() {
        let raw = json!({});
        let result = serde_json::from_value::<RenameTeamRequest>(raw);
        assert!(result.is_err());
    }

    // -- B. Agent management requests -----------------------------------------

    #[test]
    fn deserialize_add_agent_request() {
        let raw = json!({
            "name": "Helper",
            "role": "teammate",
            "model": "claude",
            "assistant_id": "assistant-1"
        });
        let req: AddAgentRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(req.name, "Helper");
        assert_eq!(req.role, "teammate");
        assert!(req.backend.is_none());
        assert_eq!(req.model, "claude");
        assert_eq!(req.assistant_id.as_deref(), Some("assistant-1"));
    }

    #[test]
    fn deserialize_add_agent_request_rejects_custom_agent_id() {
        let raw = json!({
            "name": "Custom",
            "role": "teammate",
            "model": "claude",
            "custom_agent_id": "custom-1"
        });
        let result = serde_json::from_value::<AddAgentRequest>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_add_agent_request_with_assistant_id() {
        let raw = json!({
            "name": "Custom",
            "role": "teammate",
            "model": "claude",
            "assistant_id": "assistant-1"
        });
        let req: AddAgentRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(req.assistant_id.as_deref(), Some("assistant-1"));
    }

    #[test]
    fn deserialize_add_agent_request_from_assistant_field() {
        let raw = json!({
            "assistant": {
                "name": "Helper",
                "role": "teammate",
                "model": "claude",
                "assistant_id": "assistant-1"
            }
        });
        let req: AddAgentRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(req.name, "Helper");
        assert_eq!(req.role, "teammate");
        assert_eq!(req.model, "claude");
        assert_eq!(req.assistant_id.as_deref(), Some("assistant-1"));
        assert!(req.backend.is_none());
    }

    #[test]
    fn deserialize_add_agent_request_missing_name() {
        let raw = json!({
            "role": "teammate",
            "model": "claude",
            "assistant_id": "assistant-1"
        });
        let result = serde_json::from_value::<AddAgentRequest>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_add_agent_request_requires_assistant_id() {
        let raw = json!({ "name": "X", "role": "teammate", "model": "claude" });
        let result = serde_json::from_value::<AddAgentRequest>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_add_agent_request_allows_missing_backend_when_assistant_id_present() {
        let raw = json!({
            "name": "X",
            "role": "teammate",
            "model": "claude",
            "assistant_id": "assistant-1"
        });
        let req = serde_json::from_value::<AddAgentRequest>(raw).unwrap();
        assert!(req.backend.is_none());
        assert_eq!(req.assistant_id.as_deref(), Some("assistant-1"));
    }

    #[test]
    fn deserialize_add_agent_request_rejects_backend_field() {
        let raw = json!({
            "name": "X",
            "role": "teammate",
            "backend": "acp",
            "model": "claude",
            "assistant_id": "assistant-1"
        });
        let result = serde_json::from_value::<AddAgentRequest>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_rename_agent_request() {
        let raw = json!({ "name": "New Agent Name" });
        let req: RenameAgentRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(req.name, "New Agent Name");
    }

    #[test]
    fn deserialize_rename_agent_request_missing_name() {
        let raw = json!({});
        let result = serde_json::from_value::<RenameAgentRequest>(raw);
        assert!(result.is_err());
    }

    // -- C. Message & session requests ----------------------------------------

    #[test]
    fn deserialize_send_team_message_request() {
        let raw = json!({ "content": "Hello team!" });
        let req: SendTeamMessageRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(req.content, "Hello team!");
    }

    #[test]
    fn deserialize_send_team_message_request_missing_content() {
        let raw = json!({});
        let result = serde_json::from_value::<SendTeamMessageRequest>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_send_agent_message_request() {
        let raw = json!({ "content": "Do this task" });
        let req: SendAgentMessageRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(req.content, "Do this task");
    }

    #[test]
    fn deserialize_send_agent_message_request_missing_content() {
        let raw = json!({});
        let result = serde_json::from_value::<SendAgentMessageRequest>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_send_team_message_request_mentions_defaults_to_empty() {
        let absent: SendTeamMessageRequest = serde_json::from_value(json!({ "content": "hi" })).unwrap();
        assert!(absent.mentions.is_empty(), "absent mentions → empty (legacy clients)");
        // `null` is not coerced to empty: callers must omit the field or send [].
        assert!(
            serde_json::from_value::<SendTeamMessageRequest>(json!({ "content": "hi", "mentions": null })).is_err()
        );
        let explicit: SendTeamMessageRequest =
            serde_json::from_value(json!({ "content": "hi", "mentions": [] })).unwrap();
        assert!(explicit.mentions.is_empty());
        let present: SendTeamMessageRequest =
            serde_json::from_value(json!({ "content": "hi", "mentions": ["worker-1", "lead-1"] })).unwrap();
        assert_eq!(present.mentions, vec!["worker-1".to_owned(), "lead-1".to_owned()]);
        assert_eq!(present.content, "hi");
    }

    #[test]
    fn deserialize_send_agent_message_request_mentions_defaults_to_empty() {
        let absent: SendAgentMessageRequest = serde_json::from_value(json!({ "content": "hi" })).unwrap();
        assert!(absent.mentions.is_empty(), "absent mentions → empty (legacy clients)");
        let present: SendAgentMessageRequest =
            serde_json::from_value(json!({ "content": "hi", "mentions": ["worker-1"] })).unwrap();
        assert_eq!(present.mentions, vec!["worker-1".to_owned()]);
    }

    // -- D. Response DTOs -----------------------------------------------------

    #[test]
    fn serialize_team_agent_response_snake_case() {
        let agent = TeamAgentResponse {
            member_rules: None,
            slot_id: "slot-1".into(),
            assistant_name: "Lead Agent".into(),
            name: "Lead Agent".into(),
            role: "lead".into(),
            conversation_id: "conv-1".into(),
            assistant_backend: "acp".into(),
            backend: "acp".into(),
            icon: Some("/api/assets/logos/ai-major/claude.svg".into()),
            model: "claude".into(),
            assistant_id: Some("assistant-x".into()),
            status: Some("idle".into()),
            pending_confirmations: 2,
            context_reset: TeamContextResetCapability {
                supported: true,
                availability: TeamContextResetAvailability::Ready,
            },
        };
        let json = serde_json::to_value(&agent).unwrap();
        assert_eq!(json["slot_id"], "slot-1");
        assert_eq!(json["assistant_name"], "Lead Agent");
        assert_eq!(json["name"], "Lead Agent");
        assert_eq!(json["role"], "lead");
        assert_eq!(json["conversation_id"], "conv-1");
        assert_eq!(json["assistant_backend"], "acp");
        assert_eq!(json["backend"], "acp");
        assert_eq!(json["icon"], "/api/assets/logos/ai-major/claude.svg");
        assert_eq!(json["model"], "claude");
        assert_eq!(json["assistant_id"], "assistant-x");
        assert!(json.get("custom_agent_id").is_none());
        assert_eq!(json["status"], "idle");
        assert_eq!(json["pending_confirmations"], 2);
    }

    #[test]
    fn serialize_team_agent_response_optional_fields_omitted() {
        let agent = TeamAgentResponse {
            member_rules: None,
            slot_id: "slot-2".into(),
            assistant_name: "Worker".into(),
            name: "Worker".into(),
            role: "teammate".into(),
            conversation_id: "conv-2".into(),
            assistant_backend: "acp".into(),
            backend: "acp".into(),
            icon: None,
            model: "claude".into(),
            assistant_id: None,
            status: None,
            pending_confirmations: 0,
            context_reset: TeamContextResetCapability {
                supported: true,
                availability: TeamContextResetAvailability::Dormant,
            },
        };
        let json = serde_json::to_value(&agent).unwrap();
        assert!(json.get("icon").is_none());
        assert!(json.get("custom_agent_id").is_none());
        assert!(json.get("status").is_none());
    }

    #[test]
    fn serialize_team_response_snake_case() {
        let team = TeamResponse {
            id: "team-1".into(),
            name: "Alpha".into(),
            workspace: "/workspace/team-1".into(),
            assistants: vec![TeamAgentResponse {
                member_rules: None,
                slot_id: "slot-1".into(),
                assistant_name: "Lead".into(),
                name: "Lead".into(),
                role: "lead".into(),
                conversation_id: "conv-1".into(),
                assistant_backend: "acp".into(),
                backend: "acp".into(),
                icon: Some("/api/assets/logos/ai-major/claude.svg".into()),
                model: "claude".into(),
                assistant_id: Some("assistant-x".into()),
                status: None,
                pending_confirmations: 0,
                context_reset: TeamContextResetCapability {
                    supported: false,
                    availability: TeamContextResetAvailability::LeaderNotTargetable,
                },
            }],
            leader_assistant_id: Some("slot-1".into()),
            created_at: 1700000000000,
            updated_at: 1700001000000,
        };
        let json = serde_json::to_value(&team).unwrap();
        assert_eq!(json["id"], "team-1");
        assert_eq!(json["name"], "Alpha");
        assert_eq!(json["workspace"], "/workspace/team-1");
        assert_eq!(json["leader_assistant_id"], "slot-1");
        assert_eq!(json["created_at"], 1700000000000_i64);
        assert_eq!(json["updated_at"], 1700001000000_i64);
        assert_eq!(json["assistants"].as_array().unwrap().len(), 1);
        assert_eq!(json["assistants"][0]["slot_id"], "slot-1");
    }

    #[test]
    fn serialize_team_response_no_lead() {
        let team = TeamResponse {
            id: "team-2".into(),
            name: "Beta".into(),
            workspace: String::new(),
            assistants: vec![],
            leader_assistant_id: None,
            created_at: 1700000000000,
            updated_at: 1700000000000,
        };
        let json = serde_json::to_value(&team).unwrap();
        assert!(json.get("leader_assistant_id").is_none());
        assert!(json["assistants"].as_array().unwrap().is_empty());
    }

    // -- E. WebSocket event payloads ------------------------------------------

    #[test]
    fn serialize_team_agent_status_payload() {
        let payload = TeamAgentStatusPayload {
            team_id: "team-1".into(),
            slot_id: "slot-1".into(),
            status: "working".into(),
        };
        let json = serde_json::to_value(&payload).unwrap();
        assert_eq!(json["team_id"], "team-1");
        assert_eq!(json["slot_id"], "slot-1");
        assert_eq!(json["status"], "working");
    }

    #[test]
    fn serialize_team_agent_spawned_payload() {
        let payload = TeamAgentSpawnedPayload {
            team_id: "team-1".into(),
            assistant: TeamAgentResponse {
                member_rules: None,
                slot_id: "slot-3".into(),
                assistant_name: "Dynamic Worker".into(),
                name: "Dynamic Worker".into(),
                role: "teammate".into(),
                conversation_id: "conv-3".into(),
                assistant_backend: "claude".into(),
                backend: "claude".into(),
                icon: Some("/api/assets/logos/ai-major/claude.svg".into()),
                model: "opus".into(),
                assistant_id: None,
                status: Some("idle".into()),
                pending_confirmations: 0,
                context_reset: TeamContextResetCapability {
                    supported: true,
                    availability: TeamContextResetAvailability::Ready,
                },
            },
        };
        let json = serde_json::to_value(&payload).unwrap();
        assert_eq!(json["team_id"], "team-1");
        assert_eq!(json["assistant"]["slot_id"], "slot-3");
        assert_eq!(json["assistant"]["name"], "Dynamic Worker");
        assert_eq!(json["assistant"]["role"], "teammate");
        assert_eq!(json["assistant"]["status"], "idle");
    }

    #[test]
    fn serialize_team_agent_removed_payload() {
        let payload = TeamAgentRemovedPayload {
            team_id: "team-1".into(),
            slot_id: "slot-2".into(),
        };
        let json = serde_json::to_value(&payload).unwrap();
        assert_eq!(json["team_id"], "team-1");
        assert_eq!(json["slot_id"], "slot-2");
    }

    #[test]
    fn serialize_team_agent_renamed_payload() {
        let payload = TeamAgentRenamedPayload {
            team_id: "team-1".into(),
            slot_id: "slot-1".into(),
            name: "Renamed Agent".into(),
        };
        let json = serde_json::to_value(&payload).unwrap();
        assert_eq!(json["team_id"], "team-1");
        assert_eq!(json["slot_id"], "slot-1");
        assert_eq!(json["name"], "Renamed Agent");
    }

    // -- Roundtrip tests ------------------------------------------------------

    #[test]
    fn team_agent_response_roundtrip() {
        let agent = TeamAgentResponse {
            member_rules: None,
            slot_id: "slot-1".into(),
            assistant_name: "Agent".into(),
            name: "Agent".into(),
            role: "lead".into(),
            conversation_id: "conv-1".into(),
            assistant_backend: "acp".into(),
            backend: "acp".into(),
            icon: Some("/api/assets/logos/ai-major/claude.svg".into()),
            model: "claude".into(),
            assistant_id: Some("custom-1".into()),
            status: Some("working".into()),
            pending_confirmations: 1,
            context_reset: TeamContextResetCapability {
                supported: false,
                availability: TeamContextResetAvailability::LeaderNotTargetable,
            },
        };
        let json = serde_json::to_string(&agent).unwrap();
        let parsed: TeamAgentResponse = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, agent);
    }

    #[test]
    fn team_response_roundtrip() {
        let team = TeamResponse {
            id: "team-1".into(),
            name: "Alpha".into(),
            workspace: "/workspace/team-1".into(),
            assistants: vec![
                TeamAgentResponse {
                    member_rules: None,
                    slot_id: "s1".into(),
                    assistant_name: "Lead".into(),
                    name: "Lead".into(),
                    role: "lead".into(),
                    conversation_id: "c1".into(),
                    assistant_backend: "acp".into(),
                    backend: "acp".into(),
                    icon: None,
                    model: "claude".into(),
                    assistant_id: None,
                    status: None,
                    pending_confirmations: 0,
                    context_reset: TeamContextResetCapability {
                        supported: false,
                        availability: TeamContextResetAvailability::LeaderNotTargetable,
                    },
                },
                TeamAgentResponse {
                    member_rules: None,
                    slot_id: "s2".into(),
                    assistant_name: "Worker".into(),
                    name: "Worker".into(),
                    role: "teammate".into(),
                    conversation_id: "c2".into(),
                    assistant_backend: "acp".into(),
                    backend: "acp".into(),
                    icon: Some("/api/assets/logos/tools/coding/codex.svg".into()),
                    model: "claude".into(),
                    assistant_id: Some("x".into()),
                    status: Some("idle".into()),
                    pending_confirmations: 3,
                    context_reset: TeamContextResetCapability {
                        supported: true,
                        availability: TeamContextResetAvailability::Ready,
                    },
                },
            ],
            leader_assistant_id: Some("s1".into()),
            created_at: 1000,
            updated_at: 2000,
        };
        let json = serde_json::to_string(&team).unwrap();
        let parsed: TeamResponse = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, team);
    }

    #[test]
    fn team_agent_status_payload_roundtrip() {
        let payload = TeamAgentStatusPayload {
            team_id: "t1".into(),
            slot_id: "s1".into(),
            status: "thinking".into(),
        };
        let json = serde_json::to_string(&payload).unwrap();
        let parsed: TeamAgentStatusPayload = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, payload);
    }

    #[test]
    fn team_agent_spawned_payload_roundtrip() {
        let payload = TeamAgentSpawnedPayload {
            team_id: "t1".into(),
            assistant: TeamAgentResponse {
                member_rules: None,
                slot_id: "s3".into(),
                assistant_name: "New".into(),
                name: "New".into(),
                role: "teammate".into(),
                conversation_id: "c3".into(),
                assistant_backend: "claude".into(),
                backend: "claude".into(),
                icon: None,
                model: "sonnet".into(),
                assistant_id: None,
                status: None,
                pending_confirmations: 0,
                context_reset: TeamContextResetCapability {
                    supported: true,
                    availability: TeamContextResetAvailability::Dormant,
                },
            },
        };
        let json = serde_json::to_string(&payload).unwrap();
        let parsed: TeamAgentSpawnedPayload = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, payload);
    }

    #[test]
    fn context_reset_outcome_and_notice_use_the_final_wire_contract() {
        let outcome = TeamContextResetResponse {
            reset_status: TeamContextResetStatus::Completed,
            runtime_status: TeamContextResetRuntimeStatus::Failed,
            preserved_unread_count: 3,
        };
        assert_eq!(
            serde_json::to_value(outcome).unwrap(),
            json!({
                "reset_status": "completed",
                "runtime_status": "failed",
                "preserved_unread_count": 3,
            })
        );

        let notice = TeamContextResetNotice {
            kind: "context_reset".into(),
            member_name: "Writer".into(),
            runtime_status: TeamContextResetRuntimeStatus::Ready,
        };
        assert_eq!(
            serde_json::to_value(notice).unwrap(),
            json!({
                "kind": "context_reset",
                "member_name": "Writer",
                "runtime_status": "ready",
            })
        );
    }

    #[test]
    fn team_long_run_guidance_notice_serde_matches_frontend_shape() {
        let budget = TeamAutonomyBudget {
            max_turns: 50,
            max_wall_clock_hours: 4,
            max_no_progress: 3,
        };
        let approved = TeamLongRunGuidanceNotice::approved(1_798_108_500_000, budget);
        assert_eq!(
            serde_json::to_value(&approved).unwrap(),
            json!({
                "kind": "long_running_guidance",
                "decision": "approved",
                "budget": { "max_turns": 50, "max_wall_clock_hours": 4, "max_no_progress": 3 },
                "decided_at": 1_798_108_500_000_i64,
                "deadline_at": 1_798_108_500_000_i64 + 4 * 3_600_000,
            })
        );
        let roundtrip: TeamLongRunGuidanceNotice =
            serde_json::from_value(serde_json::to_value(&approved).unwrap()).unwrap();
        assert_eq!(roundtrip, approved);

        let declined = TeamLongRunGuidanceNotice::declined(1_798_108_500_000);
        assert_eq!(
            serde_json::to_value(&declined).unwrap(),
            json!({
                "kind": "long_running_guidance",
                "decision": "declined",
                "decided_at": 1_798_108_500_000_i64,
            })
        );
        assert!(serde_json::to_value(&declined).unwrap().get("budget").is_none());
        assert!(serde_json::to_value(&declined).unwrap().get("deadline_at").is_none());

        // Saturating deadline arithmetic never panics at the extremes.
        let zero_hours = TeamAutonomyBudget {
            max_turns: 1,
            max_wall_clock_hours: 0,
            max_no_progress: 1,
        };
        let zero = TeamLongRunGuidanceNotice::approved(1_000, zero_hours);
        assert_eq!(zero.deadline_at, Some(1_000));
        let extreme = TeamLongRunGuidanceNotice::approved(i64::MAX, budget);
        assert_eq!(extreme.deadline_at, Some(i64::MAX));
    }

    #[test]
    fn team_agent_removed_payload_roundtrip() {
        let payload = TeamAgentRemovedPayload {
            team_id: "t1".into(),
            slot_id: "s2".into(),
        };
        let json = serde_json::to_string(&payload).unwrap();
        let parsed: TeamAgentRemovedPayload = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, payload);
    }

    #[test]
    fn team_agent_renamed_payload_roundtrip() {
        let payload = TeamAgentRenamedPayload {
            team_id: "t1".into(),
            slot_id: "s1".into(),
            name: "Renamed".into(),
        };
        let json = serde_json::to_string(&payload).unwrap();
        let parsed: TeamAgentRenamedPayload = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, payload);
    }

    // -- Deserialize from snake_case JSON (matching Rust field names) -----------

    #[test]
    fn deserialize_team_agent_response_from_snake_case() {
        let raw = json!({
            "slot_id": "s1",
            "name": "Agent",
            "role": "lead",
            "conversation_id": "c1",
            "backend": "acp",
            "model": "claude",
            "custom_agent_id": "cust-1",
            "status": "idle",
            "context_reset": {
                "supported": false,
                "availability": "leader_not_targetable"
            }
        });
        let agent: TeamAgentResponse = serde_json::from_value(raw).unwrap();
        assert_eq!(agent.slot_id, "s1");
        assert_eq!(agent.conversation_id, "c1");
        assert_eq!(agent.assistant_id.as_deref(), Some("cust-1"));
        assert_eq!(agent.status.as_deref(), Some("idle"));
        assert_eq!(agent.pending_confirmations, 0);
        assert_eq!(
            agent.context_reset,
            TeamContextResetCapability {
                supported: false,
                availability: TeamContextResetAvailability::LeaderNotTargetable,
            }
        );
    }

    #[test]
    fn deserialize_team_response_from_snake_case() {
        let raw = json!({
            "id": "team-1",
            "name": "Alpha",
            "agents": [],
            "lead_agent_id": "s1",
            "created_at": 1000,
            "updated_at": 2000
        });
        let team: TeamResponse = serde_json::from_value(raw).unwrap();
        assert_eq!(team.id, "team-1");
        assert!(team.assistants.is_empty());
        assert_eq!(team.leader_assistant_id.as_deref(), Some("s1"));
        assert_eq!(team.created_at, 1000);
    }

    // -- F. TeamSessionStatus / TeamSessionPhase serde roundtrip -----------------

    fn assert_session_status_roundtrip(status: TeamSessionStatus, wire: &str) {
        let json = serde_json::to_value(&status).unwrap();
        assert_eq!(json, serde_json::Value::String(wire.into()));
        let parsed: TeamSessionStatus = serde_json::from_value(json).unwrap();
        assert_eq!(parsed, status);
    }

    fn assert_session_phase_roundtrip(phase: TeamSessionPhase, wire: &str) {
        let json = serde_json::to_value(&phase).unwrap();
        assert_eq!(json, serde_json::Value::String(wire.into()));
        let parsed: TeamSessionPhase = serde_json::from_value(json).unwrap();
        assert_eq!(parsed, phase);
    }

    #[test]
    fn team_session_status_roundtrips() {
        assert_session_status_roundtrip(TeamSessionStatus::Starting, "starting");
        assert_session_status_roundtrip(TeamSessionStatus::Ready, "ready");
        assert_session_status_roundtrip(TeamSessionStatus::Failed, "failed");
        assert_session_status_roundtrip(TeamSessionStatus::Stopped, "stopped");
    }

    #[test]
    fn team_session_phase_roundtrips() {
        assert_session_phase_roundtrip(TeamSessionPhase::LoadingTeam, "loading_team");
        assert_session_phase_roundtrip(TeamSessionPhase::StartingBridge, "starting_bridge");
        assert_session_phase_roundtrip(TeamSessionPhase::AttachingAgents, "attaching_agents");
        assert_session_phase_roundtrip(TeamSessionPhase::Recovering, "recovering");
    }

    // -- G. TeamSessionStatusPayload & TeammateMessagePayload --------------------

    #[test]
    fn serialize_team_session_status_payload_all_fields_present() {
        let payload = TeamSessionStatusPayload {
            team_id: "team-1".into(),
            status: TeamSessionStatus::Ready,
            phase: Some(TeamSessionPhase::Recovering),
            server_count: Some(7),
            error: Some("boom".into()),
        };
        let json = serde_json::to_value(&payload).unwrap();
        assert_eq!(json["team_id"], "team-1");
        assert_eq!(json["status"], "ready");
        assert_eq!(json["phase"], "recovering");
        assert_eq!(json["server_count"], 7);
        assert_eq!(json["error"], "boom");
    }

    #[test]
    fn serialize_team_session_status_payload_optional_fields_omitted() {
        let payload = TeamSessionStatusPayload {
            team_id: "team-1".into(),
            status: TeamSessionStatus::Starting,
            phase: None,
            server_count: None,
            error: None,
        };
        let json = serde_json::to_value(&payload).unwrap();
        assert_eq!(json["team_id"], "team-1");
        assert_eq!(json["status"], "starting");
        assert!(json.get("phase").is_none());
        assert!(json.get("server_count").is_none());
        assert!(json.get("error").is_none());
    }

    #[test]
    fn serialize_teammate_message_payload_all_fields_present() {
        let payload = TeammateMessagePayload {
            conversation_id: "conv-9".into(),
            content: "ping".into(),
            from_slot_id: "slot-1".into(),
            from_name: "Lead".into(),
        };
        let json = serde_json::to_value(&payload).unwrap();
        assert_eq!(json["conversation_id"], "conv-9");
        assert_eq!(json["content"], "ping");
        assert_eq!(json["from_slot_id"], "slot-1");
        assert_eq!(json["from_name"], "Lead");
    }

    fn active_slot_work() -> TeamSlotWorkPayload {
        TeamSlotWorkPayload {
            slot_id: "lead-1".into(),
            role: TeamRunTargetRole::Lead,
            state: TeamSlotWorkState::Running,
            queued_foreground_count: 2,
            queued_background_count: 1,
            active_turn_id: Some("turn-1".into()),
            active_turn_started_at_ms: Some(10),
            active_turn_elapsed_ms: Some(25),
            active_turn_slow: Some(false),
            active_turn_slow_threshold_ms: Some(600_000),
            blocked_reason: None,
            team_run_id: Some("run-1".into()),
        }
    }

    fn active_run_payload() -> TeamRunPayload {
        TeamRunPayload {
            team_id: "team-1".into(),
            team_run_id: "run-1".into(),
            source: TeamRunSource::UserMessage,
            has_user_intervention: true,
            target_slot_id: "lead-1".into(),
            target_role: TeamRunTargetRole::Lead,
            status: TeamRunStatus::Running,
            queued_intent_count: 2,
            starting_batch_count: 0,
            running_batch_count: 1,
            active_enqueue_lease_count: 0,
            slot_work: vec![active_slot_work()],
        }
    }

    #[test]
    fn team_run_source_serializes_snake_case() {
        assert_eq!(
            serde_json::to_value(TeamRunSource::UserMessage).unwrap(),
            serde_json::json!("user_message")
        );
    }

    #[test]
    fn team_slot_work_payload_serializes_authoritative_coordinator_state() {
        assert_eq!(
            serde_json::to_value(active_slot_work()).unwrap(),
            serde_json::json!({
                "slot_id": "lead-1",
                "role": "lead",
                "state": "running",
                "queued_foreground_count": 2,
                "queued_background_count": 1,
                "active_turn_id": "turn-1",
                "active_turn_started_at_ms": 10,
                "active_turn_elapsed_ms": 25,
                "active_turn_slow": false,
                "active_turn_slow_threshold_ms": 600000,
                "blocked_reason": null,
                "team_run_id": "run-1"
            })
        );
    }

    #[test]
    fn team_run_payload_serializes_authoritative_work_counts() {
        let value = serde_json::to_value(active_run_payload()).unwrap();
        assert_eq!(value["queued_intent_count"], 2);
        assert_eq!(value["running_batch_count"], 1);
        assert_eq!(value["slot_work"][0]["state"], "running");
        assert!(value.get("content").is_none());
    }

    #[test]
    fn team_run_ack_embeds_the_complete_run_snapshot() {
        let ack = TeamRunAckResponse {
            enqueue_status: TeamMessageEnqueueStatus::Queued,
            message_id: "message-1".into(),
            run: active_run_payload(),
        };

        let value = serde_json::to_value(ack).unwrap();
        assert_eq!(value["enqueue_status"], "queued");
        assert_eq!(value["message_id"], "message-1");
        assert_eq!(value["run"]["team_run_id"], "run-1");
        assert_eq!(value["run"]["slot_work"][0]["active_turn_id"], "turn-1");
    }

    #[test]
    fn team_run_state_response_keeps_global_slot_work_without_active_run() {
        let value = serde_json::to_value(TeamRunStateResponse {
            session_generation: Some("generation-1".into()),
            active_run: None,
            slot_work: vec![active_slot_work()],
        })
        .unwrap();

        assert_eq!(value["session_generation"], "generation-1");
        assert!(value["active_run"].is_null());
        assert_eq!(value["slot_work"][0]["slot_id"], "lead-1");
    }

    #[test]
    fn team_slot_work_block_reasons_serialize_snake_case() {
        assert_eq!(
            serde_json::to_value(TeamSlotBlockedReason::RuntimeStarting).unwrap(),
            serde_json::json!("runtime_starting")
        );
        assert_eq!(
            serde_json::to_value(TeamSlotBlockedReason::SessionStopped).unwrap(),
            serde_json::json!("session_stopped")
        );
    }

    #[test]
    fn team_send_message_queued_response_serializes_authoritative_target() {
        let response = TeamSendMessageQueuedResponse {
            started: None,
            active_turn_id: None,
            started_at_ms: None,
            skills_applied: None,
            team_run_id: Some("run-1".into()),
            message_id: None,
            task_id: None,
            steered: false,
            target: active_slot_work(),
        };
        let value = serde_json::to_value(response).unwrap();

        assert_eq!(value["team_run_id"], "run-1");
        assert_eq!(value["steered"], false, "a normal delivery is not steered");
        assert!(
            value.get("message_id").is_none(),
            "absent correlation ids must not serialize as null"
        );
        assert!(value.get("task_id").is_none());
        assert_eq!(value["target"]["state"], "running");
        assert_eq!(value["target"]["queued_foreground_count"], 2);
    }

    #[test]
    fn team_session_binding_decodes_persisted_extra_contract() {
        let extra = serde_json::json!({
            "teamId": "team-1",
            "slot_id": "lead-1",
            "role": "lead",
            "backend": "claude",
            "session_mode": "full_auto",
            "current_model_id": "opus",
            "team_mcp_stdio_config": {
                "team_id": "team-1",
                "port": 4242,
                "token": "token",
                "slot_id": "lead-1",
                "binary_path": "/tmp/aioncore"
            }
        });

        let binding = TeamSessionBinding::from_extra_value(&extra).unwrap().unwrap();

        assert_eq!(binding.team_id, "team-1");
        assert_eq!(binding.slot_id.as_deref(), Some("lead-1"));
        assert_eq!(binding.role.as_deref(), Some("lead"));
        assert_eq!(binding.runtime_seed.backend.as_deref(), Some("claude"));
        assert_eq!(binding.runtime_seed.session_mode.as_deref(), Some("full_auto"));
        assert_eq!(binding.runtime_seed.current_model_id.as_deref(), Some("opus"));
        let mcp = binding.mcp.unwrap();
        assert_eq!(mcp.stdio.team_id, "team-1");
        assert_eq!(mcp.stdio.slot_id, "lead-1");
    }

    #[test]
    fn team_session_binding_ignores_missing_or_blank_team_marker() {
        assert!(
            TeamSessionBinding::from_extra_value(&serde_json::json!({}))
                .unwrap()
                .is_none()
        );
        assert!(
            TeamSessionBinding::from_extra_value(&serde_json::json!({"teamId": "  "}))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn team_session_binding_marker_reader_extracts_team_id_only() {
        let extra = r#"{"teamId":"team-9","team_mcp_stdio_config":{"invalid":true}}"#;
        assert_eq!(
            TeamSessionBinding::team_id_marker_from_extra_str(extra).as_deref(),
            Some("team-9")
        );
    }

    #[test]
    fn team_agent_runtime_status_dormant_serializes_snake_case() {
        assert_eq!(
            serde_json::to_value(TeamAgentRuntimeStatus::Dormant).unwrap(),
            json!("dormant")
        );
        let parsed: TeamAgentRuntimeStatus = serde_json::from_value(json!("dormant")).unwrap();
        assert_eq!(parsed, TeamAgentRuntimeStatus::Dormant);
    }

    #[test]
    fn interrupt_request_defaults_to_retaining_the_existing_queue() {
        let request: InterruptTeamAgentRequest = serde_json::from_value(json!({
            "message": "corrected requirement"
        }))
        .unwrap();
        assert_eq!(request.queued_policy, TeamQueuedPolicy::Retain);
        assert!(request.files.is_none());
        assert!(request.reason.is_none());
    }

    // -- G. Team activity read DTOs & events ----------------------------------

    #[test]
    fn team_mailbox_message_response_field_names_and_roundtrip() {
        let resp = TeamMailboxMessageResponse {
            id: "m1".into(),
            team_id: "t1".into(),
            from_agent_id: "a2".into(),
            to_agent_id: "a1".into(),
            msg_type: "message".into(),
            content: "hello".into(),
            summary: Some("hi".into()),
            files: vec!["/tmp/a.txt".into()],
            read: false,
            created_at: 1000,
        };
        let value = serde_json::to_value(&resp).unwrap();
        assert_eq!(value["id"], json!("m1"));
        assert_eq!(value["team_id"], json!("t1"));
        assert_eq!(value["from_agent_id"], json!("a2"));
        assert_eq!(value["to_agent_id"], json!("a1"));
        assert_eq!(value["msg_type"], json!("message"));
        assert_eq!(value["summary"], json!("hi"));
        assert_eq!(value["files"], json!(["/tmp/a.txt"]));
        assert_eq!(value["read"], json!(false));
        assert_eq!(value["created_at"], json!(1000));
        let restored: TeamMailboxMessageResponse = serde_json::from_value(value).unwrap();
        assert_eq!(restored, resp);
    }

    #[test]
    fn team_task_response_field_names_and_roundtrip_no_metadata() {
        let resp = TeamTaskResponse {
            id: "tk1".into(),
            team_id: "t1".into(),
            subject: "Build".into(),
            description: None,
            status: "in_progress".into(),
            owner: Some("a1".into()),
            blocked_by: vec!["tk0".into()],
            blocks: vec!["tk2".into()],
            skills: vec!["cron".into()],
            created_at: 1,
            updated_at: 2,
        };
        let value = serde_json::to_value(&resp).unwrap();
        assert_eq!(value["status"], json!("in_progress"));
        assert_eq!(value["blocked_by"], json!(["tk0"]));
        assert_eq!(value["blocks"], json!(["tk2"]));
        assert_eq!(value["skills"], json!(["cron"]));
        assert!(value.get("metadata").is_none(), "metadata must not be exposed");
        let restored: TeamTaskResponse = serde_json::from_value(value).unwrap();
        assert_eq!(restored, resp);
    }

    #[test]
    fn team_mailbox_change_serializes_snake_case() {
        assert_eq!(
            serde_json::to_value(TeamMailboxChange::Created).unwrap(),
            json!("created")
        );
        assert_eq!(serde_json::to_value(TeamMailboxChange::Read).unwrap(), json!("read"));
        let parsed: TeamMailboxChange = serde_json::from_value(json!("read")).unwrap();
        assert_eq!(parsed, TeamMailboxChange::Read);
    }

    #[test]
    fn team_task_change_serializes_snake_case() {
        assert_eq!(serde_json::to_value(TeamTaskChange::Created).unwrap(), json!("created"));
        assert_eq!(serde_json::to_value(TeamTaskChange::Updated).unwrap(), json!("updated"));
        let parsed: TeamTaskChange = serde_json::from_value(json!("updated")).unwrap();
        assert_eq!(parsed, TeamTaskChange::Updated);
    }

    #[test]
    fn team_task_changed_payload_shape() {
        let payload = TeamTaskChangedPayload {
            team_id: "t1".into(),
            task: TeamTaskResponse {
                id: "tk1".into(),
                team_id: "t1".into(),
                subject: "Build".into(),
                description: None,
                status: "pending".into(),
                owner: None,
                blocked_by: vec![],
                blocks: vec![],
                skills: vec![],
                created_at: 1,
                updated_at: 1,
            },
            change: TeamTaskChange::Created,
        };
        let value = serde_json::to_value(&payload).unwrap();
        assert_eq!(value["team_id"], json!("t1"));
        assert_eq!(value["change"], json!("created"));
        assert_eq!(value["task"]["id"], json!("tk1"));
        let restored: TeamTaskChangedPayload = serde_json::from_value(value).unwrap();
        assert_eq!(restored, payload);
    }

    #[test]
    fn team_skill_request_response_serializes_snake_case_and_omits_empty_fields() {
        let resp = TeamSkillRequestResponse {
            id: "req-1".into(),
            team_id: "t1".into(),
            requester_slot_id: "worker-1".into(),
            requester_name: Some("Worker".into()),
            skills: vec!["cron".into(), "pdf".into()],
            reason: None,
            status: TeamSkillRequestStatus::Pending,
            created_at: 100,
            updated_at: 100,
            decided_at: None,
            decided_by_kind: None,
            decided_by_slot_id: None,
            decided_by_name: None,
            decision_reason: None,
            applied_skills: None,
            already_present_skills: None,
        };
        let value = serde_json::to_value(&resp).unwrap();
        assert_eq!(value["status"], json!("pending"));
        assert_eq!(value["skills"], json!(["cron", "pdf"]));
        assert!(value.get("reason").is_none());
        assert!(value.get("decided_at").is_none());
        let restored: TeamSkillRequestResponse = serde_json::from_value(value).unwrap();
        assert_eq!(restored, resp);

        assert_eq!(
            serde_json::to_value(TeamSkillRequestChange::Cancelled).unwrap(),
            json!("cancelled")
        );
        let changed = TeamSkillRequestChangedPayload {
            team_id: "t1".into(),
            request: resp,
            change: TeamSkillRequestChange::Decided,
        };
        let value = serde_json::to_value(&changed).unwrap();
        assert_eq!(value["change"], json!("decided"));
        assert_eq!(value["request"]["id"], json!("req-1"));
    }

    #[test]
    fn team_skill_request_status_roundtrip() {
        for status in [
            TeamSkillRequestStatus::Pending,
            TeamSkillRequestStatus::Approved,
            TeamSkillRequestStatus::Rejected,
            TeamSkillRequestStatus::Cancelled,
            TeamSkillRequestStatus::Expired,
        ] {
            assert_eq!(TeamSkillRequestStatus::parse(status.as_str()), Some(status));
        }
        assert_eq!(TeamSkillRequestStatus::parse("unknown"), None);
    }

    #[test]
    fn team_autonomy_budget_defaults_and_settings_validation() {
        use std::collections::HashMap;
        let defaults = TeamAutonomyBudget::from_client_preferences(&HashMap::new());
        assert_eq!(defaults.max_turns, 50);
        assert_eq!(defaults.max_wall_clock_hours, 4);
        assert_eq!(defaults.max_no_progress, 3);
        assert_eq!(defaults.max_wall_clock_ms(), 4 * 60 * 60 * 1000);
        assert!(team_autonomy_enabled_from_preferences(&HashMap::new()));

        assert!(TeamAutonomyBudget::validate_setting("team.autoContinue.enabled", &json!(true)).is_ok());
        assert!(TeamAutonomyBudget::validate_setting("team.autoContinue.enabled", &json!("yes")).is_err());
        assert!(TeamAutonomyBudget::validate_setting("team.autoContinue.maxTurns", &json!(1)).is_ok());
        assert!(TeamAutonomyBudget::validate_setting("team.autoContinue.maxTurns", &json!(500)).is_ok());
        assert!(TeamAutonomyBudget::validate_setting("team.autoContinue.maxTurns", &json!(0)).is_err());
        assert!(TeamAutonomyBudget::validate_setting("team.autoContinue.maxTurns", &json!(501)).is_err());
        assert!(TeamAutonomyBudget::validate_setting("team.autoContinue.maxTurns", &json!(1.5)).is_err());
        assert!(TeamAutonomyBudget::validate_setting("team.autoContinue.maxWallClockHours", &json!(72)).is_ok());
        assert!(TeamAutonomyBudget::validate_setting("team.autoContinue.maxWallClockHours", &json!(73)).is_err());
        assert!(TeamAutonomyBudget::validate_setting("team.autoContinue.maxNoProgress", &json!(20)).is_ok());
        assert!(TeamAutonomyBudget::validate_setting("team.autoContinue.maxNoProgress", &json!(21)).is_err());
        assert!(TeamAutonomyBudget::validate_setting("other.key", &json!(null)).is_ok());

        let mut prefs = HashMap::new();
        prefs.insert(TEAM_AUTONOMY_SETTING_ENABLED.to_owned(), json!(false));
        prefs.insert(TEAM_AUTONOMY_SETTING_MAX_TURNS.to_owned(), json!(7));
        prefs.insert(TEAM_AUTONOMY_SETTING_MAX_WALL_CLOCK_HOURS.to_owned(), json!(9));
        prefs.insert(TEAM_AUTONOMY_SETTING_MAX_NO_PROGRESS.to_owned(), json!(2));
        let parsed = TeamAutonomyBudget::from_client_preferences(&prefs);
        assert_eq!(parsed.max_turns, 7);
        assert_eq!(parsed.max_wall_clock_hours, 9);
        assert_eq!(parsed.max_no_progress, 2);
        assert!(!team_autonomy_enabled_from_preferences(&prefs));

        // Out-of-range stored values fall back to defaults.
        prefs.insert(TEAM_AUTONOMY_SETTING_MAX_TURNS.to_owned(), json!(0));
        assert_eq!(TeamAutonomyBudget::from_client_preferences(&prefs).max_turns, 50);
    }

    #[test]
    fn autonomy_stop_reason_roundtrips_and_serializes_snake_case() {
        for reason in [
            AutonomyStopReason::GoalComplete,
            AutonomyStopReason::MaxTurns,
            AutonomyStopReason::MaxWallClock,
            AutonomyStopReason::NoProgress,
            AutonomyStopReason::ErrorTerminal,
            AutonomyStopReason::UserStop,
            AutonomyStopReason::UserCancel,
            AutonomyStopReason::LongRunningDeclined,
        ] {
            assert_eq!(AutonomyStopReason::parse(reason.as_str()), Some(reason));
            let wire = serde_json::to_value(reason).unwrap();
            assert_eq!(wire, json!(reason.as_str()));
        }
        assert_eq!(AutonomyStopReason::parse("bogus"), None);
    }

    #[test]
    fn team_agent_skills_changed_payload_shape() {
        let payload = TeamAgentSkillsChangedPayload {
            team_id: "t1".into(),
            slot_id: "worker-1".into(),
            conversation_id: "conv-1".into(),
            skills: vec!["cron".into()],
            assigned_skills: vec!["cron".into()],
            actor_kind: "lead".into(),
            actor_slot_id: Some("lead-1".into()),
            request_id: None,
        };
        let value = serde_json::to_value(&payload).unwrap();
        assert_eq!(value["team_id"], json!("t1"));
        assert_eq!(value["actor_kind"], json!("lead"));
        assert_eq!(value["actor_slot_id"], json!("lead-1"));
        assert!(value.get("request_id").is_none());
    }

    #[test]
    fn team_mailbox_changed_payload_shape() {
        let payload = TeamMailboxChangedPayload {
            team_id: "t1".into(),
            message: TeamMailboxMessageResponse {
                id: "m1".into(),
                team_id: "t1".into(),
                from_agent_id: "a2".into(),
                to_agent_id: "a1".into(),
                msg_type: "message".into(),
                content: "hi".into(),
                summary: None,
                files: vec![],
                read: true,
                created_at: 1,
            },
            change: TeamMailboxChange::Read,
        };
        let value = serde_json::to_value(&payload).unwrap();
        assert_eq!(value["team_id"], json!("t1"));
        assert_eq!(value["change"], json!("read"));
        assert_eq!(value["message"]["id"], json!("m1"));
        assert_eq!(value["message"]["read"], json!(true));
        let restored: TeamMailboxChangedPayload = serde_json::from_value(value).unwrap();
        assert_eq!(restored, payload);
    }
    #[test]
    fn team_assistant_rules_updated_payload_serializes_member_status() {
        assert_eq!(TEAM_ASSISTANT_RULES_UPDATED_EVENT, "team.assistantRulesUpdated");
        let payload = TeamAssistantRulesUpdatedPayload {
            team_id: "team-1".into(),
            assistant_id: "assistant-9".into(),
            updated_at: 42,
            members: vec![AssistantRulesMemberStatus {
                slot_id: "slot-1".into(),
                conversation_id: "conv-1".into(),
                status: "pending_next_turn".into(),
            }],
        };
        let value = serde_json::to_value(&payload).unwrap();
        assert_eq!(value["team_id"], "team-1");
        assert_eq!(value["assistant_id"], "assistant-9");
        assert_eq!(value["members"][0]["slot_id"], "slot-1");
        assert_eq!(value["members"][0]["conversation_id"], "conv-1");
        assert_eq!(value["members"][0]["status"], "pending_next_turn");
    }
}
