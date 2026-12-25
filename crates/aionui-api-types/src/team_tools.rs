use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub const TEAM_TOOLS_SCHEMA_VERSION: u32 = 1;

pub const TEAM_SPAWN_AGENT_DESCRIPTION: &str = r#"Create a new teammate agent to join the team.

Use this only when one of the following is true:
- The user explicitly approved the proposed teammate lineup in a previous message
- The user explicitly instructed you to create a specific teammate immediately

Before calling this tool in the normal planning flow:
- Start with one short sentence explaining why additional teammates would help
- Tell the user which teammate(s) you recommend
- Present the proposal as a table with: name, responsibility, and recommended assistant
- Include each teammate's responsibility and recommended assistant
- Ask whether to create them as proposed or change any names, responsibilities, or assistant choices
- In that approval question, remind the user that they can later ask you to replace or adjust any teammate if the lineup is not working well
- Do NOT call this tool in that same turn; wait for explicit approval in a later user message

When calling this tool, always provide assistant_id from the available assistants catalog.
Do not provide a model. The new teammate uses the selected assistant's configured/default model; users can adjust models from the UI model selector.

The new agent will be created and added to the team. You can then assign tasks and send messages to it."#;

pub const TEAM_DESCRIBE_ASSISTANT_DESCRIPTION: &str = "Get detailed information about an assistant before spawning it as a teammate.\n\n\
Returns the assistant's full description, enabled skills, and example tasks so you can\n\
judge whether it fits the user's request. Use this when two or more assistants look\n\
relevant from the one-line catalog in your system prompt.\n\n\
Use team_list_assistants to find candidate assistant_id values.\n\
After confirming a match, call team_spawn_agent with the same assistant_id.";

pub const TEAM_LIST_ASSISTANTS_DESCRIPTION: &str = "List the assistants available for team spawning. Returns the real assistant catalog with \
real assistant_id values, names, backends, descriptions, and skills.\n\nUse this before \
team_spawn_agent when you need the exact assistant_id for a teammate. Do NOT guess from backend \
names like claude/codex/gemini — only use assistant_id values returned here.";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TeamToolPermission {
    AnyTeamAgent,
    LeadOnly,
}

impl TeamToolPermission {
    pub fn is_lead_only(self) -> bool {
        self == Self::LeadOnly
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TeamToolRole {
    Lead,
    Teammate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TeamToolTransport {
    Mcp,
    CliAssumed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TeamToolName {
    TeamMembers,
    TeamReadMessages,
    TeamSendMessage,
    TeamInterruptAgent,
    TeamTaskCreate,
    TeamTaskUpdate,
    TeamTaskList,
    TeamListAssistants,
    TeamDescribeAssistant,
    TeamSpawnAgent,
    TeamRenameAgent,
    TeamSetMemberRules,
    TeamClearAgentContext,
    TeamShutdownAgent,
    TeamSetAgentSkills,
    TeamListSkills,
    TeamRequestSkills,
    TeamReviewSkillRequest,
    TeamListSkillRequests,
    TeamRequestLongRunning,
    TeamStopLongRunning,
}

impl TeamToolName {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::TeamMembers => "team_members",
            Self::TeamReadMessages => "team_read_messages",
            Self::TeamSendMessage => "team_send_message",
            Self::TeamInterruptAgent => "team_interrupt_agent",
            Self::TeamTaskCreate => "team_task_create",
            Self::TeamTaskUpdate => "team_task_update",
            Self::TeamTaskList => "team_task_list",
            Self::TeamListAssistants => "team_list_assistants",
            Self::TeamDescribeAssistant => "team_describe_assistant",
            Self::TeamSpawnAgent => "team_spawn_agent",
            Self::TeamRenameAgent => "team_rename_agent",
            Self::TeamSetMemberRules => "team_set_member_rules",
            Self::TeamClearAgentContext => "team_clear_agent_context",
            Self::TeamShutdownAgent => "team_shutdown_agent",
            Self::TeamSetAgentSkills => "team_set_agent_skills",
            Self::TeamListSkills => "team_list_skills",
            Self::TeamRequestSkills => "team_request_skills",
            Self::TeamReviewSkillRequest => "team_review_skill_request",
            Self::TeamListSkillRequests => "team_list_skill_requests",
            Self::TeamRequestLongRunning => "team_request_long_running",
            Self::TeamStopLongRunning => "team_stop_long_running",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "team_members" => Self::TeamMembers,
            "team_read_messages" => Self::TeamReadMessages,
            "team_send_message" => Self::TeamSendMessage,
            "team_interrupt_agent" => Self::TeamInterruptAgent,
            "team_task_create" => Self::TeamTaskCreate,
            "team_task_update" => Self::TeamTaskUpdate,
            "team_task_list" => Self::TeamTaskList,
            "team_list_assistants" => Self::TeamListAssistants,
            "team_describe_assistant" => Self::TeamDescribeAssistant,
            "team_spawn_agent" => Self::TeamSpawnAgent,
            "team_rename_agent" => Self::TeamRenameAgent,
            "team_set_member_rules" => Self::TeamSetMemberRules,
            "team_clear_agent_context" => Self::TeamClearAgentContext,
            "team_shutdown_agent" => Self::TeamShutdownAgent,
            "team_set_agent_skills" => Self::TeamSetAgentSkills,
            "team_list_skills" => Self::TeamListSkills,
            "team_request_skills" => Self::TeamRequestSkills,
            "team_review_skill_request" => Self::TeamReviewSkillRequest,
            "team_list_skill_requests" => Self::TeamListSkillRequests,
            "team_request_long_running" => Self::TeamRequestLongRunning,
            "team_stop_long_running" => Self::TeamStopLongRunning,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TeamToolDescriptor {
    pub name: String,
    pub permission: TeamToolPermission,
    pub description: String,
    pub input_schema: Value,
    pub cli_command: Vec<String>,
    pub when: String,
    pub input_summary: String,
}

impl TeamToolDescriptor {
    pub fn lead_only(&self) -> bool {
        self.permission.is_lead_only()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TeamToolCall {
    pub tool: TeamToolName,
    #[serde(default)]
    pub arguments: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TeamToolErrorCode {
    UnknownTool,
    SchemaValidationFailed,
    PermissionDenied,
    TeamNotFound,
    ConversationNotFound,
    AgentNotFound,
    NotInTeam,
    TransportUnavailable,
    RuntimeContextMissing,
    RuntimeAuthFailed,
    SkillUnknown,
    SkillNotRemovable,
    SkillRequestNotFound,
    SkillRequestConflict,
    SkillRequestLimit,
    SkillUnsupported,
    /// P5-1379: a conditional `team_task_update` guard no longer matches the
    /// task's current owner/status.
    TaskConflict,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TeamToolErrorPayload {
    pub code: TeamToolErrorCode,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

impl TeamToolErrorPayload {
    pub fn new(code: TeamToolErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            details: None,
        }
    }

    pub fn with_details(mut self, details: Value) -> Self {
        self.details = Some(details);
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TeamToolCliMeta {
    pub schema_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TeamToolCliEnvelope<T> {
    pub success: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<T>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<TeamToolErrorPayload>,
    pub meta: TeamToolCliMeta,
}

impl<T> TeamToolCliEnvelope<T> {
    pub fn success(data: T, command: Option<String>) -> Self {
        Self {
            success: true,
            data: Some(data),
            error: None,
            meta: TeamToolCliMeta {
                schema_version: TEAM_TOOLS_SCHEMA_VERSION,
                command,
            },
        }
    }

    pub fn failure(error: TeamToolErrorPayload, command: Option<String>) -> Self {
        Self {
            success: false,
            data: None,
            error: Some(error),
            meta: TeamToolCliMeta {
                schema_version: TEAM_TOOLS_SCHEMA_VERSION,
                command,
            },
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TeamToolContextResponse {
    pub in_team: bool,
    pub conversation_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<TeamToolRole>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<TeamToolTransport>,
    #[serde(default)]
    pub allowed_tools: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TeamToolRuntimeCallRequest {
    pub tool: TeamToolName,
    #[serde(default)]
    pub arguments: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TeamToolRuntimeCallResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<TeamToolErrorPayload>,
}

pub fn team_tool_descriptors() -> Vec<TeamToolDescriptor> {
    tool_specs()
        .into_iter()
        .map(|spec| TeamToolDescriptor {
            name: spec.name.as_str().to_owned(),
            permission: spec.permission,
            description: spec.description.to_owned(),
            input_schema: spec.input_schema,
            cli_command: spec.cli_command.iter().map(|part| (*part).to_owned()).collect(),
            when: spec.when.to_owned(),
            input_summary: spec.input_summary.to_owned(),
        })
        .collect()
}

pub fn team_tool_descriptors_for_role(role: TeamToolRole) -> Vec<TeamToolDescriptor> {
    let is_lead = role == TeamToolRole::Lead;
    team_tool_descriptors()
        .into_iter()
        .filter(|descriptor| is_lead || !descriptor.permission.is_lead_only())
        .collect()
}

pub fn team_tool_descriptor(name: &str) -> Option<TeamToolDescriptor> {
    team_tool_descriptors()
        .into_iter()
        .find(|descriptor| descriptor.name == name)
}

pub fn cli_command_for_tool(name: &str) -> Option<&'static [&'static str]> {
    tool_specs()
        .into_iter()
        .find(|spec| spec.name.as_str() == name)
        .map(|spec| spec.cli_command)
}

pub fn tool_name_for_cli_path(path: &[String]) -> Option<TeamToolName> {
    tool_specs()
        .into_iter()
        .find(|spec| spec.cli_command == path.iter().map(String::as_str).collect::<Vec<_>>())
        .map(|spec| spec.name)
}

#[derive(Debug, Clone)]
struct TeamToolSpec {
    name: TeamToolName,
    permission: TeamToolPermission,
    description: &'static str,
    input_schema: Value,
    cli_command: &'static [&'static str],
    when: &'static str,
    input_summary: &'static str,
}

fn tool_specs() -> Vec<TeamToolSpec> {
    vec![
        TeamToolSpec {
            name: TeamToolName::TeamMembers,
            permission: TeamToolPermission::AnyTeamAgent,
            description: "List all team members with their roles and current status.",
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {}
            }),
            cli_command: &["members"],
            when: "Check roster/status",
            input_summary: "{}",
        },
        TeamToolSpec {
            name: TeamToolName::TeamReadMessages,
            permission: TeamToolPermission::AnyTeamAgent,
            description: "Peek at your own unread team mailbox messages. Returns at most the oldest 50 unread messages in FIFO order, each with a message_id. When has_more is true, call again with since_message_id set to the returned next_since_message_id to read the following page. Messages returned in full are marked read only if the current turn completes successfully; failed or cancelled turns preserve them for retry. A message with content_truncated=true is a preview only: it stays unread and is redelivered in full on a later turn, so do not act on it yet.",
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "since_message_id": {
                        "type": "string",
                        "description": "Resume after this message_id; use the next_since_message_id from the previous page"
                    }
                }
            }),
            cli_command: &["read-messages"],
            when: "Check queued messages",
            input_summary: "optional since_message_id",
        },
        TeamToolSpec {
            name: TeamToolName::TeamSendMessage,
            permission: TeamToolPermission::AnyTeamAgent,
            description: "Send a message to a teammate or broadcast to all (to=\"*\"). When delegating work that depends on user attachments, forward their absolute paths in files. Optionally bind the message to a team task and wait (bounded) until the target starts working on it.",
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "to": { "type": "string", "description": "Target agent slot_id or \"*\" for broadcast" },
                    "message": { "type": "string", "description": "Message content" },
                    "files": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Absolute attachment paths to forward to the target agent"
                    },
                    "task_id": {
                        "type": "string",
                        "description": "Optional team task to mark in_progress when the target starts this message"
                    },
                    "await_started_ms": {
                        "type": "integer",
                        "minimum": 0,
                        "maximum": 5000,
                        "description": "Optional bounded wait (milliseconds, capped at 5000) for the target to enter Running; timeout returns started=false without failing"
                    },
                    "skills": {
                        "type": "array",
                        "items": { "type": "string" },
                        "maxItems": 20,
                        "description": "Lead only. Team-assign these skill names to every target before delivering the message. Each name is normalized and must exist in the user's skill catalog; an unknown name fails the whole call without sending the message. Applied on the target's next turn."
                    }
                },
                "required": ["to", "message"]
            }),
            cli_command: &["send-message"],
            when: "Send teammate message",
            input_summary: "to, message, optional files/task_id/await_started_ms/skills(lead)",
        },
        TeamToolSpec {
            name: TeamToolName::TeamInterruptAgent,
            permission: TeamToolPermission::LeadOnly,
            description: "Immediately stop a teammate's active turn and durably deliver a replacement instruction as its next highest-priority message.",
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "slot_id": { "type": "string", "description": "Exact teammate slot_id; wildcard is not supported" },
                    "message": { "type": "string", "description": "Replacement instruction delivered after interruption" },
                    "files": { "type": "array", "items": { "type": "string" }, "description": "Absolute attachment paths" },
                    "reason": { "type": "string", "description": "Optional interruption reason" }
                },
                "required": ["slot_id", "message"]
            }),
            cli_command: &["interrupt-agent"],
            when: "Interrupt teammate turn",
            input_summary: "slot_id, message, optional files/reason",
        },
        TeamToolSpec {
            name: TeamToolName::TeamTaskCreate,
            permission: TeamToolPermission::AnyTeamAgent,
            description: "Create a new task on the team task board.",
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "subject": { "type": "string", "description": "Task subject" },
                    "description": { "type": "string", "description": "Task description" },
                    "owner": { "type": "string", "description": "Owning agent slotId" },
                    "blocked_by": { "type": "array", "items": { "type": "string" }, "description": "Task IDs this task depends on" },
                    "skills": {
                        "type": "array",
                        "items": { "type": "string" },
                        "maxItems": 20,
                        "description": "Lead only. Skills required by this task (stored in task metadata and activated on the owner). Each name must exist in the user's skill catalog."
                    }
                },
                "required": ["subject"]
            }),
            cli_command: &["task", "create"],
            when: "Create task",
            input_summary: "subject, optional owner/deps/skills(lead)",
        },
        TeamToolSpec {
            name: TeamToolName::TeamTaskUpdate,
            permission: TeamToolPermission::AnyTeamAgent,
            description: "Update an existing task on the team task board. Optional compare-and-swap guards reject stale writes: expected_owner (omit = unchecked; null = the task must currently have no owner; a slot_id = the task owner must equal it) and expected_status (the current status must equal this value). When a guard does not match, nothing is written and the call fails with `task_conflict: current owner=<owner> status=<status>`.",
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "task_id": { "type": "string", "description": "Task ID to update" },
                    "status": { "type": "string", "enum": ["pending", "in_progress", "completed", "deleted"], "description": "New status" },
                    "description": { "type": "string", "description": "New description" },
                    "owner": { "type": "string", "description": "New owning agent slotId" },
                    "blocked_by": { "type": "array", "items": { "type": "string" }, "description": "New dependency list" },
                    "expected_owner": {
                        "type": ["string", "null"],
                        "description": "Optional CAS guard on owner: omit to skip the check; null requires the task to currently have no owner; a slot_id requires the current owner to equal it."
                    },
                    "expected_status": {
                        "type": "string",
                        "enum": ["pending", "in_progress", "completed", "deleted"],
                        "description": "Optional CAS guard: require the task's current status to equal this value."
                    },
                    "skills": {
                        "type": "array",
                        "items": { "type": "string" },
                        "maxItems": 20,
                        "description": "Lead only. Replace the task's skill list. Pass [] to clear the task list; clearing never removes skills already loaded by members."
                    }
                },
                "required": ["task_id"]
            }),
            cli_command: &["task", "update"],
            when: "Update task",
            input_summary: "task_id, optional status/owner/deps/skills(lead)",
        },
        TeamToolSpec {
            name: TeamToolName::TeamTaskList,
            permission: TeamToolPermission::AnyTeamAgent,
            description: "List tasks on the team task board. Pass {} for the full board, or use owner/status/include_deleted/limit for filtered views.",
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "owner": {
                        "type": "string",
                        "description": "Return only tasks owned by this exact agent slot_id"
                    },
                    "status": {
                        "description": "Return only tasks with these statuses. Accepts one status string or an array of status strings.",
                        "anyOf": [
                            {
                                "type": "string",
                                "enum": ["pending", "in_progress", "completed", "deleted"]
                            },
                            {
                                "type": "array",
                                "minItems": 1,
                                "items": {
                                    "type": "string",
                                    "enum": ["pending", "in_progress", "completed", "deleted"]
                                }
                            }
                        ]
                    },
                    "include_deleted": {
                        "type": "boolean",
                        "description": "When status is omitted, include deleted tasks. Defaults to true so {} returns the full board."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "Maximum number of returned tasks. Values above 200 are clamped to 200."
                    }
                }
            }),
            cli_command: &["task", "list"],
            when: "List tasks",
            input_summary: "owner, status, include_deleted, limit",
        },
        TeamToolSpec {
            name: TeamToolName::TeamListAssistants,
            permission: TeamToolPermission::AnyTeamAgent,
            description: TEAM_LIST_ASSISTANTS_DESCRIPTION,
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {}
            }),
            cli_command: &["list-assistants"],
            when: "List spawn assistants",
            input_summary: "{}",
        },
        TeamToolSpec {
            name: TeamToolName::TeamDescribeAssistant,
            permission: TeamToolPermission::AnyTeamAgent,
            description: TEAM_DESCRIBE_ASSISTANT_DESCRIPTION,
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "assistant_id": { "type": "string", "description": "The assistant ID from the available assistants catalog (e.g., \"word-creator\")." },
                    "locale": { "type": "string", "description": "Locale like \"zh-CN\" or \"en-US\". Defaults to the user's current UI language when omitted." }
                },
                "required": ["assistant_id"]
            }),
            cli_command: &["describe-assistant"],
            when: "Inspect assistant",
            input_summary: "assistant_id, optional locale",
        },
        TeamToolSpec {
            name: TeamToolName::TeamSpawnAgent,
            permission: TeamToolPermission::LeadOnly,
            description: TEAM_SPAWN_AGENT_DESCRIPTION,
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "name": { "type": "string", "description": "Agent display name" },
                    "assistant_id": { "type": "string", "description": "Assistant ID to spawn. Call team_list_assistants when you need candidates; the runtime backend is derived from this assistant." }
                },
                "required": ["name", "assistant_id"]
            }),
            cli_command: &["spawn-agent"],
            when: "Spawn teammate",
            input_summary: "name, assistant_id",
        },
        TeamToolSpec {
            name: TeamToolName::TeamRenameAgent,
            permission: TeamToolPermission::LeadOnly,
            description: "Rename a team member. Lead only.",
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "slot_id": { "type": "string", "description": "Agent slot_id to rename" },
                    "new_name": { "type": "string", "description": "New display name" }
                },
                "required": ["slot_id", "new_name"]
            }),
            cli_command: &["rename-agent"],
            when: "Rename teammate",
            input_summary: "slot_id, new_name",
        },
        TeamToolSpec {
            name: TeamToolName::TeamSetMemberRules,
            permission: TeamToolPermission::LeadOnly,
            description: "Set or clear a team member's own rules (appended after the assistant rules; takes effect on the member's next turn). Lead only.",
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "slot_id": { "type": "string", "description": "Agent slot_id whose member rules to update" },
                    "rules": { "type": "string", "description": "Member rules text; empty or whitespace clears the member rules" }
                },
                "required": ["slot_id", "rules"]
            }),
            cli_command: &["set-member-rules"],
            when: "Set member rules",
            input_summary: "slot_id, rules",
        },
        TeamToolSpec {
            name: TeamToolName::TeamClearAgentContext,
            permission: TeamToolPermission::LeadOnly,
            description: "Start a fresh backend context for a teammate while preserving team membership, settings, visible chat history, tasks, files, and unread mailbox messages. Lead only.",
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "slot_id": { "type": "string", "description": "Agent slot_id whose context should be cleared" }
                },
                "required": ["slot_id"]
            }),
            cli_command: &["clear-agent-context"],
            when: "Start fresh teammate context",
            input_summary: "slot_id",
        },
        TeamToolSpec {
            name: TeamToolName::TeamShutdownAgent,
            permission: TeamToolPermission::LeadOnly,
            description: "Initiate shutdown of a teammate. Lead only. Sends a shutdown_request to the target agent.",
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "slot_id": { "type": "string", "description": "Agent slot_id to shut down" },
                    "reason": { "type": "string", "description": "Reason for shutdown" }
                },
                "required": ["slot_id"]
            }),
            cli_command: &["shutdown-agent"],
            when: "Shut down teammate",
            input_summary: "slot_id, optional reason",
        },
        TeamToolSpec {
            name: TeamToolName::TeamSetAgentSkills,
            permission: TeamToolPermission::LeadOnly,
            description: "Lead only. Assign or remove team-managed skills for a teammate. Added skills are persisted on the member's conversation and take effect on that member's next turn; removed skills can only be team-assigned ones (assistant-default and auto-inject skills are never removed). Use team_list_skills to discover valid skill names.",
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "slot_id": { "type": "string", "description": "Target teammate slot_id" },
                    "add": {
                        "type": "array",
                        "items": { "type": "string" },
                        "minItems": 1,
                        "maxItems": 20,
                        "description": "Skill names to add (normalized against the user's skill catalog)"
                    },
                    "remove": {
                        "type": "array",
                        "items": { "type": "string" },
                        "minItems": 1,
                        "maxItems": 20,
                        "description": "Previously team-assigned skill names to remove"
                    }
                },
                "required": ["slot_id"]
            }),
            cli_command: &["set-agent-skills"],
            when: "Set teammate skills",
            input_summary: "slot_id, optional add/remove",
        },
        TeamToolSpec {
            name: TeamToolName::TeamListSkills,
            permission: TeamToolPermission::AnyTeamAgent,
            description: "List the user's available skills (name, description, source, auto_inject) that can be assigned to team members or requested. Read-only.",
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {}
            }),
            cli_command: &["list-skills"],
            when: "List available skills",
            input_summary: "{}",
        },
        TeamToolSpec {
            name: TeamToolName::TeamRequestSkills,
            permission: TeamToolPermission::AnyTeamAgent,
            description: "Request additional skills for yourself. This only creates a pending request for the user or the Lead to approve or reject; it never changes your skills directly. Use team_list_skills to see valid skill names. Accepts 1-20 skill names and an optional reason (max 500 characters).",
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "skills": {
                        "type": "array",
                        "items": { "type": "string" },
                        "minItems": 1,
                        "maxItems": 20,
                        "description": "Skill names to request"
                    },
                    "reason": { "type": "string", "maxLength": 500, "description": "Optional reason for the request" }
                },
                "required": ["skills"]
            }),
            cli_command: &["request-skills"],
            when: "Request skills",
            input_summary: "skills, optional reason",
        },
        TeamToolSpec {
            name: TeamToolName::TeamReviewSkillRequest,
            permission: TeamToolPermission::LeadOnly,
            description: "Lead only. Approve or reject a pending teammate skill request. Approving applies the requested skills to the requester's conversation (effective on their next turn); rejecting only records the decision and optional reason.",
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "request_id": { "type": "string", "description": "Skill request id from team_list_skill_requests" },
                    "decision": { "type": "string", "enum": ["approve", "reject"], "description": "Decision to apply" },
                    "reason": { "type": "string", "maxLength": 500, "description": "Optional decision reason (shown to the requester)" }
                },
                "required": ["request_id", "decision"]
            }),
            cli_command: &["review-skill-request"],
            when: "Review skill request",
            input_summary: "request_id, decision, optional reason",
        },
        TeamToolSpec {
            name: TeamToolName::TeamListSkillRequests,
            permission: TeamToolPermission::LeadOnly,
            description: "Lead only. List teammate skill requests for this team. Defaults to pending requests; pass status for approved/rejected/cancelled/all and limit (1-200).",
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "status": {
                        "type": "string",
                        "enum": ["pending", "approved", "rejected", "cancelled", "all"],
                        "description": "Filter by request status (default pending)"
                    },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 200, "description": "Maximum number of requests (default 50)" }
                }
            }),
            cli_command: &["list-skill-requests"],
            when: "List skill requests",
            input_summary: "optional status/limit",
        },
        TeamToolSpec {
            name: TeamToolName::TeamRequestLongRunning,
            permission: TeamToolPermission::AnyTeamAgent,
            description: "Ask the user to confirm enabling long-running mode for this team. Call this only when the user explicitly says to keep going / not stop / run until done (e.g. '一直跑', '别停', '直到没有为止'). This does NOT enable the mode immediately: it creates a pending confirmation card the user must approve. Idempotent: a duplicate call returns the existing pending request_id without emitting a new event. Optional reason (max 500 characters). After approval the team's auto-continue switch is explicitly enabled together with long-running mode and the user starts a fresh budget cycle (defaults: 4 hours wall clock / 50 turns, configurable in settings); renewal by re-requesting while active also opens a new cycle. Auto-continue is driven by actionable tasks on the task board — the task board is the fuel: keep using `team_task_create` / `team_task_update` to put upcoming work on the board and assign owners, even when the board looks empty; call `team_stop_long_running` when the goal is complete or nothing is left to assign.",
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "reason": { "type": "string", "maxLength": 500, "description": "Optional reason shown on the confirmation card" }
                }
            }),
            cli_command: &["request-long-running"],
            when: "User asks to keep running until done",
            input_summary: "optional reason",
        },
        TeamToolSpec {
            name: TeamToolName::TeamStopLongRunning,
            permission: TeamToolPermission::AnyTeamAgent,
            description: "Stop the team's long-running mode immediately. Call this when the user says to stop (e.g. '停', '别跑了'), when the goal is complete, or when there is genuinely no work left to assign to the task board. Takes no arguments; clears long-running mode and pauses automatic continuation. Long-running mode is the cadence that keeps prompting the lead to keep work on the task board; do not leave it running once there is nothing left to assign.",
            input_schema: json!({
                "type": "object",
                "additionalProperties": false,
            }),
            cli_command: &["stop-long-running"],
            when: "User says stop or goal is complete",
            input_summary: "{}",
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn descriptor_count_and_names_are_unique() {
        let descriptors = team_tool_descriptors();
        assert_eq!(descriptors.len(), 21);
        let names = descriptors
            .iter()
            .map(|descriptor| descriptor.name.as_str())
            .collect::<HashSet<_>>();
        assert_eq!(names.len(), descriptors.len());
    }

    #[test]
    fn long_running_tool_descriptions_explain_task_board_fuel_and_budget() {
        let descriptors = team_tool_descriptors();
        let request = descriptors
            .iter()
            .find(|descriptor| descriptor.name == "team_request_long_running")
            .expect("request tool descriptor");
        assert!(request.description.contains("task board is the fuel"));
        assert!(request.description.contains("team_task_create"));
        assert!(request.description.contains("team_task_update"));
        assert!(request.description.contains("team_stop_long_running"));
        assert!(request.description.contains("fresh budget cycle"));
        assert!(
            request
                .description
                .contains("auto-continue switch is explicitly enabled"),
            "approval must document that it also explicitly enables team auto-continue"
        );

        let stop = descriptors
            .iter()
            .find(|descriptor| descriptor.name == "team_stop_long_running")
            .expect("stop tool descriptor");
        assert!(stop.description.contains("task board"));
        assert!(stop.description.contains("nothing left to assign"));
    }

    #[test]
    fn descriptors_have_required_prompt_and_schema_fields() {
        for descriptor in team_tool_descriptors() {
            assert!(!descriptor.name.is_empty());
            assert!(!descriptor.description.is_empty());
            assert!(!descriptor.when.is_empty());
            assert!(!descriptor.input_summary.is_empty());
            assert!(!descriptor.cli_command.is_empty());
            assert_eq!(descriptor.input_schema["type"], "object");
        }
    }

    #[test]
    fn cli_command_mapping_matches_spec() {
        let cases = [
            ("team_members", vec!["members"]),
            ("team_read_messages", vec!["read-messages"]),
            ("team_send_message", vec!["send-message"]),
            ("team_interrupt_agent", vec!["interrupt-agent"]),
            ("team_task_create", vec!["task", "create"]),
            ("team_task_update", vec!["task", "update"]),
            ("team_task_list", vec!["task", "list"]),
            ("team_list_assistants", vec!["list-assistants"]),
            ("team_describe_assistant", vec!["describe-assistant"]),
            ("team_spawn_agent", vec!["spawn-agent"]),
            ("team_rename_agent", vec!["rename-agent"]),
            ("team_set_member_rules", vec!["set-member-rules"]),
            ("team_clear_agent_context", vec!["clear-agent-context"]),
            ("team_shutdown_agent", vec!["shutdown-agent"]),
            ("team_set_agent_skills", vec!["set-agent-skills"]),
            ("team_list_skills", vec!["list-skills"]),
            ("team_request_skills", vec!["request-skills"]),
            ("team_review_skill_request", vec!["review-skill-request"]),
            ("team_list_skill_requests", vec!["list-skill-requests"]),
            ("team_request_long_running", vec!["request-long-running"]),
            ("team_stop_long_running", vec!["stop-long-running"]),
        ];
        for (tool, path) in cases {
            assert_eq!(cli_command_for_tool(tool), Some(path.as_slice()));
            let owned = path.into_iter().map(str::to_owned).collect::<Vec<_>>();
            assert_eq!(tool_name_for_cli_path(&owned).map(TeamToolName::as_str), Some(tool));
        }
    }

    #[test]
    fn teammate_role_hides_lead_only_tools() {
        let names = team_tool_descriptors_for_role(TeamToolRole::Teammate)
            .into_iter()
            .map(|descriptor| descriptor.name)
            .collect::<Vec<_>>();
        assert!(!names.contains(&"team_spawn_agent".to_owned()));
        assert!(!names.contains(&"team_rename_agent".to_owned()));
        assert!(!names.contains(&"team_set_member_rules".to_owned()));
        assert!(!names.contains(&"team_clear_agent_context".to_owned()));
        assert!(!names.contains(&"team_shutdown_agent".to_owned()));
        assert!(!names.contains(&"team_interrupt_agent".to_owned()));
        assert!(!names.contains(&"team_set_agent_skills".to_owned()));
        assert!(!names.contains(&"team_review_skill_request".to_owned()));
        assert!(!names.contains(&"team_list_skill_requests".to_owned()));
        assert!(names.contains(&"team_read_messages".to_owned()));
        assert!(names.contains(&"team_send_message".to_owned()));
        assert!(names.contains(&"team_list_skills".to_owned()));
        assert!(names.contains(&"team_request_skills".to_owned()));
    }

    #[test]
    fn skill_tools_expose_expected_permissions_and_schemas() {
        let set = team_tool_descriptor("team_set_agent_skills").expect("set descriptor");
        assert_eq!(set.permission, TeamToolPermission::LeadOnly);
        assert_eq!(set.input_schema["additionalProperties"], json!(false));
        let set_props = set.input_schema["properties"].as_object().unwrap();
        assert!(set_props.contains_key("slot_id"));
        assert!(set_props.contains_key("add"));
        assert!(set_props.contains_key("remove"));

        let list = team_tool_descriptor("team_list_skills").expect("list skills descriptor");
        assert_eq!(list.permission, TeamToolPermission::AnyTeamAgent);

        let request = team_tool_descriptor("team_request_skills").expect("request descriptor");
        assert_eq!(request.permission, TeamToolPermission::AnyTeamAgent);
        assert!(
            request.input_schema["required"]
                .as_array()
                .unwrap()
                .contains(&json!("skills"))
        );

        let review = team_tool_descriptor("team_review_skill_request").expect("review descriptor");
        assert_eq!(review.permission, TeamToolPermission::LeadOnly);
        let required = review.input_schema["required"].as_array().unwrap();
        assert!(required.contains(&json!("request_id")));
        assert!(required.contains(&json!("decision")));

        let list_requests = team_tool_descriptor("team_list_skill_requests").expect("list requests descriptor");
        assert_eq!(list_requests.permission, TeamToolPermission::LeadOnly);

        let send = team_tool_descriptor("team_send_message").expect("send descriptor");
        assert!(send.input_schema["properties"].get("skills").is_some());
        let create = team_tool_descriptor("team_task_create").expect("create descriptor");
        assert!(create.input_schema["properties"].get("skills").is_some());
        let update = team_tool_descriptor("team_task_update").expect("update descriptor");
        assert!(update.input_schema["properties"].get("skills").is_some());
    }

    #[test]
    fn read_messages_schema_exposes_only_an_optional_cursor() {
        let descriptor = team_tool_descriptor("team_read_messages").expect("read messages descriptor");
        assert_eq!(descriptor.permission, TeamToolPermission::AnyTeamAgent);
        assert_eq!(descriptor.input_schema["additionalProperties"], json!(false));
        assert!(
            descriptor.input_schema.get("required").is_none(),
            "every argument must stay optional so a bare call still works"
        );
        let properties = descriptor.input_schema["properties"].as_object().unwrap();
        assert_eq!(
            properties.keys().collect::<Vec<_>>(),
            vec!["since_message_id"],
            "the cursor is the only accepted argument"
        );
        assert!(
            descriptor.description.contains("oldest 50"),
            "the description must state the page starts at the oldest unread message"
        );
        assert!(
            descriptor.description.contains("next_since_message_id"),
            "has_more needs a documented follow-up path"
        );
        assert!(
            descriptor.description.contains("redelivered in full"),
            "truncated messages must be documented as previews that stay unread"
        );
    }

    #[test]
    fn interrupt_schema_is_lead_only_and_requires_exact_target_and_message() {
        let descriptor = team_tool_descriptor("team_interrupt_agent").expect("interrupt descriptor");
        assert_eq!(descriptor.permission, TeamToolPermission::LeadOnly);
        let required = descriptor.input_schema["required"].as_array().unwrap();
        assert!(required.contains(&json!("slot_id")));
        assert!(required.contains(&json!("message")));
        assert!(
            !descriptor.input_schema["properties"]
                .as_object()
                .unwrap()
                .contains_key("target")
        );
    }

    #[test]
    fn spawn_schema_is_assistant_first_and_excludes_legacy_fields() {
        let descriptor = team_tool_descriptor("team_spawn_agent").expect("spawn descriptor");
        assert_eq!(descriptor.permission, TeamToolPermission::LeadOnly);
        let props = descriptor.input_schema["properties"].as_object().unwrap();
        assert!(props.contains_key("name"));
        assert!(props.contains_key("assistant_id"));
        assert!(!props.contains_key("model"));
        assert!(!props.contains_key("backend"));
        assert!(!props.contains_key("agent_type"));
        assert!(!props.contains_key("role"));
        let required = descriptor.input_schema["required"].as_array().unwrap();
        assert!(required.contains(&json!("name")));
        assert!(required.contains(&json!("assistant_id")));
    }
}
