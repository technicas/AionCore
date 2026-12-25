use serde::Deserialize;

use crate::types::TeammateRole;

pub use aionui_api_types::{
    TEAM_DESCRIBE_ASSISTANT_DESCRIPTION, TEAM_LIST_ASSISTANTS_DESCRIPTION, TEAM_SPAWN_AGENT_DESCRIPTION,
};
use aionui_api_types::{TeamToolPermission, TeamToolRole};

// ---------------------------------------------------------------------------
// Tool descriptors (returned by tools/list)
// ---------------------------------------------------------------------------

pub type ToolDescriptor = aionui_api_types::TeamToolDescriptor;

pub fn all_tool_descriptors_for_role(caller_role: TeammateRole) -> Vec<ToolDescriptor> {
    let role = if caller_role == TeammateRole::Lead {
        TeamToolRole::Lead
    } else {
        TeamToolRole::Teammate
    };
    aionui_api_types::team_tool_descriptors_for_role(role)
}

pub fn all_tool_descriptors() -> Vec<ToolDescriptor> {
    all_tool_descriptors_for_role(TeammateRole::Lead)
}

pub fn authorize_tool(caller_role: TeammateRole, tool_name: &str) -> Result<(), String> {
    let Some(spec) = aionui_api_types::team_tool_descriptor(tool_name) else {
        return Err(format!("Unknown tool: {tool_name}"));
    };
    if spec.permission == TeamToolPermission::LeadOnly && caller_role != TeammateRole::Lead {
        return Err(format!("Only Lead can use {tool_name}"));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Tool call input types
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct SendMessageInput {
    pub to: String,
    pub message: String,
    #[serde(default)]
    pub files: Vec<String>,
    /// Optional team task bound to this message; promoted to `in_progress`
    /// when the target actually starts the turn.
    #[serde(default)]
    pub task_id: Option<String>,
    /// Optional bounded wait for the target to enter `Running` (capped at 5s).
    #[serde(default)]
    pub await_started_ms: Option<u64>,
    /// Lead only (REQ-036): team-assign these skill names to each target
    /// before delivering the message.
    #[serde(default)]
    pub skills: Option<Vec<String>>,
}

/// Arguments for the `team_read_messages` MCP tool call. `since_message_id` is a
/// FIFO cursor: the page starts at the unread message right after it.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadMessagesInput {
    #[serde(default)]
    pub since_message_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InterruptAgentInput {
    pub slot_id: String,
    pub message: String,
    #[serde(default)]
    pub files: Vec<String>,
    #[serde(default)]
    pub reason: Option<String>,
}

/// Arguments for the `team_spawn_agent` MCP tool call.
///
/// Team spawning is assistant-first. The MCP tool accepts an assistant identity;
/// model selection comes from the assistant configuration or UI model selector.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpawnAgentInput {
    pub name: String,
    #[serde(default)]
    #[serde(alias = "assistantId")]
    pub assistant_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct TaskCreateInput {
    pub subject: String,
    pub description: Option<String>,
    pub owner: Option<String>,
    pub blocked_by: Option<Vec<String>>,
    /// Lead only (REQ-036): skills required by the task (stored in
    /// `metadata.skills` and activated on the owner).
    #[serde(default)]
    pub skills: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
pub struct TaskUpdateInput {
    pub task_id: String,
    pub status: Option<String>,
    pub description: Option<String>,
    pub owner: Option<String>,
    pub blocked_by: Option<Vec<String>>,
    /// Lead only (REQ-036): replace the task's skill list (`[]` clears).
    #[serde(default)]
    pub skills: Option<Vec<String>>,
    /// P5-1379 CAS guard: absent = unchecked; `null` = require no owner;
    /// string = require the current owner to equal that slot id.
    #[serde(default, deserialize_with = "deserialize_optional_nullable")]
    pub expected_owner: Option<Option<String>>,
    /// P5-1379 CAS guard: require the current status to equal this value.
    #[serde(default)]
    pub expected_status: Option<String>,
}

fn deserialize_optional_nullable<'de, D>(deserializer: D) -> Result<Option<Option<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value: Option<String> = Option::deserialize(deserializer)?;
    Ok(Some(value))
}

/// Arguments for `team_set_agent_skills` (LeadOnly).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SetAgentSkillsInput {
    pub slot_id: String,
    #[serde(default)]
    pub add: Option<Vec<String>>,
    #[serde(default)]
    pub remove: Option<Vec<String>>,
}

/// Arguments for `team_list_skills` (AnyTeamAgent; empty object).
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListSkillsInput {}

/// Arguments for `team_request_skills` (AnyTeamAgent).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestSkillsInput {
    pub skills: Vec<String>,
    #[serde(default)]
    pub reason: Option<String>,
}

/// Arguments for `team_review_skill_request` (LeadOnly).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReviewSkillRequestInput {
    pub request_id: String,
    pub decision: String,
    #[serde(default)]
    pub reason: Option<String>,
}

/// Arguments for `team_list_skill_requests` (LeadOnly).
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListSkillRequestsInput {
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub limit: Option<i64>,
}

/// Arguments for `team_request_long_running` (AnyTeamAgent).
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestLongRunningInput {
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum TaskListStatusInput {
    Single(String),
    Many(Vec<String>),
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskListInput {
    #[serde(default)]
    pub owner: Option<String>,
    #[serde(default)]
    pub status: Option<TaskListStatusInput>,
    #[serde(default)]
    pub include_deleted: Option<bool>,
    #[serde(default)]
    pub limit: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct RenameAgentInput {
    pub slot_id: String,
    pub new_name: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SetMemberRulesInput {
    pub slot_id: String,
    pub rules: String,
}

#[derive(Debug, Deserialize)]
pub struct ClearAgentContextInput {
    pub slot_id: String,
}

#[derive(Debug, Deserialize)]
pub struct ShutdownAgentInput {
    pub slot_id: String,
    pub reason: Option<String>,
}

// ---------------------------------------------------------------------------
// Built-in backend predicate for spawn_agent (synchronous fast-path).
// Dynamic capability check (MCP-based) happens in TeamSession::spawn_agent.
// ---------------------------------------------------------------------------

pub fn is_builtin_mcp_backend(backend: &str) -> bool {
    backend == aionui_common::constants::AIONRS_RUNTIME_BACKEND
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn interrupt_agent_is_lead_only() {
        assert!(authorize_tool(TeammateRole::Lead, "team_interrupt_agent").is_ok());
        assert!(authorize_tool(TeammateRole::Teammate, "team_interrupt_agent").is_err());
    }

    #[test]
    fn all_descriptors_count() {
        assert_eq!(all_tool_descriptors().len(), 21);
    }

    #[test]
    fn descriptor_names_are_unique() {
        let descs = all_tool_descriptors();
        let mut names: Vec<&str> = descs.iter().map(|d| d.name.as_str()).collect();
        names.sort();
        names.dedup();
        assert_eq!(names.len(), 21);
    }

    #[test]
    fn member_rules_tool_is_lead_only() {
        assert!(authorize_tool(TeammateRole::Lead, "team_set_member_rules").is_ok());
        let err = authorize_tool(TeammateRole::Teammate, "team_set_member_rules").unwrap_err();
        assert_eq!(err, "Only Lead can use team_set_member_rules");
        let parsed: SetMemberRulesInput =
            serde_json::from_value(json!({"slot_id": "worker-1", "rules": "Rule X"})).unwrap();
        assert_eq!(parsed.slot_id, "worker-1");
        assert_eq!(parsed.rules, "Rule X");
        assert!(
            serde_json::from_value::<SetMemberRulesInput>(json!({"slot_id": "worker-1", "rules": "X", "extra": 1}))
                .is_err()
        );
    }

    #[test]
    fn skill_tool_authorization_matches_permissions() {
        for lead_only in [
            "team_set_agent_skills",
            "team_review_skill_request",
            "team_list_skill_requests",
        ] {
            assert!(authorize_tool(TeammateRole::Lead, lead_only).is_ok());
            assert!(authorize_tool(TeammateRole::Teammate, lead_only).is_err());
        }
        for any in ["team_list_skills", "team_request_skills"] {
            assert!(authorize_tool(TeammateRole::Lead, any).is_ok());
            assert!(authorize_tool(TeammateRole::Teammate, any).is_ok());
        }
    }

    #[test]
    fn skill_inputs_parse_and_reject_unknown_fields() {
        let set: SetAgentSkillsInput = serde_json::from_value(json!({
            "slot_id": "worker-1",
            "add": ["cron"],
        }))
        .unwrap();
        assert_eq!(set.slot_id, "worker-1");
        assert_eq!(set.add.as_deref(), Some(["cron".to_owned()].as_slice()));
        assert!(
            serde_json::from_value::<SetAgentSkillsInput>(json!({
                "slot_id": "worker-1",
                "extra": true,
            }))
            .is_err()
        );

        let request: RequestSkillsInput = serde_json::from_value(json!({
            "skills": ["pdf"],
            "reason": "need PDF",
        }))
        .unwrap();
        assert_eq!(request.skills, vec!["pdf"]);
        let review: ReviewSkillRequestInput = serde_json::from_value(json!({
            "request_id": "req-1",
            "decision": "approve",
        }))
        .unwrap();
        assert_eq!(review.decision, "approve");
        let list: ListSkillRequestsInput = serde_json::from_value(json!({})).unwrap();
        assert!(list.status.is_none());
    }

    #[test]
    fn descriptors_have_required_fields() {
        for d in all_tool_descriptors() {
            assert!(!d.name.is_empty());
            assert!(!d.description.is_empty());
            assert_eq!(d.input_schema["type"], "object");
        }
    }

    #[test]
    fn team_spawn_agent_description_is_aionui_original() {
        let desc = all_tool_descriptors()
            .into_iter()
            .find(|d| d.name == "team_spawn_agent")
            .expect("team_spawn_agent descriptor must exist")
            .description;
        assert_eq!(desc, TEAM_SPAWN_AGENT_DESCRIPTION);
        assert!(
            desc.contains("Before calling this tool"),
            "description must be the full AionUi original, not the legacy one-liner"
        );
        assert!(
            desc.contains("explicitly approved"),
            "description must retain the explicit-approval precondition clause"
        );
    }

    #[test]
    fn team_spawn_agent_schema_exposes_assistant_id_without_model_override() {
        let desc = all_tool_descriptors()
            .into_iter()
            .find(|d| d.name == "team_spawn_agent")
            .unwrap();
        let props = desc.input_schema["properties"].as_object().unwrap();
        assert!(
            !props.contains_key("model"),
            "team_spawn_agent must not expose model override; model comes from assistant configuration/UI"
        );
        assert!(
            props.contains_key("assistant_id"),
            "schema must expose 'assistant_id' field"
        );
        assert!(
            !props.contains_key("agent_type"),
            "assistant-first schema must not expose 'agent_type'"
        );
        assert!(!props.contains_key("role"), "spawn schema must not expose role");
    }

    #[test]
    fn team_spawn_agent_rejects_role_argument() {
        let result = serde_json::from_value::<SpawnAgentInput>(json!({
            "name": "Helper",
            "assistant_id": "word-creator",
            "role": "teammate"
        }));

        assert!(result.is_err(), "role must be denied as an unknown field");
    }

    #[test]
    fn team_spawn_agent_rejects_model_argument() {
        let result = serde_json::from_value::<SpawnAgentInput>(json!({
            "name": "Helper",
            "assistant_id": "word-creator",
            "model": "claude-sonnet-4"
        }));

        assert!(result.is_err(), "model must be denied as an unknown field");
    }

    #[test]
    fn team_spawn_agent_schema_requires_name_and_assistant_id() {
        let desc = all_tool_descriptors()
            .into_iter()
            .find(|d| d.name == "team_spawn_agent")
            .unwrap();
        let required = desc.input_schema["required"].as_array().unwrap();
        let names: Vec<&str> = required.iter().filter_map(|v| v.as_str()).collect();
        assert!(names.contains(&"name"), "name must be required");
        assert!(names.contains(&"assistant_id"), "assistant_id must be required");
        assert!(
            !names.contains(&"backend"),
            "backend should not appear in the assistant-first schema"
        );
    }

    #[test]
    fn builtin_mcp_backend_check() {
        assert!(is_builtin_mcp_backend("aionrs"));
        assert!(!is_builtin_mcp_backend("claude"));
        assert!(!is_builtin_mcp_backend("codex"));
        assert!(!is_builtin_mcp_backend("gpt"));
        assert!(!is_builtin_mcp_backend(""));
    }

    // ---- D4 descriptor text remains aligned with assistant-first MCP contract ----

    #[test]
    fn team_describe_assistant_descriptor_text_matches() {
        let desc = all_tool_descriptors()
            .into_iter()
            .find(|d| d.name == "team_describe_assistant")
            .expect("team_describe_assistant descriptor missing");
        assert_eq!(desc.description, TEAM_DESCRIBE_ASSISTANT_DESCRIPTION);
        assert!(
            desc.description
                .starts_with("Get detailed information about an assistant")
        );
        assert!(
            desc.description
                .contains("After confirming a match, call team_spawn_agent with the same assistant_id.")
        );
    }

    #[test]
    fn team_describe_assistant_schema_prefers_assistant_id() {
        let desc = all_tool_descriptors()
            .into_iter()
            .find(|d| d.name == "team_describe_assistant")
            .unwrap();
        let props = desc.input_schema["properties"].as_object().unwrap();
        let required = desc.input_schema["required"].as_array().unwrap();
        let names: Vec<&str> = required.iter().filter_map(|v| v.as_str()).collect();
        assert!(props.contains_key("assistant_id"));
        assert!(!props.contains_key("custom_agent_id"));
        assert!(names.contains(&"assistant_id"));
        assert!(!names.contains(&"custom_agent_id"));
    }

    #[test]
    fn team_list_assistants_descriptor_guides_real_assistant_ids() {
        let desc = all_tool_descriptors()
            .into_iter()
            .find(|d| d.name == "team_list_assistants")
            .expect("team_list_assistants descriptor missing");
        assert!(
            desc.description
                .starts_with("List the assistants available for team spawning."),
            "unexpected descriptor text: {}",
            desc.description
        );
        assert!(desc.description.contains("real assistant_id values"));
    }

    #[test]
    fn team_list_assistants_schema_is_empty_object() {
        let desc = all_tool_descriptors()
            .into_iter()
            .find(|d| d.name == "team_list_assistants")
            .expect("team_list_assistants descriptor missing");
        let props = desc.input_schema["properties"].as_object().unwrap();
        assert!(props.is_empty(), "team_list_assistants should not accept arguments");
        assert!(desc.input_schema["required"].is_null());
    }

    #[test]
    fn parse_spawn_agent_requires_explicit_assistant_id_field() {
        let input: SpawnAgentInput = serde_json::from_value(json!({
            "name": "Preset helper",
            "assistant_id": "word-creator",
        }))
        .unwrap();
        assert_eq!(input.assistant_id.as_deref(), Some("word-creator"));
    }

    #[test]
    fn team_spawn_agent_schema_requires_assistant_id_only() {
        let desc = all_tool_descriptors()
            .into_iter()
            .find(|d| d.name == "team_spawn_agent")
            .unwrap();
        let props = desc.input_schema["properties"].as_object().unwrap();
        let assistant_desc = props["assistant_id"]["description"].as_str().unwrap();
        assert!(assistant_desc.starts_with("Assistant ID to spawn"));
        assert!(!props.contains_key("model"));
        assert!(!props.contains_key("agent_type"));
        assert!(!props.contains_key("backend"));
    }

    #[test]
    fn team_spawn_agent_description_uses_assistant_first_staffing_language() {
        let desc = all_tool_descriptors()
            .into_iter()
            .find(|d| d.name == "team_spawn_agent")
            .unwrap();
        assert!(desc.description.contains("recommended assistant"));
        assert!(!desc.description.contains("recommended model"));
        assert!(!desc.description.contains("model parameter"));
        assert!(!desc.description.contains("recommended assistant or backend"));
    }

    #[test]
    fn team_describe_assistant_description_uses_assistant_only_wording() {
        let desc = all_tool_descriptors()
            .into_iter()
            .find(|d| d.name == "team_describe_assistant")
            .unwrap();
        let props = desc.input_schema["properties"].as_object().unwrap();
        let assistant_desc = props["assistant_id"]["description"].as_str().unwrap();
        assert!(desc.description.contains("Get detailed information about an assistant"));
        assert!(!desc.description.contains("preset assistant"));
        assert!(!desc.description.contains("Available Preset Assistants"));
        assert!(assistant_desc.starts_with("The assistant ID from the available assistants catalog"));
        assert!(!assistant_desc.contains("preset assistant ID"));
    }
}
