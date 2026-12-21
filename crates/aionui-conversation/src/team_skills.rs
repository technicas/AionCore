//! Team skill change primitive (REQ-036).
//!
//! `ConversationService::apply_team_skill_change` is the single write path for
//! team-managed skills on a member conversation:
//! - validates and normalizes every requested skill name against the user's
//!   skill catalog (exact bare name first, then a single `plugin:name` prefix
//!   stripped);
//! - only ever removes skills that were previously team-assigned (assistant
//!   defaults / auto-inject skills are never removed);
//! - persists `extra.skills`, `extra.team_assigned_skills`,
//!   `extra.team_skill_assignments` (bounded audit trail) and bumps
//!   `extra.skills_revision` so the runtime rebuilds on the member's next turn;
//! - rebuilds the per-conversation skill view directory and broadcasts
//!   `conversation.listChanged(updated)`.
//!
//! The external PATCH invariant (`extra.skills` immutable post-creation) stays
//! intact; only this internal primitive writes the snapshot.

use aionui_common::now_ms;
use aionui_db::{ConversationRowUpdate, models::ConversationRow};
use serde_json::{Map, Value, json};
use tracing::{info, warn};

use crate::error::ConversationError;
use crate::service::ConversationService;
use crate::skill_snapshot::backfill_skills_if_missing;

/// Maximum accepted length of a single skill name (characters).
pub const MAX_TEAM_SKILL_NAME_CHARS: usize = 128;
/// Maximum number of skills accepted in one add/remove/request call.
pub const MAX_TEAM_SKILLS_PER_CALL: usize = 20;
/// Maximum number of `available_skills` names echoed in an unknown-skill error.
const MAX_AVAILABLE_SKILLS_ECHO: usize = 100;
/// Maximum number of audit entries kept in `extra.team_skill_assignments`.
const MAX_SKILL_ASSIGNMENT_AUDIT: usize = 200;

/// One normalized skill catalog entry exposed to the team layer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TeamSkillCatalogItem {
    pub name: String,
    pub description: String,
    pub source: String,
    pub auto_inject: bool,
}

/// Actor recorded in `team_assigned_skills` / audit entries / WS payloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TeamSkillActorKind {
    Lead,
    User,
    MemberRequest,
}

impl TeamSkillActorKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Lead => "lead",
            Self::User => "user",
            Self::MemberRequest => "member_request",
        }
    }
}

/// Input for [`ConversationService::apply_team_skill_change`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TeamSkillChangeRequest {
    pub user_id: String,
    pub conversation_id: String,
    pub add: Vec<String>,
    pub remove: Vec<String>,
    pub actor_kind: TeamSkillActorKind,
    pub actor_slot_id: Option<String>,
    pub request_id: Option<String>,
    /// Free-form source tag for the audit trail (e.g. `team_set_agent_skills`,
    /// `team_send_message`, `skill_request`, `team_task:<id>`).
    pub source: String,
}

/// Outcome of a successful skill change.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TeamSkillChangeOutcome {
    /// Full member skill snapshot (bare names, display order).
    pub skills: Vec<String>,
    /// Subset of `skills` currently team-assigned.
    pub assigned_skills: Vec<String>,
    pub added: Vec<String>,
    pub already_present: Vec<String>,
    pub removed: Vec<String>,
    /// Whether the snapshot actually changed (and the revision was bumped).
    pub changed: bool,
}

/// Structured failure of the team skill primitive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TeamSkillChangeError {
    ConversationNotFound {
        conversation_id: String,
    },
    /// One or more names are not in the user's skill catalog.
    UnknownSkills {
        unknown: Vec<String>,
        available: Vec<String>,
    },
    /// Removal targets that are not currently team-assigned (assistant
    /// defaults, auto-inject skills or never-assigned names).
    NotRemovable {
        skills: Vec<String>,
    },
    InvalidRequest(String),
    Internal(String),
}

/// Snapshot of a member conversation's skill fields.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ConversationTeamSkillSnapshot {
    pub skills: Vec<String>,
    pub assigned_skills: Vec<String>,
}

impl ConversationService {
    /// Lists the user's available skills (sorted by name, description truncated
    /// to 200 characters) for team assignment / request / UI tooltips.
    pub async fn list_team_skill_catalog(&self, user_id: &str) -> Vec<TeamSkillCatalogItem> {
        let mut items: Vec<TeamSkillCatalogItem> = self
            .skill_resolver()
            .list_skills_for_user(user_id)
            .await
            .into_iter()
            .map(|item| TeamSkillCatalogItem {
                name: item.name,
                description: truncate_chars(&item.description, 200),
                source: item.source,
                auto_inject: item.auto_inject,
            })
            .collect();
        items.sort_by(|a, b| a.name.cmp(&b.name));
        items
    }

    /// Normalizes and validates skill names against the user's catalog.
    ///
    /// - trims input; rejects empty / path-shaped (`/`, `\`, `..`) / control /
    ///   overlength (>128 chars) names with [`TeamSkillChangeError::InvalidRequest`];
    /// - matches the raw name exactly first, then strips one `prefix:` when the
    ///   raw name contains exactly one colon and matches the suffix;
    /// - deduplicates while preserving first-seen order;
    /// - unknown names fail with `UnknownSkills` (plus a truncated `available`
    ///   list).
    pub async fn normalize_team_skill_names(
        &self,
        user_id: &str,
        raw: &[String],
    ) -> Result<Vec<String>, TeamSkillChangeError> {
        if raw.len() > MAX_TEAM_SKILLS_PER_CALL {
            return Err(TeamSkillChangeError::InvalidRequest(format!(
                "at most {MAX_TEAM_SKILLS_PER_CALL} skills are allowed per call"
            )));
        }
        let catalog = self.skill_resolver().list_skills_for_user(user_id).await;
        let catalog_names: std::collections::HashSet<&str> = catalog.iter().map(|item| item.name.as_str()).collect();

        let mut normalized: Vec<String> = Vec::new();
        let mut unknown: Vec<String> = Vec::new();
        for raw_name in raw {
            let trimmed = raw_name.trim();
            if trimmed.is_empty()
                || trimmed.chars().count() > MAX_TEAM_SKILL_NAME_CHARS
                || trimmed.contains('/')
                || trimmed.contains('\\')
                || trimmed.contains("..")
                || trimmed.chars().any(char::is_control)
            {
                return Err(TeamSkillChangeError::InvalidRequest(format!(
                    "invalid skill name: {raw_name:?}"
                )));
            }
            let matched = if catalog_names.contains(trimmed) {
                Some(trimmed.to_owned())
            } else if trimmed.matches(':').count() == 1 {
                let (_, suffix) = trimmed.split_once(':').unwrap_or(("", ""));
                (!suffix.is_empty() && catalog_names.contains(suffix)).then(|| suffix.to_owned())
            } else {
                None
            };
            match matched {
                Some(name) => {
                    if !normalized.iter().any(|existing| existing == &name) {
                        normalized.push(name);
                    }
                }
                None => {
                    if !unknown.iter().any(|existing| existing == trimmed) {
                        unknown.push(trimmed.to_owned());
                    }
                }
            }
        }
        if !unknown.is_empty() {
            let mut available: Vec<String> = catalog.iter().map(|item| item.name.clone()).collect();
            available.sort();
            available.truncate(MAX_AVAILABLE_SKILLS_ECHO);
            return Err(TeamSkillChangeError::UnknownSkills { unknown, available });
        }
        Ok(normalized)
    }

    /// Applies an add/remove skill change to one member conversation.
    ///
    /// Validation is fail-closed: all names are normalized first, every removal
    /// target is checked to be currently team-assigned before anything mutates,
    /// and only then are the snapshot, provenance, audit trail and revision
    /// written together in one row update.
    pub async fn apply_team_skill_change(
        &self,
        request: TeamSkillChangeRequest,
    ) -> Result<TeamSkillChangeOutcome, TeamSkillChangeError> {
        let row = self
            .conversation_repo()
            .get(&request.user_id, &request.conversation_id)
            .await
            .map_err(|error| TeamSkillChangeError::Internal(error.to_string()))?
            .ok_or_else(|| TeamSkillChangeError::ConversationNotFound {
                conversation_id: request.conversation_id.clone(),
            })?;
        let mut extra: Value = serde_json::from_str(&row.extra).unwrap_or_else(|_| json!({}));
        if !extra.is_object() {
            extra = json!({});
        }

        let add = self.normalize_team_skill_names(&request.user_id, &request.add).await?;
        let remove = self
            .normalize_team_skill_names(&request.user_id, &request.remove)
            .await?;
        if let Some(overlap) = add.iter().find(|name| remove.iter().any(|other| other == *name)) {
            return Err(TeamSkillChangeError::InvalidRequest(format!(
                "skill cannot be in both add and remove: {overlap}"
            )));
        }

        let auto_inject = self.skill_resolver().auto_inject_names().await;
        let extra_mutated = backfill_skills_if_missing(&mut extra, &auto_inject);

        let mut skills = parse_skill_names(&extra);
        let mut assigned_entries = parse_assigned_entries(&extra);
        let assigned_names = assigned_entry_names(&assigned_entries);

        // Validate every removal target before mutating anything.
        let mut not_removable: Vec<String> = Vec::new();
        for name in &remove {
            let is_assigned = assigned_names.iter().any(|existing| existing == name);
            let is_auto_inject = auto_inject.iter().any(|existing| existing == name);
            if !is_assigned || is_auto_inject {
                not_removable.push(name.clone());
            }
        }
        if !not_removable.is_empty() {
            return Err(TeamSkillChangeError::NotRemovable { skills: not_removable });
        }

        let mut added: Vec<String> = Vec::new();
        let mut already_present: Vec<String> = Vec::new();
        for name in &add {
            if skills.iter().any(|existing| existing == name) {
                already_present.push(name.clone());
                continue;
            }
            skills.push(name.clone());
            added.push(name.clone());
            assigned_entries.push(assignment_entry(
                name,
                request.actor_kind,
                request.actor_slot_id.as_deref(),
                request.request_id.as_deref(),
                &request.source,
            ));
        }

        let mut removed: Vec<String> = Vec::new();
        for name in &remove {
            skills.retain(|existing| existing != name);
            assigned_entries.retain(|entry| assigned_entry_name(entry).as_deref() != Some(name.as_str()));
            removed.push(name.clone());
        }

        let snapshot_changed = !added.is_empty() || !removed.is_empty();
        let now = now_ms();

        if snapshot_changed && let Some(obj) = extra.as_object_mut() {
            obj.insert(
                "skills".to_owned(),
                Value::Array(skills.iter().cloned().map(Value::String).collect()),
            );
            obj.insert(
                "team_assigned_skills".to_owned(),
                Value::Array(assigned_entries.clone()),
            );
            append_assignment_audit(
                obj,
                &added,
                &removed,
                request.actor_kind,
                request.actor_slot_id.as_deref(),
                request.request_id.as_deref(),
                &request.source,
                now,
            );
            let current_revision = obj.get("skills_revision").and_then(Value::as_u64).unwrap_or(0);
            obj.insert("skills_revision".to_owned(), Value::from(current_revision + 1));
        }

        if snapshot_changed || extra_mutated {
            let serialized = serde_json::to_string(&extra)
                .map_err(|error| TeamSkillChangeError::Internal(format!("Failed to serialize extra: {error}")))?;
            let update = ConversationRowUpdate {
                extra: Some(serialized),
                updated_at: Some(now),
                ..Default::default()
            };
            self.conversation_repo()
                .update(&request.user_id, &request.conversation_id, &update)
                .await
                .map_err(|error| TeamSkillChangeError::Internal(error.to_string()))?;
        }

        if snapshot_changed {
            self.refresh_skill_view_after_change(&request.user_id, &request.conversation_id, &skills)
                .await;
            self.broadcast_list_changed(&request.user_id, &request.conversation_id, "updated", None);
        }

        if snapshot_changed {
            let current_revision = extra.get("skills_revision").and_then(Value::as_u64).unwrap_or(0);
            info!(
                conversation_id = %request.conversation_id,
                actor_kind = request.actor_kind.as_str(),
                actor_slot_id = request.actor_slot_id.as_deref().unwrap_or(""),
                request_id = request.request_id.as_deref().unwrap_or(""),
                source = %request.source,
                added = ?added,
                removed = ?removed,
                already_present = ?already_present,
                skills_revision = current_revision,
                "team skill snapshot updated"
            );
        }

        Ok(TeamSkillChangeOutcome {
            skills: skills.clone(),
            assigned_skills: assigned_entry_names(&assigned_entries),
            added,
            already_present,
            removed,
            changed: snapshot_changed,
        })
    }

    /// Reads a conversation's member-skill snapshot. Returns `None` when the
    /// row has no `extra.skills` key (legacy row; the caller must not guess).
    pub async fn conversation_team_skill_snapshot(
        &self,
        user_id: &str,
        conversation_id: &str,
    ) -> Result<Option<ConversationTeamSkillSnapshot>, ConversationError> {
        let row = self
            .conversation_repo()
            .get(user_id, conversation_id)
            .await?
            .ok_or_else(|| ConversationError::NotFound {
                id: conversation_id.to_owned(),
            })?;
        Ok(team_skill_snapshot_from_row(&row))
    }

    async fn refresh_skill_view_after_change(&self, user_id: &str, conversation_id: &str, skills: &[String]) {
        if skills.is_empty() {
            self.skill_resolver().remove_skill_view(user_id, conversation_id).await;
            return;
        }
        let resolved = self.skill_resolver().resolve_skills_for_user(user_id, skills).await;
        if resolved.is_empty() {
            warn!(
                conversation_id = %conversation_id,
                "team skill change: no skill resolved; keeping the existing skill view"
            );
            return;
        }
        self.skill_resolver()
            .sync_skill_view(user_id, conversation_id, &resolved)
            .await;
    }
}

fn parse_skill_names(extra: &Value) -> Vec<String> {
    extra
        .get("skills")
        .and_then(Value::as_array)
        .map(|items| items.iter().filter_map(Value::as_str).map(ToOwned::to_owned).collect())
        .unwrap_or_default()
}

fn parse_assigned_entries(extra: &Value) -> Vec<Value> {
    extra
        .get("team_assigned_skills")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

fn assigned_entry_name(entry: &Value) -> Option<String> {
    match entry {
        Value::String(name) => Some(name.clone()),
        Value::Object(obj) => obj
            .get("skill")
            .or_else(|| obj.get("name"))
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        _ => None,
    }
}

fn assigned_entry_names(entries: &[Value]) -> Vec<String> {
    let mut names = Vec::new();
    for entry in entries {
        if let Some(name) = assigned_entry_name(entry)
            && !names.iter().any(|existing| existing == &name)
        {
            names.push(name);
        }
    }
    names
}

fn assignment_entry(
    skill: &str,
    actor: TeamSkillActorKind,
    actor_slot_id: Option<&str>,
    request_id: Option<&str>,
    source: &str,
) -> Value {
    let mut map = Map::new();
    map.insert("skill".to_owned(), Value::String(skill.to_owned()));
    map.insert("by_kind".to_owned(), Value::String(actor.as_str().to_owned()));
    if let Some(slot_id) = actor_slot_id {
        map.insert("by_slot_id".to_owned(), Value::String(slot_id.to_owned()));
    }
    if let Some(request_id) = request_id {
        map.insert("request_id".to_owned(), Value::String(request_id.to_owned()));
    }
    map.insert("source".to_owned(), Value::String(source.to_owned()));
    map.insert("at_ms".to_owned(), Value::from(now_ms()));
    Value::Object(map)
}

#[allow(clippy::too_many_arguments)]
fn append_assignment_audit(
    obj: &mut Map<String, Value>,
    added: &[String],
    removed: &[String],
    actor: TeamSkillActorKind,
    actor_slot_id: Option<&str>,
    request_id: Option<&str>,
    source: &str,
    at_ms: i64,
) {
    let mut audit: Vec<Value> = obj
        .get("team_skill_assignments")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let push = |audit: &mut Vec<Value>, skill: &str, action: &str| {
        let mut entry = Map::new();
        entry.insert("skill".to_owned(), Value::String(skill.to_owned()));
        entry.insert("action".to_owned(), Value::String(action.to_owned()));
        entry.insert("by_kind".to_owned(), Value::String(actor.as_str().to_owned()));
        if let Some(slot_id) = actor_slot_id {
            entry.insert("by_slot_id".to_owned(), Value::String(slot_id.to_owned()));
        }
        if let Some(request_id) = request_id {
            entry.insert("request_id".to_owned(), Value::String(request_id.to_owned()));
        }
        entry.insert("source".to_owned(), Value::String(source.to_owned()));
        entry.insert("at_ms".to_owned(), Value::from(at_ms));
        audit.push(Value::Object(entry));
    };
    for skill in added {
        push(&mut audit, skill, "add");
    }
    for skill in removed {
        push(&mut audit, skill, "remove");
    }
    if audit.len() > MAX_SKILL_ASSIGNMENT_AUDIT {
        let overflow = audit.len() - MAX_SKILL_ASSIGNMENT_AUDIT;
        audit.drain(0..overflow);
    }
    obj.insert("team_skill_assignments".to_owned(), Value::Array(audit));
}

fn team_skill_snapshot_from_row(row: &ConversationRow) -> Option<ConversationTeamSkillSnapshot> {
    let extra: Value = serde_json::from_str(&row.extra).ok()?;
    let has_skills = extra.get("skills").is_some_and(Value::is_array);
    if !has_skills {
        return None;
    }
    let skills = parse_skill_names(&extra);
    let assigned_skills = assigned_entry_names(&parse_assigned_entries(&extra));
    Some(ConversationTeamSkillSnapshot {
        skills,
        assigned_skills,
    })
}

fn truncate_chars(value: &str, max_chars: usize) -> String {
    if value.chars().count() <= max_chars {
        return value.to_owned();
    }
    let mut out: String = value.chars().take(max_chars).collect();
    out.push('…');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn assigned_entry_name_accepts_bare_and_object_entries() {
        assert_eq!(assigned_entry_name(&json!("cron")), Some("cron".to_owned()));
        assert_eq!(
            assigned_entry_name(&json!({"skill": "pdf", "by_kind": "lead"})),
            Some("pdf".to_owned())
        );
        assert_eq!(assigned_entry_name(&json!({"name": "again"})), Some("again".to_owned()));
        assert_eq!(assigned_entry_name(&json!({"other": "x"})), None);
    }

    #[test]
    fn truncate_chars_bounds_long_descriptions() {
        let long = "a".repeat(205);
        let truncated = truncate_chars(&long, 200);
        assert_eq!(truncated.chars().count(), 201);
        assert!(truncated.ends_with('…'));
        assert_eq!(truncate_chars("short", 200), "short");
    }

    #[test]
    fn audit_append_caps_entries_at_limit() {
        let mut obj = Map::new();
        for index in 0..=MAX_SKILL_ASSIGNMENT_AUDIT {
            let added = vec![format!("skill-{index}")];
            append_assignment_audit(
                &mut obj,
                &added,
                &[],
                TeamSkillActorKind::Lead,
                Some("lead-1"),
                None,
                "test",
                index as i64,
            );
        }
        let audit = obj["team_skill_assignments"].as_array().unwrap();
        assert_eq!(audit.len(), MAX_SKILL_ASSIGNMENT_AUDIT);
        assert_eq!(audit[0]["skill"], json!("skill-1"));
        assert_eq!(
            audit[MAX_SKILL_ASSIGNMENT_AUDIT - 1]["skill"],
            json!(format!("skill-{MAX_SKILL_ASSIGNMENT_AUDIT}"))
        );
    }
}
