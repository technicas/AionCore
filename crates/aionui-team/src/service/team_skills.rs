//! REQ-036 team skills: set/list/request/review tools + HTTP endpoints.
//!
//! All skill mutations funnel through
//! [`TeamConversationProvisioningPort::apply_team_skill_change`], which delegates
//! to `ConversationService::apply_team_skill_change`. This module owns the
//! request lifecycle (`team_skill_requests`), authorization checks, limits,
//! audit logging, and the `team.agentSkillsChanged` / `team.skillRequestChanged`
//! WebSocket events.

use std::sync::Arc;

use aionui_api_types::{
    RemoveTaskSkillRequest, SetAgentSkillsRequest, SetAgentSkillsResponse, TeamAgentSkillsChangedPayload,
    TeamSkillCatalogEntry, TeamSkillCatalogResponse, TeamSkillRequestChange, TeamSkillRequestCreatedResponse,
    TeamSkillRequestDecisionRequest, TeamSkillRequestDecisionResponse, TeamSkillRequestListResponse,
    TeamSkillRequestResponse, TeamSkillRequestStatus, TeamTaskResponse,
};
use aionui_common::{generate_id, now_ms};
use aionui_db::models::TeamSkillRequestRow;
use aionui_db::{DecideTeamSkillRequestParams, ITeamSkillRequestRepository, UpdateTaskParams};
use serde_json::Value;
use tracing::{info, warn};

use super::TeamSessionService;
use crate::activity_mapping::task_to_response;
use crate::error::TeamError;
use crate::events::TeamEventEmitter;
use crate::member_runtime::MemberRuntimeSnapshot;
use crate::provisioning::{TeamConversationSkills, TeamSkillChangeInput, TeamSkillChangeOutput};
use crate::task_board::metadata_with_skills;
use crate::types::{Team, TeamAgent, TeamTask, TeammateRole};

/// Maximum skills per request / add / remove list.
pub const MAX_TEAM_SKILLS_PER_CALL: usize = 20;
/// Maximum characters in a request / decision reason.
pub const MAX_SKILL_REQUEST_REASON_CHARS: usize = 500;
/// Maximum concurrent pending requests per requester slot.
pub const MAX_PENDING_REQUESTS_PER_SLOT: i64 = 3;
/// Maximum new requests per requester slot within [`REQUEST_RATE_WINDOW_MS`].
pub const MAX_REQUESTS_PER_SLOT_WINDOW: i64 = 5;
pub const REQUEST_RATE_WINDOW_MS: i64 = 10 * 60 * 1000;
/// Maximum pending requests per team.
pub const MAX_PENDING_REQUESTS_PER_TEAM: i64 = 50;
pub const DEFAULT_SKILL_REQUEST_LIMIT: i64 = 50;
pub const MAX_SKILL_REQUEST_LIMIT: i64 = 200;

impl TeamSessionService {
    fn skill_request_repo(&self) -> Result<Arc<dyn ITeamSkillRequestRepository>, TeamError> {
        self.skill_request_repo
            .read()
            .ok()
            .and_then(|guard| guard.clone())
            .ok_or_else(|| TeamError::SkillUnsupported("team skill request store is unavailable".into()))
    }

    fn skill_request_repo_opt(&self) -> Option<Arc<dyn ITeamSkillRequestRepository>> {
        self.skill_request_repo.read().ok().and_then(|guard| guard.clone())
    }

    fn skill_emitter(&self, team_id: &str, user_id: &str) -> TeamEventEmitter {
        TeamEventEmitter::new(team_id.to_owned(), user_id.to_owned(), self.broadcaster.clone())
    }

    async fn load_team_for_agent_tool(&self, team_id: &str) -> Result<(String, Team), TeamError> {
        let user_id = self.team_owner_user_id(team_id).await?;
        let row = self.load_owned_team_row(&user_id, team_id).await?;
        let team = Team::from_row(&row)?;
        Ok((user_id, team))
    }

    fn slot_is_removing(&self, team_id: &str, slot_id: &str) -> bool {
        self.sessions.get(team_id).is_some_and(|entry| {
            matches!(
                entry.session.member_runtimes().snapshot(slot_id),
                MemberRuntimeSnapshot::Removing { .. }
            )
        })
    }

    async fn member_skill_snapshot(&self, user_id: &str, conversation_id: &str) -> TeamConversationSkills {
        match self
            .conversation_port
            .conversation_team_skills(user_id, conversation_id)
            .await
        {
            Ok(snapshot) => snapshot.unwrap_or_default(),
            Err(error) => {
                warn!(
                    conversation_id,
                    error = %error,
                    "team skill snapshot read failed; reporting an empty snapshot"
                );
                TeamConversationSkills::default()
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_member_skill_change(
        &self,
        user_id: &str,
        team_id: &str,
        agent: &TeamAgent,
        add: Vec<String>,
        remove: Vec<String>,
        actor_kind: &str,
        actor_slot_id: Option<&str>,
        request_id: Option<&str>,
        source: &str,
    ) -> Result<TeamSkillChangeOutput, TeamError> {
        let outcome = self
            .conversation_port
            .apply_team_skill_change(TeamSkillChangeInput {
                user_id: user_id.to_owned(),
                conversation_id: agent.conversation_id.clone(),
                add,
                remove,
                actor_kind: actor_kind.to_owned(),
                actor_slot_id: actor_slot_id.map(str::to_owned),
                request_id: request_id.map(str::to_owned),
                source: source.to_owned(),
            })
            .await?;
        if outcome.changed {
            self.skill_emitter(team_id, user_id)
                .broadcast_agent_skills_changed(TeamAgentSkillsChangedPayload {
                    team_id: team_id.to_owned(),
                    slot_id: agent.slot_id.clone(),
                    conversation_id: agent.conversation_id.clone(),
                    skills: outcome.skills.clone(),
                    assigned_skills: outcome.assigned_skills.clone(),
                    actor_kind: actor_kind.to_owned(),
                    actor_slot_id: actor_slot_id.map(str::to_owned),
                    request_id: request_id.map(str::to_owned),
                });
            info!(
                team_id = %team_id,
                slot_id = %agent.slot_id,
                actor_kind = %actor_kind,
                source = %source,
                added = ?outcome.added,
                removed = ?outcome.removed,
                "team member skills updated"
            );
        }
        Ok(outcome)
    }

    // -----------------------------------------------------------------------
    // HTTP + tool APIs
    // -----------------------------------------------------------------------

    /// `GET /api/teams/{id}/skills` and `team_list_skills`.
    pub async fn list_team_skills(&self, user_id: &str, team_id: &str) -> Result<TeamSkillCatalogResponse, TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        let items: Vec<TeamSkillCatalogEntry> = self
            .conversation_port
            .list_team_skill_catalog(user_id)
            .await?
            .into_iter()
            .map(|item| TeamSkillCatalogEntry {
                name: item.name,
                description: item.description,
                source: item.source,
                auto_inject: item.auto_inject,
            })
            .collect();
        Ok(TeamSkillCatalogResponse { skills: items })
    }

    /// `team_list_skills` tool entry point (AnyTeamAgent).
    pub async fn list_team_skills_from_agent(
        &self,
        team_id: &str,
        caller_slot_id: &str,
    ) -> Result<TeamSkillCatalogResponse, TeamError> {
        let (user_id, team) = self.load_team_for_agent_tool(team_id).await?;
        if !team.agents.iter().any(|agent| agent.slot_id == caller_slot_id) {
            return Err(TeamError::AgentNotFound(caller_slot_id.to_owned()));
        }
        self.list_team_skills(&user_id, team_id).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn set_agent_skills_internal(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
        add: Vec<String>,
        remove: Vec<String>,
        actor_kind: &str,
        actor_slot_id: Option<&str>,
        source: &str,
    ) -> Result<SetAgentSkillsResponse, TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;
        let agent = team
            .agents
            .iter()
            .find(|agent| agent.slot_id == slot_id)
            .cloned()
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        if self.slot_is_removing(team_id, slot_id) {
            return Err(TeamError::MemberRemoving {
                slot_id: slot_id.to_owned(),
            });
        }
        if add.is_empty() && remove.is_empty() {
            return Err(TeamError::InvalidRequest(
                "at least one of add or remove must be non-empty".into(),
            ));
        }
        if add.len() > MAX_TEAM_SKILLS_PER_CALL || remove.len() > MAX_TEAM_SKILLS_PER_CALL {
            return Err(TeamError::InvalidRequest(format!(
                "at most {MAX_TEAM_SKILLS_PER_CALL} skills are allowed per add/remove list"
            )));
        }
        let outcome = self
            .apply_member_skill_change(
                user_id,
                team_id,
                &agent,
                add,
                remove,
                actor_kind,
                actor_slot_id,
                None,
                source,
            )
            .await?;
        Ok(SetAgentSkillsResponse {
            team_id: team_id.to_owned(),
            slot_id: agent.slot_id,
            conversation_id: agent.conversation_id,
            skills: outcome.skills,
            assigned_skills: outcome.assigned_skills,
            added: outcome.added,
            already_present: outcome.already_present,
            removed: outcome.removed,
        })
    }

    /// `POST /api/teams/{id}/agent-skills` (team owner = actor kind `user`).
    pub async fn set_agent_skills_http(
        &self,
        user_id: &str,
        team_id: &str,
        request: SetAgentSkillsRequest,
    ) -> Result<SetAgentSkillsResponse, TeamError> {
        self.set_agent_skills_internal(
            user_id,
            team_id,
            &request.slot_id,
            request.add.unwrap_or_default(),
            request.remove.unwrap_or_default(),
            "user",
            None,
            "http_agent_skills",
        )
        .await
    }

    /// Validates and normalizes skill names for a Lead-only caller
    /// (`team_send_message.skills` / `team_task_*.skills`). Teammates passing
    /// the field are rejected before anything is written.
    pub async fn normalize_skills_from_agent(
        &self,
        team_id: &str,
        caller_slot_id: &str,
        caller_role: TeammateRole,
        skills: &[String],
    ) -> Result<Vec<String>, TeamError> {
        if caller_role != TeammateRole::Lead {
            return Err(TeamError::Forbidden(
                "Only Lead can pass skills to team send/task tools".into(),
            ));
        }
        if skills.len() > MAX_TEAM_SKILLS_PER_CALL {
            return Err(TeamError::InvalidRequest(format!(
                "at most {MAX_TEAM_SKILLS_PER_CALL} skills are allowed"
            )));
        }
        let (user_id, team) = self.load_team_for_agent_tool(team_id).await?;
        if !team.agents.iter().any(|agent| agent.slot_id == caller_slot_id) {
            return Err(TeamError::AgentNotFound(caller_slot_id.to_owned()));
        }
        self.conversation_port
            .normalize_team_skill_names(&user_id, skills)
            .await
    }

    /// Lead-only implicit skill activation (message `skills`, task skills on
    /// assignment). Uses the same primitive as `team_set_agent_skills`.
    #[allow(clippy::too_many_arguments)]
    pub async fn assign_skills_from_agent(
        &self,
        team_id: &str,
        caller_slot_id: &str,
        caller_role: TeammateRole,
        target_slot_id: &str,
        add: Vec<String>,
        source: &str,
    ) -> Result<TeamSkillChangeOutput, TeamError> {
        if caller_role != TeammateRole::Lead {
            return Err(TeamError::Forbidden(
                "Only Lead can assign skills through team send/task tools".into(),
            ));
        }
        if add.is_empty() {
            return Ok(TeamSkillChangeOutput::default());
        }
        let (user_id, team) = self.load_team_for_agent_tool(team_id).await?;
        let target = team
            .agents
            .iter()
            .find(|agent| agent.slot_id == target_slot_id)
            .cloned()
            .ok_or_else(|| TeamError::AgentNotFound(target_slot_id.to_owned()))?;
        if self.slot_is_removing(team_id, target_slot_id) {
            return Err(TeamError::MemberRemoving {
                slot_id: target_slot_id.to_owned(),
            });
        }
        self.apply_member_skill_change(
            &user_id,
            team_id,
            &target,
            add,
            Vec::new(),
            "lead",
            Some(caller_slot_id),
            None,
            source,
        )
        .await
    }

    /// `team_set_agent_skills` tool entry point (LeadOnly).
    #[allow(clippy::too_many_arguments)]
    pub async fn set_agent_skills_from_agent(
        &self,
        team_id: &str,
        caller_slot_id: &str,
        caller_role: TeammateRole,
        target_slot_id: &str,
        add: Vec<String>,
        remove: Vec<String>,
    ) -> Result<SetAgentSkillsResponse, TeamError> {
        if caller_role != TeammateRole::Lead {
            return Err(TeamError::Forbidden("Only Lead can use team_set_agent_skills".into()));
        }
        let (user_id, _team) = self.load_team_for_agent_tool(team_id).await?;
        self.set_agent_skills_internal(
            &user_id,
            team_id,
            target_slot_id,
            add,
            remove,
            "lead",
            Some(caller_slot_id),
            "team_set_agent_skills",
        )
        .await
    }

    /// `team_request_skills` tool entry point (AnyTeamAgent). Never mutates the
    /// caller's skills — only writes a pending row.
    pub async fn request_skills_from_agent(
        &self,
        team_id: &str,
        caller_slot_id: &str,
        skills: Vec<String>,
        reason: Option<String>,
    ) -> Result<TeamSkillRequestCreatedResponse, TeamError> {
        let (user_id, team) = self.load_team_for_agent_tool(team_id).await?;
        let requester = team
            .agents
            .iter()
            .find(|agent| agent.slot_id == caller_slot_id)
            .cloned()
            .ok_or_else(|| TeamError::AgentNotFound(caller_slot_id.to_owned()))?;
        if skills.is_empty() {
            return Err(TeamError::InvalidRequest("skills must not be empty".into()));
        }
        if skills.len() > MAX_TEAM_SKILLS_PER_CALL {
            return Err(TeamError::InvalidRequest(format!(
                "at most {MAX_TEAM_SKILLS_PER_CALL} skills are allowed per request"
            )));
        }
        let reason = normalize_reason(reason)?;
        let mut normalized = self
            .conversation_port
            .normalize_team_skill_names(&user_id, &skills)
            .await?;
        normalized.sort();
        normalized.dedup();

        let snapshot = self.member_skill_snapshot(&user_id, &requester.conversation_id).await;
        if normalized
            .iter()
            .all(|skill| snapshot.skills.iter().any(|existing| existing == skill))
        {
            return Err(TeamError::InvalidRequest(format!(
                "Skills already enabled: {}",
                normalized.join(", ")
            )));
        }

        let repo = self.skill_request_repo()?;
        let skills_json = serde_json::to_string(&normalized)?;
        if let Some(existing) = repo
            .find_pending_skill_request_by_skills(team_id, caller_slot_id, &skills_json)
            .await?
        {
            return Ok(TeamSkillRequestCreatedResponse {
                request_id: existing.id,
                status: TeamSkillRequestStatus::Pending,
                skills: normalized,
                created_at: existing.created_at,
            });
        }

        let now = now_ms();
        let pending_for_slot = repo
            .count_pending_skill_requests_for_slot(team_id, caller_slot_id)
            .await?;
        if pending_for_slot >= MAX_PENDING_REQUESTS_PER_SLOT {
            return Err(TeamError::SkillRequestLimit(format!(
                "slot already has {pending_for_slot} pending skill requests (max {MAX_PENDING_REQUESTS_PER_SLOT})"
            )));
        }
        let created_recently = repo
            .count_skill_requests_created_since(team_id, caller_slot_id, now - REQUEST_RATE_WINDOW_MS)
            .await?;
        if created_recently >= MAX_REQUESTS_PER_SLOT_WINDOW {
            return Err(TeamError::SkillRequestLimit(format!(
                "slot created {created_recently} skill requests in the last 10 minutes (max {MAX_REQUESTS_PER_SLOT_WINDOW})"
            )));
        }
        let pending_for_team = repo.count_pending_skill_requests(team_id).await?;
        if pending_for_team >= MAX_PENDING_REQUESTS_PER_TEAM {
            return Err(TeamError::SkillRequestLimit(format!(
                "team already has {pending_for_team} pending skill requests (max {MAX_PENDING_REQUESTS_PER_TEAM})"
            )));
        }

        let row = TeamSkillRequestRow {
            id: generate_id(),
            team_id: team_id.to_owned(),
            requester_slot_id: caller_slot_id.to_owned(),
            requester_conversation_id: requester.conversation_id.clone(),
            skills: skills_json,
            reason,
            status: TeamSkillRequestStatus::Pending.as_str().to_owned(),
            decided_by_kind: None,
            decided_by_slot_id: None,
            decision_reason: None,
            applied_skills: None,
            already_present_skills: None,
            created_at: now,
            updated_at: now,
            decided_at: None,
        };
        repo.create_skill_request(&row).await?;
        let response = skill_request_response(&row, &team.agents);
        self.skill_emitter(team_id, &user_id)
            .broadcast_skill_request_changed(response, TeamSkillRequestChange::Created);
        info!(
            team_id = %team_id,
            request_id = %row.id,
            requester_slot_id = %caller_slot_id,
            skill_count = normalized.len(),
            "team skill request created"
        );
        Ok(TeamSkillRequestCreatedResponse {
            request_id: row.id,
            status: TeamSkillRequestStatus::Pending,
            skills: normalized,
            created_at: row.created_at,
        })
    }

    /// `GET /api/teams/{id}/skill-requests` (team owner).
    pub async fn list_skill_requests(
        &self,
        user_id: &str,
        team_id: &str,
        status: Option<&str>,
        limit: Option<i64>,
    ) -> Result<TeamSkillRequestListResponse, TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;
        self.list_skill_requests_for_team(team_id, &team, status, limit).await
    }

    async fn list_skill_requests_for_team(
        &self,
        team_id: &str,
        team: &Team,
        status: Option<&str>,
        limit: Option<i64>,
    ) -> Result<TeamSkillRequestListResponse, TeamError> {
        let status_filter = match status.unwrap_or("pending") {
            "pending" => Some("pending"),
            "approved" => Some("approved"),
            "rejected" => Some("rejected"),
            "cancelled" => Some("cancelled"),
            "all" => None,
            other => {
                return Err(TeamError::InvalidRequest(format!(
                    "unsupported skill request status: {other}"
                )));
            }
        };
        let limit = limit
            .unwrap_or(DEFAULT_SKILL_REQUEST_LIMIT)
            .clamp(1, MAX_SKILL_REQUEST_LIMIT);
        let repo = self.skill_request_repo()?;
        let rows = repo.list_skill_requests(team_id, status_filter, limit).await?;
        let pending_count = repo.count_pending_skill_requests(team_id).await?;
        let requests = rows
            .iter()
            .map(|row| skill_request_response(row, &team.agents))
            .collect();
        Ok(TeamSkillRequestListResponse {
            requests,
            pending_count: pending_count.max(0) as usize,
        })
    }

    /// `team_list_skill_requests` tool entry point (LeadOnly).
    pub async fn list_skill_requests_from_agent(
        &self,
        team_id: &str,
        caller_slot_id: &str,
        caller_role: TeammateRole,
        status: Option<String>,
        limit: Option<i64>,
    ) -> Result<TeamSkillRequestListResponse, TeamError> {
        if caller_role != TeammateRole::Lead {
            return Err(TeamError::Forbidden(
                "Only Lead can use team_list_skill_requests".into(),
            ));
        }
        let (_user_id, team) = self.load_team_for_agent_tool(team_id).await?;
        if !team.agents.iter().any(|agent| agent.slot_id == caller_slot_id) {
            return Err(TeamError::AgentNotFound(caller_slot_id.to_owned()));
        }
        self.list_skill_requests_for_team(team_id, &team, status.as_deref(), limit)
            .await
    }

    /// `POST /api/teams/{id}/skill-requests/{request_id}/decision` (team owner).
    pub async fn decide_skill_request(
        &self,
        user_id: &str,
        team_id: &str,
        request_id: &str,
        request: TeamSkillRequestDecisionRequest,
    ) -> Result<TeamSkillRequestDecisionResponse, TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;
        self.decide_skill_request_internal(
            user_id,
            team_id,
            &team,
            request_id,
            &request.decision,
            "user",
            None,
            request.reason,
        )
        .await
    }

    /// `team_review_skill_request` tool entry point (LeadOnly).
    #[allow(clippy::too_many_arguments)]
    pub async fn review_skill_request_from_agent(
        &self,
        team_id: &str,
        caller_slot_id: &str,
        caller_role: TeammateRole,
        request_id: &str,
        decision: &str,
        reason: Option<String>,
    ) -> Result<TeamSkillRequestDecisionResponse, TeamError> {
        if caller_role != TeammateRole::Lead {
            return Err(TeamError::Forbidden(
                "Only Lead can use team_review_skill_request".into(),
            ));
        }
        let (user_id, team) = self.load_team_for_agent_tool(team_id).await?;
        if !team.agents.iter().any(|agent| agent.slot_id == caller_slot_id) {
            return Err(TeamError::AgentNotFound(caller_slot_id.to_owned()));
        }
        self.decide_skill_request_internal(
            &user_id,
            team_id,
            &team,
            request_id,
            decision,
            "lead",
            Some(caller_slot_id),
            reason,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn decide_skill_request_internal(
        &self,
        user_id: &str,
        team_id: &str,
        team: &Team,
        request_id: &str,
        decision: &str,
        decider_kind: &str,
        decider_slot_id: Option<&str>,
        reason: Option<String>,
    ) -> Result<TeamSkillRequestDecisionResponse, TeamError> {
        let action = match decision {
            "approve" => "approve",
            "reject" => "reject",
            other => {
                return Err(TeamError::InvalidRequest(format!("unsupported decision: {other}")));
            }
        };
        let reason = normalize_reason(reason)?;
        let repo = self.skill_request_repo()?;
        let row = repo
            .get_skill_request(team_id, request_id)
            .await?
            .ok_or_else(|| TeamError::SkillRequestNotFound(request_id.to_owned()))?;

        let target_status = if action == "approve" { "approved" } else { "rejected" };
        if row.status != TeamSkillRequestStatus::Pending.as_str() {
            if row.status == target_status {
                return self.decision_response_from_row(user_id, &row, &team.agents).await;
            }
            if row.status == TeamSkillRequestStatus::Expired.as_str() {
                return Err(TeamError::SkillRequestExpired(request_id.to_owned()));
            }
            return Err(TeamError::SkillRequestAlreadyDecided(request_id.to_owned()));
        }

        let requester = team
            .agents
            .iter()
            .find(|agent| agent.slot_id == row.requester_slot_id)
            .cloned()
            .ok_or_else(|| TeamError::AgentNotFound(row.requester_slot_id.clone()))?;
        if self.slot_is_removing(team_id, &requester.slot_id) {
            return Err(TeamError::MemberRemoving {
                slot_id: requester.slot_id,
            });
        }

        let now = now_ms();
        let (applied, already_present, member_skills, assigned_skills) = if action == "approve" {
            let requested_skills = parse_json_strings(&row.skills);
            if requested_skills.is_empty() {
                return Err(TeamError::SkillUnsupported("stored skill request has no skills".into()));
            }
            let outcome = self
                .apply_member_skill_change(
                    user_id,
                    team_id,
                    &requester,
                    requested_skills,
                    Vec::new(),
                    decider_kind,
                    decider_slot_id,
                    Some(request_id),
                    "skill_request",
                )
                .await?;
            (
                outcome.added,
                outcome.already_present,
                outcome.skills,
                outcome.assigned_skills,
            )
        } else {
            let snapshot = self.member_skill_snapshot(user_id, &requester.conversation_id).await;
            (Vec::new(), Vec::new(), snapshot.skills, snapshot.assigned_skills)
        };

        let applied_json = if action == "approve" {
            Some(serde_json::to_string(&applied)?)
        } else {
            None
        };
        let already_json = if action == "approve" {
            Some(serde_json::to_string(&already_present)?)
        } else {
            None
        };

        let won = repo
            .decide_pending_skill_request(&DecideTeamSkillRequestParams {
                team_id,
                request_id,
                status: target_status,
                decided_by_kind: Some(decider_kind),
                decided_by_slot_id: decider_slot_id,
                decision_reason: reason.as_deref(),
                applied_skills: applied_json.as_deref(),
                already_present_skills: already_json.as_deref(),
                decided_at: Some(now),
                updated_at: now,
            })
            .await?;

        if !won {
            // Another decider won the conditional update. If it chose the same
            // decision, return its stored result idempotently; otherwise report
            // the conflict.
            let current = repo
                .get_skill_request(team_id, request_id)
                .await?
                .ok_or_else(|| TeamError::SkillRequestNotFound(request_id.to_owned()))?;
            if current.status == target_status {
                warn!(
                    team_id = %team_id,
                    request_id = %request_id,
                    "team skill request decision raced; returning the winning decision"
                );
                return self.decision_response_from_row(user_id, &current, &team.agents).await;
            }
            return Err(TeamError::SkillRequestAlreadyDecided(request_id.to_owned()));
        }

        let mut updated = row;
        updated.status = target_status.to_owned();
        updated.decided_by_kind = Some(decider_kind.to_owned());
        updated.decided_by_slot_id = decider_slot_id.map(str::to_owned);
        updated.decision_reason = reason;
        updated.applied_skills = applied_json;
        updated.already_present_skills = already_json;
        updated.decided_at = Some(now);
        updated.updated_at = now;
        let response_request = skill_request_response(&updated, &team.agents);
        self.skill_emitter(team_id, user_id)
            .broadcast_skill_request_changed(response_request.clone(), TeamSkillRequestChange::Decided);
        info!(
            team_id = %team_id,
            request_id = %request_id,
            decision = %action,
            decided_by_kind = %decider_kind,
            decided_by_slot_id = decider_slot_id.unwrap_or(""),
            applied = ?applied,
            already_present = ?already_present,
            "team skill request decided"
        );
        Ok(TeamSkillRequestDecisionResponse {
            request: response_request,
            applied,
            already_present,
            member_skills,
            assigned_skills,
        })
    }

    async fn decision_response_from_row(
        &self,
        user_id: &str,
        row: &TeamSkillRequestRow,
        agents: &[TeamAgent],
    ) -> Result<TeamSkillRequestDecisionResponse, TeamError> {
        let snapshot = self
            .member_skill_snapshot(user_id, &row.requester_conversation_id)
            .await;
        Ok(TeamSkillRequestDecisionResponse {
            request: skill_request_response(row, agents),
            applied: row
                .applied_skills
                .as_deref()
                .map(parse_json_strings)
                .unwrap_or_default(),
            already_present: row
                .already_present_skills
                .as_deref()
                .map(parse_json_strings)
                .unwrap_or_default(),
            member_skills: snapshot.skills,
            assigned_skills: snapshot.assigned_skills,
        })
    }

    /// `POST /api/teams/{id}/tasks/{task_id}/skills/remove`: removes one skill
    /// from the task's `metadata.skills` (never touches member skills).
    pub async fn remove_task_skill(
        &self,
        user_id: &str,
        team_id: &str,
        task_id: &str,
        request: RemoveTaskSkillRequest,
    ) -> Result<TeamTaskResponse, TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        let skill = request.skill.trim();
        if skill.is_empty() {
            return Err(TeamError::InvalidRequest("skill must not be empty".into()));
        }
        let row = self
            .repo
            .find_task_by_id(user_id, team_id, task_id)
            .await?
            .ok_or_else(|| TeamError::TaskNotFound(task_id.to_owned()))?;
        let task = TeamTask::from_row(&row).map_err(TeamError::Json)?;
        let current_skills = task.skills();
        if !current_skills.iter().any(|existing| existing == skill) {
            // Idempotent: the skill is already absent from the task.
            return Ok(task_to_response(&task));
        }
        let remaining: Vec<String> = current_skills
            .into_iter()
            .filter(|existing| existing != skill)
            .collect();
        let metadata = metadata_with_skills(task.metadata.as_ref(), &remaining)
            .unwrap_or_else(|| Value::Object(Default::default()));
        let metadata_json = serde_json::to_string(&metadata)?;
        self.repo
            .update_task(
                user_id,
                team_id,
                task_id,
                &UpdateTaskParams {
                    metadata: Some(metadata_json),
                    ..Default::default()
                },
            )
            .await?;
        let updated_row = self
            .repo
            .find_task_by_id(user_id, team_id, task_id)
            .await?
            .ok_or_else(|| TeamError::TaskNotFound(task_id.to_owned()))?;
        let updated_task = TeamTask::from_row(&updated_row).map_err(TeamError::Json)?;
        let response = task_to_response(&updated_task);
        self.skill_emitter(team_id, user_id)
            .broadcast_task_changed(response.clone(), aionui_api_types::TeamTaskChange::Updated);
        info!(
            team_id = %team_id,
            task_id = %task_id,
            skill = %skill,
            "task skill removed"
        );
        Ok(response)
    }

    // -----------------------------------------------------------------------
    // Cascade hooks used by remove_agent / remove_team
    // -----------------------------------------------------------------------

    pub(super) async fn delete_skill_requests_for_team(&self, team_id: &str) -> Result<(), TeamError> {
        let Some(repo) = self.skill_request_repo_opt() else {
            return Ok(());
        };
        repo.delete_skill_requests_by_team(team_id).await?;
        Ok(())
    }

    pub(super) async fn cancel_skill_requests_for_removed_member(&self, team_id: &str, slot_id: &str) {
        let Some(repo) = self.skill_request_repo_opt() else {
            return;
        };
        let now = now_ms();
        match repo.cancel_pending_skill_requests_for_slot(team_id, slot_id, now).await {
            Ok(cancelled) => {
                if cancelled.is_empty() {
                    return;
                }
                let user_id = match self.team_owner_user_id(team_id).await {
                    Ok(user_id) => user_id,
                    Err(error) => {
                        warn!(
                            team_id = %team_id,
                            slot_id = %slot_id,
                            error = %error,
                            "skill request cancellation: failed to resolve team owner for broadcast"
                        );
                        return;
                    }
                };
                let team_agents = self
                    .load_owned_team(&user_id, team_id)
                    .await
                    .map(|team| team.agents)
                    .unwrap_or_default();
                let emitter = self.skill_emitter(team_id, &user_id);
                for row in cancelled {
                    let response = skill_request_response(&row, &team_agents);
                    emitter.broadcast_skill_request_changed(response, TeamSkillRequestChange::Cancelled);
                }
                info!(
                    team_id = %team_id,
                    slot_id = %slot_id,
                    "pending skill requests cancelled after member removal"
                );
            }
            Err(error) => {
                warn!(
                    team_id = %team_id,
                    slot_id = %slot_id,
                    error = %error,
                    "failed to cancel pending skill requests after member removal"
                );
            }
        }
    }
}

fn normalize_reason(reason: Option<String>) -> Result<Option<String>, TeamError> {
    let Some(reason) = reason else {
        return Ok(None);
    };
    let trimmed = reason.trim();
    if trimmed.chars().count() > MAX_SKILL_REQUEST_REASON_CHARS {
        return Err(TeamError::InvalidRequest(format!(
            "reason must be at most {MAX_SKILL_REQUEST_REASON_CHARS} characters"
        )));
    }
    if trimmed.is_empty() {
        return Ok(None);
    }
    Ok(Some(trimmed.to_owned()))
}

fn parse_json_strings(raw: &str) -> Vec<String> {
    serde_json::from_str::<Vec<String>>(raw).unwrap_or_default()
}

fn skill_request_response(row: &TeamSkillRequestRow, agents: &[TeamAgent]) -> TeamSkillRequestResponse {
    let skills = parse_json_strings(&row.skills);
    let status = TeamSkillRequestStatus::parse(&row.status).unwrap_or(TeamSkillRequestStatus::Pending);
    let requester_name = resolve_agent_name(agents, &row.requester_slot_id);
    let decided_by_name = row
        .decided_by_slot_id
        .as_deref()
        .and_then(|slot_id| resolve_agent_name(agents, slot_id));
    let applied_skills = row.applied_skills.as_deref().map(parse_json_strings);
    let already_present_skills = row.already_present_skills.as_deref().map(parse_json_strings);
    TeamSkillRequestResponse {
        id: row.id.clone(),
        team_id: row.team_id.clone(),
        requester_slot_id: row.requester_slot_id.clone(),
        requester_name,
        skills,
        reason: row.reason.clone(),
        status,
        created_at: row.created_at,
        updated_at: row.updated_at,
        decided_at: row.decided_at,
        decided_by_kind: row.decided_by_kind.clone(),
        decided_by_slot_id: row.decided_by_slot_id.clone(),
        decided_by_name,
        decision_reason: row.decision_reason.clone(),
        applied_skills,
        already_present_skills,
    }
}

fn resolve_agent_name(agents: &[TeamAgent], slot_id: &str) -> Option<String> {
    agents
        .iter()
        .find(|agent| agent.slot_id == slot_id)
        .map(|agent| agent.name.clone())
        .filter(|name| !name.trim().is_empty())
}
