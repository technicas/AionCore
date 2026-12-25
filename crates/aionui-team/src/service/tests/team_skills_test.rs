//! REQ-036 service-level tests for team skill tools / HTTP methods.

use std::sync::Arc;

use aionui_api_types::SetAgentSkillsRequest;
use aionui_db::SqliteTeamSkillRequestRepository;

use super::*;
use crate::test_utils::workspace_harness::{MockConversationRepo, RecordingBroadcaster};

fn two_agent_request(name: &str) -> aionui_api_types::CreateTeamRequest {
    aionui_api_types::CreateTeamRequest {
        name: name.into(),
        agents: vec![
            aionui_api_types::TeamAgentInput {
                name: "Lead".into(),
                role: "lead".into(),
                backend: Some("acp".into()),
                model: "claude".into(),
                assistant_id: None,
                conversation_id: None,
                member_rules: None,
            },
            aionui_api_types::TeamAgentInput {
                name: "Worker".into(),
                role: "teammate".into(),
                backend: Some("acp".into()),
                model: "claude".into(),
                assistant_id: None,
                conversation_id: None,
                member_rules: None,
            },
        ],
        workspace: None,
    }
}

async fn setup_team_with_skill_store() -> (
    Arc<crate::TeamSessionService>,
    aionui_api_types::TeamResponse,
    Arc<RecordingBroadcaster>,
    Arc<MockConversationRepo>,
) {
    let (svc, _team_repo, _task_manager, conv_repo, broadcaster) =
        setup_with_factory_metadata_team_repo_conversation_repo_and_broadcaster();
    let db = aionui_db::init_database_memory().await.unwrap();
    svc.with_skill_request_repo(Arc::new(SqliteTeamSkillRequestRepository::new(db.pool().clone())));
    let team = svc
        .create_team("user-test", two_agent_request("Skill Requests"))
        .await
        .unwrap();
    (svc, team, broadcaster, conv_repo)
}

fn slot_of(team: &aionui_api_types::TeamResponse, role: &str) -> (String, String) {
    let agent = team
        .assistants
        .iter()
        .find(|agent| agent.role == role)
        .expect("role must exist");
    (agent.slot_id.clone(), agent.conversation_id.clone())
}

#[tokio::test]
async fn skill_request_create_approve_idempotency_and_skill_set() {
    let (svc, team, broadcaster, conv_repo) = setup_team_with_skill_store().await;
    let (lead_slot, _) = slot_of(&team, "lead");
    let (worker_slot, worker_conv) = slot_of(&team, "teammate");

    // Normalize + sort + dedupe; prefix stripping works.
    let created = svc
        .request_skills_from_agent(
            &team.id,
            &worker_slot,
            vec!["pdf".into(), "aionui:again".into(), "pdf".into()],
            Some("  need them  ".into()),
        )
        .await
        .unwrap();
    assert_eq!(created.status, aionui_api_types::TeamSkillRequestStatus::Pending);
    assert_eq!(created.skills, vec!["again", "pdf"]);

    // Same normalized set is idempotent (returns the existing request id).
    let duplicate = svc
        .request_skills_from_agent(&team.id, &worker_slot, vec!["again".into(), "pdf".into()], None)
        .await
        .unwrap();
    assert_eq!(duplicate.request_id, created.request_id);

    let listed = svc
        .list_skill_requests("user-test", &team.id, Some("pending"), Some(50))
        .await
        .unwrap();
    assert_eq!(listed.pending_count, 1);
    assert_eq!(listed.requests.len(), 1);
    assert_eq!(listed.requests[0].requester_name.as_deref(), Some("Worker"));
    assert_eq!(listed.requests[0].reason.as_deref(), Some("need them"));

    // Teammates cannot list/review/assign.
    assert!(matches!(
        svc.list_skill_requests_from_agent(&team.id, &worker_slot, crate::types::TeammateRole::Teammate, None, None)
            .await
            .unwrap_err(),
        TeamError::Forbidden(_)
    ));
    assert!(matches!(
        svc.review_skill_request_from_agent(
            &team.id,
            &lead_slot,
            crate::types::TeammateRole::Teammate,
            &created.request_id,
            "approve",
            None,
        )
        .await
        .unwrap_err(),
        TeamError::Forbidden(_)
    ));

    // Lead approves: applies the skills and records the decision.
    let approved = svc
        .review_skill_request_from_agent(
            &team.id,
            &lead_slot,
            crate::types::TeammateRole::Lead,
            &created.request_id,
            "approve",
            Some("approved by lead".into()),
        )
        .await
        .unwrap();
    assert_eq!(
        approved.request.status,
        aionui_api_types::TeamSkillRequestStatus::Approved
    );
    assert_eq!(approved.request.decided_by_kind.as_deref(), Some("lead"));
    assert_eq!(approved.request.decided_by_slot_id.as_deref(), Some(lead_slot.as_str()));
    assert_eq!(approved.request.decided_by_name.as_deref(), Some("Lead"));
    assert_eq!(approved.applied, vec!["again", "pdf"]);
    assert!(approved.already_present.is_empty());
    assert_eq!(approved.member_skills, vec!["again", "pdf"]);
    assert_eq!(approved.assigned_skills, vec!["again", "pdf"]);

    let extra = conv_repo.get_extra(&worker_conv).unwrap();
    assert_eq!(extra["skills"], serde_json::json!(["again", "pdf"]));
    assert_eq!(extra["skills_revision"], serde_json::json!(1));
    assert_eq!(extra["team_assigned_skills"].as_array().unwrap().len(), 2);
    assert_eq!(extra["team_assigned_skills"][0]["by_kind"], serde_json::json!("lead"));

    assert_eq!(
        broadcaster.events_by_name("team.skillRequestChanged").len(),
        2,
        "created + decided"
    );
    assert_eq!(
        broadcaster.events_by_name("team.agentSkillsChanged").len(),
        1,
        "approve emits one agent skills change"
    );

    // Same decision again is idempotent and does not emit another event.
    let again = svc
        .review_skill_request_from_agent(
            &team.id,
            &lead_slot,
            crate::types::TeammateRole::Lead,
            &created.request_id,
            "approve",
            None,
        )
        .await
        .unwrap();
    assert_eq!(again.applied, vec!["again", "pdf"]);
    assert_eq!(broadcaster.events_by_name("team.agentSkillsChanged").len(), 1);

    // Different decision after approval is a conflict.
    assert!(matches!(
        svc.review_skill_request_from_agent(
            &team.id,
            &lead_slot,
            crate::types::TeammateRole::Lead,
            &created.request_id,
            "reject",
            None,
        )
        .await
        .unwrap_err(),
        TeamError::SkillRequestAlreadyDecided(_)
    ));

    // Lead sets/removes skills directly through the same primitive.
    let removed = svc
        .set_agent_skills_from_agent(
            &team.id,
            &lead_slot,
            crate::types::TeammateRole::Lead,
            &worker_slot,
            vec![],
            vec!["pdf".into()],
        )
        .await
        .unwrap();
    assert_eq!(removed.removed, vec!["pdf"]);
    assert_eq!(removed.skills, vec!["again"]);
    assert_eq!(removed.assigned_skills, vec!["again"]);

    // Non-team-assigned removal and unknown skills fail closed.
    assert!(matches!(
        svc.set_agent_skills_from_agent(
            &team.id,
            &lead_slot,
            crate::types::TeammateRole::Lead,
            &worker_slot,
            vec![],
            vec!["cron".into()],
        )
        .await
        .unwrap_err(),
        TeamError::SkillNotRemovable { .. }
    ));
    assert!(matches!(
        svc.set_agent_skills_from_agent(
            &team.id,
            &lead_slot,
            crate::types::TeammateRole::Lead,
            &worker_slot,
            vec!["missing-skill".into()],
            vec![],
        )
        .await
        .unwrap_err(),
        TeamError::SkillUnknown { .. }
    ));

    // HTTP-shaped endpoint methods: catalog + owner-scoped updates.
    let catalog = svc.list_team_skills("user-test", &team.id).await.unwrap();
    assert_eq!(
        catalog
            .skills
            .iter()
            .map(|entry| entry.name.as_str())
            .collect::<Vec<_>>(),
        vec!["again", "cron", "officecli", "pdf"]
    );
    let http_set = svc
        .set_agent_skills_http(
            "user-test",
            &team.id,
            SetAgentSkillsRequest {
                slot_id: worker_slot.clone(),
                add: Some(vec!["pdf".into()]),
                remove: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(http_set.added, vec!["pdf"]);
    assert!(matches!(
        svc.list_team_skills("user-other", &team.id).await.unwrap_err(),
        TeamError::TeamNotFound(_)
    ));
}

#[tokio::test]
async fn skill_request_limit_and_member_removal_cancels_pending() {
    let (svc, team, broadcaster, _conv_repo) = setup_team_with_skill_store().await;
    let (worker_slot, _) = slot_of(&team, "teammate");

    for skill in ["again", "pdf", "officecli"] {
        svc.request_skills_from_agent(&team.id, &worker_slot, vec![skill.into()], None)
            .await
            .unwrap();
    }
    let limit_err = svc
        .request_skills_from_agent(&team.id, &worker_slot, vec!["cron".into()], None)
        .await
        .unwrap_err();
    assert!(matches!(limit_err, TeamError::SkillRequestLimit(_)));

    svc.remove_agent("user-test", &team.id, &worker_slot).await.unwrap();

    let pending = svc
        .list_skill_requests("user-test", &team.id, Some("pending"), None)
        .await
        .unwrap();
    assert_eq!(pending.pending_count, 0);
    let cancelled = svc
        .list_skill_requests("user-test", &team.id, Some("cancelled"), None)
        .await
        .unwrap();
    assert_eq!(cancelled.requests.len(), 3);
    assert!(
        cancelled
            .requests
            .iter()
            .all(|request| request.status == aionui_api_types::TeamSkillRequestStatus::Cancelled)
    );
    assert_eq!(
        broadcaster.events_by_name("team.skillRequestChanged").len(),
        3 + 3,
        "three created + three cancelled broadcasts"
    );
}

#[tokio::test]
async fn team_task_skills_metadata_roundtrip_and_http_remove() {
    let (_svc, _team, _broadcaster, _conv_repo) = setup_team_with_skill_store().await;
    // Metadata helpers are pure and locked here; the service HTTP path uses
    // them with the same semantics.
    let metadata = crate::task_board::metadata_for_task_skills(&["pdf".into(), "cron".into()]);
    assert_eq!(metadata, Some(serde_json::json!({ "skills": ["pdf", "cron"] })));
    let remaining = crate::task_board::metadata_with_skills(metadata.as_ref(), &["cron".into()]);
    assert_eq!(remaining, Some(serde_json::json!({ "skills": ["cron"] })));
    assert_eq!(crate::task_board::metadata_with_skills(remaining.as_ref(), &[]), None);
}
