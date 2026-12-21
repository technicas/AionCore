//! Black-box tests for `ITeamSkillRequestRepository` (REQ-036).

use std::sync::Arc;

use aionui_db::models::TeamSkillRequestRow;
use aionui_db::{
    DecideTeamSkillRequestParams, ITeamSkillRequestRepository, SqliteTeamSkillRequestRepository, init_database_memory,
};

async fn repo() -> (Arc<dyn ITeamSkillRequestRepository>, aionui_db::Database) {
    let db = init_database_memory().await.unwrap();
    let repo = Arc::new(SqliteTeamSkillRequestRepository::new(db.pool().clone()));
    (repo, db)
}

fn row(id: &str, team_id: &str, slot: &str, skills: &str, status: &str, created_at: i64) -> TeamSkillRequestRow {
    TeamSkillRequestRow {
        id: id.to_owned(),
        team_id: team_id.to_owned(),
        requester_slot_id: slot.to_owned(),
        requester_conversation_id: format!("conv-{slot}"),
        skills: skills.to_owned(),
        reason: None,
        status: status.to_owned(),
        decided_by_kind: None,
        decided_by_slot_id: None,
        decision_reason: None,
        applied_skills: None,
        already_present_skills: None,
        created_at,
        updated_at: created_at,
        decided_at: None,
    }
}

#[tokio::test]
async fn create_list_count_and_find_pending() {
    let (repo, _db) = repo().await;
    repo.create_skill_request(&row("req-1", "team-1", "worker-1", r#"["cron"]"#, "pending", 100))
        .await
        .unwrap();
    repo.create_skill_request(&row("req-2", "team-1", "worker-1", r#"["pdf"]"#, "pending", 200))
        .await
        .unwrap();
    repo.create_skill_request(&row("req-3", "team-2", "worker-2", r#"["cron"]"#, "pending", 300))
        .await
        .unwrap();

    let listed = repo.list_skill_requests("team-1", Some("pending"), 50).await.unwrap();
    assert_eq!(
        listed.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(),
        vec!["req-2", "req-1"],
        "newest first"
    );
    assert_eq!(repo.count_pending_skill_requests("team-1").await.unwrap(), 2);
    assert_eq!(
        repo.count_pending_skill_requests_for_slot("team-1", "worker-1")
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        repo.count_skill_requests_created_since("team-1", "worker-1", 150)
            .await
            .unwrap(),
        1
    );

    let found = repo
        .find_pending_skill_request_by_skills("team-1", "worker-1", r#"["cron"]"#)
        .await
        .unwrap()
        .expect("exact pending match");
    assert_eq!(found.id, "req-1");
    assert!(
        repo.find_pending_skill_request_by_skills("team-1", "worker-1", r#"["cron","pdf"]"#)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn conditional_decide_only_flips_pending_rows() {
    let (repo, _db) = repo().await;
    repo.create_skill_request(&row("req-1", "team-1", "worker-1", r#"["cron"]"#, "pending", 100))
        .await
        .unwrap();

    let params = DecideTeamSkillRequestParams {
        team_id: "team-1",
        request_id: "req-1",
        status: "approved",
        decided_by_kind: Some("lead"),
        decided_by_slot_id: Some("lead-1"),
        decision_reason: Some("ok"),
        applied_skills: Some(r#"["cron"]"#),
        already_present_skills: Some("[]"),
        decided_at: Some(150),
        updated_at: 150,
    };
    assert!(repo.decide_pending_skill_request(&params).await.unwrap());
    assert!(
        !repo.decide_pending_skill_request(&params).await.unwrap(),
        "second decision must lose the conditional update"
    );
    let stored = repo.get_skill_request("team-1", "req-1").await.unwrap().unwrap();
    assert_eq!(stored.status, "approved");
    assert_eq!(stored.decided_by_kind.as_deref(), Some("lead"));
    assert_eq!(stored.decided_by_slot_id.as_deref(), Some("lead-1"));
    assert_eq!(stored.decision_reason.as_deref(), Some("ok"));
    assert_eq!(stored.applied_skills.as_deref(), Some(r#"["cron"]"#));
    assert_eq!(stored.decided_at, Some(150));
    assert!(repo.get_skill_request("team-2", "req-1").await.unwrap().is_none());
}

#[tokio::test]
async fn cancel_pending_for_slot_and_delete_by_team() {
    let (repo, _db) = repo().await;
    for (id, slot, status) in [
        ("req-1", "worker-1", "pending"),
        ("req-2", "worker-1", "pending"),
        ("req-3", "worker-1", "approved"),
        ("req-4", "worker-2", "pending"),
    ] {
        repo.create_skill_request(&row(id, "team-1", slot, r#"["cron"]"#, status, 100))
            .await
            .unwrap();
    }
    let cancelled = repo
        .cancel_pending_skill_requests_for_slot("team-1", "worker-1", 500)
        .await
        .unwrap();
    assert_eq!(
        cancelled.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(),
        vec!["req-2", "req-1"],
        "only pending rows owned by the slot flip"
    );
    assert!(cancelled.iter().all(|row| row.status == "cancelled"));
    assert_eq!(
        repo.count_pending_skill_requests_for_slot("team-1", "worker-1")
            .await
            .unwrap(),
        0
    );
    assert_eq!(repo.count_pending_skill_requests("team-1").await.unwrap(), 1);

    repo.delete_skill_requests_by_team("team-1").await.unwrap();
    assert!(repo.list_skill_requests("team-1", None, 50).await.unwrap().is_empty());
}
