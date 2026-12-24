//! Black-box integration tests for `TaskBoard` service.
//!
//! Exercises the service layer against a real SQLite database.
//!
//! Covers test-plan items:
//! - TK-1..TK-4 (create tasks: no deps, single dep, multi-dep, nonexistent dep)
//! - TU-1..TU-5 (update status, description, owner, nonexistent)
//! - CU-1..CU-4 (check_unblocks: single, multiple, partial, no downstream)
//! - TT-1..TT-3 (list tasks, empty, with deps)
//! - DC-4 (blockedBy/blocks bidirectional consistency)

use std::sync::Arc;

use aionui_common::now_ms;
use aionui_db::{ITeamRepository, SqliteTeamRepository, init_database_memory};
use aionui_team::{TaskBoard, TaskStatus, TaskUpdate, TeamError};

async fn setup() -> (TaskBoard, aionui_db::Database) {
    let db = init_database_memory().await.unwrap();
    let repo = Arc::new(SqliteTeamRepository::new(db.pool().clone()));
    repo.create_team(&aionui_db::models::TeamRow {
        id: "t1".to_owned(),
        user_id: "system_default_user".to_owned(),
        name: "t1".to_owned(),
        workspace: String::new(),
        workspace_mode: "shared".to_owned(),
        agents: "[]".to_owned(),
        lead_agent_id: None,
        session_mode: None,
        agents_version: "1.0.1".to_owned(),
        created_at: now_ms(),
        updated_at: now_ms(),
        project_id: None,
        folder_id: None,
    })
    .await
    .unwrap();
    (TaskBoard::new(repo as Arc<dyn ITeamRepository>), db)
}

// -- TK: Create tasks ---------------------------------------------------------

#[tokio::test]
async fn tk1_create_task_no_dependencies() {
    let (board, _db) = setup().await;
    let task = board
        .create_task("t1", "Implement feature", None, None, &[])
        .await
        .unwrap();
    assert_eq!(task.subject, "Implement feature");
    assert_eq!(task.status, TaskStatus::Pending);
    assert!(task.blocked_by.is_empty());
    assert!(task.blocks.is_empty());
}

#[tokio::test]
async fn tk2_create_task_with_single_dependency() {
    let (board, _db) = setup().await;
    let task_a = board.create_task("t1", "Task A", None, None, &[]).await.unwrap();
    let task_b = board
        .create_task("t1", "Task B", None, None, std::slice::from_ref(&task_a.id))
        .await
        .unwrap();
    assert_eq!(task_b.blocked_by, vec![task_a.id.clone()]);

    let tasks = board.list_tasks("t1").await.unwrap();
    let a = tasks.iter().find(|t| t.id == task_a.id).unwrap();
    assert_eq!(a.blocks, vec![task_b.id]);
}

#[tokio::test]
async fn tk3_create_task_with_multiple_dependencies() {
    let (board, _db) = setup().await;
    let a = board.create_task("t1", "A", None, None, &[]).await.unwrap();
    let b = board.create_task("t1", "B", None, None, &[]).await.unwrap();
    let c = board
        .create_task("t1", "C", None, None, &[a.id.clone(), b.id.clone()])
        .await
        .unwrap();
    assert_eq!(c.blocked_by.len(), 2);

    let tasks = board.list_tasks("t1").await.unwrap();
    let a_updated = tasks.iter().find(|t| t.id == a.id).unwrap();
    let b_updated = tasks.iter().find(|t| t.id == b.id).unwrap();
    assert!(a_updated.blocks.contains(&c.id));
    assert!(b_updated.blocks.contains(&c.id));
}

#[tokio::test]
async fn tk4_create_task_nonexistent_dependency_fails() {
    let (board, _db) = setup().await;
    let result = board.create_task("t1", "X", None, None, &["nonexistent".into()]).await;
    assert!(result.is_err());
}

// -- TU: Update tasks ---------------------------------------------------------

#[tokio::test]
async fn tu1_update_status_pending_to_in_progress() {
    let (board, _db) = setup().await;
    let task = board.create_task("t1", "Work", None, None, &[]).await.unwrap();
    let updated = board
        .update_task(
            "t1",
            &task.id,
            &TaskUpdate {
                status: Some(TaskStatus::InProgress),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(updated.status, TaskStatus::InProgress);
}

#[tokio::test]
async fn tu2_update_status_to_completed_triggers_unblock() {
    let (board, _db) = setup().await;
    let a = board.create_task("t1", "A", None, None, &[]).await.unwrap();
    let b = board
        .create_task("t1", "B", None, None, std::slice::from_ref(&a.id))
        .await
        .unwrap();

    board
        .update_task(
            "t1",
            &a.id,
            &TaskUpdate {
                status: Some(TaskStatus::Completed),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let tasks = board.list_tasks("t1").await.unwrap();
    let b_updated = tasks.iter().find(|t| t.id == b.id).unwrap();
    assert!(b_updated.blocked_by.is_empty());
}

#[tokio::test]
async fn tu3_update_description() {
    let (board, _db) = setup().await;
    let task = board.create_task("t1", "Work", None, None, &[]).await.unwrap();
    let updated = board
        .update_task(
            "t1",
            &task.id,
            &TaskUpdate {
                description: Some("Updated description".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(updated.description.as_deref(), Some("Updated description"));
}

#[tokio::test]
async fn tu4_update_owner() {
    let (board, _db) = setup().await;
    let task = board.create_task("t1", "Work", None, None, &[]).await.unwrap();
    let updated = board
        .update_task(
            "t1",
            &task.id,
            &TaskUpdate {
                owner: Some("agent-2".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(updated.owner.as_deref(), Some("agent-2"));
}

#[tokio::test]
async fn tu5_update_nonexistent_task_fails() {
    let (board, _db) = setup().await;
    let result = board.update_task("t1", "nonexistent", &TaskUpdate::default()).await;
    assert!(result.is_err());
}

// -- CU: Check unblocks ------------------------------------------------------

#[tokio::test]
async fn cu1_complete_unblocks_single_downstream() {
    let (board, _db) = setup().await;
    let a = board.create_task("t1", "A", None, None, &[]).await.unwrap();
    let b = board
        .create_task("t1", "B", None, None, std::slice::from_ref(&a.id))
        .await
        .unwrap();

    board
        .update_task(
            "t1",
            &a.id,
            &TaskUpdate {
                status: Some(TaskStatus::Completed),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let tasks = board.list_tasks("t1").await.unwrap();
    let b_updated = tasks.iter().find(|t| t.id == b.id).unwrap();
    assert!(b_updated.blocked_by.is_empty());
}

#[tokio::test]
async fn cu2_complete_unblocks_multiple_downstream() {
    let (board, _db) = setup().await;
    let a = board.create_task("t1", "A", None, None, &[]).await.unwrap();
    let b = board
        .create_task("t1", "B", None, None, std::slice::from_ref(&a.id))
        .await
        .unwrap();
    let c = board
        .create_task("t1", "C", None, None, std::slice::from_ref(&a.id))
        .await
        .unwrap();

    board
        .update_task(
            "t1",
            &a.id,
            &TaskUpdate {
                status: Some(TaskStatus::Completed),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let tasks = board.list_tasks("t1").await.unwrap();
    let b_updated = tasks.iter().find(|t| t.id == b.id).unwrap();
    let c_updated = tasks.iter().find(|t| t.id == c.id).unwrap();
    assert!(b_updated.blocked_by.is_empty());
    assert!(c_updated.blocked_by.is_empty());
}

#[tokio::test]
async fn cu3_partial_unblock_preserves_other_deps() {
    let (board, _db) = setup().await;
    let a = board.create_task("t1", "A", None, None, &[]).await.unwrap();
    let x = board.create_task("t1", "X", None, None, &[]).await.unwrap();
    let b = board
        .create_task("t1", "B", None, None, &[a.id.clone(), x.id.clone()])
        .await
        .unwrap();

    board
        .update_task(
            "t1",
            &a.id,
            &TaskUpdate {
                status: Some(TaskStatus::Completed),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let tasks = board.list_tasks("t1").await.unwrap();
    let b_updated = tasks.iter().find(|t| t.id == b.id).unwrap();
    assert_eq!(b_updated.blocked_by, vec![x.id]);
}

#[tokio::test]
async fn cu4_complete_no_downstream_is_noop() {
    let (board, _db) = setup().await;
    let task = board.create_task("t1", "Solo", None, None, &[]).await.unwrap();
    let updated = board
        .update_task(
            "t1",
            &task.id,
            &TaskUpdate {
                status: Some(TaskStatus::Completed),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(updated.status, TaskStatus::Completed);
}

// -- TT: List tasks -----------------------------------------------------------

#[tokio::test]
async fn tt1_list_all_tasks() {
    let (board, _db) = setup().await;
    board.create_task("t1", "A", None, None, &[]).await.unwrap();
    board.create_task("t1", "B", None, None, &[]).await.unwrap();
    let tasks = board.list_tasks("t1").await.unwrap();
    assert_eq!(tasks.len(), 2);
}

#[tokio::test]
async fn tt2_list_empty() {
    let (board, _db) = setup().await;
    let tasks = board.list_tasks("t1").await.unwrap();
    assert!(tasks.is_empty());
}

#[tokio::test]
async fn tt3_list_includes_dependency_info() {
    let (board, _db) = setup().await;
    let a = board.create_task("t1", "A", None, None, &[]).await.unwrap();
    let b = board
        .create_task("t1", "B", None, None, std::slice::from_ref(&a.id))
        .await
        .unwrap();
    let tasks = board.list_tasks("t1").await.unwrap();
    let b_found = tasks.iter().find(|t| t.id == b.id).unwrap();
    assert_eq!(b_found.blocked_by, vec![a.id.clone()]);
    let a_found = tasks.iter().find(|t| t.id == a.id).unwrap();
    assert!(a_found.blocks.contains(&b.id));
}

// -- DC-4: Bidirectional consistency ------------------------------------------

#[tokio::test]
async fn dc4_blocked_by_blocks_bidirectional_consistency() {
    let (board, _db) = setup().await;
    let a = board.create_task("t1", "A", None, None, &[]).await.unwrap();
    let b = board
        .create_task("t1", "B", None, None, std::slice::from_ref(&a.id))
        .await
        .unwrap();

    let tasks = board.list_tasks("t1").await.unwrap();
    let a_found = tasks.iter().find(|t| t.id == a.id).unwrap();
    let b_found = tasks.iter().find(|t| t.id == b.id).unwrap();
    assert!(a_found.blocks.contains(&b.id));
    assert!(b_found.blocked_by.contains(&a.id));
}

// -- P5-1379: conditional task updates (CAS) ---------------------------------

#[tokio::test]
async fn concurrent_claims_on_a_pending_task_have_exactly_one_winner() {
    let (board, _db) = setup().await;
    let task = board.create_task("t1", "Claim me", None, None, &[]).await.unwrap();
    let first_update = TaskUpdate {
        owner: Some("worker-a".into()),
        status: Some(TaskStatus::InProgress),
        expected_owner: Some(None),
        expected_status: Some(TaskStatus::Pending),
        ..Default::default()
    };
    let second_update = TaskUpdate {
        owner: Some("worker-b".into()),
        status: Some(TaskStatus::InProgress),
        expected_owner: Some(None),
        expected_status: Some(TaskStatus::Pending),
        ..Default::default()
    };

    let (first, second) = tokio::join!(
        board.update_task("t1", &task.id, &first_update),
        board.update_task("t1", &task.id, &second_update)
    );
    let winners = usize::from(first.is_ok()) + usize::from(second.is_ok());
    assert_eq!(
        winners, 1,
        "exactly one concurrent claim must win: first={first:?}, second={second:?}"
    );
    let winner = if first.is_ok() { "worker-a" } else { "worker-b" };
    let conflict = if first.is_err() { &first } else { &second };
    match conflict {
        Err(TeamError::TaskConflict {
            current_owner,
            current_status,
        }) => {
            assert_eq!(current_owner.as_deref(), Some(winner));
            assert_eq!(current_status, "in_progress");
        }
        other => panic!("expected TaskConflict for the losing claim, got {other:?}"),
    }

    let stored = board.get_task("t1", &task.id).await.unwrap().unwrap();
    assert_eq!(stored.owner.as_deref(), Some(winner));
    assert_eq!(stored.status, TaskStatus::InProgress);
}

#[tokio::test]
async fn stale_conditional_updates_are_rejected_with_task_conflict() {
    let (board, _db) = setup().await;
    let task = board.create_task("t1", "Work", None, None, &[]).await.unwrap();
    let claimed = board
        .update_task(
            "t1",
            &task.id,
            &TaskUpdate {
                owner: Some("worker-a".into()),
                status: Some(TaskStatus::InProgress),
                expected_owner: Some(None),
                expected_status: Some(TaskStatus::Pending),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(claimed.owner.as_deref(), Some("worker-a"));

    // A stale claimant that still saw owner=None / status=pending is rejected.
    let stale_claim = board
        .update_task(
            "t1",
            &task.id,
            &TaskUpdate {
                owner: Some("worker-b".into()),
                status: Some(TaskStatus::InProgress),
                expected_owner: Some(None),
                expected_status: Some(TaskStatus::Pending),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    match stale_claim {
        TeamError::TaskConflict {
            current_owner,
            current_status,
        } => {
            assert_eq!(current_owner.as_deref(), Some("worker-a"));
            assert_eq!(current_status, "in_progress");
        }
        other => panic!("expected TaskConflict, got {other:?}"),
    }

    // A stale completion with mismatched expected_status is rejected.
    let stale_complete = board
        .update_task(
            "t1",
            &task.id,
            &TaskUpdate {
                status: Some(TaskStatus::Completed),
                expected_owner: Some(Some("worker-a".into())),
                expected_status: Some(TaskStatus::Pending),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(stale_complete, TeamError::TaskConflict { .. }));

    // Matching guards succeed; a stale writer then cannot regress completed.
    let completed = board
        .update_task(
            "t1",
            &task.id,
            &TaskUpdate {
                status: Some(TaskStatus::Completed),
                expected_owner: Some(Some("worker-a".into())),
                expected_status: Some(TaskStatus::InProgress),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(completed.status, TaskStatus::Completed);
    let regression = board
        .update_task(
            "t1",
            &task.id,
            &TaskUpdate {
                status: Some(TaskStatus::InProgress),
                expected_status: Some(TaskStatus::InProgress),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(regression, TeamError::TaskConflict { .. }));

    let stored = board.get_task("t1", &task.id).await.unwrap().unwrap();
    assert_eq!(stored.status, TaskStatus::Completed);
    assert_eq!(stored.owner.as_deref(), Some("worker-a"));
}

#[tokio::test]
async fn conditional_update_for_missing_task_is_task_not_found() {
    let (board, _db) = setup().await;
    let err = board
        .update_task(
            "t1",
            "missing",
            &TaskUpdate {
                owner: Some("worker-a".into()),
                expected_owner: Some(None),
                expected_status: Some(TaskStatus::Pending),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, TeamError::TaskNotFound(_)), "got {err:?}");
}

#[tokio::test]
async fn start_task_if_pending_merges_metadata_and_never_regresses_terminal_tasks() {
    let (board, _db) = setup().await;
    let metadata = serde_json::json!({"skills": ["cron"], "custom": {"k": 1}});
    let task = board
        .create_task_with_metadata("t1", "Work", None, None, &[], Some(metadata))
        .await
        .unwrap();
    let started = board
        .start_task_if_pending("t1", &task.id, 1_234)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(started.status, TaskStatus::InProgress);
    let meta = started.metadata.clone().expect("metadata");
    assert_eq!(
        meta["skills"],
        serde_json::json!(["cron"]),
        "existing keys must survive"
    );
    assert_eq!(
        meta["custom"],
        serde_json::json!({"k": 1}),
        "existing keys must survive"
    );
    assert_eq!(meta["started_at_ms"], serde_json::json!(1_234));

    board
        .update_task(
            "t1",
            &task.id,
            &TaskUpdate {
                status: Some(TaskStatus::Completed),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let after = board
        .start_task_if_pending("t1", &task.id, 9_999)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.status, TaskStatus::Completed, "completed task must not regress");
    assert_eq!(
        after.metadata.as_ref().unwrap()["started_at_ms"],
        serde_json::json!(1_234),
        "a non-pending task must not be re-stamped"
    );
}
