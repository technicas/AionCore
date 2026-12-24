use std::sync::Arc;

use aionui_api_types::TeamTaskChange;
use aionui_common::{TimestampMs, generate_id, now_ms};
use aionui_db::models::TeamTaskRow;
use aionui_db::{DbError, ITeamRepository, UpdateTaskParams};
use tracing::debug;

use crate::activity_mapping::task_to_response;
use crate::error::TeamError;
use crate::events::TeamEventEmitter;
use crate::types::{TaskStatus, TeamTask};

pub struct TaskBoard {
    repo: Arc<dyn ITeamRepository>,
    /// Optional real-time emitter. When present, task create/update broadcast
    /// `team.taskChanged`. Absent in unit tests that use [`TaskBoard::new`]
    /// directly.
    events: Option<Arc<TeamEventEmitter>>,
    user_id: String,
}

/// Optional fields for task update.
///
/// `expected_owner` / `expected_status` are optional compare-and-swap guards
/// (P5-1379): the update only applies while the stored task still satisfies
/// them; a stale guard surfaces as [`TeamError::TaskConflict`].
#[derive(Debug, Clone, Default)]
pub struct TaskUpdate {
    pub status: Option<TaskStatus>,
    pub description: Option<String>,
    pub owner: Option<String>,
    pub blocked_by: Option<Vec<String>>,
    pub metadata: Option<serde_json::Value>,
    /// `None` = unchecked; `Some(None)` = require no owner;
    /// `Some(Some(slot))` = require owner == slot.
    pub expected_owner: Option<Option<String>>,
    /// Require the current status to equal this value.
    pub expected_status: Option<TaskStatus>,
}

impl TaskBoard {
    pub fn new(repo: Arc<dyn ITeamRepository>) -> Self {
        Self::new_for_user(repo, "system_default_user")
    }

    pub fn new_for_user(repo: Arc<dyn ITeamRepository>, user_id: impl Into<String>) -> Self {
        Self {
            repo,
            events: None,
            user_id: user_id.into(),
        }
    }

    /// Attaches a real-time event emitter for `team.taskChanged` broadcasts.
    pub fn with_events(mut self, events: Arc<TeamEventEmitter>) -> Self {
        self.events = Some(events);
        self
    }

    pub async fn create_task(
        &self,
        team_id: &str,
        subject: &str,
        description: Option<&str>,
        owner: Option<&str>,
        blocked_by: &[String],
    ) -> Result<TeamTask, TeamError> {
        self.create_task_with_metadata(team_id, subject, description, owner, blocked_by, None)
            .await
    }

    /// REQ-036: create a task carrying optional extension metadata (e.g.
    /// `{"skills": [...]}`). `metadata` is stored as a JSON object.
    pub async fn create_task_with_metadata(
        &self,
        team_id: &str,
        subject: &str,
        description: Option<&str>,
        owner: Option<&str>,
        blocked_by: &[String],
        metadata: Option<serde_json::Value>,
    ) -> Result<TeamTask, TeamError> {
        for dep_id in blocked_by {
            let dep = self.repo.find_task_by_id(&self.user_id, team_id, dep_id).await?;
            if dep.is_none() {
                return Err(TeamError::BlockedTaskNotFound(dep_id.clone()));
            }
        }

        let task_id = generate_id();
        let now = now_ms();
        let blocked_by_json = serde_json::to_string(blocked_by)?;

        let row = TeamTaskRow {
            id: task_id.clone(),
            team_id: team_id.to_owned(),
            subject: subject.to_owned(),
            description: description.map(str::to_owned),
            status: TaskStatus::Pending.to_string(),
            owner: owner.map(str::to_owned),
            blocked_by: blocked_by_json,
            blocks: "[]".to_owned(),
            metadata: metadata.as_ref().map(serde_json::to_string).transpose()?,
            created_at: now,
            updated_at: now,
        };

        self.repo.create_task(&self.user_id, &row).await?;

        for dep_id in blocked_by {
            self.repo
                .append_to_blocks(&self.user_id, team_id, dep_id, &task_id)
                .await?;
        }

        debug!(team_id, task_id = %task_id, subject, "task created");

        let task = TeamTask::from_row(&row).map_err(TeamError::Json)?;
        if let Some(events) = &self.events {
            events.broadcast_task_changed(task_to_response(&task), TeamTaskChange::Created);
        }
        Ok(task)
    }

    pub async fn update_task(&self, team_id: &str, task_id: &str, update: &TaskUpdate) -> Result<TeamTask, TeamError> {
        let conditional = update.expected_owner.is_some() || update.expected_status.is_some();
        let params = UpdateTaskParams {
            status: update.status.map(|s| s.to_string()),
            description: update.description.clone(),
            owner: update.owner.clone(),
            blocked_by: update.blocked_by.as_ref().map(serde_json::to_string).transpose()?,
            metadata: update.metadata.as_ref().map(serde_json::to_string).transpose()?,
            expected_owner: update.expected_owner.clone(),
            expected_status: update.expected_status.map(|s| s.to_string()),
            metadata_merge: None,
        };

        if let Err(error) = self.repo.update_task(&self.user_id, team_id, task_id, &params).await {
            return match error {
                DbError::NotFound(_) if conditional => {
                    // P5-1379: a conditional UPDATE matched no row. Re-read the
                    // current row: absent → TaskNotFound; present → the guard
                    // was stale → TaskConflict carrying the current state.
                    match self.repo.find_task_by_id(&self.user_id, team_id, task_id).await? {
                        Some(current) => Err(TeamError::TaskConflict {
                            current_owner: current.owner,
                            current_status: current.status,
                        }),
                        None => Err(TeamError::TaskNotFound(task_id.to_owned())),
                    }
                }
                DbError::NotFound(_) => Err(TeamError::TaskNotFound(task_id.to_owned())),
                other => Err(other.into()),
            };
        }

        let updated = self
            .repo
            .find_task_by_id(&self.user_id, team_id, task_id)
            .await?
            .ok_or_else(|| TeamError::TaskNotFound(task_id.to_owned()))?;

        if update.status == Some(TaskStatus::Completed) {
            self.check_unblocks(team_id, task_id, &updated).await?;
        }

        debug!(team_id, task_id, "task updated");

        let task = TeamTask::from_row(&updated).map_err(TeamError::Json)?;
        // Deletion is modeled as an update to `status=deleted`, not a separate
        // removed event; the frontend filters/removes by status.
        if let Some(events) = &self.events {
            events.broadcast_task_changed(task_to_response(&task), TeamTaskChange::Updated);
        }
        Ok(task)
    }

    /// Promote a `pending` task to `in_progress` when its bound message starts.
    ///
    /// Idempotent and conservative: a task that is already in progress or
    /// terminal is left untouched, so a message that joins an existing batch
    /// cannot regress or re-stamp it. Returns `Ok(None)` when the task is not
    /// found in this team (callers treat that as a warning, not a failure).
    pub async fn start_task_if_pending(
        &self,
        team_id: &str,
        task_id: &str,
        started_at_ms: TimestampMs,
    ) -> Result<Option<TeamTask>, TeamError> {
        let Some(existing) = self.repo.find_task_by_id(&self.user_id, team_id, task_id).await? else {
            return Ok(None);
        };
        let task = TeamTask::from_row(&existing).map_err(TeamError::Json)?;
        if task.status != TaskStatus::Pending {
            return Ok(Some(task));
        }

        // P5-1379: status-only CAS (`status = 'pending'`) so a concurrent
        // transition cannot be overwritten. `started_at_ms` is merged into the
        // stored metadata with json_patch so concurrent metadata keys survive.
        let patch = serde_json::json!({ "started_at_ms": started_at_ms }).to_string();
        let params = UpdateTaskParams {
            status: Some(TaskStatus::InProgress.to_string()),
            metadata_merge: Some(patch),
            expected_status: Some(TaskStatus::Pending.to_string()),
            ..UpdateTaskParams::default()
        };
        match self.repo.update_task(&self.user_id, team_id, task_id, &params).await {
            Ok(()) => {
                let updated = self
                    .repo
                    .find_task_by_id(&self.user_id, team_id, task_id)
                    .await?
                    .ok_or_else(|| TeamError::TaskNotFound(task_id.to_owned()))?;
                let task = TeamTask::from_row(&updated).map_err(TeamError::Json)?;
                if let Some(events) = &self.events {
                    events.broadcast_task_changed(task_to_response(&task), TeamTaskChange::Updated);
                }
                Ok(Some(task))
            }
            Err(DbError::NotFound(_)) => {
                // CAS lost: another writer moved the task out of pending —
                // return its current state without overwriting it.
                let current = self.repo.find_task_by_id(&self.user_id, team_id, task_id).await?;
                current
                    .map(|row| TeamTask::from_row(&row).map_err(TeamError::Json))
                    .transpose()
            }
            Err(other) => Err(other.into()),
        }
    }

    pub async fn list_tasks(&self, team_id: &str) -> Result<Vec<TeamTask>, TeamError> {
        let rows = self.repo.list_tasks(&self.user_id, team_id).await?;
        let tasks = rows.iter().filter_map(|r| TeamTask::from_row(r).ok()).collect();
        Ok(tasks)
    }

    /// Load one task of this team. Returns `None` when it does not exist (or
    /// belongs to another team).
    pub async fn get_task(&self, team_id: &str, task_id: &str) -> Result<Option<TeamTask>, TeamError> {
        let Some(row) = self.repo.find_task_by_id(&self.user_id, team_id, task_id).await? else {
            return Ok(None);
        };
        TeamTask::from_row(&row).map(Some).map_err(TeamError::Json)
    }

    async fn check_unblocks(
        &self,
        team_id: &str,
        completed_task_id: &str,
        completed_row: &TeamTaskRow,
    ) -> Result<(), TeamError> {
        let blocks: Vec<String> = serde_json::from_str(&completed_row.blocks)?;
        for downstream_id in &blocks {
            self.repo
                .remove_from_blocked_by(&self.user_id, team_id, downstream_id, completed_task_id)
                .await?;
            debug!(
                completed = completed_task_id,
                unblocked = %downstream_id,
                "dependency unblocked"
            );
            // Broadcast the downstream task's changed dependency set so the
            // activity board and the downstream-owner wake path both observe it
            // is now (potentially) actionable. Non-fatal: a missing row or parse
            // failure must not abort the completing task's own update.
            if let Some(events) = &self.events
                && let Ok(Some(row)) = self.repo.find_task_by_id(&self.user_id, team_id, downstream_id).await
                && let Ok(task) = TeamTask::from_row(&row)
            {
                events.broadcast_task_changed(task_to_response(&task), TeamTaskChange::Updated);
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// REQ-036 task skill metadata helpers
// ---------------------------------------------------------------------------

/// Returns a copy of `metadata` with `skills` replaced by `skills`. An empty
/// list removes the `skills` key so a task with no skills carries no metadata.
/// Returns `None` when the resulting metadata object is empty.
pub fn metadata_with_skills(existing: Option<&serde_json::Value>, skills: &[String]) -> Option<serde_json::Value> {
    let mut object = existing
        .and_then(serde_json::Value::as_object)
        .cloned()
        .unwrap_or_default();
    if skills.is_empty() {
        object.remove("skills");
    } else {
        object.insert(
            "skills".to_owned(),
            serde_json::Value::Array(skills.iter().cloned().map(serde_json::Value::String).collect()),
        );
    }
    if object.is_empty() {
        None
    } else {
        Some(serde_json::Value::Object(object))
    }
}

/// Metadata for a freshly created task carrying `skills` (if non-empty).
pub fn metadata_for_task_skills(skills: &[String]) -> Option<serde_json::Value> {
    metadata_with_skills(None, skills)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::MockTeamRepo;
    use aionui_api_types::{TeamTaskChangedPayload, WebSocketMessage};
    use aionui_realtime::EventBroadcaster;

    struct RecordingBroadcaster {
        events: std::sync::Mutex<Vec<WebSocketMessage<serde_json::Value>>>,
    }

    impl RecordingBroadcaster {
        fn new() -> Self {
            Self {
                events: std::sync::Mutex::new(vec![]),
            }
        }

        fn events(&self) -> Vec<WebSocketMessage<serde_json::Value>> {
            self.events.lock().unwrap().clone()
        }
    }

    impl EventBroadcaster for RecordingBroadcaster {
        fn broadcast(&self, event: WebSocketMessage<serde_json::Value>) {
            self.events.lock().unwrap().push(event);
        }
    }

    fn board_with_events(repo: Arc<MockTeamRepo>) -> (TaskBoard, Arc<RecordingBroadcaster>) {
        let bc = Arc::new(RecordingBroadcaster::new());
        let emitter = Arc::new(TeamEventEmitter::new(
            "t1".into(),
            "system_default_user".into(),
            bc.clone(),
        ));
        (TaskBoard::new(repo).with_events(emitter), bc)
    }

    fn task_changes(bc: &RecordingBroadcaster) -> Vec<TeamTaskChangedPayload> {
        bc.events()
            .into_iter()
            .filter(|e| e.name == "team.taskChanged")
            .map(|e| serde_json::from_value(e.data).unwrap())
            .collect()
    }

    #[tokio::test]
    async fn create_task_broadcasts_created() {
        let repo = Arc::new(MockTeamRepo::new());
        let (board, bc) = board_with_events(repo);

        let task = board.create_task("t1", "Build", None, None, &[]).await.unwrap();

        let changes = task_changes(&bc);
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].change, TeamTaskChange::Created);
        assert_eq!(changes[0].task.id, task.id);
        assert_eq!(changes[0].task.status, "pending");
    }

    #[tokio::test]
    async fn update_task_broadcasts_updated_including_deleted() {
        let repo = Arc::new(MockTeamRepo::new());
        let (board, bc) = board_with_events(repo);

        let task = board.create_task("t1", "Build", None, None, &[]).await.unwrap();
        board
            .update_task(
                "t1",
                &task.id,
                &TaskUpdate {
                    status: Some(TaskStatus::Deleted),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let updated: Vec<_> = task_changes(&bc)
            .into_iter()
            .filter(|c| c.change == TeamTaskChange::Updated)
            .collect();
        assert_eq!(updated.len(), 1);
        assert_eq!(updated[0].task.id, task.id);
        assert_eq!(updated[0].task.status, "deleted");
    }

    #[tokio::test]
    async fn start_task_if_pending_promotes_and_stamps_started_at() {
        let repo = Arc::new(MockTeamRepo::new());
        let (board, bc) = board_with_events(repo);
        let task = board.create_task("t1", "Build", None, None, &[]).await.unwrap();

        let promoted = board
            .start_task_if_pending("t1", &task.id, 1_234)
            .await
            .unwrap()
            .expect("pending task must be promoted");
        assert_eq!(promoted.status, TaskStatus::InProgress);
        assert_eq!(
            promoted.metadata.as_ref().and_then(|m| m.get("started_at_ms")),
            Some(&serde_json::json!(1_234))
        );
        let updates: Vec<_> = task_changes(&bc)
            .into_iter()
            .filter(|c| c.change == TeamTaskChange::Updated && c.task.id == task.id)
            .collect();
        assert_eq!(updates.len(), 1, "promotion reuses team.taskChanged");
    }

    #[tokio::test]
    async fn start_task_if_pending_leaves_non_pending_untouched() {
        let repo = Arc::new(MockTeamRepo::new());
        let (board, _bc) = board_with_events(repo);
        let task = board.create_task("t1", "Build", None, None, &[]).await.unwrap();
        board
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

        let unchanged = board.start_task_if_pending("t1", &task.id, 999).await.unwrap().unwrap();
        assert_eq!(unchanged.status, TaskStatus::InProgress);
        assert!(
            unchanged.metadata.is_none(),
            "an already-started task must not be re-stamped"
        );
    }

    #[tokio::test]
    async fn start_task_if_pending_ignores_unknown_and_foreign_tasks() {
        let repo = Arc::new(MockTeamRepo::new());
        let board = TaskBoard::new(repo);
        assert!(board.start_task_if_pending("t1", "missing", 1).await.unwrap().is_none());
        let foreign = board.create_task("t2", "Other team", None, None, &[]).await.unwrap();
        assert!(
            board
                .start_task_if_pending("t1", &foreign.id, 1)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn complete_task_broadcasts_downstream_unblock() {
        let repo = Arc::new(MockTeamRepo::new());
        let (board, bc) = board_with_events(repo);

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

        // Completing A must broadcast B's unblock so the board/feed and the
        // downstream-owner wake path both observe B is now actionable.
        let b_updates: Vec<_> = task_changes(&bc)
            .into_iter()
            .filter(|c| c.task.id == b.id && c.change == TeamTaskChange::Updated)
            .collect();
        assert_eq!(b_updates.len(), 1, "completing A must broadcast B's unblock");
        assert!(
            b_updates[0].task.blocked_by.is_empty(),
            "B.blocked_by should be empty after A completes"
        );
    }

    #[tokio::test]
    async fn no_emitter_does_not_panic_and_emits_nothing() {
        let repo = Arc::new(MockTeamRepo::new());
        let board = TaskBoard::new(repo);
        let task = board.create_task("t1", "Build", None, None, &[]).await.unwrap();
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
        // No broadcaster attached: nothing to assert beyond not panicking.
    }

    // -- Helper ---------------------------------------------------------------

    async fn create_simple_task(board: &TaskBoard, team_id: &str, subject: &str) -> TeamTask {
        board.create_task(team_id, subject, None, None, &[]).await.unwrap()
    }

    // -- Tests ----------------------------------------------------------------

    #[tokio::test]
    async fn create_task_no_dependencies() {
        let repo = Arc::new(MockTeamRepo::new());
        let board = TaskBoard::new(repo);

        let task = create_simple_task(&board, "t1", "Implement feature").await;
        assert_eq!(task.subject, "Implement feature");
        assert_eq!(task.status, TaskStatus::Pending);
        assert!(task.blocked_by.is_empty());
        assert!(task.blocks.is_empty());
    }

    #[tokio::test]
    async fn create_task_with_owner_and_description() {
        let repo = Arc::new(MockTeamRepo::new());
        let board = TaskBoard::new(repo);

        let task = board
            .create_task("t1", "Design API", Some("REST endpoints"), Some("a1"), &[])
            .await
            .unwrap();
        assert_eq!(task.description.as_deref(), Some("REST endpoints"));
        assert_eq!(task.owner.as_deref(), Some("a1"));
    }

    #[tokio::test]
    async fn create_task_with_dependencies() {
        let repo = Arc::new(MockTeamRepo::new());
        let board = TaskBoard::new(repo.clone());

        let task_a = create_simple_task(&board, "t1", "Task A").await;
        let task_b = board
            .create_task("t1", "Task B", None, None, std::slice::from_ref(&task_a.id))
            .await
            .unwrap();

        assert_eq!(task_b.blocked_by, vec![task_a.id.clone()]);

        let updated_a = repo
            .find_task_by_id("system_default_user", "t1", &task_a.id)
            .await
            .unwrap()
            .unwrap();
        let blocks_a: Vec<String> = serde_json::from_str(&updated_a.blocks).unwrap();
        assert_eq!(blocks_a, vec![task_b.id]);
    }

    #[tokio::test]
    async fn create_task_nonexistent_dependency_fails() {
        let repo = Arc::new(MockTeamRepo::new());
        let board = TaskBoard::new(repo);

        let result = board.create_task("t1", "X", None, None, &["nonexistent".into()]).await;
        assert!(matches!(result, Err(TeamError::BlockedTaskNotFound(_))));
    }

    #[tokio::test]
    async fn update_task_status() {
        let repo = Arc::new(MockTeamRepo::new());
        let board = TaskBoard::new(repo);

        let task = create_simple_task(&board, "t1", "Work").await;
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
    async fn update_task_description_and_owner() {
        let repo = Arc::new(MockTeamRepo::new());
        let board = TaskBoard::new(repo);

        let task = create_simple_task(&board, "t1", "Work").await;
        let updated = board
            .update_task(
                "t1",
                &task.id,
                &TaskUpdate {
                    description: Some("New desc".into()),
                    owner: Some("a2".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(updated.description.as_deref(), Some("New desc"));
        assert_eq!(updated.owner.as_deref(), Some("a2"));
    }

    #[tokio::test]
    async fn update_nonexistent_task_fails() {
        let repo = Arc::new(MockTeamRepo::new());
        let board = TaskBoard::new(repo);

        let result = board.update_task("t1", "nonexistent", &TaskUpdate::default()).await;
        assert!(matches!(result, Err(TeamError::TaskNotFound(_))));
    }

    #[tokio::test]
    async fn complete_task_unblocks_downstream() {
        let repo = Arc::new(MockTeamRepo::new());
        let board = TaskBoard::new(repo);

        let task_a = create_simple_task(&board, "t1", "A").await;
        let task_b = board
            .create_task("t1", "B", None, None, std::slice::from_ref(&task_a.id))
            .await
            .unwrap();

        assert_eq!(task_b.blocked_by, vec![task_a.id.clone()]);

        board
            .update_task(
                "t1",
                &task_a.id,
                &TaskUpdate {
                    status: Some(TaskStatus::Completed),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let tasks = board.list_tasks("t1").await.unwrap();
        let b = tasks.iter().find(|t| t.id == task_b.id).unwrap();
        assert!(b.blocked_by.is_empty());
    }

    #[tokio::test]
    async fn complete_task_unblocks_multiple_downstream() {
        let repo = Arc::new(MockTeamRepo::new());
        let board = TaskBoard::new(repo);

        let task_a = create_simple_task(&board, "t1", "A").await;
        let task_b = board
            .create_task("t1", "B", None, None, std::slice::from_ref(&task_a.id))
            .await
            .unwrap();
        let task_c = board
            .create_task("t1", "C", None, None, std::slice::from_ref(&task_a.id))
            .await
            .unwrap();

        board
            .update_task(
                "t1",
                &task_a.id,
                &TaskUpdate {
                    status: Some(TaskStatus::Completed),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let tasks = board.list_tasks("t1").await.unwrap();
        let b = tasks.iter().find(|t| t.id == task_b.id).unwrap();
        let c = tasks.iter().find(|t| t.id == task_c.id).unwrap();
        assert!(b.blocked_by.is_empty());
        assert!(c.blocked_by.is_empty());
    }

    #[tokio::test]
    async fn partial_unblock_preserves_other_dependencies() {
        let repo = Arc::new(MockTeamRepo::new());
        let board = TaskBoard::new(repo);

        let task_a = create_simple_task(&board, "t1", "A").await;
        let task_x = create_simple_task(&board, "t1", "X").await;
        let task_b = board
            .create_task("t1", "B", None, None, &[task_a.id.clone(), task_x.id.clone()])
            .await
            .unwrap();

        assert_eq!(task_b.blocked_by.len(), 2);

        board
            .update_task(
                "t1",
                &task_a.id,
                &TaskUpdate {
                    status: Some(TaskStatus::Completed),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let tasks = board.list_tasks("t1").await.unwrap();
        let b = tasks.iter().find(|t| t.id == task_b.id).unwrap();
        assert_eq!(b.blocked_by, vec![task_x.id]);
    }

    #[tokio::test]
    async fn complete_task_no_downstream_is_noop() {
        let repo = Arc::new(MockTeamRepo::new());
        let board = TaskBoard::new(repo);

        let task = create_simple_task(&board, "t1", "Standalone").await;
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

    #[tokio::test]
    async fn list_tasks_empty() {
        let repo = Arc::new(MockTeamRepo::new());
        let board = TaskBoard::new(repo);

        let tasks = board.list_tasks("t1").await.unwrap();
        assert!(tasks.is_empty());
    }

    #[tokio::test]
    async fn list_tasks_returns_all() {
        let repo = Arc::new(MockTeamRepo::new());
        let board = TaskBoard::new(repo);

        create_simple_task(&board, "t1", "A").await;
        create_simple_task(&board, "t1", "B").await;
        create_simple_task(&board, "t2", "C").await;

        let tasks = board.list_tasks("t1").await.unwrap();
        assert_eq!(tasks.len(), 2);
    }
}
