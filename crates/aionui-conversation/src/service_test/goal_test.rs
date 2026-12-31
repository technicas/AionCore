//! REQ-055 Phase 2 (2A) solo Goal service/watchdog integration tests.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use super::*;
use crate::goal::fingerprint::goal_progress_fingerprint;
use crate::goal::prompt::GOAL_COMPLETE_MARKER;
use crate::goal::state::goal_budget;
use aionui_api_types::{
    AutonomyStopReason, ConversationGoalDto, ConversationGoalStatus, CreateOrUpdateConversationGoalRequest,
};
use aionui_common::now_ms;
use aionui_db::models::{ConversationGoalRow, ConversationRow};
use aionui_db::{IConversationGoalRepository, SqliteConversationGoalRepository, SqliteConversationRepository};

const GOAL_USER: &str = "user_1";
const GOAL_CONV: &str = "conv_goal_1";

/// Configurable mock agent used to script auto-continue turns and busy state.
struct GoalTestAgent {
    conversation_id: String,
    event_tx: broadcast::Sender<AgentStreamEvent>,
    scripts: Mutex<VecDeque<String>>,
    status: Mutex<Option<ConversationStatus>>,
    confirmations: Mutex<Vec<Confirmation>>,
    internal_busy: AtomicBool,
    live_background_tasks: AtomicUsize,
    sent_prompts: Mutex<Vec<String>>,
    workspace: String,
}

impl GoalTestAgent {
    fn new(conversation_id: &str, scripts: &[&str]) -> Arc<Self> {
        let (event_tx, _) = broadcast::channel(64);
        Arc::new(Self {
            conversation_id: conversation_id.to_owned(),
            event_tx,
            scripts: Mutex::new(scripts.iter().map(|value| (*value).to_owned()).collect()),
            status: Mutex::new(None),
            confirmations: Mutex::new(Vec::new()),
            internal_busy: AtomicBool::new(false),
            live_background_tasks: AtomicUsize::new(0),
            sent_prompts: Mutex::new(Vec::new()),
            workspace: ensure_test_workspace_path(),
        })
    }

    fn sent_prompts(&self) -> Vec<String> {
        self.sent_prompts.lock().unwrap().clone()
    }

    fn set_internal_busy(&self, busy: bool) {
        self.internal_busy.store(busy, Ordering::SeqCst);
    }

    fn set_status(&self, status: Option<ConversationStatus>) {
        *self.status.lock().unwrap() = status;
    }

    fn set_live_background_tasks(&self, count: usize) {
        self.live_background_tasks.store(count, Ordering::SeqCst);
    }

    fn set_confirmations(&self, confirmations: Vec<Confirmation>) {
        *self.confirmations.lock().unwrap() = confirmations;
    }
}

#[async_trait::async_trait]
impl IAgentTask for GoalTestAgent {
    fn agent_type(&self) -> AgentType {
        AgentType::Acp
    }
    fn conversation_id(&self) -> &str {
        &self.conversation_id
    }
    fn workspace(&self) -> &str {
        &self.workspace
    }
    fn status(&self) -> Option<ConversationStatus> {
        *self.status.lock().unwrap()
    }
    fn last_activity_at(&self) -> TimestampMs {
        0
    }
    fn live_background_tasks(&self) -> usize {
        self.live_background_tasks.load(Ordering::SeqCst)
    }
    fn internal_busy(&self) -> bool {
        self.internal_busy.load(Ordering::SeqCst)
    }
    fn subscribe(&self) -> broadcast::Receiver<AgentStreamEvent> {
        self.event_tx.subscribe()
    }
    async fn send_message(&self, data: SendMessageData) -> Result<(), AgentSendError> {
        self.sent_prompts.lock().unwrap().push(data.content);
        let body = self.scripts.lock().unwrap().pop_front().unwrap_or_default();
        if !body.is_empty() {
            let _ = self.event_tx.send(AgentStreamEvent::Text(
                aionui_ai_agent::protocol::events::TextEventData { content: body },
            ));
        }
        let _ = self.event_tx.send(AgentStreamEvent::Finish(
            aionui_ai_agent::protocol::events::FinishEventData::default(),
        ));
        Ok(())
    }
    async fn cancel(&self) -> Result<(), AgentError> {
        Ok(())
    }
    fn kill(&self, _reason: Option<AgentKillReason>) -> Result<(), AgentError> {
        Ok(())
    }
}

#[async_trait::async_trait]
impl IMockAgent for GoalTestAgent {
    fn get_confirmations(&self) -> Vec<Confirmation> {
        self.confirmations.lock().unwrap().clone()
    }
}

struct GoalHarness {
    service: ConversationService,
    db: aionui_db::Database,
    goals: Arc<SqliteConversationGoalRepository>,
    conversations: Arc<SqliteConversationRepository>,
    broadcaster: Arc<MockBroadcaster>,
    task_manager: Arc<dyn IWorkerTaskManager>,
}

async fn goal_harness(scripts: &[&str]) -> (GoalHarness, Arc<GoalTestAgent>) {
    let db = init_database_memory().await.unwrap();
    seed_test_user(db.pool(), GOAL_USER).await;
    let conversations = Arc::new(SqliteConversationRepository::new(db.pool().clone()));
    let goals = Arc::new(SqliteConversationGoalRepository::new(db.pool().clone()));
    let broadcaster = Arc::new(MockBroadcaster::new());
    let task_manager = Arc::new(MockTaskManager::new());
    let task_manager_dyn: Arc<dyn IWorkerTaskManager> = task_manager.clone();
    let agent = GoalTestAgent::new(GOAL_CONV, scripts);
    task_manager.insert_agent(GOAL_CONV, AgentInstance::Mock(agent.clone() as Arc<dyn IMockAgent>));

    let workspace = ensure_test_workspace_path();
    conversations
        .create(&ConversationRow {
            id: GOAL_CONV.to_owned(),
            user_id: GOAL_USER.to_owned(),
            name: "Goal test".to_owned(),
            r#type: "acp".to_owned(),
            extra: json!({
                "workspace": workspace,
                "backend": "claude",
                "agent_id": "goal-test-agent",
                "agent_source": "builtin",
            })
            .to_string(),
            model: None,
            status: Some("finished".to_owned()),
            source: Some("aionui".to_owned()),
            channel_chat_id: None,
            pinned: false,
            pinned_at: None,
            created_at: 1,
            updated_at: 1,
            project_id: None,
            folder_id: None,
            name_source: None,
        })
        .await
        .unwrap();

    let service = ConversationService::new(
        std::env::temp_dir(),
        broadcaster.clone(),
        Arc::new(FixedSkillResolver { names: vec![] }),
        task_manager_dyn.clone() as Arc<dyn IWorkerTaskManager>,
        conversations.clone(),
        Arc::new(StubAgentMetadataRepo),
        Arc::new(StubAcpSessionRepo::default()),
    );
    service.with_goal_repo(goals.clone());
    service.with_goal_tick_interval_ms(20);
    service.with_goal_min_continue_interval_ms(0);

    (
        GoalHarness {
            service,
            db,
            goals,
            conversations,
            broadcaster,
            task_manager: task_manager_dyn,
        },
        agent,
    )
}

impl GoalHarness {
    fn put_request(text: &str, done_criteria: Option<&str>) -> CreateOrUpdateConversationGoalRequest {
        CreateOrUpdateConversationGoalRequest {
            text: text.to_owned(),
            done_criteria: done_criteria.map(str::to_owned),
        }
    }

    async fn get_goal(&self) -> Option<ConversationGoalDto> {
        self.service.goal_state(GOAL_USER, GOAL_CONV).await.unwrap().goal
    }

    async fn seed_goal_row(&self, mutate: impl FnOnce(&mut ConversationGoalRow)) -> ConversationGoalRow {
        let now = now_ms();
        let mut row = ConversationGoalRow {
            conversation_id: GOAL_CONV.to_owned(),
            user_id: GOAL_USER.to_owned(),
            text: "Ship the feature".to_owned(),
            done_criteria: Some("tests pass".to_owned()),
            status: "active".to_owned(),
            pause_reason: None,
            epoch: 1,
            turns_used: 0,
            wall_clock_started_at: None,
            no_progress_count: 0,
            last_progress_fingerprint: None,
            last_continue_at: None,
            pending_auto_turn_id: None,
            last_terminal_turn_id: None,
            last_stop_reason: None,
            created_at: now,
            updated_at: now,
            completed_at: None,
        };
        mutate(&mut row);
        self.goals.upsert(GOAL_USER, &row).await.unwrap();
        row
    }

    fn event_names(&self) -> Vec<String> {
        self.broadcaster
            .take_events()
            .into_iter()
            .map(|event| event.name)
            .collect()
    }
}

async fn wait_goal(
    harness: &GoalHarness,
    description: &str,
    predicate: impl Fn(&ConversationGoalDto) -> bool,
) -> ConversationGoalDto {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(goal) = harness.get_goal().await
            && predicate(&goal)
        {
            return goal;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for Goal state: {description}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn put_goal_schedules_hidden_turns_until_no_progress_stops_it() {
    // Plain text replies never change the working-evidence fingerprint, so
    // three auto-turns in a row stop the Goal with no_progress.
    let (harness, agent) = goal_harness(&[
        "Still working on it.",
        "Still working on it.",
        "Still working on it.",
        "extra",
    ])
    .await;
    harness.service.start_goal_watchdog();

    let response = harness
        .service
        .put_goal(
            GOAL_USER,
            GOAL_CONV,
            GoalHarness::put_request("Ship the feature", Some("tests pass")),
        )
        .await
        .unwrap();
    let goal = response.goal.unwrap();
    assert_eq!(goal.status, ConversationGoalStatus::Active);
    assert_eq!(goal.epoch, 1);
    assert_eq!(goal.budget.max_turns, 50);
    assert_eq!(goal.budget.max_wall_clock_hours, 4);
    assert_eq!(goal.budget.max_no_progress, 3);

    let stopped = wait_goal(&harness, "no_progress stop", |goal| {
        goal.status == ConversationGoalStatus::Stopped
    })
    .await;
    assert_eq!(stopped.last_stop_reason, Some(AutonomyStopReason::NoProgress));
    assert_eq!(stopped.turns_used, 3);
    assert_eq!(stopped.no_progress_count, 3);
    assert_eq!(stopped.epoch, 1);
    assert!(stopped.wall_clock_started_at.is_some());

    // Every auto turn used a hidden right-side user message carrying the Goal.
    let page = harness
        .conversations
        .list_messages_page(
            GOAL_USER,
            GOAL_CONV,
            &MessagePageParams {
                limit: 50,
                direction: MessagePageDirection::InitialLatest,
            },
        )
        .await
        .unwrap();
    let hidden_prompts: Vec<_> = page
        .items
        .iter()
        .filter(|row| row.hidden && row.position.as_deref() == Some("right"))
        .collect();
    assert_eq!(hidden_prompts.len(), 3);
    for row in &hidden_prompts {
        let content = crate::goal::prompt::extract_message_text(&row.content);
        assert!(
            content.contains("Ship the feature"),
            "prompt must carry the Goal: {content}"
        );
        assert!(content.contains(GOAL_COMPLETE_MARKER));
    }
    assert_eq!(agent.sent_prompts().len(), 3);

    let events = harness.broadcaster.take_events();
    let continued: Vec<_> = events.iter().filter(|event| event.name == "goal.continued").collect();
    assert_eq!(continued.len(), 3);
    for (index, event) in continued.iter().enumerate() {
        assert_eq!(event.data["origin"], json!("auto_continue"));
        assert_eq!(event.data["turns_used"], json!(index as u64 + 1));
        assert_eq!(event.data["epoch"], json!(1));
        assert!(
            event.data.get("turn_id").is_none(),
            "turn_id may be null at schedule time"
        );
    }
    let stopped_events: Vec<_> = events.iter().filter(|event| event.name == "goal.stopped").collect();
    assert_eq!(stopped_events.len(), 1);
    assert_eq!(stopped_events[0].data["reason"], json!("no_progress"));
    assert_eq!(stopped_events[0].data["turns_used"], json!(3));
    assert_eq!(stopped_events[0].data["epoch"], json!(1));
    assert!(events.iter().any(|event| event.name == "goal.stateChanged"));
    assert!(
        events
            .iter()
            .filter(|event| event.name == "turn.completed")
            .all(|event| event.data["origin"] == json!("auto_continue"))
    );

    harness.service.stop_goal_watchdog();
    harness.db.close().await;
}

#[tokio::test]
async fn completion_marker_completes_goal_and_halts_scheduling() {
    let completion_text = format!("All done.\n{GOAL_COMPLETE_MARKER}");
    let (harness, agent) = goal_harness(&[completion_text.as_str(), "should not run"]).await;
    harness.service.start_goal_watchdog();

    harness
        .service
        .put_goal(GOAL_USER, GOAL_CONV, GoalHarness::put_request("Ship the feature", None))
        .await
        .unwrap();
    let completed = wait_goal(&harness, "completed", |goal| {
        goal.status == ConversationGoalStatus::Completed
    })
    .await;
    assert_eq!(completed.last_stop_reason, Some(AutonomyStopReason::GoalComplete));
    assert_eq!(completed.turns_used, 1);
    assert!(completed.completed_at.is_some());

    tokio::time::sleep(Duration::from_millis(200)).await;
    let after = harness.get_goal().await.unwrap();
    assert_eq!(after.status, ConversationGoalStatus::Completed);
    assert_eq!(after.turns_used, 1);
    assert_eq!(agent.sent_prompts().len(), 1);

    let events = harness.broadcaster.take_events();
    let stopped: Vec<_> = events.iter().filter(|event| event.name == "goal.stopped").collect();
    assert_eq!(stopped.len(), 1);
    assert_eq!(stopped[0].data["reason"], json!("goal_complete"));
    assert_eq!(stopped[0].data["epoch"], json!(1));

    harness.service.stop_goal_watchdog();
    harness.db.close().await;
}

#[tokio::test]
async fn put_stop_resume_edit_delete_and_input_validation() {
    let (harness, _agent) = goal_harness(&[]).await;

    // Input validation.
    let err = harness
        .service
        .put_goal(GOAL_USER, GOAL_CONV, GoalHarness::put_request("   ", None))
        .await
        .unwrap_err();
    assert!(matches!(err, ConversationError::GoalInvalidInput { .. }));
    let err = harness
        .service
        .put_goal(GOAL_USER, GOAL_CONV, GoalHarness::put_request(&"x".repeat(2001), None))
        .await
        .unwrap_err();
    assert!(matches!(err, ConversationError::GoalInvalidInput { .. }));
    let err = harness
        .service
        .put_goal(
            GOAL_USER,
            GOAL_CONV,
            GoalHarness::put_request("ok", Some(&"y".repeat(1001))),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ConversationError::GoalInvalidInput { .. }));

    // Create + edit resets the budget epoch.
    let created = harness
        .service
        .put_goal(
            GOAL_USER,
            GOAL_CONV,
            GoalHarness::put_request("  Ship it  ", Some("  tests pass  ")),
        )
        .await
        .unwrap()
        .goal
        .unwrap();
    assert_eq!(created.text, "Ship it");
    assert_eq!(created.done_criteria.as_deref(), Some("tests pass"));
    assert_eq!(created.epoch, 1);

    let mut row = harness
        .seed_goal_row(|row| {
            row.turns_used = 4;
            row.no_progress_count = 2;
            row.last_continue_at = Some(123);
            row.wall_clock_started_at = Some(100);
        })
        .await;
    row.epoch = i64::try_from(created.epoch).unwrap();
    harness.goals.upsert(GOAL_USER, &row).await.unwrap();
    let edited = harness
        .service
        .put_goal(GOAL_USER, GOAL_CONV, GoalHarness::put_request("Edited goal", None))
        .await
        .unwrap()
        .goal
        .unwrap();
    assert_eq!(edited.text, "Edited goal");
    assert_eq!(edited.done_criteria, None);
    assert_eq!(edited.epoch, created.epoch + 1);
    assert_eq!(edited.turns_used, 0);
    assert_eq!(edited.no_progress_count, 0);
    assert!(edited.wall_clock_started_at.is_none());

    // Stop pauses and is idempotent.
    let paused = harness
        .service
        .stop_goal(GOAL_USER, GOAL_CONV)
        .await
        .unwrap()
        .goal
        .unwrap();
    assert_eq!(paused.status, ConversationGoalStatus::Paused);
    assert_eq!(paused.pause_reason.as_deref(), Some("user_stop"));
    assert_eq!(paused.last_stop_reason, Some(AutonomyStopReason::UserStop));
    harness.broadcaster.take_events();
    let paused_again = harness
        .service
        .stop_goal(GOAL_USER, GOAL_CONV)
        .await
        .unwrap()
        .goal
        .unwrap();
    assert_eq!(paused_again.status, ConversationGoalStatus::Paused);
    assert!(harness.event_names().is_empty(), "idempotent stop must not emit events");

    // Resume starts a fresh epoch.
    let resumed = harness
        .service
        .resume_goal(GOAL_USER, GOAL_CONV)
        .await
        .unwrap()
        .goal
        .unwrap();
    assert_eq!(resumed.status, ConversationGoalStatus::Active);
    assert_eq!(resumed.epoch, edited.epoch + 1);
    assert!(resumed.pause_reason.is_none());
    assert!(resumed.last_stop_reason.is_none());
    assert_eq!(resumed.turns_used, 0);

    // Completed Goals reject stop/resume.
    let mut completed = harness.get_goal().await.unwrap();
    let _ = &mut completed;
    let mut row = harness.goals.get(GOAL_USER, GOAL_CONV).await.unwrap().unwrap();
    row.status = "completed".to_owned();
    row.last_stop_reason = Some("goal_complete".to_owned());
    harness.goals.upsert(GOAL_USER, &row).await.unwrap();
    let err = harness.service.resume_goal(GOAL_USER, GOAL_CONV).await.unwrap_err();
    assert!(matches!(err, ConversationError::GoalInvalidState { .. }));
    let err = harness.service.stop_goal(GOAL_USER, GOAL_CONV).await.unwrap_err();
    assert!(matches!(err, ConversationError::GoalInvalidState { .. }));

    // Delete is idempotent; stop/resume without a Goal report GOAL_NOT_FOUND.
    harness.broadcaster.take_events();
    assert!(harness.service.delete_goal(GOAL_USER, GOAL_CONV).await.unwrap().deleted);
    assert!(!harness.service.delete_goal(GOAL_USER, GOAL_CONV).await.unwrap().deleted);
    assert!(harness.get_goal().await.is_none());
    let events = harness.broadcaster.take_events();
    let state_events: Vec<_> = events
        .iter()
        .filter(|event| event.name == "goal.stateChanged")
        .collect();
    assert_eq!(state_events.len(), 1);
    assert!(state_events[0].data["goal"].is_null());

    let err = harness.service.stop_goal(GOAL_USER, GOAL_CONV).await.unwrap_err();
    assert!(matches!(err, ConversationError::GoalNotFound));
    let err = harness.service.resume_goal(GOAL_USER, GOAL_CONV).await.unwrap_err();
    assert!(matches!(err, ConversationError::GoalNotFound));

    harness.db.close().await;
}

#[tokio::test]
async fn team_channel_and_archived_conversations_are_rejected() {
    let (harness, _agent) = goal_harness(&[]).await;
    let workspace = ensure_test_workspace_path();

    let mut rows = Vec::new();
    let mut team = harness.conversations.get(GOAL_USER, GOAL_CONV).await.unwrap().unwrap();
    team.id = "conv_team".to_owned();
    team.extra = json!({"workspace": workspace, "teamId": "team_1"}).to_string();
    rows.push(team);
    let mut channel = harness.conversations.get(GOAL_USER, GOAL_CONV).await.unwrap().unwrap();
    channel.id = "conv_channel".to_owned();
    channel.source = Some("telegram".to_owned());
    rows.push(channel);
    let mut archived = harness.conversations.get(GOAL_USER, GOAL_CONV).await.unwrap().unwrap();
    archived.id = "conv_archived".to_owned();
    archived.r#type = "gemini".to_owned();
    rows.push(archived);
    for row in rows {
        harness.conversations.create(&row).await.unwrap();
        let err = harness
            .service
            .put_goal(GOAL_USER, &row.id, GoalHarness::put_request("goal", None))
            .await
            .unwrap_err();
        assert!(
            matches!(err, ConversationError::GoalUnsupported { .. }),
            "{} should be unsupported, got {err:?}",
            row.id
        );
        let err = harness.service.goal_state(GOAL_USER, &row.id).await.unwrap_err();
        assert!(matches!(err, ConversationError::GoalUnsupported { .. }));
    }

    // Absent conversations keep the standard 404.
    let err = harness
        .service
        .put_goal(GOAL_USER, "missing", GoalHarness::put_request("goal", None))
        .await
        .unwrap_err();
    assert!(matches!(err, ConversationError::NotFound { .. }));

    harness.db.close().await;
}

#[tokio::test]
async fn user_message_and_cancel_reset_or_pause_the_goal() {
    let (harness, _agent) = goal_harness(&[]).await;
    harness
        .service
        .put_goal(GOAL_USER, GOAL_CONV, GoalHarness::put_request("Ship it", None))
        .await
        .unwrap();
    let paused = harness
        .service
        .stop_goal(GOAL_USER, GOAL_CONV)
        .await
        .unwrap()
        .goal
        .unwrap();

    // Ordinary user message clears pause and opens a new epoch.
    harness.service.note_user_message_for_goal(GOAL_USER, GOAL_CONV).await;
    let reset = harness.get_goal().await.unwrap();
    assert_eq!(reset.status, ConversationGoalStatus::Active);
    assert_eq!(reset.epoch, paused.epoch + 1);
    assert!(reset.pause_reason.is_none());
    assert!(reset.last_stop_reason.is_none());
    assert_eq!(reset.turns_used, 0);
    assert_eq!(reset.text, "Ship it");

    // A user cancel pauses an active Goal as user_cancel.
    let turn_id = "turn_cancel_1";
    let claim = harness
        .service
        .runtime_state()
        .try_claim_turn_with_origin(GOAL_CONV, turn_id, SendOrigin::Rest)
        .unwrap();
    let response = harness
        .service
        .cancel(GOAL_USER, GOAL_CONV, turn_id, &harness.task_manager)
        .await
        .unwrap();
    assert!(response.runtime.task_status.is_none());
    drop(claim);
    let cancelled = harness.get_goal().await.unwrap();
    assert_eq!(cancelled.status, ConversationGoalStatus::Paused);
    assert_eq!(cancelled.pause_reason.as_deref(), Some("user_cancel"));
    assert_eq!(cancelled.last_stop_reason, Some(AutonomyStopReason::UserCancel));
    let events = harness.broadcaster.take_events();
    assert!(
        events
            .iter()
            .any(|event| event.name == "goal.stopped" && event.data["reason"] == json!("user_cancel"))
    );
    let stopped_events: Vec<_> = events.iter().filter(|event| event.name == "goal.stopped").collect();
    assert_eq!(stopped_events.len(), 2);
    assert_eq!(stopped_events[0].data["reason"], json!("user_stop"));
    assert_eq!(stopped_events[0].data["epoch"], json!(1));
    assert_eq!(stopped_events[1].data["reason"], json!("user_cancel"));
    assert_eq!(stopped_events[1].data["epoch"], json!(2));

    harness.db.close().await;
}

#[tokio::test]
async fn goal_events_carry_the_current_epoch_after_bump() {
    // Plain text replies never change the working-evidence fingerprint, so
    // three auto-turns in a row stop the Goal with no_progress.
    let (harness, _agent) = goal_harness(&[
        "Still working on it.",
        "Still working on it.",
        "Still working on it.",
        "extra",
    ])
    .await;

    let created = harness
        .service
        .put_goal(
            GOAL_USER,
            GOAL_CONV,
            GoalHarness::put_request("Ship the feature", Some("tests pass")),
        )
        .await
        .unwrap()
        .goal
        .unwrap();
    assert_eq!(created.epoch, 1);

    // Stop before any auto turn is scheduled: the frame carries epoch 1.
    let paused = harness
        .service
        .stop_goal(GOAL_USER, GOAL_CONV)
        .await
        .unwrap()
        .goal
        .unwrap();
    assert_eq!(paused.epoch, 1);
    let events = harness.broadcaster.take_events();
    let stopped: Vec<_> = events.iter().filter(|event| event.name == "goal.stopped").collect();
    assert_eq!(stopped.len(), 1);
    assert_eq!(stopped[0].data["reason"], json!("user_stop"));
    assert_eq!(stopped[0].data["epoch"], json!(1));

    // Resume opens epoch 2; every auto-continue frame of the new cycle carries it.
    let resumed = harness
        .service
        .resume_goal(GOAL_USER, GOAL_CONV)
        .await
        .unwrap()
        .goal
        .unwrap();
    assert_eq!(resumed.epoch, 2);
    harness.service.start_goal_watchdog();

    let stopped_later = wait_goal(&harness, "no_progress stop in epoch 2", |goal| {
        goal.status == ConversationGoalStatus::Stopped && goal.epoch == 2
    })
    .await;
    assert_eq!(stopped_later.last_stop_reason, Some(AutonomyStopReason::NoProgress));
    assert_eq!(stopped_later.turns_used, 3);

    let events = harness.broadcaster.take_events();
    let continued: Vec<_> = events.iter().filter(|event| event.name == "goal.continued").collect();
    assert_eq!(continued.len(), 3);
    for event in &continued {
        assert_eq!(event.data["epoch"], json!(2));
    }
    let stopped: Vec<_> = events.iter().filter(|event| event.name == "goal.stopped").collect();
    assert_eq!(stopped.len(), 1);
    assert_eq!(stopped[0].data["reason"], json!("no_progress"));
    assert_eq!(stopped[0].data["epoch"], json!(2));

    harness.service.stop_goal_watchdog();
    harness.db.close().await;
}

#[tokio::test]
async fn busy_gate_defers_scheduling_until_internal_work_ends() {
    let (harness, agent) = goal_harness(&["Still working."]).await;
    agent.set_internal_busy(true);
    harness.service.start_goal_watchdog();

    harness
        .service
        .put_goal(GOAL_USER, GOAL_CONV, GoalHarness::put_request("Ship it", None))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let deferred = harness.get_goal().await.unwrap();
    assert_eq!(deferred.turns_used, 0, "internal busy must defer without accounting");
    assert!(
        harness
            .broadcaster
            .take_events()
            .iter()
            .all(|event| event.name != "goal.continued")
    );

    agent.set_live_background_tasks(1);
    agent.set_internal_busy(false);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        harness.get_goal().await.unwrap().turns_used,
        0,
        "live background work must defer scheduling"
    );

    agent.set_live_background_tasks(0);
    let continued = wait_goal(&harness, "continued after busy clears", |goal| goal.turns_used >= 1).await;
    assert!(continued.turns_used >= 1);

    harness.service.stop_goal_watchdog();
    harness.db.close().await;
}

#[tokio::test]
async fn wall_clock_stops_goal_even_while_conversation_is_busy() {
    let (harness, agent) = goal_harness(&[]).await;
    let budget = goal_budget();
    let expired = now_ms() - budget.max_wall_clock_ms() - 1;
    harness
        .seed_goal_row(|row| {
            row.wall_clock_started_at = Some(expired);
            row.turns_used = 2;
        })
        .await;
    agent.set_confirmations(vec![Confirmation {
        id: "call-1".to_owned(),
        call_id: "call-1".to_owned(),
        title: Some("Approve".to_owned()),
        action: None,
        description: "Approve the command".to_owned(),
        command_type: None,
        options: Vec::new(),
        questions: None,
        plan: None,
        elicitation: None,
    }]);
    agent.set_status(Some(ConversationStatus::Running));

    harness.service.evaluate_goals_once().await;
    let stopped = harness.get_goal().await.unwrap();
    assert_eq!(stopped.status, ConversationGoalStatus::Stopped);
    assert_eq!(stopped.last_stop_reason, Some(AutonomyStopReason::MaxWallClock));
    assert_eq!(stopped.turns_used, 2);
    let events = harness.broadcaster.take_events();
    assert!(
        events
            .iter()
            .any(|event| event.name == "goal.stopped" && event.data["reason"] == json!("max_wall_clock"))
    );

    harness.db.close().await;
}

#[tokio::test]
async fn minimum_continue_interval_paces_auto_turns() {
    let (harness, _agent) = goal_harness(&["Still working.", "Still working.", "Still working."]).await;
    harness.service.with_goal_min_continue_interval_ms(250);
    harness.service.start_goal_watchdog();
    harness
        .service
        .put_goal(GOAL_USER, GOAL_CONV, GoalHarness::put_request("Ship it", None))
        .await
        .unwrap();

    wait_goal(&harness, "first auto turn scheduled", |goal| goal.turns_used >= 1).await;
    let first = harness.get_goal().await.unwrap();
    let first_continue = first.last_continue_at.unwrap();
    let second = wait_goal(&harness, "second auto turn scheduled after interval", |goal| {
        goal.turns_used >= 2
    })
    .await;
    let second_continue = second.last_continue_at.unwrap();
    assert!(
        second_continue - first_continue >= 200,
        "second auto turn must respect the minimum interval: {first_continue} -> {second_continue}"
    );

    harness.service.stop_goal_watchdog();
    harness.db.close().await;
}

#[tokio::test]
async fn failed_auto_turn_and_max_turns_stop_the_goal() {
    // Failed auto turn → stopped(error_terminal).
    let (harness, _agent) = goal_harness(&[]).await;
    harness
        .seed_goal_row(|row| {
            row.pending_auto_turn_id = Some("turn-fail".to_owned());
            row.turns_used = 1;
        })
        .await;
    harness
        .service
        .goal_on_turn_terminal(GOAL_USER, GOAL_CONV, "turn-fail", SendOrigin::AutoContinue, true, true)
        .await;
    harness.service.evaluate_goals_once().await;
    let stopped = harness.get_goal().await.unwrap();
    assert_eq!(stopped.status, ConversationGoalStatus::Stopped);
    assert_eq!(stopped.last_stop_reason, Some(AutonomyStopReason::ErrorTerminal));
    harness.db.close().await;

    // A stale auto-turn terminal whose pending id no longer matches is ignored.
    let (harness, agent) = goal_harness(&[]).await;
    agent.set_internal_busy(true);
    harness
        .seed_goal_row(|row| {
            row.pending_auto_turn_id = None;
            row.last_terminal_turn_id = Some("turn-old".to_owned());
        })
        .await;
    harness
        .service
        .goal_on_turn_terminal(
            GOAL_USER,
            GOAL_CONV,
            "turn-stale",
            SendOrigin::AutoContinue,
            true,
            false,
        )
        .await;
    harness.service.evaluate_goals_once().await;
    let still_active = harness.get_goal().await.unwrap();
    assert_eq!(still_active.status, ConversationGoalStatus::Active);
    assert_eq!(still_active.turns_used, 0);
    harness.db.close().await;

    // Budget exhausted before scheduling → stopped(max_turns).
    let (harness, _agent) = goal_harness(&[]).await;
    let max_turns = goal_budget().max_turns;
    harness
        .seed_goal_row(|row| {
            row.turns_used = i64::from(max_turns);
        })
        .await;
    harness.service.evaluate_goals_once().await;
    let stopped = harness.get_goal().await.unwrap();
    assert_eq!(stopped.status, ConversationGoalStatus::Stopped);
    assert_eq!(stopped.last_stop_reason, Some(AutonomyStopReason::MaxTurns));
    assert_eq!(stopped.turns_used, max_turns);
    harness.db.close().await;
}

#[tokio::test]
async fn startup_recovery_settles_pending_auto_turn_and_expired_wall_clock() {
    // Case 1: pending auto turn died with the previous process and the
    // evidence is unchanged → no_progress increments once, pending clears.
    // The test harness pre-seeds an agent; a restart has no live task.
    let (harness, _agent) = goal_harness(&[]).await;
    harness.task_manager.kill(GOAL_CONV, None).unwrap();
    let evidence = harness
        .conversations
        .goal_progress_evidence(GOAL_USER, GOAL_CONV)
        .await
        .unwrap();
    let fp = goal_progress_fingerprint(&evidence);
    harness
        .seed_goal_row(|row| {
            row.pending_auto_turn_id = Some("turn-dead".to_owned());
            row.last_progress_fingerprint = Some(fp);
            row.turns_used = 1;
        })
        .await;
    harness.service.recover_goals_on_startup().await;
    let recovered = harness.get_goal().await.unwrap();
    assert_eq!(recovered.status, ConversationGoalStatus::Active);
    assert_eq!(recovered.turns_used, 1);
    assert_eq!(recovered.no_progress_count, 1);
    assert_eq!(
        harness
            .goals
            .get(GOAL_USER, GOAL_CONV)
            .await
            .unwrap()
            .unwrap()
            .pending_auto_turn_id,
        None
    );

    // Case 2: expired wall clock stops the recovered Goal.
    let expired = now_ms() - goal_budget().max_wall_clock_ms() - 1;
    harness
        .seed_goal_row(|row| {
            row.wall_clock_started_at = Some(expired);
        })
        .await;
    harness.service.recover_goals_on_startup().await;
    let stopped = harness.get_goal().await.unwrap();
    assert_eq!(stopped.status, ConversationGoalStatus::Stopped);
    assert_eq!(stopped.last_stop_reason, Some(AutonomyStopReason::MaxWallClock));
    harness.db.close().await;

    // Case 3: pending auto turn whose last assistant text carries the marker
    // recovers as completed.
    let (harness, _agent) = goal_harness(&[]).await;
    harness.task_manager.kill(GOAL_CONV, None).unwrap();
    let marker_text = format!(r#"{{"content":"Done.\n{GOAL_COMPLETE_MARKER}"}}"#);
    harness
        .conversations
        .insert_message(
            GOAL_USER,
            &aionui_db::models::MessageRow {
                id: "msg_marker".to_owned(),
                conversation_id: GOAL_CONV.to_owned(),
                msg_id: Some("msg_marker".to_owned()),
                r#type: "text".to_owned(),
                content: marker_text,
                position: Some("left".to_owned()),
                status: Some("finish".to_owned()),
                hidden: false,
                created_at: now_ms(),
                backend_turn_id: None,
            },
        )
        .await
        .unwrap();
    harness
        .seed_goal_row(|row| {
            row.pending_auto_turn_id = Some("turn-dead-marker".to_owned());
            row.turns_used = 1;
        })
        .await;
    harness.service.recover_goals_on_startup().await;
    let completed = harness.get_goal().await.unwrap();
    assert_eq!(completed.status, ConversationGoalStatus::Completed);
    assert_eq!(completed.last_stop_reason, Some(AutonomyStopReason::GoalComplete));
    harness.db.close().await;
}
