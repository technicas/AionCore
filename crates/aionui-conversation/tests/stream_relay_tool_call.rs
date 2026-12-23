use std::sync::Arc;

use aionui_ai_agent::{
    AgentError, AgentInstance, AgentStreamEvent, IWorkerTaskManager,
    agent_task::{IAgentTask, IMockAgent},
    protocol::events::{
        FileChangeEntry, FileChangeEntryStatus, FileChangeOp, FileChangeSummary, FileChangeSummaryResult,
        FinishEventData, ToolCallEventData, ToolCallStatus, ToolGroupEntry, ToolGroupStatus, WorkflowProgressData,
    },
    types::{BuildTaskOptions, SendMessageData},
};
use aionui_api_types::AgentModeResponse;
use aionui_common::{AgentKillReason, AgentType, Confirmation, ConversationStatus, TimestampMs, now_ms};
use aionui_conversation::{
    ConversationAgentTurnRequest, ConversationAgentTurnStatus, ConversationService, SendOrigin,
    skill_resolver::{ResolvedAgentSkill, SkillResolver},
    stream_relay::StreamRelay,
};
use aionui_db::{
    IConversationRepository, MessagePageDirection, MessagePageParams, SqliteAcpSessionRepository,
    SqliteAgentMetadataRepository, SqliteConversationRepository, init_database_memory, models::ConversationRow,
};
use aionui_realtime::BroadcastEventBus;
use serde_json::json;
use tokio::sync::broadcast;

struct EmptySkillResolver;

#[async_trait::async_trait]
impl SkillResolver for EmptySkillResolver {
    async fn auto_inject_names(&self) -> Vec<String> {
        Vec::new()
    }

    async fn resolve_skills(&self, _names: &[String]) -> Vec<ResolvedAgentSkill> {
        Vec::new()
    }
}

async fn setup_repo() -> (Arc<SqliteConversationRepository>, aionui_db::Database) {
    let db = init_database_memory().await.unwrap();
    let repo = Arc::new(SqliteConversationRepository::new(db.pool().clone()));
    let now = now_ms();
    repo.create(&ConversationRow {
        id: "conv-1".into(),
        user_id: "system_default_user".into(),
        name: "Tool call test".into(),
        r#type: "aionrs".into(),
        extra: "{}".into(),
        model: None,
        status: Some("running".into()),
        source: Some("aionui".into()),
        channel_chat_id: None,
        pinned: false,
        pinned_at: None,
        created_at: now,
        updated_at: now,
        project_id: None,
        folder_id: None,
        name_source: None,
    })
    .await
    .unwrap();

    (repo, db)
}

#[tokio::test]
async fn run_tool_call_with_empty_call_id_is_not_persisted() {
    let (repo, _db) = setup_repo().await;
    let bus = Arc::new(BroadcastEventBus::new(64));
    let (tx, _) = broadcast::channel(64);

    let relay = StreamRelay::new(
        "conv-1".into(),
        "asst-1".into(),
        "turn-1".into(),
        "system_default_user".into(),
        repo.clone(),
        bus,
    );

    let rx = tx.subscribe();
    tx.send(AgentStreamEvent::ToolCall(ToolCallEventData {
        image: None,
        call_id: "".into(),
        name: "Glob".into(),
        args: json!({"pattern": "*.rs"}),
        status: ToolCallStatus::Running,
        input: Some(json!({"pattern": "*.rs"})),
        output: None,
        description: None,
        parent_call_id: None,
        label: None,
        progress: None,
        file_changes: None,
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

    relay.consume(rx).await;

    let messages = repo
        .list_messages_page(
            "system_default_user",
            "conv-1",
            &MessagePageParams {
                limit: 100,
                direction: MessagePageDirection::InitialLatest,
            },
        )
        .await
        .unwrap();

    assert!(
        messages.items.iter().all(|row| row.r#type != "tool_call"),
        "empty call_id tool_call must not be persisted"
    );
}

#[tokio::test]
async fn run_tool_call_late_running_event_does_not_regress_completed_message() {
    let (repo, _db) = setup_repo().await;
    let bus = Arc::new(BroadcastEventBus::new(64));
    let (tx, _) = broadcast::channel(64);

    let relay = StreamRelay::new(
        "conv-1".into(),
        "asst-1".into(),
        "turn-1".into(),
        "system_default_user".into(),
        repo.clone(),
        bus,
    );

    let rx = tx.subscribe();
    tx.send(AgentStreamEvent::ToolCall(ToolCallEventData {
        image: None,
        call_id: "glob-1".into(),
        name: "Glob".into(),
        args: json!({"pattern": "*.rs"}),
        status: ToolCallStatus::Completed,
        input: None,
        output: Some("src/main.rs".into()),
        description: None,
        parent_call_id: None,
        label: None,
        progress: None,
        file_changes: None,
    }))
    .unwrap();
    tx.send(AgentStreamEvent::ToolCall(ToolCallEventData {
        image: None,
        call_id: "glob-1".into(),
        name: "Glob".into(),
        args: json!({"pattern": "*.rs"}),
        status: ToolCallStatus::Running,
        input: Some(json!({"pattern": "*.rs"})),
        output: None,
        description: Some("search files".into()),
        parent_call_id: None,
        label: None,
        progress: None,
        file_changes: None,
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

    relay.consume(rx).await;

    let messages = repo
        .list_messages_page(
            "system_default_user",
            "conv-1",
            &MessagePageParams {
                limit: 100,
                direction: MessagePageDirection::InitialLatest,
            },
        )
        .await
        .unwrap();
    let msg = messages
        .items
        .iter()
        .find(|row| row.id == "glob-1" && row.r#type == "tool_call")
        .expect("tool call row should be persisted");
    assert_eq!(msg.status.as_deref(), Some("finish"));

    let content: serde_json::Value = serde_json::from_str(&msg.content).unwrap();
    assert_eq!(content["status"], "completed");
    assert_eq!(content["output"], "src/main.rs");
    assert_eq!(content["input"]["pattern"], "*.rs");
    assert_eq!(content["description"], "search files");
}

#[tokio::test]
async fn run_tool_call_canceled_status_persists_as_terminal_finish() {
    let (repo, _db) = setup_repo().await;
    let bus = Arc::new(BroadcastEventBus::new(64));
    let (tx, _) = broadcast::channel(64);

    let relay = StreamRelay::new(
        "conv-1".into(),
        "asst-1".into(),
        "turn-1".into(),
        "system_default_user".into(),
        repo.clone(),
        bus,
    );

    let rx = tx.subscribe();
    tx.send(AgentStreamEvent::ToolCall(ToolCallEventData {
        image: None,
        call_id: "bash-1".into(),
        name: "Bash".into(),
        args: json!({"command": "sleep 60"}),
        status: ToolCallStatus::Running,
        input: Some(json!({"command": "sleep 60"})),
        output: None,
        description: None,
        parent_call_id: None,
        label: None,
        progress: None,
        file_changes: None,
    }))
    .unwrap();
    // The turn was interrupted: the fold layer closes the still-open call as
    // Canceled instead of a Completed/Error ToolResult ever arriving.
    tx.send(AgentStreamEvent::ToolCall(ToolCallEventData {
        image: None,
        call_id: "bash-1".into(),
        name: "Bash".into(),
        args: serde_json::Value::Null,
        status: ToolCallStatus::Canceled,
        input: None,
        output: None,
        description: None,
        parent_call_id: None,
        label: None,
        progress: None,
        file_changes: None,
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

    relay.consume(rx).await;

    let messages = repo
        .list_messages_page(
            "system_default_user",
            "conv-1",
            &MessagePageParams {
                limit: 100,
                direction: MessagePageDirection::InitialLatest,
            },
        )
        .await
        .unwrap();
    let msg = messages
        .items
        .iter()
        .find(|row| row.id == "bash-1" && row.r#type == "tool_call")
        .expect("tool call row should be persisted");
    // Terminal row status must leave "work" so the frontend spinner
    // (hasRunningToolMessages) stops after an interrupt.
    assert_eq!(msg.status.as_deref(), Some("finish"));

    let content: serde_json::Value = serde_json::from_str(&msg.content).unwrap();
    assert_eq!(content["status"], "canceled");
}

struct ToolCallAgent {
    conversation_id: String,
    event_tx: broadcast::Sender<AgentStreamEvent>,
}

impl ToolCallAgent {
    fn new(conversation_id: &str) -> Self {
        let (event_tx, _) = broadcast::channel(64);
        Self {
            conversation_id: conversation_id.to_owned(),
            event_tx,
        }
    }
}

#[async_trait::async_trait]
impl IAgentTask for ToolCallAgent {
    fn agent_type(&self) -> AgentType {
        AgentType::Aionrs
    }

    fn conversation_id(&self) -> &str {
        &self.conversation_id
    }

    fn workspace(&self) -> &str {
        "/tmp"
    }

    fn status(&self) -> Option<ConversationStatus> {
        None
    }

    fn last_activity_at(&self) -> TimestampMs {
        now_ms()
    }

    fn subscribe(&self) -> broadcast::Receiver<AgentStreamEvent> {
        self.event_tx.subscribe()
    }

    async fn send_message(&self, _data: SendMessageData) -> Result<(), aionui_ai_agent::AgentSendError> {
        let _ = self.event_tx.send(AgentStreamEvent::ToolCall(ToolCallEventData {
            image: None,
            call_id: "".into(),
            name: "Glob".into(),
            args: json!({"pattern": "*.rs"}),
            status: ToolCallStatus::Running,
            input: Some(json!({"pattern": "*.rs"})),
            output: None,
            description: None,
            parent_call_id: None,
            label: None,
            progress: None,
            file_changes: None,
        }));
        let _ = self.event_tx.send(AgentStreamEvent::Finish(FinishEventData::default()));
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
impl IMockAgent for ToolCallAgent {
    fn get_confirmations(&self) -> Vec<Confirmation> {
        Vec::new()
    }

    async fn mode(&self) -> Result<AgentModeResponse, AgentError> {
        Ok(AgentModeResponse {
            mode: "default".into(),
            initialized: false,
        })
    }
}

struct ToolCallTaskManager {
    agent: AgentInstance,
}

#[async_trait::async_trait]
impl IWorkerTaskManager for ToolCallTaskManager {
    fn get_task(&self, _conversation_id: &str) -> Option<AgentInstance> {
        Some(self.agent.clone())
    }

    async fn get_or_build_task(
        &self,
        _conversation_id: &str,
        _options: BuildTaskOptions,
    ) -> Result<AgentInstance, AgentError> {
        Ok(self.agent.clone())
    }

    fn kill(&self, _conversation_id: &str, _reason: Option<AgentKillReason>) -> Result<(), AgentError> {
        Ok(())
    }

    fn kill_and_wait(
        &self,
        _conversation_id: &str,
        _reason: Option<AgentKillReason>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        Box::pin(std::future::ready(()))
    }

    async fn clear(&self) {}

    fn active_count(&self) -> usize {
        1
    }

    fn collect_idle(&self, _idle_threshold_ms: TimestampMs) -> Vec<String> {
        Vec::new()
    }
}

#[tokio::test]
async fn run_agent_turn_with_empty_call_id_tool_call_is_not_persisted() {
    let (repo, db) = setup_repo().await;
    let bus = Arc::new(BroadcastEventBus::new(64));
    let task_manager: Arc<dyn IWorkerTaskManager> = Arc::new(ToolCallTaskManager {
        agent: AgentInstance::Mock(Arc::new(ToolCallAgent::new("conv-1"))),
    });
    let service = ConversationService::new(
        std::env::temp_dir(),
        bus,
        Arc::new(EmptySkillResolver),
        task_manager,
        repo.clone(),
        Arc::new(SqliteAgentMetadataRepository::new(db.pool().clone())),
        Arc::new(SqliteAcpSessionRepository::new(db.pool().clone())),
    );

    let outcome = service
        .run_agent_turn(ConversationAgentTurnRequest {
            user_id: "system_default_user".into(),
            conversation_id: "conv-1".into(),
            content: "run glob".into(),
            files: Vec::new(),
            inject_skills: Vec::new(),
            required_runtime_mode: None,
            persist_user_message: false,
            user_message_hidden: false,
            on_started: None,
            origin: SendOrigin::Rest,
        })
        .await
        .unwrap();
    assert_eq!(outcome.status, ConversationAgentTurnStatus::Completed);

    let messages = repo
        .list_messages_page(
            "system_default_user",
            "conv-1",
            &MessagePageParams {
                limit: 100,
                direction: MessagePageDirection::InitialLatest,
            },
        )
        .await
        .unwrap();
    assert!(
        messages.items.iter().all(|row| row.r#type != "tool_call"),
        "empty call_id tool_call must not be persisted through run_agent_turn"
    );
}

fn sample_file_change_summary() -> FileChangeSummary {
    FileChangeSummary {
        result: FileChangeSummaryResult::Applied,
        files: vec![FileChangeEntry {
            path: "src/a.rs".into(),
            old_path: None,
            op: FileChangeOp::Add,
            status: FileChangeEntryStatus::Applied,
            added: Some(3),
            removed: None,
            binary: None,
            diff: None,
            error: None,
        }],
        rollback: None,
    }
}

fn tool_call_frame(
    call_id: &str,
    status: ToolCallStatus,
    file_changes: Option<FileChangeSummary>,
) -> ToolCallEventData {
    ToolCallEventData {
        image: None,
        call_id: call_id.into(),
        name: "ApplyPatch".into(),
        args: json!({"operations": [{"op": "add", "path": "src/a.rs"}]}),
        status,
        input: Some(json!({"operations": [{"op": "add", "path": "src/a.rs"}]})),
        output: Some("Patch applied: 1 operation(s)\nadded src/a.rs (+3 lines)".into()),
        description: None,
        parent_call_id: None,
        label: None,
        progress: None,
        file_changes,
    }
}

/// REQ-047 Phase 2: `file_changes` on the terminal `tool_call` frame must ride
/// the live WebSocket frame AND be persisted (replay source) with the exact
/// snake_case contract, omitted on the running frame, never serialized null.
#[tokio::test]
async fn file_changes_survive_live_ws_and_persistence_for_tool_call() {
    let (repo, _db) = setup_repo().await;
    let bus = Arc::new(BroadcastEventBus::new(64));
    let mut ws_rx = bus.subscribe();
    let (tx, _) = broadcast::channel(64);
    let relay = StreamRelay::new(
        "conv-1".into(),
        "asst-1".into(),
        "turn-1".into(),
        "system_default_user".into(),
        repo.clone(),
        bus,
    );
    let rx = tx.subscribe();
    let summary = sample_file_change_summary();
    tx.send(AgentStreamEvent::ToolCall(tool_call_frame(
        "patch-1",
        ToolCallStatus::Running,
        None,
    )))
    .unwrap();
    tx.send(AgentStreamEvent::ToolCall(tool_call_frame(
        "patch-1",
        ToolCallStatus::Completed,
        Some(summary.clone()),
    )))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

    relay.consume(rx).await;

    let messages = repo
        .list_messages_page(
            "system_default_user",
            "conv-1",
            &MessagePageParams {
                limit: 100,
                direction: MessagePageDirection::InitialLatest,
            },
        )
        .await
        .unwrap();
    let row = messages
        .items
        .iter()
        .find(|row| row.id == "patch-1" && row.r#type == "tool_call")
        .expect("tool_call row persisted");
    let content: serde_json::Value = serde_json::from_str(&row.content).unwrap();
    assert_eq!(content["file_changes"]["result"], "applied");
    assert_eq!(content["file_changes"]["files"][0]["path"], "src/a.rs");
    assert_eq!(content["file_changes"]["files"][0]["op"], "add");
    assert_eq!(content["file_changes"]["files"][0]["status"], "applied");
    assert_eq!(content["file_changes"]["files"][0]["added"], 3);
    assert!(content["file_changes"].get("rollback").is_none());
    assert!(
        content["file_changes"]["files"][0].get("removed").is_none(),
        "absent counts omitted: {}",
        content["file_changes"]
    );
    assert!(
        !row.content.contains("null"),
        "no null in persisted content: {}",
        row.content
    );
    // Replay: the persisted JSON decodes back into the typed event.
    let decoded: ToolCallEventData = serde_json::from_str(&row.content).unwrap();
    assert_eq!(decoded.file_changes, Some(summary));

    let mut frames = Vec::new();
    while let Ok(evt) = ws_rx.try_recv() {
        if evt.name == "message.stream" && evt.data["type"] == "tool_call" && evt.data["data"]["call_id"] == "patch-1" {
            frames.push(evt.data["data"].clone());
        }
    }
    assert!(frames.len() >= 2, "running + terminal frames expected: {frames:?}");
    assert!(
        frames[0].get("file_changes").is_none(),
        "running frame carries no summary: {}",
        frames[0]
    );
    let terminal = frames
        .iter()
        .rev()
        .find(|frame| frame["status"] == "completed")
        .expect("terminal frame");
    assert_eq!(terminal["file_changes"]["result"], "applied");
    assert_eq!(terminal["file_changes"]["files"][0]["op"], "add");
    assert!(!serde_json::to_string(terminal).unwrap().contains("null"));
}

#[tokio::test]
async fn tool_call_without_file_changes_omits_field_in_ws_and_persistence() {
    let (repo, _db) = setup_repo().await;
    let bus = Arc::new(BroadcastEventBus::new(64));
    let mut ws_rx = bus.subscribe();
    let (tx, _) = broadcast::channel(64);
    let relay = StreamRelay::new(
        "conv-1".into(),
        "asst-1".into(),
        "turn-1".into(),
        "system_default_user".into(),
        repo.clone(),
        bus,
    );
    let rx = tx.subscribe();
    let mut plain = tool_call_frame("glob-2", ToolCallStatus::Completed, None);
    plain.name = "Glob".into();
    plain.output = Some("src/main.rs".into());
    tx.send(AgentStreamEvent::ToolCall(plain)).unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
    relay.consume(rx).await;

    let messages = repo
        .list_messages_page(
            "system_default_user",
            "conv-1",
            &MessagePageParams {
                limit: 100,
                direction: MessagePageDirection::InitialLatest,
            },
        )
        .await
        .unwrap();
    let row = messages.items.iter().find(|row| row.id == "glob-2").expect("row");
    assert!(
        !row.content.contains("file_changes"),
        "absent file_changes stays out of stored content: {}",
        row.content
    );
    while let Ok(evt) = ws_rx.try_recv() {
        if evt.name == "message.stream" && evt.data["data"]["call_id"] == "glob-2" {
            assert!(
                evt.data["data"].get("file_changes").is_none(),
                "absent file_changes omitted on the wire: {}",
                evt.data
            );
        }
    }
}

/// REQ-047 Phase 2 tool_group mount: an item carrying `file_changes` survives
/// WS + persistence; sibling items without it omit the field.
#[tokio::test]
async fn file_changes_survive_live_ws_and_persistence_for_tool_group_item() {
    let (repo, _db) = setup_repo().await;
    let bus = Arc::new(BroadcastEventBus::new(64));
    let mut ws_rx = bus.subscribe();
    let (tx, _) = broadcast::channel(64);
    let relay = StreamRelay::new(
        "conv-1".into(),
        "asst-1".into(),
        "turn-1".into(),
        "system_default_user".into(),
        repo.clone(),
        bus,
    );
    let rx = tx.subscribe();
    let summary = sample_file_change_summary();
    let card = ToolCallEventData {
        image: None,
        call_id: "wf-1".into(),
        name: "Workflow".into(),
        args: json!({"script": "phase('Run')"}),
        status: ToolCallStatus::Running,
        input: None,
        output: None,
        description: Some("Run [0/2] · 2 agents".into()),
        parent_call_id: None,
        label: None,
        progress: None,
        file_changes: None,
    };
    let agents = vec![
        ToolGroupEntry {
            call_id: "wf-1:1".into(),
            name: "run:A".into(),
            status: ToolGroupStatus::Success,
            description: Some("1 file".into()),
            progress: None,
            file_changes: Some(summary.clone()),
        },
        ToolGroupEntry {
            call_id: "wf-1:2".into(),
            name: "run:B".into(),
            status: ToolGroupStatus::Success,
            description: Some("no files".into()),
            progress: None,
            file_changes: None,
        },
    ];
    tx.send(AgentStreamEvent::WorkflowProgress(WorkflowProgressData {
        card,
        agents,
        settle_only: false,
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();
    relay.consume(rx).await;

    let messages = repo
        .list_messages_page(
            "system_default_user",
            "conv-1",
            &MessagePageParams {
                limit: 100,
                direction: MessagePageDirection::InitialLatest,
            },
        )
        .await
        .unwrap();
    let group = messages
        .items
        .iter()
        .find(|row| row.r#type == "tool_group")
        .expect("tool_group row persisted");
    let content: serde_json::Value = serde_json::from_str(&group.content).unwrap();
    assert_eq!(content[0]["call_id"], "wf-1:1");
    assert_eq!(content[0]["file_changes"]["result"], "applied");
    assert_eq!(content[0]["file_changes"]["files"][0]["path"], "src/a.rs");
    assert!(
        content[1].get("file_changes").is_none(),
        "item without file_changes omits the field: {}",
        content[1]
    );
    assert!(
        !group.content.contains("null"),
        "no null in stored tool_group: {}",
        group.content
    );
    let decoded: Vec<ToolGroupEntry> = serde_json::from_str(&group.content).unwrap();
    assert_eq!(decoded[0].file_changes, Some(summary));

    let mut group_frame: Option<serde_json::Value> = None;
    while let Ok(evt) = ws_rx.try_recv() {
        if evt.name == "message.stream" && evt.data["type"] == "tool_group" {
            group_frame = Some(evt.data["data"].clone());
        }
    }
    let frame = group_frame.expect("tool_group WS frame");
    assert_eq!(frame[0]["file_changes"]["result"], "applied");
    assert!(frame[1].get("file_changes").is_none());
}

// ── REQ-052 Phase B: MCP elicitation frames ───────────────────────────────

#[tokio::test]
async fn elicitation_frame_is_forwarded_to_ws_and_not_persisted() {
    let (repo, _db) = setup_repo().await;
    let bus = Arc::new(BroadcastEventBus::new(64));
    let mut ws_rx = bus.subscribe();
    let (tx, _) = broadcast::channel(64);
    let relay = StreamRelay::new(
        "conv-1".into(),
        "asst-1".into(),
        "turn-1".into(),
        "system_default_user".into(),
        repo.clone(),
        bus,
    );
    let rx = tx.subscribe();
    tx.send(AgentStreamEvent::Elicitation(json!({
        "session_id": "conv-1",
        "request_id": "elicit-1",
        "server": "aionui-cua",
        "message": "Allow desktop control?",
        "requested_schema": { "type": "object", "properties": { "allow": { "type": "boolean" } } }
    })))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

    relay.consume(rx).await;

    let mut frames = Vec::new();
    while let Ok(evt) = ws_rx.try_recv() {
        if evt.name == "message.stream" && evt.data["type"] == "elicitation" {
            frames.push(evt.data["data"].clone());
        }
    }
    assert_eq!(frames.len(), 1, "one live elicitation frame");
    assert_eq!(frames[0]["session_id"], "conv-1");
    assert_eq!(frames[0]["request_id"], "elicit-1");
    assert_eq!(frames[0]["server"], "aionui-cua");
    assert_eq!(frames[0]["message"], "Allow desktop control?");
    assert_eq!(frames[0]["requested_schema"]["properties"]["allow"]["type"], "boolean");

    let messages = repo
        .list_messages_page(
            "system_default_user",
            "conv-1",
            &MessagePageParams {
                limit: 100,
                direction: MessagePageDirection::InitialLatest,
            },
        )
        .await
        .unwrap();
    assert!(
        messages.items.iter().all(|row| !row.content.contains("elicit-1")),
        "elicitation frames are live-only and never persisted"
    );
}

async fn run_elicitation_resolution(
    decision: aionui_session::ResolutionDecision,
) -> (Vec<String>, Option<String>, bool) {
    use aionui_ai_agent::protocol::events::AskResolvedEventData;

    let (repo, _db) = setup_repo().await;
    let bus = Arc::new(BroadcastEventBus::new(256));
    let mut ws_rx = bus.subscribe();
    let (tx, _) = broadcast::channel(64);
    let relay = StreamRelay::new(
        "conv-1".into(),
        "asst-1".into(),
        "turn-1".into(),
        "system_default_user".into(),
        repo.clone(),
        bus,
    )
    .with_turn_activity_enabled(true);
    let rx = tx.subscribe();
    tx.send(AgentStreamEvent::Elicitation(json!({
        "session_id": "conv-1",
        "request_id": "elicit-9",
        "server": "aionui-cua",
        "message": "Allow?",
        "requested_schema": { "type": "object" }
    })))
    .unwrap();
    tx.send(AgentStreamEvent::ElicitationResolved(AskResolvedEventData {
        request_id: "elicit-9".into(),
        decision,
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData::default())).unwrap();

    relay.consume(rx).await;

    let mut removed_ids = Vec::new();
    let mut resolved_block_status: Option<String> = None;
    let mut saw_internal_resolved_frame = false;
    while let Ok(evt) = ws_rx.try_recv() {
        if evt.name == "confirmation.remove" {
            removed_ids.push(evt.data["id"].as_str().unwrap_or("").to_owned());
        }
        if evt.name == "message.stream" && evt.data["type"] == "elicitation_resolved" {
            saw_internal_resolved_frame = true;
        }
        if evt.name == "message.turnActivity"
            && let Some(blocks) = evt.data["activity"]["blocks"].as_array()
            && let Some(block) = blocks.iter().find(|block| block["id"] == "perm:elicit-9")
        {
            resolved_block_status = block["status"].as_str().map(str::to_owned);
        }
    }
    assert!(
        !saw_internal_resolved_frame,
        "ElicitationResolved is internal-only and never forwarded to the WS"
    );
    (removed_ids, resolved_block_status, saw_internal_resolved_frame)
}

#[tokio::test]
async fn elicitation_resolved_unknown_broadcasts_confirmation_remove_and_closes_activity_block() {
    let (removed_ids, resolved_block_status, _) =
        run_elicitation_resolution(aionui_session::ResolutionDecision::Unknown).await;
    assert!(
        removed_ids.iter().any(|id| id == "elicit-9"),
        "BUG-174: an Unknown (stop/cancel) resolution must still broadcast confirmation.remove keyed by request_id: {removed_ids:?}"
    );
    assert_eq!(
        resolved_block_status.as_deref(),
        Some("stopped"),
        "turn activity permission block resolves to stopped after a cancelled elicitation"
    );
}

#[tokio::test]
async fn elicitation_resolved_allow_closes_activity_block_without_relay_remove() {
    let (removed_ids, resolved_block_status, _) =
        run_elicitation_resolution(aionui_session::ResolutionDecision::Allow).await;
    assert!(
        removed_ids.is_empty(),
        "BUG-201: normal Allow elicitation answers are removed by the answer route, not the relay: {removed_ids:?}"
    );
    assert_eq!(
        resolved_block_status.as_deref(),
        Some("done"),
        "turn activity permission block resolves to done after an accept"
    );
}
