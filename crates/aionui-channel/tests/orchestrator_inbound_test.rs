//! BUG-189: Lark image messages flow through the orchestrator as file
//! attachments, and attachment failures produce a friendly Chinese notice
//! without dispatching to the agent.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aionui_ai_agent::agent_task::{AgentInstance, IAgentTask};
use aionui_ai_agent::protocol::events::FinishEventData;
use aionui_ai_agent::types::{BuildTaskOptions, SendMessageData};
use aionui_ai_agent::{AgentError, AgentSendError, AgentStreamEvent, IMockAgent, IWorkerTaskManager};
use aionui_api_types::WebSocketMessage;
use aionui_channel::action::ActionExecutor;
use aionui_channel::channel_settings::ChannelSettingsService;
use aionui_channel::inbound::{
    InboundAttachmentError, InboundAttachmentResolver, MaterializedAttachment, save_inbound_image,
};
use aionui_channel::message_service::ChannelMessageService;
use aionui_channel::orchestrator::ChannelOrchestrator;
use aionui_channel::outbound::OutboundRegistry;
use aionui_channel::pairing::PairingService;
use aionui_channel::session::SessionManager;
use aionui_channel::stream_relay::ChannelSender;
use aionui_channel::types::{
    MessageContentType, PluginType, UnifiedAttachment, UnifiedIncomingMessage, UnifiedMessageContent,
    UnifiedOutgoingMessage, UnifiedUser,
};
use aionui_common::{AgentKillReason, AgentType, ConversationStatus, TimestampMs};
use aionui_conversation::ConversationService;
use aionui_conversation::skill_resolver::{ResolvedAgentSkill, SkillResolver};
use aionui_db::{
    IChannelRepository, SqliteAcpSessionRepository, SqliteAgentMetadataRepository, SqliteChannelRepository,
    SqliteClientPreferenceRepository, SqliteConversationRepository, SqliteProjectStore, init_database_memory,
};
use aionui_project::ProjectService;
use aionui_realtime::EventBroadcaster;
use async_trait::async_trait;
use tokio::sync::{broadcast, mpsc};

const OWNER_ID: &str = "system_default_user";
const PNG_BYTES: &[u8] = &[0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 4, 5, 6];

struct TestBroadcaster {
    events: Mutex<Vec<WebSocketMessage<serde_json::Value>>>,
}

impl EventBroadcaster for TestBroadcaster {
    fn broadcast(&self, event: WebSocketMessage<serde_json::Value>) {
        self.events.lock().unwrap().push(event);
    }
}

struct NoopSkillResolver;

#[async_trait]
impl SkillResolver for NoopSkillResolver {
    async fn auto_inject_names(&self) -> Vec<String> {
        Vec::new()
    }

    async fn resolve_skills(&self, _names: &[String]) -> Vec<ResolvedAgentSkill> {
        Vec::new()
    }
}

struct RecordingAgent {
    conversation_id: String,
    workspace: String,
    event_tx: broadcast::Sender<AgentStreamEvent>,
    sent: Arc<Mutex<Vec<SendMessageData>>>,
}

impl RecordingAgent {
    fn new(conversation_id: &str, sent: Arc<Mutex<Vec<SendMessageData>>>) -> Self {
        let (event_tx, _) = broadcast::channel(16);
        Self {
            conversation_id: conversation_id.to_owned(),
            // Must exist on disk: the conversation layer validates that the
            // resolved agent workspace is usable before sending the prompt.
            workspace: std::env::temp_dir().to_string_lossy().into_owned(),
            event_tx,
            sent,
        }
    }
}

#[async_trait]
impl IAgentTask for RecordingAgent {
    fn agent_type(&self) -> AgentType {
        AgentType::Aionrs
    }

    fn conversation_id(&self) -> &str {
        &self.conversation_id
    }

    fn workspace(&self) -> &str {
        &self.workspace
    }

    fn status(&self) -> Option<ConversationStatus> {
        Some(ConversationStatus::Finished)
    }

    fn last_activity_at(&self) -> TimestampMs {
        0
    }

    fn subscribe(&self) -> broadcast::Receiver<AgentStreamEvent> {
        self.event_tx.subscribe()
    }

    async fn send_message(&self, data: SendMessageData) -> Result<(), AgentSendError> {
        self.sent.lock().unwrap().push(data);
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

impl IMockAgent for RecordingAgent {}

struct RecordingTaskManager {
    agents: Mutex<HashMap<String, AgentInstance>>,
    sent: Arc<Mutex<Vec<SendMessageData>>>,
}

impl RecordingTaskManager {
    fn new() -> Self {
        Self {
            agents: Mutex::new(HashMap::new()),
            sent: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn sent_messages(&self) -> Vec<SendMessageData> {
        self.sent.lock().unwrap().clone()
    }
}

#[async_trait]
impl IWorkerTaskManager for RecordingTaskManager {
    fn get_task(&self, conversation_id: &str) -> Option<AgentInstance> {
        self.agents.lock().unwrap().get(conversation_id).cloned()
    }

    async fn get_or_build_task(
        &self,
        conversation_id: &str,
        _options: BuildTaskOptions,
    ) -> Result<AgentInstance, AgentError> {
        let mut agents = self.agents.lock().unwrap();
        if let Some(agent) = agents.get(conversation_id) {
            return Ok(agent.clone());
        }
        let agent = AgentInstance::Mock(Arc::new(RecordingAgent::new(conversation_id, Arc::clone(&self.sent))));
        agents.insert(conversation_id.to_owned(), agent.clone());
        Ok(agent)
    }

    fn kill(&self, conversation_id: &str, _reason: Option<AgentKillReason>) -> Result<(), AgentError> {
        self.agents.lock().unwrap().remove(conversation_id);
        Ok(())
    }

    fn kill_and_wait(
        &self,
        conversation_id: &str,
        reason: Option<AgentKillReason>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        let _ = self.kill(conversation_id, reason);
        Box::pin(std::future::ready(()))
    }

    async fn clear(&self) {
        self.agents.lock().unwrap().clear();
    }

    fn active_count(&self) -> usize {
        self.agents.lock().unwrap().len()
    }

    fn collect_idle(&self, _idle_threshold_ms: TimestampMs) -> Vec<String> {
        Vec::new()
    }
}

#[derive(Default)]
struct RecordingSender {
    messages: Mutex<Vec<String>>,
}

impl RecordingSender {
    fn texts(&self) -> Vec<String> {
        self.messages.lock().unwrap().clone()
    }
}

#[async_trait]
impl ChannelSender for RecordingSender {
    async fn send_message(
        &self,
        _owner_user_id: &str,
        _plugin_id: &str,
        _chat_id: &str,
        message: UnifiedOutgoingMessage,
    ) -> Result<String, aionui_channel::error::ChannelError> {
        self.messages.lock().unwrap().push(message.text.unwrap_or_default());
        Ok("om_sent_1".to_owned())
    }

    async fn edit_message(
        &self,
        _owner_user_id: &str,
        _plugin_id: &str,
        _chat_id: &str,
        _message_id: &str,
        _message: UnifiedOutgoingMessage,
    ) -> Result<(), aionui_channel::error::ChannelError> {
        Ok(())
    }
}

/// Mock inbound resolver that writes a real PNG through the shared saver.
struct SavingResolver;

#[async_trait]
impl InboundAttachmentResolver for SavingResolver {
    async fn materialize(
        &self,
        _owner_user_id: &str,
        platform: PluginType,
        message_id: &str,
        attachment: &UnifiedAttachment,
    ) -> Result<MaterializedAttachment, InboundAttachmentError> {
        let file_key = attachment
            .file_id
            .as_deref()
            .ok_or(InboundAttachmentError::MissingFileId)?;
        save_inbound_image(platform, message_id, file_key, PNG_BYTES).await
    }
}

struct FailingResolver {
    error: InboundAttachmentError,
}

#[async_trait]
impl InboundAttachmentResolver for FailingResolver {
    async fn materialize(
        &self,
        _owner_user_id: &str,
        _platform: PluginType,
        _message_id: &str,
        _attachment: &UnifiedAttachment,
    ) -> Result<MaterializedAttachment, InboundAttachmentError> {
        Err(self.error.clone())
    }
}

struct TestHarness {
    task_manager: Arc<RecordingTaskManager>,
    sender: Arc<RecordingSender>,
    broadcaster: Arc<TestBroadcaster>,
    _db: aionui_db::Database,
    message_tx: mpsc::Sender<UnifiedIncomingMessage>,
    _confirm_tx: mpsc::Sender<(String, String)>,
    _run_handle: tokio::task::JoinHandle<()>,
}

async fn setup(resolver: Arc<dyn InboundAttachmentResolver>) -> TestHarness {
    let db = init_database_memory().await.unwrap();
    let pool = db.pool().clone();
    let broadcaster = Arc::new(TestBroadcaster {
        events: Mutex::new(Vec::new()),
    });
    let repo: Arc<dyn IChannelRepository> = Arc::new(SqliteChannelRepository::new(pool.clone()));
    let pairing = Arc::new(PairingService::new(repo.clone(), broadcaster.clone()));
    let session_mgr = Arc::new(SessionManager::new(repo));
    let settings = Arc::new(ChannelSettingsService::new(Arc::new(
        SqliteClientPreferenceRepository::new(pool.clone()),
    )));
    let action_executor = Arc::new(ActionExecutor::new(
        Arc::clone(&pairing),
        Arc::clone(&session_mgr),
        Arc::clone(&settings),
        Some(OWNER_ID.to_owned()),
    ));

    // Authorize the IM user so the message is dispatched to the agent.
    let code = pairing
        .request_pairing(OWNER_ID, "ou_user_1", "lark", Some("Tester"))
        .await
        .unwrap();
    pairing.approve_pairing(OWNER_ID, &code).await.unwrap();

    let work_root = std::env::temp_dir();
    let task_manager = Arc::new(RecordingTaskManager::new());
    let task_manager_trait: Arc<dyn IWorkerTaskManager> = task_manager.clone();
    let conversation_svc = Arc::new(ConversationService::new(
        work_root.clone(),
        broadcaster.clone(),
        Arc::new(NoopSkillResolver),
        Arc::clone(&task_manager_trait),
        Arc::new(SqliteConversationRepository::new(pool.clone())),
        Arc::new(SqliteAgentMetadataRepository::new(pool.clone())),
        Arc::new(SqliteAcpSessionRepository::new(pool.clone())),
    ));
    let project_store: Arc<dyn aionui_db::IProjectStore> = Arc::new(SqliteProjectStore::new(pool));
    let project_service = Arc::new(ProjectService::new(project_store, work_root.join("conversations")));
    conversation_svc.with_project_service(project_service);

    let message_service = Arc::new(ChannelMessageService::new(
        conversation_svc,
        Arc::clone(&task_manager_trait),
        settings,
    ));
    let sender = Arc::new(RecordingSender::default());
    let outbound = Arc::new(OutboundRegistry::default());
    let orchestrator = ChannelOrchestrator::new(
        action_executor,
        message_service,
        Arc::clone(&session_mgr),
        sender.clone() as Arc<dyn ChannelSender>,
        outbound,
    )
    .with_inbound_attachment_resolver(Some(resolver));

    let (message_tx, message_rx) = mpsc::channel(16);
    let (confirm_tx, confirm_rx) = mpsc::channel(16);
    let run_handle = tokio::spawn(orchestrator.run(message_rx, confirm_rx));

    TestHarness {
        task_manager,
        sender,
        broadcaster,
        _db: db,
        message_tx,
        _confirm_tx: confirm_tx,
        _run_handle: run_handle,
    }
}

fn make_image_message(message_id: &str, file_key: &str) -> UnifiedIncomingMessage {
    UnifiedIncomingMessage {
        owner_user_id: None,
        id: message_id.to_owned(),
        platform: PluginType::Lark,
        chat_id: "oc_chat_1".into(),
        user: UnifiedUser {
            id: "ou_user_1".into(),
            username: None,
            display_name: "Tester".into(),
            avatar_url: None,
        },
        content: UnifiedMessageContent {
            content_type: MessageContentType::Photo,
            text: String::new(),
            attachments: Some(vec![UnifiedAttachment {
                file_id: Some(file_key.to_owned()),
                file_name: None,
                mime_type: Some("image/jpeg".into()),
                file_size: None,
                url: None,
                encryption_key: None,
            }]),
        },
        // After authorization: `authorized_at` is now; use a future timestamp
        // so the pre-authorization filter never drops the message.
        timestamp: aionui_common::now_ms() / 1000 + 60,
        reply_to_message_id: None,
        action: None,
        raw: None,
    }
}

fn make_text_message(message_id: &str, text: &str) -> UnifiedIncomingMessage {
    UnifiedIncomingMessage {
        owner_user_id: None,
        id: message_id.to_owned(),
        platform: PluginType::Lark,
        chat_id: "oc_chat_1".into(),
        user: UnifiedUser {
            id: "ou_user_1".into(),
            username: None,
            display_name: "Tester".into(),
            avatar_url: None,
        },
        content: UnifiedMessageContent {
            content_type: MessageContentType::Text,
            text: text.to_owned(),
            attachments: None,
        },
        timestamp: aionui_common::now_ms() / 1000 + 60,
        reply_to_message_id: None,
        action: None,
        raw: None,
    }
}

async fn wait_for_agent_send(
    task_manager: &RecordingTaskManager,
    sender: &RecordingSender,
    broadcaster: &TestBroadcaster,
) -> SendMessageData {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(data) = task_manager.sent_messages().into_iter().next() {
            return data;
        }
        if tokio::time::Instant::now() >= deadline {
            let events: Vec<String> = broadcaster
                .events
                .lock()
                .unwrap()
                .iter()
                .map(|event| format!("{}: {}", event.name, event.data))
                .collect();
            panic!(
                "agent send was not observed within 10s; sender texts={:?}; events={events:?}",
                sender.texts()
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn wait_for_sender_text(sender: &RecordingSender, needle: &str) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(text) = sender.texts().into_iter().find(|text| text.contains(needle)) {
            return text;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!(
                "sender notice containing {needle:?} was not observed within 10s; texts={:?}",
                sender.texts()
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn image_message_reaches_agent_with_upload_file() {
    let harness = setup(Arc::new(SavingResolver)).await;
    let message_id = format!("om_bug189_ok_{}", std::process::id());
    harness
        .message_tx
        .send(make_image_message(&message_id, "img_key_1"))
        .await
        .unwrap();

    let sent = wait_for_agent_send(&harness.task_manager, &harness.sender, &harness.broadcaster).await;
    assert_eq!(
        sent.files.len(),
        1,
        "materialized image must reach the agent as a file: {:?}",
        sent.files
    );
    let path = &sent.files[0];
    assert!(path.ends_with("image_img_key_1.png"), "{path}");
    assert!(std::path::Path::new(path).is_file(), "uploaded file must exist: {path}");
    let upload_root = std::env::temp_dir().join("aionui");
    assert!(
        std::path::Path::new(path).starts_with(&upload_root),
        "upload path under Upload root: {path}"
    );
    assert!(
        sent.content.contains("[[AION_FILES]]"),
        "attachment inlined into content: {}",
        sent.content
    );
    assert!(
        sent.content.contains(path.as_str()),
        "content carries the file path: {}",
        sent.content
    );
    assert!(
        harness
            .sender
            .texts()
            .iter()
            .all(|text| !text.contains("Failed to process") && !text.contains("图片或文件下载失败")),
        "success must not emit an error notice: {:?}",
        harness.sender.texts()
    );

    let _ = tokio::fs::remove_dir_all(
        std::env::temp_dir()
            .join("aionui")
            .join("channel-inbound")
            .join("lark")
            .join(&message_id),
    )
    .await;
}

#[tokio::test]
async fn image_download_failure_replies_friendly_notice_without_dispatch() {
    let harness = setup(Arc::new(FailingResolver {
        error: InboundAttachmentError::DownloadFailed("connection reset".into()),
    }))
    .await;
    harness
        .message_tx
        .send(make_image_message("om_bug189_fail", "img_key_fail"))
        .await
        .unwrap();

    let notice = wait_for_sender_text(&harness.sender, "图片或文件下载失败").await;
    assert_eq!(notice, "⚠️ 图片或文件下载失败，请稍后重试");
    assert!(!notice.contains("Failed to process"), "{notice}");
    assert!(
        !notice.contains("connection reset"),
        "raw error must not leak: {notice}"
    );
    assert!(
        harness.task_manager.sent_messages().is_empty(),
        "download failure must not dispatch to the agent"
    );
}

#[tokio::test]
async fn oversized_image_replies_size_notice_without_dispatch() {
    let harness = setup(Arc::new(FailingResolver {
        error: InboundAttachmentError::TooLarge {
            max_bytes: 10 * 1024 * 1024,
        },
    }))
    .await;
    harness
        .message_tx
        .send(make_image_message("om_bug189_big", "img_key_big"))
        .await
        .unwrap();

    let notice = wait_for_sender_text(&harness.sender, "图片或文件过大").await;
    assert!(notice.contains("10MB"), "{notice}");
    assert!(!notice.contains("Failed to process"), "{notice}");
    assert!(
        harness.task_manager.sent_messages().is_empty(),
        "oversized image must not dispatch to the agent"
    );
}

#[tokio::test]
async fn missing_image_key_replies_notice_without_dispatch() {
    let harness = setup(Arc::new(FailingResolver {
        error: InboundAttachmentError::MissingFileId,
    }))
    .await;
    harness
        .message_tx
        .send(make_image_message("om_bug189_nokey", ""))
        .await
        .unwrap();

    let notice = wait_for_sender_text(&harness.sender, "图片或文件信息缺失").await;
    assert_eq!(notice, "⚠️ 图片或文件信息缺失，无法下载，请重新发送");
    assert!(!notice.contains("Failed to process"), "{notice}");
    assert!(
        harness.task_manager.sent_messages().is_empty(),
        "missing image_key must not dispatch to the agent"
    );
}

#[tokio::test]
async fn text_message_regression_dispatches_without_files() {
    let harness = setup(Arc::new(FailingResolver {
        error: InboundAttachmentError::DownloadFailed("unused".into()),
    }))
    .await;
    harness
        .message_tx
        .send(make_text_message("om_bug189_text", "hello"))
        .await
        .unwrap();

    let sent = wait_for_agent_send(&harness.task_manager, &harness.sender, &harness.broadcaster).await;
    assert!(
        sent.files.is_empty(),
        "text-only message has no attachments: {:?}",
        sent.files
    );
    assert_eq!(sent.content, "hello");
    assert!(
        harness
            .sender
            .texts()
            .iter()
            .all(|text| !text.contains("图片或文件下载失败") && !text.contains("Failed to process")),
        "text message must not show an attachment notice: {:?}",
        harness.sender.texts()
    );
}
