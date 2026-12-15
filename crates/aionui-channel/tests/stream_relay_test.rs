use std::sync::Arc;

use aionui_ai_agent::AgentStreamEvent;
use aionui_ai_agent::protocol::events::{
    ErrorEventData, FinishEventData, TextEventData, ToolCallEventData, ToolCallStatus,
};
use aionui_channel::stream_relay::{ChannelStreamRelay, MessageRecorder, RelayConfig, throttle_ms_for_platform};
use aionui_channel::types::PluginType;
use tokio::sync::broadcast;

// ── RelayConfig construction ─────────────────────────────────────

#[test]
fn slack_uses_larger_throttle_than_others() {
    // Slack's chat.update is rate-limited harder, so it gets a wider interval;
    // the other editable platforms must stay at the original 500 ms.
    assert_eq!(throttle_ms_for_platform(PluginType::Slack), 1200);
    assert_eq!(throttle_ms_for_platform(PluginType::Discord), 1000);
    assert_eq!(throttle_ms_for_platform(PluginType::Telegram), 500);
    assert_eq!(throttle_ms_for_platform(PluginType::Lark), 500);
    assert_eq!(throttle_ms_for_platform(PluginType::Dingtalk), 500);
    assert_eq!(throttle_ms_for_platform(PluginType::Weixin), 500);
}

#[test]
fn relay_config_fields() {
    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Telegram,
        plugin_id: "telegram".into(),
        chat_id: "123".into(),
        throttle_ms: 500,
    };
    assert_eq!(config.throttle_ms, 500);
    assert_eq!(config.plugin_id, "telegram");
}

// ── Full relay run with mock ChannelSender ───────────────────────

#[tokio::test]
async fn relay_sends_thinking_then_final_message() {
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Telegram,
        plugin_id: "telegram".into(),
        chat_id: "chat_1".into(),
        throttle_ms: 10,
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone());

    let rx = event_tx.subscribe();

    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: "Hello".into(),
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: " World".into(),
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    relay.run(rx).await;

    let sends = recorder.take_sends();
    assert!(!sends.is_empty());
    assert!(sends[0].text.as_deref().unwrap().contains("Thinking"));

    let edits = recorder.take_edits();
    let last = edits.last().unwrap();
    assert!(last.text.as_deref().unwrap().contains("Hello World"));
    assert!(last.buttons.is_some());
}

#[tokio::test]
async fn relay_handles_error_event() {
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Telegram,
        plugin_id: "telegram".into(),
        chat_id: "chat_1".into(),
        throttle_ms: 10,
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone());
    let rx = event_tx.subscribe();

    event_tx
        .send(AgentStreamEvent::Error(ErrorEventData::legacy("timeout", None)))
        .unwrap();

    relay.run(rx).await;

    let edits = recorder.take_edits();
    let last = edits.last().unwrap();
    assert!(last.text.as_deref().unwrap().contains("timeout"));
}

#[tokio::test]
async fn weixin_flushes_pending_text_before_tool_call() {
    // Port of AionUi TS fix `406a62665` to the backend relay layer. On
    // WeChat, in-place editing is not supported, so a tool-status update
    // would otherwise overwrite any assistant text the user hasn't yet
    // seen. The relay should flush buffered text as an independent
    // send_message before rendering the tool-call indicator, matching the
    // TS WeixinPlugin.sendTextNow draft-flush behaviour.
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Weixin,
        plugin_id: "weixin".into(),
        chat_id: "chat_1".into(),
        throttle_ms: 10_000, // large throttle so the mid-stream edit doesn't fire
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone());
    let rx = event_tx.subscribe();

    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: "Here is the plan:".into(),
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::ToolCall(ToolCallEventData {
            image: None,
            call_id: "call-1".into(),
            name: "read_file".into(),
            args: serde_json::Value::Null,
            status: ToolCallStatus::Running,
            description: None,
            parent_call_id: None,
            input: None,
            output: None,
            label: None,
            progress: None,
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    relay.run(rx).await;

    let sends = recorder.take_sends();
    // WeChat relay does NOT send a "Thinking..." placeholder. The first
    // send_message should be the flushed assistant text triggered by the
    // ToolCall event.
    assert!(!sends.is_empty(), "expected flush send_message, got {:?}", sends);
    let flushed = &sends[0];
    assert!(
        flushed.text.as_deref().unwrap().contains("Here is the plan"),
        "expected flushed text, got {:?}",
        flushed.text
    );
}

#[tokio::test]
async fn telegram_does_not_flush_text_before_tool_call() {
    // Non-WeChat platforms support edit_message, so the TS flush rule does
    // not apply — the relay should continue to edit the placeholder in
    // place without issuing a new send_message for the buffered text.
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Telegram,
        plugin_id: "telegram".into(),
        chat_id: "chat_1".into(),
        throttle_ms: 10_000,
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone());
    let rx = event_tx.subscribe();

    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: "Here is the plan:".into(),
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::ToolCall(ToolCallEventData {
            image: None,
            call_id: "call-1".into(),
            name: "read_file".into(),
            args: serde_json::Value::Null,
            status: ToolCallStatus::Running,
            description: None,
            parent_call_id: None,
            input: None,
            output: None,
            label: None,
            progress: None,
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    relay.run(rx).await;

    let sends = recorder.take_sends();
    // Only the "Thinking..." placeholder is sent — no flush on non-WeChat.
    assert_eq!(sends.len(), 1, "unexpected extra sends: {:?}", sends);
}

#[tokio::test]
async fn weixin_skips_flush_when_buffer_is_empty() {
    // Tool call before any assistant text should not trigger a blank flush.
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Weixin,
        plugin_id: "weixin".into(),
        chat_id: "chat_1".into(),
        throttle_ms: 10_000,
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone());
    let rx = event_tx.subscribe();

    event_tx
        .send(AgentStreamEvent::ToolCall(ToolCallEventData {
            image: None,
            call_id: "call-1".into(),
            name: "read_file".into(),
            args: serde_json::Value::Null,
            status: ToolCallStatus::Running,
            description: None,
            parent_call_id: None,
            input: None,
            output: None,
            label: None,
            progress: None,
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    relay.run(rx).await;

    let sends = recorder.take_sends();
    // WeChat relay does NOT send Thinking placeholder, and with no buffered
    // text there should be zero sends (no flush needed).
    assert_eq!(sends.len(), 0, "no sends expected for empty buffer: {:?}", sends);
}

#[tokio::test]
async fn relay_handles_channel_closed() {
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Telegram,
        plugin_id: "telegram".into(),
        chat_id: "chat_1".into(),
        throttle_ms: 10,
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone());
    let rx = event_tx.subscribe();

    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: "partial".into(),
        }))
        .unwrap();
    drop(event_tx);

    relay.run(rx).await;

    let edits = recorder.take_edits();
    assert!(!edits.is_empty());
    assert!(edits.last().unwrap().text.as_deref().unwrap().contains("partial"));
}

// ── REQ-028: segmented inbound delivery ──────────────────────────

use aionui_channel::error::ChannelError;
use aionui_channel::stream_relay::ChannelSender;
use aionui_channel::types::UnifiedOutgoingMessage;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Records every send with the id it returned, so a test can prove that a new
/// segment lands on a *new* message instead of editing the closed card.
struct IdRecorder {
    sends: Mutex<Vec<(String, String)>>,
    edits: Mutex<Vec<(String, String)>>,
    next_id: AtomicUsize,
}

impl IdRecorder {
    fn new() -> Self {
        Self {
            sends: Mutex::new(Vec::new()),
            edits: Mutex::new(Vec::new()),
            next_id: AtomicUsize::new(0),
        }
    }

    fn sends(&self) -> Vec<(String, String)> {
        self.sends.lock().unwrap().clone()
    }

    fn edits(&self) -> Vec<(String, String)> {
        self.edits.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl ChannelSender for IdRecorder {
    async fn send_message(
        &self,
        _owner_user_id: &str,
        _plugin_id: &str,
        _chat_id: &str,
        message: UnifiedOutgoingMessage,
    ) -> Result<String, ChannelError> {
        let id = format!("m{}", self.next_id.fetch_add(1, Ordering::SeqCst) + 1);
        self.sends
            .lock()
            .unwrap()
            .push((id.clone(), message.text.unwrap_or_default()));
        Ok(id)
    }

    async fn edit_message(
        &self,
        _owner_user_id: &str,
        _plugin_id: &str,
        _chat_id: &str,
        message_id: &str,
        message: UnifiedOutgoingMessage,
    ) -> Result<(), ChannelError> {
        self.edits
            .lock()
            .unwrap()
            .push((message_id.to_owned(), message.text.unwrap_or_default()));
        Ok(())
    }
}

fn config(platform: PluginType) -> RelayConfig {
    RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform,
        plugin_id: platform.to_string(),
        chat_id: "chat_1".into(),
        throttle_ms: 10,
    }
}

fn text(content: &str) -> AgentStreamEvent {
    AgentStreamEvent::Text(TextEventData {
        content: content.into(),
    })
}

fn finish() -> AgentStreamEvent {
    AgentStreamEvent::Finish(FinishEventData { session_id: None })
}

#[tokio::test]
async fn editable_relay_opens_a_new_message_for_each_segment() {
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(IdRecorder::new());
    let relay = ChannelStreamRelay::new(config(PluginType::Telegram), recorder.clone()).with_segmented_delivery(true);
    let rx = event_tx.subscribe();

    for event in [text("alpha"), AgentStreamEvent::SegmentBreak, text("beta"), finish()] {
        event_tx.send(event).unwrap();
    }
    relay.run(rx).await;

    let sends = recorder.sends();
    assert_eq!(
        sends.len(),
        2,
        "placeholder + one new card for the second segment: {sends:?}"
    );
    assert!(sends[0].1.contains("Thinking"));
    assert_eq!(sends[1].1, "beta");
    assert_ne!(sends[0].0, sends[1].0, "the new segment must get a new message id");

    let edits = recorder.edits();
    assert!(
        edits.iter().any(|(id, text)| id == &sends[0].0 && text == "alpha"),
        "the first card must be closed with the first segment: {edits:?}"
    );
    assert_eq!(
        edits.last().unwrap().0,
        sends[1].0,
        "the final edit must target the new card"
    );
    assert_eq!(edits.last().unwrap().1, "beta");
}

#[tokio::test]
async fn editable_relay_ignores_segment_break_when_the_switch_is_off() {
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(IdRecorder::new());
    let relay = ChannelStreamRelay::new(config(PluginType::Telegram), recorder.clone()).with_segmented_delivery(false);
    let rx = event_tx.subscribe();

    for event in [text("alpha"), AgentStreamEvent::SegmentBreak, text("beta"), finish()] {
        event_tx.send(event).unwrap();
    }
    relay.run(rx).await;

    let sends = recorder.sends();
    assert_eq!(sends.len(), 1, "switch off: only the thinking card exists: {sends:?}");
    let edits = recorder.edits();
    assert_eq!(
        edits.last().unwrap().1,
        "alphabeta",
        "switch off must keep one message for the whole turn"
    );
}

#[tokio::test]
async fn weixin_relay_flushes_once_per_segment() {
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(IdRecorder::new());
    let relay = ChannelStreamRelay::new(config(PluginType::Weixin), recorder.clone()).with_segmented_delivery(true);
    let rx = event_tx.subscribe();

    for event in [text("alpha"), AgentStreamEvent::SegmentBreak, text("beta"), finish()] {
        event_tx.send(event).unwrap();
    }
    relay.run(rx).await;

    let sends = recorder.sends();
    assert_eq!(sends.len(), 2, "WeChat sends each segment separately: {sends:?}");
    assert_eq!(sends[0].1, "alpha");
    assert_eq!(sends[1].1, "beta");
}

#[tokio::test]
async fn weixin_relay_ignores_segment_break_when_the_switch_is_off() {
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(IdRecorder::new());
    let relay = ChannelStreamRelay::new(config(PluginType::Weixin), recorder.clone()).with_segmented_delivery(false);
    let rx = event_tx.subscribe();

    for event in [text("alpha"), AgentStreamEvent::SegmentBreak, text("beta"), finish()] {
        event_tx.send(event).unwrap();
    }
    relay.run(rx).await;

    let sends = recorder.sends();
    assert_eq!(sends.len(), 1, "switch off: one final send: {sends:?}");
    assert_eq!(sends[0].1, "alphabeta");
}
