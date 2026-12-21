//! BUG-163: truncation must be observable (warn log with reason and drop
//! counts). Kept in a dedicated test binary so the thread-local tracing
//! subscriber is not raced by unrelated parallel unit tests.

use std::io::Write;
use std::sync::{Arc, Mutex};

use aionui_ai_agent::AgentStreamEvent;
use aionui_ai_agent::protocol::events::{ToolCallEventData, ToolCallStatus};
use aionui_api_types::TurnActivityStatus;
use aionui_conversation::turn_activity::{MAX_ACTIVITY_JSON_BYTES, TurnActivitySeed, TurnActivityTracker};
use tracing::Level;
use tracing_subscriber::fmt;

#[derive(Clone)]
struct SharedLogBuffer(Arc<Mutex<Vec<u8>>>);

impl Write for SharedLogBuffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log buffer lock").extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn seed() -> TurnActivitySeed {
    TurnActivitySeed {
        conversation_id: "conv-log".into(),
        turn_id: "turn-log".into(),
        assistant_msg_id: Some("msg-log".into()),
        started_at_ms: Some(1_000),
        hidden: false,
    }
}

fn tool_event(call_id: &str, name: &str, status: ToolCallStatus) -> AgentStreamEvent {
    AgentStreamEvent::ToolCall(ToolCallEventData {
        call_id: call_id.into(),
        name: name.into(),
        args: serde_json::Value::Null,
        status,
        input: None,
        output: None,
        description: None,
        parent_call_id: None,
        image: None,
        label: None,
        progress: None,
        file_changes: None,
    })
}

#[test]
fn truncation_warns_with_reason_and_dropped_counts() {
    let buffer = Arc::new(Mutex::new(Vec::<u8>::new()));
    let make_writer = {
        let buffer = Arc::clone(&buffer);
        move || SharedLogBuffer(Arc::clone(&buffer))
    };
    let subscriber = fmt::Subscriber::builder()
        .with_max_level(Level::WARN)
        .with_writer(make_writer)
        .with_ansi(false)
        .finish();
    let guard = tracing::subscriber::set_default(subscriber);

    // 1) Block-limit truncation with a low test threshold: 8 top-level blocks,
    // 5 retained, 3 dropped; finish logs the terminal drop total.
    let mut block_limited = TurnActivityTracker::new(seed()).with_max_blocks(5);
    for i in 0..8 {
        block_limited.observe(&tool_event(&format!("b{i}"), "", ToolCallStatus::Completed));
    }
    block_limited.finish(TurnActivityStatus::Done);
    let block_snap = block_limited.snapshot();
    assert!(block_snap.truncated);
    assert_eq!(block_snap.blocks.len(), 5);

    // 2) Byte-budget truncation: one huge parallel tool_group over 256 KiB.
    let mut byte_limited = TurnActivityTracker::new(seed());
    for i in 0..1_400 {
        byte_limited.observe(&tool_event(&format!("c{i}"), "Read", ToolCallStatus::Running));
    }
    let byte_snap = byte_limited.snapshot();
    assert!(byte_snap.truncated);
    assert!(serde_json::to_string(&byte_snap).unwrap().len() <= MAX_ACTIVITY_JSON_BYTES);

    drop(guard);
    let logs = String::from_utf8(buffer.lock().expect("log buffer lock").clone()).expect("utf8 logs");

    assert!(
        logs.contains("turn activity truncated: block limit reached"),
        "missing block-limit warn: {logs}"
    );
    assert!(logs.contains("block_limit"), "missing block_limit reason: {logs}");
    assert!(logs.contains("max_blocks=5"), "missing max_blocks field: {logs}");
    assert!(logs.contains("dropped_blocks=1"), "missing first-drop count: {logs}");
    assert!(
        logs.contains("turn activity finished after block-limit truncation"),
        "missing terminal summary: {logs}"
    );
    assert!(logs.contains("dropped_blocks=3"), "missing total-drop count: {logs}");

    assert!(
        logs.contains("turn activity truncated: snapshot exceeds JSON byte budget"),
        "missing byte-budget warn: {logs}"
    );
    assert!(
        logs.contains("activity_json_byte_budget"),
        "missing byte reason: {logs}"
    );
    assert!(logs.contains("max_bytes=262144"), "missing max_bytes field: {logs}");
    assert!(
        logs.contains("dropped_oldest_children"),
        "missing dropped children field: {logs}"
    );
    assert!(logs.contains("turn-log"), "missing turn_id context: {logs}");
    assert!(logs.contains("conv-log"), "missing conversation_id context: {logs}");
    assert!(
        !logs.contains("c1399"),
        "logs must not include block content/ids: {logs}"
    );
}
