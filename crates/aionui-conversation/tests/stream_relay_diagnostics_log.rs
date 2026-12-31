//! BUG-222: `stream_relay_emits_feedback_runtime_terminal_log` asserts the
//! feedback diagnostics INFO lines emitted inside `StreamRelay::consume`.
//!
//! Kept in its own integration test binary (one test per process; same
//! approach as `tests/turn_activity_truncation_log.rs`). The capturing
//! `tracing::subscriber::with_default` only installs a thread-local
//! subscriber, while tracing-core keeps callsite interest process-global:
//! when unrelated unit tests run in parallel in the same binary, the
//! callsites this test relies on can be registered first by another
//! subscriber-less test thread (cached as `never`) or rebuilt while a
//! stricter scoped subscriber is alive, so the captured buffer intermittently
//! loses lines. A dedicated process removes that race.
//!
//! Do not add a second `with_default` log-capture test to this file: tests in
//! one binary still share the process-global callsite interest cache.

use std::io::Write;
use std::sync::{Arc, Mutex};

use aionui_ai_agent::AgentStreamEvent;
use aionui_ai_agent::protocol::events::ErrorEventData;
use aionui_common::now_ms;
use aionui_conversation::stream_relay::{RelayTerminal, StreamRelay};
use aionui_db::{IConversationRepository, SqliteConversationRepository, init_database_memory, models::ConversationRow};
use aionui_realtime::BroadcastEventBus;
use tokio::sync::broadcast;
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

fn capture_logs(level: Level, f: impl FnOnce()) -> String {
    let buffer = Arc::new(Mutex::new(Vec::<u8>::new()));
    let make_writer = {
        let buffer = Arc::clone(&buffer);
        move || SharedLogBuffer(Arc::clone(&buffer))
    };
    let subscriber = fmt::Subscriber::builder()
        .with_max_level(level)
        .with_writer(make_writer)
        .with_ansi(false)
        .finish();

    tracing::subscriber::with_default(subscriber, f);
    String::from_utf8(buffer.lock().expect("log buffer lock").clone()).expect("utf8 logs")
}

#[test]
fn stream_relay_emits_feedback_runtime_terminal_log() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let captured = capture_logs(Level::INFO, || {
        runtime.block_on(async {
            let db = init_database_memory().await.unwrap();
            let repo = Arc::new(SqliteConversationRepository::new(db.pool().clone()));
            let now = now_ms();
            repo.create(&ConversationRow {
                id: "conv-1".into(),
                user_id: "system_default_user".into(),
                name: "Feedback diagnostics log".into(),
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

            let bus = Arc::new(BroadcastEventBus::new(64));
            let (tx, rx) = broadcast::channel(64);

            let relay = StreamRelay::new(
                "conv-1".into(),
                "asst-1".into(),
                "turn-1".into(),
                "system_default_user".into(),
                repo,
                bus,
            );

            tx.send(AgentStreamEvent::Error(ErrorEventData::legacy(
                "Something went wrong",
                None,
            )))
            .unwrap();
            drop(tx);

            let outcome = relay.consume(rx).await;
            assert_eq!(
                outcome.terminal,
                RelayTerminal::Error {
                    code: None,
                    retryable: None,
                }
            );
            db.close().await;
        });
    });

    assert!(captured.contains("aionui_feedback_diagnostics"), "{captured}");
    assert!(captured.contains("feedback.runtime.turn_terminal"), "{captured}");
    assert!(captured.contains("conversation_id=conv-1"), "{captured}");
    assert!(captured.contains("turn_id=turn-1"), "{captured}");
    assert!(captured.contains("msg_id=asst-1"), "{captured}");
    assert!(captured.contains("event_type=Error"), "{captured}");
    assert!(captured.contains("text_len=0"), "{captured}");
}
