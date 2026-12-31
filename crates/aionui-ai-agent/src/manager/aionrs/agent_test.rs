use std::collections::HashMap;
use std::env;
use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use aion_config::config::{McpServerConfig, TransportType};
use tokio::sync::broadcast::error::TryRecvError;
use tokio::time::timeout;

use super::*;
use crate::agent_task::IAgentTask;
use crate::protocol::events::FinishEventData;

async fn assert_no_stop_signal(agent: &AionrsAgentManager) {
    let notified = agent.cancel_notify.notified();
    tokio::pin!(notified);

    assert!(
        timeout(Duration::from_millis(20), &mut notified).await.is_err(),
        "idle stop must not leave a stale cancellation signal for the next turn"
    );
}

fn make_test_config() -> AionrsResolvedConfig {
    AionrsResolvedConfig {
        provider: "anthropic".into(),
        api_key: "sk-test-key".into(),
        model: "claude-sonnet-4-20250514".into(),
        base_url: None,
        system_prompt: None,
        max_tokens: None,
        max_turns: None,
        max_tool_call_malformed_turns: None,
        max_tool_call_failure_turns: None,
        compat_overrides: Default::default(),
        context_limit: None,
        session_directory: env::temp_dir().join("aionrs-test-sessions"),
        session_mode: None,
        skills: Vec::new(),
        skill_roots: Vec::new(),
        extra_mcp_servers: HashMap::new(),
        bedrock_config: None,
        runtime_env: Vec::new(),
        prompt_dump_dir: None,
        memory_dir: None,
        conversation_source: None,
        channel_chat_id: None,
    }
}

fn make_cli_args(project_dir: PathBuf, provider: &str, model: &str) -> CliArgs {
    CliArgs {
        provider: Some(provider.to_owned()),
        api_key: Some("sk-test-key".to_owned()),
        base_url: None,
        model: Some(model.to_owned()),
        max_tokens: None,
        thinking: None,
        thinking_budget: None,
        max_turns: None,
        max_tool_call_malformed_turns: None,
        max_tool_call_failure_turns: None,
        system_prompt: None,
        profile: None,
        auto_approve: false,
        project_dir: Some(project_dir),
    }
}

#[test]
fn send_message_origin_maps_to_aionrs_turn_origin() {
    assert_eq!(turn_origin_for(SendMessageOrigin::User), TurnOrigin::User);
    assert_eq!(turn_origin_for(SendMessageOrigin::AutoContinue), TurnOrigin::System);
    assert_eq!(turn_origin_for(SendMessageOrigin::TeamMailbox), TurnOrigin::System);
}

#[test]
fn resolve_aionui_config_discards_standalone_max_token_settings() {
    let project = tempfile::tempdir().unwrap();
    fs::write(
        project.path().join(".aionrs.toml"),
        r#"
[default]
max_tokens = 1234

[providers.openai.compat]
default_max_tokens = 2345

[[providers.openai.compat.model_max_tokens]]
pattern = "gpt-test"
max_tokens = 3456
"#,
    )
    .unwrap();
    let cli_args = make_cli_args(project.path().to_path_buf(), "openai", "gpt-test");

    let standalone = Config::resolve(&cli_args).unwrap();
    assert_eq!(standalone.max_tokens, Some(1234));
    assert_eq!(standalone.compat.default_max_tokens_for_model("gpt-test"), Some(3456));

    let embedded = resolve_aionui_config(&cli_args).unwrap();
    assert_eq!(embedded.max_tokens, None);
    assert_eq!(embedded.compat.default_max_tokens_for_model("gpt-test"), None);
}

#[test]
fn resolve_aionui_config_keeps_builtin_provider_max_token_policy() {
    let project = tempfile::tempdir().unwrap();
    fs::write(
        project.path().join(".aionrs.toml"),
        r#"
[providers.anthropic.compat]
default_max_tokens = 42

[[providers.anthropic.compat.model_max_tokens]]
pattern = "claude-sonnet-4-6"
max_tokens = 42
"#,
    )
    .unwrap();
    let cli_args = make_cli_args(project.path().to_path_buf(), "anthropic", "claude-sonnet-4-6");

    let embedded = resolve_aionui_config(&cli_args).unwrap();
    assert_eq!(embedded.max_tokens, None);
    assert_eq!(
        embedded.compat.default_max_tokens_for_model("claude-sonnet-4-6"),
        Some(128_000)
    );
}

#[test]
fn aionrs_final_input_dump_value_contains_raw_split_input_and_context() {
    let mut mcp_env = HashMap::new();
    mcp_env.insert("TOKEN".to_owned(), "raw-token-value".to_owned());

    let mut mcp_servers = HashMap::new();
    mcp_servers.insert(
        "raw-mcp".to_owned(),
        McpServerConfig {
            transport: TransportType::Stdio,
            command: Some("/bin/raw-mcp".to_owned()),
            args: Some(vec!["--serve".to_owned()]),
            env: Some(mcp_env),
            url: None,
            headers: None,
            deferred: Some(false),
            startup_timeout_ms: None,
            request_timeout_ms: None,
        },
    );

    let context = AionrsFinalInputDumpContext {
        dump_dir: PathBuf::from("/tmp/prompt-dumps"),
        provider: "openai".to_owned(),
        model: "gpt-test".to_owned(),
        base_url: Some("https://example.test/v1".to_owned()),
        system_prompt: Some("assistant rule raw".to_owned()),
        session_mode: Some("yolo".to_owned()),
        skills: vec!["aionui-config".to_owned()],
        mcp_servers,
        runtime_env: vec![("AIONUI_RAW".to_owned(), "raw-env-value".to_owned())],
    };
    let data = SendMessageData {
        content: "team wake raw content".to_owned(),
        msg_id: "msg-aionrs-final".to_owned(),
        turn_id: Some("turn-aionrs-final".to_owned()),
        files: Vec::new(),
        inject_skills: Vec::new(),
        origin: SendMessageOrigin::User,
    };

    let value = build_aionrs_final_input_dump_value("conv-aionrs", "/workspace", &context, &data);

    assert_eq!(value["kind"], "aionrs-final-input");
    assert_eq!(value["backend"], "aionrs");
    assert_eq!(value["conversation_id"], "conv-aionrs");
    assert_eq!(value["msg_id"], "msg-aionrs-final");
    assert_eq!(value["turn_id"], "turn-aionrs-final");
    assert_eq!(value["input"]["system_prompt"], "assistant rule raw");
    assert_eq!(value["input"]["user_content"], "team wake raw content");
    assert_eq!(value["resolved_context"]["provider"], "openai");
    assert_eq!(value["resolved_context"]["model"], "gpt-test");
    assert_eq!(value["resolved_context"]["workspace"]["path"], "/workspace");
    assert_eq!(value["resolved_context"]["skills"][0], "aionui-config");
    assert_eq!(
        value["resolved_context"]["mcp_servers"]["raw-mcp"]["env"]["TOKEN"],
        "raw-token-value"
    );
    assert_eq!(value["resolved_context"]["runtime_env"][0][1], "raw-env-value");
}

#[tokio::test]
async fn aionrs_agent_returns_correct_type() {
    let agent = AionrsAgentManager::new("conv-1".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    assert_eq!(agent.agent_type(), AgentType::Aionrs);
    assert_eq!(agent.workspace(), "/project");
    assert_eq!(agent.conversation_id(), "conv-1");
}

#[tokio::test]
async fn aionrs_agent_initial_status_is_pending() {
    let agent = AionrsAgentManager::new("conv-1".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    assert_eq!(agent.status(), Some(ConversationStatus::Pending));
}

#[tokio::test]
async fn aionrs_agent_subscribe_returns_receiver() {
    let agent = AionrsAgentManager::new("conv-1".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let _rx = agent.subscribe();
}

#[tokio::test]
async fn aionrs_agent_kill_succeeds() {
    let agent = AionrsAgentManager::new("conv-1".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    assert!(agent.kill(None).is_ok());
    // Idle kill only clears transient state; task-manager removal owns lifecycle cleanup.
    assert_eq!(agent.status(), Some(ConversationStatus::Pending));
}

#[tokio::test]
async fn aionrs_agent_kill_with_reason_succeeds() {
    let agent = AionrsAgentManager::new("conv-1".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    assert!(agent.kill(Some(AgentKillReason::IdleTimeout)).is_ok());
}

#[tokio::test]
async fn aionrs_agent_kill_running_turn_sends_stop_signal() {
    let agent = AionrsAgentManager::new("conv-1".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    agent.runtime.reset_for_new_turn(ConversationStatus::Running);

    let notified = agent.cancel_notify.notified();
    tokio::pin!(notified);
    assert!(timeout(Duration::from_millis(20), &mut notified).await.is_err());

    agent
        .kill(Some(AgentKillReason::ConversationDeleted))
        .expect("kill should request stop");

    timeout(Duration::from_millis(50), &mut notified)
        .await
        .expect("running kill should wake in-flight turn");
}

#[tokio::test]
async fn aionrs_agent_kill_and_wait_waits_for_running_turn_terminal() {
    let agent = AionrsAgentManager::new("conv-1".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    agent.runtime.reset_for_new_turn(ConversationStatus::Running);

    let wait = agent.kill_and_wait(Some(AgentKillReason::ConversationDeleted));
    tokio::pin!(wait);
    assert!(
        timeout(Duration::from_millis(20), &mut wait).await.is_err(),
        "kill_and_wait must not return before a running turn reaches a terminal event"
    );

    agent.runtime.emit_finish(None);
    agent.turn_finished_notify.notify_waiters();

    timeout(Duration::from_millis(50), &mut wait)
        .await
        .expect("kill_and_wait should return after terminal notification");
}

#[tokio::test]
async fn aionrs_agent_kill_idle_turn_does_not_leave_stale_stop_signal() {
    let agent = AionrsAgentManager::new("conv-1".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();

    agent
        .kill(Some(AgentKillReason::ConversationDeleted))
        .expect("idle kill should be harmless");

    assert_no_stop_signal(&agent).await;
}

#[tokio::test]
async fn aionrs_agent_confirmations_initially_empty() {
    let agent = AionrsAgentManager::new("conv-1".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    assert!(agent.get_confirmations().is_empty());
}

#[tokio::test]
async fn aionrs_agent_get_slash_commands_does_not_wait_for_engine_lock() {
    let agent = AionrsAgentManager::new("conv-1".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();

    let _engine_guard = agent.engine.lock().await;
    let commands = timeout(Duration::from_millis(50), agent.get_slash_commands())
        .await
        .expect("slash command metadata should not wait for an active engine run")
        .unwrap();

    assert!(!commands.is_empty());
}

#[tokio::test]
async fn aionrs_agent_check_approval_returns_false_by_default() {
    let agent = AionrsAgentManager::new("conv-1".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    assert!(!agent.check_approval("any_action", None));
}

#[tokio::test]
async fn stop_only_signals_in_flight_run() {
    let agent = AionrsAgentManager::new("conv-stop".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let mut rx = agent.subscribe();

    agent.cancel().await.unwrap();

    assert_eq!(agent.status(), Some(ConversationStatus::Pending));
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
    assert_no_stop_signal(&agent).await;
}

#[tokio::test]
async fn runtime_can_emit_error_and_finish() {
    let agent = AionrsAgentManager::new("conv-err".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let mut rx = agent.subscribe();

    agent.runtime.emit_error("test error");
    // emit_error sets status to Finished, so emit_finish is a no-op here.
    // We emit directly for the Finish broadcast path test:
    agent
        .runtime
        .emit(AgentStreamEvent::Finish(FinishEventData { session_id: None }));

    match rx.try_recv().unwrap() {
        AgentStreamEvent::Error(data) => assert_eq!(data.message, "test error"),
        other => panic!("Expected Error, got {:?}", other),
    }
    match rx.try_recv().unwrap() {
        AgentStreamEvent::Finish(_) => {}
        other => panic!("Expected Finish, got {:?}", other),
    }
}

/// BUG-052 / BUG-037: an Aionrs turn must report the engine's *current context
/// occupancy* (`engine.context_status()`) as `AcpContextUsage` BEFORE the
/// terminal `Finish`, and it must still emit that frame when the provider
/// reported zero tokens (the `/compact` command turn reports zero usage).
fn compact_turn_data(conversation: &str) -> SendMessageData {
    SendMessageData {
        content: "/compact".into(),
        msg_id: format!("msg-{conversation}"),
        turn_id: Some(format!("turn-{conversation}")),
        files: Vec::new(),
        inject_skills: Vec::new(),
        origin: SendMessageOrigin::User,
    }
}

fn drain_events(rx: &mut tokio::sync::broadcast::Receiver<AgentStreamEvent>) -> Vec<AgentStreamEvent> {
    let mut events = Vec::new();
    while let Ok(event) = rx.try_recv() {
        events.push(event);
    }
    events
}

fn assert_usage_before_finish(events: &[AgentStreamEvent]) -> serde_json::Value {
    let usage_pos = events
        .iter()
        .position(|e| matches!(e, AgentStreamEvent::AcpContextUsage(_)))
        .unwrap_or_else(|| panic!("turn must emit AcpContextUsage, got {events:?}"));
    let finish_pos = events
        .iter()
        .position(|e| matches!(e, AgentStreamEvent::Finish(_)))
        .unwrap_or_else(|| panic!("turn must emit Finish, got {events:?}"));
    assert!(
        usage_pos < finish_pos,
        "AcpContextUsage must precede Finish (usage at {usage_pos}, finish at {finish_pos}): {events:?}"
    );
    let AgentStreamEvent::AcpContextUsage(frame) = &events[usage_pos] else {
        unreachable!("position() matched AcpContextUsage")
    };
    frame.clone()
}

#[tokio::test]
async fn compact_turn_emits_context_status_usage_frame_before_finish() {
    let tmp = tempfile::tempdir().unwrap();
    let mut config = make_test_config();
    config.session_directory = tmp.path().to_path_buf();
    let agent = AionrsAgentManager::new(
        "conv-compact-usage".into(),
        tmp.path().to_string_lossy().into_owned(),
        config,
        None,
    )
    .await
    .unwrap();
    let mut rx = agent.subscribe();

    let status = {
        let engine = agent.engine.lock().await;
        engine.context_status()
    };
    assert!(
        status.context_usage > 0,
        "a fresh engine must have a local occupancy estimate, got {status:?}"
    );
    assert!(
        status.context_usage < status.context_window,
        "local estimate {} must sit below the window {}",
        status.context_usage,
        status.context_window
    );

    agent
        .send_message(compact_turn_data("conv-compact-usage"))
        .await
        .expect("the /compact command turn must complete");
    let expected_percent = crate::compact_policy::usage_percent(status.context_usage, status.context_window);
    assert_eq!(
        agent.usage_latch.last_usage_percent(),
        expected_percent,
        "terminal context_status must feed the manager's usage latch"
    );
    let events = drain_events(&mut rx);
    let frame = assert_usage_before_finish(&events);

    assert_eq!(
        frame["used"],
        serde_json::json!(status.context_usage),
        "used must be the engine's context occupancy, not cumulative tokens: {frame}"
    );
    assert_eq!(
        frame["size"],
        serde_json::json!(status.context_window),
        "size must be the engine's context window: {frame}"
    );
    // The /compact command result carries zero provider tokens; the frame must
    // still be emitted from the occupancy estimate (not suppressed by the old
    // zero-usage gate) and must not fabricate a cache breakdown.
    assert_eq!(frame["input_tokens"], serde_json::json!(0), "{frame}");
    assert_eq!(frame["output_tokens"], serde_json::json!(0), "{frame}");
    assert!(
        frame.get("_meta").is_none(),
        "zero provider token counts must not attach a cache _meta block: {frame}"
    );
}

#[tokio::test]
async fn compact_turn_reports_provider_context_limit_as_usage_window() {
    let tmp = tempfile::tempdir().unwrap();
    let mut config = make_test_config();
    config.context_limit = Some(64_000);
    config.session_directory = tmp.path().to_path_buf();
    let agent = AionrsAgentManager::new(
        "conv-compact-window".into(),
        tmp.path().to_string_lossy().into_owned(),
        config,
        None,
    )
    .await
    .unwrap();
    let mut rx = agent.subscribe();

    let status = {
        let engine = agent.engine.lock().await;
        engine.context_status()
    };
    assert_eq!(
        status.context_window, 64_000,
        "the provider's context_limit must size the engine's reported window"
    );
    assert!(status.context_usage > 0 && status.context_usage < 64_000, "{status:?}");

    agent
        .send_message(compact_turn_data("conv-compact-window"))
        .await
        .expect("the /compact command turn must complete");
    let events = drain_events(&mut rx);
    let frame = assert_usage_before_finish(&events);
    assert_eq!(frame["used"], serde_json::json!(status.context_usage), "{frame}");
    assert_eq!(
        frame["size"],
        serde_json::json!(64_000),
        "the frame must carry the provider-sized window: {frame}"
    );
}

// -- BUG-037 Phase 1: terminal context usage feed ---------------------------

fn capture_logs(max_level: tracing::Level, f: impl FnOnce()) -> String {
    use std::io::Write;
    use std::sync::{Arc, Mutex};
    use tracing_subscriber::fmt;

    #[derive(Clone)]
    struct SharedBuf(Arc<Mutex<Vec<u8>>>);

    impl Write for SharedBuf {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let buffer = Arc::new(Mutex::new(Vec::<u8>::new()));
    let make_writer = {
        let buffer = Arc::clone(&buffer);
        move || SharedBuf(Arc::clone(&buffer))
    };

    // Keep a second thread-local dispatch registered for the duration of the
    // capture: with only one registered dispatcher, tracing-core takes a fast
    // path that assumes it is the global default, so a concurrent
    // subscriber-less thread registering a callsite can cache
    // `Interest::never` globally and drop our event.
    let _second_dispatch = tracing::Dispatch::new(
        fmt::Subscriber::builder()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(std::io::sink)
            .with_ansi(false)
            .finish(),
    );
    let subscriber = fmt::Subscriber::builder()
        .with_max_level(max_level)
        .with_writer(make_writer)
        .with_ansi(false)
        .finish();

    tracing::subscriber::with_default(subscriber, || {
        tracing::callsite::rebuild_interest_cache();
        f()
    });

    String::from_utf8(buffer.lock().unwrap().clone()).unwrap()
}

#[test]
fn terminal_context_usage_feeds_latch_and_logs_fields() {
    let latch = UsageLatch::new();
    let captured = capture_logs(tracing::Level::INFO, || {
        latch_terminal_context_usage(&latch, "conv-usage", 64_000, 100_000, ContextUsageSource::ProviderExact);
    });

    assert_eq!(latch.last_usage_percent(), Some(64));
    assert_eq!(latch.last_usage(), Some((64_000, 100_000)));
    assert!(captured.contains("Aionrs context usage latched"), "{captured}");
    assert!(captured.contains("conversation_id=conv-usage"), "{captured}");
    assert!(captured.contains("percent=Some(64)"), "{captured}");
    assert!(captured.contains("source=provider_exact"), "{captured}");
    assert!(captured.contains("context_usage=64000"), "{captured}");
    assert!(captured.contains("context_window=100000"), "{captured}");
    assert!(captured.contains("recorded=true"), "{captured}");
}

#[test]
fn terminal_context_usage_ignores_zero_window_without_panic() {
    let latch = UsageLatch::new();
    latch.record_usage(50_000, 100_000);
    let captured = capture_logs(tracing::Level::INFO, || {
        latch_terminal_context_usage(&latch, "conv-zero", 9_000, 0, ContextUsageSource::LocalProjected);
    });

    assert_eq!(
        latch.last_usage_percent(),
        Some(50),
        "a zero window must not overwrite the previous reading"
    );
    assert_eq!(latch.last_usage(), Some((50_000, 100_000)));
    assert!(captured.contains("Aionrs context usage latched"), "{captured}");
    assert!(captured.contains("recorded=false"), "{captured}");
    assert!(captured.contains("source=local_projected"), "{captured}");
    assert!(captured.contains("context_window=0"), "{captured}");
}

#[tokio::test]
async fn aionrs_manager_starts_with_empty_usage_latch() {
    let agent = AionrsAgentManager::new("conv-latch-empty".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    assert_eq!(agent.usage_latch.last_usage_percent(), None);
    assert_eq!(agent.usage_latch.last_usage(), None);
}

#[tokio::test]
async fn aionrs_manager_excludes_native_skill_tool() {
    let agent = AionrsAgentManager::new("conv-skill-deny".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let engine = agent.engine.lock().await;
    let names = engine.tool_names();
    assert!(
        !names.iter().any(|name| name == "Skill"),
        "native Skill tool must not be registered: {names:?}"
    );
    assert!(
        names.iter().any(|name| name == "Read"),
        "built-in tools must stay registered: {names:?}"
    );
}

#[tokio::test]
async fn aionrs_manager_tracks_live_background_tasks_and_cancel_settles_them() {
    let agent = AionrsAgentManager::new("conv-bg-tasks".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let mut rx = agent.subscribe();
    agent.background_tasks.on_tool_call(
        "tu_bg",
        "ExecCommand",
        &serde_json::json!({"cmd": "sleep 60", "run_in_background": true}),
    );
    let outcome = agent.background_tasks.on_tool_result(
        "tu_bg",
        "ExecCommand",
        false,
        "Command running in background with ID: b0000001\nStatus: running\nOutput file: /tmp/b0000001.log",
        aionui_common::now_ms(),
    );
    assert_eq!(outcome.frames.len(), 1);
    assert_eq!(IAgentTask::live_background_tasks(&agent), 1);

    agent.cancel().await.unwrap();
    let mut events = Vec::new();
    while let Ok(event) = rx.try_recv() {
        events.push(event);
    }
    let saw_canceled_settle = events.iter().any(|event| {
        matches!(
            event,
            AgentStreamEvent::WorkflowProgress(data)
                if data.card.call_id == "tu_bg"
                    && data.card.status == crate::protocol::events::ToolCallStatus::Canceled
        )
    });
    assert!(
        saw_canceled_settle,
        "cancel must emit a Canceled settle frame; events={events:?}"
    );
    assert_eq!(IAgentTask::live_background_tasks(&agent), 0);
}

// ── REQ-045 / REQ-046 phase B tests ────────────────────────────────────────

use aion_protocol::AskOutcome;
use aionui_api_types::AskQuestionAnswer;

fn ask_confirmation(call_id: &str) -> aionui_common::Confirmation {
    aionui_common::Confirmation {
        id: call_id.to_owned(),
        call_id: call_id.to_owned(),
        title: Some("AskUserQuestion".to_owned()),
        action: Some("AskUserQuestion".to_owned()),
        description: "Which database?".to_owned(),
        questions: Some(serde_json::json!([{ "question": "Which database?", "multiSelect": false }])),
        plan: None,
        command_type: Some("info".to_owned()),
        options: Vec::new(),
        elicitation: None,
    }
}

#[tokio::test]
async fn aionrs_manager_registers_ask_user_question_for_aionui_sessions() {
    let agent = AionrsAgentManager::new("conv-ask".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    assert!(
        agent.ask_tool_enabled(),
        "aionui sessions keep AskUserQuestion in the tool policy"
    );
    let engine = agent.engine.lock().await;
    let names = engine.tool_names();
    assert!(
        names.iter().any(|name| name == "AskUserQuestion"),
        "AskUserQuestion must be registered when a ask_manager is injected: {names:?}"
    );
    assert!(
        names.iter().any(|name| name == "Memory"),
        "Memory tool stays registered: {names:?}"
    );
}

#[tokio::test]
async fn aionrs_manager_denies_ask_user_question_for_channel_sources() {
    for source in ["lark", "weixin", "telegram", "dingtalk"] {
        let mut config = make_test_config();
        config.conversation_source = Some(source.to_owned());
        let agent = AionrsAgentManager::new(format!("conv-{source}"), "/project".into(), config, None)
            .await
            .unwrap();
        assert!(
            !agent.ask_tool_enabled(),
            "channel source {source} must apply a ToolPolicy that denies AskUserQuestion"
        );
        let engine = agent.engine.lock().await;
        let names = engine.tool_names();
        assert!(names.iter().any(|name| name == "Read"), "other tools stay: {names:?}");
    }
}

#[tokio::test]
async fn aionrs_manager_denies_ask_user_question_for_source_aionui_chat_bound_channels() {
    // REQ-045 channel deny boundary: Slack/Discord channel rows persist
    // source = "aionui" with a channel_chat_id; the manager must still apply
    // the channel tool policy.
    for chat_id in ["chat:1", "channel:42", "  user:123  "] {
        let mut config = make_test_config();
        config.conversation_source = Some("aionui".to_owned());
        config.channel_chat_id = Some(chat_id.to_owned());
        let agent = AionrsAgentManager::new(format!("conv-slack-{chat_id}"), "/project".into(), config, None)
            .await
            .unwrap();
        assert!(
            !agent.ask_tool_enabled(),
            "source=aionui with channel_chat_id={chat_id:?} must deny AskUserQuestion"
        );
        let engine = agent.engine.lock().await;
        let names = engine.tool_names();
        assert!(names.iter().any(|name| name == "Read"), "other tools stay: {names:?}");
    }

    // A desktop conversation (source=aionui, no chat binding) keeps the tool.
    let mut desktop = make_test_config();
    desktop.conversation_source = Some("aionui".to_owned());
    desktop.channel_chat_id = None;
    let agent = AionrsAgentManager::new("conv-desktop".into(), "/project".into(), desktop, None)
        .await
        .unwrap();
    assert!(
        agent.ask_tool_enabled(),
        "desktop aionui sessions keep AskUserQuestion in the tool policy"
    );
}

#[tokio::test]
async fn aionrs_manager_answer_ask_answered_delivers_and_emits_allow() {
    let agent = AionrsAgentManager::new("conv-ask-answer".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let mut rx = agent.subscribe();
    let ask_rx = agent.ask_manager.request_answer("ask-1");
    agent.confirmations.write().unwrap().push(ask_confirmation("ask-1"));

    agent
        .answer_ask(
            "ask-1",
            Some(vec![AskQuestionAnswer {
                question: "Which database?".into(),
                labels: vec!["PostgreSQL".into()],
            }]),
        )
        .expect("answer should be delivered");

    assert_eq!(
        ask_rx.await.unwrap(),
        AskOutcome::Answered(vec![QuestionAnswer {
            question: "Which database?".into(),
            labels: vec!["PostgreSQL".into()],
        }])
    );
    assert!(agent.get_confirmations().is_empty(), "ask confirmation must be removed");
    let resolved = rx.try_recv().expect("AskResolved event");
    match resolved {
        AgentStreamEvent::AskResolved(data) => {
            assert_eq!(data.request_id, "ask-1");
            assert_eq!(data.decision, aionui_session::ResolutionDecision::Allow);
        }
        other => panic!("expected AskResolved, got {other:?}"),
    }
}

#[tokio::test]
async fn aionrs_manager_answer_ask_decline_emits_deny() {
    let agent = AionrsAgentManager::new("conv-ask-decline".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let mut rx = agent.subscribe();
    let ask_rx = agent.ask_manager.request_answer("ask-decline");
    agent
        .confirmations
        .write()
        .unwrap()
        .push(ask_confirmation("ask-decline"));

    agent
        .answer_ask("ask-decline", None)
        .expect("decline should be delivered");

    assert_eq!(ask_rx.await.unwrap(), AskOutcome::Declined);
    assert!(agent.get_confirmations().is_empty());
    match rx.try_recv().expect("AskResolved event") {
        AgentStreamEvent::AskResolved(data) => {
            assert_eq!(data.request_id, "ask-decline");
            assert_eq!(data.decision, aionui_session::ResolutionDecision::Deny);
        }
        other => panic!("expected AskResolved, got {other:?}"),
    }
}

#[tokio::test]
async fn aionrs_manager_answer_ask_unknown_request_id_is_bad_request() {
    let agent = AionrsAgentManager::new("conv-ask-unknown".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let mut rx = agent.subscribe();
    let err = agent.answer_ask("missing-ask", None).unwrap_err();
    assert!(err.to_string().contains("no pending ask"), "{err}");
    assert!(rx.try_recv().is_err(), "failed answer must not emit AskResolved");
}

#[tokio::test]
async fn aionrs_manager_stop_cancels_pending_ask_and_resolves_unknown() {
    let agent = AionrsAgentManager::new("conv-ask-stop".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let mut rx = agent.subscribe();
    let ask_rx = agent.ask_manager.request_answer("ask-stop");
    agent.confirmations.write().unwrap().push(ask_confirmation("ask-stop"));
    agent.runtime.reset_for_new_turn(ConversationStatus::Running);

    agent.cancel().await.unwrap();

    assert_eq!(ask_rx.await.unwrap(), AskOutcome::Cancelled);
    assert!(agent.get_confirmations().is_empty());
    let mut resolved_unknown = false;
    while let Ok(event) = rx.try_recv() {
        if let AgentStreamEvent::AskResolved(data) = event {
            assert_eq!(data.request_id, "ask-stop");
            assert_eq!(data.decision, aionui_session::ResolutionDecision::Unknown);
            resolved_unknown = true;
        }
    }
    assert!(resolved_unknown, "stop must emit AskResolved(Unknown) for pending ask");
    assert!(!agent.ask_manager.has_pending("ask-stop"));
}

#[tokio::test]
async fn aionrs_manager_stop_emits_confirmation_removed_for_pending_permission() {
    let agent = AionrsAgentManager::new("conv-perm-stop".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let mut rx = agent.subscribe();
    agent.confirmations.write().unwrap().push(aionui_common::Confirmation {
        id: "c1".into(),
        call_id: "call-1".into(),
        title: Some("edit wants to use: Edit".into()),
        action: Some("Edit".into()),
        description: "[subagent worker] Edit file".into(),
        command_type: Some("edit".into()),
        options: Vec::new(),
        questions: None,
        plan: None,
        elicitation: None,
    });
    agent.runtime.reset_for_new_turn(ConversationStatus::Running);

    agent.cancel().await.unwrap();

    assert!(agent.get_confirmations().is_empty());
    let mut removed = None;
    let mut resolved = Vec::new();
    while let Ok(event) = rx.try_recv() {
        match event {
            AgentStreamEvent::ConfirmationRemoved(data) => removed = Some(data),
            AgentStreamEvent::PermissionResolved(data) => resolved.push((data.request_id, data.decision)),
            _ => {}
        }
    }
    let data = removed.expect("stop must emit ConfirmationRemoved for a pending permission");
    assert_eq!(data.id, "c1");
    assert_eq!(data.call_id, "call-1");
    assert_eq!(
        resolved,
        vec![("call-1".to_owned(), aionui_session::ResolutionDecision::Unknown)],
        "stop must resolve the removed plain permission as Unknown"
    );
}

#[tokio::test]
async fn aionrs_manager_stop_resolves_each_removed_permission_once() {
    let agent = AionrsAgentManager::new(
        "conv-perm-resolve-each".into(),
        "/project".into(),
        make_test_config(),
        None,
    )
    .await
    .unwrap();
    let mut rx = agent.subscribe();
    {
        let mut confs = agent.confirmations.write().unwrap();
        confs.push(plain_permission_confirmation("c1", "call-1"));
        confs.push(plain_permission_confirmation("c2", "call-2"));
        confs.push(ask_confirmation("ask-stop"));
        confs.push(plan_confirmation("plan-stop"));
        confs.push(elicitation_confirmation("elicit-stop"));
    }
    agent.runtime.reset_for_new_turn(ConversationStatus::Running);

    agent.request_stop(None, "test");

    assert!(agent.get_confirmations().is_empty());
    let (removed, resolved) = drain_removal_events(&mut rx);
    let mut removed_calls: Vec<&str> = removed.iter().map(|data| data.call_id.as_str()).collect();
    removed_calls.sort_unstable();
    assert_eq!(removed_calls, vec!["call-1", "call-2"]);
    let mut resolved_ids: Vec<&str> = resolved.iter().map(|(id, _)| id.as_str()).collect();
    resolved_ids.sort_unstable();
    assert_eq!(resolved_ids, vec!["call-1", "call-2"]);
    assert!(
        resolved
            .iter()
            .all(|(_, decision)| *decision == aionui_session::ResolutionDecision::Unknown),
        "removed plain permissions must resolve as Unknown: {resolved:?}"
    );
}

#[tokio::test]
async fn aionrs_manager_stop_does_not_double_remove_ask_plan_elicitation() {
    let agent = AionrsAgentManager::new("conv-special-stop".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let mut rx = agent.subscribe();
    {
        let mut confs = agent.confirmations.write().unwrap();
        confs.push(ask_confirmation("ask-stop"));
        confs.push(plan_confirmation("plan-stop"));
        confs.push(elicitation_confirmation("elicit-stop"));
    }
    agent.runtime.reset_for_new_turn(ConversationStatus::Running);

    agent.cancel().await.unwrap();

    assert!(agent.get_confirmations().is_empty());
    let mut ask_resolved = false;
    let mut plan_resolved = false;
    let mut elicitation_resolved = false;
    while let Ok(event) = rx.try_recv() {
        match event {
            AgentStreamEvent::AskResolved(data) if data.request_id == "ask-stop" => ask_resolved = true,
            AgentStreamEvent::PlanApprovalResolved(data) if data.request_id == "plan-stop" => plan_resolved = true,
            AgentStreamEvent::ElicitationResolved(data) if data.request_id == "elicit-stop" => {
                elicitation_resolved = true
            }
            AgentStreamEvent::ConfirmationRemoved(data) => {
                panic!("special confirmations must not emit ConfirmationRemoved: {data:?}")
            }
            AgentStreamEvent::PermissionResolved(data) => {
                panic!("special confirmations must not emit PermissionResolved: {data:?}")
            }
            _ => {}
        }
    }
    assert!(ask_resolved && plan_resolved && elicitation_resolved);
}

fn plain_permission_confirmation(id: &str, call_id: &str) -> aionui_common::Confirmation {
    aionui_common::Confirmation {
        id: id.to_owned(),
        call_id: call_id.to_owned(),
        title: Some("edit wants to use: Edit".to_owned()),
        action: Some("Edit".to_owned()),
        description: "Edit file".to_owned(),
        command_type: Some("edit".to_owned()),
        options: Vec::new(),
        questions: None,
        plan: None,
        elicitation: None,
    }
}

fn drain_confirmation_removed(
    rx: &mut tokio::sync::broadcast::Receiver<AgentStreamEvent>,
) -> Vec<ConfirmationRemovedData> {
    let mut removed = Vec::new();
    loop {
        match rx.try_recv() {
            Ok(AgentStreamEvent::ConfirmationRemoved(data)) => removed.push(data),
            Ok(_) => {}
            Err(TryRecvError::Empty | TryRecvError::Closed) => break,
            Err(TryRecvError::Lagged(_)) => continue,
        }
    }
    removed
}

fn drain_removal_events(
    rx: &mut tokio::sync::broadcast::Receiver<AgentStreamEvent>,
) -> (
    Vec<ConfirmationRemovedData>,
    Vec<(String, aionui_session::ResolutionDecision)>,
) {
    let mut removed = Vec::new();
    let mut resolved = Vec::new();
    loop {
        match rx.try_recv() {
            Ok(AgentStreamEvent::ConfirmationRemoved(data)) => removed.push(data),
            Ok(AgentStreamEvent::PermissionResolved(data)) => resolved.push((data.request_id, data.decision)),
            Ok(_) => {}
            Err(TryRecvError::Empty | TryRecvError::Closed) => break,
            Err(TryRecvError::Lagged(_)) => continue,
        }
    }
    (removed, resolved)
}

fn spin_gate(arrived: &std::sync::atomic::AtomicUsize, go: &std::sync::atomic::AtomicBool) {
    use std::sync::atomic::Ordering;

    if arrived.fetch_add(1, Ordering::AcqRel) == 1 {
        go.store(true, Ordering::Release);
    } else {
        while !go.load(Ordering::Acquire) {
            std::hint::spin_loop();
        }
    }
}

#[tokio::test]
async fn aionrs_manager_stop_does_not_re_remove_confirmation_already_removed_by_sink() {
    use aion_protocol::events::ProtocolEvent;
    use aion_protocol::writer::ProtocolEmitter;

    let agent = AionrsAgentManager::new(
        "conv-perm-sink-removed".into(),
        "/project".into(),
        make_test_config(),
        None,
    )
    .await
    .unwrap();
    let mut rx = agent.subscribe();
    agent
        .confirmations
        .write()
        .unwrap()
        .push(plain_permission_confirmation("c1", "call-1"));
    agent.runtime.reset_for_new_turn(ConversationStatus::Running);

    let sink = BackendProtocolSink::new(
        agent.runtime.event_sender(),
        Arc::clone(&agent.confirmations),
        "conv-perm-sink-removed",
    );
    sink.emit(&ProtocolEvent::ToolCancelled {
        msg_id: "m1".into(),
        call_id: "call-1".into(),
        reason: "User denied".into(),
    })
    .unwrap();

    let (sink_removed, sink_resolved) = drain_removal_events(&mut rx);
    assert_eq!(sink_removed.len(), 1);
    assert_eq!(sink_removed[0].id, "c1");
    assert_eq!(sink_removed[0].call_id, "call-1");
    assert_eq!(
        sink_resolved,
        vec![("call-1".to_owned(), aionui_session::ResolutionDecision::Unknown)]
    );

    agent.request_stop(None, "test");

    assert!(agent.get_confirmations().is_empty());
    let (stop_removed, stop_resolved) = drain_removal_events(&mut rx);
    assert!(
        stop_removed.is_empty(),
        "stop must not re-emit a confirmation already removed by the sink: {stop_removed:?}"
    );
    assert!(
        stop_resolved.is_empty(),
        "stop must not re-emit PermissionResolved for a confirmation already removed by the sink: {stop_resolved:?}"
    );
}

#[tokio::test]
async fn aionrs_manager_stop_does_not_re_remove_confirmation_already_confirmed() {
    let agent = AionrsAgentManager::new(
        "conv-perm-confirmed".into(),
        "/project".into(),
        make_test_config(),
        None,
    )
    .await
    .unwrap();
    let mut rx = agent.subscribe();
    agent
        .confirmations
        .write()
        .unwrap()
        .push(plain_permission_confirmation("c1", "call-1"));
    agent.runtime.reset_for_new_turn(ConversationStatus::Running);

    agent
        .confirm("m1", "call-1", serde_json::json!({ "value": "allow" }), false)
        .unwrap();
    assert!(agent.get_confirmations().is_empty());
    let (_, confirm_resolved) = drain_removal_events(&mut rx);
    assert_eq!(
        confirm_resolved,
        vec![("call-1".to_owned(), aionui_session::ResolutionDecision::Allow)]
    );

    agent.request_stop(None, "test");

    let (removed, resolved) = drain_removal_events(&mut rx);
    assert!(
        removed.is_empty(),
        "stop must not emit ConfirmationRemoved for a confirmation the user already confirmed: {removed:?}"
    );
    assert!(
        resolved.is_empty(),
        "stop must not emit PermissionResolved for a confirmation the user already confirmed: {resolved:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aionrs_manager_stop_and_tool_cancelled_race_removes_each_confirmation_once() {
    use aion_protocol::events::ProtocolEvent;
    use aion_protocol::writer::ProtocolEmitter;

    let agent = AionrsAgentManager::new("conv-perm-race".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let mut rx = agent.subscribe();
    let sink = Arc::new(BackendProtocolSink::new(
        agent.runtime.event_sender(),
        Arc::clone(&agent.confirmations),
        "conv-perm-race",
    ));
    let agent = Arc::new(agent);

    for i in 0..64 {
        let id = format!("c-race-{i}");
        let call_id = format!("call-race-{i}");
        agent
            .confirmations
            .write()
            .unwrap()
            .push(plain_permission_confirmation(&id, &call_id));

        // Spin barrier keeps both threads hot on separate cores so the two
        // paths truly overlap instead of one finishing before the other wakes.
        let arrived = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let go = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_agent = Arc::clone(&agent);
        let stop_arrived = Arc::clone(&arrived);
        let stop_go = Arc::clone(&go);
        let stop_task = tokio::task::spawn_blocking(move || {
            spin_gate(&stop_arrived, &stop_go);
            stop_agent.request_stop(None, "test");
        });
        let sink_task = {
            let sink = Arc::clone(&sink);
            let cancel = ProtocolEvent::ToolCancelled {
                msg_id: "m1".into(),
                call_id: call_id.clone(),
                reason: "User denied".into(),
            };
            tokio::task::spawn_blocking(move || {
                spin_gate(&arrived, &go);
                sink.emit(&cancel).unwrap();
            })
        };
        stop_task.await.unwrap();
        sink_task.await.unwrap();

        let removed = drain_confirmation_removed(&mut rx);
        assert_eq!(
            removed.len(),
            1,
            "iteration {i} must emit exactly one ConfirmationRemoved, got {removed:?}"
        );
        assert_eq!(removed[0].id, id);
        assert_eq!(removed[0].call_id, call_id);
        assert!(agent.get_confirmations().is_empty());
    }
}

#[tokio::test]
async fn aionrs_confirm_returns_removed_confirmation_once() {
    let agent = AionrsAgentManager::new("conv-confirm-once".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let mut rx = agent.subscribe();
    agent
        .confirmations
        .write()
        .unwrap()
        .push(plain_permission_confirmation("c1", "call-1"));
    agent.runtime.reset_for_new_turn(ConversationStatus::Running);

    let first = agent
        .confirm("m1", "call-1", serde_json::json!({ "value": "allow" }), false)
        .unwrap()
        .expect("first confirm must return the removed confirmation");
    assert_eq!(first.id, "c1");
    assert_eq!(first.call_id, "call-1");
    assert!(agent.get_confirmations().is_empty());

    let second = agent
        .confirm("m1", "call-1", serde_json::json!({ "value": "allow" }), false)
        .unwrap();
    assert!(second.is_none(), "second confirm must not remove anything");

    let mut allow_decisions = 0;
    while let Ok(event) = rx.try_recv() {
        if let AgentStreamEvent::PermissionResolved(data) = event {
            assert_eq!(data.request_id, "call-1");
            assert_eq!(data.decision, aionui_session::ResolutionDecision::Allow);
            allow_decisions += 1;
        }
    }
    assert_eq!(allow_decisions, 2, "both confirm calls still emit PermissionResolved");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aionrs_confirm_and_stop_race_removes_confirmation_once() {
    let agent = Arc::new(
        AionrsAgentManager::new(
            "conv-confirm-stop-race".into(),
            "/project".into(),
            make_test_config(),
            None,
        )
        .await
        .unwrap(),
    );
    let mut rx = agent.subscribe();

    for i in 0..64 {
        let id = format!("c-confirm-race-{i}");
        let call_id = format!("call-confirm-race-{i}");
        agent
            .confirmations
            .write()
            .unwrap()
            .push(plain_permission_confirmation(&id, &call_id));

        let arrived = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let go = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let stop_agent = Arc::clone(&agent);
        let stop_arrived = Arc::clone(&arrived);
        let stop_go = Arc::clone(&go);
        let stop_task = tokio::task::spawn_blocking(move || {
            spin_gate(&stop_arrived, &stop_go);
            stop_agent.request_stop(None, "test");
        });

        let confirm_agent = Arc::clone(&agent);
        let confirm_arrived = Arc::clone(&arrived);
        let confirm_go = Arc::clone(&go);
        let confirm_call_id = call_id.clone();
        let confirm_task = tokio::task::spawn_blocking(move || {
            spin_gate(&confirm_arrived, &confirm_go);
            confirm_agent
                .confirm("m1", &confirm_call_id, serde_json::json!({ "value": "allow" }), false)
                .unwrap()
                .is_some()
        });

        stop_task.await.unwrap();
        let confirm_removed = confirm_task.await.unwrap();

        let removed_events = drain_confirmation_removed(&mut rx);
        let removals = usize::from(confirm_removed) + removed_events.len();
        assert_eq!(
            removals, 1,
            "iteration {i}: exactly one owner must broadcast a removal (confirm={confirm_removed}, events={removed_events:?})"
        );
        assert!(agent.get_confirmations().is_empty());
    }
}

// ── REQ-048 plan approval ──────────────────────────────────────────────────

use aion_protocol::PlanDecision;

fn plan_confirmation(call_id: &str) -> aionui_common::Confirmation {
    aionui_common::Confirmation {
        id: call_id.to_owned(),
        call_id: call_id.to_owned(),
        title: Some("ExitPlanMode".to_owned()),
        action: Some("PlanApproval".to_owned()),
        description: "# Implementation plan".to_owned(),
        questions: None,
        plan: Some(serde_json::json!({ "plan": "# Implementation plan\n- step 1" })),
        command_type: Some("info".to_owned()),
        options: Vec::new(),
        elicitation: None,
    }
}

#[tokio::test]
async fn aionrs_manager_plan_approval_manager_is_injected_on_bootstrap() {
    let agent = AionrsAgentManager::new("conv-plan-inject".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let engine = agent.engine.lock().await;
    let names = engine.tool_names();
    assert!(
        names.iter().any(|name| name == "ExitPlanMode"),
        "ExitPlanMode must stay registered for plan approval: {names:?}"
    );
    assert!(
        names.iter().any(|name| name == "EnterPlanMode"),
        "EnterPlanMode must stay registered: {names:?}"
    );
}

#[tokio::test]
async fn aionrs_manager_answer_plan_approval_approve_delivers_and_emits_allow() {
    let agent = AionrsAgentManager::new("conv-plan-approve".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let mut rx = agent.subscribe();
    let plan_rx = agent.plan_approval_manager.request_decision("plan-1");
    agent.confirmations.write().unwrap().push(plan_confirmation("plan-1"));

    agent
        .answer_plan_approval("plan-1", true, None)
        .expect("approval should be delivered");

    assert_eq!(plan_rx.await.unwrap(), PlanDecision::Approved);
    assert!(
        agent.get_confirmations().is_empty(),
        "plan confirmation must be removed"
    );
    match rx.try_recv().expect("PlanApprovalResolved event") {
        AgentStreamEvent::PlanApprovalResolved(data) => {
            assert_eq!(data.request_id, "plan-1");
            assert_eq!(data.decision, aionui_session::ResolutionDecision::Allow);
        }
        other => panic!("expected PlanApprovalResolved, got {other:?}"),
    }
}

#[tokio::test]
async fn aionrs_manager_answer_plan_approval_reject_delivers_feedback_and_emits_deny() {
    let agent = AionrsAgentManager::new("conv-plan-reject".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let mut rx = agent.subscribe();
    let plan_rx = agent.plan_approval_manager.request_decision("plan-reject");
    agent
        .confirmations
        .write()
        .unwrap()
        .push(plan_confirmation("plan-reject"));

    agent
        .answer_plan_approval("plan-reject", false, Some("add tests".into()))
        .expect("rejection should be delivered");

    assert_eq!(
        plan_rx.await.unwrap(),
        PlanDecision::Rejected {
            feedback: Some("add tests".into())
        }
    );
    assert!(agent.get_confirmations().is_empty());
    match rx.try_recv().expect("PlanApprovalResolved event") {
        AgentStreamEvent::PlanApprovalResolved(data) => {
            assert_eq!(data.request_id, "plan-reject");
            assert_eq!(data.decision, aionui_session::ResolutionDecision::Deny);
        }
        other => panic!("expected PlanApprovalResolved, got {other:?}"),
    }
}

#[tokio::test]
async fn aionrs_manager_answer_plan_approval_unknown_request_id_is_bad_request() {
    let agent = AionrsAgentManager::new("conv-plan-unknown".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let mut rx = agent.subscribe();
    let err = agent.answer_plan_approval("missing-plan", true, None).unwrap_err();
    assert!(err.to_string().contains("no pending plan approval"), "{err}");
    assert!(
        rx.try_recv().is_err(),
        "failed plan decision must not emit PlanApprovalResolved"
    );
}

#[tokio::test]
async fn aionrs_manager_stop_cancels_pending_plan_approval_and_resolves_unknown() {
    let agent = AionrsAgentManager::new("conv-plan-stop".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let mut rx = agent.subscribe();
    let plan_rx = agent.plan_approval_manager.request_decision("plan-stop");
    agent
        .confirmations
        .write()
        .unwrap()
        .push(plan_confirmation("plan-stop"));
    agent.runtime.reset_for_new_turn(ConversationStatus::Running);

    agent.cancel().await.unwrap();

    assert_eq!(plan_rx.await.unwrap(), PlanDecision::Cancelled);
    assert!(agent.get_confirmations().is_empty());
    let mut resolved_unknown = false;
    while let Ok(event) = rx.try_recv() {
        if let AgentStreamEvent::PlanApprovalResolved(data) = event {
            assert_eq!(data.request_id, "plan-stop");
            assert_eq!(data.decision, aionui_session::ResolutionDecision::Unknown);
            resolved_unknown = true;
        }
    }
    assert!(
        resolved_unknown,
        "stop must emit PlanApprovalResolved(Unknown) for pending plan approval"
    );
    assert!(!agent.plan_approval_manager.has_pending("plan-stop"));
}

#[tokio::test]
async fn aionrs_manager_memory_dir_is_created_from_config() {
    let base = tempfile::tempdir().unwrap();
    let memory_dir = base.path().join("aionrs-memory/users/u1/projects/default/memory");
    assert!(!memory_dir.exists());
    let mut config = make_test_config();
    config.memory_dir = Some(memory_dir.clone());
    let _agent = AionrsAgentManager::new("conv-memory".into(), "/project".into(), config, None)
        .await
        .unwrap();
    assert!(
        memory_dir.is_dir(),
        "embedded aionrs bootstrap must ensure the configured memory dir"
    );
}

#[tokio::test]
async fn aionrs_manager_without_memory_dir_falls_back_and_stays_usable() {
    let agent = AionrsAgentManager::new("conv-no-memory".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let engine = agent.engine.lock().await;
    let names = engine.tool_names();
    assert!(
        names.iter().any(|name| name == "Memory"),
        "memory tool registered via fallback: {names:?}"
    );
}

// ── REQ-049 sub-agent lifecycle wiring ─────────────────────────────────────

use aion_agent::output::SubagentUpdateEvent;
use aion_protocol::events::SubagentStatus;

fn subagent_update(status: SubagentStatus) -> SubagentUpdateEvent {
    SubagentUpdateEvent {
        subagent_id: "sa_test1".to_owned(),
        name: "worker".to_owned(),
        status,
        parent_call_id: Some("call_spawn".to_owned()),
        description: Some("summarize src/a".to_owned()),
        turns: None,
        tokens_in: None,
        tokens_out: None,
        elapsed_ms: None,
        steps_total: None,
        result_excerpt: None,
        error_excerpt: None,
        agent_type: None,
    }
}

#[tokio::test]
async fn aionrs_manager_registers_subagent_lifecycle_tools() {
    let agent = AionrsAgentManager::new(
        "conv-subagent-tools".into(),
        "/project".into(),
        make_test_config(),
        None,
    )
    .await
    .unwrap();
    let engine = agent.engine.lock().await;
    let names = engine.tool_names();
    for tool in [
        "Spawn",
        "ListAgents",
        "SendMessage",
        "WaitAgent",
        "InterruptAgent",
        "ResumeAgent",
        "CloseAgent",
    ] {
        assert!(
            names.iter().any(|name| name == tool),
            "{tool} must be registered for embedded aionrs sessions: {names:?}"
        );
    }
}

#[tokio::test]
async fn aionrs_manager_live_background_tasks_counts_running_subagents() {
    let agent = AionrsAgentManager::new("conv-subagent-live".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    assert_eq!(IAgentTask::live_background_tasks(&agent), 0);
    let frames = agent
        .subagent_bridge
        .on_update(&subagent_update(SubagentStatus::Running), aionui_common::now_ms());
    assert_eq!(frames.len(), 1);
    assert_eq!(IAgentTask::live_background_tasks(&agent), 1);
}

#[tokio::test]
async fn aionrs_manager_cancel_settles_subagent_cards_and_closes_subagents() {
    let agent = AionrsAgentManager::new(
        "conv-subagent-cancel".into(),
        "/project".into(),
        make_test_config(),
        None,
    )
    .await
    .unwrap();
    let mut rx = agent.subscribe();
    agent
        .subagent_bridge
        .on_update(&subagent_update(SubagentStatus::Running), 1_000);

    agent.cancel().await.unwrap();

    let mut saw_cancelled = false;
    while let Ok(event) = rx.try_recv() {
        if let AgentStreamEvent::WorkflowProgress(data) = event
            && data.card.call_id == "sa_test1"
            && data.card.status == crate::protocol::events::ToolCallStatus::Canceled
        {
            saw_cancelled = true;
        }
    }
    assert!(saw_cancelled, "cancel must settle a running subagent card as Canceled");
    assert_eq!(IAgentTask::live_background_tasks(&agent), 0);
}

// ── REQ-044 #1/#2/#4: pushed terminal update, TTL/idle release, Drop settle ──

use aion_agent::output::BackgroundTaskUpdateEvent;
use aion_protocol::events::BackgroundTaskStatus;

#[tokio::test]
async fn aionrs_manager_background_update_event_settles_card_and_releases_idle_protection() {
    let agent = AionrsAgentManager::new("conv-bg-update".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let mut rx = agent.subscribe();
    let sink = crate::capability::backend_output_sink::BackendOutputSink::with_background_tasks(
        agent.runtime.event_sender(),
        Arc::clone(&agent.background_tasks),
    );
    sink.emit_tool_call(
        "tu_bg_update",
        "ExecCommand",
        r#"{"cmd":"sleep 60","run_in_background":true}"#,
    );
    sink.emit_tool_result(
        "tu_bg_update",
        "ExecCommand",
        false,
        "Command running in background with ID: b0000007\nStatus: running\nOutput file: /tmp/b0000007.log",
    );
    while rx.try_recv().is_ok() {}
    assert_eq!(IAgentTask::live_background_tasks(&agent), 1);

    sink.emit_background_task_update(&BackgroundTaskUpdateEvent {
        task_id: "b0000007".into(),
        status: BackgroundTaskStatus::Completed,
        exit_code: Some(0),
        output_path: "/tmp/b0000007.log".into(),
        elapsed_ms: 1_500,
    });

    let mut saw_completed = false;
    while let Ok(event) = rx.try_recv() {
        if let AgentStreamEvent::WorkflowProgress(data) = event {
            assert_eq!(data.card.call_id, "aionrs-tu_bg_update");
            assert_eq!(data.card.status, crate::protocol::events::ToolCallStatus::Completed);
            let description = data.card.description.as_deref().unwrap_or_default();
            assert!(description.ends_with("exit 0"), "{description:?}");
            saw_completed = true;
        }
    }
    assert!(
        saw_completed,
        "terminal event must emit a WorkflowProgress settle frame"
    );
    assert_eq!(
        IAgentTask::live_background_tasks(&agent),
        0,
        "settled card must release idle protection"
    );
}

#[tokio::test]
async fn aionrs_manager_drop_settles_live_background_cards_as_cancelled() {
    let agent = AionrsAgentManager::new("conv-bg-drop".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let mut rx = agent.subscribe();
    agent.background_tasks.on_tool_call(
        "aionrs-tu_drop",
        "ExecCommand",
        &serde_json::json!({"cmd":"sleep 60","run_in_background":true}),
    );
    let outcome = agent.background_tasks.on_tool_result(
        "aionrs-tu_drop",
        "ExecCommand",
        false,
        "Command running in background with ID: b0000009\nStatus: running\nOutput file: /tmp/b0000009.log",
        aionui_common::now_ms(),
    );
    assert_eq!(outcome.frames.len(), 1);
    assert_eq!(IAgentTask::live_background_tasks(&agent), 1);
    while rx.try_recv().is_ok() {}

    drop(agent);

    let mut saw_cancelled = false;
    while let Ok(event) = rx.try_recv() {
        if let AgentStreamEvent::WorkflowProgress(data) = event
            && data.card.call_id == "aionrs-tu_drop"
            && data.card.status == crate::protocol::events::ToolCallStatus::Canceled
        {
            saw_cancelled = true;
        }
    }
    assert!(
        saw_cancelled,
        "Drop must broadcast Cancelled settle frames for live background cards"
    );
}

// ── REQ-050 hooks lifecycle ────────────────────────────────────────────────

use aion_config::hooks::{HookDef, HooksConfig};
use aion_config::shell::{ShellKind, default_shell};

fn hooks_marker_hook(name: &str, command: &str) -> HookDef {
    // Match aionrs' default hook timeout (30s). `stop` is a non-blocking hook
    // event, so a timeout is silently dropped into the hook output list and
    // the marker stays empty; a loaded Windows gate box can take over 5s just
    // to start PowerShell and run Add-Content.
    HookDef {
        name: name.to_owned(),
        tool_match: Vec::new(),
        file_match: Vec::new(),
        matcher: None,
        command: command.to_owned(),
        timeout_ms: 30_000,
    }
}

fn env_append_command(path: &std::path::Path, var: &str) -> String {
    let p = path.display();
    match default_shell().kind {
        ShellKind::PowerShell => format!("Add-Content -Path '{p}' -Value $env:{var}"),
        ShellKind::Cmd => format!("echo %{var}%>>\"{p}\""),
        _ => format!("printf '%s\\n' \"${var}\" >> '{p}'"),
    }
}

fn literal_append_command(path: &std::path::Path, text: &str) -> String {
    let p = path.display();
    match default_shell().kind {
        ShellKind::PowerShell => format!("Add-Content -Path '{p}' -Value '{text}'"),
        ShellKind::Cmd => format!("echo {text}>>\"{p}\""),
        _ => format!("printf '%s\\n' '{text}' >> '{p}'"),
    }
}

fn read_lines(path: &std::path::Path) -> Vec<String> {
    fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|line| line.trim().to_owned())
        .filter(|line| !line.is_empty())
        .collect()
}

async fn wait_for_lines(path: &std::path::Path, expected: usize) -> Vec<String> {
    for _ in 0..400 {
        let lines = read_lines(path);
        if lines.len() >= expected {
            return lines;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    read_lines(path)
}

#[test]
fn resolve_aionui_config_preserves_hooks() {
    let project = tempfile::tempdir().unwrap();
    let cli_args = make_cli_args(project.path().to_path_buf(), "anthropic", "claude-sonnet-4-6");
    let mut config = Config::resolve(&cli_args).unwrap();
    config.hooks.session_start.push(hooks_marker_hook("start", "exit 0"));
    config.hooks.stop.push(hooks_marker_hook("stop", "exit 0"));
    config
        .hooks
        .user_prompt_submit
        .push(hooks_marker_hook("prompt", "exit 0"));

    apply_aionui_config_overrides(&mut config);

    assert_eq!(
        config.hooks.session_start.len(),
        1,
        "session_start hooks must survive overrides"
    );
    assert_eq!(config.hooks.stop.len(), 1, "stop hooks must survive overrides");
    assert_eq!(config.hooks.user_prompt_submit.len(), 1);
    assert_eq!(config.max_tokens, None);
}

#[tokio::test]
async fn session_start_hook_runs_once_on_first_send_message_startup() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("session-start.txt");
    let hooks = HooksConfig {
        session_start: vec![hooks_marker_hook(
            "start",
            &env_append_command(&marker, "SESSION_SOURCE"),
        )],
        ..Default::default()
    };
    let mut config = make_test_config();
    // Fast-failing local endpoint: the provider call errors, but the hook
    // must fire before the engine reaches the provider.
    config.base_url = Some("http://127.0.0.1:1".to_owned());
    let agent = AionrsAgentManager::new_with_hooks(
        "conv-hook-start".into(),
        dir.path().to_string_lossy().into_owned(),
        config,
        None,
        hooks,
    )
    .await
    .unwrap();

    assert!(
        read_lines(&marker).is_empty(),
        "bootstrap must not run session_start hooks (provider-health probe safety)"
    );

    let data = SendMessageData {
        content: "hello".into(),
        msg_id: "msg-1".into(),
        turn_id: None,
        files: Vec::new(),
        inject_skills: Vec::new(),
        origin: SendMessageOrigin::User,
    };
    let _first = agent.send_message(data.clone()).await;
    let _second = agent.send_message(data).await;

    let lines = wait_for_lines(&marker, 1).await;
    assert_eq!(lines, vec!["startup".to_owned()], "session_start must run exactly once");
}

#[tokio::test]
async fn session_start_hook_source_is_resume_on_resumed_session() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("session-resume.txt");
    let sessions_dir = dir.path().join("sessions");
    let session = aion_agent::session::SessionManager::new(sessions_dir, 5)
        .create(
            "anthropic",
            "claude-sonnet-4-20250514",
            &dir.path().to_string_lossy(),
            Some("sess-resume"),
        )
        .unwrap();
    let hooks = HooksConfig {
        session_start: vec![hooks_marker_hook(
            "start",
            &env_append_command(&marker, "SESSION_SOURCE"),
        )],
        ..Default::default()
    };
    let mut config = make_test_config();
    config.base_url = Some("http://127.0.0.1:1".to_owned());
    let agent = AionrsAgentManager::new_with_hooks(
        "conv-hook-resume".into(),
        dir.path().to_string_lossy().into_owned(),
        config,
        Some(session),
        hooks,
    )
    .await
    .unwrap();

    let data = SendMessageData {
        content: "hello again".into(),
        msg_id: "msg-2".into(),
        turn_id: None,
        files: Vec::new(),
        inject_skills: Vec::new(),
        origin: SendMessageOrigin::User,
    };
    let _result = agent.send_message(data).await;

    let lines = wait_for_lines(&marker, 1).await;
    assert_eq!(lines, vec!["resume".to_owned()]);
}

#[tokio::test]
async fn kill_and_wait_runs_stop_hooks_once() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("stop-hooks.txt");
    let hooks = HooksConfig {
        stop: vec![hooks_marker_hook("stop", &literal_append_command(&marker, "stopped"))],
        ..Default::default()
    };
    let agent = AionrsAgentManager::new_with_hooks(
        "conv-hook-stop".into(),
        dir.path().to_string_lossy().into_owned(),
        make_test_config(),
        None,
        hooks,
    )
    .await
    .unwrap();
    assert!(
        read_lines(&marker).is_empty(),
        "stop hooks must not run at construction"
    );

    agent.kill_and_wait(None).await;
    agent.kill_and_wait(None).await;

    let lines = read_lines(&marker);
    assert_eq!(lines, vec!["stopped".to_owned()], "stop hooks must run exactly once");
}

#[tokio::test]
async fn cancel_spawns_stop_hooks_best_effort() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("stop-on-cancel.txt");
    let hooks = HooksConfig {
        stop: vec![hooks_marker_hook("stop", &literal_append_command(&marker, "cancelled"))],
        ..Default::default()
    };
    let agent = AionrsAgentManager::new_with_hooks(
        "conv-hook-cancel".into(),
        dir.path().to_string_lossy().into_owned(),
        make_test_config(),
        None,
        hooks,
    )
    .await
    .unwrap();

    agent.cancel().await.unwrap();

    let lines = wait_for_lines(&marker, 1).await;
    assert_eq!(lines, vec!["cancelled".to_owned()]);
}

// ── REQ-047 phase B verification ───────────────────────────────────────────

#[tokio::test]
async fn aionrs_manager_registers_apply_patch_and_read_tools() {
    let agent = AionrsAgentManager::new("conv-req047-tools".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let engine = agent.engine.lock().await;
    let names = engine.tool_names();
    for tool in ["Read", "ApplyPatch", "Write", "Edit"] {
        assert!(
            names.iter().any(|name| name == tool),
            "{tool} must be registered in the embedded aionrs v0.2.23 bootstrap: {names:?}"
        );
    }
}

// ── REQ-052 Phase B: MCP elicitation host answers / shutdown / YOLO CUA ─────

fn elicitation_confirmation(call_id: &str) -> aionui_common::Confirmation {
    aionui_common::Confirmation {
        id: call_id.to_owned(),
        call_id: call_id.to_owned(),
        title: Some("Elicitation".to_owned()),
        action: Some("Elicitation".to_owned()),
        description: "Allow desktop control?".to_owned(),
        questions: None,
        plan: None,
        elicitation: Some(serde_json::json!({
            "server": "aionui-cua",
            "message": "Allow desktop control?",
            "requested_schema": { "type": "object", "properties": { "allow": { "type": "boolean" } } }
        })),
        command_type: Some("info".to_owned()),
        options: Vec::new(),
    }
}

#[tokio::test]
async fn aionrs_manager_answer_elicitation_accept_delivers_content_and_emits_allow() {
    let agent = AionrsAgentManager::new("conv-elicit-accept".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let mut rx = agent.subscribe();
    let (request_id, outcome_rx) = agent.elicitation_manager.request_outcome();
    agent
        .confirmations
        .write()
        .unwrap()
        .push(elicitation_confirmation(&request_id));

    agent
        .answer_elicitation(
            &request_id,
            aionui_api_types::ElicitationAction::Accept,
            Some(serde_json::json!({ "allow": true })),
        )
        .expect("accept should be delivered");

    assert_eq!(
        outcome_rx.await.unwrap(),
        ElicitationOutcome::accept(serde_json::json!({ "allow": true }))
    );
    assert!(
        agent.get_confirmations().is_empty(),
        "elicitation confirmation must be removed"
    );
    match rx.try_recv().expect("ElicitationResolved event") {
        AgentStreamEvent::ElicitationResolved(data) => {
            assert_eq!(data.request_id, request_id);
            assert_eq!(data.decision, aionui_session::ResolutionDecision::Allow);
        }
        other => panic!("expected ElicitationResolved, got {other:?}"),
    }
}

#[tokio::test]
async fn aionrs_manager_answer_elicitation_decline_ignores_content_and_emits_deny() {
    let agent = AionrsAgentManager::new(
        "conv-elicit-decline".into(),
        "/project".into(),
        make_test_config(),
        None,
    )
    .await
    .unwrap();
    let mut rx = agent.subscribe();
    let (request_id, outcome_rx) = agent.elicitation_manager.request_outcome();
    agent
        .confirmations
        .write()
        .unwrap()
        .push(elicitation_confirmation(&request_id));

    agent
        .answer_elicitation(
            &request_id,
            aionui_api_types::ElicitationAction::Decline,
            Some(serde_json::json!({ "must": "be ignored" })),
        )
        .expect("decline should be delivered");

    assert_eq!(outcome_rx.await.unwrap(), ElicitationOutcome::decline());
    assert!(agent.get_confirmations().is_empty());
    match rx.try_recv().expect("ElicitationResolved event") {
        AgentStreamEvent::ElicitationResolved(data) => {
            assert_eq!(data.request_id, request_id);
            assert_eq!(data.decision, aionui_session::ResolutionDecision::Deny);
        }
        other => panic!("expected ElicitationResolved, got {other:?}"),
    }
}

#[tokio::test]
async fn aionrs_manager_answer_elicitation_cancel_maps_deny_and_unknown_is_not_found() {
    let agent = AionrsAgentManager::new("conv-elicit-cancel".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let mut rx = agent.subscribe();
    let (request_id, outcome_rx) = agent.elicitation_manager.request_outcome();
    agent
        .answer_elicitation(&request_id, aionui_api_types::ElicitationAction::Cancel, None)
        .expect("cancel should be delivered");
    assert_eq!(outcome_rx.await.unwrap(), ElicitationOutcome::cancel());
    match rx.try_recv().expect("ElicitationResolved event") {
        AgentStreamEvent::ElicitationResolved(data) => {
            assert_eq!(data.decision, aionui_session::ResolutionDecision::Deny);
        }
        other => panic!("expected ElicitationResolved, got {other:?}"),
    }

    // Unknown or already-answered ids map to NotFound (route → 404).
    let err = agent
        .answer_elicitation(&request_id, aionui_api_types::ElicitationAction::Accept, None)
        .unwrap_err();
    assert!(
        matches!(err, AgentError::NotFound(_)),
        "unknown elicitation must be NotFound, got {err:?}"
    );
    assert!(
        rx.try_recv().is_err(),
        "failed answer must not emit ElicitationResolved"
    );
}

#[tokio::test]
async fn aionrs_manager_stop_cancels_pending_elicitation_and_resolves_unknown() {
    let agent = AionrsAgentManager::new("conv-elicit-stop".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    let mut rx = agent.subscribe();
    let (request_id, outcome_rx) = agent.elicitation_manager.request_outcome();
    agent
        .confirmations
        .write()
        .unwrap()
        .push(elicitation_confirmation(&request_id));
    agent.runtime.reset_for_new_turn(ConversationStatus::Running);

    agent.cancel().await.unwrap();

    assert_eq!(outcome_rx.await.unwrap(), ElicitationOutcome::cancel());
    assert!(agent.get_confirmations().is_empty());
    let mut resolved_unknown = false;
    while let Ok(event) = rx.try_recv() {
        if let AgentStreamEvent::ElicitationResolved(data) = event {
            assert_eq!(data.request_id, request_id);
            assert_eq!(data.decision, aionui_session::ResolutionDecision::Unknown);
            resolved_unknown = true;
        }
    }
    assert!(
        resolved_unknown,
        "stop must emit ElicitationResolved(Unknown) for pending elicitation"
    );
    assert!(!agent.elicitation_manager.has_pending(&request_id));
}

#[tokio::test]
async fn aionrs_agent_check_approval_never_auto_approves_cua_under_yolo() {
    let mut config = make_test_config();
    config.session_mode = Some("yolo".to_owned());
    let agent = AionrsAgentManager::new("conv-cua-yolo".into(), "/project".into(), config, None)
        .await
        .unwrap();
    // Non-CUA categories stay auto-approved under YOLO.
    assert!(
        agent.check_approval("mcp", None),
        "ordinary mcp tools are still auto-approved"
    );
    assert!(agent.check_approval("Write", None));
    // CUA tools are force-prompted by aionrs under YOLO, so the check endpoint
    // must never claim they are auto-approved.
    for action in ["cua_run_code", "cua_get_api_reference", "mcp__aionui-cua_cua_run_code"] {
        assert!(
            !agent.check_approval(action, None),
            "{action} must not be reported auto-approved under YOLO"
        );
    }
}

#[tokio::test]
async fn aionrs_agent_kill_is_idempotent_for_mcp_shutdown_guard() {
    let agent = AionrsAgentManager::new("conv-mcp-shutdown".into(), "/project".into(), make_test_config(), None)
        .await
        .unwrap();
    assert!(!agent.mcp_shutdown_done.load(Ordering::Acquire));
    // cancel() only stops the current turn: the conversation stays alive, so
    // MCP transports must NOT be shut down.
    agent.cancel().await.unwrap();
    assert!(
        !agent.mcp_shutdown_done.load(Ordering::Acquire),
        "cancel must not shut down MCP"
    );

    // kill() arms the one-shot guard; a repeated kill_and_wait is a no-op.
    agent.kill(None).unwrap();
    assert!(
        agent.mcp_shutdown_done.load(Ordering::Acquire),
        "kill arms the shutdown guard"
    );
    agent.kill_and_wait(None).await;
    assert!(agent.mcp_shutdown_done.load(Ordering::Acquire));
}

// ── BUG-069 H1: finalization fallback is not an answer ─────────────────────

fn test_agent_result(
    text: &str,
    finalization_fallback: Option<aion_agent::engine::FinalizationFallback>,
) -> AgentResult {
    AgentResult {
        text: text.to_owned(),
        stop_reason: aion_types::message::StopReason::EndTurn,
        usage: aion_types::message::TokenUsage::default(),
        turns: 1,
        finalization_fallback,
    }
}

#[test]
fn final_text_candidate_uses_non_fallback_answer_text() {
    let result = test_agent_result("final answer", None);
    let candidate = final_text_candidate_for(&result).expect("non-fallback text should seed reconciliation");
    assert_eq!(candidate.text, "final answer");
}

#[test]
fn final_text_candidate_skips_finalization_fallback() {
    for fallback in [
        aion_agent::engine::FinalizationFallback::TurnBudget,
        aion_agent::engine::FinalizationFallback::ToolFailure,
        aion_agent::engine::FinalizationFallback::MaxTokens,
        aion_agent::engine::FinalizationFallback::EmptyFinal,
    ] {
        let result = test_agent_result("synthetic fallback text", Some(fallback));
        assert!(
            final_text_candidate_for(&result).is_none(),
            "fallback {fallback:?} must not be emitted as an answer"
        );
    }
}

#[test]
fn final_text_candidate_skips_empty_text() {
    assert!(final_text_candidate_for(&test_agent_result("", None)).is_none());
}

// ── BUG-094: provider custom headers reach aionrs transport compat ─────────

#[test]
fn apply_provider_extra_headers_sets_transport_headers_and_preserves_existing() {
    let project = tempfile::tempdir().unwrap();
    let cli_args = make_cli_args(project.path().to_path_buf(), "openai", "gpt-test");
    let mut config = resolve_aionui_config(&cli_args).unwrap();
    assert!(config.compat.transport.extra_headers.is_none());

    let headers = std::collections::BTreeMap::from([("X-Custom".to_owned(), "v1".to_owned())]);
    apply_provider_extra_headers(&mut config, Some(&headers));
    assert_eq!(
        config
            .compat
            .transport
            .extra_headers
            .as_ref()
            .and_then(|map| map.get("X-Custom"))
            .map(String::as_str),
        Some("v1")
    );

    // Absent provider headers keep the existing transport value (config.toml).
    apply_provider_extra_headers(&mut config, None);
    assert!(config.compat.transport.extra_headers.is_some());

    // An explicitly empty provider map also keeps the existing value.
    let empty = std::collections::BTreeMap::new();
    apply_provider_extra_headers(&mut config, Some(&empty));
    assert!(config.compat.transport.extra_headers.is_some());
}

fn write_test_skill_root() -> tempfile::TempDir {
    let tmp = tempfile::tempdir().expect("tempdir");
    let skill_dir = tmp.path().join("skills").join("alpha");
    fs::create_dir_all(&skill_dir).expect("create skill dir");
    fs::write(
        skill_dir.join("SKILL.md"),
        "---\ndescription: alpha skill\n---\n\nalpha body\n",
    )
    .expect("write SKILL.md");
    tmp
}

#[test]
fn merge_skill_allow_appends_missing_names_without_dropping_user_entries() {
    let mut allow = vec!["Read".to_owned(), "alpha".to_owned()];
    merge_skill_allow(&mut allow, &["alpha".to_owned(), "beta".to_owned(), "beta".to_owned()]);
    assert_eq!(allow, vec!["Read", "alpha", "beta"]);
}

#[tokio::test]
async fn aionrs_manager_registers_native_skill_tool_when_skill_roots_present() {
    let tmp = write_test_skill_root();
    let mut config = make_test_config();
    config.skills = vec!["alpha".to_owned()];
    config.skill_roots = vec![tmp.path().join("skills")];

    let agent = AionrsAgentManager::new("conv-skill-enabled".into(), "/project".into(), config, None)
        .await
        .unwrap();
    let engine = agent.engine.lock().await;
    let names = engine.tool_names();
    assert!(
        names.iter().any(|name| name == "Skill"),
        "native Skill tool must be registered when skill roots are present: {names:?}"
    );
}

#[tokio::test]
async fn aionrs_manager_keeps_native_skill_tool_denied_for_channel_sessions_with_roots() {
    let tmp = write_test_skill_root();
    let mut config = make_test_config();
    config.skills = vec!["alpha".to_owned()];
    config.skill_roots = vec![tmp.path().join("skills")];
    config.conversation_source = Some("aionui".into());
    config.channel_chat_id = Some("chat:1".into());

    let agent = AionrsAgentManager::new("conv-skill-channel".into(), "/project".into(), config, None)
        .await
        .unwrap();
    let engine = agent.engine.lock().await;
    let names = engine.tool_names();
    assert!(
        !names.iter().any(|name| name == "Skill"),
        "channel sessions must keep the native Skill tool denied: {names:?}"
    );
}

#[test]
fn aionrs_manager_logs_skill_tool_enabled_fields() {
    let tmp = write_test_skill_root();
    let skills_root = tmp.path().join("skills");
    let captured = capture_logs(tracing::Level::INFO, || {
        let rt = tokio::runtime::Runtime::new().expect("runtime");
        let mut config = make_test_config();
        config.skills = vec!["alpha".to_owned()];
        config.skill_roots = vec![skills_root];
        let _agent = rt
            .block_on(AionrsAgentManager::new(
                "conv-skill-log".into(),
                "/project".into(),
                config,
                None,
            ))
            .expect("agent");
    });
    assert!(captured.contains("Aionrs bootstrap tool policy applied"), "{captured}");
    assert!(captured.contains("skill_tool_enabled=true"), "{captured}");
    assert!(captured.contains("skill_roots=1"), "{captured}");
    assert!(captured.contains("skills_prompt_suppressed=true"), "{captured}");
}

// ---------------------------------------------------------------------------
// BUG-037 Phase 2: invisible compaction consultation (REQ-023 for aionrs)
// ---------------------------------------------------------------------------

use std::collections::VecDeque;
use std::sync::Mutex;

use aion_types::llm::{LlmEvent, LlmRequest};
use aion_types::message::{ContentBlock, Role, StopReason, TokenUsage};

#[derive(Clone)]
enum ConsultBehavior {
    Reply(String),
    ReplyMaxTokens(String),
    Error,
    Hang,
}

struct FakeProvider {
    normal: Mutex<VecDeque<(String, u64, u64)>>,
    consult: Mutex<ConsultBehavior>,
    consult_calls: AtomicUsize,
    summary_calls: AtomicUsize,
}

impl FakeProvider {
    fn new(normal: Vec<(&str, u64)>, consult: ConsultBehavior) -> Arc<Self> {
        Arc::new(Self {
            normal: Mutex::new(
                normal
                    .into_iter()
                    .map(|(text, tokens)| (text.to_owned(), tokens, 0))
                    .collect(),
            ),
            consult: Mutex::new(consult),
            consult_calls: AtomicUsize::new(0),
            summary_calls: AtomicUsize::new(0),
        })
    }

    fn with_delay(normal: Vec<(&str, u64, u64)>, consult: ConsultBehavior) -> Arc<Self> {
        Arc::new(Self {
            normal: Mutex::new(normal.into_iter().map(|(t, u, d)| (t.to_owned(), u, d)).collect()),
            consult: Mutex::new(consult),
            consult_calls: AtomicUsize::new(0),
            summary_calls: AtomicUsize::new(0),
        })
    }

    fn tests_summary() -> String {
        "<summary>\nAlpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu nu xi omicron pi rho sigma tau upsilon phi chi psi omega. The session covered architecture notes, implementation steps, and verification details.\n</summary>".to_owned()
    }
}

fn last_user_text(request: &LlmRequest) -> String {
    request
        .messages
        .iter()
        .rev()
        .find(|message| message.role == Role::User)
        .map(|message| {
            message
                .content
                .iter()
                .filter_map(|block| match block {
                    ContentBlock::Text { text } => Some(text.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default()
}

#[async_trait::async_trait]
impl LlmProvider for FakeProvider {
    async fn stream(
        &self,
        request: &LlmRequest,
    ) -> Result<tokio::sync::mpsc::Receiver<LlmEvent>, aion_providers::ProviderError> {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        if request.system.contains("summarizing conversations") {
            self.summary_calls.fetch_add(1, Ordering::SeqCst);
            let _ = tx.try_send(LlmEvent::TextDelta(Self::tests_summary()));
            let _ = tx.try_send(LlmEvent::Done {
                stop_reason: StopReason::EndTurn,
                usage: TokenUsage::default(),
            });
            return Ok(rx);
        }
        if last_user_text(request).contains("Context compaction check") {
            self.consult_calls.fetch_add(1, Ordering::SeqCst);
            let behavior = self.consult.lock().unwrap().clone();
            match behavior {
                ConsultBehavior::Reply(text) => {
                    let _ = tx.try_send(LlmEvent::TextDelta(text));
                    let _ = tx.try_send(LlmEvent::Done {
                        stop_reason: StopReason::EndTurn,
                        usage: TokenUsage::default(),
                    });
                }
                ConsultBehavior::ReplyMaxTokens(text) => {
                    let _ = tx.try_send(LlmEvent::TextDelta(text));
                    let _ = tx.try_send(LlmEvent::Done {
                        stop_reason: StopReason::MaxTokens,
                        usage: TokenUsage::default(),
                    });
                }
                ConsultBehavior::Error => {
                    return Err(aion_providers::ProviderError::Api {
                        status: 500,
                        message: "fake consult error".into(),
                    });
                }
                ConsultBehavior::Hang => {
                    tokio::spawn(async move {
                        let _tx = tx;
                        tokio::select! {
                            _ = tokio::time::sleep(Duration::from_secs(30)) => {}
                            _ = _tx.closed() => {}
                        }
                    });
                }
            }
            return Ok(rx);
        }

        let (text, tokens, delay_ms) = self
            .normal
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| ("ok".to_owned(), 0, 0));
        if delay_ms == 0 {
            let _ = tx.try_send(LlmEvent::TextDelta(text));
            let _ = tx.try_send(LlmEvent::Done {
                stop_reason: StopReason::EndTurn,
                usage: TokenUsage {
                    input_tokens: tokens,
                    output_tokens: 0,
                    cache_creation_tokens: 0,
                    cache_read_tokens: 0,
                },
            });
        } else {
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                let _ = tx.send(LlmEvent::TextDelta(text)).await;
                let _ = tx
                    .send(LlmEvent::Done {
                        stop_reason: StopReason::EndTurn,
                        usage: TokenUsage {
                            input_tokens: tokens,
                            output_tokens: 0,
                            cache_creation_tokens: 0,
                            cache_read_tokens: 0,
                        },
                    })
                    .await;
            });
        }
        Ok(rx)
    }
}

fn consult_config(enabled: bool, timeout_secs: u64) -> ConsultConfig {
    ConsultConfig {
        enabled,
        start_percent: 60,
        step_percent: 0,
        timeout_secs,
    }
}

async fn build_consult_agent(
    tmp: &tempfile::TempDir,
    conv: &str,
    provider: Arc<FakeProvider>,
    consult: ConsultConfig,
    context_limit: Option<i64>,
) -> AionrsAgentManager {
    let mut config = make_test_config();
    config.session_directory = tmp.path().to_path_buf();
    config.context_limit = context_limit;
    AionrsAgentManager::new_with_test_seams(
        conv.to_owned(),
        tmp.path().to_string_lossy().into_owned(),
        config,
        Some(provider),
        Some(consult),
    )
    .await
    .unwrap()
}

fn consult_user_msg(conv: &str, text: &str, seq: &AtomicUsize) -> SendMessageData {
    let index = seq.fetch_add(1, Ordering::SeqCst);
    SendMessageData {
        content: text.to_owned(),
        msg_id: format!("msg-{conv}-{index}"),
        turn_id: Some(format!("turn-{conv}-{index}")),
        files: Vec::new(),
        inject_skills: Vec::new(),
        origin: SendMessageOrigin::User,
    }
}

async fn wait_consult_settled(agent: &AionrsAgentManager) {
    let started = Instant::now();
    while agent.consult_state.consult_in_flight.load(Ordering::SeqCst) {
        if started.elapsed() > Duration::from_secs(10) {
            panic!("consult worker did not settle within 10s");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_consult_dispatched(agent: &AionrsAgentManager, provider: &FakeProvider) {
    let started = Instant::now();
    while !agent.consult_state.consult_in_flight.load(Ordering::SeqCst)
        || provider.consult_calls.load(Ordering::SeqCst) == 0
    {
        if started.elapsed() > Duration::from_secs(10) {
            panic!("consult worker was not dispatched within 10s");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn compact_count(agent: &AionrsAgentManager) -> u64 {
    agent.engine.lock().await.context_status().compact_count
}

#[tokio::test]
async fn consult_skips_below_start_percent_and_dispatches_at_60() {
    // 59% -> no consult.
    let tmp = tempfile::tempdir().unwrap();
    let provider = FakeProvider::new(vec![("ok", 59_000)], ConsultBehavior::Reply("NO_COMPACT".into()));
    let agent = build_consult_agent(
        &tmp,
        "conv-consult-59",
        provider.clone(),
        consult_config(true, 5),
        Some(100_000),
    )
    .await;
    let seq = AtomicUsize::new(0);
    agent
        .send_message(consult_user_msg("conv-consult-59", "hello", &seq))
        .await
        .unwrap();
    wait_consult_settled(&agent).await;
    assert_eq!(
        provider.consult_calls.load(Ordering::SeqCst),
        0,
        "59% is below the 60% start threshold"
    );
    assert_eq!(compact_count(&agent).await, 0);
    assert_eq!(agent.usage_latch.last_usage_percent(), Some(59));
    assert_eq!(agent.status(), Some(ConversationStatus::Finished));
    assert_eq!(agent.consult_state.last_consult_percent(), None);

    // 60% -> invisible consult dispatched, NO_COMPACT leaves history alone.
    let tmp2 = tempfile::tempdir().unwrap();
    let provider2 = FakeProvider::new(vec![("ok", 60_000)], ConsultBehavior::Reply("NO_COMPACT".into()));
    let agent2 = build_consult_agent(
        &tmp2,
        "conv-consult-60",
        provider2.clone(),
        consult_config(true, 5),
        Some(100_000),
    )
    .await;
    let seq2 = AtomicUsize::new(0);
    agent2
        .send_message(consult_user_msg("conv-consult-60", "hello", &seq2))
        .await
        .unwrap();
    wait_consult_settled(&agent2).await;
    assert_eq!(provider2.consult_calls.load(Ordering::SeqCst), 1);
    assert_eq!(compact_count(&agent2).await, 0, "NO_COMPACT must not compact");
    assert_eq!(agent2.consult_state.last_consult_percent(), Some(60));
    assert_eq!(agent2.status(), Some(ConversationStatus::Finished));
}

#[tokio::test]
async fn consult_approved_compacts_once_and_emits_usage_and_coded_tip() {
    let tmp = tempfile::tempdir().unwrap();
    let provider = FakeProvider::new(
        vec![("hi", 10_000), ("ok", 60_000)],
        ConsultBehavior::Reply("[COMPACT_NOW]".into()),
    );
    let agent = build_consult_agent(
        &tmp,
        "conv-consult-compact",
        provider.clone(),
        consult_config(true, 5),
        Some(100_000),
    )
    .await;
    let mut rx = agent.subscribe();
    let seq = AtomicUsize::new(0);

    agent
        .send_message(consult_user_msg("conv-consult-compact", "first", &seq))
        .await
        .unwrap();
    wait_consult_settled(&agent).await;
    assert_eq!(provider.consult_calls.load(Ordering::SeqCst), 0, "10% must not consult");
    let _ = drain_events(&mut rx);

    agent
        .send_message(consult_user_msg("conv-consult-compact", "second", &seq))
        .await
        .unwrap();
    wait_consult_settled(&agent).await;

    assert_eq!(
        provider.consult_calls.load(Ordering::SeqCst),
        1,
        "one invisible consult turn"
    );
    assert_eq!(compact_count(&agent).await, 1, "exactly one /compact after approval");
    assert!(
        provider.summary_calls.load(Ordering::SeqCst) >= 1,
        "summarization provider call ran"
    );
    let latch_percent = agent
        .usage_latch
        .last_usage_percent()
        .expect("latch refreshed post-compact");
    let post_status = agent.engine.lock().await.context_status();
    assert_eq!(
        Some(latch_percent),
        crate::compact_policy::usage_percent(post_status.context_usage, post_status.context_window)
    );
    assert_eq!(
        agent.status(),
        Some(ConversationStatus::Finished),
        "consult must not change status"
    );

    let events = drain_events(&mut rx);
    let finish_pos = events
        .iter()
        .rposition(|e| matches!(e, AgentStreamEvent::Finish(_)))
        .expect("second user turn emitted Finish");
    let worker_events = &events[finish_pos + 1..];
    assert!(
        worker_events.iter().any(|e| matches!(e, AgentStreamEvent::Tips(t) if t.code.as_deref() == Some(aionui_common::constants::CODE_COMPACTION_COMPLETED))),
        "worker must emit a coded COMPACTION_COMPLETED tip after Finish: {worker_events:?}"
    );
    assert!(
        worker_events
            .iter()
            .any(|e| matches!(e, AgentStreamEvent::AcpContextUsage(_))),
        "worker must emit a refreshed usage frame after Finish: {worker_events:?}"
    );
    assert!(
        worker_events
            .iter()
            .all(|e| matches!(e, AgentStreamEvent::Tips(_) | AgentStreamEvent::AcpContextUsage(_))),
        "consult must only emit tips/usage after the turn terminal: {worker_events:?}"
    );
}

#[tokio::test]
async fn consult_non_approval_replies_and_errors_treat_as_no_compact() {
    let cases: Vec<(&str, ConsultBehavior)> = vec![
        ("garbage", ConsultBehavior::Reply("I think maybe yes".into())),
        ("empty", ConsultBehavior::Reply(String::new())),
        ("clear_now_ignored", ConsultBehavior::Reply("[CLEAR_NOW]".into())),
        ("is_error", ConsultBehavior::ReplyMaxTokens("[COMPACT_NOW]".into())),
        ("provider_error", ConsultBehavior::Error),
    ];
    for (name, behavior) in cases {
        let tmp = tempfile::tempdir().unwrap();
        let provider = FakeProvider::new(vec![("ok", 60_000)], behavior);
        let conv = format!("conv-consult-variant-{name}");
        let agent = build_consult_agent(&tmp, &conv, provider.clone(), consult_config(true, 5), Some(100_000)).await;
        let seq = AtomicUsize::new(0);
        agent
            .send_message(consult_user_msg(&conv, "hello", &seq))
            .await
            .unwrap();
        wait_consult_settled(&agent).await;
        assert_eq!(provider.consult_calls.load(Ordering::SeqCst), 1, "{name}");
        assert_eq!(compact_count(&agent).await, 0, "{name}: must not compact");
        assert_eq!(agent.status(), Some(ConversationStatus::Finished), "{name}");
    }
}

#[tokio::test]
async fn consult_timeout_treats_as_no_compact_and_clears_in_flight() {
    let tmp = tempfile::tempdir().unwrap();
    let provider = FakeProvider::new(vec![("ok", 60_000)], ConsultBehavior::Hang);
    let agent = build_consult_agent(
        &tmp,
        "conv-consult-timeout",
        provider.clone(),
        consult_config(true, 1),
        Some(100_000),
    )
    .await;
    let seq = AtomicUsize::new(0);
    let started = Instant::now();
    agent
        .send_message(consult_user_msg("conv-consult-timeout", "hello", &seq))
        .await
        .unwrap();
    wait_consult_dispatched(&agent, &provider).await;
    wait_consult_settled(&agent).await;
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "timeout must abort the consult"
    );
    assert_eq!(provider.consult_calls.load(Ordering::SeqCst), 1);
    assert_eq!(compact_count(&agent).await, 0);
    assert_eq!(agent.status(), Some(ConversationStatus::Finished));
}

#[tokio::test]
async fn force_compaction_runs_at_75_percent_even_when_consult_disabled() {
    let tmp = tempfile::tempdir().unwrap();
    let provider = FakeProvider::new(
        vec![("hi", 10_000), ("ok", 80_000)],
        ConsultBehavior::Reply("NO_COMPACT".into()),
    );
    let agent = build_consult_agent(
        &tmp,
        "conv-force-75",
        provider.clone(),
        consult_config(false, 5),
        Some(100_000),
    )
    .await;
    let mut rx = agent.subscribe();
    let seq = AtomicUsize::new(0);

    agent
        .send_message(consult_user_msg("conv-force-75", "first", &seq))
        .await
        .unwrap();
    let _ = drain_events(&mut rx);

    agent
        .send_message(consult_user_msg("conv-force-75", "second", &seq))
        .await
        .unwrap();
    wait_consult_settled(&agent).await;

    assert_eq!(
        provider.consult_calls.load(Ordering::SeqCst),
        0,
        "force path must not consult"
    );
    assert_eq!(compact_count(&agent).await, 1, "force must compact once");
    assert_eq!(agent.status(), Some(ConversationStatus::Finished));

    let events = drain_events(&mut rx);
    let finish_pos = events
        .iter()
        .position(|e| matches!(e, AgentStreamEvent::Finish(_)))
        .expect("Finish emitted");
    let usage_pos = events
        .iter()
        .position(|e| matches!(e, AgentStreamEvent::AcpContextUsage(_)))
        .expect("usage frame emitted");
    assert!(usage_pos < finish_pos, "usage frame must precede Finish: {events:?}");
    let tip_pos = events.iter().position(|e| match e {
        AgentStreamEvent::Tips(tip) => tip.content.contains("Context compacted"),
        _ => false,
    });
    assert!(
        tip_pos.is_some_and(|pos| pos < finish_pos),
        "force /compact notice must precede Finish: {events:?}"
    );
}

#[tokio::test]
async fn engine_autocompact_threshold_skips_consult_in_the_gap() {
    // 100K window -> engine threshold 67K; 70% is >=67K and <75%, so consult is skipped.
    let tmp = tempfile::tempdir().unwrap();
    let provider = FakeProvider::new(vec![("ok", 70_000)], ConsultBehavior::Reply("[COMPACT_NOW]".into()));
    let agent = build_consult_agent(
        &tmp,
        "conv-engine-gap",
        provider.clone(),
        consult_config(true, 5),
        Some(100_000),
    )
    .await;
    let seq = AtomicUsize::new(0);
    agent
        .send_message(consult_user_msg("conv-engine-gap", "hello", &seq))
        .await
        .unwrap();
    wait_consult_settled(&agent).await;
    assert_eq!(
        provider.consult_calls.load(Ordering::SeqCst),
        0,
        "engine threshold gap must skip consult"
    );
    assert_eq!(compact_count(&agent).await, 0);
    assert_eq!(agent.usage_latch.last_usage_percent(), Some(70));
}

#[tokio::test]
async fn consult_disabled_skips_even_above_start_percent() {
    let tmp = tempfile::tempdir().unwrap();
    let provider = FakeProvider::new(vec![("ok", 62_000)], ConsultBehavior::Reply("[COMPACT_NOW]".into()));
    let agent = build_consult_agent(
        &tmp,
        "conv-consult-disabled",
        provider.clone(),
        consult_config(false, 5),
        Some(100_000),
    )
    .await;
    let seq = AtomicUsize::new(0);
    agent
        .send_message(consult_user_msg("conv-consult-disabled", "hello", &seq))
        .await
        .unwrap();
    wait_consult_settled(&agent).await;
    assert_eq!(provider.consult_calls.load(Ordering::SeqCst), 0);
    assert_eq!(compact_count(&agent).await, 0);
}

#[tokio::test]
async fn user_message_preempts_inflight_consult_and_runs_normally() {
    let tmp = tempfile::tempdir().unwrap();
    let provider = FakeProvider::new(vec![("first", 60_000), ("second", 10_000)], ConsultBehavior::Hang);
    let agent = build_consult_agent(
        &tmp,
        "conv-preempt",
        provider.clone(),
        consult_config(true, 30),
        Some(100_000),
    )
    .await;
    let seq = Arc::new(AtomicUsize::new(0));
    let msg1 = consult_user_msg("conv-preempt", "hello one", &seq);
    agent.send_message(msg1).await.unwrap();
    wait_consult_dispatched(&agent, &provider).await;
    assert_eq!(
        agent.status(),
        Some(ConversationStatus::Finished),
        "consult runs after Finished"
    );

    let msg2 = consult_user_msg("conv-preempt", "hello two", &seq);
    agent.send_message(msg2).await.unwrap();
    wait_consult_settled(&agent).await;
    assert_eq!(compact_count(&agent).await, 0, "preempted consult must not compact");
    assert_eq!(
        provider.consult_calls.load(Ordering::SeqCst),
        1,
        "second turn (10%) must not start a new consult"
    );
    assert_eq!(agent.status(), Some(ConversationStatus::Finished));
    assert_eq!(agent.consult_state.pending_user_sends.load(Ordering::SeqCst), 0);
    assert_eq!(agent.usage_latch.last_usage_percent(), Some(10));
}

#[tokio::test]
async fn queued_user_message_suppresses_consult_at_terminal() {
    let tmp = tempfile::tempdir().unwrap();
    let provider = FakeProvider::with_delay(
        vec![("first", 60_000, 200), ("second", 10_000, 0)],
        ConsultBehavior::Reply("[COMPACT_NOW]".into()),
    );
    let agent = Arc::new(
        build_consult_agent(
            &tmp,
            "conv-queued",
            provider.clone(),
            consult_config(true, 5),
            Some(100_000),
        )
        .await,
    );
    let seq = Arc::new(AtomicUsize::new(0));
    let agent1 = Arc::clone(&agent);
    let seq1 = Arc::clone(&seq);
    let send1 = tokio::spawn(async move {
        let msg = consult_user_msg("conv-queued", "slow first", &seq1);
        agent1.send_message(msg).await.unwrap();
    });
    tokio::time::sleep(Duration::from_millis(40)).await;
    let agent2 = Arc::clone(&agent);
    let seq2 = Arc::clone(&seq);
    let send2 = tokio::spawn(async move {
        let msg = consult_user_msg("conv-queued", "queued second", &seq2);
        agent2.send_message(msg).await.unwrap();
    });
    send1.await.unwrap();
    send2.await.unwrap();
    wait_consult_settled(&agent).await;
    assert_eq!(
        provider.consult_calls.load(Ordering::SeqCst),
        0,
        "a queued user send must suppress consult"
    );
    assert_eq!(compact_count(&agent).await, 0);
    assert_eq!(agent.consult_state.pending_user_sends.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn kill_and_wait_cancels_inflight_consult_and_waits_for_settle() {
    let tmp = tempfile::tempdir().unwrap();
    let provider = FakeProvider::new(vec![("ok", 60_000)], ConsultBehavior::Hang);
    let agent = build_consult_agent(
        &tmp,
        "conv-kill-consult",
        provider.clone(),
        consult_config(true, 30),
        Some(100_000),
    )
    .await;
    let seq = AtomicUsize::new(0);
    agent
        .send_message(consult_user_msg("conv-kill-consult", "hello", &seq))
        .await
        .unwrap();
    wait_consult_dispatched(&agent, &provider).await;
    assert!(agent.consult_state.consult_in_flight.load(Ordering::SeqCst));

    let started = Instant::now();
    agent.kill_and_wait(None).await;
    assert!(
        !agent.consult_state.consult_in_flight.load(Ordering::SeqCst),
        "kill_and_wait must wait for consult settle"
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "preempted consult must settle promptly"
    );
    assert_eq!(compact_count(&agent).await, 0);
}

#[test]
fn pending_user_sends_guard_counts_only_queued_sends() {
    let state = Arc::new(AionrsConsultState::new(consult_config(true, 5), 0));
    let mut first = PendingUserSendGuard::enter(Arc::clone(&state));
    assert_eq!(state.pending_user_sends.load(Ordering::SeqCst), 1);
    first.mark_acquired();
    assert_eq!(
        state.pending_user_sends.load(Ordering::SeqCst),
        0,
        "owning the engine lock clears self-count"
    );
    let second = PendingUserSendGuard::enter(Arc::clone(&state));
    assert_eq!(
        state.pending_user_sends.load(Ordering::SeqCst),
        1,
        "queued send counts as pending"
    );
    drop(second);
    assert_eq!(state.pending_user_sends.load(Ordering::SeqCst), 0);
    drop(first);
    assert_eq!(
        state.pending_user_sends.load(Ordering::SeqCst),
        0,
        "drop after acquire must not underflow"
    );
}

#[test]
fn consult_logs_skip_reason_and_scheduling_fields() {
    let tmp = tempfile::tempdir().unwrap();
    let provider = FakeProvider::new(
        vec![("hi", 59_000), ("ok", 60_000)],
        ConsultBehavior::Reply("NO_COMPACT".into()),
    );
    let captured = capture_logs(tracing::Level::INFO, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let provider = Arc::clone(&provider);
        rt.block_on(async move {
            let agent = build_consult_agent(
                &tmp,
                "conv-consult-log",
                provider.clone(),
                consult_config(true, 5),
                Some(100_000),
            )
            .await;
            let seq = AtomicUsize::new(0);
            agent
                .send_message(consult_user_msg("conv-consult-log", "one", &seq))
                .await
                .unwrap();
            wait_consult_settled(&agent).await;
            agent
                .send_message(consult_user_msg("conv-consult-log", "two", &seq))
                .await
                .unwrap();
            wait_consult_settled(&agent).await;
        });
    });
    assert!(captured.contains("compact consult: skipped"), "{captured}");
    assert!(
        captured.contains("reason=below_start_percent") || captured.contains("below_start_percent"),
        "{captured}"
    );
    assert!(
        captured.contains("compact consult: scheduling invisible consultation turn"),
        "{captured}"
    );
    assert!(
        captured.contains("compact consult: invisible turn dispatched"),
        "{captured}"
    );
    assert!(
        captured.contains("compact consult: not approved; treating as NO_COMPACT"),
        "{captured}"
    );
}

#[tokio::test]
async fn consult_respects_growth_step_percent() {
    let tmp = tempfile::tempdir().unwrap();
    let provider = FakeProvider::new(
        vec![("a", 60_000), ("b", 65_000)],
        ConsultBehavior::Reply("NO_COMPACT".into()),
    );
    let mut config = make_test_config();
    config.session_directory = tmp.path().to_path_buf();
    config.context_limit = Some(100_000);
    let agent = AionrsAgentManager::new_with_test_seams(
        "conv-consult-step".into(),
        tmp.path().to_string_lossy().into_owned(),
        config,
        Some(provider.clone()),
        Some(ConsultConfig {
            enabled: true,
            start_percent: 60,
            step_percent: 10,
            timeout_secs: 5,
        }),
    )
    .await
    .unwrap();
    let seq = AtomicUsize::new(0);

    agent
        .send_message(consult_user_msg("conv-consult-step", "one", &seq))
        .await
        .unwrap();
    wait_consult_settled(&agent).await;
    assert_eq!(provider.consult_calls.load(Ordering::SeqCst), 1);
    assert_eq!(agent.consult_state.last_consult_percent(), Some(60));

    agent
        .send_message(consult_user_msg("conv-consult-step", "two", &seq))
        .await
        .unwrap();
    wait_consult_settled(&agent).await;
    assert_eq!(
        provider.consult_calls.load(Ordering::SeqCst),
        1,
        "60% -> 65% growth is below step_percent=10, so no second consult"
    );
}
