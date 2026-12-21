use std::sync::{Arc, RwLock};

use aion_protocol::events::{ProtocolEvent, ToolCategory};
use aion_protocol::writer::ProtocolEmitter;
use aionui_common::constants::is_cua_tool_name;
use aionui_common::{Confirmation, ConfirmationOption, generate_id};
use serde_json::{Value, json};
use tokio::sync::broadcast;
use tracing::debug;

use crate::protocol::events::{AcpPermissionEventData, AgentStreamEvent, ToolCallEventData, ToolCallStatus};

/// Implements `ProtocolEmitter` for the aioncore context.
///
/// Bridges aionrs `ProtocolEvent` emissions to `AgentStreamEvent` on a
/// broadcast channel. Only handles events relevant to the approval flow;
/// other events (text, thinking, tool results) are already handled by
/// `BackendOutputSink` via the `OutputSink` trait.
pub struct BackendProtocolSink {
    event_tx: broadcast::Sender<AgentStreamEvent>,
    confirmations: Arc<RwLock<Vec<Confirmation>>>,
    /// Conversation id stamped into the `ask` frame (`session_id`).
    conversation_id: String,
}

impl BackendProtocolSink {
    pub fn new(
        event_tx: broadcast::Sender<AgentStreamEvent>,
        confirmations: Arc<RwLock<Vec<Confirmation>>>,
        conversation_id: impl Into<String>,
    ) -> Self {
        Self {
            event_tx,
            confirmations,
            conversation_id: conversation_id.into(),
        }
    }

    /// Build the recovery `Confirmation` for an `AskUserQuestion` event.
    ///
    /// `id == call_id == request_id` lets the frontend de-duplicate the live
    /// card against the `/confirmations` recovery card and lets
    /// `service.answer_ask` broadcast `confirmation.remove{id}` correctly.
    /// `options` flattens the first question's labels as a fallback for older
    /// clients; `questions` carries the full payload for the real card.
    fn build_ask_confirmation(call_id: &str, questions: &Value) -> Confirmation {
        let first_question = questions.as_array().and_then(|items| items.first());
        let description = first_question
            .and_then(|item| item.get("question"))
            .and_then(Value::as_str)
            .map(|text| truncate_chars(text.trim(), 200))
            .unwrap_or_default();
        let options = first_question
            .and_then(|item| item.get("options"))
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|option| option.get("label").and_then(Value::as_str))
                    .map(|label| ConfirmationOption {
                        label: label.to_owned(),
                        value: json!(label),
                        params: None,
                    })
                    .collect()
            })
            .unwrap_or_default();
        Confirmation {
            id: call_id.to_owned(),
            call_id: call_id.to_owned(),
            title: Some("AskUserQuestion".to_owned()),
            action: Some("AskUserQuestion".to_owned()),
            description,
            questions: Some(questions.clone()),
            plan: None,
            command_type: Some("info".to_owned()),
            options,
        }
    }

    /// Build the recovery `Confirmation` for an `ExitPlanMode` plan approval
    /// (REQ-048). `id == call_id == request_id` matches the Ask contract so
    /// `/confirmations` recovery, `confirmation.remove` and the turn-activity
    /// block all key on the same id.
    fn build_plan_confirmation(call_id: &str, plan: &str, plan_path: Option<&str>) -> Confirmation {
        let description = plan
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty())
            .map(|line| truncate_chars(line, 200))
            .unwrap_or_default();
        let mut plan_payload = serde_json::Map::new();
        plan_payload.insert("plan".to_owned(), json!(plan));
        if let Some(path) = plan_path {
            plan_payload.insert("plan_path".to_owned(), json!(path));
        }
        Confirmation {
            id: call_id.to_owned(),
            call_id: call_id.to_owned(),
            title: Some("ExitPlanMode".to_owned()),
            action: Some("PlanApproval".to_owned()),
            description,
            questions: None,
            plan: Some(Value::Object(plan_payload)),
            command_type: Some("info".to_owned()),
            options: vec![
                ConfirmationOption {
                    label: "Approve".to_owned(),
                    value: json!("approve"),
                    params: None,
                },
                ConfirmationOption {
                    label: "Reject".to_owned(),
                    value: json!("reject"),
                    params: None,
                },
            ],
        }
    }

    fn build_confirmation(call_id: &str, tool_name: &str, category: &ToolCategory, description: &str) -> Confirmation {
        let title = format!("{} wants to use: {}", category, tool_name);
        let command_type = Some(category.to_string());

        // REQ-052: CUA tools drive the shared desktop. "Always allow" would
        // persist auto-approval for the whole `mcp` category (i.e. every MCP
        // server's tools), so CUA confirmations only offer once / cancel.
        let mut options = vec![ConfirmationOption {
            label: "messages.confirmation.yesAllowOnce".to_string(),
            value: json!("proceed_once"),
            params: None,
        }];
        if !is_cua_tool_name(tool_name) {
            options.push(ConfirmationOption {
                label: "messages.confirmation.yesAllowAlways".to_string(),
                value: json!("proceed_always"),
                params: None,
            });
        }
        options.push(ConfirmationOption {
            label: "messages.confirmation.no".to_string(),
            value: json!("cancel"),
            params: None,
        });

        Confirmation {
            id: generate_id(),
            call_id: call_id.to_string(),
            title: Some(title),
            action: Some(tool_name.to_string()),
            description: description.to_string(),
            questions: None,
            plan: None,
            command_type,
            options,
        }
    }
}

impl ProtocolEmitter for BackendProtocolSink {
    fn emit(&self, event: &ProtocolEvent) -> std::io::Result<()> {
        match event {
            ProtocolEvent::ToolRequest { call_id, tool, .. } => {
                let confirmation = Self::build_confirmation(call_id, &tool.name, &tool.category, &tool.description);

                if let Ok(mut confs) = self.confirmations.write() {
                    confs.push(confirmation.clone());
                }

                let _ = self
                    .event_tx
                    .send(AgentStreamEvent::AcpPermission(AcpPermissionEventData::Confirmation(
                        confirmation.clone(),
                    )));

                debug!(
                    call_id,
                    tool_name = %tool.name,
                    "BackendProtocolSink: emitted AcpPermission(Confirmation) event"
                );
            }

            ProtocolEvent::ToolCancelled { call_id, reason, .. } => {
                if let Ok(mut confs) = self.confirmations.write() {
                    confs.retain(|c| c.call_id != *call_id);
                }

                let _ = self.event_tx.send(AgentStreamEvent::ToolCall(ToolCallEventData {
                    image: None,
                    call_id: call_id.clone(),
                    name: format!("cancelled: {reason}"),
                    args: serde_json::Value::Null,
                    status: ToolCallStatus::Error,
                    input: None,
                    output: None,
                    description: None,
                    parent_call_id: None,
                    label: None,
                    progress: None,
                    file_changes: None,
                }));
            }

            ProtocolEvent::AskUserQuestion { call_id, questions, .. } => {
                let confirmation = Self::build_ask_confirmation(call_id, questions);
                if let Ok(mut confs) = self.confirmations.write() {
                    confs.retain(|c| c.call_id != *call_id);
                    confs.push(confirmation);
                }

                let _ = self.event_tx.send(AgentStreamEvent::Ask(json!({
                    "session_id": self.conversation_id.clone(),
                    "request_id": call_id,
                    "questions": questions,
                })));

                debug!(
                    call_id,
                    "BackendProtocolSink: emitted AgentStreamEvent::Ask for AskUserQuestion"
                );
            }

            ProtocolEvent::PlanSubmitted {
                call_id,
                plan,
                plan_path,
                ..
            } => {
                let confirmation = Self::build_plan_confirmation(call_id, plan, plan_path.as_deref());
                if let Ok(mut confs) = self.confirmations.write() {
                    confs.retain(|c| c.call_id != *call_id);
                    confs.push(confirmation);
                }

                let mut payload = json!({
                    "session_id": self.conversation_id.clone(),
                    "request_id": call_id,
                    "plan": plan,
                });
                if let Some(path) = plan_path {
                    payload["plan_path"] = json!(path);
                }
                if self.event_tx.send(AgentStreamEvent::PlanApproval(payload)).is_err() {
                    debug!(call_id, "BackendProtocolSink: no receivers for PlanApproval event");
                }

                debug!(
                    call_id,
                    "BackendProtocolSink: emitted AgentStreamEvent::PlanApproval for PlanSubmitted"
                );
            }

            _ => {}
        }
        Ok(())
    }
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_owned();
    }
    let mut truncated: String = text.chars().take(max_chars).collect();
    truncated.push_str("...");
    truncated
}

#[cfg(test)]
mod tests {
    use super::*;
    use aion_protocol::events::ToolInfo;

    fn make_sink() -> (
        BackendProtocolSink,
        broadcast::Receiver<AgentStreamEvent>,
        Arc<RwLock<Vec<Confirmation>>>,
    ) {
        let (tx, rx) = broadcast::channel(16);
        let confs = Arc::new(RwLock::new(Vec::new()));
        let sink = BackendProtocolSink::new(tx, confs.clone(), "conv-test");
        (sink, rx, confs)
    }

    #[test]
    fn tool_request_emits_permission_event() {
        let (sink, mut rx, confs) = make_sink();
        let event = ProtocolEvent::ToolRequest {
            msg_id: "m1".into(),
            call_id: "c1".into(),
            tool: ToolInfo {
                name: "Write".into(),
                category: ToolCategory::Edit,
                args: json!({"path": "/tmp/test.txt"}),
                description: "Write file /tmp/test.txt".into(),
            },
        };

        sink.emit(&event).unwrap();

        let received = rx.try_recv().unwrap();
        match received {
            AgentStreamEvent::AcpPermission(AcpPermissionEventData::Confirmation(conf)) => {
                assert_eq!(conf.call_id, "c1");
                assert!(conf.options.len() >= 3);
            }
            other => panic!("Expected AcpPermission(Confirmation), got {:?}", other),
        }

        let stored = confs.read().unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].call_id, "c1");
    }

    #[test]
    fn tool_running_is_ignored() {
        let (sink, mut rx, _) = make_sink();
        let event = ProtocolEvent::ToolRunning {
            msg_id: "m1".into(),
            call_id: "c1".into(),
            tool_name: "Write".into(),
        };

        sink.emit(&event).unwrap();
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn tool_cancelled_removes_confirmation_and_emits_error() {
        let (sink, mut rx, confs) = make_sink();

        let req = ProtocolEvent::ToolRequest {
            msg_id: "m1".into(),
            call_id: "c1".into(),
            tool: ToolInfo {
                name: "Bash".into(),
                category: ToolCategory::Exec,
                args: json!({"command": "rm -rf /"}),
                description: "Execute: rm -rf /".into(),
            },
        };
        sink.emit(&req).unwrap();
        let _ = rx.try_recv().unwrap();

        assert_eq!(confs.read().unwrap().len(), 1);

        let cancel = ProtocolEvent::ToolCancelled {
            msg_id: "m1".into(),
            call_id: "c1".into(),
            reason: "User denied".into(),
        };
        sink.emit(&cancel).unwrap();

        let received = rx.try_recv().unwrap();
        match received {
            AgentStreamEvent::ToolCall(data) => {
                assert_eq!(data.call_id, "c1");
                assert_eq!(data.status, ToolCallStatus::Error);
            }
            other => panic!("Expected ToolCall error, got {:?}", other),
        }

        assert_eq!(confs.read().unwrap().len(), 0);
    }

    #[test]
    fn other_events_are_ignored() {
        let (sink, mut rx, _) = make_sink();
        let event = ProtocolEvent::StreamStart { msg_id: "m1".into() };

        sink.emit(&event).unwrap();

        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn no_panic_when_no_receivers() {
        let (tx, _) = broadcast::channel(16);
        let confs = Arc::new(RwLock::new(Vec::new()));
        let sink = BackendProtocolSink::new(tx, confs, "conv-test");
        let event = ProtocolEvent::ToolRequest {
            msg_id: "m1".into(),
            call_id: "c1".into(),
            tool: ToolInfo {
                name: "Read".into(),
                category: ToolCategory::Info,
                args: json!({}),
                description: "Read file".into(),
            },
        };
        sink.emit(&event).unwrap();
    }

    #[test]
    fn confirmation_has_three_options() {
        let conf =
            BackendProtocolSink::build_confirmation("c1", "Write", &ToolCategory::Edit, "Write file /tmp/test.txt");
        assert_eq!(conf.options.len(), 3);
        assert_eq!(conf.options[0].value, json!("proceed_once"));
        assert_eq!(conf.options[1].value, json!("proceed_always"));
        assert_eq!(conf.options[2].value, json!("cancel"));
    }

    #[test]
    fn cua_tool_confirmation_omits_always_option() {
        // REQ-052: plain names and aionrs' collision-prefixed names for the
        // built-in CUA tools must not offer "always allow".
        for tool_name in [
            "cua_get_api_reference",
            "cua_run_code",
            "cua_reset",
            "mcp__aionui-cua_cua_run_code",
        ] {
            let conf = BackendProtocolSink::build_confirmation("c1", tool_name, &ToolCategory::Mcp, "run code");
            let values: Vec<&serde_json::Value> = conf.options.iter().map(|option| &option.value).collect();
            assert_eq!(
                values,
                vec![&json!("proceed_once"), &json!("cancel")],
                "tool={tool_name} must only offer once/cancel"
            );
            assert_eq!(conf.action.as_deref(), Some(tool_name));
            assert_eq!(conf.command_type.as_deref(), Some("mcp"));
        }
        // A regular MCP tool keeps the always option.
        let conf = BackendProtocolSink::build_confirmation("c2", "web_search", &ToolCategory::Mcp, "search");
        assert!(
            conf.options
                .iter()
                .any(|option| option.value == json!("proceed_always"))
        );
    }

    fn ask_event(call_id: &str) -> ProtocolEvent {
        ProtocolEvent::AskUserQuestion {
            msg_id: "m1".into(),
            call_id: call_id.into(),
            questions: json!([
                {
                    "question": "Which database?",
                    "header": "DB",
                    "options": [{"label": "PostgreSQL"}, {"label": "SQLite"}],
                    "multiSelect": false
                },
                {
                    "question": "Free text question?",
                    "options": [],
                    "multiSelect": true
                }
            ]),
        }
    }

    #[test]
    fn ask_user_question_emits_ask_frame_and_recovery_confirmation() {
        let (sink, mut rx, confs) = make_sink();

        sink.emit(&ask_event("call_ask_1")).unwrap();

        // Exactly one event: the ask frame; no AcpPermission duplication.
        let received = rx.try_recv().expect("ask frame");
        match received {
            AgentStreamEvent::Ask(payload) => {
                assert_eq!(payload["session_id"], "conv-test");
                assert_eq!(payload["request_id"], "call_ask_1");
                assert_eq!(payload["questions"][0]["question"], "Which database?");
                assert_eq!(payload["questions"][1]["multiSelect"], true);
            }
            other => panic!("Expected AgentStreamEvent::Ask, got {:?}", other),
        }
        assert!(rx.try_recv().is_err(), "no second event may be emitted");

        let stored = confs.read().unwrap();
        assert_eq!(stored.len(), 1);
        let conf = &stored[0];
        assert_eq!(conf.id, "call_ask_1");
        assert_eq!(conf.call_id, "call_ask_1");
        assert_eq!(conf.title.as_deref(), Some("AskUserQuestion"));
        assert_eq!(conf.action.as_deref(), Some("AskUserQuestion"));
        assert_eq!(conf.description, "Which database?");
        assert_eq!(conf.command_type.as_deref(), Some("info"));
        let questions = conf.questions.as_ref().unwrap().as_array().unwrap();
        assert_eq!(questions.len(), 2);
        assert_eq!(questions[0]["question"], "Which database?");
        assert_eq!(conf.options.len(), 2);
        assert_eq!(conf.options[0].label, "PostgreSQL");
        assert_eq!(conf.options[0].value, json!("PostgreSQL"));
        assert_eq!(conf.options[1].label, "SQLite");
        assert_eq!(conf.options[1].value, json!("SQLite"));
    }

    #[test]
    fn ask_user_question_free_text_question_has_empty_fallback_options() {
        let (sink, _rx, confs) = make_sink();
        let event = ProtocolEvent::AskUserQuestion {
            msg_id: "m1".into(),
            call_id: "call_free".into(),
            questions: json!([{ "question": "Your name?", "multiSelect": false }]),
        };

        sink.emit(&event).unwrap();

        let stored = confs.read().unwrap();
        assert_eq!(stored.len(), 1);
        assert!(stored[0].options.is_empty());
        assert_eq!(stored[0].description, "Your name?");
        assert!(stored[0].questions.is_some());
    }

    #[test]
    fn ask_user_question_twice_for_same_call_id_replaces_confirmation() {
        let (sink, _rx, confs) = make_sink();
        sink.emit(&ask_event("call_dup")).unwrap();
        sink.emit(&ask_event("call_dup")).unwrap();
        assert_eq!(confs.read().unwrap().len(), 1);
    }

    #[test]
    fn tool_cancelled_clears_pending_ask_confirmation() {
        let (sink, _rx, confs) = make_sink();
        sink.emit(&ask_event("call_ask_cancel")).unwrap();
        assert_eq!(confs.read().unwrap().len(), 1);

        sink.emit(&ProtocolEvent::ToolCancelled {
            msg_id: "m1".into(),
            call_id: "call_ask_cancel".into(),
            reason: "cancelled".into(),
        })
        .unwrap();

        assert!(confs.read().unwrap().is_empty());
    }

    // ── REQ-048: plan approval ───────────────────────────────────────────

    fn plan_submitted_event(call_id: &str, plan_path: Option<&str>) -> ProtocolEvent {
        ProtocolEvent::PlanSubmitted {
            msg_id: "m1".into(),
            call_id: call_id.into(),
            plan: "# Implementation plan\n- step 1\n- step 2".into(),
            plan_path: plan_path.map(str::to_owned),
        }
    }

    #[test]
    fn plan_submitted_emits_plan_approval_frame_and_recovery_confirmation() {
        let (sink, mut rx, confs) = make_sink();

        sink.emit(&plan_submitted_event("plan_1", Some("/plan.md"))).unwrap();

        let received = rx.try_recv().expect("plan_approval frame");
        match received {
            AgentStreamEvent::PlanApproval(payload) => {
                assert_eq!(payload["session_id"], "conv-test");
                assert_eq!(payload["request_id"], "plan_1");
                assert_eq!(payload["plan"], "# Implementation plan\n- step 1\n- step 2");
                assert_eq!(payload["plan_path"], "/plan.md");
            }
            other => panic!("Expected AgentStreamEvent::PlanApproval, got {other:?}"),
        }
        assert!(rx.try_recv().is_err(), "no second event may be emitted");

        let stored = confs.read().unwrap();
        assert_eq!(stored.len(), 1);
        let conf = &stored[0];
        assert_eq!(conf.id, "plan_1");
        assert_eq!(conf.call_id, "plan_1");
        assert_eq!(conf.title.as_deref(), Some("ExitPlanMode"));
        assert_eq!(conf.action.as_deref(), Some("PlanApproval"));
        assert_eq!(conf.description, "# Implementation plan");
        assert_eq!(conf.command_type.as_deref(), Some("info"));
        assert!(conf.questions.is_none());
        let plan = conf.plan.as_ref().expect("plan payload must be present");
        assert_eq!(plan["plan"], "# Implementation plan\n- step 1\n- step 2");
        assert_eq!(plan["plan_path"], "/plan.md");
        assert_eq!(conf.options.len(), 2);
        assert_eq!(conf.options[0].value, json!("approve"));
        assert_eq!(conf.options[1].value, json!("reject"));
    }

    #[test]
    fn plan_submitted_without_plan_path_omits_plan_path() {
        let (sink, mut rx, confs) = make_sink();

        sink.emit(&plan_submitted_event("plan_no_path", None)).unwrap();

        match rx.try_recv().expect("plan_approval frame") {
            AgentStreamEvent::PlanApproval(payload) => {
                assert!(
                    payload.get("plan_path").is_none(),
                    "plan_path must be absent, got {payload}"
                );
            }
            other => panic!("Expected PlanApproval, got {other:?}"),
        }
        let stored = confs.read().unwrap();
        let plan = stored[0].plan.as_ref().unwrap();
        assert!(plan.get("plan_path").is_none());
        assert_eq!(plan["plan"], "# Implementation plan\n- step 1\n- step 2");
    }

    #[test]
    fn plan_submitted_twice_for_same_call_id_replaces_confirmation() {
        let (sink, _rx, confs) = make_sink();
        sink.emit(&plan_submitted_event("plan_dup", None)).unwrap();
        sink.emit(&plan_submitted_event("plan_dup", None)).unwrap();
        assert_eq!(confs.read().unwrap().len(), 1);
    }

    #[test]
    fn plan_submitted_empty_plan_has_empty_description() {
        let (sink, _rx, confs) = make_sink();
        sink.emit(&ProtocolEvent::PlanSubmitted {
            msg_id: "m1".into(),
            call_id: "plan_empty".into(),
            plan: "   \n\n".into(),
            plan_path: None,
        })
        .unwrap();
        assert_eq!(confs.read().unwrap()[0].description, "");
    }
}
