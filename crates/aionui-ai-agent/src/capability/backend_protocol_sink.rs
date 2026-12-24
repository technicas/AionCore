use std::sync::{Arc, RwLock};

use aion_protocol::elicitation::{ElicitationManager, ElicitationOutcome};
use aion_protocol::events::{ProtocolEvent, ToolCategory};
use aion_protocol::writer::ProtocolEmitter;
use aionui_common::constants::{
    MAX_ELICITATION_MESSAGE_CHARS, MAX_ELICITATION_SCHEMA_BYTES, MAX_ELICITATION_SERVER_CHARS, is_cua_tool_name,
};
use aionui_common::{Confirmation, ConfirmationOption, generate_id};
use serde_json::{Value, json};
use tokio::sync::broadcast;
use tracing::{debug, info, warn};

use crate::protocol::events::{
    AcpPermissionEventData, AgentStreamEvent, ConfirmationRemovedData, PermissionResolvedEventData, ToolCallEventData,
    ToolCallStatus,
};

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
    /// REQ-052 Phase B: the same manager the EmitterElicitationHandler awaits,
    /// used to auto-decline oversized elicitation schemas (a protocol sink
    /// alone cannot otherwise answer a request it refuses to surface).
    elicitation_manager: Option<Arc<ElicitationManager>>,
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
            elicitation_manager: None,
        }
    }

    /// Wire the shared elicitation manager so an oversized request can be
    /// auto-declined instead of left pending (REQ-052 Phase B).
    pub fn with_elicitation_manager(mut self, elicitation_manager: Arc<ElicitationManager>) -> Self {
        self.elicitation_manager = Some(elicitation_manager);
        self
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
            elicitation: None,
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
            elicitation: None,
        }
    }

    /// Build the recovery `Confirmation` for an MCP elicitation request
    /// (REQ-052 Phase B). `id == call_id == request_id` matches the Ask/Plan
    /// contract so `/confirmations` recovery, `confirmation.remove` and the
    /// turn-activity block all key on the same id. `options` is empty: the
    /// elicitation card renders its own accept/decline/cancel actions.
    fn build_elicitation_confirmation(
        request_id: &str,
        server: &str,
        message: &str,
        requested_schema: &Value,
    ) -> Confirmation {
        Confirmation {
            id: request_id.to_owned(),
            call_id: request_id.to_owned(),
            title: Some("Elicitation".to_owned()),
            action: Some("Elicitation".to_owned()),
            description: truncate_chars(message, 200),
            questions: None,
            plan: None,
            elicitation: Some(json!({
                "server": server,
                "message": message,
                "requested_schema": requested_schema,
            })),
            command_type: Some("info".to_owned()),
            options: Vec::new(),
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
            elicitation: None,
        }
    }
}

impl ProtocolEmitter for BackendProtocolSink {
    fn emit(&self, event: &ProtocolEvent) -> std::io::Result<()> {
        match event {
            ProtocolEvent::ToolRequest { call_id, tool, .. } => {
                if call_id.trim().is_empty() {
                    warn!(
                        conversation_id = %self.conversation_id,
                        tool_name = %tool.name,
                        "BackendProtocolSink: empty call_id approval request rejected"
                    );
                    return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, "empty call_id"));
                }

                // Detection and push happen under the same write lock so two
                // concurrent requests with the same call_id cannot both add a
                // confirmation; the first card wins.
                let duplicate =
                    {
                        let Ok(mut confs) = self.confirmations.write() else {
                            warn!(
                                conversation_id = %self.conversation_id,
                                call_id,
                                "BackendProtocolSink: confirmation lock poisoned; request rejected"
                            );
                            return Err(std::io::Error::other("confirmation lock poisoned"));
                        };
                        if confs.iter().any(|c| c.call_id == *call_id) {
                            true
                        } else {
                            let confirmation =
                                Self::build_confirmation(call_id, &tool.name, &tool.category, &tool.description);
                            confs.push(confirmation.clone());
                            let _ = self.event_tx.send(AgentStreamEvent::AcpPermission(
                                AcpPermissionEventData::Confirmation(confirmation),
                            ));
                            false
                        }
                    };

                if duplicate {
                    warn!(
                        conversation_id = %self.conversation_id,
                        call_id,
                        tool_name = %tool.name,
                        "BackendProtocolSink: duplicate call_id approval request ignored"
                    );
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::AlreadyExists,
                        format!("duplicate pending approval for call_id '{call_id}'"),
                    ));
                }

                debug!(
                    call_id,
                    tool_name = %tool.name,
                    "BackendProtocolSink: emitted AcpPermission(Confirmation) event"
                );
            }

            ProtocolEvent::ToolCancelled { call_id, reason, .. } => {
                let mut removed: Vec<ConfirmationRemovedData> = Vec::new();
                if let Ok(mut confs) = self.confirmations.write() {
                    confs.retain(|c| {
                        if c.call_id == *call_id {
                            // Ask / plan / elicitation cards are removed by
                            // their own `*Resolved` events; only ordinary tool
                            // permissions need the generic removal broadcast.
                            let is_plain = c.questions.is_none()
                                && c.plan.is_none()
                                && c.elicitation.is_none()
                                && !matches!(
                                    c.action.as_deref(),
                                    Some("AskUserQuestion" | "PlanApproval" | "Elicitation")
                                );
                            if is_plain {
                                removed.push(ConfirmationRemovedData {
                                    id: c.id.clone(),
                                    call_id: c.call_id.clone(),
                                });
                            }
                            false
                        } else {
                            true
                        }
                    });
                }
                for data in removed {
                    // The cancelled plain permission has no user allow/deny
                    // decision: resolve its TurnActivity block as cancelled
                    // (`Unknown` → stopped) right after the card removal.
                    let request_id = data.activity_request_id().to_owned();
                    let _ = self.event_tx.send(AgentStreamEvent::ConfirmationRemoved(data));
                    let _ = self
                        .event_tx
                        .send(AgentStreamEvent::PermissionResolved(PermissionResolvedEventData {
                            request_id,
                            decision: aionui_session::ResolutionDecision::Unknown,
                        }));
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

            ProtocolEvent::ElicitationRequest {
                request_id,
                server,
                message,
                requested_schema,
            } => {
                // REQ-052 Phase B: bounded passthrough of untrusted MCP server
                // text. Missing/null schemas normalize to an empty object.
                let requested_schema = if requested_schema.is_null() {
                    json!({})
                } else {
                    requested_schema.clone()
                };
                let schema_bytes = serde_json::to_string(&requested_schema)
                    .map(|raw| raw.len())
                    .unwrap_or(usize::MAX);
                if schema_bytes > MAX_ELICITATION_SCHEMA_BYTES {
                    warn!(
                        conversation_id = %self.conversation_id,
                        request_id = %request_id,
                        server = %truncate_to_limit_chars(server, MAX_ELICITATION_SERVER_CHARS),
                        schema_bytes,
                        limit = MAX_ELICITATION_SCHEMA_BYTES,
                        "BackendProtocolSink: auto-declining elicitation with oversized requested_schema"
                    );
                    match self.elicitation_manager.as_ref() {
                        Some(manager) => {
                            if !manager.answer(request_id, ElicitationOutcome::decline()) {
                                debug!(
                                    request_id = %request_id,
                                    "BackendProtocolSink: oversized elicitation was already resolved"
                                );
                            }
                        }
                        None => {
                            warn!(
                                request_id = %request_id,
                                "BackendProtocolSink: no elicitation manager wired to decline oversized request"
                            );
                        }
                    }
                    return Ok(());
                }
                let server = truncate_to_limit_chars(server, MAX_ELICITATION_SERVER_CHARS);
                let message = truncate_to_limit_chars(message, MAX_ELICITATION_MESSAGE_CHARS);
                let confirmation =
                    Self::build_elicitation_confirmation(request_id, &server, &message, &requested_schema);
                if let Ok(mut confs) = self.confirmations.write() {
                    confs.retain(|c| c.call_id != *request_id);
                    confs.push(confirmation);
                }
                let payload = json!({
                    "session_id": self.conversation_id.clone(),
                    "request_id": request_id,
                    "server": server,
                    "message": message,
                    "requested_schema": requested_schema,
                });
                if self.event_tx.send(AgentStreamEvent::Elicitation(payload)).is_err() {
                    debug!(request_id = %request_id, "BackendProtocolSink: no receivers for Elicitation event");
                }
                info!(
                    conversation_id = %self.conversation_id,
                    request_id = %request_id,
                    server = %server,
                    message_chars = message.chars().count(),
                    schema_bytes,
                    "BackendProtocolSink: emitted elicitation request"
                );
            }

            ProtocolEvent::HookEvent {
                event,
                hook,
                action,
                level,
                tool,
            } => {
                // REQ-050 phase 1: log-only observability (metadata only);
                // no AgentStreamEvent frame and no confirmation change.
                let tool = tool.as_deref().unwrap_or("");
                if matches!(level, aion_protocol::events::HookEventLevel::Warn) {
                    warn!(
                        target: "aionui_ai_agent::hooks",
                        conversation_id = %self.conversation_id,
                        event = %event,
                        hook = %hook,
                        action = %action,
                        level = %level,
                        tool = %tool,
                        "aionrs hook invocation"
                    );
                } else {
                    info!(
                        target: "aionui_ai_agent::hooks",
                        conversation_id = %self.conversation_id,
                        event = %event,
                        hook = %hook,
                        action = %action,
                        level = %level,
                        tool = %tool,
                        "aionrs hook invocation"
                    );
                }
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

/// Truncate to AT MOST `max_chars` characters (the ellipsis is inside the
/// budget), used for the bounded elicitation message/server fields.
fn truncate_to_limit_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_owned();
    }
    if max_chars == 0 {
        return String::new();
    }
    let mut truncated: String = text.chars().take(max_chars - 1).collect();
    truncated.push('…');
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

        let first = rx.try_recv().unwrap();
        match first {
            AgentStreamEvent::ConfirmationRemoved(data) => {
                assert_eq!(data.call_id, "c1");
                assert!(!data.id.is_empty(), "confirmation id must be carried");
            }
            other => panic!("Expected ConfirmationRemoved first, got {:?}", other),
        }

        let resolved = rx.try_recv().unwrap();
        match resolved {
            AgentStreamEvent::PermissionResolved(data) => {
                assert_eq!(data.request_id, "c1");
                assert_eq!(data.decision, aionui_session::ResolutionDecision::Unknown);
            }
            other => panic!("Expected PermissionResolved(Unknown) after removal, got {:?}", other),
        }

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

    fn tool_request_event(call_id: &str) -> ProtocolEvent {
        ProtocolEvent::ToolRequest {
            msg_id: "m1".into(),
            call_id: call_id.into(),
            tool: ToolInfo {
                name: "Write".into(),
                category: ToolCategory::Edit,
                args: json!({"path": "/tmp/test.txt"}),
                description: "Write file /tmp/test.txt".into(),
            },
        }
    }

    #[test]
    fn tool_cancelled_without_pending_confirmation_emits_no_removed() {
        let (sink, mut rx, confs) = make_sink();
        let cancel = ProtocolEvent::ToolCancelled {
            msg_id: "m1".into(),
            call_id: "nope".into(),
            reason: "User denied".into(),
        };
        sink.emit(&cancel).unwrap();

        let received = rx.try_recv().unwrap();
        assert!(
            matches!(&received, AgentStreamEvent::ToolCall(data) if data.call_id == "nope"),
            "only the cancelled tool card is emitted without a pending confirmation: {received:?}"
        );
        assert!(
            rx.try_recv().is_err(),
            "no ConfirmationRemoved without a stored confirmation"
        );
        assert!(confs.read().unwrap().is_empty());
    }

    #[test]
    fn tool_cancelled_after_confirm_removal_emits_no_removed() {
        let (sink, mut rx, confs) = make_sink();
        sink.emit(&tool_request_event("c1")).unwrap();
        let _ = rx.try_recv().unwrap();
        // Mimic `agent.confirm`: the confirmation is removed before a later
        // ToolCancelled reaches the sink.
        confs.write().unwrap().retain(|c| c.call_id != "c1");

        let cancel = ProtocolEvent::ToolCancelled {
            msg_id: "m1".into(),
            call_id: "c1".into(),
            reason: "User denied".into(),
        };
        sink.emit(&cancel).unwrap();

        let received = rx.try_recv().unwrap();
        assert!(
            matches!(received, AgentStreamEvent::ToolCall(_)),
            "a confirmation already removed by confirm must not emit ConfirmationRemoved or PermissionResolved: {received:?}"
        );
        assert!(
            rx.try_recv().is_err(),
            "no PermissionResolved(Unknown) for a confirmation already removed by confirm"
        );
    }

    #[test]
    fn duplicate_call_id_is_rejected_and_keeps_first_confirmation() {
        let (sink, mut rx, confs) = make_sink();
        sink.emit(&tool_request_event("dup-1")).unwrap();
        let first = rx.try_recv().unwrap();
        let first_id = match first {
            AgentStreamEvent::AcpPermission(AcpPermissionEventData::Confirmation(conf)) => conf.id,
            other => panic!("expected first AcpPermission, got {other:?}"),
        };

        let error = sink
            .emit(&tool_request_event("dup-1"))
            .expect_err("duplicate call_id must be rejected");
        assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
        assert!(
            rx.try_recv().is_err(),
            "a duplicate request must not push a second permission card"
        );
        let stored = confs.read().unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].id, first_id);
        assert_eq!(stored[0].call_id, "dup-1");
    }

    #[test]
    fn empty_call_id_is_rejected_with_invalid_input() {
        let (sink, mut rx, confs) = make_sink();
        let error = sink
            .emit(&tool_request_event(""))
            .expect_err("empty call_id must be rejected");
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        assert!(rx.try_recv().is_err(), "no permission card for an empty call_id");
        assert!(confs.read().unwrap().is_empty());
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
        let (sink, mut rx, confs) = make_sink();
        sink.emit(&ask_event("call_ask_cancel")).unwrap();
        assert_eq!(confs.read().unwrap().len(), 1);
        let _ = rx.try_recv().unwrap();

        sink.emit(&ProtocolEvent::ToolCancelled {
            msg_id: "m1".into(),
            call_id: "call_ask_cancel".into(),
            reason: "cancelled".into(),
        })
        .unwrap();

        assert!(confs.read().unwrap().is_empty());
        let event = rx.try_recv().unwrap();
        assert!(
            matches!(event, AgentStreamEvent::ToolCall(_)),
            "ask confirmations are removed by *Resolved, never ConfirmationRemoved or PermissionResolved: {event:?}"
        );
        assert!(
            rx.try_recv().is_err(),
            "no ConfirmationRemoved or PermissionResolved for an ask confirmation"
        );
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

    // ── REQ-052 Phase B: MCP elicitation requests ──────────────────────

    struct ElicitationSinkRig {
        sink: BackendProtocolSink,
        rx: broadcast::Receiver<AgentStreamEvent>,
        confs: Arc<RwLock<Vec<Confirmation>>>,
        manager: Arc<ElicitationManager>,
    }

    fn make_sink_with_elicitation() -> ElicitationSinkRig {
        let (tx, rx) = broadcast::channel(16);
        let confs = Arc::new(RwLock::new(Vec::new()));
        let manager = Arc::new(ElicitationManager::new());
        let sink =
            BackendProtocolSink::new(tx, confs.clone(), "conv-test").with_elicitation_manager(Arc::clone(&manager));
        ElicitationSinkRig {
            sink,
            rx,
            confs,
            manager,
        }
    }

    fn elicitation_event(request_id: &str, message: &str, schema: Value) -> ProtocolEvent {
        ProtocolEvent::ElicitationRequest {
            request_id: request_id.to_owned(),
            server: "aionui-cua".to_owned(),
            message: message.to_owned(),
            requested_schema: schema,
        }
    }

    #[test]
    fn elicitation_request_emits_frame_and_matching_confirmation() {
        let ElicitationSinkRig {
            sink,
            mut rx,
            confs,
            manager: _,
        } = make_sink_with_elicitation();
        let schema = json!({
            "type": "object",
            "properties": { "allow": { "type": "boolean" } },
            "required": ["allow"]
        });
        sink.emit(&elicitation_event("elicit-1", "Allow desktop control?", schema.clone()))
            .unwrap();

        let event = rx.try_recv().expect("Elicitation event");
        match event {
            AgentStreamEvent::Elicitation(payload) => {
                assert_eq!(payload["session_id"], "conv-test");
                assert_eq!(payload["request_id"], "elicit-1");
                assert_eq!(payload["server"], "aionui-cua");
                assert_eq!(payload["message"], "Allow desktop control?");
                assert_eq!(payload["requested_schema"], schema);
            }
            other => panic!("expected Elicitation, got {other:?}"),
        }

        let stored = confs.read().unwrap();
        assert_eq!(stored.len(), 1, "one recovery confirmation");
        let conf = &stored[0];
        assert_eq!(conf.id, "elicit-1");
        assert_eq!(conf.call_id, "elicit-1");
        assert_eq!(conf.action.as_deref(), Some("Elicitation"));
        assert!(conf.options.is_empty(), "elicitation card renders its own actions");
        assert!(conf.questions.is_none());
        assert!(conf.plan.is_none());
        let elicitation = conf.elicitation.as_ref().expect("confirmation.elicitation payload");
        assert_eq!(elicitation["server"], "aionui-cua");
        assert_eq!(elicitation["message"], "Allow desktop control?");
        assert_eq!(elicitation["requested_schema"], schema);

        // Wire shape: optionals omitted, never null; elicitation carried.
        let serialized = serde_json::to_value(conf).unwrap();
        assert!(serialized.get("questions").is_none());
        assert!(serialized.get("plan").is_none());
        assert_eq!(serialized["elicitation"]["server"], "aionui-cua");
        assert!(!serde_json::to_string(conf).unwrap().contains("null"));
    }

    #[test]
    fn elicitation_duplicate_request_id_replaces_confirmation() {
        let ElicitationSinkRig {
            sink,
            mut rx,
            confs,
            manager: _,
        } = make_sink_with_elicitation();
        sink.emit(&elicitation_event("elicit-dup", "first", json!({}))).unwrap();
        let _ = rx.try_recv().unwrap();
        sink.emit(&elicitation_event("elicit-dup", "second", json!({})))
            .unwrap();
        let _ = rx.try_recv().unwrap();
        let stored = confs.read().unwrap();
        assert_eq!(stored.len(), 1, "same request_id replaces the prior confirmation");
        assert_eq!(stored[0].elicitation.as_ref().unwrap()["message"], "second");
    }

    #[test]
    fn elicitation_null_schema_normalizes_to_empty_object() {
        let ElicitationSinkRig {
            sink,
            mut rx,
            confs,
            manager: _,
        } = make_sink_with_elicitation();
        sink.emit(&elicitation_event("elicit-null", "hi", Value::Null)).unwrap();
        let AgentStreamEvent::Elicitation(payload) = rx.try_recv().unwrap() else {
            panic!("expected Elicitation");
        };
        assert_eq!(payload["requested_schema"], json!({}));
        assert_eq!(
            confs.read().unwrap()[0].elicitation.as_ref().unwrap()["requested_schema"],
            json!({})
        );
    }

    #[test]
    fn elicitation_message_and_server_are_bounded() {
        let ElicitationSinkRig {
            sink,
            mut rx,
            confs,
            manager: _,
        } = make_sink_with_elicitation();
        let long_message = "m".repeat(MAX_ELICITATION_MESSAGE_CHARS + 500);
        let mut event = elicitation_event("elicit-long", &long_message, json!({}));
        if let ProtocolEvent::ElicitationRequest { server, .. } = &mut event {
            *server = "s".repeat(MAX_ELICITATION_SERVER_CHARS + 50);
        }
        sink.emit(&event).unwrap();
        let AgentStreamEvent::Elicitation(payload) = rx.try_recv().unwrap() else {
            panic!("expected Elicitation");
        };
        let message = payload["message"].as_str().unwrap();
        assert_eq!(message.chars().count(), MAX_ELICITATION_MESSAGE_CHARS);
        assert!(message.ends_with('…'));
        let server = payload["server"].as_str().unwrap();
        assert_eq!(server.chars().count(), MAX_ELICITATION_SERVER_CHARS);
        assert!(server.ends_with('…'));
        let conf = &confs.read().unwrap()[0];
        assert_eq!(
            conf.elicitation.as_ref().unwrap()["message"]
                .as_str()
                .unwrap()
                .chars()
                .count(),
            MAX_ELICITATION_MESSAGE_CHARS
        );
    }

    #[tokio::test]
    async fn oversized_elicitation_schema_is_auto_declined_and_not_surfaced() {
        let ElicitationSinkRig {
            sink,
            mut rx,
            confs,
            manager,
        } = make_sink_with_elicitation();
        let (request_id, outcome_rx) = manager.request_outcome();
        let mut huge = String::with_capacity(MAX_ELICITATION_SCHEMA_BYTES + 64);
        huge.push_str("{\"type\":\"object\",\"description\":\"");
        huge.push_str(&"x".repeat(MAX_ELICITATION_SCHEMA_BYTES));
        huge.push_str("\"}");
        let schema: Value = serde_json::from_str(&huge).unwrap();
        sink.emit(&elicitation_event(&request_id, "too big", schema)).unwrap();

        assert!(rx.try_recv().is_err(), "oversized request must not reach the UI");
        assert!(
            confs.read().unwrap().is_empty(),
            "no recovery card for a declined request"
        );
        assert_eq!(outcome_rx.await.unwrap(), ElicitationOutcome::decline());
    }

    // -- REQ-050: HookEvent defensive branch --------------------------------

    fn capture_logs(max_level: tracing::Level, f: impl FnOnce()) -> String {
        use std::io::Write;
        use tracing_subscriber::fmt;

        #[derive(Clone)]
        struct SharedBuf(Arc<std::sync::Mutex<Vec<u8>>>);

        impl Write for SharedBuf {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let buffer = Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
        let make_writer = {
            let buffer = Arc::clone(&buffer);
            move || SharedBuf(Arc::clone(&buffer))
        };
        let _second_dispatch = tracing::Dispatch::new(
            fmt::Subscriber::builder()
                .with_max_level(tracing::Level::TRACE)
                .with_writer(std::io::sink)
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
    fn hook_event_logs_metadata_without_frames_or_confirmation_changes() {
        use aion_protocol::events::{HookEventAction, HookEventLevel};

        let (sink, mut rx, confs) = make_sink();
        let events = [
            ProtocolEvent::HookEvent {
                event: "pre_tool_use".into(),
                hook: "gate".into(),
                action: HookEventAction::Blocked,
                level: HookEventLevel::Warn,
                tool: Some("Write".into()),
            },
            ProtocolEvent::HookEvent {
                event: "post_tool_use".into(),
                hook: "fmt".into(),
                action: HookEventAction::Ran,
                level: HookEventLevel::Info,
                tool: None,
            },
        ];
        let captured = capture_logs(tracing::Level::INFO, || {
            for event in &events {
                sink.emit(event).expect("hook event emit returns Ok");
            }
        });

        assert!(
            rx.try_recv().is_err(),
            "HookEvent must not emit any AgentStreamEvent frame"
        );
        assert!(confs.read().unwrap().is_empty(), "no confirmation is created");
        assert!(captured.contains("aionrs hook invocation"), "{captured}");
        assert!(captured.contains("conversation_id=conv-test"), "{captured}");
        assert!(captured.contains("event=pre_tool_use"), "{captured}");
        assert!(captured.contains("hook=gate"), "{captured}");
        assert!(captured.contains("action=blocked"), "{captured}");
        assert!(captured.contains("level=warn"), "{captured}");
        assert!(captured.contains("tool=Write"), "{captured}");
        assert!(captured.contains("event=post_tool_use"), "{captured}");
        assert!(captured.contains("action=ran"), "{captured}");
    }
}
