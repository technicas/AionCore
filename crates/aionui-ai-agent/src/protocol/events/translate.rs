use agent_client_protocol::schema::v1::{
    AvailableCommandsUpdate, ContentBlock, PermissionOption, PermissionOptionKind as SdkPermissionOptionKind,
    RequestPermissionRequest, SessionNotification, SessionUpdate, ToolCallContent as SdkToolCallContent,
    ToolCallLocation as SdkToolCallLocation, ToolCallStatus as SdkToolCallStatus, ToolCallUpdate as SdkToolCallUpdate,
    ToolKind as SdkToolKind,
};
use tracing::debug;

use super::permission::{
    AcpPermissionEventData, AcpPermissionOptionData, AcpPermissionOptionKind, AcpPermissionRequestData,
    AcpPermissionToolCall,
};
use super::session_updates::{AvailableCommandsEventData, PlanEventData, ThinkingEventData};
use super::tool_call::{
    AcpToolCallContentItem, AcpToolCallEventData, AcpToolCallKind, AcpToolCallLocationItem,
    AcpToolCallSessionUpdateKind, AcpToolCallStatus, AcpToolCallTextBlock, AcpToolCallTextBlockType,
    AcpToolCallUpdateData,
};
use super::{AgentStreamEvent, TextEventData};

/// Build the catalog event for an `available_commands_update`.
///
/// An empty update is ignored: some agents emit one before their catalog is
/// ready, and forwarding it would clear a catalog the user already sees.
fn available_commands_event(update: &AvailableCommandsUpdate) -> Option<AgentStreamEvent> {
    if update.available_commands.is_empty() {
        return None;
    }
    Some(AgentStreamEvent::AvailableCommands(AvailableCommandsEventData {
        commands: update.available_commands.clone(),
    }))
}

/// Convert an SDK [`SessionNotification`] into zero or more [`AgentStreamEvent`]s.
///
/// Test-only convenience wrapper for one-off notifications. Production paths
/// keep per-session state through
/// [`session_notification_to_events_with_todo_ids`].
#[cfg(test)]
pub(crate) fn session_notification_to_events(notif: &SessionNotification) -> Vec<AgentStreamEvent> {
    let mut todo_tool_call_ids = TodoToolCallIds::new();
    session_notification_to_events_with_todo_ids(notif, &mut todo_tool_call_ids, None)
}

/// Tool-call ids already translated into a plan snapshot. Kept by the caller
/// across a session's notifications: the tool call itself must not reach the
/// tool stream, and neither must its later updates/tool_result.
pub(crate) type TodoToolCallIds = std::collections::HashSet<String>;

pub(crate) fn session_notification_to_events_with_todo_ids(
    notif: &SessionNotification,
    todo_tool_call_ids: &mut TodoToolCallIds,
    images: Option<&crate::tool_images::ToolImageStore>,
) -> Vec<AgentStreamEvent> {
    let session_id = notif.session_id.to_string();
    let mut events = Vec::new();

    match &notif.update {
        SessionUpdate::AgentMessageChunk(chunk) => {
            if let ContentBlock::Text(text) = &chunk.content {
                events.push(AgentStreamEvent::Text(TextEventData {
                    content: text.text.clone(),
                }));
            }
        }

        SessionUpdate::AgentThoughtChunk(chunk) => {
            if let ContentBlock::Text(text) = &chunk.content {
                events.push(AgentStreamEvent::Thinking(ThinkingEventData {
                    content: text.text.clone(),
                    subject: None,
                    duration: None,
                    status: Some("in_progress".into()),
                }));
            }
        }

        SessionUpdate::UserMessageChunk(_chunk) => {}

        SessionUpdate::ToolCall(tc) => {
            let tool_call_id = tc.tool_call_id.to_string();
            // #4266: an ACP agent's todo tool (Kimi `SetTodoList`, claude-style
            // `TodoWrite`) is a plan SNAPSHOT, not a tool step. Render it as a
            // plan and remember the id so its updates never resurrect a tool
            // card. A malformed payload falls through to the ordinary tool path.
            if let Some(entries) = todo_plan_entries(&tc.title, tc.raw_input.as_ref()) {
                todo_tool_call_ids.insert(tool_call_id);
                events.push(AgentStreamEvent::Plan(PlanEventData {
                    session_id: Some(session_id),
                    entries,
                }));
            } else {
                let (content, image) = map_tool_call_content(&tc.content, images);
                events.push(AgentStreamEvent::AcpToolCall(AcpToolCallEventData {
                    session_id,
                    update: AcpToolCallUpdateData {
                        session_update: AcpToolCallSessionUpdateKind::ToolCall,
                        tool_call_id,
                        status: Some(map_sdk_tool_status(&tc.status)),
                        title: Some(tc.title.clone()),
                        kind: Some(map_sdk_tool_kind(&tc.kind)),
                        raw_input: tc.raw_input.clone(),
                        raw_output: image,
                        content,
                        locations: map_tool_call_locations(&tc.locations),
                    },
                    meta: tc.meta.clone(),
                }));
            }
        }

        SessionUpdate::ToolCallUpdate(tcu) => {
            let tool_call_id = tcu.tool_call_id.to_string();
            // Updates for a call that already became a plan snapshot (including
            // the paired tool_result) must not create a trailing tool entry.
            if todo_tool_call_ids.contains(&tool_call_id) {
                return events;
            }
            let raw_input = tcu.fields.raw_input.as_ref();
            let title = tcu.fields.title.as_deref().unwrap_or("");
            if let Some(entries) = todo_plan_entries(title, raw_input) {
                todo_tool_call_ids.insert(tool_call_id);
                events.push(AgentStreamEvent::Plan(PlanEventData {
                    session_id: Some(session_id),
                    entries,
                }));
                return events;
            }
            let (content, image) = tcu
                .fields
                .content
                .as_ref()
                .map(|content| map_tool_call_content(content, images))
                .unwrap_or((None, None));
            let mut raw_output = sanitize_raw_output(tcu.fields.raw_output.clone());
            if let Some(image) = image {
                let obj = raw_output.get_or_insert_with(|| serde_json::json!({}));
                if let Some(map) = obj.as_object_mut() {
                    map.insert("image".to_string(), image);
                }
            }
            let status = normalize_tool_status(tcu.fields.status.as_ref(), raw_output.as_ref());
            normalize_raw_output_status(&mut raw_output, status.as_ref());

            events.push(AgentStreamEvent::AcpToolCall(AcpToolCallEventData {
                session_id,
                update: AcpToolCallUpdateData {
                    session_update: AcpToolCallSessionUpdateKind::ToolCallUpdate,
                    tool_call_id,
                    status,
                    title: tcu.fields.title.clone(),
                    kind: tcu.fields.kind.as_ref().map(map_sdk_tool_kind),
                    raw_input: tcu.fields.raw_input.clone(),
                    raw_output,
                    content,
                    locations: tcu
                        .fields
                        .locations
                        .as_ref()
                        .and_then(|locations| map_tool_call_locations(locations)),
                },
                meta: tcu.meta.clone(),
            }));
        }

        SessionUpdate::Plan(plan) => {
            let entries: Vec<serde_json::Value> = plan
                .entries
                .iter()
                .map(|e| serde_json::to_value(e).unwrap_or_default())
                .collect();

            events.push(AgentStreamEvent::Plan(PlanEventData {
                session_id: Some(session_id),
                entries,
            }));
        }

        SessionUpdate::AvailableCommandsUpdate(update) => {
            if let Some(event) = available_commands_event(update) {
                events.push(event);
            }
        }

        SessionUpdate::CurrentModeUpdate(update) => {
            events.push(AgentStreamEvent::AcpModeInfo(
                serde_json::to_value(update).unwrap_or_default(),
            ));
        }

        SessionUpdate::ConfigOptionUpdate(update) => {
            events.push(AgentStreamEvent::AcpConfigOption(
                serde_json::to_value(update).unwrap_or_default(),
            ));
        }

        SessionUpdate::SessionInfoUpdate(update) => {
            events.push(AgentStreamEvent::AcpSessionInfo(
                serde_json::to_value(update).unwrap_or_default(),
            ));
        }

        SessionUpdate::UsageUpdate(update) => {
            events.push(AgentStreamEvent::AcpContextUsage(
                serde_json::to_value(update).unwrap_or_default(),
            ));
        }
        _ => {
            debug!("Unknown SessionUpdate variant received, skipping");
        }
    }

    events
}

pub(crate) fn permission_request_to_event_data(request: &RequestPermissionRequest) -> AcpPermissionEventData {
    AcpPermissionEventData::Request(AcpPermissionRequestData {
        session_id: request.session_id.to_string(),
        tool_call: map_permission_tool_call(&request.tool_call),
        options: request.options.iter().map(map_permission_option).collect(),
        meta: request.meta.clone(),
    })
}

/// Plan entries for a todo tool call, or `None` when the call is not a todo tool.
///
/// The primary signal is `rawInput.todos` (an array of objects carrying
/// `title`/`content` and `status`) — the shape of Kimi's native `SetTodoList`
/// and claude's `TodoWrite`. Without a payload, a title that names a todo tool is
/// still recognized (robust fallback) and yields an empty snapshot.
///
/// NOTE: no real ACP frame for these agents is captured yet; the mapping is
/// built on the agents' native wire shapes plus this conservative rule.
fn todo_plan_entries(title: &str, raw_input: Option<&serde_json::Value>) -> Option<Vec<serde_json::Value>> {
    if let Some(entries) = raw_input.and_then(todo_entries_from_raw_input) {
        return Some(entries);
    }
    is_todo_tool_title(title).then(Vec::new)
}

fn todo_entries_from_raw_input(raw_input: &serde_json::Value) -> Option<Vec<serde_json::Value>> {
    let todos = raw_input.get("todos")?.as_array()?;
    let entries: Vec<serde_json::Value> = todos
        .iter()
        .filter_map(|todo| {
            let content = todo
                .get("title")
                .or_else(|| todo.get("content"))
                .and_then(serde_json::Value::as_str)?;
            let status = map_todo_status(todo.get("status").and_then(serde_json::Value::as_str));
            Some(serde_json::json!({ "content": content, "status": status }))
        })
        .collect();
    Some(entries)
}

fn is_todo_tool_title(title: &str) -> bool {
    let title = title.to_ascii_lowercase();
    title.contains("todo") || title.contains("set_todolist")
}

/// The frontend's plan contract is snake_case statuses
/// (`pending`/`in_progress`/`completed`), matching
/// `aionui_session::backend::acp_conn::map_plan_status` (not public here) plus
/// the synonyms todo tools commonly use.
fn map_todo_status(status: Option<&str>) -> &'static str {
    match status.unwrap_or("") {
        "inProgress" | "in_progress" | "doing" | "active" => "in_progress",
        "completed" | "done" => "completed",
        _ => "pending",
    }
}

fn map_sdk_tool_status(sdk: &SdkToolCallStatus) -> AcpToolCallStatus {
    match sdk {
        SdkToolCallStatus::Pending => AcpToolCallStatus::Pending,
        SdkToolCallStatus::InProgress => AcpToolCallStatus::InProgress,
        SdkToolCallStatus::Completed => AcpToolCallStatus::Completed,
        SdkToolCallStatus::Failed => AcpToolCallStatus::Failed,
        _ => AcpToolCallStatus::Pending,
    }
}

const ACP_RAW_OUTPUT_INLINE_IMAGE_LIMIT: usize = 64 * 1024;

fn sanitize_raw_output(raw_output: Option<serde_json::Value>) -> Option<serde_json::Value> {
    let mut value = raw_output?;
    sanitize_inline_image_result(&mut value);
    Some(value)
}

fn sanitize_inline_image_result(value: &mut serde_json::Value) {
    let Some(obj) = value.as_object_mut() else {
        return;
    };

    let saved_path = obj
        .get("saved_path")
        .and_then(|v| v.as_str())
        .filter(|path| !path.is_empty())
        .map(str::to_owned);
    // Strip any oversized inline-image `result` regardless of whether the image was
    // saved to disk. Older codex versions and interrupted/failed generations may emit
    // the multi-MB base64 without a `saved_path`; that payload must never reach the
    // WebSocket broadcast or SQLite either. `saved_path` only decides whether we attach
    // the structured `image { path, mime_type, source }` object below.
    let should_omit = obj
        .get("result")
        .and_then(|v| v.as_str())
        .map(is_probably_inline_image_result)
        .unwrap_or(false);

    if !should_omit {
        if obj.get("image").is_none()
            && let Some(path) = saved_path.as_deref().filter(|path| is_probably_image_path(path))
        {
            insert_image_output(obj, path);
        }
        return;
    }

    let result_len = obj.get("result").and_then(|v| v.as_str()).map(str::len).unwrap_or(0);
    obj.remove("result");
    obj.insert("result_omitted".to_owned(), serde_json::Value::Bool(true));
    obj.insert(
        "result_omitted_reason".to_owned(),
        serde_json::Value::String("image_base64".to_owned()),
    );
    obj.insert(
        "result_bytes".to_owned(),
        serde_json::Value::Number(serde_json::Number::from(result_len)),
    );

    if let Some(path) = saved_path {
        insert_image_output(obj, &path);
    }
}

fn is_probably_inline_image_result(value: &str) -> bool {
    value.len() > ACP_RAW_OUTPUT_INLINE_IMAGE_LIMIT
        && (value.starts_with("iVBORw0KGgo")
            || value.starts_with("/9j/")
            || value.starts_with("UklGR")
            || value.starts_with("data:image/"))
}

fn mime_type_from_image_path(path: &str) -> &'static str {
    let lower = path.to_ascii_lowercase();
    if lower.ends_with(".jpg") || lower.ends_with(".jpeg") {
        "image/jpeg"
    } else if lower.ends_with(".webp") {
        "image/webp"
    } else if lower.ends_with(".gif") {
        "image/gif"
    } else {
        "image/png"
    }
}

fn is_probably_image_path(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    lower.ends_with(".png")
        || lower.ends_with(".jpg")
        || lower.ends_with(".jpeg")
        || lower.ends_with(".webp")
        || lower.ends_with(".gif")
}

fn insert_image_output(obj: &mut serde_json::Map<String, serde_json::Value>, path: &str) {
    let mime_type = mime_type_from_image_path(path);
    obj.insert(
        "image".to_owned(),
        serde_json::json!({
            "path": path,
            "mime_type": mime_type,
            "source": "codex_image_generation"
        }),
    );
}

fn normalize_tool_status(
    sdk_status: Option<&SdkToolCallStatus>,
    raw_output: Option<&serde_json::Value>,
) -> Option<AcpToolCallStatus> {
    let image_saved = raw_output
        .and_then(|v| v.get("image"))
        .and_then(|v| v.get("path"))
        .and_then(|v| v.as_str())
        .filter(|path| !path.is_empty())
        .is_some();

    // Only force `completed` when the image is on disk AND the agent did not already
    // report a terminal status. Codex stalls by leaving the final event as
    // `generating`/`in_progress`, but a genuine `failed` must be preserved as-is.
    match (image_saved, sdk_status.map(map_sdk_tool_status)) {
        (true, None | Some(AcpToolCallStatus::Pending | AcpToolCallStatus::InProgress)) => {
            Some(AcpToolCallStatus::Completed)
        }
        (_, status) => status,
    }
}

fn normalize_raw_output_status(raw_output: &mut Option<serde_json::Value>, status: Option<&AcpToolCallStatus>) {
    let Some(AcpToolCallStatus::Completed) = status else {
        return;
    };
    let Some(obj) = raw_output.as_mut().and_then(|v| v.as_object_mut()) else {
        return;
    };
    obj.insert("status".to_owned(), serde_json::Value::String("completed".to_owned()));
}

fn map_sdk_tool_kind(kind: &SdkToolKind) -> AcpToolCallKind {
    match kind {
        SdkToolKind::Read | SdkToolKind::Search => AcpToolCallKind::Read,
        SdkToolKind::Edit | SdkToolKind::Delete | SdkToolKind::Move => AcpToolCallKind::Edit,
        SdkToolKind::Execute
        | SdkToolKind::Think
        | SdkToolKind::Fetch
        | SdkToolKind::SwitchMode
        | SdkToolKind::Other
        | _ => AcpToolCallKind::Execute,
    }
}

fn map_sdk_permission_option_kind(kind: SdkPermissionOptionKind) -> AcpPermissionOptionKind {
    match kind {
        SdkPermissionOptionKind::AllowOnce => AcpPermissionOptionKind::AllowOnce,
        SdkPermissionOptionKind::AllowAlways => AcpPermissionOptionKind::AllowAlways,
        SdkPermissionOptionKind::RejectOnce => AcpPermissionOptionKind::RejectOnce,
        SdkPermissionOptionKind::RejectAlways => AcpPermissionOptionKind::RejectAlways,
        _ => AcpPermissionOptionKind::RejectOnce,
    }
}

fn map_permission_tool_call(tool_call: &SdkToolCallUpdate) -> AcpPermissionToolCall {
    AcpPermissionToolCall {
        tool_call_id: tool_call.tool_call_id.to_string(),
        status: tool_call.fields.status.as_ref().map(map_sdk_tool_status),
        title: tool_call.fields.title.clone(),
        kind: tool_call.fields.kind.as_ref().map(map_sdk_tool_kind),
        raw_input: tool_call.fields.raw_input.clone(),
        raw_output: tool_call.fields.raw_output.clone(),
        content: tool_call
            .fields
            .content
            .as_ref()
            .and_then(|content| map_tool_call_content(content, None).0),
        locations: tool_call
            .fields
            .locations
            .as_ref()
            .and_then(|locations| map_tool_call_locations(locations)),
        meta: tool_call.meta.clone(),
    }
}

fn map_permission_option(option: &PermissionOption) -> AcpPermissionOptionData {
    AcpPermissionOptionData {
        option_id: option.option_id.to_string(),
        name: option.name.clone(),
        kind: map_sdk_permission_option_kind(option.kind),
        meta: option.meta.clone(),
    }
}

/// Map ACP tool-call content items to the frontend content list and, when the
/// tool returned an image, persist that image and return the `raw_output.image`
/// object (`{path, mime_type, source}`).
///
/// An image that cannot be persisted (no workspace store, bad base64,
/// unsupported mime, oversized, IO failure) degrades to a text placeholder;
/// the bytes are never logged.
fn map_tool_call_content(
    content: &[SdkToolCallContent],
    images: Option<&crate::tool_images::ToolImageStore>,
) -> (Option<Vec<AcpToolCallContentItem>>, Option<serde_json::Value>) {
    let mut items: Vec<AcpToolCallContentItem> = Vec::new();
    let mut image: Option<serde_json::Value> = None;
    for item in content {
        match item {
            SdkToolCallContent::Content(content) => match &content.content {
                ContentBlock::Text(text) => items.push(AcpToolCallContentItem::Content {
                    content: AcpToolCallTextBlock {
                        block_type: AcpToolCallTextBlockType::Text,
                        text: text.text.clone(),
                    },
                }),
                ContentBlock::Image(img) => {
                    let bytes = decode_image_data(&img.data);
                    let persisted = match (images, bytes.as_deref()) {
                        (Some(store), Some(bytes)) => store.persist(&img.mime_type, bytes).ok(),
                        _ => None,
                    };
                    if let (Some(path), None) = (persisted, image.as_ref()) {
                        image = Some(serde_json::json!({
                            "path": path.to_string_lossy(),
                            "mime_type": img.mime_type,
                            "source": "tool_result",
                        }));
                    } else {
                        let placeholder = match bytes {
                            Some(bytes) => format!("[image: {}, {} bytes]", img.mime_type, bytes.len()),
                            None => format!("[image: {}]", img.mime_type),
                        };
                        items.push(AcpToolCallContentItem::Content {
                            content: AcpToolCallTextBlock {
                                block_type: AcpToolCallTextBlockType::Text,
                                text: placeholder,
                            },
                        });
                    }
                }
                _ => {}
            },
            SdkToolCallContent::Diff(diff) => items.push(AcpToolCallContentItem::Diff {
                path: diff.path.to_string_lossy().into_owned(),
                old_text: diff.old_text.clone(),
                new_text: diff.new_text.clone(),
            }),
            SdkToolCallContent::Terminal(_) => {}
            _ => {}
        }
    }

    (if items.is_empty() { None } else { Some(items) }, image)
}

/// ACP carries image bytes as standard base64.
fn decode_image_data(data: &str) -> Option<Vec<u8>> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.decode(data.trim()).ok()
}

fn map_tool_call_locations(locations: &[SdkToolCallLocation]) -> Option<Vec<AcpToolCallLocationItem>> {
    (!locations.is_empty()).then(|| {
        locations
            .iter()
            .map(|loc| AcpToolCallLocationItem {
                path: loc.path.to_string_lossy().into_owned(),
            })
            .collect()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_client_protocol::schema::v1::{AvailableCommand, ImageContent, ToolCallUpdateFields};
    #[test]
    fn empty_available_commands_update_emits_nothing() {
        let update = AvailableCommandsUpdate::new(Vec::new());
        assert!(
            available_commands_event(&update).is_none(),
            "an empty push must not clear the catalog already shown to the user"
        );
    }

    #[test]
    fn non_empty_available_commands_update_is_forwarded() {
        let update = AvailableCommandsUpdate::new(vec![AvailableCommand::new("help", "List commands")]);
        match available_commands_event(&update) {
            Some(AgentStreamEvent::AvailableCommands(data)) => {
                assert_eq!(data.commands.len(), 1);
                assert_eq!(data.commands[0].name, "help");
            }
            other => panic!("expected AvailableCommands event, got {other:?}"),
        }
    }

    fn image_tool_update(tool_call_id: &str, mime_type: &str, bytes: &[u8]) -> SessionNotification {
        use base64::Engine;
        let image = ImageContent::new(base64::engine::general_purpose::STANDARD.encode(bytes), mime_type);
        let content = SdkToolCallContent::from(ContentBlock::Image(image));
        SessionNotification::new(
            "sess-1",
            SessionUpdate::ToolCallUpdate(SdkToolCallUpdate::new(
                tool_call_id.to_string(),
                ToolCallUpdateFields::new()
                    .status(SdkToolCallStatus::Completed)
                    .content(vec![content]),
            )),
        )
    }

    // #4287: a tool-result image is persisted inside the workspace and exposed
    // as `raw_output.image` so the frontend can render it by path.
    #[test]
    fn an_image_tool_result_is_persisted_and_exposed_by_path() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::tool_images::ToolImageStore::for_workspace(dir.path());
        let notif = image_tool_update("tool-img", "image/png", b"fake-png-bytes");
        let mut todo_tool_call_ids = TodoToolCallIds::new();

        let events = session_notification_to_events_with_todo_ids(&notif, &mut todo_tool_call_ids, Some(&store));
        assert_eq!(events.len(), 1, "{events:?}");
        let json = serde_json::to_value(&events[0]).unwrap();
        let image = &json["data"]["update"]["rawOutput"]["image"];
        let path = image["path"].as_str().expect("image.path");
        assert_eq!(image["mime_type"], "image/png");
        assert_eq!(image["source"], "tool_result");
        assert_eq!(std::fs::read(path).unwrap(), b"fake-png-bytes");
        assert!(
            json["data"]["update"].get("content").is_none(),
            "a persisted image must not also become a text item: {json}"
        );
    }

    #[test]
    fn an_unpersistable_image_degrades_to_a_text_placeholder() {
        let notif = image_tool_update("tool-img", "image/png", b"fake-png-bytes");
        let mut todo_tool_call_ids = TodoToolCallIds::new();

        // No store = persistence unavailable.
        let events = session_notification_to_events_with_todo_ids(&notif, &mut todo_tool_call_ids, None);
        assert_eq!(events.len(), 1, "{events:?}");
        let json = serde_json::to_value(&events[0]).unwrap();
        assert!(json["data"]["update"]["rawOutput"].get("image").is_none());
        assert_eq!(
            json["data"]["update"]["content"][0]["content"]["text"],
            "[image: image/png, 14 bytes]"
        );
    }
}
