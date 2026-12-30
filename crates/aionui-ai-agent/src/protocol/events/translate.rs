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
use crate::tool_images::{
    ToolImageError, ToolImageFailure, ToolImageLogContext, ToolImageStore, debug_extra_tool_result_images,
    warn_tool_image_persist_failure,
};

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
                let mapped = map_tool_call_content(&tc.content, images);
                log_tool_call_image_diagnostics(&session_id, &tool_call_id, &mapped);
                let (content, image) = (mapped.items, mapped.image);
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
            let (content, image) = match tcu.fields.content.as_ref().map(|content| {
                let mapped = map_tool_call_content(content, images);
                log_tool_call_image_diagnostics(&session_id, &tool_call_id, &mapped);
                mapped
            }) {
                Some(mapped) => (mapped.items, mapped.image),
                None => (None, None),
            };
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
            .and_then(|content| map_tool_call_content(content, None).items),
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

/// Diagnostics collected while mapping ACP tool-call content: the mapped
/// content items, the first persisted image (`raw_output.image`), and what
/// failed or was dropped (feeds the caller's structured warn/debug logs).
struct ToolCallContentMapping {
    items: Option<Vec<AcpToolCallContentItem>>,
    image: Option<serde_json::Value>,
    /// Number of image parts seen (persisted, dropped or failed).
    image_count: usize,
    /// Images that could not be persisted, in content order.
    failed_images: Vec<ToolImageFailure>,
    /// Extra images beyond the first persisted one, flattened to placeholders.
    dropped_images: usize,
}

/// Emit the structured diagnostic for one mapped tool-call content list: a
/// `warn` when no image persisted and at least one failed, a `debug` when the
/// first image persisted but extra images were dropped or failed. Never logs
/// image bytes. (P5-1634 B: ACP path logs `session_id`, not `conversation_id`)
fn log_tool_call_image_diagnostics(session_id: &str, tool_call_id: &str, mapping: &ToolCallContentMapping) {
    let ctx = ToolImageLogContext {
        conversation_id: None,
        session_id: Some(session_id),
        tool_use_id: tool_call_id,
    };
    if mapping.image.is_none()
        && let Some(first) = mapping.failed_images.first()
    {
        warn_tool_image_persist_failure(ctx, first, mapping.image_count);
    } else if mapping.image.is_some() && (mapping.dropped_images > 0 || !mapping.failed_images.is_empty()) {
        debug_extra_tool_result_images(
            ctx,
            mapping.image_count,
            mapping.dropped_images,
            mapping.failed_images.len(),
        );
    }
}

fn text_content_item(text: String) -> AcpToolCallContentItem {
    AcpToolCallContentItem::Content {
        content: AcpToolCallTextBlock {
            block_type: AcpToolCallTextBlockType::Text,
            text,
        },
    }
}

/// Map ACP tool-call content items to the frontend content list and, when the
/// tool returned an image, persist that image and return the `raw_output.image`
/// object (`{path, mime_type, source}`).
///
/// An image that cannot be persisted (bad base64, unsupported mime, oversized,
/// IO failure) degrades to a text placeholder and is recorded in
/// [`ToolCallContentMapping::failed_images`]; extra images beyond the first
/// persisted one are recorded in `dropped_images`. With no store wired
/// (`images == None`, e.g. the snapshot projection) images stay silent
/// placeholders with no failure diagnostics. The bytes are never logged.
fn map_tool_call_content(content: &[SdkToolCallContent], images: Option<&ToolImageStore>) -> ToolCallContentMapping {
    let mut items: Vec<AcpToolCallContentItem> = Vec::new();
    let mut mapping = ToolCallContentMapping {
        items: None,
        image: None,
        image_count: 0,
        failed_images: Vec::new(),
        dropped_images: 0,
    };
    for item in content {
        match item {
            SdkToolCallContent::Content(content) => match &content.content {
                ContentBlock::Text(text) => items.push(text_content_item(text.text.clone())),
                ContentBlock::Image(img) => {
                    let index = mapping.image_count;
                    mapping.image_count += 1;
                    let bytes = decode_image_data(&img.data);
                    let placeholder = |bytes: Option<&[u8]>| match bytes {
                        Some(bytes) => format!("[image: {}, {} bytes]", img.mime_type, bytes.len()),
                        None => format!("[image: {}]", img.mime_type),
                    };
                    match (images, bytes.as_deref()) {
                        (Some(store), Some(data)) => match store.persist(&img.mime_type, data) {
                            Ok(path) => {
                                if mapping.image.is_none() {
                                    mapping.image = Some(serde_json::json!({
                                        "path": path.to_string_lossy(),
                                        "mime_type": img.mime_type,
                                        "source": "tool_result",
                                    }));
                                } else {
                                    mapping.dropped_images += 1;
                                    items.push(text_content_item(placeholder(Some(data))));
                                }
                            }
                            Err(error) => {
                                mapping.failed_images.push(ToolImageFailure {
                                    index,
                                    mime_type: img.mime_type.clone(),
                                    byte_len: data.len(),
                                    error,
                                });
                                items.push(text_content_item(placeholder(Some(data))));
                            }
                        },
                        (Some(_store), None) => {
                            // Bad base64: no decoded bytes exist, so byte_len is 0.
                            mapping.failed_images.push(ToolImageFailure {
                                index,
                                mime_type: img.mime_type.clone(),
                                byte_len: 0,
                                error: ToolImageError::DecodeFailed,
                            });
                            items.push(text_content_item(placeholder(None)));
                        }
                        (None, _) => {
                            // No store wired (e.g. snapshot projection): keep the
                            // legacy placeholder, silent (no failure diagnostics).
                            items.push(text_content_item(placeholder(bytes.as_deref())));
                        }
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

    mapping.items = if items.is_empty() { None } else { Some(items) };
    mapping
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
    use agent_client_protocol::schema::v1::{
        AvailableCommand, ImageContent, ToolCall as SdkToolCall, ToolCallUpdateFields,
    };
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

    // ─── P5-1634 B: ACP tool-image persistence diagnostics ───────────────────

    fn image_content(bytes: &[u8], mime_type: &str) -> SdkToolCallContent {
        use base64::Engine;
        let image = ImageContent::new(base64::engine::general_purpose::STANDARD.encode(bytes), mime_type);
        SdkToolCallContent::from(ContentBlock::Image(image))
    }

    /// Workspace where `.aionui` is a regular file → `for_workspace` (no
    /// fallback) fails with `CreateDirFailed`, like a read-only workspace.
    fn blocked_workspace_store() -> (tempfile::TempDir, ToolImageStore) {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(".aionui"), b"not a directory").unwrap();
        let store = ToolImageStore::for_workspace(dir.path());
        (dir, store)
    }

    #[test]
    fn read_only_store_mapping_carries_failure_diagnostics() {
        let (_dir, store) = blocked_workspace_store();
        let content = vec![image_content(b"fake-png-bytes", "image/png")];

        let mapping = map_tool_call_content(&content, Some(&store));

        assert!(mapping.image.is_none(), "nothing persisted");
        assert_eq!(mapping.image_count, 1);
        assert_eq!(mapping.dropped_images, 0);
        assert_eq!(mapping.failed_images.len(), 1);
        let failure = &mapping.failed_images[0];
        assert_eq!(failure.index, 0);
        assert_eq!(failure.mime_type, "image/png");
        assert_eq!(failure.byte_len, 14);
        assert_eq!(failure.error, ToolImageError::CreateDirFailed);
        let items = mapping.items.expect("placeholder item");
        let json = serde_json::to_value(&items[0]).unwrap();
        assert_eq!(json["content"]["text"], "[image: image/png, 14 bytes]");
    }

    #[test]
    fn none_store_is_silent() {
        let content = vec![image_content(b"fake-png-bytes", "image/png")];

        let mapping = map_tool_call_content(&content, None);

        assert!(mapping.image.is_none());
        assert!(
            mapping.failed_images.is_empty(),
            "no store is silent (snapshot projection)"
        );
        assert_eq!(mapping.dropped_images, 0);
        assert_eq!(mapping.image_count, 1);
        let items = mapping.items.expect("placeholder item");
        let json = serde_json::to_value(&items[0]).unwrap();
        assert_eq!(json["content"]["text"], "[image: image/png, 14 bytes]");
    }

    #[test]
    fn multi_image_first_persists_second_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let store = ToolImageStore::for_workspace(dir.path());
        let content = vec![
            image_content(b"first-image", "image/png"),
            image_content(b"second-image", "image/jpeg"),
        ];

        let mapping = map_tool_call_content(&content, Some(&store));

        let image = mapping.image.expect("first image persisted");
        assert_eq!(image["mime_type"], "image/png");
        assert_eq!(image["source"], "tool_result");
        assert_eq!(std::fs::read(image["path"].as_str().unwrap()).unwrap(), b"first-image");
        assert!(mapping.failed_images.is_empty());
        assert_eq!(mapping.dropped_images, 1);
        assert_eq!(mapping.image_count, 2);
        let items = mapping.items.expect("placeholder for the dropped extra");
        assert_eq!(items.len(), 1);
        let json = serde_json::to_value(&items[0]).unwrap();
        assert_eq!(json["content"]["text"], "[image: image/jpeg, 12 bytes]");
    }

    #[test]
    fn multi_image_all_fail_records_each_index() {
        let (_dir, store) = blocked_workspace_store();
        let content = vec![
            image_content(b"png-bytes-1", "image/png"),
            image_content(b"png-bytes-22", "image/jpeg"),
        ];

        let mapping = map_tool_call_content(&content, Some(&store));

        assert!(mapping.image.is_none());
        assert_eq!(mapping.image_count, 2);
        assert_eq!(mapping.dropped_images, 0);
        assert_eq!(
            mapping.failed_images,
            vec![
                ToolImageFailure {
                    index: 0,
                    mime_type: "image/png".to_owned(),
                    byte_len: 11,
                    error: ToolImageError::CreateDirFailed,
                },
                ToolImageFailure {
                    index: 1,
                    mime_type: "image/jpeg".to_owned(),
                    byte_len: 12,
                    error: ToolImageError::CreateDirFailed,
                },
            ]
        );
        assert_eq!(mapping.failed_images[0].error.reason(), "create_dir_failed");
        assert_eq!(mapping.failed_images[1].error.reason(), "create_dir_failed");
        let items = mapping.items.expect("two placeholders");
        assert_eq!(items.len(), 2);
        let json0 = serde_json::to_value(&items[0]).unwrap();
        let json1 = serde_json::to_value(&items[1]).unwrap();
        assert_eq!(json0["content"]["text"], "[image: image/png, 11 bytes]");
        assert_eq!(json1["content"]["text"], "[image: image/jpeg, 12 bytes]");
    }

    #[test]
    fn invalid_base64_image_records_decode_failed() {
        let dir = tempfile::tempdir().unwrap();
        let store = ToolImageStore::for_workspace(dir.path());
        let bad = ImageContent::new("!!!not-base64!!!", "image/png");
        let content = vec![SdkToolCallContent::from(ContentBlock::Image(bad))];

        let mapping = map_tool_call_content(&content, Some(&store));

        assert!(mapping.image.is_none());
        assert_eq!(mapping.image_count, 1);
        assert_eq!(mapping.failed_images.len(), 1);
        let failure = &mapping.failed_images[0];
        assert_eq!(failure.index, 0);
        assert_eq!(failure.mime_type, "image/png");
        assert_eq!(failure.byte_len, 0, "undecodable payload has no decoded byte length");
        assert_eq!(failure.error, ToolImageError::DecodeFailed);
        assert_eq!(failure.error.reason(), "decode_failed");
        let items = mapping.items.expect("placeholder");
        let json = serde_json::to_value(&items[0]).unwrap();
        assert_eq!(json["content"]["text"], "[image: image/png]");
    }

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

        // Keep a second thread-local dispatch registered for the duration of
        // the capture, so a concurrent test thread without a subscriber cannot
        // cache `Interest::never` for our callsites globally (same technique as
        // `task_manager::tests::capture_logs`).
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
    fn unpersistable_tool_image_emits_structured_warn_with_session_id() {
        let (_dir, store) = blocked_workspace_store();
        let notif = image_tool_update("tool-img", "image/png", b"fake-png-bytes");
        let logs = capture_logs(tracing::Level::WARN, || {
            let mut todo_tool_call_ids = TodoToolCallIds::new();
            let events = session_notification_to_events_with_todo_ids(&notif, &mut todo_tool_call_ids, Some(&store));
            assert_eq!(events.len(), 1, "{events:?}");
        });

        assert!(
            logs.contains("tool result image could not be persisted; degraded to a text placeholder"),
            "missing legacy message: {logs}"
        );
        assert!(
            logs.contains("session_id=sess-1") || logs.contains("session_id=\"sess-1\""),
            "ACP path logs session_id: {logs}"
        );
        assert!(
            logs.contains("tool_use_id=tool-img") || logs.contains("tool_use_id=\"tool-img\""),
            "logs tool_use_id: {logs}"
        );
        assert!(
            logs.contains("reason=\"create_dir_failed\"") || logs.contains("reason=create_dir_failed"),
            "logs reason: {logs}"
        );
        assert!(
            logs.contains("mime_type=image/png") || logs.contains("mime_type=\"image/png\""),
            "logs mime_type: {logs}"
        );
        assert!(logs.contains("byte_len=14"), "logs byte_len: {logs}");
        assert!(logs.contains("image_index=0"), "logs image_index: {logs}");
        assert!(logs.contains("image_count=1"), "logs image_count: {logs}");
        assert!(
            !logs.contains("conversation_id"),
            "ACP path must not log the ACP session id as conversation_id: {logs}"
        );
    }

    #[test]
    fn none_store_tool_image_emits_no_persist_warn() {
        let notif = image_tool_update("tool-img", "image/png", b"fake-png-bytes");
        let logs = capture_logs(tracing::Level::TRACE, || {
            let mut todo_tool_call_ids = TodoToolCallIds::new();
            let events = session_notification_to_events_with_todo_ids(&notif, &mut todo_tool_call_ids, None);
            assert_eq!(events.len(), 1, "{events:?}");
        });

        assert!(
            !logs.contains("tool result image could not be persisted"),
            "no store (snapshot projection) stays silent: {logs}"
        );
    }

    #[test]
    fn dropped_extra_tool_image_emits_debug_with_session_id() {
        let dir = tempfile::tempdir().unwrap();
        let store = ToolImageStore::for_workspace(dir.path());
        let first = image_content(b"first-image", "image/png");
        let second = image_content(b"second-image", "image/png");
        let notif = SessionNotification::new(
            "sess-1",
            SessionUpdate::ToolCallUpdate(SdkToolCallUpdate::new(
                "tool-img".to_string(),
                ToolCallUpdateFields::new()
                    .status(SdkToolCallStatus::Completed)
                    .content(vec![first, second]),
            )),
        );
        let logs = capture_logs(tracing::Level::DEBUG, || {
            let mut todo_tool_call_ids = TodoToolCallIds::new();
            let events = session_notification_to_events_with_todo_ids(&notif, &mut todo_tool_call_ids, Some(&store));
            assert_eq!(events.len(), 1, "{events:?}");
        });

        assert!(
            logs.contains("additional tool result images degraded to text placeholders"),
            "missing extra-image debug: {logs}"
        );
        assert!(
            logs.contains("session_id=sess-1") || logs.contains("session_id=\"sess-1\""),
            "ACP path logs session_id: {logs}"
        );
        assert!(logs.contains("dropped_images=1"), "logs dropped_images: {logs}");
        assert!(logs.contains("image_count=2"), "logs image_count: {logs}");
        assert!(!logs.contains("conversation_id"), "{logs}");
    }

    // ─── P5-1699 C3a: ToolCall branch + extra-failure debug + payload guard ──

    fn tool_call_with_content(tool_call_id: &str, content: Vec<SdkToolCallContent>) -> SessionNotification {
        SessionNotification::new(
            "sess-1",
            SessionUpdate::ToolCall(SdkToolCall::new(tool_call_id.to_string(), "run").content(content)),
        )
    }

    #[test]
    fn tool_call_branch_emits_structured_warn_with_session_id() {
        let (_dir, store) = blocked_workspace_store();
        let notif = tool_call_with_content("tool-img", vec![image_content(b"fake-png-bytes", "image/png")]);
        let mut events = Vec::new();
        let logs = capture_logs(tracing::Level::WARN, || {
            let mut todo_tool_call_ids = TodoToolCallIds::new();
            events = session_notification_to_events_with_todo_ids(&notif, &mut todo_tool_call_ids, Some(&store));
        });

        assert_eq!(events.len(), 1, "{events:?}");
        let json = serde_json::to_value(&events[0]).unwrap();
        assert!(
            json["data"]["update"]["rawOutput"].is_null(),
            "a failed ToolCall image must not expose rawOutput: {json}"
        );
        assert_eq!(
            json["data"]["update"]["content"][0]["content"]["text"],
            "[image: image/png, 14 bytes]"
        );

        assert!(
            logs.contains("tool result image could not be persisted; degraded to a text placeholder"),
            "missing legacy message: {logs}"
        );
        assert!(
            logs.contains("session_id=sess-1") || logs.contains("session_id=\"sess-1\""),
            "ACP ToolCall path logs session_id: {logs}"
        );
        assert!(
            logs.contains("tool_use_id=tool-img") || logs.contains("tool_use_id=\"tool-img\""),
            "{logs}"
        );
        assert!(
            logs.contains("reason=\"create_dir_failed\"") || logs.contains("reason=create_dir_failed"),
            "{logs}"
        );
        assert!(
            logs.contains("mime_type=image/png") || logs.contains("mime_type=\"image/png\""),
            "{logs}"
        );
        assert!(logs.contains("byte_len=14"), "{logs}");
        assert!(logs.contains("image_index=0"), "{logs}");
        assert!(logs.contains("image_count=1"), "{logs}");
        assert!(
            !logs.contains("conversation_id"),
            "ACP path must not log the ACP session id as conversation_id: {logs}"
        );
        let encoded = {
            use base64::Engine;
            base64::engine::general_purpose::STANDARD.encode(b"fake-png-bytes")
        };
        assert!(!logs.contains(&encoded), "image payload must never be logged: {logs}");
    }

    #[test]
    fn first_image_persists_extra_failure_emits_debug() {
        let dir = tempfile::tempdir().unwrap();
        let store = ToolImageStore::for_workspace(dir.path());
        let notif = tool_call_with_content(
            "tool-img",
            vec![
                image_content(b"first-image", "image/png"),
                image_content(b"pdf-bytes", "application/pdf"),
            ],
        );
        let mut events = Vec::new();
        let logs = capture_logs(tracing::Level::TRACE, || {
            let mut todo_tool_call_ids = TodoToolCallIds::new();
            events = session_notification_to_events_with_todo_ids(&notif, &mut todo_tool_call_ids, Some(&store));
        });

        assert_eq!(events.len(), 1, "{events:?}");
        let json = serde_json::to_value(&events[0]).unwrap();
        // ToolCall (unlike ToolCallUpdate) carries the persisted image object
        // directly as `rawOutput` (`{path, mime_type, source}`).
        assert_eq!(json["data"]["update"]["rawOutput"]["mime_type"], "image/png");
        assert_eq!(json["data"]["update"]["rawOutput"]["source"], "tool_result");
        assert_eq!(
            json["data"]["update"]["content"][0]["content"]["text"],
            "[image: application/pdf, 9 bytes]"
        );

        assert!(
            logs.contains("additional tool result images degraded to text placeholders"),
            "missing extra-image debug: {logs}"
        );
        assert!(
            logs.contains("session_id=sess-1") || logs.contains("session_id=\"sess-1\""),
            "{logs}"
        );
        assert!(
            logs.contains("dropped_images=0"),
            "second image failed instead of being dropped: {logs}"
        );
        assert!(logs.contains("failed_images=1"), "{logs}");
        assert!(logs.contains("image_count=2"), "{logs}");
        assert!(
            !logs.contains("tool result image could not be persisted"),
            "a persisted first image must not warn: {logs}"
        );
    }

    #[test]
    fn multi_image_all_fail_emits_single_warn_for_first_index() {
        let (_dir, store) = blocked_workspace_store();
        let notif = tool_call_with_content(
            "tool-img",
            vec![
                image_content(b"png-bytes-1", "image/png"),
                image_content(b"png-bytes-22", "image/jpeg"),
            ],
        );
        let mut events = Vec::new();
        let logs = capture_logs(tracing::Level::WARN, || {
            let mut todo_tool_call_ids = TodoToolCallIds::new();
            events = session_notification_to_events_with_todo_ids(&notif, &mut todo_tool_call_ids, Some(&store));
        });

        assert_eq!(events.len(), 1, "{events:?}");
        let json = serde_json::to_value(&events[0]).unwrap();
        assert_eq!(
            json["data"]["update"]["content"][0]["content"]["text"],
            "[image: image/png, 11 bytes]"
        );
        assert_eq!(
            json["data"]["update"]["content"][1]["content"]["text"],
            "[image: image/jpeg, 12 bytes]"
        );
        assert_eq!(
            logs.matches("tool result image could not be persisted; degraded to a text placeholder")
                .count(),
            1,
            "both failures collapse into one warn (first image only): {logs}"
        );
        assert!(logs.contains("image_index=0"), "{logs}");
        assert!(logs.contains("image_count=2"), "{logs}");
        assert!(
            !logs.contains("additional tool result images degraded"),
            "no image persisted → debug extra-images branch must not fire: {logs}"
        );
    }

    #[test]
    fn decode_failed_tool_call_emits_structured_warn() {
        let dir = tempfile::tempdir().unwrap();
        let store = ToolImageStore::for_workspace(dir.path());
        let bad = ImageContent::new("!!!not-base64!!!", "image/png");
        let notif = tool_call_with_content("tool-img", vec![SdkToolCallContent::from(ContentBlock::Image(bad))]);
        let mut events = Vec::new();
        let logs = capture_logs(tracing::Level::WARN, || {
            let mut todo_tool_call_ids = TodoToolCallIds::new();
            events = session_notification_to_events_with_todo_ids(&notif, &mut todo_tool_call_ids, Some(&store));
        });

        assert_eq!(events.len(), 1, "{events:?}");
        let json = serde_json::to_value(&events[0]).unwrap();
        assert_eq!(
            json["data"]["update"]["content"][0]["content"]["text"],
            "[image: image/png]"
        );
        assert!(
            logs.contains("tool result image could not be persisted; degraded to a text placeholder"),
            "{logs}"
        );
        assert!(
            logs.contains("reason=\"decode_failed\"") || logs.contains("reason=decode_failed"),
            "{logs}"
        );
        assert!(logs.contains("byte_len=0"), "{logs}");
        assert!(logs.contains("image_index=0"), "{logs}");
        assert!(
            logs.contains("session_id=sess-1") || logs.contains("session_id=\"sess-1\""),
            "{logs}"
        );
    }
}
