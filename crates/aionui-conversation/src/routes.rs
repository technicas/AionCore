#![allow(clippy::disallowed_types)]

use axum::Router;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Extension, Json, Path, Query, State};
use axum::http::StatusCode;
use axum::routing::{get, patch, post};

use aionui_api_types::{
    ActiveCountResponse, ApiResponse, ApprovalCheckQuery, ApprovalCheckResponse, CancelConversationRequest,
    CancelConversationResponse, CloneConversationRequest, ConfirmRequest, ConfirmationListResponse,
    ConversationArtifactListResponse, ConversationArtifactResponse, ConversationAssistantRulesStatusResponse,
    ConversationGoalStateResponse, ConversationListResponse, ConversationResponse, CreateConversationRequest,
    CreateOrUpdateConversationGoalRequest, DeleteConversationGoalResponse, ElicitationAction, ElicitationAnswerRequest,
    EnsureConversationRuntimeResponse, ForkConversationRequest, ListConversationsQuery, ListMessagesQuery,
    MAX_PLAN_APPROVAL_FEEDBACK_CHARS, MessageListResponse, MessageResponse, MessageSearchResponse,
    PlanApprovalDecisionRequest, SearchMessagesQuery, SendMessageRequest, SendMessageResponse,
    UpdateConversationArtifactRequest, UpdateConversationRequest,
};
use aionui_auth::CurrentUser;
use aionui_common::ApiError;

use crate::ConversationError;
use crate::state::ConversationRouterState;

impl From<ConversationError> for ApiError {
    fn from(error: ConversationError) -> Self {
        match error {
            ConversationError::NotFound { id } => ApiError::NotFound(format!("Conversation {id} not found")),
            ConversationError::MessageNotFound { id } => ApiError::NotFound(format!("Message {id} not found")),
            ConversationError::ArtifactNotFound { id } => ApiError::NotFound(format!("Artifact {id} not found")),
            ConversationError::ActiveAgentNotFound { .. } => {
                ApiError::NotFound("No active agent for this conversation".into())
            }
            ConversationError::Archived { reason, .. } => ApiError::ConversationArchived(reason),
            ConversationError::BadRequest { reason } => ApiError::BadRequest(reason),
            ConversationError::Busy { reason } if reason.starts_with("CROSS_ACCOUNT_REFERENCE:") => {
                ApiError::coded(StatusCode::CONFLICT, "CROSS_ACCOUNT_REFERENCE", reason, None)
            }
            ConversationError::Busy { reason } => ApiError::Conflict(reason),
            ConversationError::Forbidden { reason } => ApiError::Forbidden(reason),
            ConversationError::NotFoundReason { reason } => ApiError::NotFound(reason),
            ConversationError::Unauthorized { reason } => ApiError::Unauthorized(reason),
            ConversationError::RateLimited => ApiError::RateLimited,
            ConversationError::BadGateway { reason } => ApiError::BadGateway(reason),
            ConversationError::Timeout { reason } => ApiError::Timeout(reason),
            ConversationError::ConfigConfirmationTimeout {
                conversation_id,
                option_id,
                requested,
                last_observed,
            } => ApiError::coded(
                StatusCode::GATEWAY_TIMEOUT,
                "confirmation_timeout",
                "ACP runtime did not confirm the requested config option before timeout",
                Some(serde_json::json!({
                    "conversation_id": conversation_id,
                    "option_id": option_id,
                    "requested": requested,
                    "last_observed": last_observed,
                })),
            ),
            ConversationError::ConfigUpdateInProgress {
                conversation_id,
                option_id,
                requested,
            } => ApiError::coded(
                StatusCode::CONFLICT,
                "config_update_in_progress",
                "ACP config update is already in progress",
                Some(serde_json::json!({
                    "conversation_id": conversation_id,
                    "option_id": option_id,
                    "requested": requested,
                })),
            ),
            ConversationError::RuntimeRestarting { conversation_id } => ApiError::coded(
                StatusCode::CONFLICT,
                "runtime_restarting",
                "Conversation runtime is restarting",
                Some(serde_json::json!({ "conversation_id": conversation_id })),
            ),
            ConversationError::TeamRuntimeRequired {
                conversation_id,
                team_id,
            } => ApiError::coded(
                StatusCode::CONFLICT,
                "TEAM_RUNTIME_REQUIRED",
                "This conversation belongs to a team; use the team runtime session",
                Some(serde_json::json!({
                    "conversation_id": conversation_id,
                    "team_id": team_id,
                })),
            ),
            ConversationError::Unprocessable { reason } => ApiError::UnprocessableEntity(reason),
            ConversationError::Internal { reason } => ApiError::Internal(reason),
            ConversationError::WorkspacePathUnavailable { path } => ApiError::WorkspacePathUnavailable(path),
            ConversationError::WorkspaceOutsideProject { project_id, workspace } => ApiError::coded(
                StatusCode::BAD_REQUEST,
                "workspace_outside_project",
                format!("workspace is outside project {project_id}"),
                Some(serde_json::json!({
                    "project_id": project_id,
                    "workspace": workspace,
                })),
            ),
            ConversationError::WorkspacePathRuntimeUnavailable { path } => {
                ApiError::WorkspacePathRuntimeUnavailable(path)
            }
            ConversationError::OpenClawGatewayUnreachable { detail } => ApiError::coded(
                StatusCode::BAD_GATEWAY,
                "USER_AGENT_OPENCLAW_GATEWAY_UNREACHABLE",
                "OpenClaw Gateway is not reachable",
                Some(serde_json::json!({
                    "detail": detail,
                    "error_kind": "openclaw_gateway_unreachable",
                    "backend": "openclaw",
                    "port": 18789
                })),
            ),
            ConversationError::GoalUnsupported { reason } => ApiError::coded(
                StatusCode::CONFLICT,
                aionui_api_types::GOAL_ERROR_UNSUPPORTED_CONVERSATION,
                reason,
                None,
            ),
            ConversationError::GoalNotFound => ApiError::coded(
                StatusCode::NOT_FOUND,
                aionui_api_types::GOAL_ERROR_NOT_FOUND,
                "Goal not found for this conversation",
                None,
            ),
            ConversationError::GoalInvalidState { reason } => ApiError::coded(
                StatusCode::CONFLICT,
                aionui_api_types::GOAL_ERROR_INVALID_STATE,
                reason,
                None,
            ),
            ConversationError::GoalInvalidInput { reason } => ApiError::coded(
                StatusCode::BAD_REQUEST,
                aionui_api_types::GOAL_ERROR_INVALID_INPUT,
                reason,
                None,
            ),
            ConversationError::Acp(_) => ApiError::BadGateway("Agent protocol error".into()),
        }
    }
}

/// Build the conversation router (CRUD + message flow + confirmation + extended operations).
///
/// All routes require authentication (applied by the caller).
pub fn conversation_routes(state: ConversationRouterState) -> Router {
    Router::new()
        .route("/api/conversations", post(create).get(list))
        .route("/api/conversations/{id}", get(get_one).patch(update).delete(delete_one))
        .route("/api/conversations/{id}/reset", post(reset))
        .route("/api/conversations/{id}/fork", post(fork))
        // REQ-030: read-only assistant-rule reload status (pending/revision/
        // applied_at), derived from `extra` — survives a page refresh.
        .route(
            "/api/conversations/{id}/assistant-rules-status",
            get(assistant_rules_status),
        )
        .route("/api/conversations/{id}/associated", get(associated))
        .route("/api/conversations/{id}/messages", get(list_msg).post(send_msg))
        // MUST precede the `{messageId}` wildcard below: registered after it,
        // "latest" would be captured as a message id and 404.
        .route("/api/conversations/{id}/messages/latest", get(latest_msg))
        .route("/api/conversations/{id}/messages/{messageId}", get(get_msg))
        // REQ-037 history API (stage 2): persisted TurnActivity snapshots.
        .route("/api/conversations/{id}/turn-activities", get(list_turn_activities))
        .route(
            "/api/conversations/{id}/turn-activities/{turnId}",
            get(get_turn_activity),
        )
        .route("/api/conversations/{id}/artifacts", get(list_artifacts))
        .route("/api/conversations/{id}/artifacts/{artifactId}", patch(update_artifact))
        .route("/api/conversations/{id}/cancel", post(cancel))
        // REQ-055 Phase 2 2A: solo conversation Goal.
        .route(
            "/api/conversations/{id}/goal",
            get(get_goal).put(put_goal).delete(delete_goal),
        )
        .route("/api/conversations/{id}/goal/stop", post(stop_goal))
        .route("/api/conversations/{id}/goal/resume", post(resume_goal))
        .route(
            "/api/conversations/{id}/terminals/{terminalId}/kill",
            post(kill_terminal),
        )
        .route("/api/conversations/{id}/runtime/ensure", post(ensure_runtime))
        .route("/api/conversations/{id}/runtime/restart", post(restart_runtime))
        .route("/api/conversations/{id}/active-lease", post(active_lease))
        // Confirmation system
        .route("/api/conversations/{id}/confirmations", get(list_confirmations))
        .route("/api/conversations/{id}/confirmations/{callId}/confirm", post(confirm))
        .route("/api/conversations/{id}/asks/{requestId}/answer", post(answer_ask))
        .route(
            "/api/conversations/{id}/plan-approvals/{requestId}/decision",
            post(answer_plan_approval),
        )
        .route(
            "/api/conversations/{id}/elicitations/{requestId}/answer",
            post(answer_elicitation),
        )
        .route("/api/conversations/{id}/approvals/check", get(check_approval))
        .route("/api/conversations/active-count", get(active_count))
        .route("/api/conversations/clone", post(clone))
        .route("/api/messages/search", get(search_messages))
        .with_state(state)
}

// ── Handlers ───────────────────────────────────────────────────────

async fn create(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    body: Result<Json<CreateConversationRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<ApiResponse<ConversationResponse>>), ApiError> {
    let Json(req) = body.map_err(ApiError::from)?;
    let conversation = state.service.create(&user.id, req).await.map_err(ApiError::from)?;
    Ok((StatusCode::CREATED, Json(ApiResponse::ok(conversation))))
}

async fn list(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Query(query): Query<ListConversationsQuery>,
) -> Result<Json<ApiResponse<ConversationListResponse>>, ApiError> {
    let result = state.service.list(&user.id, query).await.map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(result)))
}

async fn clone(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    body: Result<Json<CloneConversationRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<ApiResponse<ConversationResponse>>), ApiError> {
    let Json(req) = body.map_err(ApiError::from)?;
    let conversation = state
        .service
        .clone_create(&user.id, req)
        .await
        .map_err(ApiError::from)?;
    Ok((StatusCode::CREATED, Json(ApiResponse::ok(conversation))))
}

async fn get_one(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<ConversationResponse>>, ApiError> {
    let conversation = state.service.get(&user.id, &id).await.map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(conversation)))
}

async fn update(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
    body: Result<Json<UpdateConversationRequest>, JsonRejection>,
) -> Result<Json<ApiResponse<ConversationResponse>>, ApiError> {
    let Json(req) = body.map_err(ApiError::from)?;
    let conversation = state
        .service
        .update(&user.id, &id, req, &state.task_manager)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(conversation)))
}

async fn delete_one(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<()>>, ApiError> {
    state.service.delete(&user.id, &id).await.map_err(ApiError::from)?;
    Ok(Json(ApiResponse::success()))
}

async fn reset(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<()>>, ApiError> {
    state.service.reset(&user.id, &id).await.map_err(ApiError::from)?;
    Ok(Json(ApiResponse::success()))
}

async fn fork(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
    body: Result<Json<ForkConversationRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<ApiResponse<ConversationResponse>>), ApiError> {
    let Json(req) = body.map_err(ApiError::from)?;
    let conversation = state.service.fork(&user.id, &id, req).await.map_err(ApiError::from)?;
    Ok((StatusCode::CREATED, Json(ApiResponse::ok(conversation))))
}

async fn assistant_rules_status(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<ConversationAssistantRulesStatusResponse>>, ApiError> {
    let status = state
        .service
        .assistant_rules_status(&user.id, &id)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(status)))
}

async fn associated(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<Vec<ConversationResponse>>>, ApiError> {
    let items = state
        .service
        .list_associated(&user.id, &id)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(items)))
}

async fn list_msg(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
    Query(query): Query<ListMessagesQuery>,
) -> Result<Json<ApiResponse<MessageListResponse>>, ApiError> {
    let result = state
        .service
        .list_messages(&user.id, &id, query)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(result)))
}

async fn list_turn_activities(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
    Query(query): Query<aionui_api_types::TurnActivityListQuery>,
) -> Result<Json<ApiResponse<aionui_api_types::TurnActivityListResponse>>, ApiError> {
    let result = state
        .service
        .list_turn_activities(&user.id, &id, query)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(result)))
}

#[derive(serde::Deserialize)]
struct TurnActivityPathParams {
    id: String,
    #[serde(rename = "turnId")]
    turn_id: String,
}

async fn get_turn_activity(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(params): Path<TurnActivityPathParams>,
) -> Result<Json<ApiResponse<aionui_api_types::TurnActivity>>, ApiError> {
    let result = state
        .service
        .get_turn_activity(&user.id, &params.id, &params.turn_id)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(result)))
}

#[derive(serde::Deserialize)]
struct MessagePathParams {
    id: String,
    #[serde(rename = "messageId")]
    message_id: String,
}

#[derive(serde::Deserialize)]
struct LatestMessageQuery {
    r#type: String,
}

async fn latest_msg(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
    Query(query): Query<LatestMessageQuery>,
) -> Result<Json<ApiResponse<Option<MessageResponse>>>, ApiError> {
    let result = state
        .service
        .latest_message_of_type(&user.id, &id, &query.r#type)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(result)))
}

async fn get_msg(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(params): Path<MessagePathParams>,
) -> Result<Json<ApiResponse<MessageResponse>>, ApiError> {
    let result = state
        .service
        .get_message(&user.id, &params.id, &params.message_id)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(result)))
}

async fn send_msg(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
    body: Result<Json<SendMessageRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<ApiResponse<SendMessageResponse>>), ApiError> {
    let Json(req) = body.map_err(ApiError::from)?;
    let response = state
        .service
        .send_message(&user.id, &id, req, &state.task_manager)
        .await
        .map_err(ApiError::from)?;
    // B5: a mid-turn delivery already handed the message to the RUNNING turn —
    // that is a completed delivery (200), not a scheduled one (202).
    let status = if response.delivered_midturn {
        StatusCode::OK
    } else {
        StatusCode::ACCEPTED
    };
    Ok((status, Json(ApiResponse::ok(response))))
}

async fn list_artifacts(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<ConversationArtifactListResponse>>, ApiError> {
    let result = state
        .service
        .list_artifacts(&user.id, &id)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(result)))
}

#[derive(serde::Deserialize)]
struct ArtifactPathParams {
    id: String,
    #[serde(rename = "artifactId")]
    artifact_id: String,
}

async fn update_artifact(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(params): Path<ArtifactPathParams>,
    body: Result<Json<UpdateConversationArtifactRequest>, JsonRejection>,
) -> Result<Json<ApiResponse<ConversationArtifactResponse>>, ApiError> {
    let Json(req) = body.map_err(ApiError::from)?;
    let artifact = state
        .service
        .update_artifact(&user.id, &params.id, &params.artifact_id, req)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(artifact)))
}

async fn kill_terminal(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path((id, terminal_id)): Path<(String, String)>,
) -> Result<Json<ApiResponse<()>>, ApiError> {
    state
        .service
        .kill_terminal(&user.id, &id, &terminal_id, &state.task_manager)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(())))
}

async fn cancel(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
    body: Result<Json<CancelConversationRequest>, JsonRejection>,
) -> Result<Json<ApiResponse<CancelConversationResponse>>, ApiError> {
    let Json(req) = body.map_err(ApiError::from)?;
    let response = state
        .service
        .cancel(&user.id, &id, &req.turn_id, &state.task_manager)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(response)))
}

async fn get_goal(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<ConversationGoalStateResponse>>, ApiError> {
    let response = state.service.goal_state(&user.id, &id).await.map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(response)))
}

/// Maps `PUT /goal` body extraction failures to the Goal error contract.
///
/// Malformed bodies (missing fields, wrong types, invalid JSON) answer with
/// `GOAL_INVALID_INPUT`, matching service-side input validation. The message
/// is a fixed text per rejection kind: the axum/serde `body_text()` echoes
/// scalar request values, so it is deliberately not forwarded. Transport
/// failures (missing JSON content type, oversized body) keep the generic
/// `ApiError` mapping.
fn goal_put_json_rejection(rejection: JsonRejection) -> ApiError {
    let message = match rejection {
        JsonRejection::JsonDataError(_) => "Invalid Goal request body: missing required fields or wrong field types",
        JsonRejection::JsonSyntaxError(_) => "Invalid Goal request body: malformed JSON",
        other => return ApiError::from(other),
    };
    ApiError::coded(
        StatusCode::BAD_REQUEST,
        aionui_api_types::GOAL_ERROR_INVALID_INPUT,
        message,
        None,
    )
}

async fn put_goal(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
    body: Result<Json<CreateOrUpdateConversationGoalRequest>, JsonRejection>,
) -> Result<Json<ApiResponse<ConversationGoalStateResponse>>, ApiError> {
    let Json(req) = body.map_err(goal_put_json_rejection)?;
    let response = state
        .service
        .put_goal(&user.id, &id, req)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(response)))
}

async fn stop_goal(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<ConversationGoalStateResponse>>, ApiError> {
    let response = state.service.stop_goal(&user.id, &id).await.map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(response)))
}

async fn resume_goal(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<ConversationGoalStateResponse>>, ApiError> {
    let response = state.service.resume_goal(&user.id, &id).await.map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(response)))
}

async fn delete_goal(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<DeleteConversationGoalResponse>>, ApiError> {
    let response = state.service.delete_goal(&user.id, &id).await.map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(response)))
}

async fn ensure_runtime(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<EnsureConversationRuntimeResponse>>, ApiError> {
    let response = state
        .service
        .ensure_runtime(&user.id, &id, &state.task_manager)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(response)))
}

async fn restart_runtime(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<EnsureConversationRuntimeResponse>>, ApiError> {
    let response = state
        .service
        .restart_runtime(&user.id, &id, &state.task_manager)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(response)))
}

async fn active_lease(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<()>>, ApiError> {
    state
        .service
        .renew_active_lease(&user.id, &id, &state.active_leases)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::success()))
}

async fn search_messages(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Query(query): Query<SearchMessagesQuery>,
) -> Result<Json<ApiResponse<MessageSearchResponse>>, ApiError> {
    let result = state
        .service
        .search_messages(&user.id, query)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(result)))
}

// ── Confirmation handlers ─────────────────────────────────────────

async fn list_confirmations(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<ConfirmationListResponse>>, ApiError> {
    let items = state
        .service
        .list_confirmations(&user.id, &id, &state.task_manager)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(items)))
}

#[derive(serde::Deserialize)]
struct ConfirmPathParams {
    id: String,
    #[serde(rename = "callId")]
    call_id: String,
}

async fn confirm(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(params): Path<ConfirmPathParams>,
    body: Result<Json<ConfirmRequest>, JsonRejection>,
) -> Result<Json<ApiResponse<()>>, ApiError> {
    let Json(req) = body.map_err(ApiError::from)?;
    state
        .service
        .confirm(&user.id, &params.id, &params.call_id, req, &state.task_manager)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::success()))
}

#[derive(serde::Deserialize)]
struct AskPathParams {
    id: String,
    #[serde(rename = "requestId")]
    request_id: String,
}

/// Dedicated answer channel for the structured question card (AskUserQuestion).
/// Body: `{answers:[{question, labels[]}]}` to answer, `{decline:true}` to
/// dismiss. Exactly one shape must be present — an empty answer set is
/// rejected rather than forwarded (claude silently drops unanswered questions
/// on an allow, so an "empty allow" is silent data loss).
async fn answer_ask(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(params): Path<AskPathParams>,
    body: Result<Json<aionui_api_types::AskAnswerRequest>, JsonRejection>,
) -> Result<Json<ApiResponse<()>>, ApiError> {
    let Json(req) = body.map_err(ApiError::from)?;
    let answers = if req.decline {
        if !req.answers.is_empty() {
            return Err(ApiError::BadRequest(
                "decline and answers are mutually exclusive".into(),
            ));
        }
        None
    } else {
        if req.answers.is_empty() {
            return Err(ApiError::BadRequest(
                "answers must not be empty unless decline is true".into(),
            ));
        }
        if req.answers.iter().any(|a| a.question.trim().is_empty()) {
            return Err(ApiError::BadRequest("every answer must name its question".into()));
        }
        Some(req.answers)
    };
    state
        .service
        .answer_ask(&user.id, &params.id, &params.request_id, answers, &state.task_manager)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::success()))
}

#[derive(serde::Deserialize)]
struct PlanApprovalPathParams {
    id: String,
    #[serde(rename = "requestId")]
    request_id: String,
}

/// Dedicated decision channel for the plan-approval card (REQ-048
/// ExitPlanMode). Body: `{approved: bool, feedback?: string}`. `feedback` is
/// only accepted when rejecting and is bounded to
/// [`MAX_PLAN_APPROVAL_FEEDBACK_CHARS`] characters.
async fn answer_plan_approval(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(params): Path<PlanApprovalPathParams>,
    body: Result<Json<PlanApprovalDecisionRequest>, JsonRejection>,
) -> Result<Json<ApiResponse<()>>, ApiError> {
    let Json(req) = body.map_err(ApiError::from)?;
    let feedback = req
        .feedback
        .map(|text| text.trim().to_owned())
        .filter(|text| !text.is_empty());
    if let Some(feedback) = feedback.as_deref() {
        if req.approved {
            return Err(ApiError::BadRequest(
                "feedback is only accepted when approved is false".into(),
            ));
        }
        if feedback.chars().count() > MAX_PLAN_APPROVAL_FEEDBACK_CHARS {
            return Err(ApiError::BadRequest(format!(
                "feedback must be at most {MAX_PLAN_APPROVAL_FEEDBACK_CHARS} characters"
            )));
        }
    }
    state
        .service
        .answer_plan_approval(
            &user.id,
            &params.id,
            &params.request_id,
            req.approved,
            feedback,
            &state.task_manager,
        )
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::success()))
}

#[derive(serde::Deserialize)]
struct ElicitationPathParams {
    id: String,
    #[serde(rename = "requestId")]
    request_id: String,
}

/// Dedicated answer channel for an MCP elicitation request (REQ-052 Phase B,
/// aionrs). Body: `{action: "accept", content: {...}}` or
/// `{action: "decline" | "cancel"}`. `decline`/`cancel` ignore any content;
/// an `accept` content that is not a JSON object is rejected as 400.
async fn answer_elicitation(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(params): Path<ElicitationPathParams>,
    body: Result<Json<ElicitationAnswerRequest>, JsonRejection>,
) -> Result<Json<ApiResponse<()>>, ApiError> {
    let Json(req) = body.map_err(ApiError::from)?;
    let content = match req.action {
        ElicitationAction::Accept => match req.content {
            Some(value) if value.is_object() => Some(value),
            Some(_) => {
                return Err(ApiError::BadRequest(
                    "content must be a JSON object when action is accept".into(),
                ));
            }
            None => None,
        },
        // decline/cancel ignore any content (matches aionrs from_action).
        ElicitationAction::Decline | ElicitationAction::Cancel => None,
    };
    state
        .service
        .answer_elicitation(
            &user.id,
            &params.id,
            &params.request_id,
            req.action,
            content,
            &state.task_manager,
        )
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::success()))
}

async fn check_approval(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(id): Path<String>,
    Query(query): Query<ApprovalCheckQuery>,
) -> Result<Json<ApiResponse<ApprovalCheckResponse>>, ApiError> {
    if query.action.trim().is_empty() {
        return Err(ApiError::BadRequest("action must not be empty".into()));
    }

    let result = state
        .service
        .check_approval(
            &user.id,
            &id,
            &query.action,
            query.command_type.as_deref(),
            &state.task_manager,
        )
        .await
        .map_err(ApiError::from)?;
    Ok(Json(ApiResponse::ok(result)))
}

async fn active_count(
    State(state): State<ConversationRouterState>,
    Extension(user): Extension<CurrentUser>,
) -> Result<Json<ApiResponse<ActiveCountResponse>>, ApiError> {
    let count = state.service.active_count_for_user(&user.id).await?;
    Ok(Json(ApiResponse::ok(ActiveCountResponse { count })))
}

#[cfg(test)]
mod error_mapping_tests {
    use super::*;

    #[test]
    fn conversation_not_found_maps_to_app_not_found() {
        let app = ApiError::from(ConversationError::NotFound { id: "conv_1".into() });
        assert!(matches!(app, ApiError::NotFound(message) if message == "Conversation conv_1 not found"));
    }

    #[test]
    fn cross_account_reference_maps_to_stable_conflict_code() {
        let app = ApiError::from(ConversationError::Busy {
            reason: "CROSS_ACCOUNT_REFERENCE: acp_session conversation 'conv-1' belongs to another user".into(),
        });

        assert_eq!(app.status_code(), StatusCode::CONFLICT);
        assert_eq!(app.error_code(), "CROSS_ACCOUNT_REFERENCE");
    }

    #[test]
    fn conversation_archived_maps_to_app_conversation_archived() {
        let app = ApiError::from(ConversationError::Archived {
            id: "conv_1".into(),
            reason: "legacy runtime".into(),
        });
        assert!(matches!(app, ApiError::ConversationArchived(message) if message == "legacy runtime"));
    }

    #[test]
    fn message_not_found_maps_to_app_not_found() {
        let app = ApiError::from(ConversationError::MessageNotFound { id: "msg_1".into() });
        assert!(matches!(app, ApiError::NotFound(message) if message == "Message msg_1 not found"));
    }

    #[test]
    fn artifact_not_found_maps_to_app_not_found() {
        let app = ApiError::from(ConversationError::ArtifactNotFound {
            id: "artifact_1".into(),
        });
        assert!(matches!(app, ApiError::NotFound(message) if message == "Artifact artifact_1 not found"));
    }

    #[test]
    fn active_agent_not_found_maps_to_app_not_found() {
        let app = ApiError::from(ConversationError::ActiveAgentNotFound {
            conversation_id: "conv_1".into(),
        });
        assert!(matches!(app, ApiError::NotFound(message) if message == "No active agent for this conversation"));
    }

    #[test]
    fn conversation_api_error_compat_preserves_special_codes() {
        let app = ApiError::from(ConversationError::WorkspacePathRuntimeUnavailable {
            path: "/tmp/my project".into(),
        });
        assert!(matches!(
            app,
            ApiError::WorkspacePathRuntimeUnavailable(message) if message == "/tmp/my project"
        ));
    }

    #[test]
    fn goal_errors_map_to_coded_http_statuses() {
        let unsupported = ApiError::from(ConversationError::GoalUnsupported {
            reason: "channel conversations do not support Goal".into(),
        });
        assert_eq!(unsupported.status_code(), StatusCode::CONFLICT);
        assert_eq!(unsupported.error_code(), "GOAL_UNSUPPORTED_CONVERSATION");

        let not_found = ApiError::from(ConversationError::GoalNotFound);
        assert_eq!(not_found.status_code(), StatusCode::NOT_FOUND);
        assert_eq!(not_found.error_code(), "GOAL_NOT_FOUND");

        let invalid_state = ApiError::from(ConversationError::GoalInvalidState {
            reason: "completed".into(),
        });
        assert_eq!(invalid_state.status_code(), StatusCode::CONFLICT);
        assert_eq!(invalid_state.error_code(), "GOAL_INVALID_STATE");

        let invalid_input = ApiError::from(ConversationError::GoalInvalidInput { reason: "empty".into() });
        assert_eq!(invalid_input.status_code(), StatusCode::BAD_REQUEST);
        assert_eq!(invalid_input.error_code(), "GOAL_INVALID_INPUT");
    }

    #[test]
    fn openclaw_gateway_unreachable_maps_to_coded_bad_gateway() {
        let app = ApiError::from(ConversationError::OpenClawGatewayUnreachable {
            detail: "OpenClaw Gateway is not running or cannot be reached at 127.0.0.1:18789.".into(),
        });

        assert_eq!(app.status_code(), StatusCode::BAD_GATEWAY);
        assert_eq!(app.error_code(), "USER_AGENT_OPENCLAW_GATEWAY_UNREACHABLE");
        assert_eq!(app.public_message(), "OpenClaw Gateway is not reachable");
        let details = app.error_details().expect("details should be present");
        assert_eq!(details["backend"], "openclaw");
        assert_eq!(details["port"], 18789);
    }
}

#[cfg(test)]
mod goal_put_json_rejection_tests {
    use super::*;
    use axum::extract::FromRequest;

    fn put_goal_request(content_type: Option<&str>, body: &str) -> axum::http::Request<axum::body::Body> {
        let mut builder = axum::http::Request::builder()
            .method("PUT")
            .uri("/api/conversations/conv_1/goal");
        if let Some(content_type) = content_type {
            builder = builder.header(axum::http::header::CONTENT_TYPE, content_type);
        }
        builder.body(axum::body::Body::from(body.to_owned())).unwrap()
    }

    async fn put_goal_body_rejection(body: &str) -> JsonRejection {
        <Json<CreateOrUpdateConversationGoalRequest> as FromRequest<()>>::from_request(
            put_goal_request(Some("application/json"), body),
            &(),
        )
        .await
        .expect_err("request body must be rejected")
    }

    const DATA_ERROR_MESSAGE: &str = "Invalid Goal request body: missing required fields or wrong field types";
    const SYNTAX_ERROR_MESSAGE: &str = "Invalid Goal request body: malformed JSON";

    #[tokio::test]
    async fn malformed_goal_put_bodies_map_to_goal_invalid_input() {
        // Fixed messages only: request values (e.g. `integer `123`` from serde)
        // must never be echoed back to the client.
        for (body, expected_message) in [
            (r#"{"done_criteria":"tests pass"}"#, DATA_ERROR_MESSAGE),
            (r#"{"text":123}"#, DATA_ERROR_MESSAGE),
            (r#"{"text":"ok","done_criteria":5}"#, DATA_ERROR_MESSAGE),
            (r#"{"text":"#, SYNTAX_ERROR_MESSAGE),
        ] {
            let rejection = put_goal_body_rejection(body).await;
            let error = goal_put_json_rejection(rejection);
            assert_eq!(error.status_code(), StatusCode::BAD_REQUEST, "body: {body}");
            assert_eq!(error.error_code(), "GOAL_INVALID_INPUT", "body: {body}");
            let message = error.public_message();
            assert_eq!(message, expected_message, "body: {body}");
        }
    }

    #[tokio::test]
    async fn missing_json_content_type_keeps_transport_error_mapping() {
        let rejection = <Json<CreateOrUpdateConversationGoalRequest> as FromRequest<()>>::from_request(
            put_goal_request(None, r#"{"text":"ok"}"#),
            &(),
        )
        .await
        .expect_err("missing content-type must be rejected");
        let error = goal_put_json_rejection(rejection);
        assert_eq!(error.status_code(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
        assert_eq!(error.error_code(), "UNSUPPORTED_MEDIA_TYPE");
    }
}

#[cfg(test)]
mod route_shape_tests {
    /// axum builds its route trie eagerly, so an overlapping registration panics
    /// at construction, not at request time — `cargo check` would never catch it.
    /// `/messages/latest` deliberately sits before the `{messageId}` wildcard;
    /// this test is the guard that the pair stays registrable together.
    #[test]
    fn latest_message_route_coexists_with_the_message_id_wildcard() {
        let router: axum::Router<()> = axum::Router::new()
            .route(
                "/api/conversations/{id}/messages/latest",
                axum::routing::get(|| async { "latest" }),
            )
            .route(
                "/api/conversations/{id}/messages/{messageId}",
                axum::routing::get(|| async { "by-id" }),
            );
        let _ = router.into_make_service();
    }
}
