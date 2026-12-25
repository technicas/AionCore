#![warn(clippy::disallowed_types)]

//! All HTTP request/response DTOs shared across the API surface.
mod acp;
mod acp_prompt_hook;
mod agent_build_extra;
mod agent_discovery;
mod agent_error;
mod antigravity_hook;
mod ask;
mod assistant;
mod auth;
mod channel;
mod chat_file;
mod confirmation;
mod connection_test;
mod conversation;
mod conversation_goal;
mod conversation_tools;
mod cron;
mod custom_agent;
mod elicitation;
mod extension;
mod file;
mod lifecycle;
mod mcp;
mod office;
mod project;
mod provider;
mod remote_agent;
mod response;
mod runtime;
mod session_tools;
mod shell;
mod sidebar;
mod skill;
mod skill_delivery;
mod skill_runtime;
mod system;
mod team;
mod team_mcp;
mod team_tools;
mod turn_activity;
mod websocket;

pub use acp::{
    AcpConfigOptionDto, AcpConfigSelectOptionDto, AcpEnvResponse, AgentModeResponse, ConfigOptionConfirmation,
    DetectCliRequest, DetectCliResponse, GetConfigOptionsResponse, GetModelInfoResponse, ModelInfoEntry,
    ModelInfoPayload, ProbeModelRequest, SetConfigOptionRequest, SetConfigOptionResponse, SetModeRequest,
    SetModelRequest, SideQuestionRequest, SideQuestionResponse, TryConnectCustomAgentRequest,
    TryConnectCustomAgentResponse, WorkspaceBrowseQuery, WorkspaceEntry,
};
pub use acp_prompt_hook::AcpPromptHookWarningPayload;
pub use agent_build_extra::{
    AcpBuildExtra, AcpModelInfo, AionrsBuildExtra, ForkSpec, SessionMcpServer, SessionMcpTransport,
    SlashCommandCompletionBehavior, SlashCommandItem,
};
pub use agent_discovery::{
    AgentEnvEntry, AgentHandshake, AgentLogoEntry, AgentManagementRow, AgentManagementStatus, AgentMetadata,
    AgentSnapshotCheckKind, AgentSnapshotCheckStatus, AgentSource, AgentSourceInfo, BehaviorPolicy,
};
pub use agent_error::{
    AgentErrorCode, AgentErrorOwnership, AgentErrorResolution, AgentErrorResolutionKind, AgentErrorResolutionTarget,
    AgentStreamErrorData,
};
pub use antigravity_hook::{
    AntigravityHookConfig, AntigravityHookDecision, AntigravityHookInput, AntigravityHookOutput,
    AntigravityHookToolCall,
};
pub use ask::{AskAnswerRequest, AskQuestionAnswer};
pub use assistant::{
    ASSISTANT_MCP_BINDING_CHANGED_EVENT, AssistantAgentResponse, AssistantCapabilitiesResponse,
    AssistantDefaultListRequest, AssistantDefaultListResponse, AssistantDefaultScalarRequest,
    AssistantDefaultScalarResponse, AssistantDefaultsRequest, AssistantDefaultsResponse, AssistantDetailResponse,
    AssistantEngineResponse, AssistantMcpBindingChanged, AssistantPreferencesResponse, AssistantProfileResponse,
    AssistantPromptsResponse, AssistantResponse, AssistantRulesResponse, AssistantSource, AssistantStateResponse,
    CreateAssistantRequest, ImportAssistantsRequest, ImportAssistantsResult, ImportError, SetAssistantStateRequest,
    StagedAvatarUploadResponse, UpdateAssistantRequest, assistant_avatar_response_value,
    assistant_avatar_response_value_with_version, is_local_avatar_value,
};
pub use auth::{
    AuthStatusResponse, ChangePasswordRequest, ChangeUsernameRequest, ChangeUsernameResponse,
    EnsureExternalSessionRequest, EnsureExternalSessionResponse, EnsureExternalUserRequest, EnsureExternalUserResponse,
    ExternalUserType, GenerateQrTokenRequest, InternalAuthErrorCode, LoginRequest, LoginResponse, PublicUser,
    QrLoginRequest, RefreshResponse, RefreshTokenRequest, RevokeExternalSessionRequest, RevokeExternalSessionResponse,
    UserInfoResponse, WebuiChangePasswordRequest, WebuiChangeUsernameRequest, WebuiChangeUsernameResponse,
    WebuiGenerateQrTokenResponse, WebuiResetPasswordResponse, WsTokenResponse,
};
pub use channel::{
    ApprovePairingRequest, BridgeResponse, ChannelAssistantSettingRequest, ChannelAssistantSettingResponse,
    ChannelDefaultModelSetting, ChannelPlatformSettingsResponse, ChannelSessionResponse, ChannelUserResponse,
    DisablePluginRequest, EnablePluginRequest, PairingRequestResponse, PairingRequestedPayload,
    PluginStatusChangedPayload, PluginStatusResponse, RejectPairingRequest, RevokeUserRequest,
    SyncChannelSettingsRequest, TestPluginExtraConfig, TestPluginRequest, TestPluginResponse, UserAuthorizedPayload,
};
pub use chat_file::ChatFileRef;
pub use confirmation::{
    ApprovalCheckQuery, ApprovalCheckResponse, ConfirmRequest, ConfirmationListResponse,
    MAX_PLAN_APPROVAL_FEEDBACK_CHARS, PlanApprovalDecisionRequest,
};
pub use connection_test::TestBedrockConnectionRequest;
pub use conversation::{
    ActiveCountResponse, AssistantConversationOverridesRequest, AssistantConversationRequest,
    CONVERSATION_ASSISTANT_RULES_APPLIED_EVENT, CONVERSATION_ASSISTANT_RULES_REBUILD_FAILED_EVENT,
    CONVERSATION_RUNTIME_READY_EVENT, CONVERSATION_RUNTIME_RESTORING_EVENT, CancelConversationRequest,
    CancelConversationResponse, CloneConversationRequest, ConversationArtifactKind, ConversationArtifactListResponse,
    ConversationArtifactResponse, ConversationArtifactStatus, ConversationAssistantIdentityResponse,
    ConversationAssistantRulesAppliedPayload, ConversationAssistantRulesRebuildFailedPayload,
    ConversationAssistantRulesStatusResponse, ConversationListResponse, ConversationMcpStatus,
    ConversationMcpStatusKind, ConversationNameUpdatedPayload, ConversationResponse,
    ConversationRuntimeLifecyclePayload, ConversationRuntimeStateKind, ConversationRuntimeSummary,
    CreateConversationRequest, EnsureConversationRuntimeResponse, ForkCapabilityView, ForkConversationRequest,
    ListConversationsQuery, ListMessagesQuery, McpRuntimeSnapshot, MessageListResponse, MessageResponse,
    MessageSearchItem, MessageSearchResponse, MessageStatusChangedPayload, PromptCapabilityView, SearchMessagesQuery,
    SendMessageRequest, SendMessageResponse, SessionRef, UpdateConversationArtifactRequest, UpdateConversationRequest,
};
pub use conversation_goal::{
    ConversationGoalDto, ConversationGoalStateResponse, ConversationGoalStatus, CreateOrUpdateConversationGoalRequest,
    DeleteConversationGoalResponse, GOAL_ERROR_INVALID_INPUT, GOAL_ERROR_INVALID_STATE, GOAL_ERROR_NOT_FOUND,
    GOAL_ERROR_UNSUPPORTED_CONVERSATION, GOAL_EVENT_CONTINUED, GOAL_EVENT_STATE_CHANGED, GOAL_EVENT_STOPPED,
    GoalContinuedPayload, GoalStateChangedPayload, GoalStoppedPayload,
};
pub use conversation_tools::{
    CONVERSATION_TOOLS_SCHEMA_VERSION, ConversationCliEnvelope, ConversationCliMeta, ConversationCreateAssistant,
    ConversationCreateRequest, ConversationCreateResponse, ConversationToolDescriptor, ConversationToolErrorCode,
    ConversationToolErrorPayload, ConversationToolName, conversation_tool_descriptor, conversation_tool_descriptors,
    tool_name_for_conversation_cli_path,
};
pub use cron::{
    CreateConversationCronRequest, CreateConversationCronResponse, CreateCronJobRequest, CronAgentConfigReadDto,
    CronAgentConfigWriteDto, CronJobExecutedEvent, CronJobMetadataDto, CronJobPayloadDto, CronJobRemovedPayload,
    CronJobResponse, CronJobStateDto, CronJobTargetDto, CronScheduleDto, HasSkillResponse, ListCronJobsQuery,
    RunNowResponse, SaveCronSkillRequest, UpdateConversationCronRequest, UpdateCronJobRequest,
};
pub use custom_agent::{
    AgentOverridesResponse, CustomAgentAdvancedOverrides, CustomAgentUpsertRequest, DeleteCustomAgentResponse,
    SetAgentOverridesRequest, SetEnabledRequest,
};
pub use elicitation::{ElicitationAction, ElicitationAnswerRequest};
pub use extension::{
    DisableExtensionRequest, EnableExtensionRequest, ExtensionSummaryResponse, GetI18nRequest, GetPermissionsRequest,
    GetRiskLevelRequest, HubExtensionListItem, HubExtensionListResponse, HubOperationResponse, HubUpdateInfo,
    InstallExtensionRequest, PermissionDetailResponse, PermissionSummaryResponse,
};
pub use file::{
    ContentEncoding, ContentMetadataRequest, CopyFailure, CopyFilesRequest, CopyFilesResponse, CopyTarget,
    DirOrFileResponse, FetchRemoteImageRequest, FileChangeInfoResponse, FileMetadataResponse, GetFileMetadataRequest,
    GetFilesByDirRequest, GetImageBase64Request, ListWorkspaceFilesRequest, OpenSystemFileRequest, ReadContentRequest,
    ReadFileRequest, ReadTextContentRequest, ReadTextContentResponse, RevealItemRequest, SnapshotBaselineRequest,
    SnapshotCompareResponse, SnapshotDiscardRequest, SnapshotInfoResponse, SnapshotMode, SnapshotStageRequest,
    SnapshotWorkspaceRequest, StreamQuery, TextEncoding, WorkspaceFlatFileResponse, WriteContentRequest,
    WriteFileRequest,
};
pub use lifecycle::{GitHubReleaseAsset, SystemInfoResponse, UpdateCheckRequest, UpdateCheckResult, UpdateReleaseInfo};
pub use mcp::{
    BatchImportMcpServersRequest, CreateMcpServerRequest, DetectedMcpServerEntry, DetectedMcpServerResponse,
    ImportMcpServerRequest, McpAuthMethod, McpConnectionTestErrorCode, McpConnectionTestResult, McpServerResponse,
    McpToolResponse, McpTransport, OAuthCheckStatusRequest, OAuthLoginRequest, OAuthLoginResponse, OAuthLogoutRequest,
    OAuthStatusResponse, TestMcpConnectionRequest, UpdateMcpServerRequest,
};
pub use office::{
    CellCoord, CellRange, ConversionResultDto, ConversionTarget, DocumentConversionRequest, DocumentConversionResponse,
    ExcelSheetData, ExcelSheetImage, ExcelWorkbookData, OfficecliInstallPlan, OfficecliInstallResponse, PptJsonData,
    PptSlideData, PreviewState, PreviewStatusEvent, PreviewUrlResponse, RefreshPreviewRequest, RefreshPreviewResponse,
    StartPreviewRequest, StopPreviewRequest,
};
pub use project::{
    AttachFolderRequest, ProjectDetailResponse, ProjectEntry, ProjectExplorer, ResolveRefRequest, ResolveRefResponse,
};
pub use provider::{
    BedrockAuthMethod, BedrockConfig, CreateProviderRequest, DetectProtocolRequest, DetectionSuggestion,
    FetchModelsAnonymousRequest, FetchModelsRequest, FetchModelsResponse, HealthStatus, KeyTestResult, ModelCapability,
    ModelHealthStatus, ModelImageInputCapability, ModelInfo, ModelOpenAiApiMode, ModelSettings, ModelType,
    MultiKeyResult, ProtocolDetectionResponse, ProviderHealthCheckErrorKind, ProviderHealthCheckRequest,
    ProviderHealthCheckResponse, ProviderResponse, SuggestionType, UpdateProviderRequest,
};
pub use remote_agent::{
    CreateRemoteAgentRequest, HandshakeResponse, RemoteAgentListItem, RemoteAgentResponse,
    TestRemoteAgentConnectionRequest, UpdateRemoteAgentRequest,
};
pub use response::{ApiResponse, ErrorResponse};
pub use runtime::{
    EnsureNodeRuntimeRequest, EnsureNodeRuntimeResponse, RuntimeFailureKind, RuntimeResourceKind, RuntimeStatusPayload,
    RuntimeStatusPhase, RuntimeStatusScope, RuntimeStatusScopeKind,
};
pub use session_tools::{
    SESSION_TOOLS_SCHEMA_VERSION, SessionCliEnvelope, SessionCliMeta, SessionDeliveryStatus, SessionMentionTarget,
    SessionMentionableQuery, SessionMentionableResponse, SessionMessageRateLimitedPayload, SessionRateGate,
    SessionSendMessageRequest, SessionSendMessageResponse, SessionToolDescriptor, SessionToolErrorCode,
    SessionToolErrorPayload, SessionToolName, session_tool_descriptor, session_tool_descriptors,
    tool_name_for_session_cli_path,
};
pub use shell::{
    CheckToolInstalledRequest, CheckToolInstalledResponse, DeepgramSpeechToTextConfig, OpenAISpeechToTextConfig,
    OpenExternalRequest, OpenFileRequest, OpenFolderWithRequest, ShowItemInFolderRequest, SpeechToTextConfig,
    SpeechToTextProvider, SpeechToTextResult, SttStreamClientMessage, SttStreamServerMessage, ToolType,
};
pub use sidebar::{
    ArchiveDeleteResult, MoveOrderRequest, OrderItemRefDto, RemoveProjectItem, RemoveProjectItemKind,
    RemoveProjectResult, SidebarGroup, SidebarItem, SidebarItemsResponse, SidebarResponse, SidebarScope,
    SidebarTeamItem,
};
pub use skill::{
    AddExternalPathRequest, DeleteSkillRequest, ExportSkillRequest, ExternalSkillSourceResponse,
    ImportSkillFailureResponse, ImportSkillRequest, ImportSkillResponse, ImportSkillUrlRequest,
    MaterializeSkillsRequest, MaterializeSkillsResponse, MaterializedSkillRef, NamedPathResponse,
    ReadAssistantRuleRequest, ReadBuiltinResourceRequest, ReadSkillInfoRequest, ReadSkillInfoResponse,
    RemoveExternalPathRequest, ScanForSkillsRequest, ScanForSkillsResponse, ScannedSkillResponse,
    SkillImportLimitsResponse, SkillImportRecordResponse, SkillImportUrlItem, SkillListItemResponse,
    SkillMarketInstallRequest, SkillMarketInstallResponse, SkillMarketItem, SkillMarketListQuery,
    SkillMarketListResponse, SkillMarketSourceKind, SkillMarketSourceResponse, SkillPathsResponse, SkillSourceResponse,
    WriteAssistantRuleRequest,
};
pub use skill_delivery::{SkillDelivery, SkillDeliveryMode, SkillDeliveryParse, parse_skill_delivery};
pub use skill_runtime::{
    RuntimeSkillFileQuery, RuntimeSkillFileResponse, RuntimeSkillListItem, RuntimeSkillListResponse,
    RuntimeSkillShowResponse, SKILL_RUNTIME_SCHEMA_VERSION, SkillRuntimeEnvelope, SkillRuntimeErrorCode,
    SkillRuntimeErrorPayload, SkillRuntimeMeta,
};
pub use system::{
    ClientPreferencesResponse, CurrentUserResponse, FeedbackDiagnosticsContextResponse,
    FeedbackDiagnosticsPrivacyResponse, FeedbackDiagnosticsProfileResponse, FeedbackDiagnosticsQuery,
    FeedbackDiagnosticsResponse, SystemSettingsResponse, UpdateClientPreferencesRequest, UpdateSettingsRequest,
};
pub use team::{
    AddAgentRequest, AssistantRulesMemberStatus, AutonomyStopReason, CancelTeamChildTurnRequest, CancelTeamRunRequest,
    CreateTeamRequest, InterruptTeamAgentRequest, PauseTeamSlotRequest, RemoveTaskSkillRequest, RenameAgentRequest,
    RenameTeamRequest, SendAgentMessageRequest, SendTeamMessageRequest, SetAgentRoleRequest, SetAgentSkillsRequest,
    SetAgentSkillsResponse, TEAM_ASSISTANT_RULES_UPDATED_EVENT, TEAM_AUTONOMY_SETTING_ENABLED,
    TEAM_AUTONOMY_SETTING_MAX_NO_PROGRESS, TEAM_AUTONOMY_SETTING_MAX_TURNS, TEAM_AUTONOMY_SETTING_MAX_WALL_CLOCK_HOURS,
    TEAM_LONG_RUN_GUIDANCE_KIND, TeamActivityCursor, TeamActivityItemResponse, TeamActivityKind,
    TeamActivityPageResponse, TeamAgentInput, TeamAgentRemovedPayload, TeamAgentRenamedPayload, TeamAgentResponse,
    TeamAgentRuntimeStatus, TeamAgentRuntimeStatusPayload, TeamAgentSkillsChangedPayload, TeamAgentSpawnedPayload,
    TeamAgentStatusPayload, TeamAssistantRulesUpdatedPayload, TeamAutonomyBudget, TeamAutonomyContinuedPayload,
    TeamAutonomyLongRunningDecisionRequest, TeamAutonomyLongRunningRequestedPayload, TeamAutonomyPendingLongRunning,
    TeamAutonomyStateChangedPayload, TeamAutonomyStateResponse, TeamAutonomyStoppedPayload, TeamChildTurnPayload,
    TeamContextResetAvailability, TeamContextResetCapability, TeamContextResetNotice, TeamContextResetResponse,
    TeamContextResetRuntimeStatus, TeamContextResetStatus, TeamInterruptAgentResponse, TeamInterruptOutcome,
    TeamListResponse, TeamLongRunGuidanceNotice, TeamMailboxChange, TeamMailboxChangedPayload,
    TeamMailboxMessageResponse, TeamMcpRuntimeConfig, TeamMcpSelection, TeamMessageEnqueueStatus, TeamQueuedPolicy,
    TeamResponse, TeamRunAckResponse, TeamRunPayload, TeamRunSource, TeamRunStateResponse, TeamRunStatus,
    TeamRunTargetRole, TeamRuntimeSeed, TeamSendMessageQueuedResponse, TeamSessionBinding, TeamSessionPhase,
    TeamSessionStatus, TeamSessionStatusPayload, TeamSkillAppliedSummary, TeamSkillCatalogEntry,
    TeamSkillCatalogResponse, TeamSkillRequestChange, TeamSkillRequestChangedPayload, TeamSkillRequestCreatedResponse,
    TeamSkillRequestDecisionRequest, TeamSkillRequestDecisionResponse, TeamSkillRequestListResponse,
    TeamSkillRequestResponse, TeamSkillRequestStatus, TeamSlotBlockedReason, TeamSlotWorkChangedPayload,
    TeamSlotWorkPayload, TeamSlotWorkState, TeamTaskChange, TeamTaskChangedPayload, TeamTaskResponse,
    TeammateMessagePayload, UpdateTeamAutonomyRequest, assistant_mcp_binding_fingerprint, compose_effective_rules,
    team_autonomy_enabled_from_preferences,
};
pub use team_mcp::{TEAM_MCP_SERVER_NAME, TeamMcpStdioConfig};
pub use team_tools::{
    TEAM_DESCRIBE_ASSISTANT_DESCRIPTION, TEAM_LIST_ASSISTANTS_DESCRIPTION, TEAM_SPAWN_AGENT_DESCRIPTION,
    TEAM_TOOLS_SCHEMA_VERSION, TeamToolCall, TeamToolCliEnvelope, TeamToolCliMeta, TeamToolContextResponse,
    TeamToolDescriptor, TeamToolErrorCode, TeamToolErrorPayload, TeamToolName, TeamToolPermission, TeamToolRole,
    TeamToolRuntimeCallRequest, TeamToolRuntimeCallResponse, TeamToolTransport, cli_command_for_tool,
    team_tool_descriptor, team_tool_descriptors, team_tool_descriptors_for_role, tool_name_for_cli_path,
};
pub use turn_activity::{
    ActivityDetailRef, ActivityProgress, ActivityToolProgress, BackgroundTaskKind, HeaderTitleKind,
    SUBAGENT_EXCERPT_MAX_CHARS, TURN_ACTIVITY_SCHEMA_VERSION, TURN_ACTIVITY_WS_EVENT, ThinkingSummaryEventData,
    TitleSource, ToolGroupKind, ToolProgressEventData, ToolStepKind, ToolUseSummaryEventData, TurnActivity,
    TurnActivityBlock, TurnActivityBlockKind, TurnActivityBlockStatus, TurnActivityCounts, TurnActivityHeader,
    TurnActivityListQuery, TurnActivityListResponse, TurnActivityStatus, TurnActivityStreamKind,
    TurnActivityStreamPayload, TurnActivitySubagent, TurnActivitySubagentStatus, TurnActivityToolLabel,
    WorkflowAgentProgress, WorkflowPhaseProgress, WorkflowToolSummary, normalize_subagent_excerpt,
    truncate_subagent_excerpt,
};
pub use websocket::WebSocketMessage;

#[cfg(test)]
mod public_contract_tests {
    use super::{AgentErrorResolution, AgentErrorResolutionKind, AgentErrorResolutionTarget};

    #[test]
    fn error_resolution_types_are_exported_from_crate_root() {
        let resolution = AgentErrorResolution::new(
            AgentErrorResolutionKind::Retry,
            Some(AgentErrorResolutionTarget::Feedback),
        );

        assert_eq!(resolution.kind, AgentErrorResolutionKind::Retry);
        assert_eq!(resolution.target, Some(AgentErrorResolutionTarget::Feedback));
    }
}
