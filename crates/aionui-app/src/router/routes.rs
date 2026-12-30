//! Top-level router assembly: middleware stack + module route merges.

use std::sync::Arc;
use std::time::Instant;

use axum::Json;
use axum::extract::DefaultBodyLimit;
use axum::extract::Request;
use axum::http::{HeaderName, HeaderValue, Method, StatusCode, header};
use axum::middleware::{Next, from_fn, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Router, middleware};
use tower_http::cors::{AllowOrigin, Any, CorsLayer};

use aionui_ai_agent::{
    RuntimeTokenScope, RuntimeTokenService, TEAM_RUNTIME_TOKEN_SESSION_GENERATION, agent_routes, remote_agent_routes,
};
use aionui_api_types::{ErrorResponse, WebSocketMessage};
use aionui_assets::{AssetRouterState, asset_routes};
use aionui_assistant::assistant_routes;
use aionui_auth::{
    AuthIdentityMode, AuthRouterState, AuthState, CORS_ORIGINS_ENV, IRuntimeTokenVerifier, OriginCheckState,
    OwnerReadyHook, RefreshCoalescer, SystemDefaultFilesystemAdopter, auth_middleware, auth_phase_header_middleware,
    auth_routes, csrf_middleware, origin_check_middleware, parse_allowed_origins, security_headers_middleware,
};
use aionui_channel::channel_routes;
#[cfg(feature = "weixin")]
use aionui_channel::weixin_login_route;
use aionui_common::ApiErrorLogContext;
use aionui_conversation::{
    ConversationRuntimeRouterState, conversation_ops_routes, conversation_routes, conversation_runtime_routes,
};
use aionui_cron::cron_routes;
use aionui_extension::{extension_routes, hub_routes, skill_routes};
use aionui_file::file_routes;
use aionui_mcp::mcp_routes;
use aionui_office::{office_proxy_routes, office_routes};
use aionui_project::project_routes;
use aionui_realtime::{
    NoopMessageRouter, SESSION_REVALIDATION_INTERVAL, WebSocketManager, WsHandlerState, ws_upgrade_handler,
};
use aionui_shell::shell_routes;
use aionui_sidebar::sidebar_routes;
use aionui_system::{ClientPrefService, connection_test_routes, system_routes};
use aionui_team::{TeamSessionService, team_routes};

use crate::services::AppServices;

use super::channel_restore::ChannelRestoreCoordinator;
use super::fs_monitor::spawn_fs_monitor;
use super::health::health_check;
use aionui_session_message::{session_message_routes, session_message_user_routes};
use aionui_skill_runtime::skill_runtime_routes;

use super::runtime_team_tools::{RuntimeTeamToolsState, runtime_team_tools_routes};
use super::scm_monitor::{CompositeMessageRouter, spawn_scm_monitor};
use super::state::{ModuleStates, RouterBuildError, build_module_states, build_session_revalidator, build_ws_state};
use super::trace::with_access_log;

pub struct RouterRuntime {
    pub client_pref_service: ClientPrefService,
    pub team_service: Arc<TeamSessionService>,
    /// Background realtime heartbeat loop. Aborted on drop so the loop never
    /// outlives the runtime that owns it.
    pub heartbeat_handle: Option<tokio::task::JoinHandle<()>>,
    /// Background periodic WS session re-validation loop (BUG-145 low 3,
    /// P5-687). Aborted on drop so it never outlives the runtime.
    pub session_revalidation_handle: Option<tokio::task::JoinHandle<()>>,
    /// Background channel plugin restore coordinator (BUG-121). Aborted on
    /// drop so a pending-owner wait or reconcile loop never outlives the
    /// runtime.
    pub channel_restore_handle: Option<tokio::task::JoinHandle<()>>,
    /// Fired by the loopback graceful-shutdown endpoint (`/internal/shutdown`,
    /// P5-1646). `run_server` selects on `notified()` alongside the OS-signal
    /// future to enter the same graceful-shutdown path.
    pub local_shutdown_notify: Arc<tokio::sync::Notify>,
}

impl Drop for RouterRuntime {
    fn drop(&mut self) {
        if let Some(handle) = self.heartbeat_handle.take() {
            handle.abort();
        }
        if let Some(handle) = self.session_revalidation_handle.take() {
            handle.abort();
        }
        if let Some(handle) = self.channel_restore_handle.take() {
            handle.abort();
        }
    }
}

/// Env kill switch for the realtime heartbeat loop: enabled by default; only
/// explicit `0` / `false` / `off` / `no` disables it.
const REALTIME_HEARTBEAT_ENV: &str = "AIONUI_REALTIME_HEARTBEAT";

fn heartbeat_enabled_from(value: Option<&str>) -> bool {
    !matches!(
        value.map(|v| v.trim().to_ascii_lowercase()).as_deref(),
        Some("0" | "false" | "off" | "no")
    )
}

async fn forward_event_bus_to_websocket(
    mut event_rx: tokio::sync::broadcast::Receiver<WebSocketMessage<serde_json::Value>>,
    ws_manager: Arc<WebSocketManager>,
) {
    loop {
        let event = match event_rx.recv().await {
            Ok(event) => event,
            Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                tracing::warn!(
                    skipped,
                    "websocket event bus bridge lagged; skipped stale events and will continue"
                );
                continue;
            }
            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
        };

        if let Some(user_id) = event
            .data
            .get("user_id")
            .and_then(|value| value.as_str())
            .map(str::to_owned)
        {
            ws_manager.broadcast_to_user(&user_id, event);
        } else if is_global_websocket_event(&event.name) {
            ws_manager.broadcast_all(event);
        } else {
            tracing::warn!(
                event_name = %event.name,
                "dropping websocket event without user_id; add user_id to payload or whitelist explicit global event"
            );
        }
    }
}

/// Create the application router with all routes and global middleware.
///
/// Middleware stack (outermost → innermost):
/// 1. Security response headers (X-Frame-Options, etc.)
/// 2. CSRF protection (Double Submit Cookie)
/// 3. Route handlers (auth routes + system routes + conversation routes + file routes + health check)
pub async fn create_router(services: &AppServices) -> Result<Router, RouterBuildError> {
    let (router, _runtime) = create_router_with_runtime(services).await?;
    Ok(router)
}

/// Create the application router and return runtime handles needed by
/// background services started outside the router tree.
pub async fn create_router_with_runtime(services: &AppServices) -> Result<(Router, RouterRuntime), RouterBuildError> {
    let boot = Instant::now();
    tracing::info!("startup: router assembly started");

    // Bridge event bus → WebSocket manager: forward all broadcast events
    // to connected WebSocket clients.
    let event_rx = services.event_bus.subscribe();
    let ws_manager = services.ws_manager.clone();
    tokio::spawn(forward_event_bus_to_websocket(event_rx, ws_manager));

    let (states, channel_components) = build_module_states(services).await?;
    let client_pref_service = states.system.client_pref_service.clone();
    let team_service = states.team.service.clone();
    tracing::info!(elapsed_ms = boot.elapsed().as_millis(), "startup: module states built");

    // Start channel orchestrator (message loop)
    tokio::spawn(
        channel_components
            .orchestrator
            .run(channel_components.message_rx, channel_components.confirm_rx),
    );
    tracing::info!(
        elapsed_ms = boot.elapsed().as_millis(),
        "startup: channel orchestrator spawned"
    );

    // Restore enabled channel plugins (starts receiving IM messages).
    // BUG-121: the coordinator resolves the owner (AionPro four states), waits
    // for a login/provisioning notification while pending, restores each owner
    // at most once, then reconciles enabled plugins every 60s. The task handle
    // lives on RouterRuntime so Drop aborts it.
    let chan_mgr = channel_components.manager;
    let chan_factory = channel_components.plugin_factory;
    let owner_resolution = channel_components.owner_resolution;
    let channel_restore_coordinator = Arc::new(ChannelRestoreCoordinator::production(
        services.user_repo.clone(),
        services.identity_mode,
        chan_mgr,
        chan_factory,
    ));
    let owner_ready_hook: Arc<OwnerReadyHook> = {
        let coordinator = Arc::clone(&channel_restore_coordinator);
        Arc::new(move |_user_id: &str| coordinator.notify_owner_ready())
    };
    let channel_restore_handle = Some(tokio::spawn(
        Arc::clone(&channel_restore_coordinator).run(owner_resolution),
    ));
    tracing::info!(
        elapsed_ms = boot.elapsed().as_millis(),
        "startup: channel plugin restore scheduled"
    );

    tracing::info!(
        elapsed_ms = boot.elapsed().as_millis(),
        "startup: route tree build started"
    );
    // Spawn the Project Explorer filesystem monitor and install its inbound
    // router (fs/* frames). Built here — inside the runtime — because the actor
    // runs as a background task. The sync test-only assembly path keeps a no-op.
    let fs_router = spawn_fs_monitor(Arc::new(services.project_service.clone()), services.ws_manager.clone());
    // Source control shares the connection but owns its own envelope name, so the
    // two inbound routers are composed behind the realtime layer's single slot.
    let scm_router = spawn_scm_monitor(
        Arc::new(services.project_service.clone()),
        services.ws_manager.clone(),
        services.conversation_repo.clone(),
    );
    let inbound_router: Arc<dyn aionui_realtime::MessageRouter> = match scm_router {
        Some(scm) => Arc::new(CompositeMessageRouter::new(vec![fs_router, scm])),
        None => fs_router,
    };
    let ws_state = build_ws_state(services, inbound_router);

    // BUG-150: run the realtime heartbeat loop for connections that opted in
    // (`?heartbeat=1`); unmarked connections are skipped by heartbeat_tick.
    // `create_router` drops the returned runtime immediately, which aborts
    // this loop — only `create_router_with_runtime` (production) keeps it alive.
    let heartbeat_handle = if heartbeat_enabled_from(std::env::var(REALTIME_HEARTBEAT_ENV).ok().as_deref()) {
        ws_state.manager.start_heartbeat_once(ws_state.token_validator.clone())
    } else {
        None
    };
    tracing::info!(
        heartbeat_started = heartbeat_handle.is_some(),
        "realtime heartbeat wiring"
    );

    // BUG-145 low 3 (P5-687): periodic session re-validation for authenticated
    // (non-local) modes, independent of `?heartbeat=1` and the heartbeat kill
    // switch. Local mode returns None and never starts the loop.
    let session_revalidation_handle = build_session_revalidator(services).and_then(|revalidator| {
        ws_state
            .manager
            .start_session_revalidation_once(revalidator, SESSION_REVALIDATION_INTERVAL)
    });
    tracing::info!(
        session_revalidation_started = session_revalidation_handle.is_some(),
        "realtime session revalidation wiring"
    );

    // Snapshot housekeeping: sweep leftover `aionui-snapshot-*` repos at boot,
    // then hourly. Blocking fs work goes to the blocking pool and a failure is
    // only logged — it must never block or fail startup.
    let snapshot_service = states.file.snapshot_service.clone();
    tokio::spawn(async move {
        loop {
            let service = snapshot_service.clone();
            if let Err(e) = tokio::task::spawn_blocking(move || service.cleanup_stale_snapshots()).await {
                tracing::warn!(error = %e, "snapshot cleanup task failed");
            }
            tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
        }
    });

    let local_shutdown_notify = Arc::new(tokio::sync::Notify::new());
    let router = create_router_with_all_state_and_owner_hook(
        services,
        states,
        ws_state,
        Some(owner_ready_hook),
        local_shutdown_notify.clone(),
    );
    tracing::info!(
        elapsed_ms = boot.elapsed().as_millis(),
        "startup: router assembly completed"
    );
    Ok((
        router,
        RouterRuntime {
            client_pref_service,
            team_service,
            heartbeat_handle,
            session_revalidation_handle,
            channel_restore_handle,
            local_shutdown_notify,
        },
    ))
}

/// Create the application router with custom module states.
///
/// Used for testing when specific service overrides are needed
/// (e.g. injecting a mock HTTP server URL for version check).
pub fn create_router_with_states(services: &AppServices, states: ModuleStates) -> Router {
    // No-op inbound router: this sync assembly path is for HTTP-focused tests and
    // does not spawn the fs monitor (which requires a runtime task).
    let ws_state = build_ws_state(services, Arc::new(NoopMessageRouter));
    create_router_with_all_state(services, states, ws_state)
}

/// Create the application router with custom module states and WebSocket state.
///
/// Full-control variant used by tests that need to override
/// module services and WebSocket behaviour.
pub fn create_router_with_all_state(services: &AppServices, states: ModuleStates, ws_state: WsHandlerState) -> Router {
    create_router_with_all_state_and_owner_hook(services, states, ws_state, None, Arc::new(tokio::sync::Notify::new()))
}

/// Same as [`create_router_with_all_state`], with an optional owner-ready hook
/// wired into the auth routes (BUG-121). Only the runtime assembly path passes
/// a hook; test/sync paths pass `None`. `local_shutdown_notify` is fired by the
/// loopback graceful-shutdown endpoint (mounted only when the launcher passed
/// `AIONCORE_SHUTDOWN_TOKEN`, P5-1646).
fn create_router_with_all_state_and_owner_hook(
    services: &AppServices,
    states: ModuleStates,
    ws_state: WsHandlerState,
    owner_ready_hook: Option<Arc<OwnerReadyHook>>,
    local_shutdown_notify: Arc<tokio::sync::Notify>,
) -> Router {
    let boot = Instant::now();
    tracing::info!("startup: route tree build with states started");
    // BUG-145 R1: explicit Origin allowlist for non-local CORS/CSRF guards.
    let allowed_origins = Arc::new(parse_allowed_origins(std::env::var(CORS_ORIGINS_ENV).ok().as_deref()));

    let auth_state = AuthRouterState {
        jwt_service: services.jwt_service.clone(),
        refresh_coalescer: RefreshCoalescer::new(),
        user_repo: services.user_repo.clone(),
        fs_adopter: Some(Arc::new(SkillFilesystemAdopter {
            skill_paths: services.skill_paths.clone(),
            skill_repo: services.skill_repo.clone(),
        })),
        cookie_config: services.cookie_config.clone(),
        qr_token_store: services.qr_token_store.clone(),
        identity_mode: auth_identity_mode(services.identity_mode),
        bootstrap_secret: services.bootstrap_secret.clone(),
        session_revoked_hook: {
            let ws_manager = services.ws_manager.clone();
            let conversation_service = states.conversation.service.clone();
            let team_service = states.team.service.clone();
            let channel_manager = states.channel.manager.clone();
            let channel_session_manager = states.channel.session_manager.clone();
            let office_watch_manager = states.office.watch_manager.clone();
            Some(Arc::new(move |user_id: &str| {
                ws_manager.disconnect_user(user_id, "session revoked");
                let stopped_team_sessions = team_service.stop_sessions_for_user(user_id);
                if stopped_team_sessions > 0 {
                    tracing::info!(
                        user_id = %user_id,
                        stopped_team_sessions,
                        "stopped team sessions after session revocation"
                    );
                }
                let user_id = user_id.to_owned();
                let conversation_service = conversation_service.clone();
                let channel_manager = channel_manager.clone();
                let channel_session_manager = channel_session_manager.clone();
                let office_watch_manager = office_watch_manager.clone();
                tokio::spawn(async move {
                    channel_manager.shutdown_for_user(&user_id).await;
                    office_watch_manager.stop_all_for_user(&user_id);
                    if let Err(err) = channel_session_manager.clear_all_sessions(&user_id).await {
                        tracing::warn!(
                            user_id = %user_id,
                            error = %err,
                            "failed to clear channel sessions after session revocation"
                        );
                    }
                    if let Err(err) = conversation_service.terminate_runtime_for_user(&user_id).await {
                        tracing::warn!(
                            user_id = %user_id,
                            error = %err,
                            "failed to terminate runtimes after session revocation"
                        );
                    }
                });
            }))
        },
        owner_ready_hook,
        local: services.local,
        aionpro_mode: services.identity_mode == crate::config::IdentityMode::AionPro,
    };

    let auth_mw_state = AuthState {
        jwt_service: services.jwt_service.clone(),
        user_repo: services.user_repo.clone(),
        identity_mode: auth_identity_mode(services.identity_mode),
        runtime_token_verifier: Some(Arc::new(ConversationHelperTokenVerifier {
            runtime_token_service: services.runtime_token_service.clone(),
        })),
    };

    // System routes protected by auth middleware
    let system_authenticated =
        system_routes(states.system).route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));

    // Conversation routes protected by auth middleware
    let conversation_authenticated = conversation_routes(states.conversation.clone())
        .route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));

    let conversation_ops_authenticated = conversation_ops_routes(states.conversation)
        .route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));

    // Remote agent routes protected by auth middleware
    let remote_agent_authenticated = remote_agent_routes(states.remote_agent)
        .route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));

    // Unified agent listing/refresh/test routes protected by auth middleware
    let agent_authenticated =
        agent_routes(states.agent).route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));

    // Connection test routes (Bedrock, Gemini) protected by auth middleware
    let connection_test_authenticated = connection_test_routes(states.connection_test)
        .route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));

    // File routes protected by auth middleware
    let file_authenticated =
        file_routes(states.file).route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));

    // Project control-plane routes protected by auth middleware
    let project_authenticated =
        project_routes(states.project).route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));

    // Sidebar read + ordering routes protected by auth middleware
    let sidebar_authenticated =
        sidebar_routes(states.sidebar).route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));

    // MCP routes protected by auth middleware
    let mcp_authenticated =
        mcp_routes(states.mcp).route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));

    // Extension routes protected by auth middleware
    let extension_authenticated =
        extension_routes(states.extension).route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));

    // Hub routes protected by auth middleware
    let hub_authenticated =
        hub_routes(states.hub).route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));

    // Skill routes protected by auth middleware
    let skill_authenticated =
        skill_routes(states.skill).route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));

    // Channel routes protected by auth middleware
    #[cfg(feature = "weixin")]
    let weixin_login_authenticated = weixin_login_route(states.channel.clone())
        .route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));
    let channel_authenticated =
        channel_routes(states.channel).route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));

    // Team routes protected by auth middleware
    let team_authenticated =
        team_routes(states.team.clone()).route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));

    // Cron routes protected by auth middleware
    let cron_authenticated =
        cron_routes(states.cron).route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));

    // Office routes protected by auth middleware
    let office_authenticated =
        office_routes(states.office.clone()).route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));

    // Shell + STT routes protected by auth middleware
    let shell_authenticated =
        shell_routes(states.shell).route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));

    // Assistant routes protected by auth middleware (T1a skeleton: all
    // handlers return 500 "not implemented"; T1b wires real service)
    let assistant_authenticated =
        assistant_routes(states.assistant).route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));

    // Office proxy routes serve iframe content but still require auth so
    // preview ports remain scoped to the active Core user.
    let office_proxy =
        office_proxy_routes(states.office).route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));
    let public_assets = asset_routes(AssetRouterState::default());

    // WebSocket upgrade route — exempt from CSRF (no cookie-based
    // double-submit) but still gets security response headers. Non-local
    // modes additionally validate the upgrade request's Origin against Host /
    // the explicit allowlist (BUG-145 R1/R5); local stays untouched.
    let ws_routes = Router::new().route("/ws", get(ws_upgrade_handler)).with_state(ws_state);
    let ws_routes = if services.local {
        ws_routes
    } else {
        ws_routes.layer(from_fn_with_state(
            OriginCheckState {
                allowed_origins: Arc::clone(&allowed_origins),
                check_all_methods: true,
            },
            origin_check_middleware,
        ))
    };
    let runtime_team_tools = runtime_team_tools_routes(RuntimeTeamToolsState {
        team_service: states.team.service.clone(),
        runtime_token_service: services.runtime_token_service.clone(),
    });
    // Runtime routes authenticate on their own token header — deliberately NOT
    // behind auth_middleware, same as runtime_team_tools.
    let session_message_runtime = session_message_routes(states.session_message.clone());
    // Agent-facing `conversation create`. Same runtime-token self-authentication
    // as the two groups above, so it is also mounted after the CSRF layer.
    let conversation_runtime = conversation_runtime_routes(ConversationRuntimeRouterState {
        service: services.conversation_service.clone(),
        runtime_token_service: services.runtime_token_service.clone(),
    });
    // Channel A. Same runtime-token self-authentication: the caller is an agent
    // process holding a conversation-scoped token, not a browser session.
    let skill_runtime = skill_runtime_routes(states.skill_runtime);
    // The `@@` picker's outlet goes through ordinary user auth.
    let session_message_authenticated = session_message_user_routes(states.session_message)
        .route_layer(from_fn_with_state(auth_mw_state.clone(), auth_middleware));
    tracing::info!(elapsed_ms = boot.elapsed().as_millis(), "startup: route groups built");

    // Antigravity permission hook callback. Deliberately NOT behind
    // auth_middleware: the hook is a local process with no user session and
    // presents a per-conversation token instead (checked in the handler).
    let antigravity_hook = crate::router::antigravity_hook::antigravity_hook_routes(
        crate::router::antigravity_hook::AntigravityHookRouterState {
            task_manager: services.worker_task_manager.clone(),
            tokens: services.antigravity_hook_tokens.clone(),
        },
    );

    let router = Router::new()
        .merge(antigravity_hook)
        .route("/health", get(health_check))
        .merge(auth_routes(auth_state))
        .merge(system_authenticated)
        .merge(conversation_authenticated)
        .merge(conversation_ops_authenticated)
        .merge(remote_agent_authenticated)
        .merge(agent_authenticated)
        .merge(connection_test_authenticated)
        .merge(file_authenticated)
        .merge(project_authenticated)
        .merge(sidebar_authenticated)
        .merge(mcp_authenticated)
        .merge(extension_authenticated)
        .merge(hub_authenticated)
        .merge(skill_authenticated)
        .merge(skill_runtime)
        .merge(channel_authenticated)
        .merge(team_authenticated)
        .merge(cron_authenticated)
        .merge(office_authenticated)
        .merge(shell_authenticated)
        .merge(assistant_authenticated)
        .merge(session_message_authenticated);

    // Conditionally merge WeChat login SSE route (feature-gated)
    #[cfg(feature = "weixin")]
    let router = router.merge(weixin_login_authenticated);

    let router = if services.identity_mode.is_local() {
        router
    } else {
        router
            .layer(from_fn_with_state(services.cookie_config.clone(), csrf_middleware))
            .layer(from_fn_with_state(
                OriginCheckState {
                    allowed_origins: Arc::clone(&allowed_origins),
                    check_all_methods: false,
                },
                origin_check_middleware,
            ))
    }
    .merge(ws_routes)
    .merge(runtime_team_tools)
    .merge(session_message_runtime)
    .merge(conversation_runtime)
    .merge(office_proxy)
    .merge(public_assets);
    // P5-1646 (P1.2): loopback graceful-shutdown endpoint, mounted ONLY when
    // the launcher passed a non-empty AIONCORE_SHUTDOWN_TOKEN. Self-
    // authenticated (loopback + token header), outside auth_middleware and
    // outside the /api/* proxy surface; an old launcher gets no route (404).
    let router = match crate::router::local_shutdown::local_shutdown_token_from_env() {
        Some(token) => router.merge(crate::router::local_shutdown::local_shutdown_routes(
            crate::router::local_shutdown::LocalShutdownRouterState {
                token,
                notify: local_shutdown_notify,
            },
        )),
        None => router,
    };
    let router = router.layer(middleware::from_fn(security_headers_middleware));

    // BUG-145 Phase 1 capability header: non-local modes advertise that this
    // build carries the P1 auth hardening (used by AionUi's remote-bind probe).
    let router = if services.identity_mode.is_local() {
        router
    } else {
        router.layer(from_fn(auth_phase_header_middleware))
    };

    // Raise the default request body limit from axum's 2MB default to
    // `BODY_LIMIT` (10MB). Routes that need a larger cap (e.g. `/api/fs/upload`)
    // disable this default and install their own `RequestBodyLimitLayer`.
    let router = router.layer(DefaultBodyLimit::max(aionui_common::constants::BODY_LIMIT));
    let router = router.layer(middleware::from_fn(normalize_boundary_error_response));

    let router = with_access_log(router);
    tracing::info!(
        elapsed_ms = boot.elapsed().as_millis(),
        "startup: route tree build with states completed"
    );

    if services.identity_mode.is_local() {
        let cors = CorsLayer::new()
            .allow_origin(Any)
            .allow_methods([
                Method::GET,
                Method::POST,
                Method::PUT,
                Method::PATCH,
                Method::DELETE,
                Method::OPTIONS,
            ])
            .allow_headers(Any);
        router.layer(cors)
    } else {
        // BUG-145 R1: non-local modes are same-origin by default. Cross-origin
        // credentialed access is only enabled for the explicit
        // AIONUI_CORS_ORIGINS allowlist (never reflect arbitrary Origins).
        let origins: Vec<HeaderValue> = allowed_origins
            .iter()
            .filter_map(|origin| HeaderValue::from_str(origin).ok())
            .collect();
        if origins.is_empty() {
            router
        } else {
            let cors = CorsLayer::new()
                .allow_origin(AllowOrigin::list(origins))
                .allow_credentials(true)
                .allow_methods([
                    Method::GET,
                    Method::POST,
                    Method::PUT,
                    Method::PATCH,
                    Method::DELETE,
                    Method::OPTIONS,
                ])
                .allow_headers([
                    header::CONTENT_TYPE,
                    header::AUTHORIZATION,
                    HeaderName::from_static("x-csrf-token"),
                ]);
            router.layer(cors)
        }
    }
}

/// Adapter running the on-disk side of AionUi → AionPro adoption over the
/// skill filesystem (auth crate cannot depend on the extension/filesystem).
struct SkillFilesystemAdopter {
    skill_paths: Arc<aionui_extension::SkillPaths>,
    skill_repo: Arc<dyn aionui_db::ISkillRepository>,
}

#[async_trait::async_trait]
impl SystemDefaultFilesystemAdopter for SkillFilesystemAdopter {
    async fn adopt_filesystem(&self, adopter_user_id: &str) {
        aionui_extension::fs_adopt::adopt_user_filesystem(
            self.skill_paths.as_ref(),
            self.skill_repo.as_ref(),
            adopter_user_id,
        )
        .await;
    }
}

/// Adapter exposing the agent runtime's token service to the auth middleware
/// as the conversation-helper credential channel (aionui-auth cannot depend on
/// aionui-ai-agent, so the binding happens here in the composition layer).
struct ConversationHelperTokenVerifier {
    runtime_token_service: Arc<RuntimeTokenService>,
}

impl IRuntimeTokenVerifier for ConversationHelperTokenVerifier {
    fn verify_conversation_helper(&self, token: &str, user_id: &str, conversation_id: &str) -> bool {
        self.runtime_token_service
            .validate(
                Some(token),
                user_id,
                conversation_id,
                RuntimeTokenScope::ConversationHelper,
                TEAM_RUNTIME_TOKEN_SESSION_GENERATION,
            )
            .is_ok()
    }
}

fn auth_identity_mode(identity_mode: crate::config::IdentityMode) -> AuthIdentityMode {
    match identity_mode {
        crate::config::IdentityMode::Local => AuthIdentityMode::Local,
        crate::config::IdentityMode::WebUi => AuthIdentityMode::UserSession,
        crate::config::IdentityMode::AionPro => AuthIdentityMode::AionPro,
    }
}

fn is_global_websocket_event(event_name: &str) -> bool {
    matches!(
        event_name,
        "runtime.statusChanged" | "extensions.lifecycle" | "hub.state-changed"
    )
}

async fn normalize_boundary_error_response(request: Request, next: Next) -> Response {
    let response = next.run(request).await;
    if response.status().is_success() || response_has_json_content_type(&response) {
        return response;
    }

    let status = response.status();
    let Some((error, code)) = boundary_error_for_status(status) else {
        return response;
    };

    let original_headers = response.headers().clone();
    let mut normalized = (status, Json(ErrorResponse::new(error, code))).into_response();
    normalized.extensions_mut().insert(ApiErrorLogContext {
        code,
        message: error.to_owned(),
    });
    for (name, value) in original_headers.iter() {
        if *name != header::CONTENT_TYPE && *name != header::CONTENT_LENGTH {
            normalized.headers_mut().insert(name, value.clone());
        }
    }
    normalized
}

fn response_has_json_content_type(response: &Response) -> bool {
    response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|content_type| content_type.starts_with("application/json"))
}

fn boundary_error_for_status(status: StatusCode) -> Option<(&'static str, &'static str)> {
    match status {
        StatusCode::BAD_REQUEST => Some(("Bad request.", "BAD_REQUEST")),
        StatusCode::UNAUTHORIZED => Some(("Unauthorized.", "UNAUTHORIZED")),
        StatusCode::FORBIDDEN => Some(("Forbidden.", "FORBIDDEN")),
        StatusCode::NOT_FOUND => Some(("Route not found.", "NOT_FOUND")),
        StatusCode::METHOD_NOT_ALLOWED => Some(("Method not allowed.", "METHOD_NOT_ALLOWED")),
        StatusCode::CONFLICT => Some(("Conflict.", "CONFLICT")),
        StatusCode::GONE => Some(("Gone.", "GONE")),
        StatusCode::PAYLOAD_TOO_LARGE => Some(("Request body is too large.", "PAYLOAD_TOO_LARGE")),
        StatusCode::UNSUPPORTED_MEDIA_TYPE => Some(("Unsupported media type.", "UNSUPPORTED_MEDIA_TYPE")),
        StatusCode::UNPROCESSABLE_ENTITY => Some(("Unprocessable entity.", "UNPROCESSABLE_ENTITY")),
        StatusCode::TOO_MANY_REQUESTS => Some(("Rate limited", "RATE_LIMITED")),
        StatusCode::INTERNAL_SERVER_ERROR => Some(("Internal server error.", "INTERNAL_ERROR")),
        StatusCode::BAD_GATEWAY => Some(("Upstream service unavailable.", "BAD_GATEWAY")),
        StatusCode::GATEWAY_TIMEOUT => Some(("Request timed out.", "GATEWAY_TIMEOUT")),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use aionui_api_types::WebSocketMessage;
    use aionui_realtime::{BroadcastEventBus, EventBroadcaster, WebSocketManager, WsOutbound};
    use axum::http::StatusCode;
    use serde_json::json;

    use super::{
        boundary_error_for_status, create_router_with_runtime, forward_event_bus_to_websocket, heartbeat_enabled_from,
        is_global_websocket_event,
    };
    use crate::config::AppConfig;
    use crate::services::AppServices;

    #[test]
    fn boundary_error_for_status_covers_common_fallback_statuses() {
        let cases = [
            (StatusCode::BAD_REQUEST, "BAD_REQUEST"),
            (StatusCode::UNAUTHORIZED, "UNAUTHORIZED"),
            (StatusCode::FORBIDDEN, "FORBIDDEN"),
            (StatusCode::NOT_FOUND, "NOT_FOUND"),
            (StatusCode::METHOD_NOT_ALLOWED, "METHOD_NOT_ALLOWED"),
            (StatusCode::CONFLICT, "CONFLICT"),
            (StatusCode::GONE, "GONE"),
            (StatusCode::PAYLOAD_TOO_LARGE, "PAYLOAD_TOO_LARGE"),
            (StatusCode::UNSUPPORTED_MEDIA_TYPE, "UNSUPPORTED_MEDIA_TYPE"),
            (StatusCode::UNPROCESSABLE_ENTITY, "UNPROCESSABLE_ENTITY"),
            (StatusCode::TOO_MANY_REQUESTS, "RATE_LIMITED"),
            (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR"),
            (StatusCode::BAD_GATEWAY, "BAD_GATEWAY"),
            (StatusCode::GATEWAY_TIMEOUT, "GATEWAY_TIMEOUT"),
        ];

        for (status, code) in cases {
            let (_, actual_code) = boundary_error_for_status(status).expect("status should be normalized");
            assert_eq!(actual_code, code);
        }
    }

    #[test]
    fn extension_enablement_events_are_user_scoped() {
        assert!(!is_global_websocket_event("extensions.state-changed"));
        assert!(is_global_websocket_event("extensions.lifecycle"));
    }

    #[tokio::test]
    async fn create_router_with_runtime_exposes_team_service_for_background_coordinators() {
        let db = aionui_db::init_database_memory().await.unwrap();
        let services = AppServices::from_config_for_tests(db, &AppConfig::default())
            .await
            .unwrap();

        let (_router, runtime) = create_router_with_runtime(&services)
            .await
            .expect("router runtime should build");
        assert!(
            runtime.heartbeat_handle.is_some(),
            "heartbeat loop starts by default when AIONUI_REALTIME_HEARTBEAT is unset"
        );
    }

    #[test]
    fn heartbeat_enabled_from_defaults_on_and_only_kill_switch_disables() {
        for enabled in [
            None,
            Some(""),
            Some("1"),
            Some("true"),
            Some("on"),
            Some("yes"),
            Some("anything"),
        ] {
            assert!(heartbeat_enabled_from(enabled), "{enabled:?}");
        }
        for disabled in ["0", "false", "FALSE", " off ", "No"] {
            assert!(!heartbeat_enabled_from(Some(disabled)), "{disabled:?}");
        }
    }

    #[tokio::test]
    async fn router_runtime_drop_aborts_heartbeat_task() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let db = aionui_db::init_database_memory().await.unwrap();
        let services = AppServices::from_config_for_tests(db, &AppConfig::default())
            .await
            .unwrap();
        let (_router, mut runtime) = create_router_with_runtime(&services)
            .await
            .expect("router runtime should build");

        let dropped = Arc::new(AtomicBool::new(false));
        let flag = dropped.clone();
        let handle = tokio::spawn(async move {
            let _flag = DropFlag(flag);
            std::future::pending::<()>().await;
        });
        // Let the spawned task run once so the DropFlag guard is created.
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        if let Some(previous) = runtime.heartbeat_handle.replace(handle) {
            previous.abort();
        }

        drop(runtime);
        for _ in 0..100 {
            if dropped.load(Ordering::SeqCst) {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("RouterRuntime::drop must abort the heartbeat task");
    }

    #[tokio::test]
    async fn router_runtime_drop_aborts_channel_restore_task() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let db = aionui_db::init_database_memory().await.unwrap();
        let services = AppServices::from_config_for_tests(db, &AppConfig::default())
            .await
            .unwrap();
        let (_router, mut runtime) = create_router_with_runtime(&services)
            .await
            .expect("router runtime should build");

        let dropped = Arc::new(AtomicBool::new(false));
        let flag = dropped.clone();
        let handle = tokio::spawn(async move {
            let _flag = DropFlag(flag);
            std::future::pending::<()>().await;
        });
        // Let the spawned task run once so the DropFlag guard is created.
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        if let Some(previous) = runtime.channel_restore_handle.replace(handle) {
            previous.abort();
        }

        drop(runtime);
        for _ in 0..100 {
            if dropped.load(Ordering::SeqCst) {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("RouterRuntime::drop must abort the channel restore task");
    }

    #[tokio::test]
    async fn websocket_event_bridge_continues_after_receiver_lag() {
        let event_bus = BroadcastEventBus::new(2);
        let event_rx = event_bus.subscribe();
        let ws_manager = Arc::new(WebSocketManager::new());
        let (outbound_tx, mut outbound_rx) = tokio::sync::mpsc::channel(8);
        ws_manager.add_client_for_user("user-a".into(), "token".into(), outbound_tx);

        for sequence in 1..=3 {
            event_bus.broadcast(WebSocketMessage::new(
                "test.beforeLag",
                json!({"user_id": "user-a", "sequence": sequence}),
            ));
        }

        let bridge = tokio::spawn(forward_event_bus_to_websocket(event_rx, ws_manager));
        event_bus.broadcast(WebSocketMessage::new(
            "test.afterLag",
            json!({"user_id": "user-a", "sequence": 4}),
        ));

        let delivered = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                match outbound_rx.recv().await {
                    Some(WsOutbound::Text(text)) => {
                        let event: serde_json::Value = serde_json::from_str(&text).unwrap();
                        if event["name"] == "test.afterLag" {
                            break event;
                        }
                    }
                    other => panic!("expected a text websocket event, got {other:?}"),
                }
            }
        })
        .await
        .expect("the bridge should deliver events after recovering from lag");

        assert_eq!(delivered["data"]["sequence"], 4);
        bridge.abort();
    }

    // P5-1612: assistant-rules events embed the owning user_id and are routed
    // to that user only; without user_id the event is not whitelisted and the
    // bridge keeps dropping it.
    #[tokio::test]
    async fn websocket_bridge_routes_assistant_rules_events_by_user_id_only() {
        let event_bus = BroadcastEventBus::new(16);
        let event_rx = event_bus.subscribe();
        let ws_manager = Arc::new(WebSocketManager::new());
        let (user_a_tx, mut user_a_rx) = tokio::sync::mpsc::channel(8);
        let (user_b_tx, mut user_b_rx) = tokio::sync::mpsc::channel(8);
        ws_manager.add_client_for_user("user-a".into(), "token-a".into(), user_a_tx);
        ws_manager.add_client_for_user("user-b".into(), "token-b".into(), user_b_tx);

        let bridge = tokio::spawn(forward_event_bus_to_websocket(event_rx, ws_manager));

        event_bus.broadcast(WebSocketMessage::new(
            "team.assistantRulesUpdated",
            json!({
                "team_id": "team-1",
                "assistant_id": "assistant-a",
                "updated_at": 1,
                "members": [],
                "user_id": "user-a",
            }),
        ));
        event_bus.broadcast(WebSocketMessage::new(
            "team.assistantRulesUpdated",
            json!({
                "team_id": "team-1",
                "assistant_id": "assistant-a",
                "updated_at": 2,
                "members": [],
            }),
        ));

        let delivered = tokio::time::timeout(std::time::Duration::from_secs(1), user_a_rx.recv())
            .await
            .expect("user-a must receive the addressed event")
            .expect("user-a outbound channel");
        let WsOutbound::Text(text) = delivered else {
            panic!("expected a text websocket event, got {delivered:?}");
        };
        let event: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(event["name"], "team.assistantRulesUpdated");
        assert_eq!(event["data"]["user_id"], "user-a");
        assert_eq!(
            event["data"]["updated_at"], 1,
            "the addressed event is the one delivered"
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(80), user_a_rx.recv())
                .await
                .is_err(),
            "the event without user_id must be dropped, not delivered"
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(80), user_b_rx.recv())
                .await
                .is_err(),
            "another user must not receive the addressed event"
        );
        bridge.abort();
    }
}
