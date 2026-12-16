#![warn(clippy::disallowed_types)]

//! Application crate: assembles all domain crates into an Axum server with DI and middleware.
//!
//! This file is a public façade — it only re-exports symbols defined in
//! submodules. All logic lives in the modules below.

mod assistant_rules_listener;
mod channel_attachment_policy;
mod config;
mod fs_sandbox;
mod router;
mod services;
mod team_context_reset_bridge;

pub use config::{AppConfig, IdentityMode, derive_encryption_key};
pub use router::{
    ChannelOrchestratorComponents, ModuleStates, RouterBuildError, RouterRuntime, build_assistant_state,
    build_conversation_state, build_extension_states, build_module_states, build_session_revalidator, build_ws_state,
    create_router, create_router_with_all_state, create_router_with_runtime, create_router_with_states,
};
pub use services::AppServices;
