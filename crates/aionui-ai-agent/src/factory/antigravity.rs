//! Factory branch for Antigravity (`agy` CLI) sessions.
//!
//! Antigravity is a direct-CLI backend that does NOT speak ACP, so it does not
//! go through `factory::acp` (nor through `session_agent::build_session_instance`,
//! which carries claude/codex-private assembly). It assembles here and hands the
//! opened backend to the generic `SessionAgentTask`.

use std::sync::Arc;

use crate::agent_task::AgentInstance;
use crate::error::AgentError;
use crate::factory::AgentFactoryDeps;
use crate::factory::context::FactoryContext;
use crate::session_context::AntigravitySessionBuildContext;

/// The mode id that means "run without asking" for this agent.
///
/// A SENTINEL, not one of agy's modes: agy has no full-auto mode (all three of
/// its modes behave identically on permissions — only
/// `--dangerously-skip-permissions` decides). Callers that mean "unattended"
/// — a teammate via `session_mode_for_backend`, a scheduled run via
/// `fallback_full_auto_mode` — arrive here carrying this value, the same way
/// every other agent expresses full auto. A user can also pick it deliberately
/// from the mode list.
///
/// Deriving this from where the session came from instead (team? cron?) would
/// need a new branch for every future caller; this needs none.
fn yolo_mode_id(catalog_yolo_id: Option<&str>) -> &str {
    catalog_yolo_id
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .unwrap_or("yolo")
}

/// Whether this session runs without a human to answer permission prompts.
pub(crate) fn is_full_auto(session_mode: Option<&str>, yolo_id: &str) -> bool {
    session_mode.is_some_and(|m| m.eq_ignore_ascii_case(yolo_id))
}

/// Full-auto verdict for this conversation's resolved mode: the mode equals the
/// catalog's yolo alias (default `"yolo"`). Shared with the session builder so
/// the ACP transport's argv (`--dangerously-skip-permissions`) and the
/// direct-CLI hook decision read the same verdict.
pub(crate) fn antigravity_full_auto(mode: Option<&str>, catalog_yolo_id: Option<&str>) -> bool {
    is_full_auto(mode, yolo_mode_id(catalog_yolo_id))
}

/// Inputs for [`prepare_antigravity_hook_env`].
struct AntigravityHookInputs<'a> {
    /// BUG-142 stage A: the opt-in ACP transport was selected for this session.
    acp_selected: bool,
    full_auto: bool,
    channel_session: bool,
    resolved_mode: Option<&'a str>,
    yolo_id: Option<&'a str>,
    conversation_id: &'a str,
    workspace: &'a str,
    hook_base_url: Option<&'a str>,
    hook_binary: &'a std::path::Path,
    hook_tokens: &'a crate::antigravity_hook::HookTokenRegistry,
}

/// Prepare the Antigravity PreToolUse hook env: register AionUi as agy's gate
/// for THIS workspace and mint the token that authenticates the callback —
/// the existing direct-CLI behaviour — EXCEPT on the opt-in ACP transport.
///
/// - **ACP** (BUG-142 stage A, Lead P5-1848 P1-B): only revoke THIS
///   conversation's hook token and return no hook env. It neither writes nor
///   deletes `.agents/hooks.json`: `remove_hooks_json` removes the WHOLE file,
///   which would wipe hooks a sibling direct-CLI session or the user put
///   there. The native `session/request_permission` flow replaces the hook
///   gate. Revoking still invalidates a token minted for a prior direct build
///   of this conversation.
/// - **Direct**: the pre-existing match on `hook_base_url` verbatim — full
///   auto drops hooks.json + revokes; `Some(base)` writes + mints + returns
///   the three env entries; `None` keeps the channel shell-deny refusal and
///   the no-approval warning.
fn prepare_antigravity_hook_env(inputs: AntigravityHookInputs<'_>) -> Result<Vec<(String, String)>, AgentError> {
    let AntigravityHookInputs {
        acp_selected,
        full_auto,
        channel_session,
        resolved_mode,
        yolo_id,
        conversation_id,
        workspace,
        hook_base_url,
        hook_binary,
        hook_tokens,
    } = inputs;
    if acp_selected {
        hook_tokens.revoke(conversation_id);
        return Ok(Vec::new());
    }
    let hook_env = match hook_base_url {
        _ if full_auto_drops_antigravity_hook(full_auto, channel_session) => {
            tracing::info!(
                conversation_id = %conversation_id,
                "antigravity: full-auto mode — tools execute without per-call approval"
            );
            // Drop any hook an earlier non-full-auto build left in this
            // workspace, and revoke its token, or agy would keep calling back
            // and block on approval nobody is there to give.
            crate::antigravity_hook::remove_hooks_json(std::path::Path::new(workspace));
            hook_tokens.revoke(conversation_id);
            Vec::new()
        }
        Some(base_url) => {
            crate::antigravity_hook::write_hooks_json(std::path::Path::new(workspace), hook_binary).map_err(|e| {
                AgentError::internal(format!(
                    "antigravity: could not register the permission hook in {workspace}: {e}"
                ))
            })?;
            // Minting here also invalidates any token left over from a prior
            // build of this conversation, so a stale hook cannot answer for the
            // new session. The channel flag rides the token so the hook router
            // applies the channel shell-deny policy (BUG-182, P5-1073).
            let token = hook_tokens.issue_with_channel(conversation_id, channel_session);
            if channel_session {
                tracing::info!(
                    conversation_id = %conversation_id,
                    backend = "antigravity",
                    full_auto,
                    denied_tools = ?aionui_common::channel_tool_policy::CHANNEL_DENIED_SHELL_TOOLS_ANTIGRAVITY,
                    "antigravity: channel tool policy applied — PreToolUse hook retained (shell denied, other tools allowed)"
                );
            }
            vec![
                (
                    aionui_api_types::AntigravityHookConfig::ENV_BASE_URL.to_owned(),
                    base_url.to_owned(),
                ),
                (aionui_api_types::AntigravityHookConfig::ENV_TOKEN.to_owned(), token),
                (
                    aionui_api_types::AntigravityHookConfig::ENV_CONVERSATION_ID.to_owned(),
                    conversation_id.to_owned(),
                ),
            ]
        }
        None => {
            if channel_session
                && let Some(reason) = aionui_common::channel_tool_policy::channel_shell_deny_plan(
                    aionui_common::channel_tool_policy::ChannelBackendRoute::Antigravity,
                    true,
                    resolved_mode,
                    yolo_id,
                    false,
                )
                .rejection_reason()
            {
                tracing::warn!(
                    conversation_id = %conversation_id,
                    backend = "antigravity",
                    full_auto,
                    mode = ?resolved_mode,
                    policy = "channel_shell_deny",
                    reason,
                    "antigravity: channel shell deny not enforceable without a hook callback"
                );
                return Err(AgentError::forbidden(
                    aionui_common::channel_tool_policy::format_channel_shell_policy_rejection(reason),
                ));
            }
            tracing::warn!(
                conversation_id = %conversation_id,
                "antigravity: no hook callback address configured — tools will run WITHOUT per-call approval"
            );
            Vec::new()
        }
    };
    Ok(hook_env)
}

/// Whether the full-auto branch should drop the PreToolUse hook and revoke its
/// token (BUG-182, P5-1073). Desktop full-auto still drops it; channel
/// sessions keep it because the hook callback is the only host-side gate that
/// can deny shell tools while allowing everything else.
pub(crate) fn full_auto_drops_antigravity_hook(full_auto: bool, channel_session: bool) -> bool {
    full_auto && !channel_session
}

pub(super) async fn build(
    deps: Arc<AgentFactoryDeps>,
    build_context: AntigravitySessionBuildContext,
    ctx: FactoryContext,
) -> Result<AgentInstance, AgentError> {
    let mut config = build_context.config;

    // Trust the catalog row over a client-supplied backend label, mirroring the
    // ACP factory: the frontend collapses row-scoped rows to a shared slot
    // string that downstream consumers would misread.
    let meta = crate::factory::acp::resolve_catalog_metadata(&deps.agent_registry, &config, &ctx.user_id).await?;
    if config.agent_id.is_some() || config.backend.is_none() {
        config.backend.clone_from(&meta.backend);
    }

    // Register AionUi as agy's PreToolUse gate for THIS workspace, and mint the
    // token that authenticates the hook's callback. Without this the session
    // still runs, but with agy's gate wide open and no per-call approval — so a
    // failure here must be loud.
    // Resolve the mode the same way the session itself will (snapshot over
    // create-time seed, aliases normalized). Reading `config.session_mode`
    // directly saw only the value the conversation was created with, so a
    // runtime switch to full auto — and the mode a scheduled run resolves —
    // never reached this decision.
    let resolved_mode =
        crate::session_agent::resolved_session_mode(&config, build_context.session_snapshot.as_ref(), &meta);
    let full_auto = antigravity_full_auto(resolved_mode.as_deref(), meta.yolo_id.as_deref());
    let channel_session = ctx.is_channel_session();
    // BUG-142 stage A: decide the transport ONCE here. `Some(path)` = opt-in
    // `agy acp` with the resolved absolute agy path (the version probe and the
    // spawn share it); `None` = the existing direct-CLI transport,
    // byte-identical. The env value is read here (the single read site) and
    // passed in; the route helper never touches the process env itself.
    let acp_env = std::env::var(aionui_session::AGY_ACP_ENV).ok();
    let acp_program = crate::session_agent::antigravity_acp_route(
        &deps.session_spawner,
        acp_env.as_deref(),
        channel_session,
        build_context.belongs_to_team,
        build_context.session_id.is_some(),
        config.fork.is_some(),
    )
    .await;
    let acp_selected = acp_program.is_some();
    if let Some(program) = acp_program.as_deref() {
        tracing::info!(
            conversation_id = %ctx.conversation_id,
            program = %program.display(),
            "antigravity: routing conversation through agy acp"
        );
    }
    let hook_env = prepare_antigravity_hook_env(AntigravityHookInputs {
        acp_selected,
        full_auto,
        channel_session,
        resolved_mode: resolved_mode.as_deref(),
        yolo_id: meta.yolo_id.as_deref(),
        conversation_id: &ctx.conversation_id,
        workspace: &ctx.workspace,
        hook_base_url: deps.antigravity_hook_base_url.as_deref(),
        hook_binary: deps.backend_binary_path.as_path(),
        hook_tokens: deps.antigravity_hook_tokens.as_ref(),
    })?;

    // Prepared in every branch: full auto does not install it now, but the user
    // may switch out of full auto later and the backend needs it to restore the
    // gate. The ACP transport never uses the hook body (`None`).
    let permission_hook_body = if acp_selected {
        None
    } else {
        deps.antigravity_hook_base_url
            .as_deref()
            .map(|_| crate::antigravity_hook::hooks_json_body(deps.backend_binary_path.as_path()))
    };

    let mut runtime_env = ctx.runtime_env.clone();
    runtime_env.extend(hook_env);

    let mut delivery = crate::factory::resolve_skill_delivery(
        deps.as_ref(),
        &ctx.user_id,
        &ctx.conversation_id,
        &config.skills,
        &meta,
    )
    .await;
    // agy has no prompt pipeline, so compose the rules block here and let the
    // backend prepend it to the first `-p` invocation.
    delivery.injected_prefix = crate::factory::compose_injected_prefix_for(
        deps.as_ref(),
        &ctx.user_id,
        config.preset_context.as_deref(),
        &config.skills,
        &delivery.plan.mode,
    )
    .await;

    let instance = crate::session_agent::build_antigravity_instance(
        crate::session_agent::SessionBuildInputs {
            conversation_id: ctx.conversation_id.clone(),
            user_id: ctx.user_id.clone(),
            workspace: ctx.workspace.clone(),
            work_dir: Some(deps.work_dir.as_path()),
            config: &config,
            metadata: &meta,
            skill_delivery: delivery,
            session_snapshot: build_context.session_snapshot.as_ref(),
            backend_session_id: build_context.session_id.clone(),
            mcp_server_repo: deps.mcp_server_repo.as_ref(),
            runtime_env: &runtime_env,
            broadcaster: deps.broadcaster.clone(),
            // Keyed by the resolved catalog row so discovered models/modes
            // refresh the `/api/agents` picker. BUG-142 stage A: the ACP
            // transport writes neither the shared catalog nor the acp_session
            // anchor (Lead Q2) — pass None so nothing downstream can depend
            // on them.
            catalog_writeback: (!acp_selected).then(|| (meta.id.clone(), deps.agent_registry.catalog_sender())),
            // Persists the resume anchor + observed mode/model from the pump.
            acp_session_repo: (!acp_selected).then(|| deps.acp_agent_service.repo()),
            prompt_dump_dir: None,
            permission_hook_body,
            belongs_to_team: build_context.belongs_to_team,
            exclude_cua: channel_session,
            channel_session,
            antigravity_acp_program: acp_program,
            // agy is non-ACP and never supports context reset (REQ-034).
            team_context_reset_port: None,
        },
        deps.session_spawner.clone(),
    )
    .await?;

    if !acp_selected {
        tracing::info!(
            conversation_id = %ctx.conversation_id,
            "antigravity: routing conversation through the direct-CLI SessionAgentTask"
        );
    }
    Ok(instance)
}

#[cfg(test)]
mod tests {
    use super::{
        AntigravityHookInputs, antigravity_full_auto, full_auto_drops_antigravity_hook, is_full_auto,
        prepare_antigravity_hook_env, yolo_mode_id,
    };

    fn temp_workspace(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "aionui-antigravity-hook-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).expect("temp workspace");
        dir
    }

    #[allow(clippy::too_many_arguments)]
    fn hook_inputs<'a>(
        acp_selected: bool,
        full_auto: bool,
        channel_session: bool,
        conversation_id: &'a str,
        workspace: &'a str,
        base_url: Option<&'a str>,
        hook_binary: &'a std::path::Path,
        hook_tokens: &'a crate::antigravity_hook::HookTokenRegistry,
    ) -> AntigravityHookInputs<'a> {
        AntigravityHookInputs {
            acp_selected,
            full_auto,
            channel_session,
            resolved_mode: None,
            yolo_id: None,
            conversation_id,
            workspace,
            hook_base_url: base_url,
            hook_binary,
            hook_tokens,
        }
    }

    #[test]
    fn shared_full_auto_verdict_matches_the_direct_helper() {
        assert!(antigravity_full_auto(Some("yolo"), Some("yolo")));
        assert!(antigravity_full_auto(Some("yolo"), None));
        assert!(antigravity_full_auto(Some("full-access"), Some("full-access")));
        assert!(!antigravity_full_auto(Some("default"), Some("yolo")));
        assert!(!antigravity_full_auto(None, Some("yolo")));
    }

    /// BUG-142 stage A / Lead P5-1848 P1-B: on the ACP path the hook file is
    /// neither written nor deleted (it may belong to a sibling direct-CLI
    /// session or be hand-written); only THIS conversation's hook token is
    /// revoked and no hook env is returned.
    #[test]
    fn acp_path_skips_hook_install_and_revokes_stale_token() {
        let ws = temp_workspace("acp");
        let ws_str = ws.to_string_lossy().into_owned();
        let hook_binary = std::path::Path::new("/opt/aionui/aionui-helper");
        crate::antigravity_hook::write_hooks_json(&ws, hook_binary).expect("seed hooks.json");
        let hooks_path = ws.join(".agents").join("hooks.json");
        let before = std::fs::read(&hooks_path).expect("seeded hooks.json bytes");
        let tokens = crate::antigravity_hook::HookTokenRegistry::new();
        let token = tokens.issue("conv-acp");

        let hook_env = prepare_antigravity_hook_env(hook_inputs(
            true,
            false,
            false,
            "conv-acp",
            &ws_str,
            Some("http://127.0.0.1:1/hook"),
            hook_binary,
            &tokens,
        ))
        .expect("acp branch never errors");

        assert!(hook_env.is_empty(), "ACP path carries no hook env");
        assert_eq!(
            std::fs::read(&hooks_path).expect("hooks.json must still exist on the ACP path"),
            before,
            "ACP path must not delete or rewrite .agents/hooks.json"
        );
        assert!(!tokens.verify("conv-acp", &token), "stale hook token revoked");
        let _ = std::fs::remove_dir_all(&ws);
    }

    /// Direct transport, non-full-auto: still writes hooks.json, mints a live
    /// token and returns the three hook env entries (unchanged behaviour).
    #[test]
    fn direct_hook_install_still_writes_and_mints() {
        let ws = temp_workspace("direct");
        let ws_str = ws.to_string_lossy().into_owned();
        let hook_binary = std::path::Path::new("/opt/aionui/aionui-helper");
        let tokens = crate::antigravity_hook::HookTokenRegistry::new();
        let hook_env = prepare_antigravity_hook_env(hook_inputs(
            false,
            false,
            false,
            "conv-direct",
            &ws_str,
            Some("http://127.0.0.1:1/hook"),
            hook_binary,
            &tokens,
        ))
        .expect("direct install succeeds");
        assert!(
            ws.join(".agents").join("hooks.json").exists(),
            "direct path writes hooks.json"
        );
        assert_eq!(hook_env.len(), 3, "base-url/token/conversation env entries");
        let token = hook_env
            .iter()
            .find(|(k, _)| k == aionui_api_types::AntigravityHookConfig::ENV_TOKEN)
            .map(|(_, v)| v.clone())
            .expect("token entry");
        assert!(tokens.verify("conv-direct", &token), "direct path mints a live token");
        let _ = std::fs::remove_dir_all(&ws);
    }

    /// Direct transport, full-auto: still drops hooks.json and returns no hook
    /// env (the pre-existing BUG-182 behaviour, unchanged by the helper split).
    #[test]
    fn direct_full_auto_still_drops_the_hook() {
        let ws = temp_workspace("fullauto");
        let ws_str = ws.to_string_lossy().into_owned();
        let hook_binary = std::path::Path::new("/opt/aionui/aionui-helper");
        crate::antigravity_hook::write_hooks_json(&ws, hook_binary).expect("seed hooks.json");
        let tokens = crate::antigravity_hook::HookTokenRegistry::new();
        let _ = tokens.issue("conv-yolo");
        let hook_env = prepare_antigravity_hook_env(hook_inputs(
            false,
            true,
            false,
            "conv-yolo",
            &ws_str,
            Some("http://127.0.0.1:1/hook"),
            hook_binary,
            &tokens,
        ))
        .expect("full-auto direct path succeeds");
        assert!(hook_env.is_empty());
        assert!(
            !ws.join(".agents").join("hooks.json").exists(),
            "direct full-auto keeps dropping the hook"
        );
        let _ = std::fs::remove_dir_all(&ws);
    }

    #[test]
    fn channel_full_auto_keeps_the_approval_hook() {
        assert!(
            !full_auto_drops_antigravity_hook(true, true),
            "channel session must keep the hook even in full auto"
        );
        assert!(full_auto_drops_antigravity_hook(true, false));
        assert!(!full_auto_drops_antigravity_hook(false, true));
        assert!(!full_auto_drops_antigravity_hook(false, false));
    }

    #[test]
    fn the_catalog_sentinel_turns_off_the_approval_hook() {
        // How a teammate and a scheduled run both arrive: their full-auto mode id.
        assert!(is_full_auto(Some("yolo"), yolo_mode_id(Some("yolo"))));
    }

    #[test]
    fn agys_real_modes_keep_their_approval_prompts() {
        // Measured on 1.1.9: none of these is full auto — `accept-edits` only
        // auto-approves file edits, `plan` is research-only, and all three are
        // refused the "command" permission without the flag.
        for mode in ["default", "accept-edits", "plan"] {
            assert!(!is_full_auto(Some(mode), yolo_mode_id(Some("yolo"))), "mode={mode}");
        }
        assert!(!is_full_auto(None, yolo_mode_id(Some("yolo"))));
    }

    #[test]
    fn a_catalog_without_a_yolo_id_still_recognises_the_sentinel() {
        // An older row (or a hand-edited one) must not silently lose full auto.
        assert!(is_full_auto(Some("yolo"), yolo_mode_id(None)));
        assert!(!is_full_auto(Some("default"), yolo_mode_id(None)));
    }

    #[test]
    fn a_catalog_may_rename_the_sentinel() {
        // The id is data, not a constant: honour whatever the row declares.
        assert!(is_full_auto(Some("full-access"), yolo_mode_id(Some("full-access"))));
        assert!(!is_full_auto(Some("yolo"), yolo_mode_id(Some("full-access"))));
    }
}
