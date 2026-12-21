//! Writes the `hooks.json` that registers AionUi's own binary as agy's
//! PreToolUse hook. The file carries NO policy: every decision is made at
//! runtime by the user. Only the callback coordinates live on disk.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;

use aionui_api_types::AntigravityHookConfig;

/// Per-conversation tokens for the permission hook's callback.
///
/// The hook runs as a separate local process, so the callback endpoint cannot
/// authenticate it with a user session. It presents this token instead, which
/// is minted when the session is built and checked when the hook calls back —
/// without it any local process could approve tool execution on the user's
/// behalf.
#[derive(Debug, Clone)]
struct HookTokenEntry {
    token: String,
    /// BUG-182 (P5-1073): this conversation is an IM channel session, so the
    /// hook callback enforces the host-side channel shell-deny policy instead
    /// of opening a permission card.
    channel_session: bool,
}

#[derive(Debug, Default)]
pub struct HookTokenRegistry {
    tokens: Mutex<HashMap<String, HookTokenEntry>>,
}

impl HookTokenRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Mint (or replace) the token for a desktop conversation. Replacing
    /// matters: a rebuilt session must invalidate the previous session's
    /// hooks, so a stale hook process cannot answer for the new one.
    pub fn issue(&self, conversation_id: &str) -> String {
        self.issue_with_channel(conversation_id, false)
    }

    /// Mint (or replace) the token and record whether the conversation is an
    /// IM channel session (BUG-182, P5-1073). The callback reads the flag to
    /// decide policy instead of raising an interactive permission card.
    pub fn issue_with_channel(&self, conversation_id: &str, channel_session: bool) -> String {
        let token = uuid::Uuid::now_v7().to_string();
        if let Ok(mut map) = self.tokens.lock() {
            map.insert(
                conversation_id.to_owned(),
                HookTokenEntry {
                    token: token.clone(),
                    channel_session,
                },
            );
        }
        token
    }

    /// Constant-time-ish check. Returns false for an unknown conversation,
    /// which is the fail-closed answer.
    pub fn verify(&self, conversation_id: &str, presented: &str) -> bool {
        let Ok(map) = self.tokens.lock() else {
            return false;
        };
        map.get(conversation_id)
            .is_some_and(|entry| entry.token.as_bytes() == presented.as_bytes())
    }

    /// Whether the conversation's current hook token was minted for a channel
    /// session. Unknown/revoked conversations return false; callers only use
    /// this after `verify` succeeded.
    pub fn is_channel_session(&self, conversation_id: &str) -> bool {
        let Ok(map) = self.tokens.lock() else {
            return false;
        };
        map.get(conversation_id).is_some_and(|entry| entry.channel_session)
    }

    pub fn revoke(&self, conversation_id: &str) {
        if let Ok(mut map) = self.tokens.lock() {
            map.remove(conversation_id);
        }
    }
}

/// Directory agy scans for workspace customizations. It also accepts
/// `.agent/` / `_agents/` / `_agent/`, but we always provision the canonical
/// one.
const AGENTS_DIR: &str = ".agents";

/// Subcommand that turns our own binary into agy's hook process.
const HOOK_SUBCOMMAND: &str = "antigravity-hook";

/// Remove a `hooks.json` this workspace may carry from an earlier build.
///
/// Needed when a conversation becomes a teammate: a hook left behind would keep
/// calling back for approval nobody is there to give, stalling the team. Absence
/// is the success case, so a missing file is not an error.
pub fn remove_hooks_json(workspace: &Path) {
    let path = workspace.join(AGENTS_DIR).join("hooks.json");
    match std::fs::remove_file(&path) {
        Ok(()) => tracing::debug!(path = %path.display(), "antigravity: removed the approval hook"),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => tracing::warn!(path = %path.display(), error = %e, "antigravity: could not remove hooks.json"),
    }
}

/// Write `<workspace>/.agents/hooks.json` registering `hook_binary` as the
/// PreToolUse gate for every tool.
///
/// The `matcher: "*"` is deliberate — AionUi decides per call, so agy must ask
/// about all of them.
///
/// `command` is a COMMAND LINE, not a bare path: agy word-splits it on Unix and
/// honours double quotes (verified against agy 1.1.8, including a path
/// containing spaces). On Windows agy executes it through `cmd.exe` via argv;
/// the argv quoting turns embedded `"` into `\"`, which `cmd.exe` rejects
/// (#1039/#4095), so bare paths without whitespace or cmd metacharacters are
/// emitted unquoted there instead. Both details are load-bearing — without the
/// subcommand agy would launch the whole backend instead of the hook, and on
/// Windows an install path with spaces keeps the quoted form (a documented
/// limitation until a space-free launch path or an upstream fix exists).
pub fn write_hooks_json(workspace: &Path, hook_binary: &Path) -> std::io::Result<()> {
    let dir = workspace.join(AGENTS_DIR);
    std::fs::create_dir_all(&dir)?;
    std::fs::write(dir.join("hooks.json"), hooks_json_body(hook_binary).as_bytes())
}

/// The `hooks.json` contents, without writing them.
///
/// A session that starts in full auto installs no hook — but it may be switched
/// out of full auto later, and the backend has no way to rebuild this on its own
/// (it knows the workspace, not where AionUi's binary lives). Handing it the
/// prepared body lets it restore the gate when the user asks for it back.
pub fn hooks_json_body(hook_binary: &Path) -> String {
    let command = hook_command_line(hook_binary);
    let body = serde_json::json!({
        AntigravityHookConfig::HOOK_NAME: {
            "enabled": true,
            "PreToolUse": [{
                "matcher": "*",
                "hooks": [{
                    "type": "command",
                    "command": command,
                }],
            }],
        }
    });
    serde_json::to_string_pretty(&body).unwrap_or_else(|_| "{}".to_owned())
}

/// Characters `cmd.exe` treats specially in an unquoted command line.
///
/// `,` `;` and `=` are token delimiters for cmd.exe (verified: a path
/// containing one of them is truncated at the delimiter), so they must force
/// the quoted path just like the shell metacharacters.
const WINDOWS_CMD_METACHARACTERS: &[char] = &['&', '|', '<', '>', '^', '(', ')', '%', '!', '"', ',', ';', '='];

/// Build the hook command line, applying the platform-specific quoting rules.
///
/// Unix: keep the double quotes (agy word-splits and honours them, including
/// paths with spaces).
/// Windows: agy runs the command through `cmd.exe` via argv; embedded `"` is
/// escaped to `\"` and rejected by cmd.exe (#1039/#4095). Bare paths without
/// whitespace, control characters or cmd metacharacters are therefore emitted
/// unquoted (this includes plain UNC paths and forward-slash `C:/...` spellings
/// when they contain none of those characters). Paths with spaces or
/// metacharacters keep the legacy quoted form and log a warning: cmd.exe still
/// rejects them until a space-free launch path or an upstream fix exists.
/// Device-namespace paths such as `\\?\Volume{...}` are not flattened by
/// [`normalize_command_path`] and remain unusable by cmd.exe (pre-existing).
fn hook_command_line(hook_binary: &Path) -> String {
    let path = normalize_command_path(hook_binary);
    if cfg!(windows) && !windows_path_requires_quotes(&path) {
        return format!("{path} {HOOK_SUBCOMMAND}");
    }
    if cfg!(windows) {
        tracing::warn!(
            path = %path,
            "antigravity hook binary path contains whitespace, control characters or cmd metacharacters; \
             cmd.exe argv quoting rejects a quoted hook command (BUG-140 known limitation: use a space-free \
             install path or a launcher, or wait for the native ACP transport fix)"
        );
    }
    format!("\"{path}\" {HOOK_SUBCOMMAND}")
}

fn windows_path_requires_quotes(path: &str) -> bool {
    path.chars()
        .any(|c| c.is_whitespace() || c.is_control() || WINDOWS_CMD_METACHARACTERS.contains(&c))
}

fn normalize_command_path(path: &Path) -> std::borrow::Cow<'_, str> {
    use std::borrow::Cow;

    let raw = path.to_string_lossy();
    // Windows verbatim forms. `cmd.exe` cannot launch a `\\?\`-prefixed program
    // path (same reason the app's caller canonicalizes with `dunce`; see
    // aionui-app/src/services.rs:156-163). `hooks_json_body` is also reachable
    // with a caller-supplied path when a full-auto session restores the hook, so
    // the formatting boundary strips the prefix defensively.
    // `\\?\UNC\server\share` is the verbatim spelling of `\\server\share`.
    if let Some(rest) = raw.strip_prefix(r"\\?\UNC\") {
        return Cow::Owned(format!(r"\\{rest}"));
    }
    // Only drive-letter paths have a plain form; device namespaces such as
    // `\\?\Volume{...}` cannot be represented without the prefix and stay as-is.
    if let Some(rest) = raw.strip_prefix(r"\\?\")
        && rest.as_bytes().get(1) == Some(&b':')
    {
        return Cow::Owned(rest.to_owned());
    }
    raw
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Expected command for a path with no whitespace or cmd metacharacters:
    /// unquoted on Windows (cmd.exe argv quoting rejects embedded `"`), quoted
    /// on Unix (agy word-splits and honours quotes).
    fn no_space_command(path: &str) -> String {
        if cfg!(windows) {
            format!("{path} antigravity-hook")
        } else {
            format!("\"{path}\" antigravity-hook")
        }
    }

    #[test]
    fn an_unknown_conversation_never_verifies() {
        let reg = HookTokenRegistry::new();
        assert!(
            !reg.verify("conv-nope", "anything"),
            "unknown conversation must fail closed"
        );
    }

    #[test]
    fn issued_token_verifies_and_a_wrong_one_does_not() {
        let reg = HookTokenRegistry::new();
        let token = reg.issue("conv-1");
        assert!(reg.verify("conv-1", &token));
        assert!(!reg.verify("conv-1", "wrong"));
        // Tokens are per conversation: one session's hook cannot answer for another.
        assert!(!reg.verify("conv-2", &token));
    }

    #[test]
    fn reissue_invalidates_the_previous_token() {
        // A rebuilt session must not be answerable by a stale hook process.
        let reg = HookTokenRegistry::new();
        let old = reg.issue("conv-1");
        let new = reg.issue("conv-1");
        assert!(!reg.verify("conv-1", &old));
        assert!(reg.verify("conv-1", &new));
    }

    #[test]
    fn revoked_token_stops_verifying() {
        let reg = HookTokenRegistry::new();
        let token = reg.issue("conv-1");
        reg.revoke("conv-1");
        assert!(!reg.verify("conv-1", &token));
    }

    #[test]
    fn registers_the_bridge_without_embedding_any_policy() {
        let dir = tempfile::tempdir().unwrap();
        write_hooks_json(dir.path(), Path::new("/opt/aionui/backend")).unwrap();

        let raw = std::fs::read_to_string(dir.path().join(".agents/hooks.json")).unwrap();
        let v: serde_json::Value = serde_json::from_str(&raw).unwrap();
        let entry = &v[AntigravityHookConfig::HOOK_NAME];
        assert_eq!(entry["enabled"], true);
        assert_eq!(entry["PreToolUse"][0]["matcher"], "*");
        assert_eq!(entry["PreToolUse"][0]["hooks"][0]["type"], "command");
        // A COMMAND LINE, not a bare path: without the subcommand agy would
        // launch the whole backend instead of the hook.
        assert_eq!(
            entry["PreToolUse"][0]["hooks"][0]["command"],
            no_space_command("/opt/aionui/backend")
        );

        // The decision must never be baked into the file: AionUi owns it at
        // runtime. A literal allow/deny here would silently bypass the user.
        assert!(!raw.contains("\"allow\""), "policy leaked into hooks.json");
        assert!(!raw.contains("\"deny\""), "policy leaked into hooks.json");
    }

    #[test]
    fn an_install_path_with_spaces_stays_one_argument() {
        // agy word-splits `command` and honours double quotes (verified). An
        // unquoted path like /Applications/Aion UI.app/... would be split into
        // two arguments and the hook would never run.
        let dir = tempfile::tempdir().unwrap();
        write_hooks_json(dir.path(), Path::new("/Apps/Aion UI/backend")).unwrap();
        let raw = std::fs::read_to_string(dir.path().join(".agents/hooks.json")).unwrap();
        let v: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(
            v[AntigravityHookConfig::HOOK_NAME]["PreToolUse"][0]["hooks"][0]["command"],
            "\"/Apps/Aion UI/backend\" antigravity-hook"
        );
    }

    // #4317: the Windows install path is the real-world case. The existing tests
    // only cover Unix-style paths, so a Windows drive path (backslashes, a space
    // in `Program Files`) must be proven to round-trip through JSON and to yield
    // exactly the quoted command line agy will word-split.
    #[test]
    fn a_windows_drive_path_round_trips_with_its_space_intact() {
        let body = hooks_json_body(Path::new(r"C:\Program Files\AionUi\aioncore.exe"));
        let v: serde_json::Value = serde_json::from_str(&body).expect("a Windows path must still yield valid JSON");
        assert_eq!(
            v[AntigravityHookConfig::HOOK_NAME]["PreToolUse"][0]["hooks"][0]["command"],
            r#""C:\Program Files\AionUi\aioncore.exe" antigravity-hook"#
        );
    }

    #[test]
    fn a_chinese_install_path_round_trips_unchanged() {
        let body = hooks_json_body(Path::new(r"C:\用户\AionUi\aioncore.exe"));
        let v: serde_json::Value =
            serde_json::from_str(&body).expect("a non-ASCII Windows path must still yield valid JSON");
        assert_eq!(
            v[AntigravityHookConfig::HOOK_NAME]["PreToolUse"][0]["hooks"][0]["command"],
            no_space_command(r"C:\用户\AionUi\aioncore.exe")
        );
        assert!(body.contains("用户"), "the path must stay UTF-8 in the file");
    }

    // A verbatim path cannot be launched through cmd.exe, so it must never reach
    // the command line (the caller canonicalizes with dunce, but a restored hook
    // can carry a caller-supplied path).
    #[test]
    fn a_verbatim_drive_path_loses_its_prefix() {
        let body = hooks_json_body(Path::new(r"\\?\C:\AionUi\aioncore.exe"));
        assert!(
            !body.contains(r"\\?\"),
            "verbatim prefix leaked into hooks.json: {body}"
        );
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            v[AntigravityHookConfig::HOOK_NAME]["PreToolUse"][0]["hooks"][0]["command"],
            no_space_command(r"C:\AionUi\aioncore.exe")
        );
    }

    #[test]
    fn a_verbatim_unc_path_becomes_a_plain_unc_path() {
        let body = hooks_json_body(Path::new(r"\\?\UNC\server\share\aioncore.exe"));
        assert!(
            !body.contains(r"\\?\"),
            "verbatim prefix leaked into hooks.json: {body}"
        );
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            v[AntigravityHookConfig::HOOK_NAME]["PreToolUse"][0]["hooks"][0]["command"],
            no_space_command(r"\\server\share\aioncore.exe")
        );
    }

    #[test]
    fn windows_quoting_rule_rejects_whitespace_and_cmd_metacharacters() {
        assert!(!windows_path_requires_quotes(r"C:\AionUi\aioncore.exe"));
        assert!(!windows_path_requires_quotes(r"\\server\share\aioncore.exe"));
        assert!(!windows_path_requires_quotes(r"C:\用户\AionUi\aioncore.exe"));
        assert!(windows_path_requires_quotes(r"C:\Program Files\AionUi\aioncore.exe"));
        assert!(windows_path_requires_quotes("C:\\AionUi\t\\aioncore.exe"));
        for metachar in ['&', '|', '<', '>', '^', '(', ')', '%', '!', '"', ',', ';', '='] {
            let path = format!("C:\\AionUi\\a{metachar}ioncore.exe");
            assert!(
                windows_path_requires_quotes(&path),
                "path with {metachar:?} must not be emitted bare: {path}"
            );
        }
        for control in ['\u{1}', '\u{7}', '\u{1b}', '\u{7f}'] {
            let path = format!("C:\\AionUi\\{control}ioncore.exe");
            assert!(
                windows_path_requires_quotes(&path),
                "path with control char {control:?} must not be emitted bare"
            );
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_bare_command_has_no_quotes() {
        let body = hooks_json_body(Path::new(r"C:\AionUi\aioncore.exe"));
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            v[AntigravityHookConfig::HOOK_NAME]["PreToolUse"][0]["hooks"][0]["command"],
            r"C:\AionUi\aioncore.exe antigravity-hook"
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_space_or_metachar_paths_keep_quotes_as_documented_limitation() {
        for path in [
            r"C:\Program Files\AionUi\aioncore.exe",
            r"C:\AionUi (x86)\aioncore.exe",
            r"C:\R&D\aioncore.exe",
            r"C:\100%\aioncore.exe",
            r"C:\AionUi!\aioncore.exe",
            r"C:\AionUi,Inc\aioncore.exe",
            r"C:\AionUi;Inc\aioncore.exe",
            r"C:\AionUi=1\aioncore.exe",
        ] {
            let body = hooks_json_body(Path::new(path));
            let v: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(
                v[AntigravityHookConfig::HOOK_NAME]["PreToolUse"][0]["hooks"][0]["command"],
                format!("\"{path}\" antigravity-hook"),
                "{path} must keep the legacy quoted form"
            );
        }
    }

    #[cfg(not(windows))]
    #[test]
    fn unix_no_space_paths_stay_quoted() {
        let body = hooks_json_body(Path::new("/opt/aionui/aioncore"));
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            v[AntigravityHookConfig::HOOK_NAME]["PreToolUse"][0]["hooks"][0]["command"],
            "\"/opt/aionui/aioncore\" antigravity-hook"
        );
    }

    /// BUG-140: agy on Windows passes the hooks.json command through `cmd.exe`
    /// as an argv string, which escapes embedded `"` to `\"` and makes cmd.exe
    /// reject it (#1039/#4095). Prove the bare command we emit actually runs
    /// through the same argv-escaped `cmd.exe /c` invocation.
    #[cfg(windows)]
    #[test]
    fn windows_bare_command_runs_through_argv_escaped_cmd() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("aionui-hook-probe.cmd");
        let marker = dir.path().join("invoked.txt");
        std::fs::write(
            &script,
            format!("@echo off\r\necho %* > \"{}\"\r\nexit /b 0\r\n", marker.display()),
        )
        .unwrap();
        let script_path = script.to_string_lossy().into_owned();

        let body = hooks_json_body(&script);
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        let command = v[AntigravityHookConfig::HOOK_NAME]["PreToolUse"][0]["hooks"][0]["command"]
            .as_str()
            .expect("command must be a string");
        if windows_path_requires_quotes(&script_path) {
            // Host temp dir itself contains whitespace/metacharacters (e.g. a
            // username with a space): the generator must keep the quoted legacy
            // form, and we must not feed `%`/`!`-bearing paths to cmd.exe.
            assert_eq!(
                command,
                format!("\"{script_path}\" antigravity-hook"),
                "unsafe temp path must keep the quoted fallback"
            );
            return;
        }
        assert_eq!(command, format!("{script_path} antigravity-hook"));
        assert!(
            !command.contains('"'),
            "Windows bare command must not embed quotes: {command}"
        );

        let output = std::process::Command::new("cmd.exe")
            .args(["/c", command])
            .output()
            .expect("cmd.exe must be available on Windows");
        assert!(
            output.status.success(),
            "argv-escaped cmd /c failed: status={:?} stderr={}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
        let recorded = std::fs::read_to_string(&marker).expect("hook script must write the marker");
        assert!(
            recorded.contains("antigravity-hook"),
            "hook subcommand must reach the script, got: {recorded}"
        );
    }

    #[test]
    fn overwrites_a_stale_registration() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join(".agents")).unwrap();
        std::fs::write(dir.path().join(".agents/hooks.json"), r#"{"old":{"enabled":true}}"#).unwrap();

        write_hooks_json(dir.path(), Path::new("/opt/aionui/backend")).unwrap();
        let raw = std::fs::read_to_string(dir.path().join(".agents/hooks.json")).unwrap();
        assert!(!raw.contains("\"old\""), "a stale hook must not survive");
    }

    #[test]
    fn removing_the_hook_clears_a_previous_install() {
        // A conversation that becomes a teammate must not keep calling back for
        // approval nobody is there to give.
        let dir = tempfile::tempdir().unwrap();
        write_hooks_json(dir.path(), std::path::Path::new("/opt/aionui/aioncore")).unwrap();
        assert!(dir.path().join(".agents/hooks.json").exists());

        remove_hooks_json(dir.path());
        assert!(!dir.path().join(".agents/hooks.json").exists());
    }

    #[test]
    fn removing_an_absent_hook_is_not_an_error() {
        // Absence IS the desired state, so a workspace that never had one is fine.
        let dir = tempfile::tempdir().unwrap();
        remove_hooks_json(dir.path());
        assert!(!dir.path().join(".agents/hooks.json").exists());
    }
}

#[cfg(test)]
mod hook_token_registry_tests {
    use super::HookTokenRegistry;

    #[test]
    fn issue_defaults_to_desktop() {
        let registry = HookTokenRegistry::new();
        let token = registry.issue("conv-desktop");
        assert!(registry.verify("conv-desktop", &token));
        assert!(!registry.is_channel_session("conv-desktop"));
    }

    #[test]
    fn issue_with_channel_records_channel_and_reissue_replaces_it() {
        let registry = HookTokenRegistry::new();
        let token = registry.issue_with_channel("conv-1", true);
        assert!(registry.verify("conv-1", &token));
        assert!(registry.is_channel_session("conv-1"));

        // Rebuilding as a desktop session must clear the channel flag.
        let desktop_token = registry.issue_with_channel("conv-1", false);
        assert!(registry.verify("conv-1", &desktop_token));
        assert!(!registry.verify("conv-1", &token));
        assert!(!registry.is_channel_session("conv-1"));
    }

    #[test]
    fn revoked_or_unknown_conversations_are_not_channel() {
        let registry = HookTokenRegistry::new();
        let token = registry.issue_with_channel("conv-1", true);
        registry.revoke("conv-1");
        assert!(!registry.verify("conv-1", &token));
        assert!(!registry.is_channel_session("conv-1"));
        assert!(!registry.is_channel_session("conv-unknown"));
    }
}
