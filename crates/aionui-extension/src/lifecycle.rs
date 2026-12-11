use std::ffi::OsString;
use std::path::Path;

use aionui_runtime::Builder as CmdBuilder;
use tracing::{info, warn};

use crate::constants::{
    LIFECYCLE_ON_ACTIVATE_TIMEOUT_SECS, LIFECYCLE_ON_DEACTIVATE_TIMEOUT_SECS, LIFECYCLE_ON_INSTALL_TIMEOUT_SECS,
    LIFECYCLE_ON_UNINSTALL_TIMEOUT_SECS,
};
use crate::error::ExtensionError;
use crate::types::LifecycleHooks;

/// Which lifecycle hook to execute.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookKind {
    OnInstall,
    OnUninstall,
    OnActivate,
    OnDeactivate,
}

impl HookKind {
    /// Default timeout in seconds for this hook kind.
    pub fn timeout_secs(self) -> u64 {
        match self {
            Self::OnInstall => LIFECYCLE_ON_INSTALL_TIMEOUT_SECS,
            Self::OnUninstall => LIFECYCLE_ON_UNINSTALL_TIMEOUT_SECS,
            Self::OnActivate => LIFECYCLE_ON_ACTIVATE_TIMEOUT_SECS,
            Self::OnDeactivate => LIFECYCLE_ON_DEACTIVATE_TIMEOUT_SECS,
        }
    }

    /// Human-readable label for logging and error messages.
    pub fn label(self) -> &'static str {
        match self {
            Self::OnInstall => "onInstall",
            Self::OnUninstall => "onUninstall",
            Self::OnActivate => "onActivate",
            Self::OnDeactivate => "onDeactivate",
        }
    }
}

/// Resolve the hook script path from the manifest for a given hook kind.
pub fn resolve_hook_path(hooks: &LifecycleHooks, kind: HookKind) -> Option<&str> {
    let value = match kind {
        HookKind::OnInstall => hooks.on_install.as_deref(),
        HookKind::OnUninstall => hooks.on_uninstall.as_deref(),
        HookKind::OnActivate => hooks.on_activate.as_deref(),
        HookKind::OnDeactivate => hooks.on_deactivate.as_deref(),
    };
    value.filter(|s| !s.is_empty())
}

/// Execute a lifecycle hook script in a child process.
///
/// - `ext_dir`: absolute path to the extension root directory (used as cwd).
/// - `hook_path`: script path relative to `ext_dir`.
/// - `kind`: which hook is being executed (determines timeout and label).
/// - `extension_name`: used for logging and error context.
///
/// Returns `Ok(())` on success. Returns an error if the script is not found,
/// times out, or exits with a non-zero status.
pub async fn execute_hook(
    ext_dir: &Path,
    hook_path: &str,
    kind: HookKind,
    extension_name: &str,
) -> Result<(), ExtensionError> {
    execute_hook_with_interpreter(ext_dir, hook_path, kind, extension_name, None).await
}

/// Execute a lifecycle hook, optionally with an explicit interpreter.
///
/// Interpreter precedence:
/// 1. `interpreter` (manifest `lifecycle.interpreter`), if non-empty;
/// 2. otherwise dispatch by script extension: `.sh` → `sh`, `.cmd` / `.bat` →
///    `cmd /C` (Windows), `.ps1` → `powershell -File` (Windows);
/// 3. otherwise execute the script directly (legacy behaviour).
///
/// If a required interpreter cannot be found on PATH the hook fails with
/// [`ExtensionError::HookFailed`] naming the interpreter and script — it never
/// silently degrades to success.
pub async fn execute_hook_with_interpreter(
    ext_dir: &Path,
    hook_path: &str,
    kind: HookKind,
    extension_name: &str,
    interpreter: Option<&str>,
) -> Result<(), ExtensionError> {
    let script = ext_dir.join(hook_path);

    if !script.exists() {
        warn!(
            extension = extension_name,
            hook = kind.label(),
            path = %script.display(),
            "lifecycle hook script not found, skipping"
        );
        return Err(ExtensionError::HookNotFound(script.display().to_string()));
    }

    let timeout_secs = kind.timeout_secs();
    let label = kind.label();
    let (program, args) = resolve_hook_invocation(&script, interpreter).ok_or_else(|| {
        let name = hook_interpreter_name(&script, interpreter).unwrap_or("");
        warn!(
            extension = extension_name,
            hook = label,
            interpreter = name,
            path = %script.display(),
            "lifecycle hook interpreter not found"
        );
        ExtensionError::HookFailed {
            extension_name: extension_name.to_owned(),
            hook: label.to_owned(),
            reason: format!("interpreter `{name}` not found for hook script {}", script.display()),
        }
    })?;

    info!(
        extension = extension_name,
        hook = label,
        path = %script.display(),
        program = %program.to_string_lossy(),
        timeout_secs,
        "executing lifecycle hook"
    );

    let mut builder = CmdBuilder::clean_cli(&program);
    builder.args(&args);
    builder.current_dir(ext_dir);
    let child_future = builder.output();

    let result = tokio::time::timeout(std::time::Duration::from_secs(timeout_secs), child_future).await;

    match result {
        Err(_elapsed) => {
            warn!(
                extension = extension_name,
                hook = label,
                timeout_secs,
                "lifecycle hook timed out"
            );
            Err(ExtensionError::HookTimeout {
                extension_name: extension_name.to_owned(),
                hook: label.to_owned(),
                timeout_secs,
            })
        }
        Ok(Err(io_err)) => {
            warn!(
                extension = extension_name,
                hook = label,
                error = %io_err,
                "lifecycle hook I/O error"
            );
            Err(ExtensionError::HookFailed {
                extension_name: extension_name.to_owned(),
                hook: label.to_owned(),
                reason: io_err.to_string(),
            })
        }
        Ok(Ok(output)) => {
            if output.status.success() {
                info!(
                    extension = extension_name,
                    hook = label,
                    "lifecycle hook completed successfully"
                );
                Ok(())
            } else {
                let stderr = String::from_utf8_lossy(&output.stderr);
                let code = output
                    .status
                    .code()
                    .map_or_else(|| "signal".to_owned(), |c| c.to_string());
                warn!(
                    extension = extension_name,
                    hook = label,
                    exit_code = %code,
                    stderr = %stderr,
                    "lifecycle hook exited with error"
                );
                Err(ExtensionError::HookFailed {
                    extension_name: extension_name.to_owned(),
                    hook: label.to_owned(),
                    reason: format!("exit code {code}: {}", stderr.trim()),
                })
            }
        }
    }
}

/// Resolve the executable and leading arguments used to invoke `script`.
///
/// Public so tests and diagnostics can reproduce the exact invocation without
/// spawning through [`execute_hook`]. Returns `None` when the selected
/// interpreter is not available on PATH.
pub fn resolve_hook_invocation(script: &Path, interpreter: Option<&str>) -> Option<(OsString, Vec<OsString>)> {
    let script_arg = script.as_os_str().to_os_string();

    if let Some(interpreter) = hook_interpreter_name(script, interpreter) {
        let program = resolve_interpreter(interpreter)?;
        let mut args = Vec::new();
        // `cmd.exe script.cmd` starts an interactive shell and exits 0 without
        // running the script; the command processor needs `/C <command>`.
        // Matches implicit `.cmd`/`.bat` dispatch and an explicit `cmd` or
        // `cmd.exe` interpreter.
        if is_command_processor(interpreter) {
            args.push(OsString::from("/C"));
        } else if is_powershell(interpreter) {
            // `powershell <script>` parses the path as a command line and
            // truncates at the first space; `-File <script>` keeps it intact.
            //
            // Deliberately no `-NoProfile` / `-ExecutionPolicy Bypass` here:
            // an explicit interpreter may be `pwsh`, which this crate also
            // accepts on non-Windows hosts where `-ExecutionPolicy` is an
            // unknown parameter, and policy bypass is not needed to fix the
            // truncation. Keep the argv minimal and platform-portable; the
            // script path is passed as one argv element, never concatenated
            // into a command string.
            args.push(OsString::from("-File"));
        }
        args.push(script_arg);
        return Some((program, args));
    }

    // No interpreter selected: legacy direct execution.
    Some((script_arg, Vec::new()))
}

/// The interpreter's file name (a bare name is returned unchanged), so
/// `cmd.exe` / `C:\...\pwsh.exe` comparisons don't depend on the full path.
fn interpreter_file_name(name: &str) -> &str {
    Path::new(name)
        .file_name()
        .and_then(|file| file.to_str())
        .unwrap_or(name)
}

/// Whether `name` is the Windows command processor (`cmd` / `cmd.exe`).
fn is_command_processor(name: &str) -> bool {
    let file_name = interpreter_file_name(name);
    file_name.eq_ignore_ascii_case("cmd") || file_name.eq_ignore_ascii_case("cmd.exe")
}

/// Whether `name` is a PowerShell host (`powershell`/`powershell.exe` or the
/// cross-platform `pwsh`/`pwsh.exe`).
fn is_powershell(name: &str) -> bool {
    let file_name = interpreter_file_name(name);
    ["powershell", "powershell.exe", "pwsh", "pwsh.exe"]
        .iter()
        .any(|candidate| file_name.eq_ignore_ascii_case(candidate))
}

/// The interpreter that will be used for a hook, if any. Explicit manifest
/// configuration wins; otherwise the script extension decides.
fn hook_interpreter_name<'a>(script: &'a Path, interpreter: Option<&'a str>) -> Option<&'a str> {
    if let Some(interpreter) = interpreter.map(str::trim).filter(|value| !value.is_empty()) {
        return Some(interpreter);
    }
    let extension = script
        .extension()
        .and_then(|ext| ext.to_str())
        .map(|ext| ext.to_ascii_lowercase());
    match extension.as_deref() {
        Some("sh") => Some("sh"),
        #[cfg(windows)]
        Some("cmd" | "bat") => Some("cmd"),
        #[cfg(windows)]
        Some("ps1") => Some("powershell"),
        _ => None,
    }
}

fn resolve_interpreter(name: &str) -> Option<OsString> {
    // An explicit path is used as-is if it points at a file; a bare name goes
    // through the shared PATH resolver (which also honours PATHEXT on Windows).
    if name.contains('/') || name.contains('\\') {
        return Path::new(name).is_file().then(|| OsString::from(name));
    }
    aionui_runtime::resolve_command_path(name).map(OsString::from)
}

/// Determine whether the `onInstall` hook should run.
///
/// Returns `true` when:
/// - There is no persisted version (first-time install).
/// - The persisted version differs from the current manifest version.
pub fn needs_install_hook(current_version: &str, persisted_version: Option<&str>) -> bool {
    match persisted_version {
        None => true,
        Some(prev) => prev != current_version,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::process::Command;

    // -----------------------------------------------------------------------
    // needs_install_hook
    // -----------------------------------------------------------------------

    #[test]
    fn test_needs_install_first_time() {
        assert!(needs_install_hook("1.0.0", None));
    }

    #[test]
    fn test_needs_install_version_changed() {
        assert!(needs_install_hook("2.0.0", Some("1.0.0")));
    }

    #[test]
    fn test_no_install_same_version() {
        assert!(!needs_install_hook("1.0.0", Some("1.0.0")));
    }

    #[test]
    fn test_needs_install_downgrade() {
        assert!(needs_install_hook("0.9.0", Some("1.0.0")));
    }

    // -----------------------------------------------------------------------
    // HookKind
    // -----------------------------------------------------------------------

    #[test]
    fn test_hook_kind_timeout_values() {
        assert_eq!(HookKind::OnInstall.timeout_secs(), 120);
        assert_eq!(HookKind::OnUninstall.timeout_secs(), 60);
        assert_eq!(HookKind::OnActivate.timeout_secs(), 30);
        assert_eq!(HookKind::OnDeactivate.timeout_secs(), 30);
    }

    #[test]
    fn test_hook_kind_labels() {
        assert_eq!(HookKind::OnInstall.label(), "onInstall");
        assert_eq!(HookKind::OnUninstall.label(), "onUninstall");
        assert_eq!(HookKind::OnActivate.label(), "onActivate");
        assert_eq!(HookKind::OnDeactivate.label(), "onDeactivate");
    }

    // -----------------------------------------------------------------------
    // resolve_hook_path
    // -----------------------------------------------------------------------

    #[test]
    fn test_resolve_hook_path_present() {
        let hooks = LifecycleHooks {
            interpreter: None,
            on_install: Some("scripts/install.sh".into()),
            on_activate: Some("scripts/activate.sh".into()),
            on_deactivate: None,
            on_uninstall: None,
        };
        assert_eq!(
            resolve_hook_path(&hooks, HookKind::OnInstall),
            Some("scripts/install.sh")
        );
        assert_eq!(
            resolve_hook_path(&hooks, HookKind::OnActivate),
            Some("scripts/activate.sh")
        );
        assert_eq!(resolve_hook_path(&hooks, HookKind::OnDeactivate), None);
        assert_eq!(resolve_hook_path(&hooks, HookKind::OnUninstall), None);
    }

    #[test]
    fn test_resolve_hook_path_empty_string() {
        let hooks = LifecycleHooks {
            interpreter: None,
            on_install: Some(String::new()),
            on_activate: None,
            on_deactivate: None,
            on_uninstall: None,
        };
        assert_eq!(resolve_hook_path(&hooks, HookKind::OnInstall), None);
    }

    // -----------------------------------------------------------------------
    // resolve_hook_invocation (interpreter dispatch)
    // -----------------------------------------------------------------------

    #[test]
    fn resolves_sh_scripts_through_the_sh_interpreter() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("hook.sh");
        std::fs::write(&script, "#!/bin/sh\nexit 0\n").unwrap();

        let (program, args) = resolve_hook_invocation(&script, None).expect("`sh` must be available");
        let program = program.to_string_lossy().to_ascii_lowercase();
        assert!(
            program.ends_with("sh") || program.ends_with("sh.exe"),
            "program: {program}"
        );
        assert_eq!(args, vec![script.as_os_str().to_os_string()]);
    }

    #[test]
    fn extensionless_scripts_are_executed_directly() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("hook");
        std::fs::write(&script, b"").unwrap();

        let (program, args) = resolve_hook_invocation(&script, None).expect("direct execution");
        assert_eq!(program, script.as_os_str());
        assert!(args.is_empty());
    }

    // `cmd.exe script.cmd` starts an interactive shell (exit 0, script never
    // runs); the command processor must be given `/C <command>`.
    #[cfg(windows)]
    #[test]
    fn cmd_and_bat_scripts_are_invoked_with_c_slash() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["hook.cmd", "hook.bat"] {
            let script = dir.path().join(name);
            std::fs::write(&script, "@echo off\r\nexit /b 0\r\n").unwrap();

            let (program, args) = resolve_hook_invocation(&script, None).expect("cmd must be on PATH");
            let program_name = std::path::Path::new(&program)
                .file_name()
                .map(|file| file.to_string_lossy().to_ascii_lowercase())
                .unwrap_or_default();
            assert!(
                program_name == "cmd" || program_name == "cmd.exe",
                "{name}: {program_name}"
            );
            assert_eq!(
                args,
                vec![OsString::from("/C"), script.as_os_str().to_os_string()],
                "{name} must be run as `cmd /C <script>`"
            );
        }
    }

    #[cfg(windows)]
    #[test]
    fn explicit_cmd_interpreter_also_gets_c_slash() {
        let dir = tempfile::tempdir().unwrap();
        for interpreter in ["cmd", "cmd.exe"] {
            let script = dir.path().join("hook.cmd");
            std::fs::write(&script, "@echo off\r\nexit /b 0\r\n").unwrap();

            let (program, args) = resolve_hook_invocation(&script, Some(interpreter)).expect("cmd must be on PATH");
            let program_name = std::path::Path::new(&program)
                .file_name()
                .map(|file| file.to_string_lossy().to_ascii_lowercase())
                .unwrap_or_default();
            assert!(
                program_name == "cmd" || program_name == "cmd.exe",
                "explicit interpreter {interpreter}: {program_name}"
            );
            assert_eq!(
                args,
                vec![OsString::from("/C"), script.as_os_str().to_os_string()],
                "explicit interpreter {interpreter} must be run as `cmd /C <script>`"
            );
        }
    }

    #[test]
    fn sh_scripts_do_not_get_a_c_slash() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("hook.sh");
        std::fs::write(&script, "#!/bin/sh\nexit 0\n").unwrap();

        let (_, args) = resolve_hook_invocation(&script, None).expect("`sh` must be available");
        assert_eq!(args, vec![script.as_os_str().to_os_string()]);
        assert!(
            !args.iter().any(|arg| arg == "-File" || arg == "/C"),
            "sh takes the script path directly: {args:?}"
        );
    }

    // `powershell <script>` parses the path as a command line (truncating at a
    // space); `.ps1` hooks must be passed as `-File <script>`.
    #[cfg(windows)]
    #[test]
    fn ps1_scripts_are_invoked_with_file() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("hook.ps1");
        std::fs::write(&script, "exit 0\n").unwrap();

        let (program, args) = resolve_hook_invocation(&script, None).expect("powershell must be on PATH");
        let program_name = std::path::Path::new(&program)
            .file_name()
            .map(|file| file.to_string_lossy().to_ascii_lowercase())
            .unwrap_or_default();
        assert!(
            program_name == "powershell" || program_name == "powershell.exe",
            "program: {program_name}"
        );
        assert_eq!(args, vec![OsString::from("-File"), script.as_os_str().to_os_string()]);
    }

    #[cfg(windows)]
    #[test]
    fn explicit_powershell_interpreter_also_gets_file() {
        let dir = tempfile::tempdir().unwrap();
        for interpreter in ["powershell", "powershell.exe"] {
            let script = dir.path().join("hook.ps1");
            std::fs::write(&script, "exit 0\n").unwrap();

            let (_, args) = resolve_hook_invocation(&script, Some(interpreter))
                .unwrap_or_else(|| panic!("{interpreter} must be on PATH"));
            assert_eq!(
                args,
                vec![OsString::from("-File"), script.as_os_str().to_os_string()],
                "explicit interpreter {interpreter}"
            );
        }
    }

    #[test]
    fn explicit_interpreter_overrides_extension_dispatch() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("hook.sh");
        std::fs::write(&script, "#!/bin/sh\nexit 0\n").unwrap();
        let interpreter = std::env::current_exe().unwrap();

        let (program, args) =
            resolve_hook_invocation(&script, Some(interpreter.to_str().unwrap())).expect("explicit interpreter");
        assert_eq!(program, interpreter.as_os_str());
        assert_eq!(args, vec![script.as_os_str().to_os_string()]);
    }

    #[test]
    fn missing_interpreter_resolves_to_none() {
        assert!(
            resolve_hook_invocation(Path::new("hook.sh"), Some("aionui-no-such-interpreter")).is_none(),
            "a missing interpreter must not fall back to direct execution"
        );
    }

    #[tokio::test]
    async fn missing_interpreter_fails_with_a_clear_reason() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("hook.sh"), "#!/bin/sh\nexit 0\n").unwrap();

        let error = execute_hook_with_interpreter(
            dir.path(),
            "hook.sh",
            HookKind::OnActivate,
            "test-ext",
            Some("aionui-no-such-interpreter"),
        )
        .await
        .expect_err("a missing interpreter must fail");

        match error {
            ExtensionError::HookFailed { reason, .. } => {
                assert!(reason.contains("aionui-no-such-interpreter"), "{reason}");
                assert!(reason.contains("hook.sh"), "{reason}");
            }
            other => panic!("expected HookFailed, got {other:?}"),
        }
    }

    // -----------------------------------------------------------------------
    // execute_hook (async unit tests)
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_execute_hook_script_not_found() {
        let dir = tempfile::tempdir().unwrap();
        let result = execute_hook(dir.path(), "nonexistent.sh", HookKind::OnActivate, "test-ext").await;

        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(matches!(err, ExtensionError::HookNotFound(_)));
    }

    #[tokio::test]
    async fn test_execute_hook_success() {
        let dir = tempfile::tempdir().unwrap();
        let script_path = dir.path().join("hook.sh");
        std::fs::write(&script_path, "#!/bin/sh\nexit 0\n").unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let result = execute_hook(dir.path(), "hook.sh", HookKind::OnActivate, "test-ext").await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_execute_hook_nonzero_exit() {
        let dir = tempfile::tempdir().unwrap();
        let script_path = dir.path().join("fail.sh");
        std::fs::write(&script_path, "#!/bin/sh\necho 'something broke' >&2\nexit 1\n").unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let result = execute_hook(dir.path(), "fail.sh", HookKind::OnInstall, "test-ext").await;

        assert!(result.is_err());
        match result.unwrap_err() {
            ExtensionError::HookFailed {
                extension_name,
                hook,
                reason,
            } => {
                assert_eq!(extension_name, "test-ext");
                assert_eq!(hook, "onInstall");
                assert!(reason.contains("something broke"));
            }
            other => panic!("expected HookFailed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_execute_hook_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let script_path = dir.path().join("slow.sh");
        // Script that sleeps longer than we allow
        std::fs::write(&script_path, "#!/bin/sh\nsleep 60\n").unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        // Use the real dispatch (`.sh` → `sh`) with a short local timeout: the
        // hook kinds' built-in timeouts are 30s+, too slow for a unit test.
        // Stdio is null so the surviving grandchild cannot hold a pipe open
        // (which would block the runtime's blocking pool at shutdown).
        let (program, args) =
            resolve_hook_invocation(&script_path, None).expect("a .sh hook must resolve through the `sh` interpreter");
        let ext_dir = dir.path().to_owned();
        let mut child = Command::new(&program)
            .args(&args)
            .current_dir(&ext_dir)
            .kill_on_drop(true)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("spawn sleeping hook");

        let result = tokio::time::timeout(std::time::Duration::from_millis(200), child.wait()).await;
        assert!(result.is_err(), "should have timed out");

        // Reap the tree so the test does not leave a sleeping process behind.
        let _ = aionui_runtime::kill_process_tree(&mut child).await;
    }

    #[tokio::test]
    async fn test_execute_hook_working_directory() {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("cwd_marker.txt");
        let script_path = dir.path().join("check_cwd.sh");
        // Write cwd to a file so we can verify it. `pwd -W` emits a Win32 path
        // under MSYS (Git Bash); plain `pwd` is the Unix fallback. Without it
        // the emitted `/c/...` path cannot be canonicalized by Windows APIs.
        std::fs::write(
            &script_path,
            "#!/bin/sh\n(pwd -W 2>/dev/null || pwd) > cwd_marker.txt\n",
        )
        .unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let result = execute_hook(dir.path(), "check_cwd.sh", HookKind::OnActivate, "test-ext").await;

        assert!(result.is_ok());
        assert!(marker.exists());
        let cwd_content = std::fs::read_to_string(&marker).unwrap();
        // The cwd written by the script should match the extension dir
        // (may have symlink resolution differences, compare canonical)
        let expected = dir.path().canonicalize().unwrap();
        let actual_trimmed = cwd_content.trim();
        let actual = Path::new(actual_trimmed).canonicalize().unwrap();
        assert_eq!(actual, expected);
    }
}
