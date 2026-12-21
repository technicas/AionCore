use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use aionui_api_types::{PreviewState, PreviewStatusEvent, WebSocketMessage};
use aionui_realtime::EventBroadcaster;
use aionui_runtime::Builder as CmdBuilder;
use dashmap::DashMap;
use tokio::sync::Mutex;

use crate::error::OfficeError;
use crate::officecli_install::{commit_staged_after_probe, download_verified_asset, stage_verified_asset};
use crate::officecli_runtime::{
    OFFICECLI_PINNED_VERSION, auto_install_enabled, install_plan, install_target_path, is_update_available,
    normalize_officecli_version, resolve_officecli_path,
};
use crate::port::{allocate_port, is_port_listening};
use crate::types::DocType;

const POLL_INTERVAL_MS: u64 = 100;
/// BUG-036: hard wall-clock budget for one preview's readiness wait. The loop
/// used to rely on 150 × 100ms of virtual sleeps, but a real connect can block
/// for ~2s each, turning the "15s" budget into minutes. A wall-clock deadline
/// bounds the whole wait regardless of per-connect latency.
const PORT_READY_DEADLINE: Duration = Duration::from_secs(15);
const START_PORT_MAX_ATTEMPTS: usize = 3;
const STOP_DELAY_MS: u64 = 500;

/// Result of a successful (or no-op) officecli installation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstalledOfficecli {
    pub version: String,
    pub path: PathBuf,
}

// ---------------------------------------------------------------------------
// ProcessSpawner trait — abstraction for child process management
// ---------------------------------------------------------------------------

#[async_trait::async_trait]
pub trait ProcessSpawner: Send + Sync {
    async fn spawn_officecli(
        &self,
        file_path: &str,
        port: u16,
        doc_type: DocType,
    ) -> Result<Box<dyn ProcessHandle>, OfficeError>;

    /// BUG-125: install (or update to) the pinned, SHA-256-verified release.
    async fn install_officecli(&self) -> Result<InstalledOfficecli, OfficeError>;

    async fn is_officecli_installed(&self) -> bool;

    /// Installed binary and its reported version, or `None` when missing or
    /// not runnable. Used to decide whether a PPT preview needs a consented
    /// update (BUG-125) instead of the old silent replacement.
    async fn installed_officecli(&self) -> Option<InstalledOfficecli>;
}

pub trait ProcessHandle: Send + Sync {
    fn kill(&self);
    fn is_alive(&self) -> bool;
}

/// BUG-036: injectable readiness probe. Production uses the real TCP connect;
/// tests use a fixture so the deadline logic never depends on the network.
#[async_trait::async_trait]
pub trait PortProbe: Send + Sync {
    async fn is_listening(&self, port: u16) -> bool;
}

struct TcpPortProbe;

#[async_trait::async_trait]
impl PortProbe for TcpPortProbe {
    async fn is_listening(&self, port: u16) -> bool {
        is_port_listening(port).await
    }
}

// ---------------------------------------------------------------------------
// WatchSession — per-file preview session
// ---------------------------------------------------------------------------

struct WatchSession {
    user_id: String,
    port: u16,
    process: Box<dyn ProcessHandle>,
    file_path: String,
    doc_type: DocType,
    aborted: bool,
}

// ---------------------------------------------------------------------------
// OfficecliWatchManager
// ---------------------------------------------------------------------------

pub struct OfficecliWatchManager {
    sessions: DashMap<WatchSessionKey, WatchSession>,
    spawner: Arc<dyn ProcessSpawner>,
    broadcaster: Arc<dyn EventBroadcaster>,
    /// BUG-036: readiness probe, injectable in tests.
    probe: Arc<dyn PortProbe>,
    /// BUG-125: snapshot of `AIONUI_OFFICECLI_AUTO_INSTALL` taken at
    /// construction. Defaults to false: missing/outdated officecli returns a
    /// consent-required error instead of silently installing. An explicit
    /// truthy value restores the legacy unattended path (still pinned+verified).
    auto_install: bool,
    /// BUG-125: single-flight guard so concurrent install requests only run
    /// one download/install.
    install_lock: Mutex<()>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct WatchSessionKey {
    user_id: String,
    doc_type: DocType,
    resolved_path: String,
}

impl WatchSessionKey {
    fn new(user_id: &str, resolved_path: &str, doc_type: DocType) -> Self {
        Self {
            user_id: user_id.to_owned(),
            doc_type,
            resolved_path: resolved_path.to_owned(),
        }
    }
}

impl OfficecliWatchManager {
    pub fn new(spawner: Arc<dyn ProcessSpawner>, broadcaster: Arc<dyn EventBroadcaster>) -> Self {
        Self {
            sessions: DashMap::new(),
            spawner,
            broadcaster,
            probe: Arc::new(TcpPortProbe),
            auto_install: auto_install_enabled(),
            install_lock: Mutex::new(()),
        }
    }

    /// BUG-036 test seam: replace the TCP readiness probe.
    pub fn with_port_probe(mut self, probe: Arc<dyn PortProbe>) -> Self {
        self.probe = probe;
        self
    }

    /// BUG-125 test seam: override the auto-install snapshot without touching
    /// the process-wide environment (tests run in parallel).
    pub fn with_auto_install(mut self, enabled: bool) -> Self {
        self.auto_install = enabled;
        self
    }

    pub async fn start(&self, file_path: &str, doc_type: DocType) -> Result<u16, OfficeError> {
        self.start_for_user("system_default_user", file_path, doc_type).await
    }

    pub async fn start_for_user(&self, user_id: &str, file_path: &str, doc_type: DocType) -> Result<u16, OfficeError> {
        let resolved = resolve_path(file_path)?;
        let key = session_key(user_id, &resolved, doc_type);

        if let Some(entry) = self.sessions.get(&key) {
            if !entry.aborted && entry.process.is_alive() {
                return Ok(entry.port);
            }
            drop(entry);
            self.sessions.remove(&key);
        }

        self.broadcast_status_for_user(user_id, doc_type, PreviewState::Starting, None);

        let result = self.try_start(user_id, &resolved, doc_type).await;

        match &result {
            Ok(port) => {
                self.broadcast_status_for_user(user_id, doc_type, PreviewState::Ready, None);
                Ok(*port)
            }
            Err(e) => {
                self.broadcast_status_for_user(
                    user_id,
                    doc_type,
                    PreviewState::Error,
                    Some(public_preview_error_message(e)),
                );
                Err(clone_preview_error(e))
            }
        }
    }

    async fn try_start(&self, user_id: &str, resolved: &str, doc_type: DocType) -> Result<u16, OfficeError> {
        for attempt in 1..=START_PORT_MAX_ATTEMPTS {
            let port = allocate_port()?;
            match self
                .spawn_officecli_with_install(user_id, resolved, port, doc_type)
                .await
            {
                Ok(process) => {
                    self.poll_port_ready(port, resolved).await?;

                    let key = session_key(user_id, resolved, doc_type);
                    self.sessions.insert(
                        key,
                        WatchSession {
                            user_id: user_id.to_owned(),
                            port,
                            process,
                            file_path: resolved.to_owned(),
                            doc_type,
                            aborted: false,
                        },
                    );

                    return Ok(port);
                }
                Err(error) if is_port_in_use_start_failure(&error) && attempt < START_PORT_MAX_ATTEMPTS => {
                    tracing::debug!(
                        port,
                        attempt,
                        max_attempts = START_PORT_MAX_ATTEMPTS,
                        "allocated preview port was already in use; retrying"
                    );
                }
                Err(error) => return Err(error),
            }
        }

        Err(OfficeError::StartFailed(
            "failed to allocate an available preview port".into(),
        ))
    }

    async fn spawn_officecli_with_install(
        &self,
        user_id: &str,
        resolved: &str,
        port: u16,
        doc_type: DocType,
    ) -> Result<Box<dyn ProcessHandle>, OfficeError> {
        // BUG-125: PPT checks for an available update before serving the
        // document. An outdated binary requires explicit consent; it is never
        // replaced silently. The legacy env opt-in keeps the old automatic
        // behavior but uses the pinned, checksum-verified installer.
        if doc_type == DocType::Ppt
            && let Some(installed) = self.spawner.installed_officecli().await
            && is_update_available(&installed.version, OFFICECLI_PINNED_VERSION)
        {
            if !self.auto_install {
                return Err(OfficeError::UpdateConsentRequired {
                    current_version: installed.version,
                });
            }
            tracing::info!(
                current = %installed.version,
                target = OFFICECLI_PINNED_VERSION,
                "automatic officecli update enabled by AIONUI_OFFICECLI_AUTO_INSTALL"
            );
            self.broadcast_status_for_user(user_id, doc_type, PreviewState::Installing, None);
            self.install().await?;
        }

        match self.spawner.spawn_officecli(resolved, port, doc_type).await {
            Ok(process) => Ok(process),
            Err(OfficeError::OfficecliNotFound) => {
                let current_version = self
                    .spawner
                    .installed_officecli()
                    .await
                    .map(|installed| installed.version);
                if !self.auto_install {
                    tracing::warn!(
                        file_path = resolved,
                        "officecli is missing and requires user consent to install"
                    );
                    return Err(OfficeError::InstallConsentRequired { current_version });
                }
                tracing::info!("automatic officecli install enabled by AIONUI_OFFICECLI_AUTO_INSTALL");
                self.broadcast_status_for_user(user_id, doc_type, PreviewState::Installing, None);
                self.install().await?;
                self.spawner.spawn_officecli(resolved, port, doc_type).await
            }
            Err(error) => Err(error),
        }
    }

    /// BUG-125: install the pinned officecli release (or return the already
    /// current installation). Serialized so concurrent requests only perform
    /// one download/install.
    pub async fn install(&self) -> Result<InstalledOfficecli, OfficeError> {
        let _guard = self.install_lock.lock().await;
        if let Some(installed) = self.spawner.installed_officecli().await
            && !is_update_available(&installed.version, OFFICECLI_PINNED_VERSION)
            && self.spawner.is_officecli_installed().await
        {
            return Ok(installed);
        }
        self.spawner.install_officecli().await
    }

    async fn poll_port_ready(&self, port: u16, file_path: &str) -> Result<(), OfficeError> {
        // BUG-036: wall-clock deadline, not a fixed attempt count. Each probe is
        // itself bounded (250ms connect timeout), so this loop cannot stretch
        // the wait past the budget even when the connect stalls.
        let deadline = tokio::time::Instant::now() + PORT_READY_DEADLINE;
        loop {
            if self.probe.is_listening(port).await {
                return Ok(());
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break;
            }
            let sleep = (deadline - now).min(Duration::from_millis(POLL_INTERVAL_MS));
            tokio::time::sleep(sleep).await;
        }
        Err(OfficeError::PortTimeout(file_path.to_owned()))
    }

    pub async fn stop(&self, file_path: &str, doc_type: DocType) {
        self.stop_for_user("system_default_user", file_path, doc_type).await;
    }

    pub async fn stop_for_user(&self, user_id: &str, file_path: &str, doc_type: DocType) {
        let resolved = match resolve_path(file_path) {
            Ok(p) => p,
            Err(_) => return,
        };
        let key = session_key(user_id, &resolved, doc_type);

        tokio::time::sleep(Duration::from_millis(STOP_DELAY_MS)).await;

        if let Some((_, session)) = self.sessions.remove(&key) {
            session.process.kill();
        }
    }

    pub fn stop_all(&self) {
        for entry in self.sessions.iter() {
            tracing::debug!(
                file_path = %entry.value().file_path,
                doc_type = %entry.value().doc_type,
                "stopping preview session"
            );
            entry.value().process.kill();
        }
        self.sessions.clear();
    }

    pub fn stop_all_for_user(&self, user_id: &str) -> usize {
        let keys: Vec<WatchSessionKey> = self
            .sessions
            .iter()
            .filter(|entry| entry.key().user_id == user_id)
            .map(|entry| entry.key().clone())
            .collect();
        let stopped = keys.len();

        for key in keys {
            if let Some((_, session)) = self.sessions.remove(&key) {
                session.process.kill();
            }
        }

        if stopped > 0 {
            tracing::info!(user_id = %user_id, stopped, "stopped office preview sessions for user");
        }
        stopped
    }

    pub fn is_active_port(&self, port: u16, doc_type: DocType) -> bool {
        self.sessions
            .iter()
            .any(|entry| entry.port == port && entry.doc_type == doc_type)
    }

    pub fn is_active_port_for_user(&self, user_id: &str, port: u16, doc_type: DocType) -> bool {
        self.sessions
            .iter()
            .any(|entry| entry.user_id == user_id && entry.port == port && entry.doc_type == doc_type)
    }

    pub fn is_active_watch_port(&self, port: u16) -> bool {
        self.sessions
            .iter()
            .any(|entry| entry.port == port && matches!(entry.doc_type, DocType::Word | DocType::Excel))
    }

    pub fn is_active_watch_port_for_user(&self, user_id: &str, port: u16) -> bool {
        self.sessions.iter().any(|entry| {
            entry.user_id == user_id && entry.port == port && matches!(entry.doc_type, DocType::Word | DocType::Excel)
        })
    }

    pub fn active_session_count(&self) -> usize {
        self.sessions.len()
    }

    /// Port of this user's live watch for `file_path`, or `None` when no such
    /// session exists (never started, already stopped, or the child died).
    ///
    /// The inverse of the `is_active_port*` family above, which asks "is this port
    /// live" — the refresh endpoint arrives with a document and needs the port to
    /// reach its server on.
    ///
    /// `file_path` goes through the same [`resolve_path`] the start path uses before
    /// keying, so a caller may pass any spelling of the path. Skipping that step
    /// would make every lookup miss whenever the caller's spelling differed from the
    /// canonical one, and the failure would look like "no session" rather than a
    /// key mismatch.
    pub(crate) fn active_port_for(&self, user_id: &str, file_path: &str, doc_type: DocType) -> Option<u16> {
        let resolved = resolve_path(file_path).ok()?;
        let entry = self.sessions.get(&session_key(user_id, &resolved, doc_type))?;
        // Same liveness test as `start_for_user`: an aborted or dead session still
        // occupies the map until its next start, and its port serves nothing.
        (!entry.aborted && entry.process.is_alive()).then_some(entry.port)
    }

    fn broadcast_status_for_user(
        &self,
        user_id: &str,
        doc_type: DocType,
        state: PreviewState,
        message: Option<String>,
    ) {
        let event_name = format!("{}.status", doc_type.event_prefix());
        let payload = PreviewStatusEvent { state, message };
        let mut data = match serde_json::to_value(payload) {
            Ok(v) => v,
            Err(e) => {
                tracing::error!("failed to serialize preview status: {e}");
                return;
            }
        };
        data["user_id"] = serde_json::Value::String(user_id.to_owned());
        self.broadcaster.broadcast(WebSocketMessage::new(event_name, data));
    }
}

impl Drop for OfficecliWatchManager {
    fn drop(&mut self) {
        for entry in self.sessions.iter() {
            entry.value().process.kill();
        }
        self.sessions.clear();
    }
}

// ---------------------------------------------------------------------------
// DefaultProcessSpawner — real implementation using tokio::process
// ---------------------------------------------------------------------------

pub struct DefaultProcessSpawner {
    _data_dir: PathBuf,
}

impl DefaultProcessSpawner {
    pub fn new(data_dir: PathBuf) -> Self {
        Self { _data_dir: data_dir }
    }
}

struct TokioProcessHandle {
    child: Mutex<Option<tokio::process::Child>>,
}

impl ProcessHandle for TokioProcessHandle {
    fn kill(&self) {
        if let Ok(mut guard) = self.child.try_lock() {
            if let Some(ref mut child) = *guard {
                let _ = child.start_kill();
            }
            *guard = None;
        }
    }

    fn is_alive(&self) -> bool {
        if let Ok(mut guard) = self.child.try_lock()
            && let Some(ref mut child) = *guard
        {
            return child.try_wait().ok().flatten().is_none();
        }
        false
    }
}

#[async_trait::async_trait]
impl ProcessSpawner for DefaultProcessSpawner {
    async fn spawn_officecli(
        &self,
        file_path: &str,
        port: u16,
        _doc_type: DocType,
    ) -> Result<Box<dyn ProcessHandle>, OfficeError> {
        let officecli = resolve_officecli_path().ok_or(OfficeError::OfficecliNotFound)?;
        if !officecli_supports_watch(&officecli).await {
            return Err(OfficeError::OfficecliNotFound);
        }

        let mut builder = CmdBuilder::new(&officecli);
        builder
            .arg("watch")
            .arg(file_path)
            .arg("--port")
            .arg(port.to_string())
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        let child = builder.spawn().map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                OfficeError::OfficecliNotFound
            } else {
                OfficeError::StartFailed(e.to_string())
            }
        })?;

        Ok(Box::new(TokioProcessHandle {
            child: Mutex::new(Some(child)),
        }))
    }

    async fn install_officecli(&self) -> Result<InstalledOfficecli, OfficeError> {
        // BUG-125: only download the pinned release asset (mirror → GitHub),
        // verify SHA-256, stage beside the target, probe the staged binary, and
        // atomically replace the target. Never executes a remote script.
        let plan = install_plan("missing", None)?;
        let target_path = install_target_path()?;
        tracing::info!(
            platform = std::env::consts::OS,
            arch = std::env::consts::ARCH,
            version = %plan.target_version,
            target = %target_path.display(),
            "installing pinned officecli release"
        );

        let bytes = download_verified_asset(&plan).await?;
        let staged = stage_verified_asset(&bytes, &plan.sha256, &target_path)?;
        let probe_result = match probe_officecli_binary(staged.path()).await {
            Ok(version) if version != OFFICECLI_PINNED_VERSION => Err(OfficeError::InstallVerificationFailed(format!(
                "staged officecli reported version {version}, expected {OFFICECLI_PINNED_VERSION}"
            ))),
            Ok(version) => Ok(version),
            Err(error) => Err(error),
        };
        let version = commit_staged_after_probe(staged, probe_result)?;
        tracing::info!(
            version = %version,
            path = %target_path.display(),
            "officecli installed"
        );
        Ok(InstalledOfficecli {
            version,
            path: target_path,
        })
    }

    async fn is_officecli_installed(&self) -> bool {
        let Some(officecli) = resolve_officecli_path() else {
            return false;
        };

        officecli_supports_watch(&officecli).await
    }

    async fn installed_officecli(&self) -> Option<InstalledOfficecli> {
        let path = resolve_officecli_path()?;
        let version = probe_officecli_version(&path).await.ok()?;
        Some(InstalledOfficecli { version, path })
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn resolve_path(file_path: &str) -> Result<String, OfficeError> {
    let path = Path::new(file_path);
    let resolved = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    Ok(resolved.to_string_lossy().into_owned())
}

fn session_key(user_id: &str, resolved_path: &str, doc_type: DocType) -> WatchSessionKey {
    WatchSessionKey::new(user_id, resolved_path, doc_type)
}

fn is_port_in_use_start_failure(error: &OfficeError) -> bool {
    matches!(error, OfficeError::StartFailed(message) if is_port_in_use_message(message))
}

fn is_port_in_use_message(message: &str) -> bool {
    message.contains("Address already in use")
        || message.contains("Only one usage of each socket address")
        || message.contains("os error 98")
        || message.contains("os error 48")
        || message.contains("os error 10048")
}

/// Run `<path> --version` and return the parsed version token.
async fn probe_officecli_version(path: &Path) -> Result<String, OfficeError> {
    let mut builder = CmdBuilder::clean_cli(path);
    builder.arg("--version");
    let output = builder
        .output()
        .await
        .map_err(|e| OfficeError::InstallFailed(format!("could not run {} --version: {e}", path.display())))?;
    if !output.status.success() {
        return Err(OfficeError::InstallFailed(format!(
            "{} --version exited with {}",
            path.display(),
            output.status
        )));
    }
    let version = normalize_officecli_version(&String::from_utf8_lossy(&output.stdout));
    if version.is_empty() {
        return Err(OfficeError::InstallFailed(format!(
            "{} --version printed no version",
            path.display()
        )));
    }
    Ok(version)
}

/// Probe a staged binary: `--version` must work and `watch --help` must
/// succeed, matching the capability check used when spawning previews.
async fn probe_officecli_binary(path: &Path) -> Result<String, OfficeError> {
    let version = probe_officecli_version(path).await?;
    let mut builder = CmdBuilder::clean_cli(path);
    builder.args(["watch", "--help"]);
    match builder.output().await {
        Ok(output) if output.status.success() => Ok(version),
        Ok(output) => Err(OfficeError::InstallFailed(format!(
            "staged officecli does not support watch (status {})",
            output.status
        ))),
        Err(error) => Err(OfficeError::InstallFailed(format!(
            "could not run staged officecli watch --help: {error}"
        ))),
    }
}

async fn officecli_supports_watch(officecli: &Path) -> bool {
    let mut version = CmdBuilder::clean_cli(officecli);
    version.arg("--version");
    if !version.output().await.is_ok_and(|o| o.status.success()) {
        return false;
    }

    let mut watch_help = CmdBuilder::clean_cli(officecli);
    watch_help.args(["watch", "--help"]);
    let ok = watch_help.output().await.is_ok_and(|o| o.status.success());
    if !ok {
        tracing::warn!("officecli exists but does not expose watch command");
    }
    ok
}

fn clone_preview_error(error: &OfficeError) -> OfficeError {
    match error {
        OfficeError::OfficecliNotFound => OfficeError::OfficecliNotFound,
        OfficeError::InstallConsentRequired { current_version } => OfficeError::InstallConsentRequired {
            current_version: current_version.clone(),
        },
        OfficeError::UpdateConsentRequired { current_version } => OfficeError::UpdateConsentRequired {
            current_version: current_version.clone(),
        },
        OfficeError::InstallFailed(m) => OfficeError::InstallFailed(m.clone()),
        OfficeError::InstallVerificationFailed(m) => OfficeError::InstallVerificationFailed(m.clone()),
        OfficeError::InstallDownloadFailed(m) => OfficeError::InstallDownloadFailed(m.clone()),
        OfficeError::InstallWriteFailed(m) => OfficeError::InstallWriteFailed(m.clone()),
        OfficeError::UnsupportedPlatform(m) => OfficeError::UnsupportedPlatform(m.clone()),
        OfficeError::StartFailed(m) => OfficeError::StartFailed(m.clone()),
        OfficeError::PortTimeout(m) => OfficeError::PortTimeout(m.clone()),
        OfficeError::Io(io) => OfficeError::StartFailed(format!("IO error: {io}")),
        OfficeError::Snapshot(m) => OfficeError::StartFailed(m.clone()),
        OfficeError::Json(e) => OfficeError::StartFailed(format!("JSON error: {e}")),
        OfficeError::Conversion(m) => OfficeError::StartFailed(m.clone()),
        OfficeError::ToolNotFound(m) => OfficeError::StartFailed(m.clone()),
    }
}

fn public_preview_error_message(error: &OfficeError) -> String {
    match error {
        OfficeError::InstallFailed(_)
        | OfficeError::InstallVerificationFailed(_)
        | OfficeError::InstallDownloadFailed(_)
        | OfficeError::InstallWriteFailed(_) => "officecli install failed".to_owned(),
        OfficeError::UnsupportedPlatform(_) => "officecli install unsupported platform".to_owned(),
        OfficeError::OfficecliNotFound => "officecli not found".to_owned(),
        OfficeError::InstallConsentRequired { .. } => "officecli install consent required".to_owned(),
        OfficeError::UpdateConsentRequired { .. } => "officecli update consent required".to_owned(),
        _ => error.to_string(),
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

    /// BUG-036: deterministic readiness probe for the deadline tests.
    struct FixedProbe(bool);

    #[async_trait::async_trait]
    impl PortProbe for FixedProbe {
        async fn is_listening(&self, _port: u16) -> bool {
            self.0
        }
    }

    struct MockProcessHandle {
        alive: AtomicBool,
        killed: AtomicBool,
    }

    impl MockProcessHandle {
        fn new() -> Self {
            Self {
                alive: AtomicBool::new(true),
                killed: AtomicBool::new(false),
            }
        }
    }

    impl ProcessHandle for MockProcessHandle {
        fn kill(&self) {
            self.alive.store(false, Ordering::SeqCst);
            self.killed.store(true, Ordering::SeqCst);
        }

        fn is_alive(&self) -> bool {
            self.alive.load(Ordering::SeqCst)
        }
    }

    struct MockSpawner {
        installed: AtomicBool,
        version: std::sync::Mutex<Option<String>>,
        spawn_count: AtomicU32,
        install_count: AtomicU32,
        fail_spawn: AtomicBool,
        fail_install_with_verification: AtomicBool,
        install_delay_ms: AtomicU32,
        fail_with_address_in_use_once: AtomicBool,
        start_listener: AtomicBool,
    }

    impl MockSpawner {
        fn new() -> Self {
            Self {
                installed: AtomicBool::new(true),
                version: std::sync::Mutex::new(Some(OFFICECLI_PINNED_VERSION.to_owned())),
                spawn_count: AtomicU32::new(0),
                install_count: AtomicU32::new(0),
                fail_spawn: AtomicBool::new(false),
                fail_install_with_verification: AtomicBool::new(false),
                install_delay_ms: AtomicU32::new(0),
                fail_with_address_in_use_once: AtomicBool::new(false),
                start_listener: AtomicBool::new(true),
            }
        }

        fn set_version(&self, version: Option<&str>) {
            *self.version.lock().unwrap() = version.map(str::to_owned);
        }
    }

    #[async_trait::async_trait]
    impl ProcessSpawner for MockSpawner {
        async fn spawn_officecli(
            &self,
            _file_path: &str,
            port: u16,
            _doc_type: DocType,
        ) -> Result<Box<dyn ProcessHandle>, OfficeError> {
            self.spawn_count.fetch_add(1, Ordering::SeqCst);

            if self.fail_spawn.load(Ordering::SeqCst) {
                return Err(OfficeError::StartFailed("mock spawn failure".into()));
            }

            if self.fail_with_address_in_use_once.swap(false, Ordering::SeqCst) {
                return Err(OfficeError::StartFailed("Address already in use (os error 98)".into()));
            }

            if !self.installed.load(Ordering::SeqCst) {
                return Err(OfficeError::OfficecliNotFound);
            }

            if self.start_listener.load(Ordering::SeqCst) {
                let listener = std::net::TcpListener::bind(format!("127.0.0.1:{port}"))
                    .map_err(|e| OfficeError::StartFailed(e.to_string()))?;
                std::mem::forget(listener);
            }

            Ok(Box::new(MockProcessHandle::new()))
        }

        async fn install_officecli(&self) -> Result<InstalledOfficecli, OfficeError> {
            self.install_count.fetch_add(1, Ordering::SeqCst);
            let delay = self.install_delay_ms.load(Ordering::SeqCst);
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(u64::from(delay))).await;
            }
            if self.fail_install_with_verification.load(Ordering::SeqCst) {
                return Err(OfficeError::InstallVerificationFailed("mock sha256 mismatch".into()));
            }
            self.installed.store(true, Ordering::SeqCst);
            self.set_version(Some(OFFICECLI_PINNED_VERSION));
            Ok(InstalledOfficecli {
                version: OFFICECLI_PINNED_VERSION.to_owned(),
                path: PathBuf::from("/mock/officecli"),
            })
        }

        async fn is_officecli_installed(&self) -> bool {
            self.installed.load(Ordering::SeqCst)
        }

        async fn installed_officecli(&self) -> Option<InstalledOfficecli> {
            if !self.installed.load(Ordering::SeqCst) {
                return None;
            }
            let version = self.version.lock().unwrap().clone()?;
            Some(InstalledOfficecli {
                version,
                path: PathBuf::from("/mock/officecli"),
            })
        }
    }

    struct RecordingBroadcaster {
        events: std::sync::Mutex<Vec<WebSocketMessage<serde_json::Value>>>,
    }

    impl RecordingBroadcaster {
        fn new() -> Self {
            Self {
                events: std::sync::Mutex::new(Vec::new()),
            }
        }

        fn events(&self) -> Vec<WebSocketMessage<serde_json::Value>> {
            self.events.lock().unwrap().clone()
        }
    }

    impl EventBroadcaster for RecordingBroadcaster {
        fn broadcast(&self, event: WebSocketMessage<serde_json::Value>) {
            self.events.lock().unwrap().push(event);
        }
    }

    fn make_manager(spawner: Arc<MockSpawner>, broadcaster: Arc<RecordingBroadcaster>) -> OfficecliWatchManager {
        // BUG-125: default behavior is consent-required, independent of the
        // host process environment; auto-install tests opt in explicitly.
        OfficecliWatchManager::new(spawner, broadcaster).with_auto_install(false)
    }

    #[test]
    fn session_key_preserves_fields() {
        let key = session_key("user-1", "/path/to/doc.docx", DocType::Word);
        assert_eq!(key.user_id, "user-1");
        assert_eq!(key.doc_type, DocType::Word);
        assert_eq!(key.resolved_path, "/path/to/doc.docx");
    }

    #[test]
    fn session_key_different_doc_types() {
        let k1 = session_key("user-1", "/a.docx", DocType::Word);
        let k2 = session_key("user-1", "/a.docx", DocType::Excel);
        assert_ne!(k1, k2);
    }

    #[test]
    fn session_key_different_users() {
        let k1 = session_key("user-1", "/a.docx", DocType::Word);
        let k2 = session_key("user-2", "/a.docx", DocType::Word);
        assert_ne!(k1, k2);
    }

    #[test]
    fn session_key_keeps_user_type_and_path_boundaries() {
        let first = session_key("user:word", "/a.docx", DocType::Excel);
        let second = session_key("user", "word:/a.docx", DocType::Excel);
        assert_ne!(first, second);
    }

    #[test]
    fn install_failed_public_preview_message_is_sanitized() {
        let err = OfficeError::InstallFailed("installer stderr".into());
        assert_eq!(public_preview_error_message(&err), "officecli install failed");
        assert_eq!(
            public_preview_error_message(&OfficeError::InstallVerificationFailed("hash mismatch".into())),
            "officecli install failed"
        );
        assert_eq!(
            public_preview_error_message(&OfficeError::InstallDownloadFailed("network".into())),
            "officecli install failed"
        );
        assert_eq!(
            public_preview_error_message(&OfficeError::InstallWriteFailed("denied".into())),
            "officecli install failed"
        );
        assert_eq!(
            public_preview_error_message(&OfficeError::InstallConsentRequired { current_version: None }),
            "officecli install consent required"
        );
        assert_eq!(
            public_preview_error_message(&OfficeError::UpdateConsentRequired {
                current_version: "1.0.1".into()
            }),
            "officecli update consent required"
        );
    }

    #[test]
    fn port_in_use_start_failure_detects_platform_messages() {
        for message in [
            "Address already in use (os error 98)",
            "Address already in use (os error 48)",
            "Only one usage of each socket address (protocol/network address/port) is normally permitted. (os error 10048)",
        ] {
            assert!(is_port_in_use_start_failure(&OfficeError::StartFailed(message.into())));
        }
    }

    #[test]
    fn port_in_use_start_failure_ignores_other_errors() {
        assert!(!is_port_in_use_start_failure(&OfficeError::StartFailed(
            "mock spawn failure".into()
        )));
        assert!(!is_port_in_use_start_failure(&OfficeError::OfficecliNotFound));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn officecli_capability_probe_requires_watch_command() {
        let tmp = tempfile::tempdir().unwrap();
        let officecli = tmp.path().join("officecli");
        std::fs::write(
            &officecli,
            "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then exit 0; fi\nif [ \"$1\" = \"watch\" ] && [ \"$2\" = \"--help\" ]; then exit 1; fi\nexit 0\n",
        )
        .unwrap();
        use std::os::unix::fs::PermissionsExt;
        let mut perms = std::fs::metadata(&officecli).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&officecli, perms).unwrap();

        assert!(!officecli_supports_watch(&officecli).await);
    }

    #[tokio::test]
    async fn probe_officecli_binary_rejects_non_runnable_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("not-officecli");
        std::fs::write(&path, b"not an executable").unwrap();

        let err = probe_officecli_binary(&path).await.unwrap_err();

        assert!(matches!(err, OfficeError::InstallFailed(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn start_creates_session() {
        let spawner = Arc::new(MockSpawner::new());
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster));

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.docx");
        std::fs::write(&file, b"test").unwrap();

        let port = mgr.start(file.to_str().unwrap(), DocType::Word).await.unwrap();
        assert!(port > 0);
        assert_eq!(mgr.active_session_count(), 1);
        assert_eq!(spawner.spawn_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn start_reuses_existing_session() {
        let spawner = Arc::new(MockSpawner::new());
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster));

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.docx");
        std::fs::write(&file, b"test").unwrap();

        let p1 = mgr.start(file.to_str().unwrap(), DocType::Word).await.unwrap();
        let p2 = mgr.start(file.to_str().unwrap(), DocType::Word).await.unwrap();

        assert_eq!(p1, p2);
        assert_eq!(spawner.spawn_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn start_same_file_for_different_users_creates_independent_sessions() {
        let spawner = Arc::new(MockSpawner::new());
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster));

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.docx");
        std::fs::write(&file, b"test").unwrap();
        let path = file.to_str().unwrap();

        let user_a_port = mgr.start_for_user("user-a", path, DocType::Word).await.unwrap();
        let user_b_port = mgr.start_for_user("user-b", path, DocType::Word).await.unwrap();

        assert_ne!(user_a_port, user_b_port);
        assert_eq!(mgr.active_session_count(), 2);
        assert_eq!(spawner.spawn_count.load(Ordering::SeqCst), 2);

        mgr.stop_for_user("user-a", path, DocType::Word).await;
        assert_eq!(mgr.active_session_count(), 1);
        assert!(!mgr.is_active_port(user_a_port, DocType::Word));
        assert!(!mgr.is_active_port_for_user("user-a", user_a_port, DocType::Word));
        assert!(mgr.is_active_port(user_b_port, DocType::Word));
        assert!(mgr.is_active_port_for_user("user-b", user_b_port, DocType::Word));
        assert!(!mgr.is_active_port_for_user("user-a", user_b_port, DocType::Word));

        mgr.stop_for_user("user-b", path, DocType::Word).await;
        assert_eq!(mgr.active_session_count(), 0);
    }

    #[tokio::test]
    async fn start_retries_when_allocated_port_is_taken() {
        let spawner = Arc::new(MockSpawner::new());
        spawner.fail_with_address_in_use_once.store(true, Ordering::SeqCst);
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster));

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.docx");
        std::fs::write(&file, b"test").unwrap();

        let port = mgr.start(file.to_str().unwrap(), DocType::Word).await.unwrap();

        assert!(port > 0);
        assert!(mgr.is_active_port(port, DocType::Word));
        assert_eq!(spawner.spawn_count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn start_different_doc_types_independent() {
        let spawner = Arc::new(MockSpawner::new());
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster));

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.docx");
        std::fs::write(&file, b"test").unwrap();

        let p1 = mgr.start(file.to_str().unwrap(), DocType::Word).await.unwrap();
        let p2 = mgr.start(file.to_str().unwrap(), DocType::Excel).await.unwrap();

        assert_ne!(p1, p2);
        assert_eq!(mgr.active_session_count(), 2);
        assert_eq!(spawner.spawn_count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn stop_removes_session() {
        let spawner = Arc::new(MockSpawner::new());
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster));

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.docx");
        std::fs::write(&file, b"test").unwrap();
        let path = file.to_str().unwrap();

        mgr.start(path, DocType::Word).await.unwrap();
        assert_eq!(mgr.active_session_count(), 1);

        mgr.stop(path, DocType::Word).await;
        assert_eq!(mgr.active_session_count(), 0);
    }

    #[tokio::test]
    async fn stop_all_clears_everything() {
        let spawner = Arc::new(MockSpawner::new());
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster));

        let dir = tempfile::tempdir().unwrap();
        let f1 = dir.path().join("a.docx");
        let f2 = dir.path().join("b.xlsx");
        std::fs::write(&f1, b"a").unwrap();
        std::fs::write(&f2, b"b").unwrap();

        mgr.start(f1.to_str().unwrap(), DocType::Word).await.unwrap();
        mgr.start(f2.to_str().unwrap(), DocType::Excel).await.unwrap();
        assert_eq!(mgr.active_session_count(), 2);

        mgr.stop_all();
        assert_eq!(mgr.active_session_count(), 0);
    }

    #[tokio::test]
    async fn stop_all_for_user_keeps_other_user_sessions() {
        let spawner = Arc::new(MockSpawner::new());
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster));

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("shared.docx");
        std::fs::write(&file, b"test").unwrap();
        let path = file.to_str().unwrap();

        let user_a_port = mgr.start_for_user("user-a", path, DocType::Word).await.unwrap();
        let user_b_port = mgr.start_for_user("user-b", path, DocType::Word).await.unwrap();
        assert_eq!(mgr.active_session_count(), 2);

        assert_eq!(mgr.stop_all_for_user("user-a"), 1);

        assert_eq!(mgr.active_session_count(), 1);
        assert!(!mgr.is_active_port_for_user("user-a", user_a_port, DocType::Word));
        assert!(mgr.is_active_port_for_user("user-b", user_b_port, DocType::Word));
    }

    #[tokio::test]
    async fn is_active_port_returns_true_for_active() {
        let spawner = Arc::new(MockSpawner::new());
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster));

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.docx");
        std::fs::write(&file, b"test").unwrap();

        let port = mgr.start(file.to_str().unwrap(), DocType::Word).await.unwrap();
        assert!(mgr.is_active_port(port, DocType::Word));
        assert!(mgr.is_active_port_for_user("system_default_user", port, DocType::Word));
        assert!(!mgr.is_active_port_for_user("other-user", port, DocType::Word));
        assert!(!mgr.is_active_port(port, DocType::Ppt));
        assert!(!mgr.is_active_port(12345, DocType::Word));
    }

    #[tokio::test]
    async fn is_active_watch_port_accepts_word_and_excel() {
        let spawner = Arc::new(MockSpawner::new());
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster));

        let dir = tempfile::tempdir().unwrap();
        let word_file = dir.path().join("test.docx");
        let excel_file = dir.path().join("test.xlsx");
        let ppt_file = dir.path().join("test.pptx");
        std::fs::write(&word_file, b"w").unwrap();
        std::fs::write(&excel_file, b"e").unwrap();
        std::fs::write(&ppt_file, b"p").unwrap();

        let word_port = mgr.start(word_file.to_str().unwrap(), DocType::Word).await.unwrap();
        let excel_port = mgr.start(excel_file.to_str().unwrap(), DocType::Excel).await.unwrap();
        let ppt_port = mgr.start(ppt_file.to_str().unwrap(), DocType::Ppt).await.unwrap();

        assert!(mgr.is_active_watch_port(word_port));
        assert!(mgr.is_active_watch_port(excel_port));
        assert!(mgr.is_active_watch_port_for_user("system_default_user", word_port));
        assert!(mgr.is_active_watch_port_for_user("system_default_user", excel_port));
        assert!(!mgr.is_active_watch_port_for_user("other-user", word_port));
        assert!(!mgr.is_active_watch_port(ppt_port));
        assert!(!mgr.is_active_watch_port(12345));
    }

    #[tokio::test]
    async fn auto_install_when_not_found() {
        let spawner = Arc::new(MockSpawner::new());
        spawner.installed.store(false, Ordering::SeqCst);
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster)).with_auto_install(true);

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.docx");
        std::fs::write(&file, b"test").unwrap();

        let port = mgr.start(file.to_str().unwrap(), DocType::Word).await.unwrap();
        assert!(port > 0);
        assert_eq!(spawner.install_count.load(Ordering::SeqCst), 1);
        // First spawn fails (not installed), then install, then second spawn succeeds
        assert_eq!(spawner.spawn_count.load(Ordering::SeqCst), 2);
    }

    // BUG-125: with the env switch unset (default), a missing binary must
    // request user consent and MUST NOT install anything.

    #[tokio::test]
    async fn missing_officecli_requires_consent_without_installing() {
        let spawner = Arc::new(MockSpawner::new());
        spawner.installed.store(false, Ordering::SeqCst);
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster)).with_auto_install(false);

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.docx");
        std::fs::write(&file, b"test").unwrap();

        let err = mgr.start(file.to_str().unwrap(), DocType::Word).await.unwrap_err();
        assert!(
            matches!(&err, OfficeError::InstallConsentRequired { current_version: None }),
            "expected install consent required, got {err:?}"
        );
        assert_eq!(
            spawner.install_count.load(Ordering::SeqCst),
            0,
            "nothing may be installed without consent"
        );
        assert_eq!(
            spawner.spawn_count.load(Ordering::SeqCst),
            1,
            "only the initial probe runs; there is no post-install retry"
        );
        let states: Vec<String> = broadcaster
            .events()
            .iter()
            .filter_map(|e| e.data["state"].as_str().map(str::to_owned))
            .collect();
        assert!(
            !states.contains(&"installing".to_owned()),
            "must not broadcast installing: {states:?}"
        );
    }

    #[tokio::test]
    async fn outdated_ppt_requires_update_consent_without_installing() {
        let spawner = Arc::new(MockSpawner::new());
        spawner.set_version(Some("1.0.100"));
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster)).with_auto_install(false);

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.pptx");
        std::fs::write(&file, b"test").unwrap();

        let err = mgr.start(file.to_str().unwrap(), DocType::Ppt).await.unwrap_err();
        assert!(
            matches!(&err, OfficeError::UpdateConsentRequired { current_version } if current_version == "1.0.100"),
            "expected update consent required, got {err:?}"
        );
        assert_eq!(spawner.install_count.load(Ordering::SeqCst), 0);
        assert_eq!(spawner.spawn_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn outdated_ppt_auto_updates_only_when_env_opted_in() {
        let spawner = Arc::new(MockSpawner::new());
        spawner.set_version(Some("1.0.100"));
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster)).with_auto_install(true);

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.pptx");
        std::fs::write(&file, b"test").unwrap();

        let port = mgr.start(file.to_str().unwrap(), DocType::Ppt).await.unwrap();
        assert!(port > 0);
        assert_eq!(spawner.install_count.load(Ordering::SeqCst), 1);
        assert_eq!(spawner.spawn_count.load(Ordering::SeqCst), 1);
        let states: Vec<String> = broadcaster
            .events()
            .iter()
            .filter_map(|e| e.data["state"].as_str().map(str::to_owned))
            .collect();
        assert!(states.contains(&"installing".to_owned()));
        assert!(states.contains(&"ready".to_owned()));
    }

    #[tokio::test]
    async fn current_ppt_version_starts_without_consent() {
        let spawner = Arc::new(MockSpawner::new());
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster));

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.pptx");
        std::fs::write(&file, b"test").unwrap();

        let port = mgr.start(file.to_str().unwrap(), DocType::Ppt).await.unwrap();
        assert!(port > 0);
        assert_eq!(spawner.install_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn broadcasts_starting_and_ready() {
        let spawner = Arc::new(MockSpawner::new());
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster));

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.docx");
        std::fs::write(&file, b"test").unwrap();

        mgr.start(file.to_str().unwrap(), DocType::Word).await.unwrap();

        let events = broadcaster.events();
        assert!(events.len() >= 2);
        assert_eq!(events[0].name, "word-preview.status");
        assert_eq!(events[0].data["state"], "starting");
        assert_eq!(events[1].name, "word-preview.status");
        assert_eq!(events[1].data["state"], "ready");
    }

    #[tokio::test]
    async fn broadcasts_installing_on_auto_install() {
        let spawner = Arc::new(MockSpawner::new());
        spawner.installed.store(false, Ordering::SeqCst);
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster)).with_auto_install(true);

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.docx");
        std::fs::write(&file, b"test").unwrap();

        mgr.start(file.to_str().unwrap(), DocType::Word).await.unwrap();

        let events = broadcaster.events();
        let states: Vec<&str> = events.iter().filter_map(|e| e.data["state"].as_str()).collect();
        assert!(states.contains(&"starting"));
        assert!(states.contains(&"installing"));
        assert!(states.contains(&"ready"));
    }

    #[tokio::test]
    async fn broadcasts_error_on_failure() {
        let spawner = Arc::new(MockSpawner::new());
        spawner.fail_spawn.store(true, Ordering::SeqCst);
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster));

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.docx");
        std::fs::write(&file, b"test").unwrap();

        let result = mgr.start(file.to_str().unwrap(), DocType::Word).await;
        assert!(result.is_err());

        let events = broadcaster.events();
        let last = events.last().unwrap();
        assert_eq!(last.data["state"], "error");
    }

    #[tokio::test(start_paused = true)]
    async fn port_timeout_on_no_listener() {
        let spawner = Arc::new(MockSpawner::new());
        spawner.start_listener.store(false, Ordering::SeqCst);
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr =
            make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster)).with_port_probe(Arc::new(FixedProbe(false)));

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.docx");
        std::fs::write(&file, b"test").unwrap();

        let resolved = resolve_path(file.to_str().unwrap()).unwrap();
        let port = allocate_port().unwrap();
        let started = std::time::Instant::now();
        let result = mgr.poll_port_ready(port, &resolved).await;
        assert!(matches!(result, Err(OfficeError::PortTimeout(_))));
        // BUG-036: with the probe injected, the wait is pure virtual time — no
        // real network, so the test returns immediately instead of ~5 minutes.
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "the injected probe must make the timeout test fast, took {:?}",
            started.elapsed()
        );
    }

    // BUG-036: the deadline (not an attempt count) bounds the wait at 15s of
    // virtual time even though the loop might otherwise run longer.
    #[tokio::test(start_paused = true)]
    async fn poll_port_ready_deadline_is_wall_clock_bounded() {
        let spawner = Arc::new(MockSpawner::new());
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr =
            make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster)).with_port_probe(Arc::new(FixedProbe(false)));

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.docx");
        std::fs::write(&file, b"test").unwrap();
        let resolved = resolve_path(file.to_str().unwrap()).unwrap();
        let port = allocate_port().unwrap();

        let started = tokio::time::Instant::now();
        let result = mgr.poll_port_ready(port, &resolved).await;
        let elapsed = started.elapsed();
        assert!(matches!(result, Err(OfficeError::PortTimeout(_))));
        assert!(
            elapsed >= PORT_READY_DEADLINE,
            "must wait for the deadline, got {elapsed:?}"
        );
        assert!(
            elapsed <= PORT_READY_DEADLINE + Duration::from_secs(1),
            "must not overshoot the deadline by more than one poll, got {elapsed:?}"
        );
    }

    // A port that is already ready must return immediately, never wait.
    #[tokio::test(start_paused = true)]
    async fn poll_port_ready_returns_immediately_when_listening() {
        let spawner = Arc::new(MockSpawner::new());
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr =
            make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster)).with_port_probe(Arc::new(FixedProbe(true)));

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.docx");
        std::fs::write(&file, b"test").unwrap();
        let resolved = resolve_path(file.to_str().unwrap()).unwrap();
        let port = allocate_port().unwrap();

        let started = tokio::time::Instant::now();
        mgr.poll_port_ready(port, &resolved).await.unwrap();
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    #[tokio::test]
    async fn word_ignores_outdated_version_for_update_gate() {
        let spawner = Arc::new(MockSpawner::new());
        spawner.set_version(Some("1.0.100"));
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster));

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.docx");
        std::fs::write(&file, b"test").unwrap();

        mgr.start(file.to_str().unwrap(), DocType::Word).await.unwrap();
        assert_eq!(spawner.install_count.load(Ordering::SeqCst), 0);
        assert_eq!(spawner.spawn_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn install_propagates_verification_failure() {
        let spawner = Arc::new(MockSpawner::new());
        spawner.installed.store(false, Ordering::SeqCst);
        spawner.fail_install_with_verification.store(true, Ordering::SeqCst);
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster));

        let err = mgr.install().await.unwrap_err();
        assert!(matches!(err, OfficeError::InstallVerificationFailed(_)), "got {err:?}");
        assert_eq!(spawner.install_count.load(Ordering::SeqCst), 1);
        assert_eq!(mgr.active_session_count(), 0);
    }

    #[tokio::test]
    async fn install_is_single_flight_for_concurrent_requests() {
        let spawner = Arc::new(MockSpawner::new());
        spawner.installed.store(false, Ordering::SeqCst);
        spawner.install_delay_ms.store(50, Ordering::SeqCst);
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = Arc::new(make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster)));

        let (first, second) = tokio::join!(mgr.install(), mgr.install());

        let first = first.unwrap();
        let second = second.unwrap();
        assert_eq!(first.version, OFFICECLI_PINNED_VERSION);
        assert_eq!(second.version, OFFICECLI_PINNED_VERSION);
        assert_eq!(
            spawner.install_count.load(Ordering::SeqCst),
            1,
            "concurrent installs must only run once"
        );
    }

    #[tokio::test]
    async fn install_skips_download_when_pinned_version_already_present() {
        let spawner = Arc::new(MockSpawner::new());
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster));

        let installed = mgr.install().await.unwrap();

        assert_eq!(installed.version, OFFICECLI_PINNED_VERSION);
        assert_eq!(spawner.install_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn stop_nonexistent_is_no_op() {
        let spawner = Arc::new(MockSpawner::new());
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(spawner, broadcaster);

        mgr.stop("/nonexistent/file.docx", DocType::Word).await;
        assert_eq!(mgr.active_session_count(), 0);
    }

    #[test]
    fn resolve_path_normalizes() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.docx");
        std::fs::write(&file, b"test").unwrap();

        let resolved = resolve_path(file.to_str().unwrap()).unwrap();
        assert!(!resolved.is_empty());
    }

    #[test]
    fn resolve_path_nonexistent_returns_original() {
        let result = resolve_path("/nonexistent/path/test.docx").unwrap();
        assert_eq!(result, "/nonexistent/path/test.docx");
    }
    // -- active_port_for: document → serving port ---------------------------

    #[tokio::test]
    async fn active_port_for_finds_a_live_session() {
        let spawner = Arc::new(MockSpawner::new());
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster));
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("doc.docx");
        std::fs::write(&file, b"x").unwrap();
        let path = file.to_str().unwrap();

        let port = mgr.start_for_user("u1", path, DocType::Word).await.unwrap();

        assert_eq!(
            mgr.active_port_for("u1", path, DocType::Word),
            Some(port),
            "the port serving this document must be reachable from its path"
        );
    }

    /// The lookup has to normalize the path the same way `start_for_user` does before
    /// keying. Without that, a caller spelling the path differently — which is the
    /// normal case, since the refresh request carries whatever the tab holds — would
    /// miss, and the miss would read as "no session" rather than a key mismatch.
    #[tokio::test]
    async fn active_port_for_normalizes_the_path_like_start_does() {
        let spawner = Arc::new(MockSpawner::new());
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster));
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("doc.docx");
        std::fs::write(&file, b"x").unwrap();

        let port = mgr
            .start_for_user("u1", file.to_str().unwrap(), DocType::Word)
            .await
            .unwrap();

        // Same file, spelled with a redundant `.` segment.
        let indirect = dir.path().join(".").join("doc.docx");
        assert_eq!(
            mgr.active_port_for("u1", indirect.to_str().unwrap(), DocType::Word),
            Some(port)
        );
    }

    #[tokio::test]
    async fn active_port_for_is_none_for_other_users_doc_types_and_unknown_paths() {
        let spawner = Arc::new(MockSpawner::new());
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster));
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("doc.docx");
        std::fs::write(&file, b"x").unwrap();
        let path = file.to_str().unwrap();

        mgr.start_for_user("u1", path, DocType::Word).await.unwrap();

        // Another user's session must not be reachable — the port would let them
        // drive a document they never opened.
        assert_eq!(mgr.active_port_for("u2", path, DocType::Word), None);
        // Same path, different doc type is a different session.
        assert_eq!(mgr.active_port_for("u1", path, DocType::Excel), None);
        // Never-started document.
        let other = dir.path().join("absent.docx");
        assert_eq!(mgr.active_port_for("u1", other.to_str().unwrap(), DocType::Word), None);
    }

    /// A stopped session leaves nothing to refresh. Returning its old port would
    /// point the switch call at a port serving nothing — or, worse, at whatever took
    /// it over.
    #[tokio::test]
    async fn active_port_for_is_none_after_stop() {
        let spawner = Arc::new(MockSpawner::new());
        let broadcaster = Arc::new(RecordingBroadcaster::new());
        let mgr = make_manager(Arc::clone(&spawner), Arc::clone(&broadcaster));
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("doc.docx");
        std::fs::write(&file, b"x").unwrap();
        let path = file.to_str().unwrap();

        mgr.start_for_user("u1", path, DocType::Word).await.unwrap();
        mgr.stop_for_user("u1", path, DocType::Word).await;

        assert_eq!(mgr.active_port_for("u1", path, DocType::Word), None);
    }
}
