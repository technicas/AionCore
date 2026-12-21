//! BUG-125: pinned, checksum-verified officecli installation.
//!
//! Replaces the remote `install.sh` / `install.ps1` execution path. The flow is:
//! build the pinned plan (`officecli_runtime::install_plan`) → download from
//! the mirror with GitHub fallback → verify SHA-256 in memory → stage next to
//! the target (the caller probes the staged binary) → atomically rename over
//! the target. A verification, download, probe or rename failure leaves any
//! existing binary untouched and removes the staged file.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aionui_api_types::OfficecliInstallPlan;
use sha2::{Digest, Sha256};

use crate::error::OfficeError;
use crate::officecli_runtime::staging_file_name;

const DOWNLOAD_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(180);
/// Upper bound for a pinned release asset (~35 MB in 1.0.165). Guards against
/// an oversized or malicious response being buffered in memory.
const MAX_ASSET_BYTES: u64 = 128 * 1024 * 1024;

static STAGING_COUNTER: AtomicU64 = AtomicU64::new(0);

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Case-insensitive SHA-256 verification. An empty payload is rejected even if
/// the expected digest happens to match an empty digest.
pub(crate) fn verify_sha256(bytes: &[u8], expected_sha256: &str) -> Result<(), OfficeError> {
    if bytes.is_empty() {
        return Err(OfficeError::InstallVerificationFailed(
            "downloaded officecli asset is empty".to_owned(),
        ));
    }
    let actual = sha256_hex(bytes);
    if !actual.eq_ignore_ascii_case(expected_sha256.trim()) {
        return Err(OfficeError::InstallVerificationFailed(format!(
            "sha256 mismatch: expected {expected_sha256}, got {actual}"
        )));
    }
    Ok(())
}

fn build_download_client() -> Result<reqwest::Client, OfficeError> {
    reqwest::Client::builder()
        .connect_timeout(DOWNLOAD_CONNECT_TIMEOUT)
        .timeout(DOWNLOAD_TIMEOUT)
        .build()
        .map_err(|e| OfficeError::InstallDownloadFailed(format!("could not build HTTP client: {e}")))
}

/// Download `urls` in order, returning as soon as one returns a non-empty 2xx
/// body within `max_bytes`. Each URL's own failure (network error, non-2xx,
/// oversized response) falls through to the next URL; an empty 2xx body is
/// treated as a verification failure and stops the fallback chain.
pub(crate) async fn download_from_urls(
    client: &reqwest::Client,
    urls: &[String],
    max_bytes: u64,
) -> Result<Vec<u8>, OfficeError> {
    let mut errors = Vec::new();
    for url in urls {
        match download_one(client, url, max_bytes).await {
            Ok(bytes) => return Ok(bytes),
            Err(DownloadFailure::Verification(message)) => {
                return Err(OfficeError::InstallVerificationFailed(message));
            }
            Err(DownloadFailure::Transport(message)) => {
                tracing::warn!(url = %url, error = %message, "officecli asset download attempt failed");
                errors.push(format!("{url}: {message}"));
            }
        }
    }
    Err(OfficeError::InstallDownloadFailed(if errors.is_empty() {
        "no download URL configured".to_owned()
    } else {
        errors.join("; ")
    }))
}

enum DownloadFailure {
    Transport(String),
    Verification(String),
}

async fn download_one(client: &reqwest::Client, url: &str, max_bytes: u64) -> Result<Vec<u8>, DownloadFailure> {
    let response = client
        .get(url)
        .send()
        .await
        .map_err(|e| DownloadFailure::Transport(e.to_string()))?;
    let status = response.status();
    if !status.is_success() {
        return Err(DownloadFailure::Transport(format!("HTTP {status}")));
    }
    if let Some(length) = response.content_length()
        && length > max_bytes
    {
        return Err(DownloadFailure::Transport(format!(
            "response is {length} bytes, exceeding the {max_bytes}-byte limit"
        )));
    }
    let bytes = response
        .bytes()
        .await
        .map_err(|e| DownloadFailure::Transport(e.to_string()))?;
    if bytes.len() as u64 > max_bytes {
        return Err(DownloadFailure::Transport(format!(
            "response is {} bytes, exceeding the {max_bytes}-byte limit",
            bytes.len()
        )));
    }
    if bytes.is_empty() {
        return Err(DownloadFailure::Verification(
            "downloaded officecli asset is empty".to_owned(),
        ));
    }
    Ok(bytes.to_vec())
}

/// Download the pinned plan asset (mirror first, GitHub fallback) and verify
/// its SHA-256 before returning the bytes.
pub(crate) async fn download_verified_asset(plan: &OfficecliInstallPlan) -> Result<Vec<u8>, OfficeError> {
    let client = build_download_client()?;
    download_verified_asset_with_client(&client, plan, MAX_ASSET_BYTES).await
}

pub(crate) async fn download_verified_asset_with_client(
    client: &reqwest::Client,
    plan: &OfficecliInstallPlan,
    max_bytes: u64,
) -> Result<Vec<u8>, OfficeError> {
    let mut urls = vec![plan.source_url.clone()];
    if let Some(fallback) = &plan.fallback_url
        && fallback != &plan.source_url
    {
        urls.push(fallback.clone());
    }
    let bytes = download_from_urls(client, &urls, max_bytes).await?;
    verify_sha256(&bytes, &plan.sha256)?;
    Ok(bytes)
}

/// A verified asset written beside the install target, not yet visible at the
/// target path. Dropping an uncommitted `StagedAsset` removes the temp file.
#[derive(Debug)]
pub(crate) struct StagedAsset {
    temp_path: PathBuf,
    target_path: PathBuf,
    committed: bool,
}

impl StagedAsset {
    pub(crate) fn path(&self) -> &Path {
        &self.temp_path
    }

    /// Atomically replace the target with the staged file. On failure the
    /// existing target is left in place and the staged file is cleaned up.
    pub(crate) fn commit(mut self) -> Result<(), OfficeError> {
        std::fs::rename(&self.temp_path, &self.target_path).map_err(|e| {
            OfficeError::InstallWriteFailed(format!("could not replace {}: {e}", self.target_path.display()))
        })?;
        self.committed = true;
        Ok(())
    }
}

impl Drop for StagedAsset {
    fn drop(&mut self) {
        if !self.committed
            && let Err(error) = std::fs::remove_file(&self.temp_path)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::debug!(
                path = %self.temp_path.display(),
                error = %error,
                "failed to remove staged officecli file"
            );
        }
    }
}

/// Commit a staged asset only when the probe succeeded. A probe failure drops
/// the staged file and leaves the existing target binary in place (BUG-125
/// relapse criterion "probe failed but binary was already replaced").
pub(crate) fn commit_staged_after_probe<T>(
    staged: StagedAsset,
    probe_result: Result<T, OfficeError>,
) -> Result<T, OfficeError> {
    let value = probe_result?;
    staged.commit()?;
    Ok(value)
}

fn unique_staging_id() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos() as u64)
        .unwrap_or(0);
    let counter = STAGING_COUNTER.fetch_add(1, Ordering::Relaxed);
    nanos ^ counter.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ ((u64::from(std::process::id())) << 32)
}

/// Verify `bytes` against `expected_sha256`, then write them to a unique temp
/// file in the target's directory. The target itself is untouched until
/// [`StagedAsset::commit`].
pub(crate) fn stage_verified_asset(
    bytes: &[u8],
    expected_sha256: &str,
    target_path: &Path,
) -> Result<StagedAsset, OfficeError> {
    verify_sha256(bytes, expected_sha256)?;

    let parent = target_path.parent().ok_or_else(|| {
        OfficeError::InstallWriteFailed(format!(
            "install target {} has no parent directory",
            target_path.display()
        ))
    })?;
    std::fs::create_dir_all(parent)
        .map_err(|e| OfficeError::InstallWriteFailed(format!("could not create {}: {e}", parent.display())))?;

    let (temp_path, mut file) = create_staging_file(target_path).map_err(|e| {
        OfficeError::InstallWriteFailed(format!("could not create staging file in {}: {e}", parent.display()))
    })?;

    let write_result = (|| -> std::io::Result<()> {
        file.write_all(bytes)?;
        file.flush()?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(error) = write_result {
        drop(file);
        if let Err(remove_error) = std::fs::remove_file(&temp_path)
            && remove_error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::debug!(
                path = %temp_path.display(),
                error = %remove_error,
                "failed to remove incomplete staged officecli file"
            );
        }
        return Err(OfficeError::InstallWriteFailed(format!(
            "could not write staged officecli file: {error}"
        )));
    }
    drop(file);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let permissions = std::fs::Permissions::from_mode(0o755);
        std::fs::set_permissions(&temp_path, permissions).map_err(|e| {
            OfficeError::InstallWriteFailed(format!("could not make {} executable: {e}", temp_path.display()))
        })?;
    }

    Ok(StagedAsset {
        temp_path,
        target_path: target_path.to_path_buf(),
        committed: false,
    })
}

fn create_staging_file(target_path: &Path) -> std::io::Result<(PathBuf, std::fs::File)> {
    let parent = target_path
        .parent()
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "target has no parent"))?;
    for _ in 0..8 {
        let candidate = parent.join(staging_file_name(target_path, unique_staging_id()));
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&candidate)
        {
            Ok(file) => return Ok((candidate, file)),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        "could not allocate a unique staging file name",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::extract::Path as AxumPath;
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use axum::routing::get;
    use std::sync::{Arc, Mutex};

    struct TestServer {
        base_url: String,
        hits: Arc<Mutex<Vec<String>>>,
        _task: tokio::task::JoinHandle<()>,
    }

    impl Drop for TestServer {
        fn drop(&mut self) {
            self._task.abort();
        }
    }

    async fn start_server(asset: Vec<u8>) -> TestServer {
        let hits: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let asset = Arc::new(asset);
        let hits_for_route = Arc::clone(&hits);
        let asset_for_route = Arc::clone(&asset);
        let app = Router::new().route(
            "/{*path}",
            get(move |AxumPath(path): AxumPath<String>| {
                let hits = Arc::clone(&hits_for_route);
                let asset = Arc::clone(&asset_for_route);
                async move {
                    hits.lock().unwrap().push(path.clone());
                    match path.as_str() {
                        "mirror/asset" => (StatusCode::OK, asset.as_ref().clone()).into_response(),
                        "mirror/empty" => (StatusCode::OK, Vec::new()).into_response(),
                        "mirror/bad-checksum" => (StatusCode::OK, b"tampered".to_vec()).into_response(),
                        "github/asset" => (StatusCode::OK, asset.as_ref().clone()).into_response(),
                        _ => (StatusCode::NOT_FOUND, b"missing".to_vec()).into_response(),
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            if let Err(error) = axum::serve(listener, app).await {
                tracing::debug!(%error, "test asset server stopped");
            }
        });
        TestServer {
            base_url: format!("http://{addr}"),
            hits,
            _task: task,
        }
    }

    fn plan_for(server: &TestServer, source: &str, fallback: Option<&str>, sha256: &str) -> OfficecliInstallPlan {
        OfficecliInstallPlan {
            reason: "missing".into(),
            mode: "download_asset".into(),
            current_version: None,
            target_version: "1.0.165".into(),
            source_url: format!("{}/{source}", server.base_url),
            fallback_url: fallback.map(|path| format!("{}/{path}", server.base_url)),
            sha256: sha256.to_owned(),
            size_bytes: None,
            install_path: None,
        }
    }

    #[test]
    fn verify_sha256_accepts_upper_and_lower_case() {
        let digest = sha256_hex(b"officecli-asset");
        verify_sha256(b"officecli-asset", &digest).unwrap();
        verify_sha256(b"officecli-asset", &digest.to_ascii_uppercase()).unwrap();
    }

    #[test]
    fn verify_sha256_rejects_mismatch_and_empty_payload() {
        let digest = sha256_hex(b"officecli-asset");
        assert!(matches!(
            verify_sha256(b"tampered", &digest),
            Err(OfficeError::InstallVerificationFailed(_))
        ));
        assert!(matches!(
            verify_sha256(b"", &digest),
            Err(OfficeError::InstallVerificationFailed(_))
        ));
    }

    #[tokio::test]
    async fn mirror_success_does_not_touch_fallback() {
        let asset = b"officecli-binary".to_vec();
        let digest = sha256_hex(&asset);
        let server = start_server(asset.clone()).await;
        let plan = plan_for(&server, "mirror/asset", Some("github/asset"), &digest);

        let bytes = download_verified_asset_with_client(&reqwest::Client::new(), &plan, MAX_ASSET_BYTES)
            .await
            .unwrap();

        assert_eq!(bytes, asset);
        assert_eq!(*server.hits.lock().unwrap(), vec!["mirror/asset".to_owned()]);
    }

    #[tokio::test]
    async fn mirror_failure_falls_back_to_github() {
        let asset = b"officecli-binary".to_vec();
        let digest = sha256_hex(&asset);
        let server = start_server(asset.clone()).await;
        let plan = plan_for(&server, "mirror/missing", Some("github/asset"), &digest);

        let bytes = download_verified_asset_with_client(&reqwest::Client::new(), &plan, MAX_ASSET_BYTES)
            .await
            .unwrap();

        assert_eq!(bytes, asset);
        assert_eq!(
            *server.hits.lock().unwrap(),
            vec!["mirror/missing".to_owned(), "github/asset".to_owned()]
        );
    }

    #[tokio::test]
    async fn both_sources_failing_reports_download_failure() {
        let asset = b"officecli-binary".to_vec();
        let digest = sha256_hex(&asset);
        let server = start_server(asset).await;
        let plan = plan_for(&server, "mirror/missing", Some("github/missing"), &digest);

        let err = download_verified_asset_with_client(&reqwest::Client::new(), &plan, MAX_ASSET_BYTES)
            .await
            .unwrap_err();

        assert!(matches!(err, OfficeError::InstallDownloadFailed(_)), "got {err:?}");
        assert_eq!(server.hits.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn checksum_mismatch_is_verification_failure_without_fallback() {
        let asset = b"officecli-binary".to_vec();
        let digest = sha256_hex(&asset);
        let server = start_server(asset).await;
        let plan = plan_for(&server, "mirror/bad-checksum", Some("github/asset"), &digest);

        let err = download_verified_asset_with_client(&reqwest::Client::new(), &plan, MAX_ASSET_BYTES)
            .await
            .unwrap_err();

        assert!(matches!(err, OfficeError::InstallVerificationFailed(_)), "got {err:?}");
        assert_eq!(*server.hits.lock().unwrap(), vec!["mirror/bad-checksum".to_owned()]);
    }

    #[tokio::test]
    async fn empty_download_is_verification_failure_without_fallback() {
        let server = start_server(Vec::new()).await;
        let plan = plan_for(&server, "mirror/empty", Some("github/asset"), &"0".repeat(64));

        let err = download_verified_asset_with_client(&reqwest::Client::new(), &plan, MAX_ASSET_BYTES)
            .await
            .unwrap_err();

        assert!(matches!(err, OfficeError::InstallVerificationFailed(_)), "got {err:?}");
        assert_eq!(*server.hits.lock().unwrap(), vec!["mirror/empty".to_owned()]);
    }

    #[tokio::test]
    async fn oversized_download_is_rejected() {
        let asset = vec![b'a'; 1024];
        let digest = sha256_hex(&asset);
        let server = start_server(asset).await;
        let plan = plan_for(&server, "mirror/asset", None, &digest);

        let err = download_verified_asset_with_client(&reqwest::Client::new(), &plan, 128)
            .await
            .unwrap_err();

        assert!(matches!(err, OfficeError::InstallDownloadFailed(_)), "got {err:?}");
    }

    #[test]
    fn staged_install_leaves_target_untouched_until_commit() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("bin").join("officecli");
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(&target, b"old-binary").unwrap();

        let asset = b"new-binary";
        let digest = sha256_hex(asset);
        let staged = stage_verified_asset(asset, &digest, &target).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"old-binary");
        assert!(staged.path().exists());
        assert_eq!(staged.path().parent(), target.parent());
        assert_ne!(staged.path(), target.as_path());

        staged.commit().unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"new-binary");
        let leftovers: Vec<_> = std::fs::read_dir(target.parent().unwrap())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(leftovers, vec![std::ffi::OsString::from("officecli")]);
    }

    #[test]
    fn staged_asset_drop_removes_temp_file() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("officecli");
        std::fs::write(&target, b"old-binary").unwrap();
        let asset = b"new-binary";
        let digest = sha256_hex(asset);
        let temp_path = {
            let staged = stage_verified_asset(asset, &digest, &target).unwrap();
            staged.path().to_path_buf()
        };
        assert!(!temp_path.exists());
        assert_eq!(std::fs::read(&target).unwrap(), b"old-binary");
    }

    #[test]
    fn verification_failure_before_staging_leaves_no_files() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("officecli");
        std::fs::write(&target, b"old-binary").unwrap();

        let err = stage_verified_asset(b"tampered", &sha256_hex(b"expected"), &target).unwrap_err();

        assert!(matches!(err, OfficeError::InstallVerificationFailed(_)));
        assert_eq!(std::fs::read(&target).unwrap(), b"old-binary");
        let names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(names, vec![std::ffi::OsString::from("officecli")]);
    }

    #[test]
    fn probe_failure_keeps_existing_binary_and_removes_staged_file() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("officecli");
        std::fs::write(&target, b"old-binary").unwrap();
        let asset = b"new-binary";
        let digest = sha256_hex(asset);
        let staged = stage_verified_asset(asset, &digest, &target).unwrap();

        let result = commit_staged_after_probe(
            staged,
            Err::<String, _>(OfficeError::InstallFailed("probe failed".into())),
        );

        assert!(matches!(result, Err(OfficeError::InstallFailed(_))));
        assert_eq!(std::fs::read(&target).unwrap(), b"old-binary");
        let names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(names, vec![std::ffi::OsString::from("officecli")]);
    }

    #[test]
    fn probe_success_commits_new_binary() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("officecli");
        std::fs::write(&target, b"old-binary").unwrap();
        let asset = b"new-binary";
        let digest = sha256_hex(asset);
        let staged = stage_verified_asset(asset, &digest, &target).unwrap();

        let version = commit_staged_after_probe(staged, Ok("1.0.165".to_owned())).unwrap();

        assert_eq!(version, "1.0.165");
        assert_eq!(std::fs::read(&target).unwrap(), b"new-binary");
    }
}
