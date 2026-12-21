use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};

use aionui_api_types::OfficecliInstallPlan;
use aionui_runtime::resolve_command_path;

/// BUG-125: officecli is installed only from the pinned release recorded here,
/// after downloading the asset over HTTPS and verifying its SHA-256. The remote
/// `install.sh` / `install.ps1` path (upstream #4405) is gone.
pub const OFFICECLI_PINNED_VERSION: &str = "1.0.165";

pub(crate) const OFFICECLI_RELEASE_MIRROR_BASE: &str = "https://d.officecli.ai/releases/download";
pub(crate) const OFFICECLI_RELEASE_GITHUB_BASE: &str = "https://github.com/iOfficeAI/OfficeCLI/releases/download";

/// BUG-125: optional compatibility switch. Automatic installation/update now
/// defaults to OFF; setting this variable to an explicit truthy value
/// (`1`, `true`, `on`, `yes`, case-insensitive, trimmed) restores the legacy
/// unattended behavior, still using the pinned, checksum-verified download.
pub(crate) const OFFICECLI_AUTO_INSTALL_ENV: &str = "AIONUI_OFFICECLI_AUTO_INSTALL";

/// Whether unattended automatic install/update is enabled. Defaults to `false`;
/// only explicit truthy values enable it, so the silent-install vulnerability
/// cannot come back through an unset or typo'd variable.
pub(crate) fn auto_install_enabled() -> bool {
    auto_install_enabled_for(std::env::var_os(OFFICECLI_AUTO_INSTALL_ENV).as_deref())
}

fn auto_install_enabled_for(value: Option<&OsStr>) -> bool {
    match value.and_then(OsStr::to_str) {
        Some(raw) => matches!(raw.trim().to_ascii_lowercase().as_str(), "1" | "true" | "on" | "yes"),
        None => false,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OfficecliTarget {
    LinuxGnuX64,
    LinuxGnuArm64,
    LinuxMuslX64,
    LinuxMuslArm64,
    MacX64,
    MacArm64,
    WindowsX64,
    WindowsArm64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OfficecliReleaseAsset {
    pub asset_name: &'static str,
    pub sha256: &'static str,
    pub size_bytes: u64,
}

/// Pinned release assets for [`OFFICECLI_PINNED_VERSION`]. Hashes and sizes
/// were cross-checked against both the mirror (`SHA256SUMS.mirror`) and GitHub
/// (`SHA256SUMS.github`); the two lists matched byte-for-byte.
pub(crate) fn asset_for_target(target: OfficecliTarget) -> OfficecliReleaseAsset {
    match target {
        OfficecliTarget::LinuxGnuX64 => OfficecliReleaseAsset {
            asset_name: "officecli-linux-x64",
            sha256: "cd86f8811322388cbc3790f720aa712271182b467b94b21cc4e32b7d124e9396",
            size_bytes: 35_569_297,
        },
        OfficecliTarget::LinuxGnuArm64 => OfficecliReleaseAsset {
            asset_name: "officecli-linux-arm64",
            sha256: "c70f153ade9e0a141b5054f6aa9b98b26d2066de121c35da9541cf25f5d30c48",
            size_bytes: 34_959_923,
        },
        OfficecliTarget::LinuxMuslX64 => OfficecliReleaseAsset {
            asset_name: "officecli-linux-alpine-x64",
            sha256: "5f0a9b0540fada145f8ae9d8f6c48350298a0f903e3cfd3429962a086abb8a53",
            size_bytes: 35_586_619,
        },
        OfficecliTarget::LinuxMuslArm64 => OfficecliReleaseAsset {
            asset_name: "officecli-linux-alpine-arm64",
            sha256: "f9a17cdaaa9d17f1273ed0738def7e1bf2da59d78891704d2a7ea52114921b6e",
            size_bytes: 35_000_459,
        },
        OfficecliTarget::MacX64 => OfficecliReleaseAsset {
            asset_name: "officecli-mac-x64",
            sha256: "1cd125de6270b437439a96ecf1ebab9fa3717171ef46f5288c6080b98ec60de4",
            size_bytes: 34_954_160,
        },
        OfficecliTarget::MacArm64 => OfficecliReleaseAsset {
            asset_name: "officecli-mac-arm64",
            sha256: "060994f5833462a78753145f2b882b30edb5a96c7536ef68a5a3b5deada7d393",
            size_bytes: 33_979_392,
        },
        OfficecliTarget::WindowsX64 => OfficecliReleaseAsset {
            asset_name: "officecli-win-x64.exe",
            sha256: "cd983991c456c820fc85121dabcf4694d58a86a627821cbdde3b4c5452688ed5",
            size_bytes: 33_600_485,
        },
        OfficecliTarget::WindowsArm64 => OfficecliReleaseAsset {
            asset_name: "officecli-win-arm64.exe",
            sha256: "2970f204d7b42a2358a061b532fa53aea740c866f2f62d79a75b235a6e8fc9a2",
            size_bytes: 34_038_769,
        },
    }
}

/// Resolve a triple of (os, arch, libc) to a supported manifest target.
/// `musl` only affects Linux; it is ignored on other OSes.
pub(crate) fn resolve_target(os: &str, arch: &str, musl: bool) -> Option<OfficecliTarget> {
    match (os, arch) {
        ("linux", "x86_64") | ("linux", "amd64") => Some(if musl {
            OfficecliTarget::LinuxMuslX64
        } else {
            OfficecliTarget::LinuxGnuX64
        }),
        ("linux", "aarch64") | ("linux", "arm64") => Some(if musl {
            OfficecliTarget::LinuxMuslArm64
        } else {
            OfficecliTarget::LinuxGnuArm64
        }),
        ("macos", "x86_64") | ("macos", "amd64") => Some(OfficecliTarget::MacX64),
        ("macos", "aarch64") | ("macos", "arm64") => Some(OfficecliTarget::MacArm64),
        ("windows", "x86_64") | ("windows", "amd64") => Some(OfficecliTarget::WindowsX64),
        ("windows", "aarch64") | ("windows", "arm64") => Some(OfficecliTarget::WindowsArm64),
        _ => None,
    }
}

pub(crate) fn current_target() -> Option<OfficecliTarget> {
    resolve_target(std::env::consts::OS, std::env::consts::ARCH, cfg!(target_env = "musl"))
}

pub(crate) fn release_asset_url(base: &str, version: &str, asset: &OfficecliReleaseAsset) -> String {
    format!("{base}/v{version}/{}", asset.asset_name)
}

/// Build the install plan shown to the user for consent. Fails with
/// [`OfficeError::UnsupportedPlatform`] when this build has no pinned asset.
pub(crate) fn install_plan(
    reason: &str,
    current_version: Option<String>,
) -> Result<OfficecliInstallPlan, crate::error::OfficeError> {
    let target = current_target().ok_or_else(|| {
        crate::error::OfficeError::UnsupportedPlatform(format!("{}/{}", std::env::consts::OS, std::env::consts::ARCH))
    })?;
    Ok(install_plan_for_target(target, reason, current_version))
}

pub(crate) fn install_plan_for_target(
    target: OfficecliTarget,
    reason: &str,
    current_version: Option<String>,
) -> OfficecliInstallPlan {
    let asset = asset_for_target(target);
    OfficecliInstallPlan {
        reason: reason.to_owned(),
        mode: "download_asset".to_owned(),
        current_version,
        target_version: OFFICECLI_PINNED_VERSION.to_owned(),
        source_url: release_asset_url(OFFICECLI_RELEASE_MIRROR_BASE, OFFICECLI_PINNED_VERSION, &asset),
        fallback_url: Some(release_asset_url(
            OFFICECLI_RELEASE_GITHUB_BASE,
            OFFICECLI_PINNED_VERSION,
            &asset,
        )),
        sha256: asset.sha256.to_owned(),
        size_bytes: Some(asset.size_bytes),
        install_path: current_install_path().map(|path| path.to_string_lossy().into_owned()),
    }
}

/// Normalize an `officecli --version` string ("officecli v1.0.165\n") to its
/// bare version token ("1.0.165").
pub(crate) fn normalize_officecli_version(raw: &str) -> String {
    raw.split_whitespace()
        .last()
        .unwrap_or_default()
        .trim_start_matches('v')
        .to_owned()
}

fn parse_version(raw: &str) -> Option<Vec<u64>> {
    let normalized = normalize_officecli_version(raw);
    if normalized.is_empty() {
        return None;
    }
    let mut parts = Vec::new();
    for segment in normalized.split('.') {
        // Ignore pre-release/build suffixes on the numeric part (e.g. "1.0.165-beta").
        let numeric: String = segment.chars().take_while(|c| c.is_ascii_digit()).collect();
        if numeric.is_empty() {
            return None;
        }
        parts.push(numeric.parse::<u64>().ok()?);
    }
    Some(parts)
}

/// True only when `installed` parses as a version strictly lower than
/// `target`. Unparseable local versions never block preview.
pub(crate) fn is_update_available(installed: &str, target: &str) -> bool {
    let (Some(installed), Some(target)) = (parse_version(installed), parse_version(target)) else {
        return false;
    };
    let len = installed.len().max(target.len());
    for index in 0..len {
        let left = installed.get(index).copied().unwrap_or(0);
        let right = target.get(index).copied().unwrap_or(0);
        if left != right {
            return left < right;
        }
    }
    false
}

pub(crate) fn resolve_officecli_path() -> Option<PathBuf> {
    resolve_command_path("officecli").or_else(resolve_known_officecli_install_path)
}

fn resolve_known_officecli_install_path() -> Option<PathBuf> {
    resolve_known_officecli_install_path_from_env(
        std::env::var_os("HOME").as_deref(),
        std::env::var_os("LOCALAPPDATA").as_deref(),
    )
}

fn resolve_known_officecli_install_path_from_env(
    home: Option<&OsStr>,
    local_app_data: Option<&OsStr>,
) -> Option<PathBuf> {
    let mut candidates = Vec::new();

    if let Some(local_app_data) = local_app_data {
        candidates.push(install_path_windows(local_app_data));
    }

    if let Some(home) = home {
        candidates.push(install_path_unix(home));
    }

    candidates.into_iter().find(|path| path.is_file())
}

fn install_path_windows(local_app_data: &OsStr) -> PathBuf {
    PathBuf::from(local_app_data).join("OfficeCli").join("officecli.exe")
}

fn install_path_unix(home: &OsStr) -> PathBuf {
    PathBuf::from(home).join(".local").join("bin").join("officecli")
}

/// Where the installer writes the pinned binary on this host.
pub(crate) fn install_target_path() -> Result<PathBuf, crate::error::OfficeError> {
    install_target_path_from_env(
        std::env::consts::OS,
        std::env::var_os("HOME").as_deref(),
        std::env::var_os("LOCALAPPDATA").as_deref(),
    )
}

pub(crate) fn install_target_path_from_env(
    os: &str,
    home: Option<&OsStr>,
    local_app_data: Option<&OsStr>,
) -> Result<PathBuf, crate::error::OfficeError> {
    if os == "windows" {
        local_app_data
            .map(install_path_windows)
            .ok_or_else(|| crate::error::OfficeError::InstallWriteFailed("LOCALAPPDATA is not set".to_owned()))
    } else {
        home.map(install_path_unix)
            .ok_or_else(|| crate::error::OfficeError::InstallWriteFailed("HOME is not set".to_owned()))
    }
}

pub(crate) fn current_install_path() -> Option<PathBuf> {
    install_target_path().ok()
}

/// `officecli` executable name for a staged install in `target_path`'s
/// directory, preserving the `.exe` suffix on Windows so the probe can run it.
pub(crate) fn staging_file_name(target_path: &Path, unique: u64) -> OsString {
    let extension = target_path
        .extension()
        .map(|ext| format!(".{}", ext.to_string_lossy()))
        .unwrap_or_default();
    OsString::from(format!(".officecli-install-{unique}{extension}"))
}

#[cfg(test)]
pub(crate) fn resolve_officecli_path_from_env_for_test(
    path_env: Option<&OsStr>,
    home: Option<&Path>,
    local_app_data: Option<&Path>,
) -> Option<PathBuf> {
    find_officecli_in_path(path_env).or_else(|| {
        resolve_known_officecli_install_path_from_env(home.map(Path::as_os_str), local_app_data.map(Path::as_os_str))
    })
}

#[cfg(test)]
fn find_officecli_in_path(path_env: Option<&OsStr>) -> Option<PathBuf> {
    let path_env = path_env?;
    for dir in std::env::split_paths(path_env) {
        let candidate = dir.join("officecli");
        if candidate.is_file() {
            return Some(candidate);
        }

        #[cfg(windows)]
        {
            let candidate = dir.join("officecli.exe");
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_marker_file(path: &std::path::Path) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, b"#!/bin/sh\nexit 0\n").unwrap();
    }

    #[test]
    fn officecli_resolution_uses_path_binary_not_legacy_prefix() {
        let tmp = tempfile::tempdir().unwrap();
        let path_bin = tmp.path().join("path-bin").join("officecli");
        let legacy_bin = ["runtime", "node", "tools", "officecli", "bin", "officecli"]
            .into_iter()
            .fold(tmp.path().to_path_buf(), |path, segment| path.join(segment));
        write_marker_file(&path_bin);
        write_marker_file(&legacy_bin);

        let path_env = std::env::join_paths([path_bin.parent().unwrap()]).unwrap();
        let resolved = resolve_officecli_path_from_env_for_test(Some(&path_env), Some(tmp.path()), None);

        assert_eq!(resolved, Some(path_bin));
    }

    #[test]
    fn officecli_resolution_discovers_windows_installer_location() {
        let tmp = tempfile::tempdir().unwrap();
        let local_app_data = tmp.path().join("LocalAppData");
        let officecli_exe = local_app_data.join("OfficeCli").join("officecli.exe");
        std::fs::create_dir_all(officecli_exe.parent().unwrap()).unwrap();
        std::fs::write(&officecli_exe, b"fake exe").unwrap();

        let resolved = resolve_officecli_path_from_env_for_test(None, None, Some(&local_app_data));

        assert_eq!(resolved, Some(officecli_exe));
    }

    // BUG-125: the automatic install switch must default to OFF. Only an
    // explicit truthy value restores the legacy unattended behavior.

    #[test]
    fn auto_install_defaults_to_disabled_when_unset() {
        assert!(!auto_install_enabled_for(None));
    }

    #[test]
    fn auto_install_enabled_by_explicit_truthy_values() {
        for value in ["1", "true", "TRUE", "on", "ON", "yes", "  True  "] {
            assert!(
                auto_install_enabled_for(Some(OsStr::new(value))),
                "{value:?} must enable automatic installation"
            );
        }
    }

    #[test]
    fn auto_install_stays_disabled_for_falsey_and_unknown_values() {
        for value in ["", "0", "false", "FALSE", "off", "OFF", "disabled?", "2"] {
            assert!(
                !auto_install_enabled_for(Some(OsStr::new(value))),
                "{value:?} must keep automatic installation disabled"
            );
        }
    }

    #[test]
    fn manifest_entries_are_complete_and_hashes_are_64_hex() {
        let targets = [
            OfficecliTarget::LinuxGnuX64,
            OfficecliTarget::LinuxGnuArm64,
            OfficecliTarget::LinuxMuslX64,
            OfficecliTarget::LinuxMuslArm64,
            OfficecliTarget::MacX64,
            OfficecliTarget::MacArm64,
            OfficecliTarget::WindowsX64,
            OfficecliTarget::WindowsArm64,
        ];
        let mut names = std::collections::HashSet::new();
        for target in targets {
            let asset = asset_for_target(target);
            assert!(!asset.asset_name.is_empty());
            assert!(asset.size_bytes > 0);
            assert_eq!(asset.sha256.len(), 64, "sha256 for {:?} must be 64 hex chars", target);
            assert!(asset.sha256.chars().all(|c| c.is_ascii_hexdigit()));
            assert_eq!(asset.sha256, asset.sha256.to_ascii_lowercase());
            assert!(names.insert(asset.asset_name), "duplicate asset {:?}", asset.asset_name);
        }
    }

    #[test]
    fn resolve_target_maps_supported_platforms() {
        assert_eq!(
            resolve_target("linux", "x86_64", false),
            Some(OfficecliTarget::LinuxGnuX64)
        );
        assert_eq!(
            resolve_target("linux", "x86_64", true),
            Some(OfficecliTarget::LinuxMuslX64)
        );
        assert_eq!(
            resolve_target("linux", "aarch64", false),
            Some(OfficecliTarget::LinuxGnuArm64)
        );
        assert_eq!(
            resolve_target("linux", "aarch64", true),
            Some(OfficecliTarget::LinuxMuslArm64)
        );
        assert_eq!(resolve_target("macos", "x86_64", false), Some(OfficecliTarget::MacX64));
        assert_eq!(
            resolve_target("macos", "aarch64", false),
            Some(OfficecliTarget::MacArm64)
        );
        assert_eq!(
            resolve_target("windows", "x86_64", false),
            Some(OfficecliTarget::WindowsX64)
        );
        assert_eq!(
            resolve_target("windows", "aarch64", false),
            Some(OfficecliTarget::WindowsArm64)
        );
    }

    #[test]
    fn resolve_target_rejects_unsupported_platforms() {
        assert_eq!(resolve_target("linux", "riscv64", false), None);
        assert_eq!(resolve_target("freebsd", "x86_64", false), None);
        assert_eq!(resolve_target("windows", "x86", false), None);
    }

    #[test]
    fn install_plan_pins_version_and_prefers_mirror_with_github_fallback() {
        let plan = install_plan_for_target(OfficecliTarget::WindowsX64, "missing", None);
        assert_eq!(plan.reason, "missing");
        assert_eq!(plan.mode, "download_asset");
        assert_eq!(plan.target_version, OFFICECLI_PINNED_VERSION);
        assert_eq!(
            plan.source_url,
            format!("https://d.officecli.ai/releases/download/v{OFFICECLI_PINNED_VERSION}/officecli-win-x64.exe")
        );
        assert_eq!(
            plan.fallback_url.as_deref(),
            Some(
                format!(
                    "https://github.com/iOfficeAI/OfficeCLI/releases/download/v{OFFICECLI_PINNED_VERSION}/officecli-win-x64.exe"
                )
                .as_str()
            )
        );
        assert_eq!(plan.sha256, asset_for_target(OfficecliTarget::WindowsX64).sha256);
        assert_eq!(
            plan.size_bytes,
            Some(asset_for_target(OfficecliTarget::WindowsX64).size_bytes)
        );
    }

    #[test]
    fn install_plan_for_update_carries_current_version() {
        let plan = install_plan_for_target(OfficecliTarget::LinuxGnuX64, "update", Some("1.0.100".to_owned()));
        assert_eq!(plan.reason, "update");
        assert_eq!(plan.current_version.as_deref(), Some("1.0.100"));
        assert_eq!(plan.target_version, OFFICECLI_PINNED_VERSION);
        assert!(plan.source_url.ends_with("/officecli-linux-x64"));
    }

    #[test]
    fn normalize_version_strips_cli_prefix_and_whitespace() {
        assert_eq!(normalize_officecli_version("officecli v1.0.165\n"), "1.0.165");
        assert_eq!(normalize_officecli_version("v1.0.165"), "1.0.165");
        assert_eq!(normalize_officecli_version("1.0.165"), "1.0.165");
        assert_eq!(normalize_officecli_version(""), "");
    }

    #[test]
    fn update_available_only_when_installed_is_older() {
        assert!(is_update_available("1.0.164", "1.0.165"));
        assert!(is_update_available("1.0.9", "1.0.165"));
        assert!(is_update_available("0.9.9", "1.0.165"));
        assert!(is_update_available("v1.0.1", "1.0.165"));
        assert!(!is_update_available("1.0.165", "1.0.165"));
        assert!(!is_update_available("v1.0.165", "1.0.165"));
        assert!(!is_update_available("1.0.166", "1.0.165"));
        assert!(!is_update_available("2.0.0", "1.0.165"));
        assert!(!is_update_available("unknown", "1.0.165"));
        assert!(!is_update_available("", "1.0.165"));
    }

    #[test]
    fn install_target_path_per_platform() {
        let windows =
            install_target_path_from_env("windows", None, Some(OsStr::new(r"C:\Users\u\AppData\Local"))).unwrap();
        assert_eq!(
            windows,
            PathBuf::from(r"C:\Users\u\AppData\Local\OfficeCli\officecli.exe")
        );
        let unix = install_target_path_from_env("linux", Some(OsStr::new("/home/u")), None).unwrap();
        assert_eq!(unix, PathBuf::from("/home/u/.local/bin/officecli"));
        assert!(matches!(
            install_target_path_from_env("windows", None, None),
            Err(crate::error::OfficeError::InstallWriteFailed(_))
        ));
        assert!(matches!(
            install_target_path_from_env("linux", None, None),
            Err(crate::error::OfficeError::InstallWriteFailed(_))
        ));
    }

    #[test]
    fn staging_file_name_preserves_exe_suffix() {
        let name = staging_file_name(Path::new(r"C:\x\OfficeCli\officecli.exe"), 7);
        assert_eq!(name, OsString::from(".officecli-install-7.exe"));
        let unix = staging_file_name(Path::new("/home/u/.local/bin/officecli"), 7);
        assert_eq!(unix, OsString::from(".officecli-install-7"));
    }
}
