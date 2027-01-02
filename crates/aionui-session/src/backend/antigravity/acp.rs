//! `agy acp` (Antigravity ACP stdio server) command construction, version
//! gate, dialect selection and probe cache — BUG-142 stage A.
//!
//! Stage A is opt-in only: nothing here routes on its own. The route decision
//! lives in `aionui-ai-agent` (`session_agent::antigravity_acp_route`), which
//! reads `AIONUI_ANTIGRAVITY_ACP` and calls the pure gate + probe helpers
//! below. Only `agy` 1.6.7 was measured against `agy acp` (P5-1833 zero-quota
//! handshake probe: `initialize` + `session/new`); older releases are not
//! admitted (Lead decision Q1, 2027-01-02).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, SystemTime};

use aionui_common::{CommandSpec, EnvVar};
use aionui_process::Spawner;

use super::super::acp_conn::AcpDialectOptions;
use super::super::cli_version::{VersionVerdict, classify, probe_cli_version};
use super::argv::apply_default_spawn_env;

/// Lowest `agy` release admitted onto the ACP transport.
///
/// `1.6.7` is the ONLY release the `agy acp` handshake was verified against
/// (P5-1833: `initialize` + `session/new`). Older releases (1.5.1 / 1.5.8 /
/// 1.5.10) were only mentioned in upstream discussion and are NOT admitted
/// (Lead decision Q1). Semantically independent of
/// `cli_version::VERIFIED_AGY_VERSION` (the direct-CLI drift baseline), even
/// though both currently hold the same value.
pub const MIN_AGY_ACP_VERSION: &str = "1.6.7";

/// Environment variable that opts a session into the ACP transport (D1).
/// Only the exact value `"1"` (after trim) opts in; unset / anything else
/// keeps the direct-CLI path byte-identical.
pub const AGY_ACP_ENV: &str = "AIONUI_ANTIGRAVITY_ACP";

/// Budget for the one-shot `--version` probe that guards the route. A probe
/// that does not answer in time falls back to the direct CLI.
const ACP_PROBE_TIMEOUT: Duration = Duration::from_secs(3);

/// Owner tag for the probe spawn (shows up in the process registry).
const ACP_PROBE_OWNER_TAG: &str = "antigravity-acp-probe";

/// Whether a `--version` line from the installed `agy` admits the ACP
/// transport. Accepts the verified floor and anything newer; unparseable or
/// older output is a no.
pub fn supports_agy_acp(version_output: &str) -> bool {
    matches!(
        classify(version_output, MIN_AGY_ACP_VERSION),
        VersionVerdict::Verified | VersionVerdict::Newer
    )
}

/// Pure route gate for the opt-in ACP transport (BUG-142 stage A).
///
/// `env_value` is the raw `AIONUI_ANTIGRAVITY_ACP` value (read by the caller so
/// tests never touch the process environment). `version_ok` is the probe
/// verdict. All conditions must hold:
/// - D1: the env value is exactly `"1"` after trim;
/// - D4: ordinary solo conversations only — channel sessions and team-bound
///   conversations stay on the direct CLI;
/// - fresh conversations only — resume anchors and fork specs stay direct
///   (stage A has no `session/load` support; `has_fork` is a redundant guard
///   today because `spec_mode_model` only mints a fork spec when no anchor is
///   bound, kept explicit so the gate reads on its own);
/// - the installed `agy` is at or above [`MIN_AGY_ACP_VERSION`].
pub fn agy_acp_gate(
    env_value: Option<&str>,
    channel_session: bool,
    belongs_to_team: bool,
    has_resume_anchor: bool,
    has_fork: bool,
    version_ok: bool,
) -> bool {
    env_value.map(str::trim) == Some("1")
        && !channel_session
        && !belongs_to_team
        && !has_resume_anchor
        && !has_fork
        && version_ok
}

/// Build the `agy acp` command (argv pinned by the P5-1839 design):
/// `agy acp [--dangerously-skip-permissions]`.
///
/// - `cli_program` is the absolute `agy` path the caller resolved (probe and
///   spawn must use the SAME binary); `None` falls back to bare `agy` on PATH
///   (parity with the direct-CLI backend).
/// - D3: full-auto passes `--dangerously-skip-permissions` (the binary's own
///   `--help` text says "auto-approve all tool permission requests"; behaviour
///   under the `acp` subcommand is not yet verified on a real run).
///   Non-full-auto omits it and relies on the native
///   `session/request_permission` flow.
/// - Deliberately NOT passed: `--add-dir` (`session/new.cwd` is the ACP
///   workspace expression; `--add-dir` semantics under `acp` are unverified),
///   `--gemini-dir` / `--app-data-dir` (D5: reuse the user's default data
///   dir), `--process-per-session` / `--sandbox` / `--login` / `--log-file` /
///   `--stdio`.
/// - `env` is empty; `SessionConfig.spawn_env` travels via the dialect's
///   `forward_spawn_env` at spawn time.
pub fn build_antigravity_acp_command(cli_program: Option<PathBuf>, full_auto: bool) -> CommandSpec {
    let program = cli_program.unwrap_or_else(|| PathBuf::from("agy"));
    let mut args = vec!["acp".to_owned()];
    if full_auto {
        args.push("--dangerously-skip-permissions".to_owned());
    }
    CommandSpec {
        command: program,
        args,
        env: Vec::new(),
        cwd: None,
    }
}

/// Dialect switches for the `agy acp` stdio server (Lead decision Q2):
/// forward `spawn_env` (GODEBUG/PYTHONUTF8 + agent env + `AIONUI_*` runtime
/// context), hide the agent-discovered catalog (the 12 models / 4 modes /
/// 3 auth methods / 37 commands seen in P5-1833 must not leak into the
/// direct-CLI catalog nor pop an auth picker), and refuse runtime config
/// writes (stage A exposes no model/mode switching; a `session/set_mode`
/// with a direct-CLI mode id such as `yolo` would reach an agent that does
/// not have it).
pub fn antigravity_acp_dialect() -> AcpDialectOptions {
    AcpDialectOptions {
        forward_spawn_env: true,
        hide_discovered_catalog: true,
        reject_config_writes: true,
    }
}

/// Apply Antigravity's default subprocess env (`GODEBUG=http2client=0`,
/// `PYTHONUTF8=1`, `PYTHONIOENCODING=utf-8`) without clobbering user overrides.
/// Same implementation the direct-CLI `open_session` applies.
pub fn apply_antigravity_default_spawn_env(spawn_env: &mut Vec<EnvVar>) {
    apply_default_spawn_env(spawn_env);
}

/// Cache key: the on-disk binary identity — `(resolved path, mtime, len)`.
type ProbeKey = (PathBuf, SystemTime, u64);

/// `(path, mtime, len) -> admits ACP`. Keyed on the binary identity so
/// reinstalling/upgrading `agy` re-probes.
static PROBE_CACHE: LazyLock<Mutex<HashMap<ProbeKey, bool>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

fn probe_cache_get(key: &ProbeKey) -> Option<bool> {
    PROBE_CACHE.lock().unwrap_or_else(|e| e.into_inner()).get(key).copied()
}

fn probe_cache_put(key: ProbeKey, verdict: bool) {
    PROBE_CACHE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(key, verdict);
}

/// Cache-aware wrapper around the probe future: hit → cached verdict; miss →
/// await the probe bounded by `timeout`; a timeout, spawn failure or empty
/// output is `false` and is NOT cached; a parsed version line caches its
/// verdict (supported or not).
async fn cached_probe_verdict<F>(key: ProbeKey, timeout: Duration, probe: F) -> bool
where
    F: Future<Output = Option<String>>,
{
    if let Some(verdict) = probe_cache_get(&key) {
        return verdict;
    }
    let Some(line) = tokio::time::timeout(timeout, probe).await.ok().flatten() else {
        return false;
    };
    let verdict = supports_agy_acp(&line);
    probe_cache_put(key, verdict);
    verdict
}

/// Probe whether the `agy` binary at `program` admits the ACP transport.
///
/// `fs::metadata` failure (missing/unreadable binary) → `false` without
/// spawning and without caching. Otherwise the verdict is cached by
/// `(program, mtime, len)`; the `--version` probe is bounded by
/// [`ACP_PROBE_TIMEOUT`]. `cli_version::probe_cli_version` keeps its own
/// 30s budget and is unchanged — the outer timeout fires first.
pub async fn probe_agy_acp_supported(spawner: &Arc<dyn Spawner>, program: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(program) else {
        return false;
    };
    let Ok(mtime) = meta.modified() else {
        return false;
    };
    let key: ProbeKey = (program.to_path_buf(), mtime, meta.len());
    let probe = probe_cli_version(spawner, program, ACP_PROBE_OWNER_TAG);
    cached_probe_verdict(key, ACP_PROBE_TIMEOUT, probe).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::FakeSpawner;
    use std::sync::atomic::{AtomicU64, Ordering};

    /// Unique cache key per test so the process-global cache never couples
    /// parallel tests.
    fn test_key(n: u64) -> ProbeKey {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let seq = SEQ.fetch_add(1, Ordering::SeqCst);
        (
            PathBuf::from(format!("probe-cache-test-{n}-{seq}")),
            SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000 + seq),
            16,
        )
    }

    #[test]
    fn supports_agy_acp_accepts_only_verified_floor() {
        for accepted in [
            "1.6.7",
            "agy 1.6.7",
            "v1.6.7",
            "1.6.8",
            "1.7.0",
            "2.0.0",
            "1.6.7 (Antigravity)",
        ] {
            assert!(
                supports_agy_acp(accepted),
                "{accepted:?} must be admitted (>= {MIN_AGY_ACP_VERSION})"
            );
        }
        for rejected in [
            "1.6.6",
            "1.5.10",
            "1.5.1",
            "1.3.5",
            "1.1.10",
            "",
            "not a version",
            "abc",
        ] {
            assert!(!supports_agy_acp(rejected), "{rejected:?} must NOT be admitted");
        }
    }

    #[test]
    fn agy_acp_gate_requires_env_solo_fresh_and_version() {
        // Every condition satisfied → admitted.
        assert!(agy_acp_gate(Some("1"), false, false, false, false, true));
        // Whitespace around the value is tolerated.
        assert!(agy_acp_gate(Some(" 1\n"), false, false, false, false, true));
        // D1: unset / any other value → direct.
        for env in [None, Some(""), Some("0"), Some("true"), Some("yes"), Some("11")] {
            assert!(!agy_acp_gate(env, false, false, false, false, true), "env={env:?}");
        }
        // D4: channel / team → direct.
        assert!(!agy_acp_gate(Some("1"), true, false, false, false, true));
        assert!(!agy_acp_gate(Some("1"), false, true, false, false, true));
        // Fresh only: resume anchor / fork spec → direct.
        assert!(!agy_acp_gate(Some("1"), false, false, true, false, true));
        assert!(!agy_acp_gate(Some("1"), false, false, false, true, true));
        // Version floor.
        assert!(!agy_acp_gate(Some("1"), false, false, false, false, false));
    }

    #[test]
    fn build_antigravity_acp_command_argv_default_and_full_auto() {
        let default_cmd = build_antigravity_acp_command(None, false);
        assert_eq!(default_cmd.command, PathBuf::from("agy"));
        assert_eq!(default_cmd.args, vec!["acp".to_owned()]);
        assert!(default_cmd.env.is_empty());
        assert_eq!(default_cmd.cwd, None);

        let full_auto = build_antigravity_acp_command(Some(PathBuf::from("/opt/agy/bin/agy")), true);
        assert_eq!(full_auto.command, PathBuf::from("/opt/agy/bin/agy"));
        assert_eq!(
            full_auto.args,
            vec!["acp".to_owned(), "--dangerously-skip-permissions".to_owned()]
        );
        assert!(full_auto.env.is_empty());

        // Never passed: isolation / workspace / login / sandbox / session flags.
        for cmd in [&default_cmd, &full_auto] {
            for forbidden in [
                "--add-dir",
                "--gemini-dir",
                "--app-data-dir",
                "--login",
                "--sandbox",
                "--process-per-session",
                "--log-file",
                "--stdio",
            ] {
                assert!(
                    !cmd.args.iter().any(|a| a == forbidden),
                    "argv must not contain {forbidden}: {:?}",
                    cmd.args
                );
            }
        }
    }

    #[test]
    fn antigravity_acp_dialect_enables_three_agy_switches() {
        assert_eq!(
            antigravity_acp_dialect(),
            AcpDialectOptions {
                forward_spawn_env: true,
                hide_discovered_catalog: true,
                reject_config_writes: true,
            }
        );
    }

    #[test]
    fn apply_antigravity_default_spawn_env_keeps_user_values_and_fills_defaults() {
        // Explicit entries for all three keys make the ambient lookup irrelevant.
        let mut env = vec![
            EnvVar {
                name: "GODEBUG".into(),
                value: "http2client=0,x=1".into(),
            },
            EnvVar {
                name: "PYTHONUTF8".into(),
                value: String::new(),
            },
            EnvVar {
                name: "PYTHONIOENCODING".into(),
                value: "gbk".into(),
            },
        ];
        apply_antigravity_default_spawn_env(&mut env);
        assert_eq!(
            env,
            vec![
                EnvVar {
                    name: "GODEBUG".into(),
                    value: "http2client=0,x=1".into(),
                },
                EnvVar {
                    name: "PYTHONUTF8".into(),
                    value: "1".into(),
                },
                EnvVar {
                    name: "PYTHONIOENCODING".into(),
                    value: "gbk".into(),
                },
            ],
            "user GODEBUG/PYTHONIOENCODING kept; blank PYTHONUTF8 filled with the default"
        );
    }

    #[tokio::test]
    async fn probe_verdict_cache_hits_on_same_path_mtime_and_misses_on_change() {
        let key = test_key(1);
        // First probe: supported → cached true.
        assert!(cached_probe_verdict(key.clone(), Duration::from_secs(1), async { Some("1.6.7".to_owned()) }).await);
        // Same key: cache hit — the probe future would report an old version,
        // so a re-probe would flip the verdict; staying true proves the hit.
        assert!(cached_probe_verdict(key.clone(), Duration::from_secs(1), async { Some("1.6.6".to_owned()) }).await);
        // Changed mtime → miss → re-probe runs and caches the new (false) verdict.
        let changed = (key.0.clone(), key.1 + Duration::from_secs(1), key.2);
        assert!(!cached_probe_verdict(changed, Duration::from_secs(1), async { Some("1.6.6".to_owned()) }).await);
    }

    #[tokio::test]
    async fn probe_timeout_or_empty_output_is_false_and_not_cached() {
        let key = test_key(2);
        assert!(
            !cached_probe_verdict(
                key.clone(),
                Duration::from_millis(20),
                std::future::pending::<Option<String>>()
            )
            .await,
            "timeout must fall back to false"
        );
        assert!(
            !cached_probe_verdict(key.clone(), Duration::from_secs(1), async { None }).await,
            "empty probe output must fall back to false"
        );
        // Neither failure was cached: a later probe on the same key still runs.
        assert!(
            cached_probe_verdict(key, Duration::from_secs(1), async { Some("1.6.7".to_owned()) }).await,
            "a transient failure must not stick in the cache"
        );
    }

    #[tokio::test]
    async fn probe_metadata_or_spawn_failure_is_false_and_not_cached() {
        let fake = Arc::new(FakeSpawner::new());
        let spawner: Arc<dyn Spawner> = fake.clone();
        // Missing binary: metadata fails → false, no process spawned.
        let missing = PathBuf::from("definitely-missing-agy-binary-p1846");
        assert!(!probe_agy_acp_supported(&spawner, &missing).await);
        assert_eq!(fake.call_count(), 0, "metadata failure must not spawn a probe");
        // Existing binary whose spawn fails: false, and a second call re-probes
        // (failed probes are not cached).
        let existing = std::env::current_exe().expect("current test binary");
        assert!(!probe_agy_acp_supported(&spawner, &existing).await);
        assert!(!probe_agy_acp_supported(&spawner, &existing).await);
        assert_eq!(fake.call_count(), 2, "spawn failures must not be cached");
    }
}
