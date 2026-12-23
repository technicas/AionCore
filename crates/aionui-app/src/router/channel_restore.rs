//! Channel plugin restore coordination for AionPro (BUG-121, upstream #1063).
//!
//! The startup restore used to resolve `system_default_user` for Local/WebUi
//! and `None` for AionPro, so a restart before the external owner existed
//! skipped plugin restore permanently. This module resolves the owner as one
//! of four states and runs a coordinator that:
//!
//! - restores immediately when a single active aionpro owner exists;
//! - waits (notification + bounded exponential backoff) while no aionpro user
//!   exists yet, then restores once when an owner becomes available;
//! - stops without restoring when the only aionpro users are disabled
//!   (`Suspended`) or there are multiple active ones (`Ambiguous`);
//! - reconciles enabled plugins every 60s once an owner has been started.
//!
//! Each owner is restored at most once per process: a second restore would
//! re-enter `restore_plugins` (which before the I1 guard replaced a running
//! plugin instance). Since BUG-121 I1, `restore_single_plugin` keeps an
//! already-running instance and only stops/replaces a terminal-error one;
//! `reconcile_plugins` remains idempotent (it only restarts missing/error
//! plugins).

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aionui_channel::manager::{ChannelManager, PluginFactory};
use aionui_db::{IUserRepository, UserStatus, UserType};
use tokio::sync::Notify;

use crate::config::IdentityMode;

/// Outcome of resolving the channel owner from the database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChannelOwnerResolution {
    /// Exactly one active owner is available; restore plugins for this user.
    Owner(String),
    /// No aionpro user exists yet (AionPro first login before provisioning).
    Pending,
    /// AionPro users exist but all are disabled; do not restore.
    Suspended,
    /// More than one active aionpro user; refuse to guess an owner.
    Ambiguous(usize),
}

impl ChannelOwnerResolution {
    /// Convenience accessor for the initial `ActionExecutor` owner id.
    pub fn owner_user_id(&self) -> Option<&str> {
        match self {
            Self::Owner(id) => Some(id),
            Self::Pending | Self::Suspended | Self::Ambiguous(_) => None,
        }
    }
}

/// Initial wait before re-checking a pending owner.
pub const CHANNEL_RESTORE_BACKOFF_BASE: Duration = Duration::from_secs(1);
/// Upper bound for the pending-owner retry backoff.
pub const CHANNEL_RESTORE_BACKOFF_CAP: Duration = Duration::from_secs(60);
/// Period of the periodic `reconcile_plugins` pass once an owner is started.
pub const CHANNEL_RESTORE_RECONCILE_INTERVAL: Duration = Duration::from_secs(60);

/// Timing knobs for [`ChannelRestoreCoordinator`] (injectable for tests).
#[derive(Debug, Clone, Copy)]
pub struct RestoreTiming {
    pub backoff_base: Duration,
    pub backoff_cap: Duration,
    pub reconcile_interval: Duration,
}

impl Default for RestoreTiming {
    fn default() -> Self {
        Self {
            backoff_base: CHANNEL_RESTORE_BACKOFF_BASE,
            backoff_cap: CHANNEL_RESTORE_BACKOFF_CAP,
            reconcile_interval: CHANNEL_RESTORE_RECONCILE_INTERVAL,
        }
    }
}

/// Resolve the channel owner from the users table.
///
/// AionPro:
/// - 0 active aionpro users + at least one disabled → [`ChannelOwnerResolution::Suspended`]
/// - 0 active aionpro users and no aionpro users → [`ChannelOwnerResolution::Pending`]
/// - exactly 1 active aionpro user → [`ChannelOwnerResolution::Owner`]
/// - more than 1 active aionpro user → [`ChannelOwnerResolution::Ambiguous`]
///
/// Local / WebUi keep the previous behavior (`get_primary_webui_user()` or
/// `system_default_user`). A database lookup error is treated as `Pending` so
/// the coordinator retries on its next backoff tick instead of misclassifying
/// the owner as suspended or ambiguous.
pub async fn resolve_channel_owner(
    user_repo: &Arc<dyn IUserRepository>,
    identity_mode: IdentityMode,
) -> ChannelOwnerResolution {
    if identity_mode == IdentityMode::AionPro {
        let users = match user_repo.list_users().await {
            Ok(users) => users,
            Err(error) => {
                tracing::warn!(
                    stage = "channel.restore",
                    outcome = "owner_lookup_failed",
                    error = %error,
                    "failed to list users while resolving channel owner; retrying"
                );
                return ChannelOwnerResolution::Pending;
            }
        };
        let aionpro: Vec<_> = users
            .into_iter()
            .filter(|user| user.user_type == UserType::Aionpro)
            .collect();
        let active_ids: Vec<&str> = aionpro
            .iter()
            .filter(|user| user.status == UserStatus::Active)
            .map(|user| user.id.as_str())
            .collect();
        return match active_ids.len() {
            1 => ChannelOwnerResolution::Owner(active_ids[0].to_owned()),
            n if n > 1 => ChannelOwnerResolution::Ambiguous(n),
            _ => {
                if aionpro.iter().any(|user| user.status == UserStatus::Disabled) {
                    ChannelOwnerResolution::Suspended
                } else {
                    ChannelOwnerResolution::Pending
                }
            }
        };
    }

    let owner_user_id = user_repo
        .get_primary_webui_user()
        .await
        .ok()
        .flatten()
        .map(|u| u.id)
        .unwrap_or_else(|| "system_default_user".to_string());
    ChannelOwnerResolution::Owner(owner_user_id)
}

pub(crate) type Resolver = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = ChannelOwnerResolution> + Send>> + Send + Sync>;
pub(crate) type OwnerTask =
    Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>> + Send + Sync>;

#[derive(Default)]
struct RestoreState {
    started_owner: Option<String>,
}

/// Coordinates the initial channel restore and the periodic reconcile loop.
pub struct ChannelRestoreCoordinator {
    resolve: Resolver,
    restore: OwnerTask,
    reconcile: OwnerTask,
    timing: RestoreTiming,
    notified: Notify,
    state: Mutex<RestoreState>,
}

impl ChannelRestoreCoordinator {
    /// Build the production coordinator over the real channel manager and
    /// database-backed owner resolver.
    pub fn production(
        user_repo: Arc<dyn IUserRepository>,
        identity_mode: IdentityMode,
        manager: Arc<ChannelManager>,
        factory: Arc<PluginFactory>,
    ) -> Self {
        let resolve: Resolver = {
            let user_repo = Arc::clone(&user_repo);
            Arc::new(move || {
                let user_repo = Arc::clone(&user_repo);
                Box::pin(async move { resolve_channel_owner(&user_repo, identity_mode).await })
            })
        };
        let restore: OwnerTask = {
            let manager = Arc::clone(&manager);
            let factory = Arc::clone(&factory);
            Arc::new(move |owner: String| {
                let manager = Arc::clone(&manager);
                let factory = Arc::clone(&factory);
                Box::pin(async move {
                    manager
                        .restore_plugins(&owner, &factory)
                        .await
                        .map_err(|error| error.to_string())
                })
            })
        };
        let reconcile: OwnerTask = {
            let manager = Arc::clone(&manager);
            let factory = Arc::clone(&factory);
            Arc::new(move |owner: String| {
                let manager = Arc::clone(&manager);
                let factory = Arc::clone(&factory);
                Box::pin(async move {
                    manager
                        .reconcile_plugins(&owner, &factory)
                        .await
                        .map_err(|error| error.to_string())
                })
            })
        };
        Self::new(resolve, restore, reconcile, RestoreTiming::default())
    }

    pub(crate) fn new(resolve: Resolver, restore: OwnerTask, reconcile: OwnerTask, timing: RestoreTiming) -> Self {
        Self {
            resolve,
            restore,
            reconcile,
            timing,
            notified: Notify::new(),
            state: Mutex::new(RestoreState::default()),
        }
    }

    /// Notify the coordinator that an owner may have signed in. Non-blocking;
    /// the coordinator re-reads the database on wake.
    pub fn notify_owner_ready(&self) {
        self.notified.notify_one();
    }

    /// Run the coordinator until stopped.
    ///
    /// `Owner` starts the restore + reconcile loop (this future then never
    /// completes). `Suspended` / `Ambiguous` log and return without restoring.
    /// `Pending` waits for a notification or the bounded backoff, re-resolves
    /// from the database, and repeats.
    pub async fn run(self: Arc<Self>, initial: ChannelOwnerResolution) {
        let mut pending = initial;
        let mut backoff = self.timing.backoff_base;
        let mut attempt: u32 = 0;
        loop {
            match pending {
                ChannelOwnerResolution::Owner(owner) => {
                    self.start_owner(&owner).await;
                    return;
                }
                ChannelOwnerResolution::Suspended => {
                    tracing::warn!(
                        stage = "channel.restore",
                        outcome = "owner_suspended",
                        "channel plugin restore stopped: owner account is disabled"
                    );
                    return;
                }
                ChannelOwnerResolution::Ambiguous(count) => {
                    tracing::warn!(
                        stage = "channel.restore",
                        outcome = "owner_ambiguous",
                        count,
                        "channel plugin restore stopped: multiple active aionpro users"
                    );
                    return;
                }
                ChannelOwnerResolution::Pending => {}
            }
            attempt = attempt.saturating_add(1);
            tracing::info!(
                stage = "channel.restore",
                outcome = "pending_owner",
                attempt,
                backoff_ms = u64::try_from(backoff.as_millis()).unwrap_or(u64::MAX),
                "skipping channel plugin restore until an owner user is available"
            );
            tokio::select! {
                _ = self.notified.notified() => {}
                _ = tokio::time::sleep(backoff) => {}
            }
            pending = (self.resolve)().await;
            backoff = next_backoff(backoff, self.timing.backoff_cap);
        }
    }

    /// Restore plugins once for `owner`, then run the periodic reconcile loop.
    async fn start_owner(&self, owner: &str) {
        {
            let mut state = match self.state.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            match state.started_owner.as_deref() {
                Some(existing) if existing == owner => return,
                Some(existing) => {
                    tracing::warn!(
                        stage = "channel.restore",
                        owner_user_id = %owner,
                        started_owner_user_id = %existing,
                        "ignoring channel restore for a different owner; single-owner policy"
                    );
                    return;
                }
                None => state.started_owner = Some(owner.to_owned()),
            }
        }

        tracing::info!(
            stage = "channel.restore",
            outcome = "owner_ready",
            owner_user_id = %owner,
            "starting channel plugin restore for owner"
        );
        if let Err(error) = (self.restore)(owner.to_owned()).await {
            tracing::warn!(
                code = "BOOTSTRAP_DEGRADED_CHANNEL_RESTORE",
                stage = "channel.restore",
                owner_user_id = %owner,
                error = %error,
                "failed to restore channel plugins"
            );
        }

        // Periodic self-healing: a slow network at boot (retry budget is
        // seconds) or a WS loop that gives up later would otherwise leave an
        // enabled plugin dead until the user toggles it. User-disabled plugins
        // are skipped by the manager, so this never fights an explicit "off".
        loop {
            tokio::time::sleep(self.timing.reconcile_interval).await;
            if let Err(error) = (self.reconcile)(owner.to_owned()).await {
                tracing::warn!(
                    stage = "channel.reconcile",
                    owner_user_id = %owner,
                    error = %error,
                    "periodic channel reconcile failed"
                );
            }
        }
    }
}

fn next_backoff(current: Duration, cap: Duration) -> Duration {
    current.checked_mul(2).unwrap_or(cap).min(cap)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aionui_db::init_database_memory;
    use aionui_db::models::ExternalUserProjection;

    use crate::config::AppConfig;
    use crate::services::AppServices;

    async fn services() -> AppServices {
        let db = init_database_memory().await.unwrap();
        AppServices::from_config_for_tests(db, &AppConfig::default())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn aionpro_owner_resolution_pending_without_users() {
        let services = services().await;
        let resolution = resolve_channel_owner(&services.user_repo, IdentityMode::AionPro).await;
        assert_eq!(resolution, ChannelOwnerResolution::Pending);
        services.database.close().await;
    }

    #[tokio::test]
    async fn aionpro_owner_resolution_suspended_when_only_disabled() {
        let services = services().await;
        let user = services
            .user_repo
            .ensure_external_user(UserType::Aionpro, "ext-disabled", ExternalUserProjection::default())
            .await
            .unwrap();
        services
            .user_repo
            .set_status(&user.id, UserStatus::Disabled)
            .await
            .unwrap();
        let resolution = resolve_channel_owner(&services.user_repo, IdentityMode::AionPro).await;
        assert_eq!(resolution, ChannelOwnerResolution::Suspended);
        services.database.close().await;
    }

    #[tokio::test]
    async fn aionpro_owner_resolution_owner_for_single_active() {
        let services = services().await;
        let user = services
            .user_repo
            .ensure_external_user(UserType::Aionpro, "ext-owner", ExternalUserProjection::default())
            .await
            .unwrap();
        let resolution = resolve_channel_owner(&services.user_repo, IdentityMode::AionPro).await;
        assert_eq!(resolution, ChannelOwnerResolution::Owner(user.id.clone()));

        // A disabled sibling must not prevent restoring the single active owner.
        let sibling = services
            .user_repo
            .ensure_external_user(UserType::Aionpro, "ext-disabled-2", ExternalUserProjection::default())
            .await
            .unwrap();
        services
            .user_repo
            .set_status(&sibling.id, UserStatus::Disabled)
            .await
            .unwrap();
        let resolution = resolve_channel_owner(&services.user_repo, IdentityMode::AionPro).await;
        assert_eq!(resolution, ChannelOwnerResolution::Owner(user.id.clone()));
        services.database.close().await;
    }

    #[tokio::test]
    async fn aionpro_owner_resolution_ambiguous_for_multiple_active() {
        let services = services().await;
        for external_id in ["ext-a", "ext-b"] {
            services
                .user_repo
                .ensure_external_user(UserType::Aionpro, external_id, ExternalUserProjection::default())
                .await
                .unwrap();
        }
        let resolution = resolve_channel_owner(&services.user_repo, IdentityMode::AionPro).await;
        assert_eq!(resolution, ChannelOwnerResolution::Ambiguous(2));
        services.database.close().await;
    }

    #[tokio::test]
    async fn local_and_webui_owner_resolution_unchanged() {
        let services = services().await;
        let expected = services
            .user_repo
            .get_primary_webui_user()
            .await
            .unwrap()
            .map(|u| u.id)
            .unwrap_or_else(|| "system_default_user".to_string());
        assert_eq!(
            resolve_channel_owner(&services.user_repo, IdentityMode::WebUi).await,
            ChannelOwnerResolution::Owner(expected.clone())
        );
        assert_eq!(
            resolve_channel_owner(&services.user_repo, IdentityMode::Local).await,
            ChannelOwnerResolution::Owner(expected)
        );
        services.database.close().await;
    }

    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant as StdInstant;

    use aionui_db::DbError;
    use aionui_db::models::User;

    use tokio::time::timeout;

    fn counting_task(calls: Arc<AtomicUsize>, result: Result<(), String>) -> OwnerTask {
        Arc::new(move |_owner: String| {
            let calls = Arc::clone(&calls);
            let result = result.clone();
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                result.clone()
            })
        })
    }

    fn fixed_resolver(resolution: ChannelOwnerResolution, calls: Arc<AtomicUsize>) -> Resolver {
        Arc::new(move || {
            let resolution = resolution.clone();
            let calls = Arc::clone(&calls);
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                resolution.clone()
            })
        })
    }

    fn millisecond_timing() -> RestoreTiming {
        RestoreTiming {
            backoff_base: Duration::from_millis(10),
            backoff_cap: Duration::from_millis(25),
            reconcile_interval: Duration::from_millis(20),
        }
    }

    async fn wait_until(mut condition: impl FnMut() -> bool, timeout_ms: u64) -> bool {
        let deadline = StdInstant::now() + Duration::from_millis(timeout_ms);
        while StdInstant::now() < deadline {
            if condition() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        condition()
    }

    #[tokio::test]
    async fn existing_owner_at_startup_restores_immediately() {
        let restore_calls = Arc::new(AtomicUsize::new(0));
        let reconcile_calls = Arc::new(AtomicUsize::new(0));
        let resolver_calls = Arc::new(AtomicUsize::new(0));
        let coordinator = Arc::new(ChannelRestoreCoordinator::new(
            fixed_resolver(ChannelOwnerResolution::Pending, Arc::clone(&resolver_calls)),
            counting_task(Arc::clone(&restore_calls), Ok(())),
            counting_task(Arc::clone(&reconcile_calls), Ok(())),
            millisecond_timing(),
        ));
        let task = tokio::spawn(Arc::clone(&coordinator).run(ChannelOwnerResolution::Owner("owner-1".into())));
        assert!(
            wait_until(|| restore_calls.load(Ordering::SeqCst) == 1, 500).await,
            "owner present at startup must restore immediately"
        );
        assert!(
            wait_until(|| reconcile_calls.load(Ordering::SeqCst) >= 1, 500).await,
            "reconcile loop must run after restore"
        );
        assert_eq!(
            resolver_calls.load(Ordering::SeqCst),
            0,
            "initial Owner must not re-resolve"
        );
        task.abort();
    }

    #[tokio::test]
    async fn pending_owner_notification_restores_exactly_once_and_reconciles() {
        let current = Arc::new(Mutex::new(ChannelOwnerResolution::Pending));
        let resolver_calls = Arc::new(AtomicUsize::new(0));
        let resolve: Resolver = {
            let current = Arc::clone(&current);
            let resolver_calls = Arc::clone(&resolver_calls);
            Arc::new(move || {
                let current = Arc::clone(&current);
                let resolver_calls = Arc::clone(&resolver_calls);
                Box::pin(async move {
                    resolver_calls.fetch_add(1, Ordering::SeqCst);
                    match current.lock() {
                        Ok(guard) => guard.clone(),
                        Err(poisoned) => poisoned.into_inner().clone(),
                    }
                })
            })
        };
        let restore_calls = Arc::new(AtomicUsize::new(0));
        let reconcile_calls = Arc::new(AtomicUsize::new(0));
        let coordinator = Arc::new(ChannelRestoreCoordinator::new(
            resolve,
            counting_task(Arc::clone(&restore_calls), Ok(())),
            counting_task(Arc::clone(&reconcile_calls), Ok(())),
            RestoreTiming {
                backoff_base: Duration::from_secs(30),
                backoff_cap: Duration::from_secs(60),
                reconcile_interval: Duration::from_millis(20),
            },
        ));
        let task = tokio::spawn(Arc::clone(&coordinator).run(ChannelOwnerResolution::Pending));
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(
            restore_calls.load(Ordering::SeqCst),
            0,
            "pending owner must not restore"
        );

        *current.lock().unwrap() = ChannelOwnerResolution::Owner("owner-1".into());
        coordinator.notify_owner_ready();
        assert!(
            wait_until(|| restore_calls.load(Ordering::SeqCst) == 1, 1000).await,
            "notification must trigger restore"
        );
        assert_eq!(
            resolver_calls.load(Ordering::SeqCst),
            1,
            "coordinator must re-query the database"
        );
        assert!(
            wait_until(|| reconcile_calls.load(Ordering::SeqCst) >= 1, 500).await,
            "reconcile loop must start after restore"
        );
        task.abort();
    }

    #[tokio::test]
    async fn duplicate_owner_notifications_do_not_restore_twice() {
        let restore_calls = Arc::new(AtomicUsize::new(0));
        let coordinator = Arc::new(ChannelRestoreCoordinator::new(
            fixed_resolver(ChannelOwnerResolution::Pending, Arc::new(AtomicUsize::new(0))),
            counting_task(Arc::clone(&restore_calls), Ok(())),
            counting_task(Arc::new(AtomicUsize::new(0)), Ok(())),
            millisecond_timing(),
        ));
        let task = tokio::spawn(Arc::clone(&coordinator).run(ChannelOwnerResolution::Owner("owner-1".into())));
        assert!(wait_until(|| restore_calls.load(Ordering::SeqCst) == 1, 500).await);
        for _ in 0..5 {
            coordinator.notify_owner_ready();
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(
            restore_calls.load(Ordering::SeqCst),
            1,
            "duplicate notifications must not restore again"
        );
        task.abort();
    }

    #[tokio::test]
    async fn suspended_and_ambiguous_owners_never_restore() {
        for initial in [ChannelOwnerResolution::Suspended, ChannelOwnerResolution::Ambiguous(2)] {
            let restore_calls = Arc::new(AtomicUsize::new(0));
            let reconcile_calls = Arc::new(AtomicUsize::new(0));
            let resolver_calls = Arc::new(AtomicUsize::new(0));
            let coordinator = Arc::new(ChannelRestoreCoordinator::new(
                fixed_resolver(ChannelOwnerResolution::Pending, Arc::clone(&resolver_calls)),
                counting_task(Arc::clone(&restore_calls), Ok(())),
                counting_task(Arc::clone(&reconcile_calls), Ok(())),
                millisecond_timing(),
            ));
            let task = tokio::spawn(Arc::clone(&coordinator).run(initial.clone()));
            let finished = timeout(Duration::from_millis(500), task).await;
            assert!(finished.is_ok(), "coordinator must stop for {initial:?}");
            tokio::time::sleep(Duration::from_millis(30)).await;
            assert_eq!(restore_calls.load(Ordering::SeqCst), 0, "no restore for {initial:?}");
            assert_eq!(
                reconcile_calls.load(Ordering::SeqCst),
                0,
                "no reconcile for {initial:?}"
            );
            assert_eq!(
                resolver_calls.load(Ordering::SeqCst),
                0,
                "no re-resolve for {initial:?}"
            );
        }
    }

    #[tokio::test]
    async fn pending_owner_resolving_to_suspended_stops_without_restore() {
        let restore_calls = Arc::new(AtomicUsize::new(0));
        let reconcile_calls = Arc::new(AtomicUsize::new(0));
        let resolver_calls = Arc::new(AtomicUsize::new(0));
        let coordinator = Arc::new(ChannelRestoreCoordinator::new(
            fixed_resolver(ChannelOwnerResolution::Suspended, Arc::clone(&resolver_calls)),
            counting_task(Arc::clone(&restore_calls), Ok(())),
            counting_task(Arc::clone(&reconcile_calls), Ok(())),
            millisecond_timing(),
        ));
        let task = tokio::spawn(Arc::clone(&coordinator).run(ChannelOwnerResolution::Pending));
        assert!(
            timeout(Duration::from_millis(500), task).await.is_ok(),
            "suspended owner must stop the coordinator"
        );
        assert_eq!(restore_calls.load(Ordering::SeqCst), 0);
        assert_eq!(reconcile_calls.load(Ordering::SeqCst), 0);
        assert!(resolver_calls.load(Ordering::SeqCst) >= 1);
    }

    #[tokio::test]
    async fn pending_owner_rechecks_and_keeps_waiting_after_notification() {
        let resolver_calls = Arc::new(AtomicUsize::new(0));
        let restore_calls = Arc::new(AtomicUsize::new(0));
        let coordinator = Arc::new(ChannelRestoreCoordinator::new(
            fixed_resolver(ChannelOwnerResolution::Pending, Arc::clone(&resolver_calls)),
            counting_task(Arc::clone(&restore_calls), Ok(())),
            counting_task(Arc::new(AtomicUsize::new(0)), Ok(())),
            RestoreTiming {
                backoff_base: Duration::from_secs(30),
                backoff_cap: Duration::from_secs(60),
                reconcile_interval: Duration::from_millis(20),
            },
        ));
        let task = tokio::spawn(Arc::clone(&coordinator).run(ChannelOwnerResolution::Pending));
        coordinator.notify_owner_ready();
        assert!(wait_until(|| resolver_calls.load(Ordering::SeqCst) == 1, 500).await);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(
            restore_calls.load(Ordering::SeqCst),
            0,
            "database re-check still pending must not restore"
        );
        task.abort();
    }

    #[tokio::test]
    async fn pending_owner_backoff_retries_without_notification() {
        let resolver_calls = Arc::new(AtomicUsize::new(0));
        let restore_calls = Arc::new(AtomicUsize::new(0));
        let coordinator = Arc::new(ChannelRestoreCoordinator::new(
            fixed_resolver(ChannelOwnerResolution::Pending, Arc::clone(&resolver_calls)),
            counting_task(Arc::clone(&restore_calls), Ok(())),
            counting_task(Arc::new(AtomicUsize::new(0)), Ok(())),
            millisecond_timing(),
        ));
        let task = tokio::spawn(Arc::clone(&coordinator).run(ChannelOwnerResolution::Pending));
        assert!(
            wait_until(|| resolver_calls.load(Ordering::SeqCst) >= 3, 1000).await,
            "pending owner must retry with backoff without notifications"
        );
        assert_eq!(restore_calls.load(Ordering::SeqCst), 0);
        task.abort();
    }

    #[test]
    fn backoff_sequence_matches_bounded_doubling() {
        let mut delay = CHANNEL_RESTORE_BACKOFF_BASE;
        for expected_secs in [1, 2, 4, 8, 16, 32, 60, 60] {
            assert_eq!(delay, Duration::from_secs(expected_secs));
            delay = next_backoff(delay, CHANNEL_RESTORE_BACKOFF_CAP);
        }
    }

    #[tokio::test]
    async fn restore_failure_still_enters_reconcile() {
        let restore_calls = Arc::new(AtomicUsize::new(0));
        let reconcile_calls = Arc::new(AtomicUsize::new(0));
        let coordinator = Arc::new(ChannelRestoreCoordinator::new(
            fixed_resolver(ChannelOwnerResolution::Pending, Arc::new(AtomicUsize::new(0))),
            counting_task(Arc::clone(&restore_calls), Err("boom".into())),
            counting_task(Arc::clone(&reconcile_calls), Ok(())),
            millisecond_timing(),
        ));
        let task = tokio::spawn(Arc::clone(&coordinator).run(ChannelOwnerResolution::Owner("owner-1".into())));
        assert!(wait_until(|| restore_calls.load(Ordering::SeqCst) == 1, 500).await);
        assert!(
            wait_until(|| reconcile_calls.load(Ordering::SeqCst) >= 1, 500).await,
            "reconcile must still run after a restore failure"
        );
        assert!(!task.is_finished(), "coordinator stays alive to reconcile");
        task.abort();
    }

    // ── I2: database lookup failure must stay Pending, never Suspended/Ambiguous ──

    struct FailingListRepo {
        inner: Arc<dyn IUserRepository>,
    }

    #[async_trait::async_trait]
    impl IUserRepository for FailingListRepo {
        async fn has_users(&self) -> Result<bool, DbError> {
            self.inner.has_users().await
        }

        async fn get_system_user(&self) -> Result<Option<User>, DbError> {
            self.inner.get_system_user().await
        }

        async fn get_primary_webui_user(&self) -> Result<Option<User>, DbError> {
            self.inner.get_primary_webui_user().await
        }

        async fn set_system_user_credentials(&self, username: &str, password_hash: &str) -> Result<(), DbError> {
            self.inner.set_system_user_credentials(username, password_hash).await
        }

        async fn create_user(&self, username: &str, password_hash: &str) -> Result<User, DbError> {
            self.inner.create_user(username, password_hash).await
        }

        async fn find_by_username(&self, username: &str) -> Result<Option<User>, DbError> {
            self.inner.find_by_username(username).await
        }

        async fn ensure_external_user(
            &self,
            user_type: UserType,
            external_user_id: &str,
            projection: ExternalUserProjection,
        ) -> Result<User, DbError> {
            self.inner
                .ensure_external_user(user_type, external_user_id, projection)
                .await
        }

        async fn find_by_external_user_id(
            &self,
            user_type: UserType,
            external_user_id: &str,
        ) -> Result<Option<User>, DbError> {
            self.inner.find_by_external_user_id(user_type, external_user_id).await
        }

        async fn adopt_system_default_data(&self, owner_id: &str) -> Result<u64, DbError> {
            self.inner.adopt_system_default_data(owner_id).await
        }

        async fn is_default_data_adopter(&self, owner_id: &str) -> Result<bool, DbError> {
            self.inner.is_default_data_adopter(owner_id).await
        }

        async fn find_by_id(&self, id: &str) -> Result<Option<User>, DbError> {
            self.inner.find_by_id(id).await
        }

        async fn find_active_by_id(&self, id: &str) -> Result<Option<User>, DbError> {
            self.inner.find_active_by_id(id).await
        }

        async fn list_users(&self) -> Result<Vec<User>, DbError> {
            Err(DbError::Init("injected list_users failure".into()))
        }

        async fn count_users(&self) -> Result<i64, DbError> {
            self.inner.count_users().await
        }

        async fn update_password(&self, user_id: &str, password_hash: &str) -> Result<(), DbError> {
            self.inner.update_password(user_id, password_hash).await
        }

        async fn update_username(&self, user_id: &str, username: &str) -> Result<(), DbError> {
            self.inner.update_username(user_id, username).await
        }

        async fn update_last_login(&self, user_id: &str) -> Result<(), DbError> {
            self.inner.update_last_login(user_id).await
        }

        async fn update_jwt_secret(&self, user_id: &str, jwt_secret: &str) -> Result<(), DbError> {
            self.inner.update_jwt_secret(user_id, jwt_secret).await
        }

        async fn update_encryption_secret(&self, user_id: &str, encryption_secret: &str) -> Result<(), DbError> {
            self.inner.update_encryption_secret(user_id, encryption_secret).await
        }

        async fn set_status(&self, user_id: &str, status: UserStatus) -> Result<(), DbError> {
            self.inner.set_status(user_id, status).await
        }

        async fn increment_session_generation(&self, user_id: &str) -> Result<i64, DbError> {
            self.inner.increment_session_generation(user_id).await
        }
    }

    #[tokio::test]
    async fn aionpro_owner_lookup_error_stays_pending() {
        let services = services().await;
        let failing: Arc<dyn IUserRepository> = Arc::new(FailingListRepo {
            inner: services.user_repo.clone(),
        });
        assert_eq!(
            resolve_channel_owner(&failing, IdentityMode::AionPro).await,
            ChannelOwnerResolution::Pending
        );
        services.database.close().await;
    }
}
