use std::sync::Arc;
use std::time::Duration;

use aionui_api_types::{PluginStatusChangedPayload, PluginStatusResponse, WebSocketMessage};
use aionui_common::{decrypt_string, encrypt_string, now_ms};
use aionui_db::models::ChannelPluginRow;
use aionui_db::{IChannelRepository, UpdatePluginStatusParams};
use aionui_realtime::EventBroadcaster;
use dashmap::DashMap;
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

use crate::error::ChannelError;
use crate::inbound::{InboundAttachmentError, InboundAttachmentResolver, MaterializedAttachment};
use crate::plugin::{ChannelPlugin, PluginCallbacks};
use crate::types::{PluginConfig, PluginStatus, PluginType, UnifiedAttachment, UnifiedIncomingMessage};

/// Manages the lifecycle of channel plugins.
///
/// Responsibilities:
/// - Loading enabled plugins from DB on startup (`restore_plugins`)
/// - Enabling/disabling plugins (with credential encryption)
/// - Testing plugin credentials without persisting
/// - Broadcasting status change events via WebSocket
/// - Holding active plugin instances in a concurrent map
///
/// Plugin instances are stored as `Box<dyn ChannelPlugin>` behind a
/// `DashMap` for lock-free concurrent access.
pub struct ChannelManager {
    repo: Arc<dyn IChannelRepository>,
    broadcaster: Arc<dyn EventBroadcaster>,
    encryption_key: [u8; 32],
    /// Active plugin instances keyed by owner user ID + plugin ID.
    plugins: DashMap<ChannelRuntimeKey, Box<dyn ChannelPlugin>>,
    /// Sender for incoming messages from all plugins.
    /// The `ActionExecutor` holds the receiving end.
    message_tx: mpsc::Sender<UnifiedIncomingMessage>,
    /// Sender for tool confirmation callbacks from all plugins.
    confirm_tx: mpsc::Sender<(String, String)>,
    /// Serializes lifecycle transitions (enable/disable/restore/reconcile) so
    /// the periodic reconcile cannot start a second instance while the user is
    /// enabling or disabling the same plugin.
    lifecycle: tokio::sync::Mutex<()>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct ChannelRuntimeKey {
    owner_user_id: String,
    plugin_id: String,
}

impl ChannelRuntimeKey {
    fn new(owner_user_id: &str, plugin_id: &str) -> Self {
        Self {
            owner_user_id: owner_user_id.to_owned(),
            plugin_id: plugin_id.to_owned(),
        }
    }
}

/// Factory function type for creating plugin instances.
///
/// Platform-specific implementations register their factory via
/// `ChannelManager::enable_plugin`. The factory is called with a
/// `PluginType` and returns a boxed trait object.
///
/// This keeps the manager decoupled from concrete plugin types —
/// platform implementations are behind feature flags.
pub type PluginFactory = Box<dyn Fn(PluginType) -> Option<Box<dyn ChannelPlugin>> + Send + Sync>;

/// Delegates inbound attachment materialization to the active platform plugin
/// (BUG-189). The orchestrator holds this behind a trait object so it does not
/// depend on concrete plugin types.
#[async_trait::async_trait]
impl InboundAttachmentResolver for ChannelManager {
    async fn materialize(
        &self,
        owner_user_id: &str,
        platform: PluginType,
        message_id: &str,
        attachment: &UnifiedAttachment,
    ) -> Result<MaterializedAttachment, InboundAttachmentError> {
        let Some(resolver) = self.inbound_attachment_resolver(owner_user_id, platform) else {
            return Err(InboundAttachmentError::Unsupported);
        };
        resolver
            .materialize(owner_user_id, platform, message_id, attachment)
            .await
    }
}

/// Retry policy for startup channel plugin restore.
///
/// A plugin that fails to initialize/start at boot is often transiently
/// unavailable (network not up yet, platform briefly rate-limited). Retrying a
/// bounded number of times with exponential backoff turns those into a
/// recovered channel instead of a permanent `error` row.
#[derive(Debug, Clone, Copy)]
pub struct RestoreRetryPolicy {
    /// Number of retries *after* the initial attempt.
    pub max_retries: u32,
    /// Delay before the first retry; doubles on each subsequent retry.
    pub base_delay: Duration,
}

impl RestoreRetryPolicy {
    /// Retry count used by [`RestoreRetryPolicy::default`].
    pub const DEFAULT_MAX_RETRIES: u32 = 3;

    pub const fn new(max_retries: u32, base_delay: Duration) -> Self {
        Self {
            max_retries,
            base_delay,
        }
    }

    /// No retries — the historical single-attempt behavior.
    pub const fn none() -> Self {
        Self::new(0, Duration::ZERO)
    }

    /// Delay before retry `retry_index` (0 = first retry).
    fn delay_before(&self, retry_index: u32) -> Duration {
        // Cap the exponent so a caller-supplied large max_retries cannot overflow.
        self.base_delay.saturating_mul(1u32 << retry_index.min(5))
    }
}

impl Default for RestoreRetryPolicy {
    /// Three retries after the first attempt, waiting 1s / 2s / 4s.
    fn default() -> Self {
        Self::new(Self::DEFAULT_MAX_RETRIES, Duration::from_secs(1))
    }
}

impl ChannelManager {
    /// Creates a new `ChannelManager`.
    ///
    /// # Arguments
    ///
    /// - `repo`: Data access for plugin configuration persistence
    /// - `broadcaster`: WebSocket event broadcaster for status updates
    /// - `encryption_key`: 32-byte AES-256-GCM key for credential encryption
    /// - `message_tx`: Channel sender for routing incoming messages
    /// - `confirm_tx`: Channel sender for tool confirmation callbacks
    pub fn new(
        repo: Arc<dyn IChannelRepository>,
        broadcaster: Arc<dyn EventBroadcaster>,
        encryption_key: [u8; 32],
        message_tx: mpsc::Sender<UnifiedIncomingMessage>,
        confirm_tx: mpsc::Sender<(String, String)>,
    ) -> Self {
        Self {
            repo,
            broadcaster,
            encryption_key,
            plugins: DashMap::new(),
            message_tx,
            confirm_tx,
            lifecycle: tokio::sync::Mutex::new(()),
        }
    }

    /// Resolve the inbound attachment resolver of the active plugin for
    /// `(owner_user_id, platform)` (BUG-189). `None` when the plugin is not
    /// running or does not support inbound media.
    pub fn inbound_attachment_resolver(
        &self,
        owner_user_id: &str,
        platform: PluginType,
    ) -> Option<Arc<dyn InboundAttachmentResolver>> {
        self.plugins
            .get(&Self::runtime_key(owner_user_id, &platform.to_string()))
            .and_then(|plugin| plugin.inbound_attachment_resolver())
    }

    /// Returns the status of all registered plugins from the database.
    ///
    /// Merges DB state with live runtime status for active plugins.
    pub async fn get_plugin_status(&self, owner_user_id: &str) -> Result<Vec<PluginStatusResponse>, ChannelError> {
        let rows = self.repo.get_all_plugins(owner_user_id).await?;
        let statuses: Vec<PluginStatusResponse> = rows
            .into_iter()
            .map(|row| {
                let live_status = self
                    .plugins
                    .get(&Self::runtime_key(owner_user_id, &row.id))
                    .map(|p| p.status().to_string());
                self.row_to_status_response(&row, live_status)
            })
            .collect();
        Ok(statuses)
    }

    /// Enables a plugin: validates config, encrypts credentials, persists
    /// to DB, and starts the plugin connection.
    ///
    /// If the plugin is already running, it will be stopped first and
    /// restarted with the new configuration.
    ///
    /// # Arguments
    ///
    /// - `plugin_id`: Platform identifier (e.g., "telegram")
    /// - `config_value`: Raw JSON config containing credentials and options
    /// - `factory`: Function to create the platform-specific plugin instance
    pub async fn enable_plugin(
        &self,
        owner_user_id: &str,
        plugin_id: &str,
        config_value: &serde_json::Value,
        factory: &PluginFactory,
    ) -> Result<(), ChannelError> {
        let _lifecycle = self.lifecycle.lock().await;
        let plugin_type =
            PluginType::from_str_opt(plugin_id).ok_or_else(|| ChannelError::InvalidPluginType(plugin_id.to_owned()))?;

        // Resolve the effective config. The Settings re-enable toggle sends an
        // empty config and expects the previously stored credentials to be
        // reused, so fall back to the persisted config when no new credentials
        // are supplied.
        let config: PluginConfig = match Self::config_with_credentials(config_value)? {
            Some(config) => config,
            None => self.load_stored_config(owner_user_id, plugin_id).await?,
        };

        self.stop_plugin(owner_user_id, plugin_id).await;

        // Encrypt config for storage
        let config_json = serde_json::to_string(&config)?;
        let encrypted_config = encrypt_string(&config_json, &self.encryption_key)
            .map_err(|e| ChannelError::EncryptionFailed(e.to_string()))?;

        // Persist to DB
        let now = now_ms();
        let row = ChannelPluginRow {
            id: plugin_id.to_owned(),
            owner_user_id: owner_user_id.to_owned(),
            r#type: plugin_type.to_string(),
            name: self.default_plugin_name(plugin_type),
            enabled: true,
            config: encrypted_config,
            status: Some(PluginStatus::Created.to_string()),
            last_connected: None,
            created_at: now,
            updated_at: now,
        };
        self.repo.upsert_plugin(owner_user_id, &row).await?;

        // Create and start plugin instance
        let mut plugin = factory(plugin_type)
            .ok_or_else(|| ChannelError::InvalidPluginType(format!("No implementation for {plugin_type}")))?;

        let callbacks = self.callbacks_for_owner(owner_user_id);

        if let Err(e) = plugin.initialize(config, callbacks).await {
            self.update_plugin_error(owner_user_id, plugin_id, &e.to_string()).await;
            self.broadcast_status_change(owner_user_id, plugin_id).await;
            return Err(e);
        }

        if let Err(e) = plugin.start().await {
            self.update_plugin_error(owner_user_id, plugin_id, &e.to_string()).await;
            self.broadcast_status_change(owner_user_id, plugin_id).await;
            return Err(e);
        }

        // Update DB with running status
        let params = UpdatePluginStatusParams {
            status: Some(PluginStatus::Running.to_string()),
            last_connected: Some(now_ms()),
            enabled: None,
        };
        self.repo
            .update_plugin_status(owner_user_id, plugin_id, &params)
            .await?;

        // Store active instance
        self.plugins.insert(Self::runtime_key(owner_user_id, plugin_id), plugin);

        info!(owner_user_id = %owner_user_id, plugin_id = %plugin_id, "plugin enabled and started");
        self.broadcast_status_change(owner_user_id, plugin_id).await;
        Ok(())
    }

    /// Enables an extension-contributed plugin in metadata-only mode.
    ///
    /// The backend does not yet execute extension channel runtime JS, but we
    /// still persist the plugin configuration and enabled flag so Settings UI
    /// can behave consistently and survive restarts.
    pub async fn enable_extension_plugin(
        &self,
        owner_user_id: &str,
        plugin_id: &str,
        plugin_name: &str,
        config: &PluginConfig,
    ) -> Result<(), ChannelError> {
        self.stop_plugin(owner_user_id, plugin_id).await;

        let config_json = serde_json::to_string(config)?;
        let encrypted_config = encrypt_string(&config_json, &self.encryption_key)
            .map_err(|e| ChannelError::EncryptionFailed(e.to_string()))?;

        let now = now_ms();
        let existing = self.repo.get_plugin(owner_user_id, plugin_id).await?;
        let row = ChannelPluginRow {
            id: plugin_id.to_owned(),
            owner_user_id: owner_user_id.to_owned(),
            r#type: plugin_id.to_owned(),
            name: plugin_name.to_owned(),
            enabled: true,
            config: encrypted_config,
            status: Some(PluginStatus::Stopped.to_string()),
            last_connected: existing.as_ref().and_then(|row| row.last_connected),
            created_at: existing.as_ref().map(|row| row.created_at).unwrap_or(now),
            updated_at: now,
        };
        self.repo.upsert_plugin(owner_user_id, &row).await?;

        info!(owner_user_id = %owner_user_id, plugin_id = %plugin_id, "extension plugin enabled (metadata-only mode)");
        self.broadcast_status_change(owner_user_id, plugin_id).await;
        Ok(())
    }

    /// Disables a plugin: stops the connection, updates DB, and removes
    /// the active instance.
    ///
    /// Idempotent — disabling an already-disabled plugin is a no-op.
    pub async fn disable_plugin(&self, owner_user_id: &str, plugin_id: &str) -> Result<(), ChannelError> {
        let _lifecycle = self.lifecycle.lock().await;
        // Stop running instance if any
        self.stop_plugin(owner_user_id, plugin_id).await;

        // Update DB
        let params = UpdatePluginStatusParams {
            status: Some(PluginStatus::Stopped.to_string()),
            last_connected: None,
            enabled: Some(false),
        };
        self.repo
            .update_plugin_status(owner_user_id, plugin_id, &params)
            .await?;

        info!(owner_user_id = %owner_user_id, plugin_id = %plugin_id, "plugin disabled");
        self.broadcast_status_change(owner_user_id, plugin_id).await;
        Ok(())
    }

    /// Tests plugin credentials without persisting.
    ///
    /// Creates a temporary plugin instance, initializes it with the
    /// provided credentials, and checks if the connection succeeds.
    /// Returns the bot username on success.
    pub async fn test_plugin(
        &self,
        plugin_id: &str,
        config: PluginConfig,
        factory: &PluginFactory,
    ) -> Result<Option<String>, ChannelError> {
        let plugin_type =
            PluginType::from_str_opt(plugin_id).ok_or_else(|| ChannelError::InvalidPluginType(plugin_id.to_owned()))?;

        let mut plugin = factory(plugin_type)
            .ok_or_else(|| ChannelError::InvalidPluginType(format!("No implementation for {plugin_type}")))?;

        // Create throwaway channels for the test
        let (msg_tx, _msg_rx) = mpsc::channel(1);
        let (confirm_tx, _confirm_rx) = mpsc::channel(1);
        let callbacks = PluginCallbacks {
            message_tx: msg_tx,
            confirm_tx,
        };

        plugin.initialize(config, callbacks).await?;

        let bot_username = plugin.bot_info().and_then(|b| b.username.clone());

        // Clean up — don't leave a started connection
        debug!(plugin_id = %plugin_id, "plugin credential test successful");
        Ok(bot_username)
    }

    /// Restores previously enabled plugins on startup.
    ///
    /// Reads all enabled plugins from DB, decrypts their config, and
    /// starts them. Errors on individual plugins are logged but don't
    /// prevent other plugins from starting.
    ///
    /// Uses [`RestoreRetryPolicy::default`] so a transient boot-time failure
    /// (e.g. network not up yet) gets a bounded number of exponential-backoff
    /// retries before the row is marked `error`.
    pub async fn restore_plugins(&self, owner_user_id: &str, factory: &PluginFactory) -> Result<(), ChannelError> {
        self.restore_plugins_with_policy(owner_user_id, factory, RestoreRetryPolicy::default())
            .await
    }

    /// Same as [`Self::restore_plugins`], with an explicit retry policy.
    ///
    /// Exposed so tests can use zero delays and assert the exact attempt count;
    /// production callers use [`Self::restore_plugins`].
    pub async fn restore_plugins_with_policy(
        &self,
        owner_user_id: &str,
        factory: &PluginFactory,
        retry: RestoreRetryPolicy,
    ) -> Result<(), ChannelError> {
        let _lifecycle = self.lifecycle.lock().await;
        // Keep the persisted inbound-dedup table bounded; best-effort.
        const PROCESSED_MESSAGE_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;
        if let Err(error) = self
            .repo
            .prune_channel_processed_messages(now_ms() - PROCESSED_MESSAGE_RETENTION_MS)
            .await
        {
            warn!(error = %error, "failed to prune processed channel messages");
        }

        let rows = self.repo.get_all_plugins(owner_user_id).await?;
        let enabled: Vec<ChannelPluginRow> = rows.into_iter().filter(|r| r.enabled).collect();

        if enabled.is_empty() {
            debug!("no enabled plugins to restore");
            return Ok(());
        }

        info!(
            owner_user_id = %owner_user_id,
            count = enabled.len(),
            max_retries = retry.max_retries,
            "restoring enabled plugins"
        );

        for row in enabled {
            if PluginType::from_str_opt(&row.r#type).is_none() {
                info!(
                    plugin_id = %row.id,
                    plugin_type = %row.r#type,
                    "skipping extension plugin runtime restore; metadata-only mode"
                );
                self.broadcast_status_change(owner_user_id, &row.id).await;
                continue;
            }

            let mut retries_used: u32 = 0;
            loop {
                match self.restore_single_plugin(owner_user_id, &row, factory).await {
                    Ok(()) => break,
                    Err(e) => {
                        if retries_used < retry.max_retries {
                            let delay = retry.delay_before(retries_used);
                            retries_used += 1;
                            warn!(
                                code = "CHANNEL_RESTORE_RETRY",
                                owner_user_id = %owner_user_id,
                                plugin_id = %row.id,
                                attempt = retries_used,
                                max_attempts = retry.max_retries + 1,
                                retry_in_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                                error = %e,
                                "channel plugin restore failed; retrying"
                            );
                            if !delay.is_zero() {
                                tokio::time::sleep(delay).await;
                            }
                            continue;
                        }

                        warn!(
                            code = "CHANNEL_RESTORE_EXHAUSTED",
                            owner_user_id = %owner_user_id,
                            plugin_id = %row.id,
                            attempts = retries_used + 1,
                            error = %e,
                            "channel plugin restore failed after retries; marking as error"
                        );
                        self.update_plugin_error(owner_user_id, &row.id, &e.to_string()).await;
                        self.broadcast_status_change(owner_user_id, &row.id).await;
                        break;
                    }
                }
            }
        }

        Ok(())
    }

    /// Periodic self-healing pass: restart enabled plugins that have no live
    /// instance or whose instance reported a terminal error.
    ///
    /// Disabled rows are never touched, so a user's explicit "off" survives.
    /// The lifecycle lock serializes this against enable/disable/restore, which
    /// makes a second concurrent start of the same plugin impossible.
    pub async fn reconcile_plugins(&self, owner_user_id: &str, factory: &PluginFactory) -> Result<(), ChannelError> {
        let _lifecycle = self.lifecycle.lock().await;
        let rows = self.repo.get_all_plugins(owner_user_id).await?;
        for row in rows {
            if !row.enabled {
                continue;
            }
            if PluginType::from_str_opt(&row.r#type).is_none() {
                continue;
            }
            let key = Self::runtime_key(owner_user_id, &row.id);
            let needs_restart = match self.plugins.get(&key) {
                None => true,
                Some(plugin) => plugin.status() == PluginStatus::Error,
            };
            if !needs_restart {
                continue;
            }
            if let Some((_, mut dead)) = self.plugins.remove(&key) {
                let _ = dead.stop().await;
            }
            match self.restore_single_plugin(owner_user_id, &row, factory).await {
                Ok(()) => {
                    info!(
                        owner_user_id = %owner_user_id,
                        plugin_id = %row.id,
                        "periodic reconcile restored a channel plugin"
                    );
                }
                Err(error) => {
                    warn!(
                        owner_user_id = %owner_user_id,
                        plugin_id = %row.id,
                        error = %error,
                        "periodic reconcile failed to restore plugin; retrying next cycle"
                    );
                    self.update_plugin_error(owner_user_id, &row.id, &error.to_string())
                        .await;
                    self.broadcast_status_change(owner_user_id, &row.id).await;
                }
            }
        }
        Ok(())
    }

    /// Gracefully stops all active plugin connections.
    ///
    /// Called during application shutdown.
    pub async fn shutdown(&self) {
        let keys: Vec<ChannelRuntimeKey> = self.plugins.iter().map(|entry| entry.key().clone()).collect();

        for key in keys {
            self.stop_plugin_by_key(&key).await;
        }
        info!("all plugins shut down");
    }

    /// Stops all active plugin connections for one owner user.
    ///
    /// Called when an external Core session is revoked so no channel runtime
    /// continues handling messages for the old account.
    pub async fn shutdown_for_user(&self, owner_user_id: &str) -> usize {
        let keys: Vec<ChannelRuntimeKey> = self
            .plugins
            .iter()
            .filter(|entry| entry.key().owner_user_id == owner_user_id)
            .map(|entry| entry.key().clone())
            .collect();
        let stopped = keys.len();

        for key in keys {
            self.stop_plugin_by_key(&key).await;
        }
        if stopped > 0 {
            info!(owner_user_id = %owner_user_id, stopped, "channel plugins shut down for user");
        }
        stopped
    }

    /// Returns the number of currently active (in-memory) plugins.
    pub fn active_plugin_count(&self) -> usize {
        self.plugins.len()
    }

    /// Checks whether a specific plugin is currently running.
    pub fn is_plugin_running(&self, owner_user_id: &str, plugin_id: &str) -> bool {
        self.plugins
            .get(&Self::runtime_key(owner_user_id, plugin_id))
            .map(|p| p.status() == PluginStatus::Running)
            .unwrap_or(false)
    }

    /// Sends a message through a specific plugin.
    ///
    /// Used by the `ChannelMessageService` to route outgoing messages
    /// to the correct platform plugin.
    pub async fn send_message(
        &self,
        owner_user_id: &str,
        plugin_id: &str,
        chat_id: &str,
        message: crate::types::UnifiedOutgoingMessage,
    ) -> Result<String, ChannelError> {
        let plugin = self
            .plugins
            .get(&Self::runtime_key(owner_user_id, plugin_id))
            .ok_or_else(|| ChannelError::PluginNotFound(plugin_id.to_owned()))?;
        plugin.send_message(chat_id, message).await
    }

    /// Outbound media capabilities of a running plugin (default text-only when
    /// the plugin is absent).
    pub fn capabilities(&self, owner_user_id: &str, plugin_id: &str) -> crate::types::ChannelCapabilities {
        self.plugins
            .get(&Self::runtime_key(owner_user_id, plugin_id))
            .map(|p| p.capabilities())
            .unwrap_or_default()
    }

    /// Uploads and sends one attachment through a specific plugin.
    pub async fn send_file(
        &self,
        owner_user_id: &str,
        plugin_id: &str,
        chat_id: &str,
        file: &crate::types::OutboundAttachment,
        uuid: Option<&str>,
    ) -> Result<String, ChannelError> {
        let plugin = self
            .plugins
            .get(&Self::runtime_key(owner_user_id, plugin_id))
            .ok_or_else(|| ChannelError::PluginNotFound(plugin_id.to_owned()))?;
        plugin.send_file(chat_id, file, uuid).await
    }

    /// Edits an existing message through a specific plugin.
    pub async fn edit_message(
        &self,
        owner_user_id: &str,
        plugin_id: &str,
        chat_id: &str,
        message_id: &str,
        message: crate::types::UnifiedOutgoingMessage,
    ) -> Result<(), ChannelError> {
        let plugin = self
            .plugins
            .get(&Self::runtime_key(owner_user_id, plugin_id))
            .ok_or_else(|| ChannelError::PluginNotFound(plugin_id.to_owned()))?;
        plugin.edit_message(chat_id, message_id, message).await
    }

    // ── Private helpers ──────────────────────────────────────────────

    /// Parses a freshly supplied plugin config, returning it only when it
    /// carries usable credentials.
    ///
    /// Returns `Ok(None)` when the caller supplied no credentials (an empty
    /// `{}` config or one whose `credentials` field is absent or blank),
    /// signalling that the stored configuration should be reused. A config that
    /// does carry credentials but fails to parse is reported as `InvalidConfig`.
    fn config_with_credentials(config_value: &serde_json::Value) -> Result<Option<PluginConfig>, ChannelError> {
        let credentials_supplied = config_value
            .get("credentials")
            .and_then(serde_json::Value::as_object)
            .is_some_and(|creds| !creds.is_empty());
        if !credentials_supplied {
            return Ok(None);
        }

        let config: PluginConfig = serde_json::from_value(config_value.clone())
            .map_err(|e| ChannelError::InvalidConfig(format!("Invalid config: {e}")))?;
        if config.credentials.is_empty() {
            Ok(None)
        } else {
            Ok(Some(config))
        }
    }

    /// Loads and decrypts the persisted config for a plugin.
    ///
    /// Used when an enable request omits credentials and the stored
    /// configuration should be reused (Settings re-enable toggle). Returns
    /// `InvalidConfig` when there is no stored config to fall back to.
    async fn load_stored_config(&self, owner_user_id: &str, plugin_id: &str) -> Result<PluginConfig, ChannelError> {
        let row = self
            .repo
            .get_plugin(owner_user_id, plugin_id)
            .await?
            .filter(|row| !row.config.is_empty())
            .ok_or_else(|| {
                ChannelError::InvalidConfig(format!(
                    "No credentials provided and no stored configuration for plugin '{plugin_id}'"
                ))
            })?;

        let config_json = decrypt_string(&row.config, &self.encryption_key)
            .map_err(|e| ChannelError::DecryptionFailed(e.to_string()))?;
        let config: PluginConfig = serde_json::from_str(&config_json)?;
        Ok(config)
    }

    /// Stops and removes an active plugin instance.
    fn runtime_key(owner_user_id: &str, plugin_id: &str) -> ChannelRuntimeKey {
        ChannelRuntimeKey::new(owner_user_id, plugin_id)
    }

    fn callbacks_for_owner(&self, owner_user_id: &str) -> PluginCallbacks {
        let (plugin_msg_tx, mut plugin_msg_rx) = mpsc::channel::<UnifiedIncomingMessage>(64);
        let message_tx = self.message_tx.clone();
        let repo = Arc::clone(&self.repo);
        let owner_user_id = owner_user_id.to_owned();
        tokio::spawn(async move {
            while let Some(mut msg) = plugin_msg_rx.recv().await {
                // Platform redelivery (Feishu retries an un-ACKed event) must
                // not start a second turn — including after a restart, which is
                // why the marker is persisted rather than kept in memory.
                match repo
                    .mark_channel_message_processed(&msg.platform.to_string(), &msg.id, now_ms())
                    .await
                {
                    Ok(true) => {}
                    Ok(false) => {
                        // info, not debug: this line is the production evidence
                        // that a platform retry was absorbed instead of starting
                        // another turn. It carries ids only, no content.
                        info!(
                            platform = %msg.platform,
                            message_id = %msg.id,
                            chat_id = %msg.chat_id,
                            "dropping replayed inbound message (already processed)"
                        );
                        continue;
                    }
                    Err(error) => {
                        // Fail open: a dedup write failure must not drop a real
                        // user message.
                        warn!(
                            platform = %msg.platform,
                            message_id = %msg.id,
                            error = %error,
                            "inbound dedup check failed; forwarding message"
                        );
                    }
                }
                msg.owner_user_id = Some(owner_user_id.clone());
                if message_tx.send(msg).await.is_err() {
                    break;
                }
            }
        });

        PluginCallbacks {
            message_tx: plugin_msg_tx,
            confirm_tx: self.confirm_tx.clone(),
        }
    }

    async fn stop_plugin(&self, owner_user_id: &str, plugin_id: &str) {
        let key = Self::runtime_key(owner_user_id, plugin_id);
        self.stop_plugin_by_key(&key).await;
    }

    /// Stops and removes an active plugin instance by runtime key.
    async fn stop_plugin_by_key(&self, key: &ChannelRuntimeKey) {
        if let Some((_, mut plugin)) = self.plugins.remove(key) {
            let plugin_id = plugin.plugin_type().to_string();
            if let Err(e) = plugin.stop().await {
                warn!(
                    plugin_id = %plugin_id,
                    error = %e,
                    "error stopping plugin"
                );
            }
            debug!(plugin_id = %plugin_id, "plugin stopped");
        }
    }

    /// Restores a single plugin from its DB row.
    async fn restore_single_plugin(
        &self,
        owner_user_id: &str,
        row: &ChannelPluginRow,
        factory: &PluginFactory,
    ) -> Result<(), ChannelError> {
        // BUG-121 I1: never start a second instance over a live one. A login-time
        // restore can race a manual enable on the same owner; keep the running
        // instance as-is. A terminal-error instance is stopped and replaced.
        // Both callers hold the lifecycle lock.
        let key = Self::runtime_key(owner_user_id, &row.id);
        let existing_status = self.plugins.get(&key).map(|plugin| plugin.status());
        match existing_status {
            Some(status) if status != PluginStatus::Error => {
                info!(
                    owner_user_id = %owner_user_id,
                    plugin_id = %row.id,
                    "plugin already running; skipping restore"
                );
                return Ok(());
            }
            Some(_) => {
                if let Some((_, mut dead)) = self.plugins.remove(&key) {
                    let _ = dead.stop().await;
                }
            }
            None => {}
        }

        let plugin_type =
            PluginType::from_str_opt(&row.r#type).ok_or_else(|| ChannelError::InvalidPluginType(row.r#type.clone()))?;

        // Decrypt config
        let config_json = decrypt_string(&row.config, &self.encryption_key)
            .map_err(|e| ChannelError::DecryptionFailed(e.to_string()))?;
        let config: PluginConfig = serde_json::from_str(&config_json)?;

        let mut plugin = factory(plugin_type)
            .ok_or_else(|| ChannelError::InvalidPluginType(format!("No implementation for {plugin_type}")))?;

        let callbacks = self.callbacks_for_owner(owner_user_id);

        // Stop best-effort on failure: a retry constructs a fresh plugin, and
        // some platforms spawn their receive loop during `initialize`, so the
        // failed instance must not leak a half-started connection.
        if let Err(e) = plugin.initialize(config, callbacks).await {
            let _ = plugin.stop().await;
            return Err(e);
        }
        if let Err(e) = plugin.start().await {
            let _ = plugin.stop().await;
            return Err(e);
        }

        // Update DB with running status
        let params = UpdatePluginStatusParams {
            status: Some(PluginStatus::Running.to_string()),
            last_connected: Some(now_ms()),
            enabled: None,
        };
        self.repo.update_plugin_status(owner_user_id, &row.id, &params).await?;

        self.plugins.insert(Self::runtime_key(owner_user_id, &row.id), plugin);
        info!(owner_user_id = %owner_user_id, plugin_id = %row.id, "plugin restored");
        self.broadcast_status_change(owner_user_id, &row.id).await;
        Ok(())
    }

    /// Updates a plugin to error status in the DB.
    async fn update_plugin_error(&self, owner_user_id: &str, plugin_id: &str, error_msg: &str) {
        let params = UpdatePluginStatusParams {
            status: Some(PluginStatus::Error.to_string()),
            last_connected: None,
            enabled: None,
        };
        if let Err(e) = self.repo.update_plugin_status(owner_user_id, plugin_id, &params).await {
            error!(
                owner_user_id = %owner_user_id,
                plugin_id = %plugin_id,
                db_error = %e,
                original_error = %error_msg,
                "failed to update plugin error status in DB"
            );
        }
    }

    /// Broadcasts a `channel.plugin-status-changed` event.
    async fn broadcast_status_change(&self, owner_user_id: &str, plugin_id: &str) {
        let row = match self.repo.get_plugin(owner_user_id, plugin_id).await {
            Ok(Some(row)) => row,
            Ok(None) => {
                warn!(owner_user_id = %owner_user_id, plugin_id = %plugin_id, "plugin not found for status broadcast");
                return;
            }
            Err(e) => {
                warn!(
                    owner_user_id = %owner_user_id,
                    plugin_id = %plugin_id,
                    error = %e,
                    "failed to read plugin for status broadcast"
                );
                return;
            }
        };

        let live_status = self
            .plugins
            .get(&Self::runtime_key(owner_user_id, plugin_id))
            .map(|p| p.status().to_string());
        let status_response = self.row_to_status_response(&row, live_status);

        let payload = PluginStatusChangedPayload {
            user_id: owner_user_id.to_owned(),
            plugin_id: plugin_id.to_owned(),
            status: status_response,
        };
        let value = match serde_json::to_value(payload) {
            Ok(v) => v,
            Err(e) => {
                error!(error = %e, "failed to serialize status change payload");
                return;
            }
        };
        self.broadcaster
            .broadcast(WebSocketMessage::new("channel.plugin-status-changed", value));
    }

    /// Converts a DB row + optional live status to a `PluginStatusResponse`.
    fn row_to_status_response(&self, row: &ChannelPluginRow, live_status: Option<String>) -> PluginStatusResponse {
        // `connected` must reflect health, not mere map presence: a plugin that
        // exhausted its reconnect budget stays in the map with `Error` until the
        // periodic reconcile replaces it.
        let connected = self
            .plugins
            .get(&Self::runtime_key(&row.owner_user_id, &row.id))
            .map(|plugin| plugin.status() != PluginStatus::Error)
            .unwrap_or(false);
        let has_token = !row.config.is_empty();
        // Best-effort: surface the stored Lark region so the UI can restore the
        // selected domain after reload. Any decrypt/parse failure yields None.
        let domain = if row.config.is_empty() {
            None
        } else {
            decrypt_string(&row.config, &self.encryption_key)
                .ok()
                .and_then(|json| serde_json::from_str::<PluginConfig>(&json).ok())
                .and_then(|cfg| cfg.credentials.domain)
        };
        PluginStatusResponse {
            plugin_id: row.id.clone(),
            plugin_type: row.r#type.clone(),
            name: row.name.clone(),
            enabled: row.enabled,
            status: live_status.or_else(|| row.status.clone()),
            last_connected: row.last_connected,
            created_at: row.created_at,
            updated_at: row.updated_at,
            connected,
            has_token,
            bot_username: None,
            active_users: 0,
            domain,
        }
    }

    /// Returns a default display name for a plugin type.
    fn default_plugin_name(&self, plugin_type: PluginType) -> String {
        match plugin_type {
            PluginType::Telegram => "Telegram Bot".into(),
            PluginType::Lark => "Lark Bot".into(),
            PluginType::Dingtalk => "DingTalk Bot".into(),
            PluginType::Weixin => "WeChat Bot".into(),
            PluginType::Slack => "Slack Bot".into(),
            PluginType::Discord => "Discord Bot".into(),
        }
    }
}

#[async_trait::async_trait]
impl crate::stream_relay::ChannelSender for ChannelManager {
    async fn send_message(
        &self,
        owner_user_id: &str,
        plugin_id: &str,
        chat_id: &str,
        message: crate::types::UnifiedOutgoingMessage,
    ) -> Result<String, crate::error::ChannelError> {
        self.send_message(owner_user_id, plugin_id, chat_id, message).await
    }

    async fn edit_message(
        &self,
        owner_user_id: &str,
        plugin_id: &str,
        chat_id: &str,
        message_id: &str,
        message: crate::types::UnifiedOutgoingMessage,
    ) -> Result<(), crate::error::ChannelError> {
        self.edit_message(owner_user_id, plugin_id, chat_id, message_id, message)
            .await
    }

    fn capabilities(&self, owner_user_id: &str, plugin_id: &str) -> crate::types::ChannelCapabilities {
        self.capabilities(owner_user_id, plugin_id)
    }

    async fn send_file(
        &self,
        owner_user_id: &str,
        plugin_id: &str,
        chat_id: &str,
        file: &crate::types::OutboundAttachment,
        uuid: Option<&str>,
    ) -> Result<String, crate::error::ChannelError> {
        self.send_file(owner_user_id, plugin_id, chat_id, file, uuid).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{
        BotInfo, OutgoingMessageType, PluginCredentials, PluginStatus, PluginType, UnifiedOutgoingMessage,
    };
    use aionui_common::TimestampMs;
    use aionui_db::models::{AssistantSessionRow, AssistantUserRow, ChannelPluginRow, PairingCodeRow};
    use aionui_db::{DbError, IChannelRepository, UpdatePluginStatusParams};
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    // ── Mock EventBroadcaster ──────────────────────────────────────────

    struct MockBroadcaster {
        events: Mutex<Vec<WebSocketMessage<serde_json::Value>>>,
    }

    impl MockBroadcaster {
        fn new() -> Self {
            Self {
                events: Mutex::new(Vec::new()),
            }
        }

        fn take_events(&self) -> Vec<WebSocketMessage<serde_json::Value>> {
            let mut guard = self.events.lock().unwrap();
            std::mem::take(&mut *guard)
        }
    }

    impl EventBroadcaster for MockBroadcaster {
        fn broadcast(&self, event: WebSocketMessage<serde_json::Value>) {
            self.events.lock().unwrap().push(event);
        }
    }

    // ── Mock IChannelRepository ────────────────────────────────────────
    const OWNER_ID: &str = "owner-test";

    struct MockRepo {
        plugins: Mutex<Vec<ChannelPluginRow>>,
        processed: Mutex<std::collections::HashSet<(String, String)>>,
    }

    impl MockRepo {
        fn new() -> Self {
            Self {
                plugins: Mutex::new(Vec::new()),
                processed: Mutex::new(std::collections::HashSet::new()),
            }
        }

        fn get_plugins(&self) -> Vec<ChannelPluginRow> {
            self.plugins.lock().unwrap().clone()
        }
    }

    #[async_trait::async_trait]
    impl IChannelRepository for MockRepo {
        async fn get_all_plugins(&self, _owner_user_id: &str) -> Result<Vec<ChannelPluginRow>, DbError> {
            Ok(self.plugins.lock().unwrap().clone())
        }

        async fn get_plugin(&self, _owner_user_id: &str, id: &str) -> Result<Option<ChannelPluginRow>, DbError> {
            let plugins = self.plugins.lock().unwrap();
            Ok(plugins.iter().find(|p| p.id == id).cloned())
        }

        async fn upsert_plugin(&self, _owner_user_id: &str, row: &ChannelPluginRow) -> Result<(), DbError> {
            let mut plugins = self.plugins.lock().unwrap();
            if let Some(existing) = plugins.iter_mut().find(|p| p.id == row.id) {
                *existing = row.clone();
            } else {
                plugins.push(row.clone());
            }
            Ok(())
        }

        async fn update_plugin_status(
            &self,
            _owner_user_id: &str,
            id: &str,
            params: &UpdatePluginStatusParams,
        ) -> Result<(), DbError> {
            let mut plugins = self.plugins.lock().unwrap();
            if let Some(p) = plugins.iter_mut().find(|p| p.id == id) {
                if let Some(ref s) = params.status {
                    p.status = Some(s.clone());
                }
                if let Some(lc) = params.last_connected {
                    p.last_connected = Some(lc);
                }
                if let Some(e) = params.enabled {
                    p.enabled = e;
                }
                p.updated_at = now_ms();
                Ok(())
            } else {
                Err(DbError::NotFound(id.into()))
            }
        }

        async fn delete_plugin(&self, _owner_user_id: &str, id: &str) -> Result<(), DbError> {
            let mut plugins = self.plugins.lock().unwrap();
            let len_before = plugins.len();
            plugins.retain(|p| p.id != id);
            if plugins.len() == len_before {
                Err(DbError::NotFound(id.into()))
            } else {
                Ok(())
            }
        }

        // -- User CRUD (unused stubs) --
        async fn get_all_users(&self, _owner_user_id: &str) -> Result<Vec<AssistantUserRow>, DbError> {
            Ok(vec![])
        }
        async fn get_user_by_platform(
            &self,
            _owner_user_id: &str,
            _pid: &str,
            _pt: &str,
        ) -> Result<Option<AssistantUserRow>, DbError> {
            Ok(None)
        }
        async fn create_user(&self, _owner_user_id: &str, _row: &AssistantUserRow) -> Result<(), DbError> {
            Ok(())
        }
        async fn update_user_last_active(
            &self,
            _owner_user_id: &str,
            _id: &str,
            _la: TimestampMs,
        ) -> Result<(), DbError> {
            Ok(())
        }
        async fn delete_user(&self, _owner_user_id: &str, _id: &str) -> Result<(), DbError> {
            Ok(())
        }

        // -- Session CRUD (unused stubs) --
        async fn get_all_sessions(&self, _owner_user_id: &str) -> Result<Vec<AssistantSessionRow>, DbError> {
            Ok(vec![])
        }
        async fn get_session(&self, _owner_user_id: &str, _id: &str) -> Result<Option<AssistantSessionRow>, DbError> {
            Ok(None)
        }
        async fn get_or_create_session(
            &self,
            _owner_user_id: &str,
            _uid: &str,
            _cid: &str,
            new_row: &AssistantSessionRow,
        ) -> Result<AssistantSessionRow, DbError> {
            Ok(new_row.clone())
        }
        async fn update_session_activity(
            &self,
            _owner_user_id: &str,
            _id: &str,
            _la: TimestampMs,
        ) -> Result<(), DbError> {
            Ok(())
        }
        async fn update_session_conversation(
            &self,
            _owner_user_id: &str,
            _id: &str,
            _cid: &str,
        ) -> Result<(), DbError> {
            Ok(())
        }
        async fn update_session_agent_type(&self, _owner_user_id: &str, _id: &str, _at: &str) -> Result<(), DbError> {
            Ok(())
        }
        async fn delete_sessions_by_user(&self, _owner_user_id: &str, _uid: &str) -> Result<(), DbError> {
            Ok(())
        }
        async fn delete_session_by_user_chat(
            &self,
            _owner_user_id: &str,
            _uid: &str,
            _cid: &str,
        ) -> Result<(), DbError> {
            Ok(())
        }

        // -- Pairing codes (unused stubs) --
        async fn create_pairing(&self, _owner_user_id: &str, _row: &PairingCodeRow) -> Result<(), DbError> {
            Ok(())
        }
        async fn get_pending_pairings(&self, _owner_user_id: &str) -> Result<Vec<PairingCodeRow>, DbError> {
            Ok(vec![])
        }
        async fn get_pairing_by_code(
            &self,
            _owner_user_id: &str,
            _code: &str,
        ) -> Result<Option<PairingCodeRow>, DbError> {
            Ok(None)
        }
        async fn update_pairing_status(&self, _owner_user_id: &str, _code: &str, _status: &str) -> Result<(), DbError> {
            Ok(())
        }
        async fn cleanup_expired_pairings(&self, _owner_user_id: &str, _now: TimestampMs) -> Result<u64, DbError> {
            Ok(0)
        }

        async fn mark_channel_message_processed(
            &self,
            platform: &str,
            message_id: &str,
            _now: TimestampMs,
        ) -> Result<bool, DbError> {
            Ok(self
                .processed
                .lock()
                .unwrap()
                .insert((platform.to_owned(), message_id.to_owned())))
        }

        async fn prune_channel_processed_messages(&self, _before_ms: TimestampMs) -> Result<u64, DbError> {
            Ok(0)
        }

        async fn session_binding_matches(
            &self,
            _owner_user_id: &str,
            _platform_type: &str,
            _chat_id: &str,
            _conversation_id: &str,
        ) -> Result<bool, DbError> {
            Ok(false)
        }
    }

    // ── Mock ChannelPlugin ─────────────────────────────────────────────

    struct MockPlugin {
        status: PluginStatus,
        plugin_type: PluginType,
        bot_info: Option<BotInfo>,
        last_error: Option<String>,
        should_fail_init: bool,
        should_fail_start: bool,
    }

    impl MockPlugin {
        fn new(plugin_type: PluginType) -> Self {
            Self {
                status: PluginStatus::Created,
                plugin_type,
                bot_info: None,
                last_error: None,
                should_fail_init: false,
                should_fail_start: false,
            }
        }

        fn failing_init(plugin_type: PluginType) -> Self {
            Self {
                should_fail_init: true,
                ..Self::new(plugin_type)
            }
        }

        fn failing_start(plugin_type: PluginType) -> Self {
            Self {
                should_fail_start: true,
                ..Self::new(plugin_type)
            }
        }

        fn with_status(plugin_type: PluginType, status: PluginStatus) -> Self {
            Self {
                status,
                ..Self::new(plugin_type)
            }
        }
    }

    #[async_trait::async_trait]
    impl ChannelPlugin for MockPlugin {
        async fn initialize(&mut self, _config: PluginConfig, _callbacks: PluginCallbacks) -> Result<(), ChannelError> {
            if self.should_fail_init {
                self.status = PluginStatus::Error;
                self.last_error = Some("Init failed".into());
                return Err(ChannelError::ConnectionFailed("Init failed".into()));
            }
            self.status = PluginStatus::Initializing;
            self.bot_info = Some(BotInfo {
                id: "mock_bot".into(),
                username: Some("mock_bot_user".into()),
                display_name: "Mock Bot".into(),
            });
            self.status = PluginStatus::Ready;
            Ok(())
        }

        async fn start(&mut self) -> Result<(), ChannelError> {
            if self.should_fail_start {
                self.status = PluginStatus::Error;
                self.last_error = Some("Start failed".into());
                return Err(ChannelError::ConnectionFailed("Start failed".into()));
            }
            self.status = PluginStatus::Starting;
            self.status = PluginStatus::Running;
            Ok(())
        }

        async fn stop(&mut self) -> Result<(), ChannelError> {
            self.status = PluginStatus::Stopping;
            self.status = PluginStatus::Stopped;
            Ok(())
        }

        async fn send_message(&self, _chat_id: &str, _message: UnifiedOutgoingMessage) -> Result<String, ChannelError> {
            Ok("mock_msg_id".into())
        }

        async fn edit_message(
            &self,
            _chat_id: &str,
            _message_id: &str,
            _message: UnifiedOutgoingMessage,
        ) -> Result<(), ChannelError> {
            Ok(())
        }

        fn active_user_count(&self) -> usize {
            0
        }

        fn bot_info(&self) -> Option<&BotInfo> {
            self.bot_info.as_ref()
        }

        fn plugin_type(&self) -> PluginType {
            self.plugin_type
        }

        fn status(&self) -> PluginStatus {
            self.status
        }

        fn last_error(&self) -> Option<&str> {
            self.last_error.as_deref()
        }
    }

    // ── Test helpers ───────────────────────────────────────────────────

    fn test_key() -> [u8; 32] {
        [0x42; 32]
    }

    fn make_manager() -> (ChannelManager, Arc<MockRepo>, Arc<MockBroadcaster>) {
        let repo = Arc::new(MockRepo::new());
        let broadcaster = Arc::new(MockBroadcaster::new());
        let (msg_tx, _msg_rx) = mpsc::channel(16);
        let (confirm_tx, _confirm_rx) = mpsc::channel(16);
        let mgr = ChannelManager::new(repo.clone(), broadcaster.clone(), test_key(), msg_tx, confirm_tx);
        (mgr, repo, broadcaster)
    }

    fn make_test_config() -> serde_json::Value {
        serde_json::json!({
            "credentials": { "token": "bot:test123" },
            "config": { "mode": "polling" }
        })
    }

    fn make_plugin_config() -> PluginConfig {
        PluginConfig {
            credentials: PluginCredentials {
                token: Some("bot:test123".into()),
                app_id: None,
                app_secret: None,
                encrypt_key: None,
                verification_token: None,
                domain: None,
                client_id: None,
                client_secret: None,
                account_id: None,
                bot_token: None,
                app_token: None,
                extra: HashMap::new(),
            },
            config: None,
        }
    }

    fn make_factory() -> PluginFactory {
        Box::new(|pt| Some(Box::new(MockPlugin::new(pt))))
    }

    fn make_failing_init_factory() -> PluginFactory {
        Box::new(|pt| Some(Box::new(MockPlugin::failing_init(pt))))
    }

    fn make_failing_start_factory() -> PluginFactory {
        Box::new(|pt| Some(Box::new(MockPlugin::failing_start(pt))))
    }

    /// Factory whose plugins fail `start()` for the first `failures` calls,
    /// then succeed. Returns the factory plus a call counter.
    fn make_flaky_start_factory(failures: usize) -> (PluginFactory, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let factory: PluginFactory = Box::new(move |pt| {
            let call = counter.fetch_add(1, Ordering::SeqCst);
            if call < failures {
                Some(Box::new(MockPlugin::failing_start(pt)))
            } else {
                Some(Box::new(MockPlugin::new(pt)))
            }
        });
        (factory, calls)
    }

    /// Factory that always succeeds and counts how often it was invoked.
    fn make_counting_factory() -> (PluginFactory, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let factory: PluginFactory = Box::new(move |pt| {
            counter.fetch_add(1, Ordering::SeqCst);
            Some(Box::new(MockPlugin::new(pt)))
        });
        (factory, calls)
    }

    /// Seeds one enabled, correctly-encrypted plugin row for restore tests.
    fn seed_enabled_plugin(repo: &MockRepo, id: &str, plugin_type: &str) {
        let config_json = serde_json::to_string(&make_plugin_config()).unwrap();
        let encrypted = encrypt_string(&config_json, &test_key()).unwrap();
        let now = now_ms();
        repo.plugins.lock().unwrap().push(ChannelPluginRow {
            id: id.into(),
            owner_user_id: OWNER_ID.into(),
            r#type: plugin_type.into(),
            name: format!("{plugin_type} Bot"),
            enabled: true,
            config: encrypted,
            status: None,
            last_connected: None,
            created_at: now,
            updated_at: now,
        });
    }

    fn make_no_impl_factory() -> PluginFactory {
        Box::new(|_pt| None)
    }

    fn make_test_outgoing() -> UnifiedOutgoingMessage {
        UnifiedOutgoingMessage {
            uuid: None,
            message_type: OutgoingMessageType::Text,
            text: Some("test".into()),
            parse_mode: None,
            buttons: None,
            keyboard: None,
            image_url: None,
            file_url: None,
            file_name: None,
            media_actions: None,
            reply_to_message_id: None,
            silent: None,
        }
    }

    // ── get_plugin_status ──────────────────────────────────────────────

    #[tokio::test]
    async fn get_status_empty() {
        let (mgr, _repo, _bc) = make_manager();
        let statuses = mgr.get_plugin_status(OWNER_ID).await.unwrap();
        assert!(statuses.is_empty());
    }

    #[tokio::test]
    async fn get_status_returns_db_plugins() {
        let (mgr, repo, _bc) = make_manager();
        let now = now_ms();
        repo.plugins.lock().unwrap().push(ChannelPluginRow {
            id: "telegram".into(),
            owner_user_id: OWNER_ID.into(),
            r#type: "telegram".into(),
            name: "Telegram Bot".into(),
            enabled: true,
            config: "encrypted".into(),
            status: Some("running".into()),
            last_connected: Some(now),
            created_at: now,
            updated_at: now,
        });

        let statuses = mgr.get_plugin_status(OWNER_ID).await.unwrap();
        assert_eq!(statuses.len(), 1);
        assert_eq!(statuses[0].plugin_id, "telegram");
        assert_eq!(statuses[0].plugin_type, "telegram");
        assert_eq!(statuses[0].name, "Telegram Bot");
        assert!(statuses[0].enabled);
    }

    #[tokio::test]
    async fn get_status_uses_live_status_over_db() {
        let (mgr, repo, _bc) = make_manager();
        let factory = make_factory();

        // Enable the plugin (will set live status to Running)
        mgr.enable_plugin(OWNER_ID, "telegram", &make_test_config(), &factory)
            .await
            .unwrap();

        // Manually set DB status to something different
        {
            let mut plugins = repo.plugins.lock().unwrap();
            if let Some(p) = plugins.iter_mut().find(|p| p.id == "telegram") {
                p.status = Some("stopped".into());
            }
        }

        let statuses = mgr.get_plugin_status(OWNER_ID).await.unwrap();
        assert_eq!(statuses.len(), 1);
        // Live status (running) should override DB status (stopped)
        assert_eq!(statuses[0].status.as_deref(), Some("running"));
    }

    // ── enable_plugin ──────────────────────────────────────────────────

    #[tokio::test]
    async fn enable_plugin_persists_encrypted_config() {
        let (mgr, repo, _bc) = make_manager();
        let factory = make_factory();

        mgr.enable_plugin(OWNER_ID, "telegram", &make_test_config(), &factory)
            .await
            .unwrap();

        let plugins = repo.get_plugins();
        assert_eq!(plugins.len(), 1);
        assert_eq!(plugins[0].id, "telegram");
        assert!(plugins[0].enabled);
        // Config should be encrypted (base64), not plaintext
        assert_ne!(plugins[0].config, serde_json::to_string(&make_test_config()).unwrap());
        // Verify it can be decrypted back
        let decrypted = decrypt_string(&plugins[0].config, &test_key()).unwrap();
        let parsed: PluginConfig = serde_json::from_str(&decrypted).unwrap();
        assert_eq!(parsed.credentials.token.as_deref(), Some("bot:test123"));
    }

    #[tokio::test]
    async fn enable_plugin_stores_running_instance() {
        let (mgr, _repo, _bc) = make_manager();
        let factory = make_factory();

        mgr.enable_plugin(OWNER_ID, "telegram", &make_test_config(), &factory)
            .await
            .unwrap();

        assert_eq!(mgr.active_plugin_count(), 1);
        assert!(mgr.is_plugin_running(OWNER_ID, "telegram"));
    }

    #[tokio::test]
    async fn enable_plugin_broadcasts_status_change() {
        let (mgr, _repo, bc) = make_manager();
        let factory = make_factory();

        mgr.enable_plugin(OWNER_ID, "telegram", &make_test_config(), &factory)
            .await
            .unwrap();

        let events = bc.take_events();
        assert!(!events.is_empty());
        let last = events.last().unwrap();
        assert_eq!(last.name, "channel.plugin-status-changed");
        assert_eq!(last.data["plugin_id"], "telegram");
    }

    #[tokio::test]
    async fn enable_replaces_existing_plugin() {
        let (mgr, _repo, _bc) = make_manager();
        let factory = make_factory();

        mgr.enable_plugin(OWNER_ID, "telegram", &make_test_config(), &factory)
            .await
            .unwrap();
        assert_eq!(mgr.active_plugin_count(), 1);

        // Re-enable should replace (stop old, start new)
        mgr.enable_plugin(OWNER_ID, "telegram", &make_test_config(), &factory)
            .await
            .unwrap();
        assert_eq!(mgr.active_plugin_count(), 1);
    }

    #[tokio::test]
    async fn enable_invalid_plugin_type_fails() {
        let (mgr, _repo, _bc) = make_manager();
        let factory = make_factory();

        let err = mgr
            .enable_plugin(OWNER_ID, "whatsapp", &make_test_config(), &factory)
            .await
            .unwrap_err();
        assert!(matches!(err, ChannelError::InvalidPluginType(_)));
    }

    #[tokio::test]
    async fn enable_invalid_config_json_fails() {
        let (mgr, _repo, _bc) = make_manager();
        let factory = make_factory();

        let bad_config = serde_json::json!({ "wrong": "shape" });
        let err = mgr
            .enable_plugin(OWNER_ID, "telegram", &bad_config, &factory)
            .await
            .unwrap_err();
        assert!(matches!(err, ChannelError::InvalidConfig(_)));
    }

    #[tokio::test]
    async fn enable_no_implementation_fails() {
        let (mgr, _repo, _bc) = make_manager();
        let factory = make_no_impl_factory();

        let err = mgr
            .enable_plugin(OWNER_ID, "telegram", &make_test_config(), &factory)
            .await
            .unwrap_err();
        assert!(matches!(err, ChannelError::InvalidPluginType(_)));
    }

    #[tokio::test]
    async fn enable_init_failure_sets_error_status() {
        let (mgr, repo, _bc) = make_manager();
        let factory = make_failing_init_factory();

        let err = mgr
            .enable_plugin(OWNER_ID, "telegram", &make_test_config(), &factory)
            .await;
        assert!(err.is_err());

        // Plugin should not be in active map
        assert_eq!(mgr.active_plugin_count(), 0);

        // DB should have error status
        let plugins = repo.get_plugins();
        assert_eq!(plugins[0].status.as_deref(), Some("error"));
    }

    #[tokio::test]
    async fn enable_start_failure_sets_error_status() {
        let (mgr, repo, _bc) = make_manager();
        let factory = make_failing_start_factory();

        let err = mgr
            .enable_plugin(OWNER_ID, "telegram", &make_test_config(), &factory)
            .await;
        assert!(err.is_err());

        assert_eq!(mgr.active_plugin_count(), 0);
        let plugins = repo.get_plugins();
        assert_eq!(plugins[0].status.as_deref(), Some("error"));
    }

    // ── disable_plugin ─────────────────────────────────────────────────

    #[tokio::test]
    async fn disable_stops_and_updates_db() {
        let (mgr, repo, _bc) = make_manager();
        let factory = make_factory();

        mgr.enable_plugin(OWNER_ID, "telegram", &make_test_config(), &factory)
            .await
            .unwrap();
        assert!(mgr.is_plugin_running(OWNER_ID, "telegram"));

        mgr.disable_plugin(OWNER_ID, "telegram").await.unwrap();

        assert_eq!(mgr.active_plugin_count(), 0);
        let plugins = repo.get_plugins();
        assert!(!plugins[0].enabled);
        assert_eq!(plugins[0].status.as_deref(), Some("stopped"));
    }

    #[tokio::test]
    async fn disable_broadcasts_status_change() {
        let (mgr, _repo, bc) = make_manager();
        let factory = make_factory();

        mgr.enable_plugin(OWNER_ID, "telegram", &make_test_config(), &factory)
            .await
            .unwrap();
        bc.take_events(); // clear enable events

        mgr.disable_plugin(OWNER_ID, "telegram").await.unwrap();

        let events = bc.take_events();
        assert!(!events.is_empty());
        assert_eq!(events.last().unwrap().name, "channel.plugin-status-changed");
    }

    #[tokio::test]
    async fn disable_idempotent_for_not_running() {
        let (mgr, repo, _bc) = make_manager();
        // Manually insert a disabled plugin in DB
        repo.plugins.lock().unwrap().push(ChannelPluginRow {
            id: "telegram".into(),
            owner_user_id: OWNER_ID.into(),
            r#type: "telegram".into(),
            name: "Telegram Bot".into(),
            enabled: false,
            config: "encrypted".into(),
            status: Some("stopped".into()),
            last_connected: None,
            created_at: now_ms(),
            updated_at: now_ms(),
        });

        // Should not error
        mgr.disable_plugin(OWNER_ID, "telegram").await.unwrap();
        assert_eq!(mgr.active_plugin_count(), 0);
    }

    // ── test_plugin ────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_plugin_returns_bot_username() {
        let (mgr, _repo, _bc) = make_manager();
        let factory = make_factory();

        let result = mgr
            .test_plugin("telegram", make_plugin_config(), &factory)
            .await
            .unwrap();
        assert_eq!(result.as_deref(), Some("mock_bot_user"));
    }

    #[tokio::test]
    async fn test_plugin_does_not_persist() {
        let (mgr, repo, _bc) = make_manager();
        let factory = make_factory();

        mgr.test_plugin("telegram", make_plugin_config(), &factory)
            .await
            .unwrap();

        // Nothing should be stored in DB
        assert!(repo.get_plugins().is_empty());
        assert_eq!(mgr.active_plugin_count(), 0);
    }

    #[tokio::test]
    async fn test_plugin_invalid_type_fails() {
        let (mgr, _repo, _bc) = make_manager();
        let factory = make_factory();

        let err = mgr
            .test_plugin("whatsapp", make_plugin_config(), &factory)
            .await
            .unwrap_err();
        assert!(matches!(err, ChannelError::InvalidPluginType(_)));
    }

    #[tokio::test]
    async fn test_plugin_init_failure_propagates() {
        let (mgr, _repo, _bc) = make_manager();
        let factory = make_failing_init_factory();

        let err = mgr.test_plugin("telegram", make_plugin_config(), &factory).await;
        assert!(err.is_err());
    }

    // ── restore_plugins ────────────────────────────────────────────────

    #[tokio::test]
    async fn restore_skips_disabled_plugins() {
        let (mgr, repo, _bc) = make_manager();
        let factory = make_factory();

        let config_json = serde_json::to_string(&make_plugin_config()).unwrap();
        let encrypted = encrypt_string(&config_json, &test_key()).unwrap();

        repo.plugins.lock().unwrap().push(ChannelPluginRow {
            id: "telegram".into(),
            owner_user_id: OWNER_ID.into(),
            r#type: "telegram".into(),
            name: "Telegram Bot".into(),
            enabled: false,
            config: encrypted,
            status: Some("stopped".into()),
            last_connected: None,
            created_at: now_ms(),
            updated_at: now_ms(),
        });

        mgr.restore_plugins(OWNER_ID, &factory).await.unwrap();
        assert_eq!(mgr.active_plugin_count(), 0);
    }

    #[tokio::test]
    async fn restore_starts_enabled_plugins() {
        let (mgr, repo, _bc) = make_manager();
        let factory = make_factory();

        let config_json = serde_json::to_string(&make_plugin_config()).unwrap();
        let encrypted = encrypt_string(&config_json, &test_key()).unwrap();

        repo.plugins.lock().unwrap().push(ChannelPluginRow {
            id: "telegram".into(),
            owner_user_id: OWNER_ID.into(),
            r#type: "telegram".into(),
            name: "Telegram Bot".into(),
            enabled: true,
            config: encrypted,
            status: Some("stopped".into()),
            last_connected: None,
            created_at: now_ms(),
            updated_at: now_ms(),
        });

        mgr.restore_plugins(OWNER_ID, &factory).await.unwrap();
        assert_eq!(mgr.active_plugin_count(), 1);
        assert!(mgr.is_plugin_running(OWNER_ID, "telegram"));
    }

    #[tokio::test]
    async fn restore_continues_on_individual_failure() {
        let (mgr, repo, _bc) = make_manager();

        let config_json = serde_json::to_string(&make_plugin_config()).unwrap();
        let encrypted = encrypt_string(&config_json, &test_key()).unwrap();

        // One valid plugin and one with bad encrypted config
        {
            let mut plugins = repo.plugins.lock().unwrap();
            plugins.push(ChannelPluginRow {
                id: "telegram".into(),
                owner_user_id: OWNER_ID.into(),
                r#type: "telegram".into(),
                name: "Telegram Bot".into(),
                enabled: true,
                config: encrypted,
                status: None,
                last_connected: None,
                created_at: now_ms(),
                updated_at: now_ms(),
            });
            plugins.push(ChannelPluginRow {
                id: "lark".into(),
                owner_user_id: OWNER_ID.into(),
                r#type: "lark".into(),
                name: "Lark Bot".into(),
                enabled: true,
                config: "invalid-encrypted-data".into(),
                status: None,
                last_connected: None,
                created_at: now_ms(),
                updated_at: now_ms(),
            });
        }

        let factory = make_factory();
        // Deterministic failure: retries would only add wall-clock time here;
        // retry behavior has its own tests below.
        mgr.restore_plugins_with_policy(OWNER_ID, &factory, RestoreRetryPolicy::none())
            .await
            .unwrap();

        // Telegram should have started, Lark should have failed
        assert_eq!(mgr.active_plugin_count(), 1);
        assert!(mgr.is_plugin_running(OWNER_ID, "telegram"));
        assert!(!mgr.is_plugin_running(OWNER_ID, "lark"));

        // Lark should have error status in DB
        let plugins = repo.get_plugins();
        let lark = plugins.iter().find(|p| p.id == "lark").unwrap();
        assert_eq!(lark.status.as_deref(), Some("error"));
    }

    #[tokio::test]
    async fn restore_empty_is_noop() {
        let (mgr, _repo, _bc) = make_manager();
        let factory = make_factory();
        mgr.restore_plugins(OWNER_ID, &factory).await.unwrap();
        assert_eq!(mgr.active_plugin_count(), 0);
    }

    #[tokio::test]
    async fn replayed_inbound_message_is_forwarded_once() {
        use crate::types::{MessageContentType, UnifiedMessageContent, UnifiedUser};

        let repo = Arc::new(MockRepo::new());
        let broadcaster = Arc::new(MockBroadcaster::new());
        let (msg_tx, mut msg_rx) = mpsc::channel(16);
        let (confirm_tx, _confirm_rx) = mpsc::channel(16);
        let mgr = ChannelManager::new(repo, broadcaster, test_key(), msg_tx, confirm_tx);
        let callbacks = mgr.callbacks_for_owner(OWNER_ID);

        let message = UnifiedIncomingMessage {
            owner_user_id: None,
            id: "om_retry_1".into(),
            platform: PluginType::Lark,
            chat_id: "oc_1".into(),
            user: UnifiedUser {
                id: "ou_1".into(),
                username: None,
                display_name: "ou_1".into(),
                avatar_url: None,
            },
            content: UnifiedMessageContent {
                content_type: MessageContentType::Text,
                text: "hello".into(),
                attachments: None,
            },
            timestamp: 0,
            reply_to_message_id: None,
            action: None,
            raw: None,
        };

        callbacks.message_tx.send(message.clone()).await.unwrap();
        // Platform redelivery of the same message id (e.g. after a restart or a
        // long Feishu retry) must not reach the orchestrator again.
        callbacks.message_tx.send(message).await.unwrap();

        let forwarded = tokio::time::timeout(Duration::from_secs(1), msg_rx.recv())
            .await
            .expect("first delivery must be forwarded")
            .expect("channel stays open");
        assert_eq!(forwarded.id, "om_retry_1");
        assert!(
            tokio::time::timeout(Duration::from_millis(200), msg_rx.recv())
                .await
                .is_err(),
            "replayed message must be dropped"
        );
    }

    #[tokio::test]
    async fn reconcile_skips_a_healthy_running_plugin() {
        let (mgr, repo, _bc) = make_manager();
        seed_enabled_plugin(&repo, "telegram", "telegram");
        let (factory, calls) = make_counting_factory();
        mgr.restore_plugins_with_policy(OWNER_ID, &factory, RestoreRetryPolicy::none())
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        mgr.reconcile_plugins(OWNER_ID, &factory).await.unwrap();

        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "reconcile must not start a second instance for a healthy plugin"
        );
    }

    #[tokio::test]
    async fn reconcile_starts_an_enabled_plugin_with_no_instance() {
        let (mgr, repo, _bc) = make_manager();
        seed_enabled_plugin(&repo, "telegram", "telegram");
        let (factory, calls) = make_counting_factory();

        mgr.reconcile_plugins(OWNER_ID, &factory).await.unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(mgr.is_plugin_running(OWNER_ID, "telegram"));
    }

    #[tokio::test]
    async fn reconcile_never_restarts_a_user_disabled_plugin() {
        let (mgr, repo, _bc) = make_manager();
        seed_enabled_plugin(&repo, "telegram", "telegram");
        repo.plugins.lock().unwrap()[0].enabled = false;
        let (factory, calls) = make_counting_factory();

        mgr.reconcile_plugins(OWNER_ID, &factory).await.unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(mgr.active_plugin_count(), 0);
    }

    #[tokio::test]
    async fn reconcile_replaces_a_terminally_errored_plugin() {
        let (mgr, repo, _bc) = make_manager();
        seed_enabled_plugin(&repo, "telegram", "telegram");
        let (factory, calls) = make_counting_factory();
        mgr.restore_plugins_with_policy(OWNER_ID, &factory, RestoreRetryPolicy::none())
            .await
            .unwrap();
        // Simulate the WS loop reporting a terminal failure.
        mgr.plugins.insert(
            ChannelManager::runtime_key(OWNER_ID, "telegram"),
            Box::new(MockPlugin::with_status(PluginType::Telegram, PluginStatus::Error)),
        );
        assert!(!mgr.is_plugin_running(OWNER_ID, "telegram"));

        mgr.reconcile_plugins(OWNER_ID, &factory).await.unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 2, "errored instance is replaced");
        assert!(mgr.is_plugin_running(OWNER_ID, "telegram"));
    }

    #[tokio::test]
    async fn errored_plugin_reports_not_connected() {
        let (mgr, repo, _bc) = make_manager();
        seed_enabled_plugin(&repo, "telegram", "telegram");
        mgr.plugins.insert(
            ChannelManager::runtime_key(OWNER_ID, "telegram"),
            Box::new(MockPlugin::with_status(PluginType::Telegram, PluginStatus::Error)),
        );

        let statuses = mgr.get_plugin_status(OWNER_ID).await.unwrap();
        assert_eq!(statuses.len(), 1);
        assert!(!statuses[0].connected, "a dead instance must not read as connected");
        assert_eq!(statuses[0].status.as_deref(), Some("error"));
    }

    #[tokio::test]
    async fn restore_retries_transient_start_failure_until_success() {
        let (mgr, repo, _bc) = make_manager();
        seed_enabled_plugin(&repo, "telegram", "telegram");
        // Fail the first two starts, then succeed on the third attempt.
        let (factory, calls) = make_flaky_start_factory(2);

        mgr.restore_plugins_with_policy(OWNER_ID, &factory, RestoreRetryPolicy::new(3, Duration::ZERO))
            .await
            .unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 3, "initial attempt + 2 retries");
        assert_eq!(mgr.active_plugin_count(), 1);
        assert!(mgr.is_plugin_running(OWNER_ID, "telegram"));
        let plugins = repo.get_plugins();
        assert_eq!(plugins[0].status.as_deref(), Some("running"));
    }

    #[tokio::test]
    async fn restore_exhausts_retries_and_marks_error() {
        let (mgr, repo, _bc) = make_manager();
        seed_enabled_plugin(&repo, "telegram", "telegram");
        // Always fail: attempt + 2 retries, then give up.
        let (factory, calls) = make_flaky_start_factory(usize::MAX);

        mgr.restore_plugins_with_policy(OWNER_ID, &factory, RestoreRetryPolicy::new(2, Duration::ZERO))
            .await
            .unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 3, "initial attempt + 2 retries");
        assert_eq!(mgr.active_plugin_count(), 0);
        assert!(!mgr.is_plugin_running(OWNER_ID, "telegram"));
        let plugins = repo.get_plugins();
        assert_eq!(plugins[0].status.as_deref(), Some("error"));
    }

    #[tokio::test]
    async fn restore_success_does_not_retry() {
        let (mgr, repo, _bc) = make_manager();
        seed_enabled_plugin(&repo, "telegram", "telegram");
        let (factory, calls) = make_counting_factory();

        // Default policy: a healthy plugin must be constructed exactly once.
        mgr.restore_plugins(OWNER_ID, &factory).await.unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(mgr.is_plugin_running(OWNER_ID, "telegram"));
    }

    #[tokio::test]
    async fn restore_skips_already_running_instance() {
        let (mgr, repo, _bc) = make_manager();
        seed_enabled_plugin(&repo, "telegram", "telegram");
        let (factory, calls) = make_counting_factory();

        mgr.restore_plugins(OWNER_ID, &factory).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(mgr.active_plugin_count(), 1);

        // A second restore (e.g. login-time trigger racing a manual enable)
        // must keep the running instance and not construct a new plugin.
        mgr.restore_plugins(OWNER_ID, &factory).await.unwrap();

        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "running plugin must not be constructed twice"
        );
        assert_eq!(mgr.active_plugin_count(), 1, "running instance must not be duplicated");
        assert!(mgr.is_plugin_running(OWNER_ID, "telegram"));
    }

    #[tokio::test]
    async fn restore_replaces_error_instance_after_stopping_it() {
        let (mgr, repo, _bc) = make_manager();
        seed_enabled_plugin(&repo, "telegram", "telegram");
        let (factory, calls) = make_counting_factory();

        mgr.restore_plugins(OWNER_ID, &factory).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Mark the running instance terminal-error: the next restore must stop
        // it and construct a fresh instance.
        let key = ChannelManager::runtime_key(OWNER_ID, "telegram");
        mgr.plugins.insert(
            key.clone(),
            Box::new(MockPlugin::with_status(PluginType::Telegram, PluginStatus::Error)),
        );
        mgr.restore_plugins(OWNER_ID, &factory).await.unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 2, "error instance must be rebuilt");
        assert_eq!(mgr.active_plugin_count(), 1);
        let status = mgr.plugins.get(&key).map(|plugin| plugin.status());
        assert_eq!(status, Some(PluginStatus::Running));
    }

    #[test]
    fn restore_retry_backoff_is_exponential() {
        let policy = RestoreRetryPolicy::new(3, Duration::from_secs(1));
        assert_eq!(policy.delay_before(0), Duration::from_secs(1));
        assert_eq!(policy.delay_before(1), Duration::from_secs(2));
        assert_eq!(policy.delay_before(2), Duration::from_secs(4));
    }

    // ── shutdown ───────────────────────────────────────────────────────

    #[tokio::test]
    async fn shutdown_stops_all_plugins() {
        let (mgr, _repo, _bc) = make_manager();
        let factory = make_factory();

        mgr.enable_plugin(OWNER_ID, "telegram", &make_test_config(), &factory)
            .await
            .unwrap();

        let lark_config = serde_json::json!({
            "credentials": {
                "appId": "cli_abc",
                "appSecret": "secret"
            }
        });
        mgr.enable_plugin(OWNER_ID, "lark", &lark_config, &factory)
            .await
            .unwrap();

        assert_eq!(mgr.active_plugin_count(), 2);

        mgr.shutdown().await;
        assert_eq!(mgr.active_plugin_count(), 0);
    }

    #[tokio::test]
    async fn shutdown_for_user_stops_only_matching_owner_plugins() {
        let (mgr, _repo, _bc) = make_manager();
        let factory = make_factory();

        mgr.enable_plugin(OWNER_ID, "telegram", &make_test_config(), &factory)
            .await
            .unwrap();
        mgr.enable_plugin("other-owner", "telegram", &make_test_config(), &factory)
            .await
            .unwrap();

        assert_eq!(mgr.shutdown_for_user(OWNER_ID).await, 1);
        assert_eq!(mgr.active_plugin_count(), 1);
        assert!(!mgr.is_plugin_running(OWNER_ID, "telegram"));
        assert!(mgr.is_plugin_running("other-owner", "telegram"));

        mgr.shutdown().await;
    }

    // ── send_message / edit_message ────────────────────────────────────

    #[tokio::test]
    async fn send_message_through_plugin() {
        let (mgr, _repo, _bc) = make_manager();
        let factory = make_factory();

        mgr.enable_plugin(OWNER_ID, "telegram", &make_test_config(), &factory)
            .await
            .unwrap();

        let msg_id = mgr
            .send_message(OWNER_ID, "telegram", "chat_1", make_test_outgoing())
            .await
            .unwrap();
        assert_eq!(msg_id, "mock_msg_id");
    }

    #[tokio::test]
    async fn send_message_plugin_not_found() {
        let (mgr, _repo, _bc) = make_manager();
        let err = mgr
            .send_message(OWNER_ID, "telegram", "chat_1", make_test_outgoing())
            .await
            .unwrap_err();
        assert!(matches!(err, ChannelError::PluginNotFound(_)));
    }

    #[tokio::test]
    async fn edit_message_through_plugin() {
        let (mgr, _repo, _bc) = make_manager();
        let factory = make_factory();

        mgr.enable_plugin(OWNER_ID, "telegram", &make_test_config(), &factory)
            .await
            .unwrap();

        mgr.edit_message(OWNER_ID, "telegram", "chat_1", "msg_1", make_test_outgoing())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn edit_message_plugin_not_found() {
        let (mgr, _repo, _bc) = make_manager();
        let err = mgr
            .edit_message(OWNER_ID, "telegram", "chat_1", "msg_1", make_test_outgoing())
            .await
            .unwrap_err();
        assert!(matches!(err, ChannelError::PluginNotFound(_)));
    }

    // ── helper methods ─────────────────────────────────────────────────

    #[test]
    fn runtime_key_keeps_owner_and_plugin_boundaries() {
        let first = ChannelRuntimeKey::new("owner:a", "plugin");
        let second = ChannelRuntimeKey::new("owner", "a:plugin");

        assert_ne!(first, second);
    }

    #[tokio::test]
    async fn active_plugin_count_tracks_correctly() {
        let (mgr, _repo, _bc) = make_manager();
        let factory = make_factory();

        assert_eq!(mgr.active_plugin_count(), 0);

        mgr.enable_plugin(OWNER_ID, "telegram", &make_test_config(), &factory)
            .await
            .unwrap();
        assert_eq!(mgr.active_plugin_count(), 1);

        mgr.disable_plugin(OWNER_ID, "telegram").await.unwrap();
        assert_eq!(mgr.active_plugin_count(), 0);
    }

    #[tokio::test]
    async fn is_plugin_running_false_for_missing() {
        let (mgr, _repo, _bc) = make_manager();
        assert!(!mgr.is_plugin_running(OWNER_ID, "nonexistent"));
    }

    #[test]
    fn default_plugin_names() {
        let (mgr, _repo, _bc) = make_manager();
        assert_eq!(mgr.default_plugin_name(PluginType::Telegram), "Telegram Bot");
        assert_eq!(mgr.default_plugin_name(PluginType::Lark), "Lark Bot");
        assert_eq!(mgr.default_plugin_name(PluginType::Dingtalk), "DingTalk Bot");
        assert_eq!(mgr.default_plugin_name(PluginType::Weixin), "WeChat Bot");
        assert_eq!(mgr.default_plugin_name(PluginType::Slack), "Slack Bot");
        assert_eq!(mgr.default_plugin_name(PluginType::Discord), "Discord Bot");
    }
}
