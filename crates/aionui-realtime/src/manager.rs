use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aionui_api_types::WebSocketMessage;
use dashmap::DashMap;
use serde_json::json;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::broadcaster::EventBroadcaster;
use crate::types::{
    BroadcastDropWarn, ClientInfo, ConnectionClose, ConnectionId, HEARTBEAT_INTERVAL, HEARTBEAT_TIMEOUT, RealtimeError,
    SessionCheck, SessionRevalidator, WebSocketCloseCode, WsOutbound,
};

/// Validates whether a JWT token is still valid.
/// Returns `true` if the token is valid, `false` if expired or revoked.
pub type TokenValidator = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// Manages active WebSocket connections, heartbeat detection,
/// and provides broadcast/unicast messaging.
pub struct WebSocketManager {
    connections: Arc<DashMap<ConnectionId, ClientInfo>>,
    next_id: AtomicU64,
    /// Set once the heartbeat loop has been started via
    /// [`Self::start_heartbeat_once`], so duplicate starts are rejected.
    heartbeat_started: AtomicBool,
    /// Set once the session re-validation loop has been started via
    /// [`Self::start_session_revalidation_once`].
    session_revalidation_started: AtomicBool,
}

impl WebSocketManager {
    pub fn new() -> Self {
        Self {
            connections: Arc::new(DashMap::new()),
            next_id: AtomicU64::new(1),
            heartbeat_started: AtomicBool::new(false),
            session_revalidation_started: AtomicBool::new(false),
        }
    }

    /// Register a new client connection and return its assigned ID.
    pub fn add_client(&self, token: String, tx: mpsc::Sender<WsOutbound>) -> ConnectionId {
        self.add_client_with_shutdown("system_default_user".to_owned(), token, tx)
            .0
    }

    /// Register a new authenticated client connection for an internal user ID.
    pub fn add_client_for_user(&self, user_id: String, token: String, tx: mpsc::Sender<WsOutbound>) -> ConnectionId {
        self.add_client_with_shutdown(user_id, token, tx).0
    }

    /// Register a new authenticated client connection and return the receiver
    /// that observes server-initiated close requests for it.
    ///
    /// The connection participates in the heartbeat loop (legacy/default
    /// behavior). WebSocket handler callers pass the client's opt-in flag via
    /// [`Self::add_client_with_heartbeat`].
    pub fn add_client_with_shutdown(
        &self,
        user_id: String,
        token: String,
        tx: mpsc::Sender<WsOutbound>,
    ) -> (ConnectionId, watch::Receiver<Option<ConnectionClose>>) {
        // Legacy registration: no send loop receives `ping_rx`; the keepalive
        // receiver inside ClientInfo keeps the ping watch open so the heartbeat
        // tick does not treat it as a dead send loop.
        let (id, close_rx, _ping_rx) = self.register_client(user_id, token, tx, true, true);
        (id, close_rx)
    }

    /// Register a new authenticated client connection with an explicit
    /// heartbeat participation flag.
    ///
    /// Returns the connection id, the close-request receiver and the
    /// out-of-band heartbeat ping receiver. The send loop must keep the ping
    /// receiver alive: the heartbeat tick treats a closed ping channel (no
    /// receiver left) as "send loop gone" and removes the connection.
    pub fn add_client_with_heartbeat(
        &self,
        user_id: String,
        token: String,
        tx: mpsc::Sender<WsOutbound>,
        heartbeat: bool,
    ) -> (
        ConnectionId,
        watch::Receiver<Option<ConnectionClose>>,
        watch::Receiver<Option<String>>,
    ) {
        self.register_client(user_id, token, tx, heartbeat, false)
    }

    fn register_client(
        &self,
        user_id: String,
        token: String,
        tx: mpsc::Sender<WsOutbound>,
        heartbeat: bool,
        legacy_keepalive: bool,
    ) -> (
        ConnectionId,
        watch::Receiver<Option<ConnectionClose>>,
        watch::Receiver<Option<String>>,
    ) {
        let id = ConnectionId(self.next_id.fetch_add(1, Ordering::Relaxed));
        let (close_tx, close_rx) = watch::channel::<Option<ConnectionClose>>(None);
        let (ping_tx, ping_rx) = watch::channel::<Option<String>>(None);
        let legacy_ping_keepalive = legacy_keepalive.then(|| ping_tx.subscribe());
        let info = ClientInfo {
            user_id,
            token,
            last_ping: Instant::now(),
            tx,
            close_tx,
            ping_tx,
            legacy_ping_keepalive,
            heartbeat,
            broadcast_drop: Mutex::new(BroadcastDropWarn::default()),
        };
        self.connections.insert(id, info);
        debug!(%id, heartbeat, "client added");
        (id, close_rx, ping_rx)
    }

    /// Force-close a connection: remove it from the manager and signal its
    /// send loop to write a Close frame and tear down the socket.
    ///
    /// Idempotent: returns `true` only for the call that removed the
    /// connection; later calls return `false`.
    pub fn close_client(&self, conn_id: ConnectionId, code: WebSocketCloseCode, reason: impl Into<String>) -> bool {
        let Some((_, client)) = self.connections.remove(&conn_id) else {
            return false;
        };
        let close = ConnectionClose {
            code,
            reason: reason.into(),
        };
        debug!(%conn_id, ?code, "client close requested");
        client.close_tx.send_replace(Some(close));
        true
    }

    /// Remove a client connection by ID without signalling its socket.
    ///
    /// For transport-ended cleanup only: dropping the outbound sender closes
    /// the channel, so the send loop still exits and emits a fallback Close.
    /// Server-initiated disconnects must use [`Self::close_client`] so the
    /// peer receives the intended close code/reason.
    pub fn remove_client(&self, conn_id: ConnectionId) {
        if self.connections.remove(&conn_id).is_some() {
            debug!(%conn_id, "client removed");
        }
    }

    /// Snapshot of the connection IDs authenticated as `user_id`
    /// (diagnostics / tests).
    pub fn connection_ids_for_user(&self, user_id: &str) -> Vec<ConnectionId> {
        self.connections
            .iter()
            .filter(|entry| entry.value().user_id == user_id)
            .map(|entry| *entry.key())
            .collect()
    }

    /// Update the last heartbeat timestamp for a connection.
    pub fn update_last_ping(&self, conn_id: ConnectionId) {
        if let Some(mut client) = self.connections.get_mut(&conn_id) {
            client.last_ping = Instant::now();
        }
    }

    /// Returns the number of active connections.
    pub fn client_count(&self) -> usize {
        self.connections.len()
    }

    /// Returns the number of active connections authenticated as `user_id`.
    pub fn client_count_for_user(&self, user_id: &str) -> usize {
        self.connections
            .iter()
            .filter(|entry| entry.value().user_id == user_id)
            .count()
    }

    /// Test seam: remaining capacity of the connection's business outbound
    /// queue (`Some(0)` means saturated). Returns `None` for unknown
    /// connections. (p1634 C)
    #[cfg(test)]
    pub(crate) fn outbound_capacity(&self, conn_id: ConnectionId) -> Option<usize> {
        self.connections.get(&conn_id).map(|client| client.tx.capacity())
    }

    /// Test seam: whether the connection's out-of-band ping watch currently
    /// holds a queued ping. Returns `false` for unknown connections. (p1699 C2)
    #[cfg(test)]
    pub(crate) fn ping_pending(&self, conn_id: ConnectionId) -> bool {
        self.connections
            .get(&conn_id)
            .is_some_and(|client| client.ping_tx.borrow().is_some())
    }

    /// Close and remove every active connection authenticated as `user_id`.
    ///
    /// Returns the number of connections removed. Connections with room in
    /// their outbound queue receive the `REALTIME_AUTH_EXPIRED` event followed
    /// by a 1008 close; a saturated queue gets a bare 1008 close signal so the
    /// connection is still really closed.
    pub fn disconnect_user(&self, user_id: &str, reason: &str) -> usize {
        let mut to_remove = Vec::new();
        let mut to_close = Vec::new();

        for entry in self.connections.iter() {
            let conn_id = *entry.key();
            let client = entry.value();
            if client.user_id != user_id {
                continue;
            }

            let outbound = terminal_realtime_error(
                conn_id,
                RealtimeError::AuthExpired,
                WebSocketCloseCode::PolicyViolation,
                reason,
            );
            match client.tx.try_send(outbound) {
                Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => {
                    to_remove.push(conn_id);
                }
                Err(mpsc::error::TrySendError::Full(_)) => {
                    warn!(
                        %conn_id,
                        user_id = %user_id,
                        code = RealtimeError::Backpressure.code(),
                        "outbound channel full, user disconnect close dropped"
                    );
                    to_close.push((
                        conn_id,
                        ConnectionClose {
                            code: WebSocketCloseCode::PolicyViolation,
                            reason: reason.to_owned(),
                        },
                    ));
                }
            }
        }

        let removed_close = to_close.len();
        for conn_id in &to_remove {
            self.remove_client(*conn_id);
        }
        for (conn_id, close) in to_close {
            self.close_client(conn_id, close.code, close.reason);
        }

        let removed = to_remove.len() + removed_close;
        if removed > 0 {
            info!(user_id = %user_id, removed, "websocket user connections disconnected");
        }
        removed
    }

    /// Send a message to all connected clients.
    ///
    /// Uses `try_send` for backpressure. A saturated channel cannot reliably
    /// receive an additional `REALTIME_BACKPRESSURE` event on the same path, so
    /// broadcast backpressure is logged and the connection is left alive.
    /// Closed channels trigger client removal.
    pub fn broadcast_all(&self, msg: WebSocketMessage<serde_json::Value>) {
        let text = match serde_json::to_string(&msg) {
            Ok(t) => t,
            Err(e) => {
                warn!(error = %e, "failed to serialize broadcast message");
                return;
            }
        };

        let mut disconnected = Vec::new();
        let mut pending_logs = Vec::new();
        for entry in self.connections.iter() {
            let conn_id = *entry.key();
            match entry.value().tx.try_send(WsOutbound::Text(text.clone())) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => {
                    let now = Instant::now();
                    let mut state = entry
                        .value()
                        .broadcast_drop
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    let summaries = state.all.record(now, &msg.name);
                    drop(state);
                    pending_logs.extend(summaries.into_iter().map(|summary| (conn_id, summary)));
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    disconnected.push(conn_id);
                }
            }
        }

        // Log outside the DashMap loop and without holding the per-connection
        // state lock: at most two WARNs per connection per 1s window.
        for (conn_id, summary) in pending_logs {
            warn!(
                %conn_id,
                event_name = %summary.event_name,
                dropped_count = summary.dropped_count,
                window_ms = summary.window_ms,
                event_counts = %summary.event_counts,
                code = RealtimeError::Backpressure.code(),
                "outbound channel full, broadcast message dropped"
            );
        }

        for conn_id in disconnected {
            self.remove_client(conn_id);
        }
    }

    /// Send a message to all connections authenticated as `user_id`.
    pub fn broadcast_to_user(&self, user_id: &str, msg: WebSocketMessage<serde_json::Value>) {
        let text = match serde_json::to_string(&msg) {
            Ok(t) => t,
            Err(e) => {
                warn!(user_id = %user_id, error = %e, "failed to serialize user broadcast message");
                return;
            }
        };

        let mut disconnected = Vec::new();
        let mut pending_logs = Vec::new();
        for entry in self.connections.iter() {
            let conn_id = *entry.key();
            let client = entry.value();
            if client.user_id != user_id {
                continue;
            }

            match client.tx.try_send(WsOutbound::Text(text.clone())) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => {
                    let now = Instant::now();
                    let mut state = client
                        .broadcast_drop
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    let summaries = state.to_user.record(now, &msg.name);
                    drop(state);
                    pending_logs.extend(summaries.into_iter().map(|summary| (conn_id, summary)));
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    disconnected.push(conn_id);
                }
            }
        }

        // Log outside the DashMap loop and without holding the per-connection
        // state lock: at most two WARNs per connection per 1s window.
        for (conn_id, summary) in pending_logs {
            warn!(
                %conn_id,
                user_id = %user_id,
                event_name = %summary.event_name,
                dropped_count = summary.dropped_count,
                window_ms = summary.window_ms,
                event_counts = %summary.event_counts,
                code = RealtimeError::Backpressure.code(),
                "outbound channel full, user broadcast message dropped"
            );
        }

        for conn_id in disconnected {
            self.remove_client(conn_id);
        }
    }

    /// Send a message to a specific connection.
    pub fn send_to(&self, conn_id: ConnectionId, msg: WebSocketMessage<serde_json::Value>) {
        let text = match serde_json::to_string(&msg) {
            Ok(t) => t,
            Err(e) => {
                warn!(
                    %conn_id, error = %e,
                    "failed to serialize unicast message"
                );
                return;
            }
        };

        self.send_raw_to(conn_id, WsOutbound::Text(text));
    }

    /// Strict scoped delivery for **ordered** streams: on backpressure the
    /// connection is closed rather than the frame dropped.
    ///
    /// For a feed whose consumer applies frames in arrival order with no
    /// gap/version detection (the fs monitor protocol), silently dropping one
    /// frame on a full channel desyncs the client with no way to notice or
    /// recover. So a `Full` (or `Closed`) channel force-closes the connection
    /// with 1013 `TryAgainLater` — the send loop emits the Close frame and the
    /// handler tears the socket down, so the client reconnects and re-declares
    /// its subscriptions, restoring consistency. Unlike [`Self::send_to`],
    /// which keeps the connection alive and logs the drop (fine for the
    /// fire-and-forget broadcast path, not for an ordered stream).
    pub fn send_to_or_disconnect(&self, conn_id: ConnectionId, msg: WebSocketMessage<serde_json::Value>) {
        let text = match serde_json::to_string(&msg) {
            Ok(t) => t,
            Err(e) => {
                warn!(%conn_id, error = %e, "failed to serialize ordered unicast message");
                return;
            }
        };

        // Determine the outcome without holding the map guard across removal.
        let drop_connection = match self.connections.get(&conn_id) {
            Some(client) => matches!(
                client.tx.try_send(WsOutbound::Text(text)),
                Err(mpsc::error::TrySendError::Full(_)) | Err(mpsc::error::TrySendError::Closed(_))
            ),
            None => false,
        };
        if drop_connection {
            warn!(
                %conn_id,
                code = RealtimeError::Backpressure.code(),
                "ordered stream backpressure, closing connection to force resync"
            );
            self.close_client(
                conn_id,
                WebSocketCloseCode::TryAgainLater,
                "ordered stream backpressure",
            );
        }
    }

    /// Send a raw outbound message to a specific connection.
    ///
    /// Used for non-`WebSocketMessage` payloads (e.g. error responses). A full
    /// channel cannot receive a send-failure event through the same queue, so
    /// backpressure is logged as the downgrade path.
    pub fn send_raw_to(&self, conn_id: ConnectionId, outbound: WsOutbound) {
        if let Some(client) = self.connections.get(&conn_id) {
            match client.tx.try_send(outbound) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => {
                    warn!(
                        %conn_id,
                        code = RealtimeError::SendFailed.code(),
                        "outbound channel full, raw message dropped"
                    );
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    drop(client);
                    self.remove_client(conn_id);
                }
            }
        }
    }

    /// Start the heartbeat check loop.
    ///
    /// Every `HEARTBEAT_INTERVAL` (30s), iterates all connections:
    /// 1. Timeout check — closes connections with no pong for `HEARTBEAT_TIMEOUT`
    /// 2. Token expiry — validates token and sends `realtime.error` if invalid
    /// 3. Sends a `ping` message with current timestamp
    ///
    /// Returns a `JoinHandle` — abort it to stop the heartbeat loop.
    pub fn start_heartbeat(&self, token_validator: TokenValidator) -> JoinHandle<()> {
        let connections = Arc::clone(&self.connections);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(HEARTBEAT_INTERVAL);
            loop {
                interval.tick().await;
                heartbeat_tick(&connections, &token_validator);
            }
        })
    }

    /// Run one periodic session re-validation pass over the current connections.
    ///
    /// Returns the number of connections closed. Used by the periodic loop and
    /// by tests to drive a single tick deterministically.
    pub async fn revalidate_sessions_once(&self, revalidator: &SessionRevalidator) -> usize {
        revalidate_tick(&self.connections, revalidator).await
    }

    /// Start the periodic session re-validation loop at most once per manager.
    ///
    /// Unlike the heartbeat loop this is independent of the `?heartbeat=1`
    /// opt-in and the heartbeat kill switch; callers only invoke it for
    /// authenticated (non-local) modes.
    pub fn start_session_revalidation_once(
        &self,
        revalidator: SessionRevalidator,
        interval: Duration,
    ) -> Option<JoinHandle<()>> {
        if self.session_revalidation_started.swap(true, Ordering::SeqCst) {
            warn!("realtime session revalidation loop already started; ignoring duplicate start");
            return None;
        }
        info!(
            interval_ms = interval.as_millis() as u64,
            "realtime session revalidation started"
        );
        let connections = Arc::clone(&self.connections);
        Some(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                revalidate_tick(&connections, &revalidator).await;
            }
        }))
    }

    /// Start the heartbeat loop at most once per manager.
    ///
    /// Returns `Some(handle)` on the first call; later calls log a warning and
    /// return `None` so repeated router assembly cannot spawn duplicate ticks.
    pub fn start_heartbeat_once(&self, token_validator: TokenValidator) -> Option<JoinHandle<()>> {
        if self.heartbeat_started.swap(true, Ordering::SeqCst) {
            warn!("realtime heartbeat loop already started; ignoring duplicate start");
            return None;
        }
        info!("realtime heartbeat started");
        Some(self.start_heartbeat(token_validator))
    }
}

impl Default for WebSocketManager {
    fn default() -> Self {
        Self::new()
    }
}

impl EventBroadcaster for WebSocketManager {
    fn broadcast(&self, event: WebSocketMessage<serde_json::Value>) {
        let Some(user_id) = event
            .data
            .get("user_id")
            .and_then(|value| value.as_str())
            .map(str::to_owned)
        else {
            warn!(
                event_name = %event.name,
                "dropping websocket manager event without user_id"
            );
            return;
        };
        self.broadcast_to_user(&user_id, event);
    }
}

/// Single heartbeat tick: check timeouts, token validity, send pings.
fn heartbeat_tick(connections: &DashMap<ConnectionId, ClientInfo>, token_validator: &TokenValidator) {
    heartbeat_tick_at(connections, token_validator, Instant::now());
}

/// [`heartbeat_tick`] at an explicit observation time. Tests advance `now` by
/// addition instead of subtracting the timeout from `Instant::now()`, which
/// underflows on freshly booted hosts.
fn heartbeat_tick_at(connections: &DashMap<ConnectionId, ClientInfo>, token_validator: &TokenValidator, now: Instant) {
    let mut to_remove = Vec::new();
    let mut to_close = Vec::new();

    for entry in connections.iter() {
        let conn_id = *entry.key();
        let client = entry.value();

        // Connections that did not opt in to heartbeat (`?heartbeat=1`) are
        // skipped completely — no ping, no timeout, no token check — so old
        // clients keep the exact previous behavior.
        if !client.heartbeat {
            continue;
        }

        // 1. Heartbeat timeout — 1013 (retryable, never the auth-refresh path).
        if now.duration_since(client.last_ping) > HEARTBEAT_TIMEOUT {
            info!(%conn_id, "heartbeat timeout, closing connection");
            let outbound = terminal_realtime_error(
                conn_id,
                RealtimeError::HeartbeatTimeout,
                WebSocketCloseCode::TryAgainLater,
                "heartbeat timeout",
            );
            match client.tx.try_send(outbound) {
                Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => {
                    to_remove.push(conn_id);
                }
                Err(mpsc::error::TrySendError::Full(_)) => {
                    warn!(
                        %conn_id,
                        code = RealtimeError::Backpressure.code(),
                        "outbound channel full, terminal heartbeat close dropped"
                    );
                    to_close.push((
                        conn_id,
                        ConnectionClose {
                            code: WebSocketCloseCode::TryAgainLater,
                            reason: "heartbeat timeout".to_owned(),
                        },
                    ));
                }
            }
            continue;
        }

        // 2. Token expiry — 1008 (auth semantics).
        if !token_validator(&client.token) {
            info!(%conn_id, "token expired, closing connection");
            let outbound = terminal_realtime_error(
                conn_id,
                RealtimeError::AuthExpired,
                WebSocketCloseCode::PolicyViolation,
                "token expired",
            );

            match client.tx.try_send(outbound) {
                Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => {
                    to_remove.push(conn_id);
                }
                Err(mpsc::error::TrySendError::Full(_)) => {
                    warn!(
                        %conn_id,
                        code = RealtimeError::Backpressure.code(),
                        "outbound channel full, terminal auth close dropped"
                    );
                    to_close.push((
                        conn_id,
                        ConnectionClose {
                            code: WebSocketCloseCode::PolicyViolation,
                            reason: "token expired".to_owned(),
                        },
                    ));
                }
            }
            continue;
        }

        // 3. Queue the heartbeat ping out-of-band (BUG-219).
        //
        // The ping no longer shares the bounded business queue: a full
        // broadcast queue used to drop it, the client never answered, and the
        // timeout check killed a live but slow connection. `send_replace` on the
        // per-connection watch slot never fails and keeps only the newest ping;
        // the send loop drains it ahead of business frames. A closed ping watch
        // (receiver dropped with the send loop) keeps the old "Closed" cleanup.
        if client.ping_tx.is_closed() || client.tx.is_closed() {
            // No send loop remains: either the ping watch has no receiver or
            // the business queue's receiver was dropped. This keeps the old
            // `try_send` -> `Closed` cleanup semantics.
            to_remove.push(conn_id);
            continue;
        }
        let duration = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
        let timestamp = duration.as_secs() * 1000 + u64::from(duration.subsec_millis());

        let ping = WebSocketMessage::new("ping", json!({"timestamp": timestamp}));
        if let Ok(text) = serde_json::to_string(&ping) {
            client.ping_tx.send_replace(Some(text));
        }
    }

    for conn_id in to_remove {
        connections.remove(&conn_id);
        debug!(%conn_id, "connection removed by heartbeat");
    }
    for (conn_id, close) in to_close {
        if let Some((_, client)) = connections.remove(&conn_id) {
            client.close_tx.send_replace(Some(close));
            debug!(%conn_id, "connection close requested by heartbeat");
        }
    }
}

/// One session re-validation pass over a snapshot of the current connections.
///
/// Connections are snapshotted without holding DashMap guards across awaits;
/// concurrent connect/disconnect is tolerated (the terminal close is
/// idempotent: only the call that removes the entry acts). Distinct tokens are
/// checked once per pass — WebUI opens two `/ws` connections with the same
/// access token.
async fn revalidate_tick(connections: &DashMap<ConnectionId, ClientInfo>, revalidator: &SessionRevalidator) -> usize {
    let snapshot: Vec<(ConnectionId, String, String)> = connections
        .iter()
        .map(|entry| (*entry.key(), entry.value().user_id.clone(), entry.value().token.clone()))
        .collect();

    let mut cache: HashMap<String, SessionCheck> = HashMap::new();
    let mut closed = 0usize;

    for (conn_id, user_id, token) in snapshot {
        let check = match cache.get(&token) {
            Some(check) => *check,
            None => {
                let check = revalidator(token.clone()).await;
                cache.insert(token, check);
                check
            }
        };
        match check {
            SessionCheck::Valid => {}
            SessionCheck::Unavailable => {
                tracing::warn!(
                    %conn_id,
                    user_id = %user_id,
                    "session revalidation unavailable; retrying next interval"
                );
            }
            SessionCheck::Invalid => {
                tracing::info!(
                    %conn_id,
                    user_id = %user_id,
                    reason = "session revoked",
                    "websocket session revalidation closed connection"
                );
                terminate_session_connection(connections, conn_id, "session revoked");
                closed += 1;
            }
        }
    }
    closed
}

/// Close one connection as a revoked session: enqueue the terminal
/// `REALTIME_AUTH_EXPIRED` event + 1008 close (same shape as `disconnect_user`),
/// removing it from the map. A saturated outbound queue falls back to a bare
/// 1008 close signal so the socket is still really closed.
fn terminate_session_connection(connections: &DashMap<ConnectionId, ClientInfo>, conn_id: ConnectionId, reason: &str) {
    let Some((_, client)) = connections.remove(&conn_id) else {
        return;
    };
    let outbound = terminal_realtime_error(
        conn_id,
        RealtimeError::AuthExpired,
        WebSocketCloseCode::PolicyViolation,
        reason,
    );
    match client.tx.try_send(outbound) {
        Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => {}
        Err(mpsc::error::TrySendError::Full(_)) => {
            warn!(
                %conn_id,
                code = RealtimeError::Backpressure.code(),
                "outbound channel full, session revalidation close dropped"
            );
            let _ = client.close_tx.send_replace(Some(ConnectionClose {
                code: WebSocketCloseCode::PolicyViolation,
                reason: reason.to_owned(),
            }));
        }
    }
}

fn terminal_realtime_error(
    conn_id: ConnectionId,
    error: RealtimeError,
    close_code: WebSocketCloseCode,
    reason: &str,
) -> WsOutbound {
    match serde_json::to_string(&error.into_event()) {
        Ok(text) => WsOutbound::TextThenClose(text, close_code, reason.into()),
        Err(e) => {
            warn!(%conn_id, error = %e, code = error.code(), "failed to serialize terminal realtime error");
            WsOutbound::Close(close_code, reason.into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{BROADCAST_DROP_WARN_WINDOW, DropWarnState, DropWarnSummary, PER_CONNECTION_BUFFER};

    fn always_valid() -> TokenValidator {
        Arc::new(|_| true)
    }

    fn always_expired() -> TokenValidator {
        Arc::new(|_| false)
    }

    fn new_client_tx() -> (mpsc::Sender<WsOutbound>, mpsc::Receiver<WsOutbound>) {
        mpsc::channel(PER_CONNECTION_BUFFER)
    }

    fn client_info_with_heartbeat(
        user_id: &str,
        token: &str,
        last_ping: Instant,
        tx: mpsc::Sender<WsOutbound>,
        heartbeat: bool,
    ) -> (ClientInfo, watch::Receiver<Option<ConnectionClose>>) {
        let (close_tx, close_rx) = watch::channel(None);
        let (ping_tx, _ping_rx) = watch::channel(None);
        // Direct-ClientInfo helpers have no send loop, so keep the ping watch
        // open the same way legacy manager registrations do.
        let legacy_ping_keepalive = Some(ping_tx.subscribe());
        (
            ClientInfo {
                user_id: user_id.into(),
                token: token.into(),
                last_ping,
                tx,
                close_tx,
                ping_tx,
                legacy_ping_keepalive,
                heartbeat,
                broadcast_drop: Mutex::new(BroadcastDropWarn::default()),
            },
            close_rx,
        )
    }

    fn client_info_with_ping(
        user_id: &str,
        token: &str,
        last_ping: Instant,
        tx: mpsc::Sender<WsOutbound>,
    ) -> (
        ClientInfo,
        watch::Receiver<Option<ConnectionClose>>,
        watch::Receiver<Option<String>>,
    ) {
        let (close_tx, close_rx) = watch::channel(None);
        let (ping_tx, ping_rx) = watch::channel(None);
        (
            ClientInfo {
                user_id: user_id.into(),
                token: token.into(),
                last_ping,
                tx,
                close_tx,
                ping_tx,
                legacy_ping_keepalive: None,
                heartbeat: true,
                broadcast_drop: Mutex::new(BroadcastDropWarn::default()),
            },
            close_rx,
            ping_rx,
        )
    }

    fn client_info(
        user_id: &str,
        token: &str,
        last_ping: Instant,
        tx: mpsc::Sender<WsOutbound>,
    ) -> (ClientInfo, watch::Receiver<Option<ConnectionClose>>) {
        client_info_with_heartbeat(user_id, token, last_ping, tx, true)
    }

    fn assert_realtime_auth_expired(text: &str) {
        let parsed: serde_json::Value = serde_json::from_str(text).unwrap();
        assert_eq!(parsed["name"], "realtime.error");
        assert_eq!(parsed["data"]["code"], "REALTIME_AUTH_EXPIRED");
        assert!(parsed["data"]["message"].is_string());
        assert_eq!(parsed["data"]["recoverable"], false);
        assert!(parsed["data"]["details"].is_object());
    }

    fn assert_realtime_heartbeat_timeout(text: &str) {
        let parsed: serde_json::Value = serde_json::from_str(text).unwrap();
        assert_eq!(parsed["name"], "realtime.error");
        assert_eq!(parsed["data"]["code"], "REALTIME_HEARTBEAT_TIMEOUT");
        assert!(parsed["data"]["message"].is_string());
        assert_eq!(parsed["data"]["recoverable"], false);
        assert!(parsed["data"]["details"].is_object());
    }

    #[test]
    fn add_client_assigns_sequential_ids() {
        let mgr = WebSocketManager::new();
        let (tx1, _rx1) = new_client_tx();
        let (tx2, _rx2) = new_client_tx();

        let id1 = mgr.add_client("token-a".into(), tx1);
        let id2 = mgr.add_client("token-b".into(), tx2);

        assert_eq!(id1, ConnectionId(1));
        assert_eq!(id2, ConnectionId(2));
        assert_eq!(mgr.client_count(), 2);
    }

    #[test]
    fn remove_client_decrements_count() {
        let mgr = WebSocketManager::new();
        let (tx, _rx) = new_client_tx();
        let id = mgr.add_client("token".into(), tx);

        assert_eq!(mgr.client_count(), 1);
        mgr.remove_client(id);
        assert_eq!(mgr.client_count(), 0);
    }

    #[test]
    fn remove_nonexistent_client_is_noop() {
        let mgr = WebSocketManager::new();
        mgr.remove_client(ConnectionId(999));
        assert_eq!(mgr.client_count(), 0);
    }

    #[test]
    fn update_last_ping_refreshes_timestamp() {
        let mgr = WebSocketManager::new();
        let (tx, _rx) = new_client_tx();
        let id = mgr.add_client("token".into(), tx);

        let before = mgr.connections.get(&id).map(|c| c.last_ping).unwrap();

        // Small busy-wait to ensure time advances
        std::thread::sleep(std::time::Duration::from_millis(5));

        mgr.update_last_ping(id);

        let after = mgr.connections.get(&id).map(|c| c.last_ping).unwrap();

        assert!(after > before);
    }

    #[test]
    fn update_last_ping_nonexistent_is_noop() {
        let mgr = WebSocketManager::new();
        mgr.update_last_ping(ConnectionId(999));
    }

    #[test]
    fn broadcast_all_delivers_to_all() {
        let mgr = WebSocketManager::new();
        let (tx1, mut rx1) = new_client_tx();
        let (tx2, mut rx2) = new_client_tx();

        mgr.add_client("t1".into(), tx1);
        mgr.add_client("t2".into(), tx2);

        let event = WebSocketMessage::new("test-event", json!({"key": "val"}));
        mgr.broadcast_all(event);

        let msg1 = rx1.try_recv().unwrap();
        let msg2 = rx2.try_recv().unwrap();

        match (&msg1, &msg2) {
            (WsOutbound::Text(t1), WsOutbound::Text(t2)) => {
                assert_eq!(t1, t2);
                assert!(t1.contains("test-event"));
            }
            _ => panic!("expected Text messages"),
        }
    }

    #[test]
    fn broadcast_to_user_delivers_only_matching_connections() {
        let mgr = WebSocketManager::new();
        let (tx1, mut rx1) = new_client_tx();
        let (tx2, mut rx2) = new_client_tx();
        let (tx3, mut rx3) = new_client_tx();

        mgr.add_client_for_user("user-a".into(), "t1".into(), tx1);
        mgr.add_client_for_user("user-b".into(), "t2".into(), tx2);
        mgr.add_client_for_user("user-a".into(), "t3".into(), tx3);

        assert_eq!(mgr.client_count_for_user("user-a"), 2);
        assert_eq!(mgr.client_count_for_user("user-b"), 1);

        let event = WebSocketMessage::new("scoped-event", json!({"user_id": "user-a"}));
        mgr.broadcast_to_user("user-a", event);

        assert!(rx1.try_recv().is_ok());
        assert!(rx2.try_recv().is_err());
        assert!(rx3.try_recv().is_ok());
    }

    #[test]
    fn disconnect_user_closes_and_removes_only_matching_connections() {
        let mgr = WebSocketManager::new();
        let (tx1, mut rx1) = new_client_tx();
        let (tx2, mut rx2) = new_client_tx();
        let (tx3, mut rx3) = new_client_tx();

        mgr.add_client_for_user("user-a".into(), "t1".into(), tx1);
        mgr.add_client_for_user("user-b".into(), "t2".into(), tx2);
        mgr.add_client_for_user("user-a".into(), "t3".into(), tx3);

        let removed = mgr.disconnect_user("user-a", "session revoked");

        assert_eq!(removed, 2);
        assert_eq!(mgr.client_count_for_user("user-a"), 0);
        assert_eq!(mgr.client_count_for_user("user-b"), 1);
        for msg in [rx1.try_recv().unwrap(), rx3.try_recv().unwrap()] {
            match msg {
                WsOutbound::TextThenClose(text, code, reason) => {
                    assert_realtime_auth_expired(&text);
                    assert_eq!(code, WebSocketCloseCode::PolicyViolation);
                    assert_eq!(reason, "session revoked");
                }
                other => panic!("expected terminal auth close, got {other:?}"),
            }
        }
        assert!(rx2.try_recv().is_err());
    }

    #[test]
    fn disconnect_user_removes_matching_connections_when_queue_is_full() {
        let mgr = WebSocketManager::new();
        let (tx, mut rx) = mpsc::channel(1);
        tx.try_send(WsOutbound::Text("queued".into())).unwrap();
        let (_id, close_rx) = mgr.add_client_with_shutdown("user-a".into(), "token".into(), tx);

        let removed = mgr.disconnect_user("user-a", "session revoked");

        assert_eq!(removed, 1);
        assert_eq!(mgr.client_count(), 0);
        let close = close_rx
            .borrow()
            .clone()
            .expect("full queue must still get a close signal");
        assert_eq!(close.code, WebSocketCloseCode::PolicyViolation);
        assert_eq!(close.reason, "session revoked");
        assert_eq!(rx.try_recv().unwrap(), WsOutbound::Text("queued".into()));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn broadcast_all_removes_closed_channels() {
        let mgr = WebSocketManager::new();
        let (tx1, rx1) = new_client_tx();
        let (tx2, _rx2) = new_client_tx();

        mgr.add_client("t1".into(), tx1);
        mgr.add_client("t2".into(), tx2);

        // Drop rx1 to close the channel
        drop(rx1);

        let event = WebSocketMessage::new("test", json!(null));
        mgr.broadcast_all(event);

        // Client 1 should be removed
        assert_eq!(mgr.client_count(), 1);
    }

    #[test]
    fn broadcast_all_handles_full_channel() {
        let mgr = WebSocketManager::new();
        // Use a channel with capacity 1
        let (tx, _rx) = mpsc::channel(1);
        mgr.add_client("tok".into(), tx);

        // Fill the channel
        mgr.broadcast_all(WebSocketMessage::new("e1", json!(null)));
        // This should warn but not remove the client
        mgr.broadcast_all(WebSocketMessage::new("e2", json!(null)));

        assert_eq!(mgr.client_count(), 1);
    }

    #[test]
    fn send_to_delivers_to_target_only() {
        let mgr = WebSocketManager::new();
        let (tx1, mut rx1) = new_client_tx();
        let (tx2, mut rx2) = new_client_tx();

        let id1 = mgr.add_client("t1".into(), tx1);
        mgr.add_client("t2".into(), tx2);

        let msg = WebSocketMessage::new("unicast", json!({"for": "id1"}));
        mgr.send_to(id1, msg);

        assert!(rx1.try_recv().is_ok());
        assert!(rx2.try_recv().is_err());
    }

    #[test]
    fn send_to_nonexistent_is_noop() {
        let mgr = WebSocketManager::new();
        let msg = WebSocketMessage::new("ghost", json!(null));
        mgr.send_to(ConnectionId(999), msg);
    }

    #[test]
    fn send_to_removes_closed_channel() {
        let mgr = WebSocketManager::new();
        let (tx, rx) = new_client_tx();
        let id = mgr.add_client("tok".into(), tx);
        drop(rx);

        mgr.send_to(id, WebSocketMessage::new("test", json!(null)));
        assert_eq!(mgr.client_count(), 0);
    }

    #[test]
    fn send_to_or_disconnect_delivers_when_capacity_available() {
        let mgr = WebSocketManager::new();
        let (tx, mut rx) = new_client_tx();
        let (id, close_rx) = mgr.add_client_with_shutdown("system_default_user".into(), "tok".into(), tx);

        mgr.send_to_or_disconnect(id, WebSocketMessage::new("fs", json!({"ok": true})));

        assert!(rx.try_recv().is_ok(), "frame delivered");
        assert_eq!(mgr.client_count(), 1, "connection kept when it fits");
        assert!(close_rx.borrow().is_none(), "no close requested when the frame fits");
    }

    #[test]
    fn send_to_or_disconnect_closes_connection_on_full() {
        let mgr = WebSocketManager::new();
        // Capacity 1 so the second send saturates the channel.
        let (tx, _rx) = mpsc::channel(1);
        let (id, close_rx) = mgr.add_client_with_shutdown("system_default_user".into(), "tok".into(), tx);

        mgr.send_to_or_disconnect(id, WebSocketMessage::new("fs", json!({})));
        assert_eq!(mgr.client_count(), 1, "first send fills the buffer, connection alive");
        assert!(close_rx.borrow().is_none());

        // Second send hits a full channel → backpressure close (no silent drop).
        mgr.send_to_or_disconnect(id, WebSocketMessage::new("fs", json!({})));
        assert_eq!(
            mgr.client_count(),
            0,
            "ordered-stream backpressure closes the connection"
        );
        let close = close_rx.borrow().clone().expect("backpressure must signal a close");
        assert_eq!(close.code, WebSocketCloseCode::TryAgainLater);
        assert_eq!(close.reason, "ordered stream backpressure");
    }

    #[test]
    fn send_to_or_disconnect_removes_on_closed() {
        let mgr = WebSocketManager::new();
        let (tx, rx) = new_client_tx();
        let (id, close_rx) = mgr.add_client_with_shutdown("system_default_user".into(), "tok".into(), tx);
        drop(rx);

        mgr.send_to_or_disconnect(id, WebSocketMessage::new("fs", json!({})));
        assert_eq!(mgr.client_count(), 0);
        let close = close_rx
            .borrow()
            .clone()
            .expect("closed channel must still signal a close");
        assert_eq!(close.code, WebSocketCloseCode::TryAgainLater);
    }

    #[test]
    fn heartbeat_tick_sends_ping_to_healthy_connection() {
        let connections = Arc::new(DashMap::new());
        let (tx, mut rx) = new_client_tx();

        let (info, _close_rx, mut ping_rx) = client_info_with_ping("user-a", "valid", Instant::now(), tx);
        connections.insert(ConnectionId(1), info);

        heartbeat_tick(&connections, &always_valid());

        // Should still be connected
        assert_eq!(connections.len(), 1);
        assert!(
            rx.try_recv().is_err(),
            "ping must not enter the bounded business queue (BUG-219)"
        );

        // Should have queued a ping on the out-of-band watch slot
        let text = ping_rx.borrow_and_update().clone().expect("ping queued out-of-band");
        let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed["name"], "ping");
        assert!(parsed["data"]["timestamp"].is_u64());
    }

    #[test]
    fn heartbeat_tick_removes_timed_out_connection() {
        let connections = Arc::new(DashMap::new());
        let (tx, mut rx) = new_client_tx();

        // Advance the tick clock past the timeout (don't subtract from now).
        let base = Instant::now();
        let (info, _close_rx) = client_info("user-a", "valid", base, tx);
        connections.insert(ConnectionId(1), info);

        let tick_now = base + HEARTBEAT_TIMEOUT * 2 + Duration::from_secs(1);
        heartbeat_tick_at(&connections, &always_valid(), tick_now);

        // Connection should be removed
        assert_eq!(connections.len(), 0);

        // Should have received realtime heartbeat-timeout event and close as one terminal outbound.
        let msg = rx.try_recv().unwrap();
        match msg {
            WsOutbound::TextThenClose(text, code, reason) => {
                assert_realtime_heartbeat_timeout(&text);
                assert_eq!(code, WebSocketCloseCode::TryAgainLater);
                assert_eq!(reason, "heartbeat timeout");
            }
            other => panic!("expected realtime heartbeat-timeout terminal message, got {other:?}"),
        }
    }

    #[test]
    fn heartbeat_tick_removes_expired_token_connection() {
        let connections = Arc::new(DashMap::new());
        let (tx, mut rx) = new_client_tx();

        let (info, _close_rx) = client_info("user-a", "expired-token", Instant::now(), tx);
        connections.insert(ConnectionId(1), info);

        heartbeat_tick(&connections, &always_expired());

        // Connection should be removed
        assert_eq!(connections.len(), 0);

        // Should have received realtime auth-expired event and close as one terminal outbound.
        let msg1 = rx.try_recv().unwrap();
        match msg1 {
            WsOutbound::TextThenClose(text, code, reason) => {
                assert_realtime_auth_expired(&text);
                assert_eq!(code, WebSocketCloseCode::PolicyViolation);
                assert_eq!(reason, "token expired");
            }
            _ => panic!("expected realtime auth-expired terminal message"),
        }
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn heartbeat_tick_removes_expired_token_connection_when_terminal_queue_is_full() {
        let connections = Arc::new(DashMap::new());
        let (tx, mut rx) = mpsc::channel(1);

        tx.try_send(WsOutbound::Text("queued".into())).unwrap();
        let (info, close_rx) = client_info("user-a", "expired-token", Instant::now(), tx);
        connections.insert(ConnectionId(1), info);

        heartbeat_tick(&connections, &always_expired());

        assert_eq!(connections.len(), 0);
        let close = close_rx
            .borrow()
            .clone()
            .expect("full queue must still get a close signal");
        assert_eq!(close.code, WebSocketCloseCode::PolicyViolation);
        assert_eq!(close.reason, "token expired");
        assert_eq!(rx.try_recv().unwrap(), WsOutbound::Text("queued".into()));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn heartbeat_tick_timeout_takes_priority_over_token_check() {
        let connections = Arc::new(DashMap::new());
        let (tx, mut rx) = new_client_tx();

        // Both timed out AND expired token
        let base = Instant::now();
        let (info, _close_rx) = client_info("user-a", "expired", base, tx);
        connections.insert(ConnectionId(1), info);

        let tick_now = base + HEARTBEAT_TIMEOUT * 2 + Duration::from_secs(1);
        heartbeat_tick_at(&connections, &always_expired(), tick_now);

        assert_eq!(connections.len(), 0);

        // Only heartbeat timeout terminal message (no auth-expired event)
        let msg = rx.try_recv().unwrap();
        match msg {
            WsOutbound::TextThenClose(text, code, reason) => {
                assert_realtime_heartbeat_timeout(&text);
                assert_eq!(code, WebSocketCloseCode::TryAgainLater);
                assert_eq!(reason, "heartbeat timeout");
            }
            other => panic!("expected realtime heartbeat-timeout terminal message, got {other:?}"),
        }
        // No more messages
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn heartbeat_tick_mixed_connections() {
        let connections = Arc::new(DashMap::new());

        let base = Instant::now();
        let tick_now = base + HEARTBEAT_TIMEOUT * 2 + Duration::from_secs(1);

        // Healthy connection (last_ping == tick_now, never a future instant)
        let (tx1, _rx1) = new_client_tx();
        let (info1, _close_rx1) = client_info("user-a", "good", tick_now, tx1);
        connections.insert(ConnectionId(1), info1);

        // Timed-out connection
        let (tx2, _rx2) = new_client_tx();
        let (info2, _close_rx2) = client_info("user-a", "good", base, tx2);
        connections.insert(ConnectionId(2), info2);

        let selective_validator: TokenValidator = Arc::new(|_| true);
        heartbeat_tick_at(&connections, &selective_validator, tick_now);

        // Only healthy connection remains
        assert_eq!(connections.len(), 1);
        assert!(connections.contains_key(&ConnectionId(1)));
    }

    #[test]
    fn event_broadcaster_impl_routes_to_event_user() {
        let mgr = WebSocketManager::new();
        let (tx, mut rx) = new_client_tx();
        mgr.add_client_for_user("user-a".into(), "tok".into(), tx);
        let (tx_other, mut rx_other) = new_client_tx();
        mgr.add_client_for_user("user-b".into(), "tok-other".into(), tx_other);

        let broadcaster: &dyn EventBroadcaster = &mgr;
        broadcaster.broadcast(WebSocketMessage::new("via-trait", json!({"user_id": "user-a"})));

        let msg = rx.try_recv().unwrap();
        match msg {
            WsOutbound::Text(text) => {
                assert!(text.contains("via-trait"));
            }
            _ => panic!("expected Text"),
        }
        assert!(rx_other.try_recv().is_err());
    }

    #[test]
    fn event_broadcaster_impl_drops_unscoped_events() {
        let mgr = WebSocketManager::new();
        let (tx, mut rx) = new_client_tx();
        mgr.add_client_for_user("user-a".into(), "tok".into(), tx);

        let broadcaster: &dyn EventBroadcaster = &mgr;
        broadcaster.broadcast(WebSocketMessage::new("via-trait", json!({})));

        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn default_creates_empty_manager() {
        let mgr = WebSocketManager::default();
        assert_eq!(mgr.client_count(), 0);
    }

    #[test]
    fn close_client_removes_and_signals_shutdown() {
        let mgr = WebSocketManager::new();
        let (tx, _rx) = new_client_tx();
        let (id, close_rx) = mgr.add_client_with_shutdown("user-a".into(), "tok".into(), tx);

        assert!(mgr.close_client(id, WebSocketCloseCode::TryAgainLater, "ordered stream backpressure"));
        assert_eq!(mgr.client_count(), 0);
        let close = close_rx.borrow().clone().expect("close_client must signal the close");
        assert_eq!(close.code, WebSocketCloseCode::TryAgainLater);
        assert_eq!(close.reason, "ordered stream backpressure");
    }

    #[test]
    fn close_client_is_idempotent() {
        let mgr = WebSocketManager::new();
        let (tx, _rx) = new_client_tx();
        let (id, close_rx) = mgr.add_client_with_shutdown("user-a".into(), "tok".into(), tx);

        assert!(mgr.close_client(id, WebSocketCloseCode::TryAgainLater, "first"));
        assert!(!mgr.close_client(id, WebSocketCloseCode::PolicyViolation, "second"));
        assert!(!mgr.close_client(ConnectionId(999), WebSocketCloseCode::TryAgainLater, "ghost"));

        // The second call must not overwrite the first close request.
        let close = close_rx.borrow().clone().expect("close signal present");
        assert_eq!(close.code, WebSocketCloseCode::TryAgainLater);
        assert_eq!(close.reason, "first");
    }

    #[test]
    fn connection_ids_for_user_returns_matching_ids() {
        let mgr = WebSocketManager::new();
        let (tx1, _rx1) = new_client_tx();
        let (tx2, _rx2) = new_client_tx();
        let (tx3, _rx3) = new_client_tx();
        let id1 = mgr.add_client_for_user("user-a".into(), "t1".into(), tx1);
        let _id2 = mgr.add_client_for_user("user-b".into(), "t2".into(), tx2);
        let id3 = mgr.add_client_for_user("user-a".into(), "t3".into(), tx3);

        let mut ids = mgr.connection_ids_for_user("user-a");
        ids.sort_by_key(|id| id.0);
        assert_eq!(ids, vec![id1, id3]);
        assert!(mgr.connection_ids_for_user("nobody").is_empty());
    }

    #[test]
    fn heartbeat_tick_timeout_full_queue_signals_try_again_later_close() {
        let connections = Arc::new(DashMap::new());
        let (tx, mut rx) = mpsc::channel(1);
        tx.try_send(WsOutbound::Text("queued".into())).unwrap();
        let base = Instant::now();
        let (info, close_rx) = client_info("user-a", "valid", base, tx);
        connections.insert(ConnectionId(1), info);

        let tick_now = base + HEARTBEAT_TIMEOUT * 2 + Duration::from_secs(1);
        heartbeat_tick_at(&connections, &always_valid(), tick_now);

        assert_eq!(connections.len(), 0);
        let close = close_rx
            .borrow()
            .clone()
            .expect("full queue must still get close signal");
        assert_eq!(close.code, WebSocketCloseCode::TryAgainLater);
        assert_eq!(close.reason, "heartbeat timeout");
        assert_eq!(rx.try_recv().unwrap(), WsOutbound::Text("queued".into()));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn broadcast_to_user_handles_full_channel_without_closing() {
        let mgr = WebSocketManager::new();
        let (tx, _rx) = mpsc::channel(1);
        let (_id, close_rx) = mgr.add_client_with_shutdown("user-a".into(), "tok".into(), tx);

        mgr.broadcast_to_user("user-a", WebSocketMessage::new("e1", json!(null)));
        mgr.broadcast_to_user("user-a", WebSocketMessage::new("e2", json!(null)));

        assert_eq!(mgr.client_count(), 1, "broadcast backpressure keeps the connection");
        assert!(close_rx.borrow().is_none(), "broadcast Full must not signal a close");
    }

    #[test]
    fn concurrent_close_and_broadcast_does_not_panic() {
        use std::thread;

        let mgr = Arc::new(WebSocketManager::new());
        let mut ids = Vec::new();
        for i in 0..16 {
            let (tx, _rx) = new_client_tx();
            ids.push(mgr.add_client_with_shutdown(format!("user-{i}"), "tok".into(), tx).0);
        }

        let mut handles = Vec::new();
        for (i, id) in ids.into_iter().enumerate() {
            let mgr_a = Arc::clone(&mgr);
            let mgr_b = Arc::clone(&mgr);
            handles.push(thread::spawn(move || {
                for n in 0..20 {
                    mgr_a.broadcast_to_user(&format!("user-{i}"), WebSocketMessage::new("e", json!({"n": n})));
                    let _ = mgr_a.close_client(id, WebSocketCloseCode::TryAgainLater, "race");
                }
            }));
            handles.push(thread::spawn(move || {
                for _ in 0..20 {
                    mgr_b.broadcast_all(WebSocketMessage::new("all", json!(null)));
                }
            }));
        }
        for handle in handles {
            handle.join().expect("thread panicked");
        }
        assert_eq!(mgr.client_count(), 0);
    }

    #[test]
    fn heartbeat_tick_skips_connections_that_did_not_opt_in() {
        let connections = Arc::new(DashMap::new());
        let (tx, mut rx) = new_client_tx();
        let base = Instant::now();
        let (info, close_rx) = client_info_with_heartbeat("user-a", "expired", base, tx, false);
        connections.insert(ConnectionId(1), info);

        // Timed out AND token expired, but the connection never opted in.
        let tick_now = base + HEARTBEAT_TIMEOUT * 2 + Duration::from_secs(1);
        heartbeat_tick_at(&connections, &always_expired(), tick_now);

        assert_eq!(connections.len(), 1, "unmarked connection must be skipped entirely");
        assert!(rx.try_recv().is_err(), "no ping / timeout / auth message");
        assert!(close_rx.borrow().is_none(), "no close signal");
    }

    #[test]
    fn add_client_with_heartbeat_stores_flag_and_defaults_true() {
        let mgr = WebSocketManager::new();
        let (tx1, _rx1) = new_client_tx();
        let (id1, _close1, _ping1) = mgr.add_client_with_heartbeat("user-a".into(), "t".into(), tx1, false);
        let (tx2, _rx2) = new_client_tx();
        let (id2, _close2) = mgr.add_client_with_shutdown("user-a".into(), "t".into(), tx2);

        assert!(!mgr.connections.get(&id1).unwrap().heartbeat);
        assert!(mgr.connections.get(&id2).unwrap().heartbeat);
    }

    #[tokio::test]
    async fn start_heartbeat_once_is_idempotent_and_pings_opt_in_connections() {
        let mgr = WebSocketManager::new();
        let (tx, mut rx) = new_client_tx();
        let (_id, _close, mut ping_rx) = mgr.add_client_with_heartbeat("user-a".into(), "valid".into(), tx, true);
        let (tx_old, mut rx_old) = new_client_tx();
        let (_id_old, _close_old, ping_rx_old) =
            mgr.add_client_with_heartbeat("user-a".into(), "valid".into(), tx_old, false);

        let first = mgr.start_heartbeat_once(always_valid());
        assert!(first.is_some(), "first start returns the handle");
        assert!(
            mgr.start_heartbeat_once(always_valid()).is_none(),
            "second start must be rejected"
        );

        // The first interval tick fires immediately: only the opted-in
        // connection receives the ping (on its out-of-band watch slot).
        tokio::time::timeout(std::time::Duration::from_secs(1), ping_rx.changed())
            .await
            .expect("ping within 1s")
            .expect("ping channel open");
        let text = ping_rx.borrow_and_update().clone().expect("ping text");
        let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed["name"], "ping");
        assert!(
            rx.try_recv().is_err(),
            "ping must not enter the bounded business queue (BUG-219)"
        );
        assert!(
            ping_rx_old.borrow().is_none(),
            "unmarked connection must not receive pings"
        );
        assert!(
            rx_old.try_recv().is_err(),
            "unmarked connection gets no business frame either"
        );

        first.unwrap().abort();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    fn check_result(check: SessionCheck) -> SessionRevalidator {
        Arc::new(move |_token: String| Box::pin(async move { check }))
    }

    fn assert_realtime_auth_expired_close(outbound: WsOutbound, expected_reason: &str) {
        match outbound {
            WsOutbound::TextThenClose(text, code, reason) => {
                assert_realtime_auth_expired(&text);
                assert_eq!(code, WebSocketCloseCode::PolicyViolation);
                assert_eq!(reason, expected_reason);
            }
            other => panic!("expected realtime auth-expired terminal message, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn revalidate_sessions_once_closes_invalidated_opted_in_and_unmarked_connections() {
        let mgr = WebSocketManager::new();
        let (tx_a, mut rx_a) = new_client_tx();
        let (id_a, close_a, _ping_a) = mgr.add_client_with_heartbeat("user-a".into(), "tok-a".into(), tx_a, true);
        let (tx_b, mut rx_b) = new_client_tx();
        let (id_b, close_b, _ping_b) = mgr.add_client_with_heartbeat("user-a".into(), "tok-a".into(), tx_b, false);

        let closed = mgr.revalidate_sessions_once(&check_result(SessionCheck::Invalid)).await;
        assert_eq!(closed, 2, "both opted-in and unmarked connections must be closed");
        assert_eq!(mgr.client_count(), 0);
        assert!(!mgr.connections.contains_key(&id_a));
        assert!(!mgr.connections.contains_key(&id_b));
        assert_realtime_auth_expired_close(rx_a.try_recv().unwrap(), "session revoked");
        assert_realtime_auth_expired_close(rx_b.try_recv().unwrap(), "session revoked");
        assert!(close_a.borrow().is_none());
        assert!(close_b.borrow().is_none());
    }

    #[tokio::test]
    async fn revalidate_sessions_once_keeps_valid_connections_and_dedups_by_token() {
        let mgr = WebSocketManager::new();
        let (tx1, _rx1) = new_client_tx();
        mgr.add_client_with_heartbeat("user-a".into(), "same-token".into(), tx1, true);
        let (tx2, _rx2) = new_client_tx();
        mgr.add_client_with_heartbeat("user-a".into(), "same-token".into(), tx2, false);
        let (tx3, _rx3) = new_client_tx();
        mgr.add_client_with_heartbeat("user-b".into(), "other-token".into(), tx3, false);

        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = calls.clone();
        let revalidator: SessionRevalidator = Arc::new(move |_token: String| {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async { SessionCheck::Valid })
        });

        assert_eq!(mgr.revalidate_sessions_once(&revalidator).await, 0);
        assert_eq!(mgr.client_count(), 3, "valid connections stay connected");
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "each distinct token is checked once per pass"
        );
    }

    #[tokio::test]
    async fn revalidate_sessions_once_unavailable_keeps_connection() {
        let mgr = WebSocketManager::new();
        let (tx, mut rx) = new_client_tx();
        let (id, close_rx, _ping) = mgr.add_client_with_heartbeat("user-a".into(), "tok".into(), tx, false);

        let closed = mgr
            .revalidate_sessions_once(&check_result(SessionCheck::Unavailable))
            .await;
        assert_eq!(closed, 0, "a transient check failure must not close the connection");
        assert_eq!(mgr.client_count(), 1);
        assert!(mgr.connections.contains_key(&id));
        assert!(rx.try_recv().is_err(), "no frame is sent on a transient check failure");
        assert!(close_rx.borrow().is_none());
    }

    #[tokio::test]
    async fn revalidate_sessions_once_full_queue_signals_policy_violation_close() {
        let mgr = WebSocketManager::new();
        let (tx, mut rx) = mpsc::channel(1);
        tx.try_send(WsOutbound::Text("queued".into())).unwrap();
        let (_id, close_rx, _ping) = mgr.add_client_with_heartbeat("user-a".into(), "tok".into(), tx, false);

        assert_eq!(
            mgr.revalidate_sessions_once(&check_result(SessionCheck::Invalid)).await,
            1
        );
        assert_eq!(mgr.client_count(), 0);
        let close = close_rx
            .borrow()
            .clone()
            .expect("full queue must still get a close signal");
        assert_eq!(close.code, WebSocketCloseCode::PolicyViolation);
        assert_eq!(close.reason, "session revoked");
        assert_eq!(rx.try_recv().unwrap(), WsOutbound::Text("queued".into()));
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn start_session_revalidation_once_is_idempotent_and_runs_periodically() {
        let mgr = WebSocketManager::new();
        let (tx, mut rx) = new_client_tx();
        let (_id, _close, _ping) = mgr.add_client_with_heartbeat("user-a".into(), "tok".into(), tx, false);

        let first = mgr.start_session_revalidation_once(
            check_result(SessionCheck::Invalid),
            std::time::Duration::from_millis(20),
        );
        assert!(first.is_some(), "first start returns the handle");
        assert!(
            mgr.start_session_revalidation_once(
                check_result(SessionCheck::Invalid),
                std::time::Duration::from_millis(20)
            )
            .is_none(),
            "second start must be rejected"
        );

        let msg = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("revalidation close within 1s")
            .expect("channel open");
        assert_realtime_auth_expired_close(msg, "session revoked");
        assert_eq!(mgr.client_count(), 0);

        first.unwrap().abort();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    // BUG-219: a full broadcast queue must not drop the heartbeat ping — it is
    // queued on the per-connection watch slot and the connection stays alive.
    #[test]
    fn heartbeat_tick_queues_ping_out_of_band_when_broadcast_queue_full() {
        let connections = Arc::new(DashMap::new());
        let (tx, mut rx) = mpsc::channel(1);
        tx.try_send(WsOutbound::Text("queued".into())).unwrap();
        let base = Instant::now();
        let (info, close_rx, mut ping_rx) = client_info_with_ping("user-a", "valid", base, tx);
        connections.insert(ConnectionId(1), info);

        heartbeat_tick_at(&connections, &always_valid(), base + HEARTBEAT_INTERVAL);

        assert_eq!(
            connections.len(),
            1,
            "a full broadcast queue must not close the connection"
        );
        let text = ping_rx.borrow_and_update().clone().expect("ping queued out-of-band");
        let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed["name"], "ping");
        assert!(parsed["data"]["timestamp"].is_u64());
        assert_eq!(rx.try_recv().unwrap(), WsOutbound::Text("queued".into()));
        assert!(rx.try_recv().is_err(), "ping must not enter the business queue");
        assert!(close_rx.borrow().is_none());
    }

    // BUG-219: the out-of-band ping does not fake liveness — a client that
    // never answers pong is still closed at the 60s timeout.
    #[test]
    fn heartbeat_tick_still_times_out_when_ping_is_never_consumed() {
        let connections = Arc::new(DashMap::new());
        let (tx, mut rx) = new_client_tx();
        let base = Instant::now();
        let (info, _close_rx, ping_rx) = client_info_with_ping("user-a", "valid", base, tx);
        connections.insert(ConnectionId(1), info);

        // First tick queues a ping; the client never consumes/answers it.
        heartbeat_tick_at(&connections, &always_valid(), base + HEARTBEAT_INTERVAL);
        assert_eq!(connections.len(), 1);
        assert!(ping_rx.borrow().is_some());

        // No pong refreshed `last_ping`: the 60s timeout still fires.
        heartbeat_tick_at(
            &connections,
            &always_valid(),
            base + HEARTBEAT_TIMEOUT * 2 + Duration::from_secs(1),
        );
        assert_eq!(connections.len(), 0);
        match rx.try_recv().unwrap() {
            WsOutbound::TextThenClose(text, code, reason) => {
                assert_realtime_heartbeat_timeout(&text);
                assert_eq!(code, WebSocketCloseCode::TryAgainLater);
                assert_eq!(reason, "heartbeat timeout");
            }
            other => panic!("expected realtime heartbeat-timeout terminal message, got {other:?}"),
        }
    }

    // BUG-219: dropping the ping receiver (send loop gone) removes the
    // connection on the next tick, equivalent to the old mpsc Closed branch.
    #[test]
    fn heartbeat_tick_removes_connection_when_ping_receiver_is_dropped() {
        let mgr = WebSocketManager::new();
        let (tx, mut rx) = new_client_tx();
        let (id, _close_rx, ping_rx) = mgr.add_client_with_heartbeat("user-a".into(), "valid".into(), tx, true);
        drop(ping_rx);

        heartbeat_tick(&mgr.connections, &always_valid());

        assert_eq!(mgr.client_count(), 0, "a closed ping watch means the send loop is gone");
        assert!(
            rx.try_recv().is_err(),
            "the removed connection is not pinged or closed via the business queue"
        );
        assert!(mgr.connections.get(&id).is_none());
    }

    // BUG-219: a legacy registration whose business receiver was dropped is
    // still cleaned up by the heartbeat tick (old mpsc Closed semantics).
    #[test]
    fn heartbeat_tick_removes_legacy_connection_with_closed_business_receiver() {
        let mgr = WebSocketManager::new();
        let (tx, rx) = new_client_tx();
        let (id, _close_rx) = mgr.add_client_with_shutdown("user-a".into(), "valid".into(), tx);
        drop(rx);

        heartbeat_tick(&mgr.connections, &always_valid());

        assert_eq!(mgr.client_count(), 0);
        assert!(mgr.connections.get(&id).is_none());
    }

    // Pong refreshes last_ping and the next tick queues another out-of-band ping.
    #[test]
    fn heartbeat_tick_ping_after_pong_keeps_connection() {
        let connections = Arc::new(DashMap::new());
        let (tx, mut rx) = new_client_tx();
        let base = Instant::now();
        let (info, _close_rx, ping_rx) = client_info_with_ping("user-a", "valid", base + Duration::from_secs(20), tx);
        connections.insert(ConnectionId(1), info);

        heartbeat_tick_at(
            &connections,
            &always_valid(),
            base + HEARTBEAT_TIMEOUT + Duration::from_secs(1),
        );

        assert_eq!(connections.len(), 1, "a fresh pong keeps the connection alive");
        assert!(ping_rx.borrow().is_some(), "ping queued out-of-band");
        assert!(rx.try_recv().is_err());
    }

    // p1634 A: broadcast drop-warn aggregation window state machine.
    #[test]
    fn broadcast_drop_warn_first_drop_is_immediate() {
        let t0 = Instant::now();
        let mut state = DropWarnState::default();

        let out = state.record(t0, "message.stream");

        assert_eq!(
            out,
            vec![DropWarnSummary {
                dropped_count: 1,
                window_ms: 0,
                event_name: "message.stream".to_owned(),
                event_counts: "message.stream=1".to_owned(),
            }]
        );
    }

    #[test]
    fn broadcast_drop_warn_aggregates_within_window() {
        let t0 = Instant::now();
        let mut state = DropWarnState::default();

        assert_eq!(state.record(t0, "message.stream").len(), 1);
        assert!(
            state
                .record(t0 + Duration::from_millis(100), "message.stream")
                .is_empty()
        );
        assert!(
            state
                .record(t0 + Duration::from_millis(999), "message.stream")
                .is_empty()
        );

        let out = state.record(t0 + BROADCAST_DROP_WARN_WINDOW, "message.stream");

        assert_eq!(out.len(), 2);
        assert_eq!(
            out[0],
            DropWarnSummary {
                dropped_count: 3,
                window_ms: 1000,
                event_name: "message.stream".to_owned(),
                event_counts: "message.stream=3".to_owned(),
            }
        );
        assert_eq!(
            out[1],
            DropWarnSummary {
                dropped_count: 1,
                window_ms: 0,
                event_name: "message.stream".to_owned(),
                event_counts: "message.stream=1".to_owned(),
            }
        );
        // Four drops total: #1 emitted immediately, #2/#3 folded into the
        // closed window (which reports all three window drops), #4 is the new
        // window's immediate first drop.
    }

    #[test]
    fn broadcast_drop_warn_tracks_multiple_event_names() {
        let t0 = Instant::now();
        let mut state = DropWarnState::default();

        assert_eq!(state.record(t0, "message.stream").len(), 1);
        assert!(
            state
                .record(t0 + Duration::from_millis(10), "message.stream")
                .is_empty()
        );
        assert!(state.record(t0 + Duration::from_millis(20), "team.x").is_empty());

        let out = state.record(t0 + Duration::from_millis(1000), "team.x");

        assert_eq!(out.len(), 2);
        assert_eq!(
            out[0],
            DropWarnSummary {
                dropped_count: 3,
                window_ms: 1000,
                event_name: "message.stream".to_owned(),
                event_counts: "message.stream=2,team.x=1".to_owned(),
            }
        );
        assert_eq!(
            out[1],
            DropWarnSummary {
                dropped_count: 1,
                window_ms: 0,
                event_name: "team.x".to_owned(),
                event_counts: "team.x=1".to_owned(),
            }
        );
    }

    #[test]
    fn broadcast_drop_warn_window_resets_and_recomputes() {
        let t0 = Instant::now();
        let mut state = DropWarnState::default();

        state.record(t0, "a");
        state.record(t0 + Duration::from_millis(100), "a");
        let out = state.record(t0 + Duration::from_millis(1000), "b");
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].dropped_count, 2);
        assert_eq!(out[0].event_name, "a");
        assert_eq!(out[1].event_name, "b");

        // The new window starts from scratch: only its own drops count, and a
        // tie in event counts keeps the event that appeared first.
        assert!(state.record(t0 + Duration::from_millis(1100), "a").is_empty());
        let out = state.record(t0 + Duration::from_millis(2000), "b");
        assert_eq!(out.len(), 2);
        assert_eq!(
            out[0],
            DropWarnSummary {
                dropped_count: 2,
                window_ms: 1000,
                event_name: "b".to_owned(),
                event_counts: "b=1,a=1".to_owned(),
            }
        );
        assert_eq!(out[1].event_name, "b");
        assert_eq!(out[1].dropped_count, 1);
        assert_eq!(out[1].window_ms, 0);
    }

    #[test]
    fn broadcast_drop_warn_saturates_counts() {
        let t0 = Instant::now();
        let mut state = DropWarnState::default();
        state.record(t0, "e");
        state.total = u32::MAX;
        state.by_event = vec![("e".to_owned(), u32::MAX)];

        assert!(state.record(t0 + Duration::from_millis(1), "e").is_empty());
        assert_eq!(state.total, u32::MAX);

        let out = state.record(t0 + Duration::from_millis(1000), "f");
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].dropped_count, u32::MAX);
        assert_eq!(out[0].event_counts, "e=4294967295");
        assert_eq!(out[1].dropped_count, 1);
    }

    #[test]
    fn broadcast_full_records_drop_state_per_source() {
        let mgr = WebSocketManager::new();
        let (tx, _rx) = mpsc::channel(1);
        tx.try_send(WsOutbound::Text("pre-fill".into())).unwrap();
        let probe = tx.clone();
        assert!(matches!(
            probe.try_send(WsOutbound::Text("probe".into())),
            Err(mpsc::error::TrySendError::Full(_))
        ));
        let conn_id = mgr.add_client_for_user("user-a".into(), "tok".into(), tx);

        for _ in 0..3 {
            mgr.broadcast_to_user("user-a", WebSocketMessage::new("user.event", json!(null)));
        }
        {
            let entry = mgr.connections.get(&conn_id).unwrap();
            let state = entry.broadcast_drop.lock().unwrap();
            assert_eq!(state.to_user.total, 3);
            assert_eq!(state.all.total, 0);
        }

        for _ in 0..3 {
            mgr.broadcast_all(WebSocketMessage::new("all.event", json!(null)));
        }
        {
            let entry = mgr.connections.get(&conn_id).unwrap();
            let state = entry.broadcast_drop.lock().unwrap();
            assert_eq!(state.all.total, 3);
            assert_eq!(state.to_user.total, 3);
        }
        assert_eq!(mgr.client_count(), 1, "Full broadcasts keep the connection");
    }
}
