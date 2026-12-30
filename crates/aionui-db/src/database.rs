use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use fs2::FileExt;
use sqlx::migrate::Migrator;
use sqlx::pool::PoolOptions;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqliteOwnedBuf};
use sqlx::{Connection, Sqlite, SqlitePool};
use tracing::{error, info, warn};

use crate::error::DbError;

/// Maximum number of connections in the pool.
const MAX_CONNECTIONS: u32 = 5;

/// SQLite busy timeout in milliseconds.
const BUSY_TIMEOUT_MS: u64 = 5000;
const STARTUP_FILE_RETRY_DELAYS: [Duration; 5] = [
    Duration::from_millis(50),
    Duration::from_millis(100),
    Duration::from_millis(200),
    Duration::from_millis(400),
    Duration::from_millis(800),
];

static DB_MIGRATOR: Migrator = sqlx::migrate!();
// Historical special-case for the MCP schema reconciliation fallback.
// Keep this pinned to migration version 7 even as newer migrations land.
const MCP_SCHEMA_RECONCILIATION_MIGRATION_VERSION: i64 = 7;
/// Maximum number of migration attempts in `run_migrations_with_retry`
/// (initial run plus at most two bounded recovery retries: one v7 MCP
/// reconciliation and one LF/CRLF checksum alignment pass).
const MIGRATION_RECOVERY_MAX_ATTEMPTS: usize = 3;
const RECOVERABLE_DATABASE_CORRUPTION_STAGE: &str = "database.recoverable_corruption";
/// Stage reported when the startup self-check finds an inconsistent database
/// (BUG-073 / upstream #4339: on Windows a restart could leave the main file
/// intact while the WAL view disagreed, so model/CSS/history looked missing).
const DATABASE_STARTUP_CHECK_STAGE: &str = "database.startup_check";
/// Environment switch for the startup self-check and WAL checkpoint.
/// P5-1646 / REQ-066: three-state — falsy (`0`/`false`/`no`/`off`) skips the
/// quick check AND the WAL checkpoint; truthy (`1`/`true`/`yes`/`on`) forces
/// the quick check; unset (or an unrecognized value) selects the conditional
/// mode driven by the sidecar state file (see `decide_startup_check`).
const DB_STARTUP_CHECK_ENV: &str = "AIONUI_DB_STARTUP_CHECK";
/// Sidecar JSON file next to the database (`{db_file}.startup-check.json`)
/// recording whether the previous session shut down cleanly and when the last
/// full `PRAGMA quick_check` ran.
const STARTUP_CHECK_STATE_SUFFIX: &str = ".startup-check.json";
/// Sidecar schema version written/read by this build; any other value is
/// treated as "no state" (conservative: run the full check).
const STARTUP_CHECK_STATE_VERSION: u32 = 1;
/// Auto mode re-runs the full `PRAGMA quick_check` at least this often
/// (7 days) even after clean shutdowns.
const STARTUP_CHECK_INTERVAL_MS: i64 = 7 * 24 * 60 * 60 * 1000;
/// Auto mode re-runs the full check at least every N startups.
const STARTUP_CHECK_MAX_STARTS: u64 = 30;
/// Stage reported when the database was created by a NEWER app version than
/// this binary: `_sqlx_migrations` contains a version the embedded migrator
/// does not know (sqlx `MigrateError::VersionMissing`). This is a downgrade
/// scenario, not a broken migration — the fix is upgrading the app, so hosts
/// (AionUi) surface a dedicated "upgrade required" dialog instead of the
/// generic migration-failure one (Sentry ELECTRON-31Z).
pub const DATABASE_NEWER_THAN_APP_STAGE: &str = "database.newer_than_app";

/// Highest migration version embedded in this binary, i.e. the newest schema
/// this build can open. `None` only if the migrations directory is empty.
pub fn latest_known_migration_version() -> Option<i64> {
    DB_MIGRATOR.iter().map(|m| m.version).max()
}

/// Wraps a SQLite connection pool with lifecycle management.
#[derive(Clone, Debug)]
pub struct Database {
    pool: SqlitePool,
    /// On-disk database path (absent for in-memory test databases). Needed by
    /// [`Database::mark_clean_shutdown`] to locate the sidecar startup-check
    /// state file next to the database.
    path: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DatabaseInitOptions {
    pub recover_corrupted_database: bool,
}

#[derive(Debug)]
pub struct DatabaseInitError {
    stage: &'static str,
    source: DbError,
}

impl DatabaseInitError {
    pub fn new(stage: &'static str, source: DbError) -> Self {
        Self { stage, source }
    }

    pub fn stage(&self) -> &'static str {
        self.stage
    }

    pub fn into_source(self) -> DbError {
        self.source
    }

    fn source(&self) -> &DbError {
        &self.source
    }
}

impl std::fmt::Display for DatabaseInitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.stage, self.source)
    }
}

impl std::error::Error for DatabaseInitError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

impl Database {
    /// Returns a reference to the underlying connection pool.
    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    /// On-disk database path; `None` for in-memory databases.
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Closes all connections in the pool.
    pub async fn close(&self) {
        self.pool.close().await;
    }

    /// Record a clean shutdown for the next startup's self-check decision
    /// (P5-1646 / REQ-066). Call ONLY after [`Database::close`] has completed
    /// successfully from the server's graceful-shutdown tail. Returns `false`
    /// when the state could not be persisted (best-effort; the previous state
    /// stays in place, which is the conservative "run the check" direction).
    pub fn mark_clean_shutdown(&self) -> bool {
        match self.path.as_deref() {
            Some(path) => mark_clean_shutdown_at(path),
            None => false,
        }
    }
}

/// Initialize a file-backed SQLite database.
///
/// Creates the database file and parent directories if they don't exist,
/// configures pragmas (foreign_keys, busy_timeout, journal_mode=WAL),
/// runs migrations, and ensures the system default user exists.
///
/// If initialization fails on an existing file, only explicit corruption-like
/// failures attempt recovery by backing up the corrupted file and creating a
/// fresh database. Migration mismatches and lock contention fail fast.
pub async fn init_database(path: &Path) -> Result<Database, DbError> {
    init_database_with_options(path, DatabaseInitOptions::default())
        .await
        .map_err(DatabaseInitError::into_source)
}

pub async fn init_database_with_options(
    path: &Path,
    options: DatabaseInitOptions,
) -> Result<Database, DatabaseInitError> {
    init_database_staged_with_options(path, options).await
}

pub async fn init_database_staged(path: &Path) -> Result<Database, DatabaseInitError> {
    init_database_staged_with_options(path, DatabaseInitOptions::default()).await
}

pub async fn init_database_staged_with_options(
    path: &Path,
    options: DatabaseInitOptions,
) -> Result<Database, DatabaseInitError> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).map_err(|e| {
            DatabaseInitError::new(
                "database.open",
                DbError::Init(format!("Failed to create database directory: {e}")),
            )
        })?;
    }

    // Hold the startup lock through any authorized recovery, so another
    // bootstrap cannot open the old path while its files are being archived.
    let lock_path = migrate_lock_path(path);
    let guard = MigrateLockGuard::acquire(&lock_path).map_err(|e| {
        DatabaseInitError::new(
            "database.open",
            DbError::Init(format!("Could not acquire database startup lock: {e}")),
        )
    })?;
    ensure_no_interrupted_recovery(path).map_err(|error| DatabaseInitError::new("database.recovery", error))?;
    let result = match try_init_file_staged(path).await {
        Ok(db) => Ok(db),
        Err(e) if path.exists() && options.recover_corrupted_database && should_attempt_recovery(e.source()) => {
            warn!(
                code = "BOOTSTRAP_DATABASE_CORRUPTION_REBUILD_AUTHORIZED",
                stage = e.stage(),
                "Authorized corrupted database backup and rebuild"
            );
            recover_and_retry(path, e.into_source()).await
        }
        Err(e) if path.exists() && should_attempt_recovery(e.source()) => {
            warn!(
                code = "BOOTSTRAP_DATABASE_CORRUPTION_REQUIRES_USER_CONFIRMATION",
                stage = e.stage(),
                "Database corruption-like startup failure requires user confirmation before rebuild"
            );
            Err(DatabaseInitError::new(
                RECOVERABLE_DATABASE_CORRUPTION_STAGE,
                e.into_source(),
            ))
        }
        Err(e) => Err(e),
    };
    drop(guard);
    result
}

/// Initialize an in-memory SQLite database (for testing).
///
/// Uses a single connection to ensure all queries share the same in-memory database.
/// Note: WAL journal mode is not available for in-memory databases.
///
/// The fully migrated schema (migrations + system user) is built once and then
/// reused: a process caches the serialized image in `MEMORY_TEMPLATE` and
/// publishes it to a cache file keyed by the migration set so sibling test
/// processes (cargo-nextest runs one process per test) can deserialize the same
/// image instead of replaying every migration. Each caller still gets its own
/// independent copy; any failure to build/read/deserialize falls back to the
/// full migration path.
pub async fn init_database_memory() -> Result<Database, DbError> {
    init_database_memory_with_cache_dir(&std::env::temp_dir()).await
}

/// Cache-dir seam for [`init_database_memory`]: lets tests exercise the
/// stale-cache recovery path in an isolated directory.
async fn init_database_memory_with_cache_dir(cache_dir: &Path) -> Result<Database, DbError> {
    let cache_path = memory_template_cache_path_in(cache_dir);
    if let Some(template) = memory_template(&cache_path).await {
        match init_database_memory_from_template(&template).await {
            Ok(db) => {
                info!("In-memory database initialized from template");
                return Ok(db);
            }
            Err(error) => {
                warn!(
                    error = %error,
                    "In-memory database template could not be applied; falling back to full migrations"
                );
                // A bad cache image must not poison later calls in this process
                // or keep failing in sibling processes: drop both the in-process
                // slot and the invalid cache file so the next call rebuilds.
                clear_memory_template();
                discard_memory_template_file(&cache_path);
            }
        }
    }

    let db = init_database_memory_fresh().await?;
    info!("In-memory database initialized");
    Ok(db)
}

/// Format version of the serialized in-memory template. Bump when the template
/// contents change so stale cache files are ignored.
const MEMORY_TEMPLATE_FORMAT_VERSION: u32 = 1;
const SQLITE_HEADER: &[u8] = b"SQLite format 3\0";

/// In-process cache of the serialized migrated template.
static MEMORY_TEMPLATE: Mutex<Option<Arc<Vec<u8>>>> = Mutex::new(None);

fn memory_template_slot() -> MutexGuard<'static, Option<Arc<Vec<u8>>>> {
    MEMORY_TEMPLATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn clear_memory_template() {
    *memory_template_slot() = None;
}

fn memory_connect_options() -> Result<SqliteConnectOptions, DbError> {
    SqliteConnectOptions::from_str("sqlite::memory:")
        .map_err(|e| DbError::Init(format!("Invalid memory connection string: {e}")))
        .map(|opts| {
            opts.foreign_keys(true)
                .busy_timeout(Duration::from_millis(BUSY_TIMEOUT_MS))
        })
}

async fn connect_memory_pool() -> Result<SqlitePool, DbError> {
    let opts = memory_connect_options()?;
    PoolOptions::<Sqlite>::new()
        .max_connections(1)
        .connect_with(opts)
        .await
        .map_err(DbError::Query)
}

/// Full setup path: open a fresh memory database and replay migrations.
async fn init_database_memory_fresh() -> Result<Database, DbError> {
    let pool = connect_memory_pool().await?;
    // In-memory DBs are not shared across processes, so no advisory lock is
    // needed (and there is no on-disk path we could create one against).
    run_migrations(&pool).await?;
    ensure_system_user(&pool).await?;
    Ok(Database { pool, path: None })
}

/// Apply a serialized template to a fresh in-memory connection.
async fn init_database_memory_from_template(template: &[u8]) -> Result<Database, DbError> {
    if !template.starts_with(SQLITE_HEADER) {
        return Err(DbError::Init(
            "In-memory template does not start with the SQLite header".into(),
        ));
    }
    let pool = connect_memory_pool().await?;
    let mut conn = pool.acquire().await.map_err(DbError::Query)?;
    let buf = SqliteOwnedBuf::try_from(template)
        .map_err(|e| DbError::Init(format!("Invalid in-memory template buffer: {e}")))?;
    conn.deserialize(None, buf, false).await.map_err(DbError::Query)?;
    drop(conn);
    // Confirm the image really carries the full embedded migration set before
    // handing it to a test.
    let applied: Option<i64> = sqlx::query_scalar("SELECT MAX(version) FROM _sqlx_migrations")
        .fetch_one(&pool)
        .await
        .map_err(DbError::Query)?;
    if applied != latest_known_migration_version() {
        pool.close().await;
        return Err(DbError::Init(format!(
            "In-memory template schema version {applied:?} does not match the embedded migrator"
        )));
    }
    // A fresh init stamps the system user with "now" (`ensure_system_user` runs
    // INSERT OR IGNORE on the new database); a cached template carries the
    // build-time value, so refresh it to keep the observable state identical.
    refresh_system_user_timestamps(&pool).await?;
    Ok(Database { pool, path: None })
}

async fn refresh_system_user_timestamps(pool: &SqlitePool) -> Result<(), DbError> {
    let now = aionui_common::now_ms();
    let result = sqlx::query("UPDATE users SET created_at = ?, updated_at = ? WHERE id = ?")
        .bind(now)
        .bind(now)
        .bind("system_default_user")
        .execute(pool)
        .await
        .map_err(DbError::Query)?;
    if result.rows_affected() == 0 {
        ensure_system_user(pool).await?;
    }
    Ok(())
}

/// Obtain the serialized migrated template, building it on first use.
///
/// Order: process cache -> cross-process cache file -> full migration build
/// (published to the cache file for sibling processes). Returns `None` when the
/// caller should fall back to a fresh migration run.
async fn memory_template(cache_path: &Path) -> Option<Arc<Vec<u8>>> {
    if let Some(template) = memory_template_slot().clone() {
        return Some(template);
    }
    if let Some(bytes) = read_memory_template_file(cache_path) {
        let template = Arc::new(bytes);
        *memory_template_slot() = Some(Arc::clone(&template));
        return Some(template);
    }

    match build_memory_template().await {
        Ok(bytes) => {
            let template = Arc::new(bytes);
            publish_memory_template_file(cache_path, &template);
            *memory_template_slot() = Some(Arc::clone(&template));
            Some(template)
        }
        Err(error) => {
            warn!(
                error = %error,
                "Failed to build the in-memory database template; falling back to full migrations"
            );
            None
        }
    }
}

/// Run migrations once on a fresh memory database and serialize the result.
async fn build_memory_template() -> Result<Vec<u8>, DbError> {
    let db = init_database_memory_fresh().await?;
    let mut conn = db.pool().acquire().await.map_err(DbError::Query)?;
    let buf = conn.serialize(None).await.map_err(DbError::Query)?;
    let template = buf.as_ref().to_vec();
    drop(conn);
    db.close().await;
    Ok(template)
}

/// Stable 64-bit FNV-1a hash (no external dependency, deterministic across
/// processes and Rust versions).
fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// Cache-file name derived from the embedded migration set (versions +
/// checksums) and the template format version, so schema changes invalidate it.
#[cfg(test)]
fn memory_template_cache_path() -> PathBuf {
    memory_template_cache_path_in(&std::env::temp_dir())
}

fn memory_template_cache_path_in(dir: &Path) -> PathBuf {
    let mut key = format!("format:{MEMORY_TEMPLATE_FORMAT_VERSION};");
    for migration in DB_MIGRATOR.iter() {
        key.push_str(&format!("{}:{:?};", migration.version, migration.checksum));
    }
    let hash = fnv1a64(key.as_bytes());
    dir.join("aionui-db-memory-templates")
        .join(format!("template-v{MEMORY_TEMPLATE_FORMAT_VERSION}-{hash:016x}.sqlite"))
}

/// Drop an invalid template cache file so the next init rebuilds it.
/// `NotFound` is benign (another process already removed it); other removal
/// errors are logged but never block the fallback path.
fn discard_memory_template_file(path: &Path) {
    match std::fs::remove_file(path) {
        Ok(()) => info!(path = %path.display(), "discarded invalid in-memory template cache file"),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            warn!(error = %error, path = %path.display(), "could not discard invalid template cache file")
        }
    }
}

fn read_memory_template_file(path: &Path) -> Option<Vec<u8>> {
    let bytes = std::fs::read(path).ok()?;
    bytes.starts_with(SQLITE_HEADER).then_some(bytes)
}

fn publish_memory_template_file(path: &Path, template: &[u8]) {
    let Some(parent) = path.parent() else {
        return;
    };
    if let Err(error) = std::fs::create_dir_all(parent) {
        warn!(error = %error, path = %parent.display(), "could not create template cache directory");
        return;
    }
    let unique = format!(
        ".tmp-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or_default()
    );
    let tmp_path = parent.join(unique);
    if let Err(error) = std::fs::write(&tmp_path, template) {
        warn!(error = %error, path = %tmp_path.display(), "could not write template cache file");
        return;
    }
    // Atomic publish: readers either see no file or a complete image. A rename
    // race with a sibling process is harmless (both images are identical).
    if let Err(error) = std::fs::rename(&tmp_path, path) {
        if !path.exists() {
            warn!(error = %error, path = %path.display(), "could not publish template cache file");
        }
        if let Err(remove_error) = std::fs::remove_file(&tmp_path) {
            warn!(error = %remove_error, path = %tmp_path.display(), "could not remove temporary template file");
        }
    }
}

/// Snapshot the legacy `aionui.db` to the new target path if it does not exist.
///
/// This enables safe upgrades: the old database remains untouched and the backend
/// operates exclusively on the snapshot. SQLite's backup API includes committed
/// WAL transactions. The validated snapshot is published without replacing an
/// existing target, so a crash during copying leaves no half-written target.
pub fn maybe_copy_legacy_database(target: &Path) -> Result<(), DbError> {
    ensure_no_interrupted_recovery(target)?;
    if target.exists() {
        return Ok(());
    }

    let legacy = target.with_file_name("aionui.db");
    if !legacy.exists() {
        return Ok(());
    }

    let lock_path = migrate_lock_path(target);
    let _guard = MigrateLockGuard::acquire(&lock_path)
        .map_err(|e| DbError::Init(format!("Failed to lock legacy database snapshot: {e}")))?;
    ensure_no_interrupted_recovery(target)?;
    if target.exists() {
        return Ok(());
    }

    let parent = target
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let snapshot = tempfile::Builder::new()
        .prefix(".aionui-legacy-")
        .suffix(".db")
        .tempfile_in(parent)
        .map_err(|e| DbError::Init(format!("Failed to create legacy snapshot: {e}")))?;
    snapshot_legacy_database(&legacy, snapshot.path())?;
    snapshot
        .as_file()
        .sync_all()
        .map_err(|e| DbError::Init(format!("Failed to sync legacy snapshot: {e}")))?;
    if target.exists() {
        return Ok(());
    }

    // Orphan sidecars cannot belong to the new snapshot. Preserve them for
    // inspection instead of silently discarding a previous database's WAL.
    let archived_sidecars = ["-wal", "-shm", "-journal"]
        .iter()
        .any(|suffix| sqlite_sidecar_path(target, suffix).exists());
    if archived_sidecars {
        archive_database_files(target, false)
            .map_err(|e| DbError::Init(format!("Failed to preserve legacy target sidecars: {e}")))?;
    }
    match snapshot.persist_noclobber(target) {
        Ok(_) => {}
        Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists && !archived_sidecars => return Ok(()),
        Err(error) => {
            return Err(DbError::Init(format!(
                "Failed to publish legacy snapshot: {}",
                error.error
            )));
        }
    }
    if archived_sidecars {
        std::fs::remove_file(sqlite_sidecar_path(target, ".recovery-in-progress"))
            .map_err(|error| DbError::Init(format!("Failed to finalize legacy snapshot: {error}")))?;
    }

    info!("Copied legacy database {} -> {}", legacy.display(), target.display());
    Ok(())
}

fn snapshot_legacy_database(source: &Path, target: &Path) -> Result<(), DbError> {
    let snapshot = || -> Result<(), rusqlite::Error> {
        let source = rusqlite::Connection::open_with_flags(source, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        source.busy_timeout(Duration::from_millis(BUSY_TIMEOUT_MS))?;
        let mut destination = rusqlite::Connection::open(target)?;
        {
            let backup = rusqlite::backup::Backup::new(&source, &mut destination)?;
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                if backup.step(256)? == rusqlite::backup::StepResult::Done {
                    break;
                }
                if Instant::now() >= deadline {
                    return Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                        Some("legacy snapshot timed out".into()),
                    ));
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        let check: String = destination.query_row("PRAGMA quick_check", [], |row| row.get(0))?;
        if check != "ok" {
            return Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CORRUPT),
                Some("legacy snapshot failed integrity validation".into()),
            ));
        }
        destination.close().map_err(|(_, error)| error)?;
        Ok(())
    };
    snapshot().map_err(|error| DbError::Init(format!("Failed to snapshot legacy database: {error}")))
}

async fn try_init_file_staged(path: &Path) -> Result<Database, DatabaseInitError> {
    let opts = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .foreign_keys(true)
        .busy_timeout(Duration::from_millis(BUSY_TIMEOUT_MS))
        .journal_mode(SqliteJournalMode::Wal);

    let pool = PoolOptions::<Sqlite>::new()
        .max_connections(MAX_CONNECTIONS)
        .connect_with(opts.clone())
        .await
        .map_err(|e| DatabaseInitError::new("database.open", DbError::Query(e)))?;

    if let Err(error) = run_migrations_staged(&pool).await {
        pool.close().await;
        return Err(error);
    }

    // Discard the bootstrap pool and reconnect on a FRESH pool before any
    // business query runs. Migrations DROP+rebuild tables (e.g. 030 rebuilt
    // `users` from 9 to 16 columns); connections opened before the DDL can
    // still serve stale schema through sqlx's per-connection statement cache
    // and SQLite's connection-level schema snapshot. On a real upgraded
    // database this made the first post-migration `SELECT * FROM users`
    // return the OLD column layout: row decoding panicked in the sqlx
    // worker, the startup secret resolution saw "no system user", silently
    // derived a brand-new encryption key, and every previously encrypted
    // credential (provider API keys, channel configs) failed to decrypt for
    // that session (ELECTRON-3T0). A fresh pool has no pre-DDL state.
    pool.close().await;
    let pool = PoolOptions::<Sqlite>::new()
        .max_connections(MAX_CONNECTIONS)
        .connect_with(opts)
        .await
        .map_err(|e| DatabaseInitError::new("database.reopen", DbError::Query(e)))?;

    // BUG-073: check and checkpoint once, on the fresh startup pool, before any
    // business query. A failed check returns an error (after writing a
    // recoverable copy) instead of running on an inconsistent database.
    // P5-1646 (REQ-066): the full `PRAGMA quick_check` is now conditional
    // (clean-shutdown + periodic + env override); the WAL checkpoint still runs
    // on every startup.
    if let Err(error) = run_startup_self_check(path, &pool).await {
        pool.close().await;
        return Err(error);
    }

    if let Err(error) = ensure_system_user(&pool).await {
        pool.close().await;
        return Err(DatabaseInitError::new("database.seed", error));
    }

    info!("Database initialized at {}", path.display());
    Ok(Database {
        pool,
        path: Some(path.to_path_buf()),
    })
}

/// Path of the cross-process advisory lock file used to serialize concurrent
/// migrators on the same database.
///
/// We put it next to the DB file so it lives on the same filesystem (avoids
/// odd flock semantics across mount points) and gets cleaned up alongside the
/// DB if a user resets their data directory.
fn migrate_lock_path(db_path: &Path) -> PathBuf {
    let mut p = db_path.to_path_buf();
    let new_name = match p.file_name().and_then(|s| s.to_str()) {
        Some(name) => format!("{name}.migrate.lock"),
        None => "aionui.migrate.lock".to_string(),
    };
    p.set_file_name(new_name);
    p
}

fn retry_startup_file_op<T, F>(operation: &str, path: &Path, mut op: F) -> std::io::Result<T>
where
    F: FnMut() -> std::io::Result<T>,
{
    for (attempt, delay) in STARTUP_FILE_RETRY_DELAYS.iter().enumerate() {
        match op() {
            Ok(value) => return Ok(value),
            Err(e) if is_retryable_startup_file_error(&e) => {
                warn!(
                    operation,
                    path = %path.display(),
                    attempt = attempt + 1,
                    retry_after_ms = delay.as_millis(),
                    raw_os_error = ?e.raw_os_error(),
                    error = %e,
                    "Startup file operation failed; retrying"
                );
                std::thread::sleep(*delay);
            }
            Err(e) => return Err(e),
        }
    }
    op()
}

fn is_retryable_startup_file_error(error: &std::io::Error) -> bool {
    match error.kind() {
        std::io::ErrorKind::Interrupted
        | std::io::ErrorKind::PermissionDenied
        | std::io::ErrorKind::TimedOut
        | std::io::ErrorKind::WouldBlock => true,
        _ => matches!(error.raw_os_error(), Some(5 | 32 | 33)),
    }
}

async fn run_migrations(pool: &SqlitePool) -> Result<(), DbError> {
    run_migrations_staged(pool)
        .await
        .map_err(DatabaseInitError::into_source)
}

async fn run_migrations_staged(pool: &SqlitePool) -> Result<(), DatabaseInitError> {
    // File-backed callers hold a cross-process startup lock before opening the
    // SQLite pool. sqlx-sqlite's Migrate impl has no-op
    // lock()/unlock() and the migrator does list_applied → apply without an
    // outer transaction, so two processes opening the same DB simultaneously
    // (e.g. Electron auto-update spawning v2.1.1 while v2.0.x is still
    // shutting down, or `aioncore doctor` racing the server) can both decide
    // to apply the same version and the slower one's INSERT into
    // `_sqlx_migrations` blows up with `UNIQUE constraint failed:
    // _sqlx_migrations.version`. The outer startup lock also covers
    // schema-repair and connection PRAGMAs before migration execution.
    ensure_schema_columns(pool)
        .await
        .map_err(|e| DatabaseInitError::new("database.schema_repair", e))?;
    // Migration 002 rebuilds tables via RENAME+DROP. Two pragmas are needed:
    // - foreign_keys=OFF: prevents DROP TABLE from triggering ON DELETE CASCADE
    // - legacy_alter_table=ON: prevents ALTER TABLE RENAME from rewriting FK
    //   references in other tables (SQLite 3.26+ rewrites them by default)
    // Both must be set outside a transaction (sqlx wraps each migration in one).
    let mut conn = pool
        .acquire()
        .await
        .map_err(|e| DatabaseInitError::new("database.migration", DbError::Query(e)))?;
    sqlx::query("PRAGMA foreign_keys = OFF; PRAGMA legacy_alter_table = ON")
        .execute(&mut *conn)
        .await
        .map_err(|e| DatabaseInitError::new("database.migration", DbError::Query(e)))?;

    // Idempotent pre-migration repair for migration 030 (`user_scope`): normalize
    // benign historical inconsistencies so 030's fail-hard CHECK(ok=1) assertions
    // do not abort startup (Sentry ELECTRON-31Z / ELECTRON-31X). No-op unless the
    // gate (max applied version == 29) holds. Runs on the migrator's own
    // connection, inside the caller's cross-process startup lock, with
    // foreign_keys already OFF.
    crate::migrate_repair::repair_user_scope_preconditions(&mut conn)
        .await
        .map_err(|e| DatabaseInitError::new("database.migration", e))?;

    let result = run_migrations_with_retry(&mut conn).await.map_err(|e| {
        if let Some(db_version) = e.missing_migration_version() {
            // Downgrade: the DB holds a migration this binary doesn't ship.
            // warn (not error) — the database is intact; the app is just older
            // than the data. Versions are needed at info+ to diagnose from
            // production logs which release the user must return to.
            warn!(
                db_migration_version = db_version,
                app_migration_version = latest_known_migration_version(),
                "Database was created by a newer app version; refusing to open (downgrade detected)"
            );
            DatabaseInitError::new(DATABASE_NEWER_THAN_APP_STAGE, e)
        } else {
            DatabaseInitError::new("database.migration", e)
        }
    });

    sqlx::query("PRAGMA foreign_keys = ON; PRAGMA legacy_alter_table = OFF")
        .execute(&mut *conn)
        .await
        .map_err(|e| DatabaseInitError::new("database.migration", DbError::Query(e)))?;
    result
}

/// Result of the startup self-check and WAL checkpoint, kept for logging and
/// tests. `(busy, log, checkpointed)` mirrors SQLite's
/// `PRAGMA wal_checkpoint` columns: 0/1 for busy, total WAL frames, frames
/// moved back into the main file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StartupCheckReport {
    checkpoint_busy: i64,
    checkpoint_log: i64,
    checkpoint_done: i64,
    /// WAL byte size before/after. sqlx's prepared-PRAGMA path reports zeros
    /// for the counter columns even when the checkpoint truncates the WAL
    /// (observed in tests), so these sizes are the reliable effect evidence.
    wal_bytes_before: u64,
    wal_bytes_after: u64,
}

/// How the startup self-check is driven for this launch (P5-1646 / REQ-066).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartupCheckMode {
    /// `AIONUI_DB_STARTUP_CHECK=0|false|no|off`: skip quick check AND checkpoint.
    Off,
    /// Unset / empty / unrecognized: decide from the sidecar state file.
    Auto,
    /// `AIONUI_DB_STARTUP_CHECK=1|true|yes|on`: always run the full check.
    Force,
}

/// Legacy predicate kept for tests: `true` unless explicitly Off.
#[cfg(test)]
fn startup_check_enabled_from(value: Option<&str>) -> bool {
    parse_startup_check_mode(value) != StartupCheckMode::Off
}

fn parse_startup_check_mode(value: Option<&str>) -> StartupCheckMode {
    match value {
        Some(raw) => match raw.trim().to_ascii_lowercase().as_str() {
            "0" | "false" | "no" | "off" => StartupCheckMode::Off,
            "1" | "true" | "yes" | "on" => StartupCheckMode::Force,
            _ => StartupCheckMode::Auto,
        },
        None => StartupCheckMode::Auto,
    }
}

fn startup_check_mode() -> StartupCheckMode {
    parse_startup_check_mode(std::env::var(DB_STARTUP_CHECK_ENV).ok().as_deref())
}

/// What [`decide_startup_check`] decided for this launch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StartupCheckPlan {
    /// Skip both the integrity check and the WAL checkpoint (env Off only).
    skip_all: bool,
    /// Run `PRAGMA quick_check` (escalating to `PRAGMA integrity_check` on failure).
    run_integrity: bool,
    /// Stable reason label that is logged and asserted by tests.
    reason: &'static str,
}

/// Outcome of [`run_startup_self_check_at`], kept for tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StartupCheckOutcome {
    plan: StartupCheckPlan,
    checkpoint: Option<StartupCheckReport>,
}

/// Sidecar state of the startup self-check (`{db_file}.startup-check.json`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct StartupCheckState {
    version: u32,
    #[serde(default)]
    last_full_check_ms: i64,
    #[serde(default)]
    starts_since_full_check: u64,
    #[serde(default)]
    clean_shutdown: bool,
    #[serde(default)]
    clean_shutdown_ms: i64,
}

impl StartupCheckState {
    fn empty() -> Self {
        Self {
            version: STARTUP_CHECK_STATE_VERSION,
            last_full_check_ms: 0,
            starts_since_full_check: 0,
            clean_shutdown: false,
            clean_shutdown_ms: 0,
        }
    }
}

/// Path of the sidecar state file for `db_path` (`aionui-backend.db` ->
/// `aionui-backend.db.startup-check.json` in the same directory).
fn startup_check_state_path(db_path: &Path) -> PathBuf {
    let mut p = db_path.to_path_buf();
    let new_name = match p.file_name().and_then(|s| s.to_str()) {
        Some(name) => format!("{name}{STARTUP_CHECK_STATE_SUFFIX}"),
        None => "aionui.startup-check.json".to_string(),
    };
    p.set_file_name(new_name);
    p
}

/// Read the sidecar state. A missing file, unreadable JSON or an unknown
/// schema version all yield `None` (conservative: the caller treats that as
/// "run the full check").
fn read_startup_check_state(db_path: &Path) -> Option<StartupCheckState> {
    let path = startup_check_state_path(db_path);
    let raw = std::fs::read_to_string(&path).ok()?;
    let state: StartupCheckState = serde_json::from_str(&raw).ok()?;
    (state.version == STARTUP_CHECK_STATE_VERSION).then_some(state)
}

/// Atomically persist the sidecar state (temp file + rename). Best-effort: a
/// failure is logged and returns `false`, leaving the previous state in place.
/// Callers that must fail closed (the startup path) invalidate the old state
/// with [`remove_startup_check_state`] when this returns `false`.
fn write_startup_check_state(db_path: &Path, state: &StartupCheckState) -> bool {
    let path = startup_check_state_path(db_path);
    let mut tmp_name = path.as_os_str().to_os_string();
    tmp_name.push(".tmp");
    let tmp = PathBuf::from(tmp_name);
    let serialized = match serde_json::to_vec(state) {
        Ok(bytes) => bytes,
        Err(error) => {
            warn!(error = %error, "failed to serialize the database startup-check state");
            return false;
        }
    };
    if let Err(error) = std::fs::write(&tmp, &serialized) {
        warn!(
            path = %tmp.display(),
            error = %error,
            "failed to write the database startup-check state temp file"
        );
        return false;
    }
    if let Err(error) = std::fs::rename(&tmp, &path) {
        if let Err(cleanup_error) = std::fs::remove_file(&tmp) {
            warn!(
                path = %tmp.display(),
                error = %cleanup_error,
                "failed to remove the database startup-check state temp file"
            );
        }
        warn!(
            path = %path.display(),
            error = %error,
            "failed to replace the database startup-check state file"
        );
        return false;
    }
    true
}

/// Remove the sidecar state so the next launch conservatively runs the full
/// check (`None` -> `first_run`). A missing file already means "no state", so
/// `NotFound` counts as success; any other failure is logged and returns
/// `false` (the caller has already recorded the failure that triggered this).
fn remove_startup_check_state(db_path: &Path) -> bool {
    let path = startup_check_state_path(db_path);
    match std::fs::remove_file(&path) {
        Ok(()) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
        Err(error) => {
            warn!(
                path = %path.display(),
                error = %error,
                "failed to remove the database startup-check state file"
            );
            false
        }
    }
}

/// Decide whether this launch runs the full `PRAGMA quick_check` and/or the
/// WAL checkpoint (P5-1646 / REQ-066).
///
/// - `Off`   -> skip both (legacy `AIONUI_DB_STARTUP_CHECK=0` semantics). The
///   caller also clears the sidecar state so a later `Auto` launch re-checks.
/// - `Force` -> always run the integrity check (env opt-in).
/// - `Auto`  -> run on first launch, after an unclean shutdown, when the
///   periodic interval elapsed, or after `max_starts` skipped starts; otherwise
///   skip the quick check (the WAL checkpoint still runs on every startup).
///
/// A residual WAL is NOT a trigger: a WAL left behind after a clean shutdown
/// is normal SQLite state (observed 20,632 B right after `Database::close()`),
/// consistency is guaranteed by WAL recovery, and every startup still runs
/// `PRAGMA wal_checkpoint(TRUNCATE)`. `wal_bytes` stays a log-only field.
fn decide_startup_check(
    mode: StartupCheckMode,
    state: Option<&StartupCheckState>,
    now_ms: i64,
    interval_ms: i64,
    max_starts: u64,
) -> StartupCheckPlan {
    match mode {
        StartupCheckMode::Off => StartupCheckPlan {
            skip_all: true,
            run_integrity: false,
            reason: "disabled_by_env",
        },
        StartupCheckMode::Force => StartupCheckPlan {
            skip_all: false,
            run_integrity: true,
            reason: "forced_by_env",
        },
        StartupCheckMode::Auto => {
            let Some(state) = state else {
                return StartupCheckPlan {
                    skip_all: false,
                    run_integrity: true,
                    reason: "first_run",
                };
            };
            if !state.clean_shutdown {
                return StartupCheckPlan {
                    skip_all: false,
                    run_integrity: true,
                    reason: "unclean",
                };
            }
            if state.last_full_check_ms <= 0 || now_ms.saturating_sub(state.last_full_check_ms) >= interval_ms {
                return StartupCheckPlan {
                    skip_all: false,
                    run_integrity: true,
                    reason: "interval_expired",
                };
            }
            if state.starts_since_full_check >= max_starts {
                return StartupCheckPlan {
                    skip_all: false,
                    run_integrity: true,
                    reason: "starts_expired",
                };
            }
            StartupCheckPlan {
                skip_all: false,
                run_integrity: false,
                reason: "clean_fresh",
            }
        }
    }
}

/// Run `PRAGMA quick_check` (escalating to `PRAGMA integrity_check` on
/// failure). A failed check writes a recoverable copy next to the database and
/// refuses to continue — the same behaviour as the pre-P5-1646 unconditional
/// path.
async fn run_integrity_check(path: &Path, pool: &SqlitePool) -> Result<(), DatabaseInitError> {
    // quick_check is much faster than integrity_check; escalate only on failure
    // so the error log carries the diagnostic detail.
    let quick = match sqlx::query_scalar::<_, String>("PRAGMA quick_check")
        .fetch_one(pool)
        .await
    {
        Ok(result) => result,
        Err(e) => {
            return Err(fail_startup_check(
                path,
                format!("PRAGMA quick_check failed to run: {e}"),
            ));
        }
    };
    if quick.trim() != "ok" {
        let detail = match sqlx::query_scalar::<_, String>("PRAGMA integrity_check")
            .fetch_all(pool)
            .await
        {
            Ok(rows) if !rows.is_empty() => rows.join("; "),
            Ok(_) => "integrity_check returned no rows".to_string(),
            Err(e) => format!("integrity_check failed to run: {e}"),
        };
        return Err(fail_startup_check(
            path,
            format!("PRAGMA quick_check reported corruption: {quick}; integrity_check: {detail}"),
        ));
    }
    Ok(())
}

/// Move the WAL back into the main file so the next open sees one consistent
/// view. TRUNCATE also leaves an empty WAL instead of a growing one.
async fn run_wal_checkpoint(path: &Path, pool: &SqlitePool) -> Result<StartupCheckReport, DatabaseInitError> {
    let wal = sqlite_sidecar_path(path, "-wal");
    let wal_bytes_before = file_size(&wal);
    let (busy, log, checkpointed): (i64, i64, i64) = sqlx::query_as("PRAGMA wal_checkpoint(TRUNCATE)")
        .fetch_one(pool)
        .await
        .map_err(|e| DatabaseInitError::new("database.checkpoint", DbError::Query(e)))?;
    let wal_bytes_after = file_size(&wal);
    if busy != 0 {
        warn!(
            path = %path.display(),
            busy,
            wal_frames = log,
            checkpointed_frames = checkpointed,
            wal_bytes_before,
            wal_bytes_after,
            "Database WAL checkpoint was busy at startup; the WAL was not fully folded into the main file"
        );
    } else {
        info!(
            path = %path.display(),
            wal_frames = log,
            checkpointed_frames = checkpointed,
            wal_bytes_before,
            wal_bytes_after,
            "Database WAL checkpointed at startup"
        );
    }
    Ok(StartupCheckReport {
        checkpoint_busy: busy,
        checkpoint_log: log,
        checkpoint_done: checkpointed,
        wal_bytes_before,
        wal_bytes_after,
    })
}

/// Startup self-check entry point (P5-1646 / REQ-066): reads the sidecar
/// state, decides, runs the conditional integrity check, always folds the WAL
/// (unless the env switches everything Off), and persists the next state.
async fn run_startup_self_check(path: &Path, pool: &SqlitePool) -> Result<StartupCheckOutcome, DatabaseInitError> {
    let mode = startup_check_mode();
    let now_ms = aionui_common::now_ms();
    run_startup_self_check_at(path, pool, mode, now_ms).await
}

async fn run_startup_self_check_at(
    path: &Path,
    pool: &SqlitePool,
    mode: StartupCheckMode,
    now_ms: i64,
) -> Result<StartupCheckOutcome, DatabaseInitError> {
    let previous = read_startup_check_state(path);
    // Log-only diagnostic (see `decide_startup_check`: a residual WAL is not a
    // trigger once the previous shutdown was clean).
    let wal_bytes = file_size(&sqlite_sidecar_path(path, "-wal"));
    let plan = decide_startup_check(
        mode,
        previous.as_ref(),
        now_ms,
        STARTUP_CHECK_INTERVAL_MS,
        STARTUP_CHECK_MAX_STARTS,
    );
    let starts_since_full_check = previous.as_ref().map_or(0, |s| s.starts_since_full_check);
    let last_check_age_ms = previous
        .as_ref()
        .map(|s| s.last_full_check_ms)
        .filter(|ms| *ms > 0)
        .map(|ms| now_ms.saturating_sub(ms));
    info!(
        ran = plan.run_integrity,
        reason = plan.reason,
        wal_bytes,
        starts_since_full_check,
        last_check_age_ms,
        "Database startup self-check decision"
    );
    if plan.skip_all {
        info!("Database startup self-check disabled by {DB_STARTUP_CHECK_ENV}");
        // P5-1759 (REQ-066): an Off launch runs unprotected, so the previous
        // clean marker must not survive it. Dropping the sidecar makes the next
        // Auto launch read `None` -> `first_run`; even after a graceful exit
        // the clean marker is rebuilt from an empty state with
        // `last_full_check_ms == 0` -> `interval_expired`.
        let state_removed = remove_startup_check_state(path);
        info!(
            path = %path.display(),
            state_removed,
            "Database startup-check state cleared for an Off start"
        );
        return Ok(StartupCheckOutcome { plan, checkpoint: None });
    }

    // A failed check returns early WITHOUT touching the sidecar state, so the
    // previous (unclean / expired) state keeps the check armed for next launch.
    if plan.run_integrity {
        run_integrity_check(path, pool).await?;
    }
    let report = run_wal_checkpoint(path, pool).await?;

    let next_state = StartupCheckState {
        version: STARTUP_CHECK_STATE_VERSION,
        last_full_check_ms: if plan.run_integrity {
            now_ms
        } else {
            previous.as_ref().map_or(0, |s| s.last_full_check_ms)
        },
        starts_since_full_check: if plan.run_integrity {
            0
        } else {
            starts_since_full_check.saturating_add(1)
        },
        clean_shutdown: false,
        clean_shutdown_ms: previous.as_ref().map_or(0, |s| s.clean_shutdown_ms),
    };
    // P5-1759 (REQ-066): fail closed. If the new unclean state cannot be
    // persisted, the previous state file may still say `clean_shutdown=true`;
    // remove it so the next launch reads `None` -> `first_run` and re-checks.
    if !write_startup_check_state(path, &next_state) {
        let state_removed = remove_startup_check_state(path);
        warn!(
            path = %path.display(),
            state_removed,
            "failed to persist the database startup-check state; dropped the previous state to force a full check on the next launch"
        );
    }

    Ok(StartupCheckOutcome {
        plan,
        checkpoint: Some(report),
    })
}

/// Record a successful graceful shutdown in the sidecar state so the next
/// start may skip the full `quick_check`. Called from the server's
/// graceful-shutdown tail only after `Database::close()` completed.
///
/// A write failure returns `false` and leaves the previous state in place; that
/// is fail-safe because a running session has already persisted
/// `clean_shutdown=false`, so the next launch re-checks (`unclean`).
fn mark_clean_shutdown_at(db_path: &Path) -> bool {
    let mut state = read_startup_check_state(db_path).unwrap_or_else(StartupCheckState::empty);
    state.version = STARTUP_CHECK_STATE_VERSION;
    state.clean_shutdown = true;
    state.clean_shutdown_ms = aionui_common::now_ms();
    if !write_startup_check_state(db_path, &state) {
        return false;
    }
    info!(path = %db_path.display(), "Database clean-shutdown marker recorded");
    true
}

/// Legacy/full entry point kept for tests: `enabled=true` runs the
/// unconditional integrity check + checkpoint (the pre-P5-1646 behaviour);
/// `enabled=false` skips both.
#[cfg(test)]
async fn run_startup_check(
    path: &Path,
    pool: &SqlitePool,
    enabled: bool,
) -> Result<Option<StartupCheckReport>, DatabaseInitError> {
    if !enabled {
        info!("Database startup self-check disabled by {DB_STARTUP_CHECK_ENV}");
        return Ok(None);
    }
    run_integrity_check(path, pool).await?;
    Ok(Some(run_wal_checkpoint(path, pool).await?))
}

fn file_size(path: &Path) -> u64 {
    std::fs::metadata(path).map(|meta| meta.len()).unwrap_or(0)
}

/// Log the failure with its path and write a recoverable copy before returning
/// the error, so nothing is repaired or discarded silently.
fn fail_startup_check(path: &Path, detail: String) -> DatabaseInitError {
    let backup = match backup_database_files(path) {
        Ok(dir) => Some(dir),
        Err(e) => {
            error!(
                path = %path.display(),
                error = %e,
                "Database startup self-check failed and the recoverable copy could not be written"
            );
            None
        }
    };
    error!(
        path = %path.display(),
        backup_path = backup.as_ref().map(|p| p.display().to_string()),
        detail = %detail,
        "Database startup self-check failed; refusing to continue on an inconsistent database"
    );
    let message = match backup {
        Some(dir) => format!(
            "Database startup self-check failed: {detail}. \
             A recoverable copy of the database files was written to {}; the app will not run on the unchecked database.",
            dir.display()
        ),
        None => format!("Database startup self-check failed: {detail}"),
    };
    DatabaseInitError::new(DATABASE_STARTUP_CHECK_STAGE, DbError::Init(message))
}

/// Copy `*.db`, `*.db-wal` and `*.db-shm` (whichever exist) into a fresh
/// timestamped directory next to the database.
///
/// The directory is `{file}.startup-backup-{unix_ms}`, with a `-N` suffix if two
/// attempts land in the same millisecond, so an older copy is never overwritten.
fn backup_database_files(path: &Path) -> std::io::Result<PathBuf> {
    let file_name = path.file_name().and_then(|name| name.to_str()).unwrap_or("database.db");
    let stamp = aionui_common::now_ms();
    let mut dir = path.with_file_name(format!("{file_name}.startup-backup-{stamp}"));
    let mut attempt = 1;
    while dir.exists() {
        dir = path.with_file_name(format!("{file_name}.startup-backup-{stamp}-{attempt}"));
        attempt += 1;
    }
    std::fs::create_dir_all(&dir)?;
    for source in [
        path.to_path_buf(),
        sqlite_sidecar_path(path, "-wal"),
        sqlite_sidecar_path(path, "-shm"),
    ] {
        if !source.exists() {
            continue;
        }
        let Some(name) = source.file_name() else {
            continue;
        };
        std::fs::copy(&source, dir.join(name))?;
    }
    Ok(dir)
}

/// `foo.db` + `-wal` -> `foo.db-wal` (SQLite appends to the full file name).
fn sqlite_sidecar_path(path: &Path, suffix: &str) -> PathBuf {
    let mut raw = path.as_os_str().to_os_string();
    raw.push(suffix);
    PathBuf::from(raw)
}

/// Run sqlx migrations with one retry on `_sqlx_migrations` UNIQUE conflict.
///
/// The advisory file lock above already serialises well-behaved processes,
/// but a UNIQUE conflict can still leak through when:
/// - flock() failed (network FS, sandbox restrictions) and we proceeded.
/// - Two processes that both bypassed the lock raced.
///
/// In every UNIQUE-conflict scenario the failing migration's transaction was
/// rolled back, so re-running `sqlx::migrate!().run` is safe: the second
/// pass sees the row that the winner committed, checksum matches (same
/// shipped binary), and the migration is treated as already applied.
async fn run_migrations_with_retry(conn: &mut sqlx::SqliteConnection) -> Result<(), DbError> {
    let mut attempt = 0usize;
    loop {
        attempt += 1;
        match DB_MIGRATOR.run(&mut *conn).await {
            Ok(()) => return Ok(()),
            Err(e) if is_migrations_table_unique_conflict(&e) => {
                if attempt >= MIGRATION_RECOVERY_MAX_ATTEMPTS {
                    return Err(DbError::Migration(e));
                }
                warn!(
                    attempt,
                    "Concurrent migrator detected (UNIQUE conflict on _sqlx_migrations); retrying"
                );
            }
            Err(sqlx::migrate::MigrateError::VersionMismatch(version)) => {
                if attempt >= MIGRATION_RECOVERY_MAX_ATTEMPTS {
                    warn!(
                        version,
                        attempt, "Migration checksum recovery attempts exhausted; returning VersionMismatch"
                    );
                    return Err(DbError::Migration(sqlx::migrate::MigrateError::VersionMismatch(
                        version,
                    )));
                }
                let aligned = align_eol_only_migration_checksums(&mut *conn, version).await?;
                if aligned > 0 {
                    warn!(
                        version,
                        aligned,
                        "Aligned {} applied migration checksum(s) differing only by LF/CRLF line endings; retrying",
                        aligned
                    );
                    continue;
                }
                if version == MCP_SCHEMA_RECONCILIATION_MIGRATION_VERSION
                    && align_reconciled_mcp_migration_checksum(&mut *conn).await?
                {
                    warn!(
                        version = MCP_SCHEMA_RECONCILIATION_MIGRATION_VERSION,
                        "Aligned checksum for reconciled MCP migration {}; retrying",
                        MCP_SCHEMA_RECONCILIATION_MIGRATION_VERSION
                    );
                    continue;
                }
                return Err(DbError::Migration(sqlx::migrate::MigrateError::VersionMismatch(
                    version,
                )));
            }
            Err(e) => return Err(DbError::Migration(e)),
        }
    }
}

/// Detect the specific "another process inserted this version first" error.
///
/// sqlx wraps the SQLite error inside `MigrateError::Execute(sqlx::Error)`.
/// We match on the textual message rather than the SQLite extended error code
/// because sqlx loses the structured code by the time it bubbles up here.
fn is_migrations_table_unique_conflict(err: &sqlx::migrate::MigrateError) -> bool {
    let msg = err.to_string();
    msg.contains("UNIQUE constraint failed: _sqlx_migrations.version")
}

/// RAII guard that holds an exclusive file lock for the lifetime of the
/// migration run. Drop unlocks and best-effort closes the file handle.
struct MigrateLockGuard {
    file: std::fs::File,
}

impl MigrateLockGuard {
    fn acquire(path: &Path) -> std::io::Result<Self> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)?;
        // Blocking lock — fs2 has no async variant. We're inside an async
        // context but startup blocks anyway and the critical section is
        // bounded (single-process migration run), so this is acceptable.
        FileExt::lock_exclusive(&file)?;
        Ok(Self { file })
    }
}

impl Drop for MigrateLockGuard {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.file);
    }
}

/// Ensure columns expected by Rust models exist in the database.
///
/// `CREATE TABLE IF NOT EXISTS` does not modify existing tables, so columns
/// added after a table was first created may be missing. This function
/// safely adds any missing columns via `ALTER TABLE ADD COLUMN`.
async fn ensure_schema_columns(pool: &SqlitePool) -> Result<(), DbError> {
    reconcile_mcp_server_schema(pool).await?;
    crate::legacy_handoff::ensure_legacy_handoff_schema(pool).await?;
    Ok(())
}

async fn reconcile_mcp_server_schema(pool: &SqlitePool) -> Result<(), DbError> {
    let table_exists: bool =
        sqlx::query_scalar("SELECT COUNT(*) > 0 FROM sqlite_master WHERE type='table' AND name='mcp_servers'")
            .fetch_one(pool)
            .await
            .map_err(DbError::Query)?;
    if !table_exists {
        return Ok(());
    }

    let has_status: bool =
        sqlx::query_scalar("SELECT COUNT(*) > 0 FROM pragma_table_info('mcp_servers') WHERE name = 'status'")
            .fetch_one(pool)
            .await
            .map_err(DbError::Query)?;
    let has_last_test_status: bool =
        sqlx::query_scalar("SELECT COUNT(*) > 0 FROM pragma_table_info('mcp_servers') WHERE name = 'last_test_status'")
            .fetch_one(pool)
            .await
            .map_err(DbError::Query)?;

    let has_deleted_at: bool =
        sqlx::query_scalar("SELECT COUNT(*) > 0 FROM pragma_table_info('mcp_servers') WHERE name = 'deleted_at'")
            .fetch_one(pool)
            .await
            .map_err(DbError::Query)?;

    let clean_pre_migration = has_status && !has_last_test_status && !has_deleted_at;
    if clean_pre_migration {
        return Ok(());
    }

    if has_status && !has_last_test_status {
        sqlx::query("ALTER TABLE mcp_servers RENAME COLUMN status TO last_test_status")
            .execute(pool)
            .await
            .map_err(DbError::Query)?;
        info!("Renamed mcp_servers.status to last_test_status");
    } else if !has_status && !has_last_test_status {
        sqlx::query("ALTER TABLE mcp_servers ADD COLUMN last_test_status TEXT NOT NULL DEFAULT 'disconnected'")
            .execute(pool)
            .await
            .map_err(DbError::Query)?;
        info!("Added missing column mcp_servers.last_test_status");
    }

    if !has_deleted_at {
        sqlx::query("ALTER TABLE mcp_servers ADD COLUMN deleted_at INTEGER")
            .execute(pool)
            .await
            .map_err(DbError::Query)?;
        info!("Added missing column mcp_servers.deleted_at");
    }

    sqlx::query("CREATE INDEX IF NOT EXISTS idx_mcp_servers_deleted_at ON mcp_servers(deleted_at)")
        .execute(pool)
        .await
        .map_err(DbError::Query)?;

    record_reconciled_mcp_migration(pool).await?;

    Ok(())
}

async fn record_reconciled_mcp_migration(pool: &SqlitePool) -> Result<(), DbError> {
    let Some(migration) = DB_MIGRATOR
        .iter()
        .find(|migration| migration.version == MCP_SCHEMA_RECONCILIATION_MIGRATION_VERSION)
    else {
        return Ok(());
    };

    sqlx::query(
        r#"
CREATE TABLE IF NOT EXISTS _sqlx_migrations (
    version BIGINT PRIMARY KEY,
    description TEXT NOT NULL,
    installed_on TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    success BOOLEAN NOT NULL,
    checksum BLOB NOT NULL,
    execution_time BIGINT NOT NULL
)
        "#,
    )
    .execute(pool)
    .await
    .map_err(DbError::Query)?;

    let already_applied: bool =
        sqlx::query_scalar("SELECT COUNT(*) > 0 FROM _sqlx_migrations WHERE version = ? AND success = 1")
            .bind(MCP_SCHEMA_RECONCILIATION_MIGRATION_VERSION)
            .fetch_one(pool)
            .await
            .map_err(DbError::Query)?;
    if already_applied {
        return Ok(());
    }

    sqlx::query(
        r#"
INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
VALUES (?, ?, TRUE, ?, 0)
        "#,
    )
    .bind(migration.version)
    .bind(&*migration.description)
    .bind(&*migration.checksum)
    .execute(pool)
    .await
    .map_err(DbError::Query)?;
    info!("Recorded reconciled MCP schema migration {}", migration.version);
    Ok(())
}

async fn align_reconciled_mcp_migration_checksum(conn: &mut sqlx::SqliteConnection) -> Result<bool, DbError> {
    let has_status: bool =
        sqlx::query_scalar("SELECT COUNT(*) > 0 FROM pragma_table_info('mcp_servers') WHERE name = 'status'")
            .fetch_one(&mut *conn)
            .await
            .map_err(DbError::Query)?;
    let has_last_test_status: bool =
        sqlx::query_scalar("SELECT COUNT(*) > 0 FROM pragma_table_info('mcp_servers') WHERE name = 'last_test_status'")
            .fetch_one(&mut *conn)
            .await
            .map_err(DbError::Query)?;
    let has_deleted_at: bool =
        sqlx::query_scalar("SELECT COUNT(*) > 0 FROM pragma_table_info('mcp_servers') WHERE name = 'deleted_at'")
            .fetch_one(&mut *conn)
            .await
            .map_err(DbError::Query)?;

    if has_status || !has_last_test_status || !has_deleted_at {
        return Ok(false);
    }

    let Some(migration) = DB_MIGRATOR
        .iter()
        .find(|migration| migration.version == MCP_SCHEMA_RECONCILIATION_MIGRATION_VERSION)
    else {
        return Ok(false);
    };

    let updated = sqlx::query("UPDATE _sqlx_migrations SET checksum = ? WHERE version = ?")
        .bind(&*migration.checksum)
        .bind(MCP_SCHEMA_RECONCILIATION_MIGRATION_VERSION)
        .execute(&mut *conn)
        .await
        .map_err(DbError::Query)?;

    Ok(updated.rows_affected() > 0)
}

fn eol_variant_checksums(migration: &sqlx::migrate::Migration) -> (Vec<u8>, Vec<u8>) {
    let lf = migration.sql.replace("\r\n", "\n");
    let crlf = lf.replace('\n', "\r\n");
    let checksum_for = |sql: String| -> Vec<u8> {
        sqlx::migrate::Migration::new(
            migration.version,
            migration.description.clone(),
            migration.migration_type,
            std::borrow::Cow::Owned(sql),
            migration.no_tx,
        )
        .checksum
        .into_owned()
    };
    (checksum_for(lf), checksum_for(crlf))
}

fn eol_variant_checksum_matches(migration: &sqlx::migrate::Migration, stored: &[u8]) -> bool {
    let (lf_checksum, crlf_checksum) = eol_variant_checksums(migration);
    stored == lf_checksum.as_slice() || stored == crlf_checksum.as_slice()
}

/// Reconcile `_sqlx_migrations` checksums when applied migrations differ from the
/// embedded migrator only by LF vs. CRLF line endings (e.g., Windows vs. Unix builds).
///
/// Only runs if `failing_version` itself matches an LF/CRLF-normalized variant of the
/// embedded migration SQL; genuine SQL modifications continue returning `VersionMismatch`.
async fn align_eol_only_migration_checksums(
    conn: &mut sqlx::SqliteConnection,
    failing_version: i64,
) -> Result<usize, DbError> {
    let Some(failing_migration) = DB_MIGRATOR.iter().find(|m| m.version == failing_version) else {
        return Ok(0);
    };

    // Keep the gate read, the applied-row scan and every checksum rewrite in
    // one transaction so a mid-way failure leaves no partially aligned state.
    let mut tx = conn.begin().await.map_err(DbError::Query)?;

    let stored_failing: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT checksum FROM _sqlx_migrations WHERE version = ? AND success = 1")
            .bind(failing_version)
            .fetch_optional(&mut *tx)
            .await
            .map_err(DbError::Query)?;

    let Some(stored_failing) = stored_failing else {
        return Ok(0);
    };

    if !eol_variant_checksum_matches(failing_migration, &stored_failing) {
        return Ok(0);
    }

    let applied: Vec<(i64, Vec<u8>)> =
        sqlx::query_as("SELECT version, checksum FROM _sqlx_migrations WHERE success = 1 ORDER BY version ASC")
            .fetch_all(&mut *tx)
            .await
            .map_err(DbError::Query)?;

    let mut aligned = 0usize;
    for (version, stored_checksum) in applied {
        let Some(migration) = DB_MIGRATOR.iter().find(|m| m.version == version) else {
            continue;
        };
        if stored_checksum.as_slice() == &*migration.checksum {
            continue;
        }
        if !eol_variant_checksum_matches(migration, &stored_checksum) {
            continue;
        }
        let updated = sqlx::query("UPDATE _sqlx_migrations SET checksum = ? WHERE version = ? AND success = 1")
            .bind(&*migration.checksum)
            .bind(version)
            .execute(&mut *tx)
            .await
            .map_err(DbError::Query)?;
        if updated.rows_affected() > 0 {
            aligned += 1;
        }
    }

    tx.commit().await.map_err(DbError::Query)?;
    Ok(aligned)
}

/// Ensure the system default user exists.
///
/// Uses INSERT OR IGNORE so it is safe to call on every startup.
/// The system user has an empty password hash, which signals "needs setup".
/// Username defaults to `admin` — matches the legacy web-host login flow so
/// users upgrading from pre-M6 builds keep the same login username.
async fn ensure_system_user(pool: &SqlitePool) -> Result<(), DbError> {
    let now = aionui_common::now_ms();
    sqlx::query(
        "INSERT OR IGNORE INTO users (id, username, password_hash, created_at, updated_at) \
         VALUES (?, ?, ?, ?, ?)",
    )
    .bind("system_default_user")
    .bind("admin")
    .bind("")
    .bind(now)
    .bind(now)
    .execute(pool)
    .await
    .map_err(DbError::Query)?;
    Ok(())
}

fn ensure_no_interrupted_recovery(path: &Path) -> Result<(), DbError> {
    let marker = sqlite_sidecar_path(path, ".recovery-in-progress");
    match std::fs::symlink_metadata(&marker) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(DbError::Init(format!(
            "Failed to check database recovery state: {error}"
        ))),
        Ok(_) => Err(DbError::Init(format!(
            "An interrupted database recovery requires inspection before startup; archive location recorded in {}",
            marker.display(),
        ))),
    }
}

/// Preserve a quiescent database's complete file set before removing any part
/// of it. Callers hold the startup lock and have closed their SQLite pools.
fn archive_database_files(path: &Path, require_database: bool) -> std::io::Result<PathBuf> {
    archive_database_files_with_removal(path, require_database, |original| {
        retry_startup_file_op("remove archived database component", original, || {
            std::fs::remove_file(original)
        })
    })
}

fn archive_database_files_with_removal(
    path: &Path,
    require_database: bool,
    mut remove: impl FnMut(&Path) -> std::io::Result<()>,
) -> std::io::Result<PathBuf> {
    let mut originals = Vec::new();
    // Remove the main file last. Any failure leaves the complete archive and
    // prevents initialization from attaching leftover WAL to a new database.
    for suffix in ["-wal", "-shm", "-journal", ""] {
        if suffix.is_empty() && !require_database {
            continue;
        }
        let original = sqlite_sidecar_path(path, suffix);
        match std::fs::symlink_metadata(&original) {
            Ok(metadata) if metadata.file_type().is_file() => originals.push(original),
            Ok(_) => return Err(std::io::Error::other("database component is not a regular file")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound && !(suffix.is_empty() && require_database) => {}
            Err(error) => return Err(error),
        }
    }
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let prefix = format!("{}.backup.", path.file_name().unwrap_or_default().to_string_lossy());
    let archive = tempfile::Builder::new().prefix(&prefix).tempdir_in(parent)?;
    for original in &originals {
        let mut source = std::fs::File::open(original)?;
        let mut destination = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(archive.path().join(original.file_name().unwrap_or_default()))?;
        std::io::copy(&mut source, &mut destination)?;
        destination.sync_all()?;
    }
    // Keep completed evidence even if removing an original subsequently fails.
    let archive = archive.keep();
    info!(backup_path = %archive.display(), "Database and journal files archived before rebuild");
    // Persist intent before the first removal. A crash or failed rollback must
    // never allow the next ordinary startup to open a main file missing its WAL.
    let marker = sqlite_sidecar_path(path, ".recovery-in-progress");
    let mut marker_file = OpenOptions::new().write(true).create_new(true).open(&marker)?;
    writeln!(marker_file, "{}", archive.display())?;
    marker_file.sync_all()?;
    drop(marker_file);
    let mut removed = Vec::<&Path>::new();
    for original in &originals {
        if let Err(error) = remove(original) {
            let restored = removed.iter().try_for_each(|removed_path| -> std::io::Result<()> {
                let saved = archive.join(removed_path.file_name().unwrap_or_default());
                let mut source = std::fs::File::open(saved)?;
                // Refuse to overwrite anything unexpectedly created meanwhile.
                let mut destination = OpenOptions::new().write(true).create_new(true).open(removed_path)?;
                std::io::copy(&mut source, &mut destination)?;
                destination.sync_all()
            });
            let resolution = match restored {
                Ok(()) => match std::fs::remove_file(&marker) {
                    Ok(()) => "removed components restored",
                    Err(_) => "components restored; marker cleanup failed, startup remains blocked",
                },
                Err(_) => "component restoration failed; startup remains blocked",
            };
            return Err(std::io::Error::new(
                error.kind(),
                format!("{resolution}; archive retained at {}: {error}", archive.display()),
            ));
        }
        removed.push(original);
    }
    // The caller clears the marker only after a valid replacement has been
    // published. A crash between removing files and rebuilding remains blocked.
    Ok(archive)
}

async fn recover_and_retry(path: &Path, original_error: DbError) -> Result<Database, DatabaseInitError> {
    let backup_path = archive_database_files(path, true).map_err(|e| {
        DatabaseInitError::new(
            "database.recovery",
            DbError::Init(format!(
                "Recovery failed: could not backup corrupted database: {e}. \
                 Original error: {original_error}"
            )),
        )
    })?;

    match try_init_file_staged(path).await {
        Ok(db) => {
            if let Err(error) = std::fs::remove_file(sqlite_sidecar_path(path, ".recovery-in-progress")) {
                db.close().await;
                return Err(DatabaseInitError::new(
                    "database.recovery",
                    DbError::Init(format!(
                        "Recovery replacement is valid but finalization failed: {error}"
                    )),
                ));
            }
            warn!(
                code = "BOOTSTRAP_RECOVERED_DATABASE_CORRUPTION",
                stage = "database.recovery",
                backup_path = %backup_path.display(),
                "Database recovered after corruption-like startup failure"
            );
            Ok(db)
        }
        Err(retry_err) => Err(DatabaseInitError::new(
            "database.recovery",
            DbError::Init(format!(
                "Recovery failed after backup: {retry_err}. Original error: {original_error}"
            )),
        )),
    }
}

fn should_attempt_recovery(err: &DbError) -> bool {
    match err {
        DbError::Migration(sqlx::migrate::MigrateError::VersionMismatch(_)) => false,
        DbError::Migration(_) => is_corruption_like_error(err),
        DbError::NotFound(_) | DbError::Conflict(_) => false,
        DbError::Query(_) | DbError::Init(_) => is_corruption_like_error(err),
    }
}

fn is_corruption_like_error(err: &DbError) -> bool {
    let message = err.to_string().to_ascii_lowercase();

    [
        "sqlite_corrupt",
        "database disk image is malformed",
        "file is not a database",
        "sqlite_notadb",
        "malformed database schema",
    ]
    .iter()
    .any(|needle| message.contains(needle))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovery_removal_failure_restores_already_removed_components() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("recover.db");
        for (suffix, contents) in [("", "main"), ("-wal", "committed-wal"), ("-shm", "index")] {
            std::fs::write(sqlite_sidecar_path(&path, suffix), contents).unwrap();
        }
        let mut attempts = 0;
        let result = archive_database_files_with_removal(&path, true, |component| {
            attempts += 1;
            if attempts == 2 {
                Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "injected sharing violation",
                ))
            } else {
                std::fs::remove_file(component)
            }
        });
        assert!(result.unwrap_err().to_string().contains("restored"));
        for (suffix, contents) in [("", "main"), ("-wal", "committed-wal"), ("-shm", "index")] {
            assert_eq!(
                std::fs::read(sqlite_sidecar_path(&path, suffix)).unwrap(),
                contents.as_bytes()
            );
        }
        assert!(!sqlite_sidecar_path(&path, ".recovery-in-progress").exists());
    }

    #[tokio::test]
    async fn incomplete_recovery_restoration_blocks_normal_startup() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("recover.db");
        let connection = rusqlite::Connection::open(&path).unwrap();
        connection.execute_batch("CREATE TABLE retained(value TEXT)").unwrap();
        drop(connection);
        std::fs::write(sqlite_sidecar_path(&path, "-wal"), b"committed-wal").unwrap();
        std::fs::write(sqlite_sidecar_path(&path, "-shm"), b"index").unwrap();
        let mut attempts = 0;
        archive_database_files_with_removal(&path, true, |component| {
            attempts += 1;
            if attempts == 2 {
                // Make restoring the removed WAL fail without replacing an
                // unexpected new path created by another actor.
                std::fs::create_dir(sqlite_sidecar_path(&path, "-wal")).unwrap();
                Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "injected sharing violation",
                ))
            } else {
                std::fs::remove_file(component)
            }
        })
        .unwrap_err();
        assert!(sqlite_sidecar_path(&path, ".recovery-in-progress").exists());
        let error = init_database(&path).await.unwrap_err();
        assert!(error.to_string().contains("interrupted database recovery"));
    }

    #[tokio::test]
    async fn recovery_archive_retains_the_complete_wal_database() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path().join("fixture.db");
        let path = dir.path().join("recover.db");
        let connection = rusqlite::Connection::open(&fixture).unwrap();
        connection
            .execute_batch(
                "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
                 CREATE TABLE retained(value TEXT); INSERT INTO retained VALUES ('checkpointed');
                 PRAGMA wal_checkpoint(TRUNCATE); INSERT INTO retained VALUES ('wal-commit');",
            )
            .unwrap();
        // Capture a quiescent crash image while a connection retains its WAL.
        // This test calls the real authorized recovery operation directly;
        // corruption recognition is covered by the lifecycle integration tests.
        for suffix in ["", "-wal", "-shm"] {
            std::fs::copy(
                format!("{}{suffix}", fixture.display()),
                format!("{}{suffix}", path.display()),
            )
            .unwrap();
        }
        drop(connection);
        let original_wal = std::fs::read(format!("{}-wal", path.display())).unwrap();
        let db = recover_and_retry(&path, DbError::Init("synthetic corruption".into()))
            .await
            .unwrap();
        db.close().await;
        let archive = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|entry| entry.file_name().unwrap().to_string_lossy().contains(".backup."))
            .unwrap();
        let archived_db = if archive.is_dir() {
            archive.join("recover.db")
        } else {
            archive
        };
        let archived_wal = std::fs::read(format!("{}-wal", archived_db.display()))
            .expect("recovery must archive the WAL with the same database basename");
        assert_eq!(archived_wal, original_wal);
        let saved = rusqlite::Connection::open(&archived_db).unwrap();
        let count: i64 = saved
            .query_row("SELECT count(*) FROM retained", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 2);
    }

    #[tokio::test]
    async fn recovery_archive_failure_does_not_replace_original_database() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("recover.db");
        std::fs::write(&path, b"preserve original malformed database").unwrap();
        std::fs::create_dir(format!("{}-wal", path.display())).unwrap();
        let error = recover_and_retry(&path, DbError::Init("synthetic corruption".into()))
            .await
            .unwrap_err();
        assert_eq!(error.stage(), "database.recovery");
        assert_eq!(std::fs::read(&path).unwrap(), b"preserve original malformed database");
    }

    #[test]
    fn recovery_skips_migration_version_mismatch() {
        let err = DbError::Migration(sqlx::migrate::MigrateError::VersionMismatch(6));

        assert!(
            !should_attempt_recovery(&err),
            "migration checksum mismatch must not trigger recovery"
        );
    }

    #[test]
    fn recovery_skips_lock_contention_errors() {
        let err = DbError::Init("database is locked".into());

        assert!(
            !should_attempt_recovery(&err),
            "lock contention must not trigger recovery"
        );
    }

    #[test]
    fn recovery_allows_corruption_like_errors() {
        let err = DbError::Init("database disk image is malformed".into());

        assert!(
            should_attempt_recovery(&err),
            "corruption-like failures should trigger recovery"
        );
    }

    #[test]
    fn recovery_allows_corruption_like_migration_errors_when_authorized() {
        let err = DbError::Migration(sqlx::migrate::MigrateError::ExecuteMigration(
            sqlx::Error::Protocol("database disk image is malformed".into()),
            13,
        ));

        assert!(should_attempt_recovery(&err));
    }

    #[test]
    fn recovery_skips_non_corruption_migration_errors() {
        let err = DbError::Migration(sqlx::migrate::MigrateError::ExecuteMigration(
            sqlx::Error::Protocol("UNIQUE constraint failed: tasks.id".into()),
            13,
        ));

        assert!(!should_attempt_recovery(&err));
    }

    #[tokio::test]
    async fn migration_preserves_fk_references() {
        let db = init_database_memory().await.unwrap();
        let pool = db.pool();

        let fk_table: String = sqlx::query_scalar(
            "SELECT \"table\" FROM pragma_foreign_key_list('messages') WHERE \"from\"='conversation_id'",
        )
        .fetch_one(pool)
        .await
        .unwrap();

        assert_eq!(fk_table, "conversations");
    }

    // P5-1441 A1: init_database_memory reuses a serialized migrated template.
    #[tokio::test]
    async fn memory_template_carries_full_schema_and_isolated_copies() {
        clear_memory_template();
        let first = init_database_memory().await.unwrap();
        let second = init_database_memory().await.unwrap();

        for db in [&first, &second] {
            let pool = db.pool();
            let latest: i64 = sqlx::query_scalar("SELECT MAX(version) FROM _sqlx_migrations")
                .fetch_one(pool)
                .await
                .unwrap();
            assert_eq!(Some(latest), latest_known_migration_version());
            let applied: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM _sqlx_migrations")
                .fetch_one(pool)
                .await
                .unwrap();
            assert_eq!(applied as usize, DB_MIGRATOR.iter().count());
            let system_user: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM users WHERE id = 'system_default_user'")
                .fetch_one(pool)
                .await
                .unwrap();
            assert_eq!(system_user, 1, "template must include the system user");
            let fk_on: i64 = sqlx::query_scalar("PRAGMA foreign_keys").fetch_one(pool).await.unwrap();
            assert_eq!(fk_on, 1, "foreign_keys must stay enabled on deserialized connections");
        }

        // Each caller receives an independent copy: writes never leak across DBs.
        sqlx::query("INSERT INTO users (id, username, password_hash, created_at, updated_at) VALUES (?, ?, ?, ?, ?)")
            .bind("template_iso_user")
            .bind("template_iso_user")
            .bind("")
            .bind(1_000_i64)
            .bind(1_000_i64)
            .execute(first.pool())
            .await
            .unwrap();
        let leaked: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM users WHERE id = ?")
            .bind("template_iso_user")
            .fetch_one(second.pool())
            .await
            .unwrap();
        assert_eq!(leaked, 0, "deserialized copies must not share state");
    }

    #[tokio::test]
    async fn memory_template_rejects_invalid_or_stale_images() {
        let err = init_database_memory_from_template(b"not a database").await.unwrap_err();
        assert!(err.to_string().contains("SQLite header"), "{err}");

        // Valid header, corrupt body: either deserialize or the schema-version
        // check must reject it so callers fall back to full migrations.
        let mut corrupt = SQLITE_HEADER.to_vec();
        corrupt.extend_from_slice(&[0u8; 256]);
        assert!(init_database_memory_from_template(&corrupt).await.is_err());

        // A real template validates against the embedded migrator.
        let template = build_memory_template().await.unwrap();
        let db = init_database_memory_from_template(&template).await.unwrap();
        let latest: i64 = sqlx::query_scalar("SELECT MAX(version) FROM _sqlx_migrations")
            .fetch_one(db.pool())
            .await
            .unwrap();
        assert_eq!(Some(latest), latest_known_migration_version());
    }

    #[tokio::test]
    async fn memory_template_is_safe_for_concurrent_first_use() {
        clear_memory_template();
        let (a, b, c, d) = tokio::join!(
            init_database_memory(),
            init_database_memory(),
            init_database_memory(),
            init_database_memory()
        );
        for db in [a.unwrap(), b.unwrap(), c.unwrap(), d.unwrap()] {
            let user: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM users WHERE id = 'system_default_user'")
                .fetch_one(db.pool())
                .await
                .unwrap();
            assert_eq!(user, 1);
        }
    }

    #[test]
    fn memory_template_cache_path_tracks_migration_set() {
        let path = memory_template_cache_path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        assert!(name.starts_with(&format!("template-v{MEMORY_TEMPLATE_FORMAT_VERSION}-")));
        assert!(name.ends_with(".sqlite"));
        assert_eq!(path, memory_template_cache_path(), "deterministic across calls");
    }

    #[test]
    fn discard_memory_template_file_removes_and_tolerates_missing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("template.sqlite");
        std::fs::write(&path, b"garbage").unwrap();
        assert!(path.exists());
        discard_memory_template_file(&path);
        assert!(!path.exists(), "invalid cache file must be removed");
        // A second call (or a file already removed by a sibling process) is benign.
        discard_memory_template_file(&path);
    }

    #[tokio::test]
    async fn stale_cache_file_is_discarded_and_rebuilt() {
        let dir = tempfile::tempdir().unwrap();
        let cache_path = memory_template_cache_path_in(dir.path());
        std::fs::create_dir_all(cache_path.parent().unwrap()).unwrap();
        let mut corrupt = SQLITE_HEADER.to_vec();
        corrupt.extend_from_slice(&[0u8; 256]);
        std::fs::write(&cache_path, &corrupt).unwrap();

        clear_memory_template();
        let db = init_database_memory_with_cache_dir(dir.path()).await.unwrap();
        let latest: i64 = sqlx::query_scalar("SELECT MAX(version) FROM _sqlx_migrations")
            .fetch_one(db.pool())
            .await
            .unwrap();
        assert_eq!(Some(latest), latest_known_migration_version());
        assert!(
            !cache_path.exists(),
            "the invalid cache file is discarded after falling back to fresh migrations"
        );
        db.close().await;

        // The next init rebuilds and publishes a valid template; the one after
        // reuses that file instead of rewriting it.
        clear_memory_template();
        let second = init_database_memory_with_cache_dir(dir.path()).await.unwrap();
        let user: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM users WHERE id = 'system_default_user'")
            .fetch_one(second.pool())
            .await
            .unwrap();
        assert_eq!(user, 1);
        let rebuilt = std::fs::read(&cache_path).expect("rebuilt cache file must be published");
        assert!(rebuilt.starts_with(SQLITE_HEADER));
        let from_file = init_database_memory_from_template(&rebuilt).await.unwrap();
        from_file.close().await;
        second.close().await;

        clear_memory_template();
        let third = init_database_memory_with_cache_dir(dir.path()).await.unwrap();
        third.close().await;
        assert_eq!(
            std::fs::read(&cache_path).unwrap(),
            rebuilt,
            "valid cache is reused, not rewritten"
        );
        clear_memory_template();
    }

    #[test]
    fn migrations_table_unique_conflict_detected_from_message() {
        // Build the same Execute(sqlx::Error) shape that surfaces when two
        // processes race on `INSERT INTO _sqlx_migrations`. The detector has
        // to match on the textual message because the SQLite extended code
        // is not preserved on the path through MigrateError.
        let inner = sqlx::Error::Protocol("UNIQUE constraint failed: _sqlx_migrations.version".to_string());
        let err = sqlx::migrate::MigrateError::Execute(inner);
        assert!(is_migrations_table_unique_conflict(&err));
    }

    #[test]
    fn migrations_table_unique_conflict_ignores_other_errors() {
        let other = sqlx::migrate::MigrateError::VersionMismatch(3);
        assert!(!is_migrations_table_unique_conflict(&other));

        let unrelated = sqlx::migrate::MigrateError::Execute(sqlx::Error::Protocol(
            "UNIQUE constraint failed: users.username".to_string(),
        ));
        assert!(!is_migrations_table_unique_conflict(&unrelated));
    }

    #[test]
    fn migrate_lock_path_sits_next_to_db() {
        let db = Path::new("/var/lib/aionui/aionui-backend.db");
        let lock = migrate_lock_path(db);
        assert_eq!(lock.parent(), db.parent());
        assert_eq!(lock.file_name().unwrap(), "aionui-backend.db.migrate.lock");
    }

    #[test]
    fn startup_file_retry_handles_windows_transient_lock_errors() {
        for code in [5, 32, 33] {
            let err = std::io::Error::from_raw_os_error(code);
            assert!(
                is_retryable_startup_file_error(&err),
                "Windows startup file error {code} should be retryable"
            );
        }
    }

    #[test]
    fn startup_file_retry_rejects_non_transient_errors() {
        let err = std::io::Error::new(std::io::ErrorKind::NotFound, "missing file");
        assert!(!is_retryable_startup_file_error(&err));
    }

    // BUG-073: the startup self-check defaults ON and only an explicit falsy
    // value disables it (rollback switch).
    #[test]
    fn startup_check_defaults_on_and_only_explicit_falsy_values_disable_it() {
        assert!(startup_check_enabled_from(None), "the check must run by default");
        for value in ["0", "false", "FALSE", " no ", "off"] {
            assert!(
                !startup_check_enabled_from(Some(value)),
                "{value:?} must disable the check"
            );
        }
        for value in ["1", "true", "yes", "on", "", "maybe"] {
            assert!(
                startup_check_enabled_from(Some(value)),
                "{value:?} must keep the check enabled"
            );
        }
    }

    // P5-1646 (REQ-066): three-state env parsing.
    #[test]
    fn parse_startup_check_mode_three_states() {
        assert_eq!(parse_startup_check_mode(None), StartupCheckMode::Auto);
        for value in ["0", "false", " FALSE ", "no", "off", "OFF"] {
            assert_eq!(
                parse_startup_check_mode(Some(value)),
                StartupCheckMode::Off,
                "{value:?}"
            );
        }
        for value in ["1", "true", " TRUE ", "yes", "on"] {
            assert_eq!(
                parse_startup_check_mode(Some(value)),
                StartupCheckMode::Force,
                "{value:?}"
            );
        }
        for value in ["", " ", "maybe", "auto"] {
            assert_eq!(
                parse_startup_check_mode(Some(value)),
                StartupCheckMode::Auto,
                "{value:?}"
            );
        }
    }

    fn check_state(clean: bool, last_full_check_ms: i64, starts: u64) -> StartupCheckState {
        StartupCheckState {
            version: STARTUP_CHECK_STATE_VERSION,
            last_full_check_ms,
            starts_since_full_check: starts,
            clean_shutdown: clean,
            clean_shutdown_ms: 0,
        }
    }

    #[test]
    fn decide_startup_check_matrix() {
        let now = 1_800_000_000_000i64;
        let day = 24 * 60 * 60 * 1000i64;
        let interval = 7 * day;
        let max_starts = 30u64;

        // Env Off -> skip everything; Force -> run even when clean + fresh.
        let off = decide_startup_check(StartupCheckMode::Off, None, now, interval, max_starts);
        assert!(off.skip_all && !off.run_integrity && off.reason == "disabled_by_env");
        let fresh = check_state(true, now - 1000, 0);
        let force = decide_startup_check(StartupCheckMode::Force, Some(&fresh), now, interval, max_starts);
        assert!(!force.skip_all && force.run_integrity && force.reason == "forced_by_env");

        // Auto: no state -> first run.
        let first = decide_startup_check(StartupCheckMode::Auto, None, now, interval, max_starts);
        assert!(first.run_integrity && first.reason == "first_run");

        // Auto: clean + fresh -> skip the quick check. A residual WAL is NOT a
        // trigger (see `startup_self_check_planned_modes_force_and_off` for the
        // integration case with a non-empty WAL).
        let skip = decide_startup_check(StartupCheckMode::Auto, Some(&fresh), now, interval, max_starts);
        assert!(!skip.skip_all && !skip.run_integrity && skip.reason == "clean_fresh");

        // Auto: unclean -> run (regardless of WAL state).
        let unclean = decide_startup_check(
            StartupCheckMode::Auto,
            Some(&check_state(false, now - 1000, 0)),
            now,
            interval,
            max_starts,
        );
        assert!(unclean.run_integrity && unclean.reason == "unclean");

        // Auto: clean but never checked yet -> run.
        let never = decide_startup_check(
            StartupCheckMode::Auto,
            Some(&check_state(true, 0, 0)),
            now,
            interval,
            max_starts,
        );
        assert!(never.run_integrity && never.reason == "interval_expired");

        // Auto: interval boundary (exactly 7d) -> expired.
        let expired = decide_startup_check(
            StartupCheckMode::Auto,
            Some(&check_state(true, now - interval, 0)),
            now,
            interval,
            max_starts,
        );
        assert!(expired.run_integrity && expired.reason == "interval_expired");

        // Auto: start-count boundary (30th skipped start) -> run; below -> skip.
        let starts_hit = decide_startup_check(
            StartupCheckMode::Auto,
            Some(&check_state(true, now - 1000, max_starts)),
            now,
            interval,
            max_starts,
        );
        assert!(starts_hit.run_integrity && starts_hit.reason == "starts_expired");
        let starts_below = decide_startup_check(
            StartupCheckMode::Auto,
            Some(&check_state(true, now - 1000, max_starts - 1)),
            now,
            interval,
            max_starts,
        );
        assert!(!starts_below.run_integrity && starts_below.reason == "clean_fresh");
    }

    #[test]
    fn startup_check_state_file_roundtrip_and_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("state-test.db");
        assert!(read_startup_check_state(&db_path).is_none(), "missing state -> None");

        let state = StartupCheckState {
            version: STARTUP_CHECK_STATE_VERSION,
            last_full_check_ms: 1234,
            starts_since_full_check: 7,
            clean_shutdown: true,
            clean_shutdown_ms: 5678,
        };
        assert!(write_startup_check_state(&db_path, &state));
        assert_eq!(read_startup_check_state(&db_path), Some(state.clone()));
        let state_path = startup_check_state_path(&db_path);
        assert!(state_path.exists());
        let mut tmp_name = state_path.as_os_str().to_os_string();
        tmp_name.push(".tmp");
        assert!(
            !PathBuf::from(tmp_name).exists(),
            "atomic write must not leave a temp file"
        );

        // Corrupted JSON -> None.
        std::fs::write(&state_path, "{not json").unwrap();
        assert!(read_startup_check_state(&db_path).is_none());

        // Unknown schema version -> None.
        std::fs::write(
            &state_path,
            r#"{"version":999,"last_full_check_ms":1,"starts_since_full_check":0,"clean_shutdown":true,"clean_shutdown_ms":1}"#,
        )
        .unwrap();
        assert!(read_startup_check_state(&db_path).is_none());

        // mark_clean_shutdown_at flips clean_shutdown and keeps the counters.
        assert!(write_startup_check_state(&db_path, &state));
        assert!(mark_clean_shutdown_at(&db_path));
        let after = read_startup_check_state(&db_path).unwrap();
        assert!(after.clean_shutdown);
        assert!(after.clean_shutdown_ms > 0);
        assert_eq!(after.last_full_check_ms, state.last_full_check_ms);
        assert_eq!(after.starts_since_full_check, state.starts_since_full_check);
    }

    #[tokio::test]
    async fn startup_self_check_skips_after_clean_shutdown_and_reruns_after_unclean() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("conditional.db");

        // 1st start: no state file -> first_run -> integrity check ran; state written.
        let db = init_database(&db_path).await.unwrap();
        let after_first = read_startup_check_state(&db_path).expect("state written after first start");
        assert!(
            after_first.last_full_check_ms > 0,
            "first start must record a full check"
        );
        assert_eq!(after_first.starts_since_full_check, 0);
        assert!(
            !after_first.clean_shutdown,
            "a running session starts with clean_shutdown=false"
        );
        db.close().await;

        // Clean shutdown -> next start skips the quick_check (starts counter increments, last check unchanged).
        assert!(db.mark_clean_shutdown());
        let db = init_database(&db_path).await.unwrap();
        let after_clean = read_startup_check_state(&db_path).expect("state after clean restart");
        assert_eq!(
            after_clean.starts_since_full_check, 1,
            "clean start skipped the quick check"
        );
        assert_eq!(after_clean.last_full_check_ms, after_first.last_full_check_ms);
        assert!(!after_clean.clean_shutdown);
        db.close().await;

        // No clean marker (crash/kill) -> next start runs the full check again.
        let db = init_database(&db_path).await.unwrap();
        let after_unclean = read_startup_check_state(&db_path).expect("state after unclean restart");
        assert_eq!(
            after_unclean.starts_since_full_check, 0,
            "unclean start ran the full check"
        );
        assert!(after_unclean.last_full_check_ms >= after_clean.last_full_check_ms);
        db.close().await;
    }

    #[tokio::test]
    async fn startup_self_check_planned_modes_force_and_off() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("planned.db");
        let db = init_database(&db_path).await.unwrap();
        db.close().await;
        assert!(db.mark_clean_shutdown());
        let now = aionui_common::now_ms();
        let pool = open_file_pool(&db_path).await;
        // A residual WAL after a CLEAN shutdown is normal SQLite state and
        // must NOT force a quick check (P5-1646 fix): write a row so the WAL
        // is definitely non-empty, then expect the clean_fresh -> skip path
        // (the WAL checkpoint still runs).
        sqlx::query("CREATE TABLE wal_probe (x INTEGER NOT NULL)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO wal_probe (x) VALUES (1)")
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            file_size(&sqlite_sidecar_path(&db_path, "-wal")) > 0,
            "test setup: the WAL must be non-empty before the clean_fresh case"
        );

        // clean + fresh + residual WAL + Auto -> skip the integrity check, still checkpoint.
        let auto = run_startup_self_check_at(&db_path, &pool, StartupCheckMode::Auto, now)
            .await
            .unwrap();
        assert_eq!(auto.plan.reason, "clean_fresh");
        assert!(!auto.plan.run_integrity);
        assert!(auto.checkpoint.is_some(), "the WAL checkpoint always runs unless Off");

        // Force -> run the integrity check regardless of the clean state.
        let force = run_startup_self_check_at(&db_path, &pool, StartupCheckMode::Force, now)
            .await
            .unwrap();
        assert_eq!(force.plan.reason, "forced_by_env");
        assert!(force.plan.run_integrity);
        assert!(force.checkpoint.is_some());

        // Off -> skip both the integrity check and the checkpoint (legacy semantics).
        let off = run_startup_self_check_at(&db_path, &pool, StartupCheckMode::Off, now)
            .await
            .unwrap();
        assert_eq!(off.plan.reason, "disabled_by_env");
        assert!(off.plan.skip_all);
        assert!(off.checkpoint.is_none());

        pool.close().await;
    }

    #[tokio::test]
    async fn off_start_removes_existing_state_and_next_auto_runs_full_check() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("off-clean.db");
        let db = init_database(&db_path).await.unwrap();
        db.close().await;
        assert!(db.mark_clean_shutdown());
        assert!(
            read_startup_check_state(&db_path).is_some_and(|state| state.clean_shutdown),
            "test setup: the previous clean exit must leave a clean marker"
        );

        let now = aionui_common::now_ms();
        let pool = open_file_pool(&db_path).await;
        let off = run_startup_self_check_at(&db_path, &pool, StartupCheckMode::Off, now)
            .await
            .unwrap();
        assert_eq!(off.plan.reason, "disabled_by_env");
        assert!(off.checkpoint.is_none());
        assert!(
            read_startup_check_state(&db_path).is_none(),
            "an Off start must not leave the previous clean marker in place"
        );
        assert!(!startup_check_state_path(&db_path).exists());

        // Back to Auto: no state -> first_run -> the full quick_check runs.
        let auto = run_startup_self_check_at(&db_path, &pool, StartupCheckMode::Auto, now)
            .await
            .unwrap();
        assert_eq!(auto.plan.reason, "first_run");
        assert!(auto.plan.run_integrity);
        pool.close().await;
    }

    #[tokio::test]
    async fn off_start_normal_exit_then_auto_still_runs_full_check() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("off-normal-exit.db");
        let db = init_database(&db_path).await.unwrap();
        db.close().await;
        assert!(db.mark_clean_shutdown());

        let now = aionui_common::now_ms();
        let pool = open_file_pool(&db_path).await;
        run_startup_self_check_at(&db_path, &pool, StartupCheckMode::Off, now)
            .await
            .unwrap();
        pool.close().await;

        // A graceful exit after the Off session still records a clean marker,
        // but built from an empty state it carries no full-check timestamp, so
        // it cannot unlock clean_fresh on the next Auto start.
        assert!(mark_clean_shutdown_at(&db_path));
        let state = read_startup_check_state(&db_path).expect("clean marker written from empty state");
        assert!(state.clean_shutdown);
        assert_eq!(
            state.last_full_check_ms, 0,
            "off start cleared the old full-check timestamp"
        );

        let pool = open_file_pool(&db_path).await;
        let auto = run_startup_self_check_at(&db_path, &pool, StartupCheckMode::Auto, now)
            .await
            .unwrap();
        assert_eq!(auto.plan.reason, "interval_expired");
        assert!(auto.plan.run_integrity);
        pool.close().await;
    }

    /// Create a directory at `{state}.tmp` so `write_startup_check_state` fails
    /// at its `fs::write(&tmp, ...)` step on every platform, independent of
    /// file permissions.
    fn block_state_tmp_write(db_path: &Path) -> PathBuf {
        let state_path = startup_check_state_path(db_path);
        let mut tmp_name = state_path.as_os_str().to_os_string();
        tmp_name.push(".tmp");
        let blocker = PathBuf::from(tmp_name);
        std::fs::create_dir(&blocker).unwrap();
        blocker
    }

    #[tokio::test]
    async fn write_state_failure_removes_stale_clean_state() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("write-fail.db");
        let db = init_database(&db_path).await.unwrap();
        db.close().await;
        assert!(db.mark_clean_shutdown());
        assert!(read_startup_check_state(&db_path).is_some_and(|state| state.clean_shutdown));

        let _blocker = block_state_tmp_write(&db_path);
        let now = aionui_common::now_ms();
        let pool = open_file_pool(&db_path).await;
        let first = run_startup_self_check_at(&db_path, &pool, StartupCheckMode::Auto, now)
            .await
            .unwrap();
        assert_eq!(first.plan.reason, "clean_fresh");
        assert!(
            read_startup_check_state(&db_path).is_none(),
            "a failed state write must drop the stale clean marker"
        );
        assert!(!startup_check_state_path(&db_path).exists());

        // The next launch reads no state -> first_run -> full quick_check.
        let second = run_startup_self_check_at(&db_path, &pool, StartupCheckMode::Auto, now)
            .await
            .unwrap();
        assert_eq!(second.plan.reason, "first_run");
        assert!(second.plan.run_integrity);
        pool.close().await;
    }

    #[tokio::test]
    async fn mark_clean_shutdown_failure_leaves_state_and_returns_false() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("mark-fail.db");
        let db = init_database(&db_path).await.unwrap();
        db.close().await;
        let before = read_startup_check_state(&db_path).expect("state written after first start");
        assert!(!before.clean_shutdown);

        let _blocker = block_state_tmp_write(&db_path);
        assert!(
            !mark_clean_shutdown_at(&db_path),
            "a failed clean-marker write must report false"
        );
        assert_eq!(
            read_startup_check_state(&db_path),
            Some(before),
            "a failed clean-marker write must leave the running state untouched"
        );
    }

    async fn open_file_pool(path: &Path) -> SqlitePool {
        // No WAL/journal pragma here: the connect-time pragma touches the
        // schema and would itself fail on a deliberately damaged file, hiding
        // the startup-check path under test.
        let opts = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(false)
            .busy_timeout(Duration::from_millis(BUSY_TIMEOUT_MS));
        PoolOptions::<Sqlite>::new()
            .max_connections(1)
            .connect_with(opts)
            .await
            .expect("open the damaged database")
    }

    fn backup_dirs(parent: &Path) -> Vec<PathBuf> {
        std::fs::read_dir(parent)
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.contains(".startup-backup-"))
            })
            .collect()
    }

    /// Zero every page after the first, leaving the file header (and thus the
    /// ability to open the database) intact. The b-tree pages are destroyed, so
    /// `quick_check` must report corruption instead of `ok`.
    fn damage_every_page_after_the_first(path: &Path) {
        use std::io::{Seek, SeekFrom, Write};
        let mut file = OpenOptions::new().write(true).open(path).unwrap();
        let len = file.metadata().unwrap().len();
        const PAGE_SIZE: u64 = 4096;
        assert!(len > PAGE_SIZE, "the migrated database must span more than one page");
        file.seek(SeekFrom::Start(PAGE_SIZE)).unwrap();
        file.write_all(&vec![0u8; (len - PAGE_SIZE) as usize]).unwrap();
        file.sync_all().unwrap();
    }

    #[tokio::test]
    async fn startup_check_passes_and_checkpoints_a_file_database() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("aionui.db");
        let db = init_database(&path).await.unwrap();
        sqlx::query("CREATE TABLE IF NOT EXISTS startup_probe (x INTEGER NOT NULL)")
            .execute(db.pool())
            .await
            .unwrap();
        sqlx::query("INSERT INTO startup_probe (x) VALUES (1)")
            .execute(db.pool())
            .await
            .unwrap();

        {
            let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
                .fetch_one(db.pool())
                .await
                .unwrap();
            assert_eq!(mode.to_ascii_lowercase(), "wal", "the test needs a WAL database");
        }

        let report = run_startup_check(&path, db.pool(), true)
            .await
            .unwrap()
            .expect("the self-check must run when enabled");

        assert_eq!(report.checkpoint_busy, 0, "{report:?}");
        assert!(
            report.wal_bytes_before > 0,
            "the probe write must leave WAL bytes to fold back: {report:?}"
        );
        assert_eq!(
            report.wal_bytes_after, 0,
            "wal_checkpoint(TRUNCATE) must leave an empty WAL: {report:?}"
        );
        let wal = sqlite_sidecar_path(&path, "-wal");
        if wal.exists() {
            assert_eq!(
                std::fs::metadata(&wal).unwrap().len(),
                0,
                "wal_checkpoint(TRUNCATE) must leave an empty WAL"
            );
        }
        assert!(
            backup_dirs(dir.path()).is_empty(),
            "a healthy database must not be backed up"
        );
        db.close().await;
    }

    #[tokio::test]
    async fn a_corrupt_database_fails_the_startup_check() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("aionui.db");
        let db = init_database(&path).await.unwrap();
        sqlx::query("CREATE TABLE IF NOT EXISTS startup_probe (x INTEGER NOT NULL)")
            .execute(db.pool())
            .await
            .unwrap();
        sqlx::query("INSERT INTO startup_probe (x) VALUES (1)")
            .execute(db.pool())
            .await
            .unwrap();
        db.close().await;
        for side in ["-wal", "-shm"] {
            let _ = std::fs::remove_file(sqlite_sidecar_path(&path, side));
        }
        damage_every_page_after_the_first(&path);

        let pool = open_file_pool(&path).await;
        let err = run_startup_check(&path, &pool, true)
            .await
            .expect_err("a corrupt database must not pass the self-check");
        pool.close().await;

        assert!(
            err.to_string().contains("startup self-check failed"),
            "the error must name the failed check: {err}"
        );
        let dirs = backup_dirs(dir.path());
        assert_eq!(dirs.len(), 1, "exactly one recoverable copy: {dirs:?}");
        assert!(dirs[0].join("aionui.db").exists(), "the main file must be copied");
    }

    /// BUG-197: bound for waiting on the OS to release the database file
    /// before a rename check fails. `pool.close().await` closes our SQLite
    /// handles synchronously; the margin only covers an external process
    /// (scanner/indexer) holding the freshly written database without
    /// FILE_SHARE_DELETE under a loaded full-suite gate.
    const POOL_RELEASE_WAIT_BUDGET: Duration = Duration::from_secs(15);

    /// Wait for the OS to release `path` (bounded by `budget`), then rename it.
    ///
    /// A genuinely leaked handle keeps failing and exhausts the budget, so the
    /// check still locks in "the pool was closed before returning the error";
    /// only transient external holders longer than the old fixed 50×20ms
    /// (≈1s) window are tolerated (BUG-197).
    fn rename_after_pool_close(path: &Path, renamed: &Path, budget: Duration) -> std::io::Result<()> {
        let deadline = Instant::now() + budget;
        let mut delay = Duration::from_millis(20);
        loop {
            match std::fs::rename(path, renamed) {
                Ok(()) => return Ok(()),
                Err(error) => {
                    let now = Instant::now();
                    if now >= deadline {
                        return Err(error);
                    }
                    std::thread::sleep(delay.min(deadline - now));
                    delay = (delay * 2).min(Duration::from_millis(500));
                }
            }
        }
    }

    /// Seed a database whose trailing data pages are zeroed. Opening and
    /// migrations still succeed, but `PRAGMA quick_check` fails.
    async fn create_database_failing_startup_check(path: &Path) {
        let db = init_database(path).await.unwrap();
        sqlx::query("CREATE TABLE startup_probe (x INTEGER NOT NULL)")
            .execute(db.pool())
            .await
            .unwrap();
        for value in 0..200 {
            sqlx::query("INSERT INTO startup_probe (x) VALUES (?)")
                .bind(value)
                .execute(db.pool())
                .await
                .unwrap();
        }
        // Damage the startup_probe table's root page — a data page, not a
        // schema page. Zeroing the tail of the file was fragile: after
        // migration 051 the last page can hold sqlite_schema entries, which
        // makes the next open fail with "database disk image is malformed"
        // before the startup self-check runs.
        let root_page: i64 =
            sqlx::query_scalar("SELECT rootpage FROM sqlite_master WHERE type = 'table' AND name = 'startup_probe'")
                .fetch_one(db.pool())
                .await
                .unwrap();
        assert!(
            root_page > 1,
            "startup_probe must not share page 1 with the schema header"
        );
        // Fold every committed page into the main file before dropping the
        // sidecars: deleting a non-empty WAL would otherwise truncate the
        // database and make the next open fail with SQLITE_CORRUPT.
        sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
            .execute(db.pool())
            .await
            .unwrap();
        db.close().await;
        for side in ["-wal", "-shm"] {
            let _ = std::fs::remove_file(sqlite_sidecar_path(path, side));
        }
        {
            use std::io::{Seek, SeekFrom, Write};
            let mut file = OpenOptions::new().write(true).open(path).unwrap();
            let len = file.metadata().unwrap().len();
            assert!(len > 4096 * 2, "expected multiple pages");
            let offset = u64::try_from(root_page - 1).unwrap() * 4096;
            assert!(
                offset + 4096 <= len,
                "root page {root_page} (offset {offset}) must be within the file of {len} bytes"
            );
            file.seek(SeekFrom::Start(offset)).unwrap();
            file.write_all(&[0u8; 4096]).unwrap();
            file.sync_all().unwrap();
        }
    }

    #[tokio::test]
    async fn startup_check_failure_closes_the_pool() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("aionui.db");
        create_database_failing_startup_check(&path).await;

        let err = try_init_file_staged(&path)
            .await
            .expect_err("startup self-check must refuse the damaged database");
        assert_eq!(
            err.stage(),
            DATABASE_STARTUP_CHECK_STAGE,
            "unexpected init error before the startup check: {err}"
        );
        assert!(
            err.to_string().contains("startup self-check failed"),
            "the error must name the failed check: {err}"
        );

        // The failed initialization must not leave an open SQLite handle in the
        // pool; on Windows that would block renaming the file immediately.
        let renamed = dir.path().join("after-failure.db");
        let result = rename_after_pool_close(&path, &renamed, POOL_RELEASE_WAIT_BUDGET);
        assert!(
            result.is_ok(),
            "pool must be closed before returning the error: {result:?}"
        );
    }

    /// BUG-197: on Windows an external scanner (or any other process holding
    /// the freshly written database without FILE_SHARE_DELETE) can keep the
    /// rename failing with os error 32 for longer than the old fixed 1s
    /// window, even though `pool.close().await` already closed every SQLite
    /// handle synchronously.
    #[cfg(windows)]
    #[tokio::test]
    async fn startup_check_failure_waits_for_a_delayed_external_handle() {
        use std::os::windows::fs::OpenOptionsExt;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("aionui.db");
        create_database_failing_startup_check(&path).await;
        try_init_file_staged(&path)
            .await
            .expect_err("startup self-check must refuse the damaged database");

        // Simulate an external holder that does not grant FILE_SHARE_DELETE
        // for longer than the old fixed 1s retry window.
        let held = Arc::new(AtomicBool::new(false));
        let held_by_holder = Arc::clone(&held);
        let holder_path = path.clone();
        let holder = std::thread::spawn(move || {
            let file = OpenOptions::new()
                .read(true)
                .share_mode(0x1 | 0x2) // FILE_SHARE_READ | FILE_SHARE_WRITE, no DELETE
                .open(&holder_path)
                .expect("hold the database like an external scanner");
            held_by_holder.store(true, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(1500));
            drop(file);
        });
        while !held.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let renamed = dir.path().join("after-failure.db");
        let result = rename_after_pool_close(&path, &renamed, POOL_RELEASE_WAIT_BUDGET);
        holder.join().unwrap();
        assert!(
            result.is_ok(),
            "a delayed external handle must not fail the pool-closed check: {result:?}"
        );
    }

    /// BUG-197 guard: the wider wait must not turn the check into a no-op.
    /// While a handle without FILE_SHARE_DELETE is still open, the bounded
    /// rename wait must keep failing with the sharing violation.
    #[cfg(windows)]
    #[test]
    fn rename_wait_fails_while_a_handle_is_still_open() {
        use std::os::windows::fs::OpenOptionsExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("held.db");
        let renamed = dir.path().join("renamed.db");
        std::fs::write(&path, b"x").unwrap();
        let holder = OpenOptions::new()
            .read(true)
            .share_mode(0x1 | 0x2) // FILE_SHARE_READ | FILE_SHARE_WRITE, no DELETE
            .open(&path)
            .unwrap();

        let err = rename_after_pool_close(&path, &renamed, Duration::from_millis(200))
            .expect_err("a still-open handle must keep blocking rename");
        assert_eq!(
            err.raw_os_error(),
            Some(32),
            "expected ERROR_SHARING_VIOLATION from the bounded wait: {err:?}"
        );

        drop(holder);
        rename_after_pool_close(&path, &renamed, Duration::from_millis(200))
            .expect("rename must succeed once the handle is released");
    }

    #[tokio::test]
    async fn the_switch_skips_the_startup_check() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("aionui.db");
        let db = init_database(&path).await.unwrap();
        db.close().await;
        damage_every_page_after_the_first(&path);

        let pool = open_file_pool(&path).await;
        let report = run_startup_check(&path, &pool, false)
            .await
            .expect("disabled means no check, not a failure");
        pool.close().await;

        assert!(report.is_none());
        assert!(
            backup_dirs(dir.path()).is_empty(),
            "a skipped check must not write a backup"
        );
    }

    #[test]
    fn backup_directories_never_overwrite_each_other() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("aionui.db");
        std::fs::write(&path, b"db").unwrap();
        std::fs::write(sqlite_sidecar_path(&path, "-wal"), b"wal").unwrap();

        let first = backup_database_files(&path).unwrap();
        let second = backup_database_files(&path).unwrap();

        assert_ne!(first, second, "two backups in the same millisecond must not collide");
        assert!(second.join("aionui.db").exists());
        assert!(second.join("aionui.db-wal").exists());
        assert!(!second.join("aionui.db-shm").exists(), "missing sidecars are skipped");
    }

    fn embedded_migration(version: i64) -> &'static sqlx::migrate::Migration {
        DB_MIGRATOR
            .iter()
            .find(|migration| migration.version == version)
            .unwrap_or_else(|| panic!("embedded migration {version} must exist"))
    }

    /// Checksum of the same migration SQL with LF/CRLF swapped, independent of
    /// the production helper.
    fn opposite_eol_checksum(migration: &sqlx::migrate::Migration) -> Vec<u8> {
        let lf = migration.sql.replace("\r\n", "\n");
        let variant_sql = if migration.sql == lf {
            lf.replace('\n', "\r\n")
        } else {
            lf
        };
        sqlx::migrate::Migration::new(
            migration.version,
            migration.description.clone(),
            migration.migration_type,
            std::borrow::Cow::Owned(variant_sql),
            migration.no_tx,
        )
        .checksum
        .into_owned()
    }

    /// Checksum of SQL whose content actually changed (not an EOL variant).
    fn tampered_checksum(migration: &sqlx::migrate::Migration) -> Vec<u8> {
        sqlx::migrate::Migration::new(
            migration.version,
            migration.description.clone(),
            migration.migration_type,
            std::borrow::Cow::Owned(format!("-- tampered\n{}", migration.sql)),
            migration.no_tx,
        )
        .checksum
        .into_owned()
    }

    async fn set_stored_checksum(pool: &SqlitePool, version: i64, checksum: &[u8]) {
        sqlx::query("UPDATE _sqlx_migrations SET checksum = ? WHERE version = ?")
            .bind(checksum)
            .bind(version)
            .execute(pool)
            .await
            .unwrap();
    }

    async fn stored_checksum(pool: &SqlitePool, version: i64) -> Vec<u8> {
        sqlx::query_scalar("SELECT checksum FROM _sqlx_migrations WHERE version = ?")
            .bind(version)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn eol_only_migration_checksum_drift_reconciles_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("eol-drift.db");

        let db = init_database(&db_path).await.unwrap();
        for migration in DB_MIGRATOR.iter() {
            set_stored_checksum(db.pool(), migration.version, &opposite_eol_checksum(migration)).await;
        }
        db.close().await;

        let reopened = init_database(&db_path)
            .await
            .expect("LF/CRLF-only migration checksum drift should reconcile cleanly");

        let rows: Vec<(i64, Vec<u8>)> =
            sqlx::query_as("SELECT version, checksum FROM _sqlx_migrations ORDER BY version ASC")
                .fetch_all(reopened.pool())
                .await
                .unwrap();
        assert_eq!(rows.len(), DB_MIGRATOR.iter().count());
        for (version, checksum) in rows {
            let expected = embedded_migration(version);
            assert_eq!(checksum.as_slice(), &*expected.checksum);
        }
        reopened.close().await;
    }

    #[tokio::test]
    async fn modified_migration_sql_checksum_still_returns_version_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("tampered-checksum.db");

        let db = init_database(&db_path).await.unwrap();
        let m1 = embedded_migration(1);
        set_stored_checksum(db.pool(), 1, &tampered_checksum(m1)).await;
        db.close().await;

        let err = init_database(&db_path)
            .await
            .expect_err("tampered migration SQL checksum must still fail");
        assert!(
            matches!(err, DbError::Migration(sqlx::migrate::MigrateError::VersionMismatch(1))),
            "expected VersionMismatch(1), got: {err:?}"
        );
    }

    #[tokio::test]
    async fn mixed_eol_and_tampered_drift_reports_first_real_tamper_version() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("mixed-drift.db");

        let db = init_database(&db_path).await.unwrap();
        let eol_v2 = opposite_eol_checksum(embedded_migration(2));
        let tampered_v3 = tampered_checksum(embedded_migration(3));
        set_stored_checksum(db.pool(), 2, &eol_v2).await;
        set_stored_checksum(db.pool(), 3, &tampered_v3).await;
        db.close().await;

        let err = init_database(&db_path)
            .await
            .expect_err("real SQL tamper must still fail after EOL alignment");
        assert!(
            matches!(err, DbError::Migration(sqlx::migrate::MigrateError::VersionMismatch(3))),
            "expected VersionMismatch(3), got: {err:?}"
        );

        let pool = open_file_pool(&db_path).await;
        assert_eq!(
            stored_checksum(&pool, 2).await.as_slice(),
            &*embedded_migration(2).checksum,
            "EOL-only drift on v2 must be aligned"
        );
        assert_eq!(
            stored_checksum(&pool, 3).await,
            tampered_v3,
            "tampered v3 checksum must be left untouched"
        );
        pool.close().await;
    }

    #[tokio::test]
    async fn tampered_earlier_migration_blocks_eol_alignment_of_later_versions() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("tampered-first.db");

        let db = init_database(&db_path).await.unwrap();
        let tampered_v1 = tampered_checksum(embedded_migration(1));
        let eol_v2 = opposite_eol_checksum(embedded_migration(2));
        set_stored_checksum(db.pool(), 1, &tampered_v1).await;
        set_stored_checksum(db.pool(), 2, &eol_v2).await;
        db.close().await;

        let err = init_database(&db_path)
            .await
            .expect_err("tampered v1 must fail before any later EOL drift is reconciled");
        assert!(
            matches!(err, DbError::Migration(sqlx::migrate::MigrateError::VersionMismatch(1))),
            "expected VersionMismatch(1), got: {err:?}"
        );

        let pool = open_file_pool(&db_path).await;
        assert_eq!(
            stored_checksum(&pool, 1).await,
            tampered_v1,
            "tampered v1 checksum must be left untouched"
        );
        assert_eq!(
            stored_checksum(&pool, 2).await,
            eol_v2,
            "v2 must not be aligned when the first failing version is a real tamper"
        );
        pool.close().await;
    }

    #[tokio::test]
    async fn mcp_reconciliation_fallback_still_handles_version_seven() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("mcp-v7.db");

        let db = init_database(&db_path).await.unwrap();
        let m7 = embedded_migration(MCP_SCHEMA_RECONCILIATION_MIGRATION_VERSION);
        set_stored_checksum(db.pool(), m7.version, &tampered_checksum(m7)).await;
        db.close().await;

        let reopened = init_database(&db_path)
            .await
            .expect("v7 MCP reconciliation fallback must still realign the checksum");

        assert_eq!(
            stored_checksum(reopened.pool(), m7.version).await.as_slice(),
            &*m7.checksum,
            "v7 checksum must be realigned to the embedded migration"
        );
        reopened.close().await;
    }

    #[test]
    fn eol_variant_checksums_match_lf_and_crlf_renderings() {
        let migration = sqlx::migrate::Migration::new(
            999,
            std::borrow::Cow::Borrowed("eol helper test"),
            sqlx::migrate::MigrationType::Simple,
            std::borrow::Cow::Borrowed("SELECT 1;\nSELECT 2;\n"),
            false,
        );
        let lf_migration = sqlx::migrate::Migration::new(
            999,
            std::borrow::Cow::Borrowed("eol helper test"),
            sqlx::migrate::MigrationType::Simple,
            std::borrow::Cow::Borrowed("SELECT 1;\nSELECT 2;\n"),
            false,
        );
        let crlf_migration = sqlx::migrate::Migration::new(
            999,
            std::borrow::Cow::Borrowed("eol helper test"),
            sqlx::migrate::MigrationType::Simple,
            std::borrow::Cow::Borrowed("SELECT 1;\r\nSELECT 2;\r\n"),
            false,
        );
        let altered_migration = sqlx::migrate::Migration::new(
            999,
            std::borrow::Cow::Borrowed("eol helper test"),
            sqlx::migrate::MigrationType::Simple,
            std::borrow::Cow::Borrowed("SELECT 1;\nSELECT 3;\n"),
            false,
        );

        let (lf_checksum, crlf_checksum) = eol_variant_checksums(&migration);
        assert_eq!(lf_checksum.as_slice(), &*lf_migration.checksum);
        assert_eq!(crlf_checksum.as_slice(), &*crlf_migration.checksum);
        assert_ne!(lf_checksum, crlf_checksum);

        // Mixed line endings normalize to the same LF/CRLF variants.
        let mixed_migration = sqlx::migrate::Migration::new(
            999,
            std::borrow::Cow::Borrowed("eol helper test"),
            sqlx::migrate::MigrationType::Simple,
            std::borrow::Cow::Borrowed("SELECT 1;\r\nSELECT 2;\n"),
            false,
        );
        let (mixed_lf, mixed_crlf) = eol_variant_checksums(&mixed_migration);
        assert_eq!(mixed_lf, lf_checksum);
        assert_eq!(mixed_crlf, crlf_checksum);

        assert!(eol_variant_checksum_matches(&migration, &lf_checksum));
        assert!(eol_variant_checksum_matches(&migration, &crlf_checksum));
        assert!(!eol_variant_checksum_matches(&migration, &altered_migration.checksum));
        assert!(!eol_variant_checksum_matches(&migration, b"not-a-sha384"));
    }

    #[tokio::test]
    async fn mcp_reconciliation_then_higher_version_eol_drift_reconciles_in_bounded_loop() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("mcp-then-eol.db");

        let db = init_database(&db_path).await.unwrap();
        let m7 = embedded_migration(MCP_SCHEMA_RECONCILIATION_MIGRATION_VERSION);
        let m8 = embedded_migration(8);
        set_stored_checksum(db.pool(), m7.version, &tampered_checksum(m7)).await;
        set_stored_checksum(db.pool(), m8.version, &opposite_eol_checksum(m8)).await;
        db.close().await;

        let reopened = init_database(&db_path)
            .await
            .expect("v7 MCP reconciliation followed by higher-version EOL drift must reconcile");
        assert_eq!(
            stored_checksum(reopened.pool(), m7.version).await.as_slice(),
            &*m7.checksum,
            "v7 checksum must be realigned via MCP reconciliation"
        );
        assert_eq!(
            stored_checksum(reopened.pool(), m8.version).await.as_slice(),
            &*m8.checksum,
            "v8 EOL drift must be realigned by the next loop iteration"
        );
        reopened.close().await;
    }

    #[tokio::test]
    async fn mcp_reconciliation_then_eol_then_tampered_stops_at_real_tamper() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("mcp-eol-tampered.db");

        let db = init_database(&db_path).await.unwrap();
        let m7 = embedded_migration(MCP_SCHEMA_RECONCILIATION_MIGRATION_VERSION);
        let m8 = embedded_migration(8);
        let m9 = embedded_migration(9);
        let tampered_v9 = tampered_checksum(m9);
        set_stored_checksum(db.pool(), m7.version, &tampered_checksum(m7)).await;
        set_stored_checksum(db.pool(), m8.version, &opposite_eol_checksum(m8)).await;
        set_stored_checksum(db.pool(), m9.version, &tampered_v9).await;
        db.close().await;

        let err = init_database(&db_path)
            .await
            .expect_err("a real tamper after v7 + EOL recovery must still fail");
        assert!(
            matches!(err, DbError::Migration(sqlx::migrate::MigrateError::VersionMismatch(9))),
            "expected VersionMismatch(9), got: {err:?}"
        );

        let pool = open_file_pool(&db_path).await;
        assert_eq!(
            stored_checksum(&pool, m7.version).await.as_slice(),
            &*m7.checksum,
            "v7 must be aligned before the loop continues"
        );
        assert_eq!(
            stored_checksum(&pool, m8.version).await.as_slice(),
            &*m8.checksum,
            "v8 EOL drift must be aligned before reporting the real tamper"
        );
        assert_eq!(
            stored_checksum(&pool, m9.version).await,
            tampered_v9,
            "tampered v9 checksum must be left untouched"
        );
        pool.close().await;
    }

    #[tokio::test]
    async fn eol_alignment_skips_failed_migration_rows() {
        let db = init_database_memory().await.unwrap();
        let m1 = embedded_migration(1);
        let m2 = embedded_migration(2);
        let eol_v1 = opposite_eol_checksum(m1);
        let eol_v2 = opposite_eol_checksum(m2);
        set_stored_checksum(db.pool(), 1, &eol_v1).await;
        set_stored_checksum(db.pool(), 2, &eol_v2).await;
        sqlx::query("UPDATE _sqlx_migrations SET success = 0 WHERE version = 2")
            .execute(db.pool())
            .await
            .unwrap();

        let mut conn = db.pool().acquire().await.unwrap();
        let aligned = align_eol_only_migration_checksums(&mut conn, 1).await.unwrap();
        drop(conn);

        assert_eq!(aligned, 1, "only the successful EOL-drifted row may be rewritten");
        assert_eq!(
            stored_checksum(db.pool(), 1).await.as_slice(),
            &*m1.checksum,
            "successful EOL-drifted row must be aligned"
        );
        assert_eq!(
            stored_checksum(db.pool(), 2).await,
            eol_v2,
            "a failed migration row (success = 0) must never be rewritten"
        );
    }

    #[tokio::test]
    async fn eol_alignment_rolls_back_when_update_fails() {
        let db = init_database_memory().await.unwrap();
        let m1 = embedded_migration(1);
        let m2 = embedded_migration(2);
        let eol_v1 = opposite_eol_checksum(m1);
        let eol_v2 = opposite_eol_checksum(m2);
        set_stored_checksum(db.pool(), 1, &eol_v1).await;
        set_stored_checksum(db.pool(), 2, &eol_v2).await;
        sqlx::query(
            "CREATE TRIGGER fail_v2_checksum_update \
             BEFORE UPDATE OF checksum ON _sqlx_migrations \
             WHEN OLD.version = 2 \
             BEGIN SELECT RAISE(ABORT, 'injected checksum update failure'); END",
        )
        .execute(db.pool())
        .await
        .unwrap();

        let mut conn = db.pool().acquire().await.unwrap();
        let result = align_eol_only_migration_checksums(&mut conn, 1).await;
        drop(conn);

        assert!(result.is_err(), "the injected trigger failure must surface as an error");
        assert_eq!(
            stored_checksum(db.pool(), 1).await,
            eol_v1,
            "an earlier row update must roll back when a later update fails"
        );
        assert_eq!(
            stored_checksum(db.pool(), 2).await,
            eol_v2,
            "the failing row must keep its original checksum"
        );
    }
}
