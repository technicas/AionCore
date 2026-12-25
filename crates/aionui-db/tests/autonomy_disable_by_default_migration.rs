//! Migration 053: existing enabled autonomy rows are switched off (P5-1599).

use std::borrow::Cow;
use std::path::Path;

use sqlx::migrate::Migrator;
use sqlx::sqlite::SqlitePoolOptions;

/// Row selected from `team_autonomy_state` after migration 053: enabled,
/// paused, pause_reason, long_running_mode, turns_used, wall_clock_started_at,
/// no_progress_count, last_progress_fingerprint, last_continue_at,
/// last_stop_reason, updated_at, empty_board_backoff_level.
type ArmedRow = (
    bool,
    bool,
    Option<String>,
    bool,
    i64,
    Option<i64>,
    i64,
    Option<String>,
    Option<i64>,
    Option<String>,
    i64,
    i64,
);

async fn run_migrations_through(pool: &sqlx::SqlitePool, max_version: i64) {
    // Same PRAGMA setup as the other migration tests: migration 002 rebuilds
    // tables via RENAME+DROP.
    sqlx::query("PRAGMA foreign_keys = OFF; PRAGMA legacy_alter_table = ON")
        .execute(pool)
        .await
        .unwrap();
    let full = Migrator::new(Path::new("migrations")).await.unwrap();
    let migrations = full
        .migrations
        .iter()
        .filter(|migration| migration.version <= max_version)
        .cloned()
        .collect::<Vec<_>>();
    Migrator {
        migrations: Cow::Owned(migrations),
        ignore_missing: false,
        locking: true,
        no_tx: false,
    }
    .run(pool)
    .await
    .unwrap();
}

#[tokio::test]
async fn migration_053_disables_existing_enabled_autonomy_rows_and_keeps_other_columns() {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    run_migrations_through(&pool, 52).await;

    sqlx::query(
        "INSERT INTO team_autonomy_state \
            (team_id, enabled, paused, pause_reason, long_running_mode, turns_used, wall_clock_started_at, \
             no_progress_count, last_progress_fingerprint, last_continue_at, last_stop_reason, updated_at, \
             empty_board_backoff_level) \
         VALUES ('armed', 1, 0, NULL, 1, 7, 1000, 2, 'fp', 1500, NULL, 2000, 3)",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO team_autonomy_state \
            (team_id, enabled, paused, pause_reason, long_running_mode, turns_used, wall_clock_started_at, \
             no_progress_count, last_progress_fingerprint, last_continue_at, last_stop_reason, updated_at, \
             empty_board_backoff_level) \
         VALUES ('off', 0, 1, 'user_stop', 0, 0, NULL, 0, NULL, NULL, 'user_stop', 3000, 0)",
    )
    .execute(&pool)
    .await
    .unwrap();

    run_migrations_through(&pool, 53).await;

    let (
        enabled,
        paused,
        pause_reason,
        long_running_mode,
        turns_used,
        wall_clock_started_at,
        no_progress_count,
        last_progress_fingerprint,
        last_continue_at,
        last_stop_reason,
        updated_at,
        empty_board_backoff_level,
    ): ArmedRow = sqlx::query_as(
        "SELECT enabled, paused, pause_reason, long_running_mode, turns_used, wall_clock_started_at, \
                no_progress_count, last_progress_fingerprint, last_continue_at, last_stop_reason, updated_at, \
                empty_board_backoff_level \
         FROM team_autonomy_state WHERE team_id = 'armed'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(!enabled, "migration 053 must disable previously enabled rows");
    assert!(!paused, "migration 053 must not touch paused");
    assert_eq!(pause_reason, None);
    assert!(long_running_mode, "migration 053 must not touch long_running_mode");
    assert_eq!(turns_used, 7);
    assert_eq!(wall_clock_started_at, Some(1000));
    assert_eq!(no_progress_count, 2);
    assert_eq!(last_progress_fingerprint.as_deref(), Some("fp"));
    assert_eq!(last_continue_at, Some(1500));
    assert_eq!(last_stop_reason, None);
    assert_eq!(updated_at, 2000, "migration 053 must not touch updated_at");
    assert_eq!(empty_board_backoff_level, 3);

    let off: (bool, bool, i64, Option<String>) = sqlx::query_as(
        "SELECT enabled, paused, updated_at, last_stop_reason FROM team_autonomy_state WHERE team_id = 'off'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(!off.0);
    assert!(off.1);
    assert_eq!(off.2, 3000, "already-disabled rows are untouched");
    assert_eq!(off.3.as_deref(), Some("user_stop"));
}
