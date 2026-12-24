//! Black-box tests for `ITeamAutonomyRepository` (REQ-055 / REQ-058 b).

use std::sync::Arc;

use aionui_db::models::TeamAutonomyStateRow;
use aionui_db::{ITeamAutonomyRepository, SqliteTeamAutonomyRepository, init_database_memory};

async fn repo() -> (Arc<dyn ITeamAutonomyRepository>, aionui_db::Database) {
    let db = init_database_memory().await.unwrap();
    let repo = Arc::new(SqliteTeamAutonomyRepository::new(db.pool().clone()));
    (repo, db)
}

fn row(team_id: &str) -> TeamAutonomyStateRow {
    TeamAutonomyStateRow {
        team_id: team_id.to_owned(),
        enabled: true,
        paused: false,
        pause_reason: None,
        long_running_mode: true,
        pending_long_running_request_id: None,
        pending_long_running_reason: None,
        pending_long_running_requested_at: None,
        turns_used: 3,
        wall_clock_started_at: Some(1_000),
        no_progress_count: 0,
        last_progress_fingerprint: Some("fp".into()),
        last_continue_at: Some(2_000),
        last_stop_reason: None,
        updated_at: 2_000,
        empty_board_backoff_level: 0,
    }
}

#[tokio::test]
async fn empty_board_backoff_level_round_trips_through_upsert() {
    let (repo, _db) = repo().await;
    repo.upsert_state(&row("team-1")).await.unwrap();
    let loaded = repo.get_state("team-1").await.unwrap().expect("row");
    assert_eq!(loaded.empty_board_backoff_level, 0);

    let mut bumped = row("team-1");
    bumped.empty_board_backoff_level = 5;
    bumped.turns_used = 9;
    repo.upsert_state(&bumped).await.unwrap();

    let loaded = repo.get_state("team-1").await.unwrap().expect("row");
    assert_eq!(loaded.empty_board_backoff_level, 5);
    assert_eq!(loaded.turns_used, 9);
    assert_eq!(loaded.last_continue_at, Some(2_000));
}

#[tokio::test]
async fn empty_board_backoff_level_defaults_to_zero_on_insert_without_value() {
    let (repo, db) = repo().await;
    // Simulate an older row written before migration 052: the new column takes
    // its default 0 and `SELECT *` still maps into the row model.
    sqlx::query(
        "INSERT INTO team_autonomy_state \
            (team_id, enabled, paused, long_running_mode, turns_used, wall_clock_started_at, \
             no_progress_count, last_continue_at, updated_at) \
         VALUES ('legacy', 1, 0, 1, 4, 1000, 0, 1500, 2000)",
    )
    .execute(db.pool())
    .await
    .unwrap();

    let loaded = repo.get_state("legacy").await.unwrap().expect("row");
    assert_eq!(loaded.empty_board_backoff_level, 0);
    assert_eq!(loaded.turns_used, 4);
}
