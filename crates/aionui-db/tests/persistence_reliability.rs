use std::path::Path;

use aionui_db::{init_database_memory, maybe_copy_legacy_database};

fn legacy_fixture(path: &Path) -> rusqlite::Connection {
    let source = rusqlite::Connection::open(path).unwrap();
    source
        .execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
             CREATE TABLE retained(value TEXT); INSERT INTO retained VALUES ('checkpointed');
             PRAGMA wal_checkpoint(TRUNCATE); INSERT INTO retained VALUES ('committed-in-wal');",
        )
        .unwrap();
    source
}

#[test]
fn legacy_snapshot_includes_committed_wal_without_closing_source() {
    let dir = tempfile::tempdir().unwrap();
    let source = legacy_fixture(&dir.path().join("aionui.db"));
    let target = dir.path().join("aionui-backend.db");
    maybe_copy_legacy_database(&target).unwrap();
    let copy = rusqlite::Connection::open(&target).unwrap();
    let count: i64 = copy
        .query_row("SELECT count(*) FROM retained", [], |row| row.get(0))
        .unwrap();
    assert_eq!(
        count, 2,
        "the committed WAL row must be part of the independent snapshot"
    );
    let original_count: i64 = source
        .query_row("SELECT count(*) FROM retained", [], |row| row.get(0))
        .unwrap();
    assert_eq!(original_count, 2);
}

#[test]
fn invalid_legacy_database_does_not_publish_a_target() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("aionui.db");
    let target = dir.path().join("aionui-backend.db");
    std::fs::write(&source, b"not a database").unwrap();
    let error = maybe_copy_legacy_database(&target).expect_err("invalid source must not become the new database");
    assert!(error.to_string().contains("legacy"));
    assert!(!target.exists());
    assert_eq!(std::fs::read(&source).unwrap(), b"not a database");
}

#[test]
fn legacy_snapshot_archives_an_orphan_rollback_journal() {
    let dir = tempfile::tempdir().unwrap();
    let _source = legacy_fixture(&dir.path().join("aionui.db"));
    let target = dir.path().join("aionui-backend.db");
    let journal = dir.path().join("aionui-backend.db-journal");
    let old = dir.path().join("previous.db");
    let previous = rusqlite::Connection::open(&old).unwrap();
    previous
        .execute_batch("CREATE TABLE old(value TEXT); BEGIN IMMEDIATE; INSERT INTO old VALUES ('pending')")
        .unwrap();
    let saved_journal = std::fs::read(dir.path().join("previous.db-journal")).unwrap();
    assert!(!saved_journal.is_empty());
    std::fs::write(&journal, &saved_journal).unwrap();
    drop(previous);
    maybe_copy_legacy_database(&target).unwrap();
    assert!(
        !journal.exists(),
        "old rollback journals must not be attached to the new snapshot"
    );
    let archive = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir() && path.file_name().unwrap().to_string_lossy().contains(".backup."))
        .unwrap();
    assert_eq!(
        std::fs::read(archive.join("aionui-backend.db-journal")).unwrap(),
        saved_journal
    );
}

#[test]
fn legacy_copy_refuses_when_recovery_marker_is_present() {
    let dir = tempfile::tempdir().unwrap();
    let _source = legacy_fixture(&dir.path().join("aionui.db"));
    let target = dir.path().join("aionui-backend.db");
    let marker = dir.path().join("aionui-backend.db.recovery-in-progress");
    std::fs::write(&marker, "archive location").unwrap();

    let error = maybe_copy_legacy_database(&target).expect_err("marker must block the legacy snapshot");
    assert!(error.to_string().contains("interrupted database recovery"));
    assert!(!target.exists());
}

#[tokio::test]
async fn compiled_sqlite_includes_wal_reset_fix() {
    let db = init_database_memory().await.unwrap();
    let version: String = sqlx::query_scalar("SELECT sqlite_version()")
        .fetch_one(db.pool())
        .await
        .unwrap();
    let components: Vec<u32> = version.split('.').map(|part| part.parse().unwrap()).collect();
    assert!(
        components.as_slice() >= [3, 51, 3].as_slice(),
        "unfixed SQLite {version}"
    );
    // BUG-137 vendor pin: exact compile-time version and source id of the
    // vendored libsqlite3-sys amalgamation (SQLite 3.51.3).
    assert_eq!(rusqlite::version_number(), 3_051_003, "vendored SQLite must be 3.51.3");
    assert_eq!(rusqlite::version(), "3.51.3");
    let source_id: String = sqlx::query_scalar("SELECT sqlite_source_id()")
        .fetch_one(db.pool())
        .await
        .unwrap();
    assert_eq!(
        source_id, "2026-03-13 10:38:09 737ae4a34738ffa0c3ff7f9bb18df914dd1cad163f28fd6b6e114a344fe6d618",
        "vendored libsqlite3-sys source id must match the 3.51.3 amalgamation"
    );
    db.close().await;
}
