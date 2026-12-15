use aionui_db::{DatabaseInitOptions, init_database, init_database_with_options};

fn sidecar(path: &std::path::Path, suffix: &str) -> std::path::PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    std::path::PathBuf::from(name)
}

#[tokio::test]
async fn interrupted_recovery_marker_blocks_startup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("aionui-backend.db");
    let db = init_database(&path).await.unwrap();
    db.close().await;
    let marker = sidecar(&path, ".recovery-in-progress");
    std::fs::write(&marker, "archive location for inspection").unwrap();

    let error = init_database_with_options(&path, DatabaseInitOptions::default())
        .await
        .expect_err("startup must refuse while a recovery marker is present");
    assert!(
        error.to_string().contains("interrupted database recovery"),
        "unexpected error: {error}"
    );
    assert!(marker.exists(), "marker must be kept for manual inspection");
}

#[tokio::test]
async fn authorized_recovery_archives_database_and_clears_sidecars() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("aionui-backend.db");

    // A malformed main file triggers corruption-like startup failure and
    // authorized recovery. (WAL-preserving archive is covered by the unit test
    // `recovery_archive_retains_the_complete_wal_database`; opening an already
    // corrupted header through SQLite may discard sidecars before recovery.)
    std::fs::write(&path, b"preserve original malformed database").unwrap();

    let db = init_database_with_options(
        &path,
        DatabaseInitOptions {
            recover_corrupted_database: true,
        },
    )
    .await
    .unwrap_or_else(|e| panic!("authorized recovery should rebuild a fresh database: {e}"));
    db.close().await;

    assert!(
        !sidecar(&path, ".recovery-in-progress").exists(),
        "marker must be cleared"
    );

    let archive = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|entry| entry.is_dir() && entry.file_name().unwrap().to_string_lossy().contains(".backup."))
        .expect("recovery must retain a backup directory");
    assert_eq!(
        std::fs::read(archive.join("aionui-backend.db")).unwrap(),
        b"preserve original malformed database"
    );
}
