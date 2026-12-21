use std::borrow::Cow;
use std::path::Path;

use sqlx::migrate::Migrator;
use sqlx::sqlite::SqlitePoolOptions;

async fn run_migrations_through(pool: &sqlx::SqlitePool, max_version: i64) {
    // Mirror run_migrations_staged: migration 002 rebuilds tables via
    // RENAME+DROP, which needs foreign_keys OFF and legacy_alter_table ON.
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
async fn migration_048_adds_nullable_extra_headers_encrypted_without_touching_existing_rows() {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    run_migrations_through(&pool, 47).await;

    sqlx::query(
        "INSERT INTO providers (
            id, platform, name, base_url, api_key_encrypted, created_at, updated_at
         ) VALUES ('provider-1', 'openai', 'OpenAI', 'https://api.openai.com/v1', 'encrypted', 1, 1)",
    )
    .execute(&pool)
    .await
    .unwrap();

    run_migrations_through(&pool, 48).await;

    let (name, extra_headers_encrypted): (String, Option<String>) =
        sqlx::query_as("SELECT name, extra_headers_encrypted FROM providers WHERE id = 'provider-1'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(name, "OpenAI");
    assert!(
        extra_headers_encrypted.is_none(),
        "pre-existing provider rows get NULL extra_headers_encrypted"
    );
}
