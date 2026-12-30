use sqlx::SqlitePool;

use crate::error::DbError;
use crate::models::{SkillImportRecordRow, SkillRow};
use crate::repository::skill::{
    CreateSkillImportRecordParams, ISkillRepository, SkillProvenanceParams, UpsertSkillParams,
};

const DEFAULT_USER_ID: &str = "system_default_user";

/// SQLite-backed implementation of [`ISkillRepository`].
#[derive(Clone, Debug)]
pub struct SqliteSkillRepository {
    pool: SqlitePool,
}

impl SqliteSkillRepository {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }
}

#[async_trait::async_trait]
impl ISkillRepository for SqliteSkillRepository {
    async fn list(&self) -> Result<Vec<SkillRow>, DbError> {
        self.list_for_user(DEFAULT_USER_ID).await
    }

    async fn list_for_user(&self, user_id: &str) -> Result<Vec<SkillRow>, DbError> {
        let rows = sqlx::query_as::<_, SkillRow>(
            "SELECT * FROM skills \
             WHERE (user_id IS NULL OR user_id = ?) AND deleted_at IS NULL AND enabled = 1 \
             ORDER BY updated_at DESC, name ASC",
        )
        .bind(user_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    async fn find_by_name(&self, name: &str) -> Result<Option<SkillRow>, DbError> {
        self.find_by_name_for_user(DEFAULT_USER_ID, name).await
    }

    async fn find_by_name_for_user(&self, user_id: &str, name: &str) -> Result<Option<SkillRow>, DbError> {
        let row = sqlx::query_as::<_, SkillRow>(
            "SELECT * FROM skills \
             WHERE (user_id IS NULL OR user_id = ?) AND name = ? AND deleted_at IS NULL AND enabled = 1 \
             ORDER BY user_id IS NULL ASC \
             LIMIT 1",
        )
        .bind(user_id)
        .bind(name)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    async fn find_by_name_any(&self, name: &str) -> Result<Option<SkillRow>, DbError> {
        self.find_by_name_any_for_user(DEFAULT_USER_ID, name).await
    }

    async fn find_by_name_any_for_user(&self, user_id: &str, name: &str) -> Result<Option<SkillRow>, DbError> {
        let row = sqlx::query_as::<_, SkillRow>(
            "SELECT * FROM skills \
             WHERE (user_id IS NULL OR user_id = ?) AND name = ? \
             ORDER BY user_id IS NULL ASC \
             LIMIT 1",
        )
        .bind(user_id)
        .bind(name)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    async fn upsert(&self, params: UpsertSkillParams<'_>) -> Result<SkillRow, DbError> {
        self.upsert_for_user(DEFAULT_USER_ID, params).await
    }

    async fn upsert_for_user(&self, user_id: &str, params: UpsertSkillParams<'_>) -> Result<SkillRow, DbError> {
        let now = aionui_common::now_ms();
        let existing = sqlx::query_as::<_, SkillRow>("SELECT * FROM skills WHERE user_id = ? AND name = ?")
            .bind(user_id)
            .bind(params.name)
            .fetch_optional(&self.pool)
            .await?;
        let id = existing
            .as_ref()
            .map(|row| row.id.clone())
            .unwrap_or_else(|| aionui_common::generate_prefixed_id("skill"));
        let created_at = existing.as_ref().map(|row| row.created_at).unwrap_or(now);

        sqlx::query(
            "INSERT INTO skills \
                (id, user_id, name, description, path, source, enabled, deleted_at, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, NULL, ?, ?) \
             ON CONFLICT(user_id, name) WHERE user_id IS NOT NULL DO UPDATE SET \
                description = excluded.description, \
                path = excluded.path, \
                source = excluded.source, \
                enabled = excluded.enabled, \
                deleted_at = NULL, \
                updated_at = excluded.updated_at",
        )
        .bind(&id)
        .bind(user_id)
        .bind(params.name)
        .bind(params.description)
        .bind(params.path)
        .bind(params.source)
        .bind(params.enabled)
        .bind(created_at)
        .bind(now)
        .execute(&self.pool)
        .await?;

        self.find_by_name_any_for_user(user_id, params.name)
            .await?
            .ok_or_else(|| DbError::NotFound(format!("skill '{}' was not found after upsert", params.name)))
    }

    async fn upsert_imported_for_user(
        &self,
        user_id: &str,
        params: UpsertSkillParams<'_>,
        provenance: SkillProvenanceParams<'_>,
    ) -> Result<SkillRow, DbError> {
        let now = aionui_common::now_ms();
        let existing = sqlx::query_as::<_, SkillRow>("SELECT * FROM skills WHERE user_id = ? AND name = ?")
            .bind(user_id)
            .bind(params.name)
            .fetch_optional(&self.pool)
            .await?;
        let id = existing
            .as_ref()
            .map(|row| row.id.clone())
            .unwrap_or_else(|| aionui_common::generate_prefixed_id("skill"));
        let created_at = existing.as_ref().map(|row| row.created_at).unwrap_or(now);
        let imported_at = provenance.imported_at.unwrap_or(now);

        sqlx::query(
            "INSERT INTO skills \
                (id, user_id, name, description, path, source, enabled, deleted_at, created_at, updated_at, \
                 source_url, source_path, source_ref, source_version, content_sha256, license, has_scripts, imported_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
             ON CONFLICT(user_id, name) WHERE user_id IS NOT NULL DO UPDATE SET \
                description = excluded.description, \
                path = excluded.path, \
                source = excluded.source, \
                enabled = excluded.enabled, \
                deleted_at = NULL, \
                updated_at = excluded.updated_at, \
                source_url = excluded.source_url, \
                source_path = excluded.source_path, \
                source_ref = excluded.source_ref, \
                source_version = excluded.source_version, \
                content_sha256 = excluded.content_sha256, \
                license = excluded.license, \
                has_scripts = excluded.has_scripts, \
                imported_at = excluded.imported_at",
        )
        .bind(&id)
        .bind(user_id)
        .bind(params.name)
        .bind(params.description)
        .bind(params.path)
        .bind(params.source)
        .bind(params.enabled)
        .bind(created_at)
        .bind(now)
        .bind(provenance.source_url)
        .bind(provenance.source_path)
        .bind(provenance.source_ref)
        .bind(provenance.source_version)
        .bind(provenance.content_sha256)
        .bind(provenance.license)
        .bind(provenance.has_scripts)
        .bind(imported_at)
        .execute(&self.pool)
        .await?;

        self.find_by_name_any_for_user(user_id, params.name)
            .await?
            .ok_or_else(|| DbError::NotFound(format!("skill '{}' was not found after upsert", params.name)))
    }

    async fn upsert_global(&self, params: UpsertSkillParams<'_>) -> Result<SkillRow, DbError> {
        let now = aionui_common::now_ms();
        let existing = sqlx::query_as::<_, SkillRow>("SELECT * FROM skills WHERE user_id IS NULL AND name = ?")
            .bind(params.name)
            .fetch_optional(&self.pool)
            .await?;
        let id = existing
            .as_ref()
            .map(|row| row.id.clone())
            .unwrap_or_else(|| aionui_common::generate_prefixed_id("skill"));
        let created_at = existing.as_ref().map(|row| row.created_at).unwrap_or(now);

        sqlx::query(
            "INSERT INTO skills \
                (id, user_id, name, description, path, source, enabled, deleted_at, created_at, updated_at) \
             VALUES (?, NULL, ?, ?, ?, ?, ?, NULL, ?, ?) \
             ON CONFLICT(name) WHERE user_id IS NULL DO UPDATE SET \
                description = excluded.description, \
                path = excluded.path, \
                source = excluded.source, \
                enabled = excluded.enabled, \
                deleted_at = NULL, \
                updated_at = excluded.updated_at",
        )
        .bind(&id)
        .bind(params.name)
        .bind(params.description)
        .bind(params.path)
        .bind(params.source)
        .bind(params.enabled)
        .bind(created_at)
        .bind(now)
        .execute(&self.pool)
        .await?;

        sqlx::query_as::<_, SkillRow>("SELECT * FROM skills WHERE user_id IS NULL AND name = ?")
            .bind(params.name)
            .fetch_optional(&self.pool)
            .await?
            .ok_or_else(|| DbError::NotFound(format!("global skill '{}' was not found after upsert", params.name)))
    }

    async fn delete_by_name(&self, name: &str) -> Result<SkillRow, DbError> {
        self.delete_by_name_for_user(DEFAULT_USER_ID, name).await
    }

    async fn delete_by_name_for_user(&self, user_id: &str, name: &str) -> Result<SkillRow, DbError> {
        let now = aionui_common::now_ms();
        let result = sqlx::query(
            "UPDATE skills SET enabled = 0, deleted_at = ?, updated_at = ? \
             WHERE user_id = ? AND name = ? AND deleted_at IS NULL",
        )
        .bind(now)
        .bind(now)
        .bind(user_id)
        .bind(name)
        .execute(&self.pool)
        .await?;

        if result.rows_affected() == 0 {
            return Err(DbError::NotFound(format!("skill '{name}'")));
        }

        self.find_by_name_any_for_user(user_id, name)
            .await?
            .ok_or_else(|| DbError::NotFound(format!("skill '{name}'")))
    }

    async fn create_import_record(
        &self,
        params: CreateSkillImportRecordParams<'_>,
    ) -> Result<SkillImportRecordRow, DbError> {
        self.create_import_record_for_user(DEFAULT_USER_ID, params).await
    }

    async fn create_import_record_for_user(
        &self,
        user_id: &str,
        params: CreateSkillImportRecordParams<'_>,
    ) -> Result<SkillImportRecordRow, DbError> {
        let id = aionui_common::generate_prefixed_id("skill_import");
        let now = aionui_common::now_ms();

        sqlx::query(
            "INSERT INTO skill_import_records \
                (id, operation_id, source_label, source_path, source_name, skill_id, skill_name, \
                 status, error_code, error_path, actual_bytes, limit_bytes, line, column, created_at, user_id, \
                 source_url, source_ref, source_version, content_sha256, license) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&id)
        .bind(params.operation_id)
        .bind(params.source_label)
        .bind(params.source_path)
        .bind(params.source_name)
        .bind(params.skill_id)
        .bind(params.skill_name)
        .bind(params.status)
        .bind(params.error_code)
        .bind(params.error_path)
        .bind(params.actual_bytes)
        .bind(params.limit_bytes)
        .bind(params.line)
        .bind(params.column)
        .bind(now)
        .bind(user_id)
        .bind(params.source_url)
        .bind(params.source_ref)
        .bind(params.source_version)
        .bind(params.content_sha256)
        .bind(params.license)
        .execute(&self.pool)
        .await?;

        let row = sqlx::query_as::<_, SkillImportRecordRow>("SELECT * FROM skill_import_records WHERE id = ?")
            .bind(&id)
            .fetch_one(&self.pool)
            .await?;
        Ok(row)
    }

    async fn list_import_records(&self, limit: i64) -> Result<Vec<SkillImportRecordRow>, DbError> {
        self.list_import_records_for_user(DEFAULT_USER_ID, limit).await
    }

    async fn list_import_records_for_user(
        &self,
        user_id: &str,
        limit: i64,
    ) -> Result<Vec<SkillImportRecordRow>, DbError> {
        let rows = sqlx::query_as::<_, SkillImportRecordRow>(
            "SELECT * FROM skill_import_records WHERE user_id = ? ORDER BY created_at DESC, id DESC LIMIT ?",
        )
        .bind(user_id)
        .bind(limit.max(0))
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    async fn delete_import_record_for_user(&self, user_id: &str, id: &str) -> Result<bool, DbError> {
        let result = sqlx::query("DELETE FROM skill_import_records WHERE id = ? AND user_id = ?")
            .bind(id)
            .bind(user_id)
            .execute(&self.pool)
            .await?;
        Ok(result.rows_affected() > 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::init_database_memory;

    const USER_A: &str = "system_default_user";
    const USER_B: &str = "user_b";

    async fn setup() -> (SqliteSkillRepository, crate::Database) {
        let db = init_database_memory().await.unwrap();
        let repo = SqliteSkillRepository::new(db.pool().clone());
        ensure_user(&db, USER_B).await;
        (repo, db)
    }

    async fn ensure_user(db: &crate::Database, user_id: &str) {
        sqlx::query(
            "INSERT INTO users (id, user_type, username, password_hash, status, session_generation, created_at, updated_at) \
             VALUES (?, 'local', ?, 'hash', 'active', 0, 1, 1)",
        )
        .bind(user_id)
        .bind(user_id)
        .execute(db.pool())
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn upsert_restores_soft_deleted_skill() {
        let (repo, _db) = setup().await;

        let created = repo
            .upsert(UpsertSkillParams {
                name: "sample",
                description: Some("Old"),
                path: "/tmp/old",
                source: "user",
                enabled: true,
            })
            .await
            .unwrap();
        repo.delete_by_name("sample").await.unwrap();

        let restored = repo
            .upsert(UpsertSkillParams {
                name: "sample",
                description: Some("New"),
                path: "/tmp/new",
                source: "user",
                enabled: true,
            })
            .await
            .unwrap();

        assert_eq!(restored.id, created.id);
        assert_eq!(restored.description.as_deref(), Some("New"));
        assert_eq!(restored.path, "/tmp/new");
        assert_eq!(restored.deleted_at, None);
        assert!(repo.find_by_name("sample").await.unwrap().is_some());
    }

    #[tokio::test]
    async fn list_filters_soft_deleted_skills() {
        let (repo, _db) = setup().await;

        repo.upsert(UpsertSkillParams {
            name: "active",
            description: None,
            path: "/tmp/active",
            source: "user",
            enabled: true,
        })
        .await
        .unwrap();
        repo.upsert(UpsertSkillParams {
            name: "deleted",
            description: None,
            path: "/tmp/deleted",
            source: "user",
            enabled: true,
        })
        .await
        .unwrap();
        repo.delete_by_name("deleted").await.unwrap();

        let names: Vec<_> = repo.list().await.unwrap().into_iter().map(|row| row.name).collect();
        assert_eq!(names, vec!["active"]);
        assert!(repo.find_by_name_any("deleted").await.unwrap().is_some());
    }

    #[tokio::test]
    async fn import_records_keep_structured_error_details() {
        let (repo, _db) = setup().await;

        let row = repo
            .create_import_record(CreateSkillImportRecordParams {
                operation_id: "import_1",
                source_label: "parent-pack",
                source_path: Some("/tmp/parent-pack"),
                source_name: "beta-skill",
                skill_id: None,
                skill_name: None,
                status: "failed",
                error_code: Some("SKILL_IMPORT_FILE_TOO_LARGE"),
                error_path: Some("assets/movie.mp4"),
                actual_bytes: Some(73_400_320),
                limit_bytes: Some(10_485_760),
                line: None,
                column: None,
                source_url: None,
                source_ref: None,
                source_version: None,
                content_sha256: None,
                license: None,
            })
            .await
            .unwrap();

        assert_eq!(row.operation_id, "import_1");
        assert_eq!(row.error_path.as_deref(), Some("assets/movie.mp4"));
        assert_eq!(row.actual_bytes, Some(73_400_320));
        assert_eq!(row.limit_bytes, Some(10_485_760));
        let records = repo.list_import_records(10).await.unwrap();
        assert_eq!(records.len(), 1);
    }

    #[tokio::test]
    async fn skill_operations_are_scoped_by_user() {
        let (repo, _db) = setup().await;

        let first = repo
            .upsert_for_user(
                USER_A,
                UpsertSkillParams {
                    name: "shared",
                    description: Some("A"),
                    path: "/tmp/a",
                    source: "user",
                    enabled: true,
                },
            )
            .await
            .unwrap();
        let second = repo
            .upsert_for_user(
                USER_B,
                UpsertSkillParams {
                    name: "shared",
                    description: Some("B"),
                    path: "/tmp/b",
                    source: "user",
                    enabled: true,
                },
            )
            .await
            .unwrap();

        assert_ne!(first.id, second.id);
        assert_eq!(
            repo.find_by_name_for_user(USER_A, "shared")
                .await
                .unwrap()
                .unwrap()
                .path,
            "/tmp/a"
        );
        assert_eq!(
            repo.find_by_name_for_user(USER_B, "shared")
                .await
                .unwrap()
                .unwrap()
                .path,
            "/tmp/b"
        );

        repo.delete_by_name_for_user(USER_A, "shared").await.unwrap();

        assert!(repo.find_by_name_for_user(USER_A, "shared").await.unwrap().is_none());
        assert!(repo.find_by_name_for_user(USER_B, "shared").await.unwrap().is_some());
    }

    #[tokio::test]
    async fn global_builtin_skill_is_visible_to_all_users_and_user_skill_overrides_it() {
        let (repo, _db) = setup().await;

        repo.upsert_global(UpsertSkillParams {
            name: "shared",
            description: Some("Global"),
            path: "/tmp/global",
            source: "builtin",
            enabled: true,
        })
        .await
        .unwrap();

        assert_eq!(
            repo.find_by_name_for_user(USER_B, "shared")
                .await
                .unwrap()
                .unwrap()
                .path,
            "/tmp/global"
        );

        repo.upsert_for_user(
            USER_B,
            UpsertSkillParams {
                name: "shared",
                description: Some("B"),
                path: "/tmp/b",
                source: "user",
                enabled: true,
            },
        )
        .await
        .unwrap();

        assert_eq!(
            repo.find_by_name_for_user(USER_B, "shared")
                .await
                .unwrap()
                .unwrap()
                .path,
            "/tmp/b"
        );
        assert_eq!(
            repo.find_by_name_for_user(USER_A, "shared")
                .await
                .unwrap()
                .unwrap()
                .path,
            "/tmp/global"
        );
    }

    #[tokio::test]
    async fn migration_050_provenance_roundtrips_and_clears_on_local_overwrite() {
        let (repo, db) = setup().await;

        // Migration 050 added the provenance columns to both tables.
        let skill_columns: Vec<(String,)> = sqlx::query_as("SELECT name FROM pragma_table_info('skills')")
            .fetch_all(db.pool())
            .await
            .unwrap();
        let skill_column_names: Vec<&str> = skill_columns.iter().map(|(name,)| name.as_str()).collect();
        for expected in [
            "source_url",
            "source_path",
            "source_ref",
            "source_version",
            "content_sha256",
            "license",
            "has_scripts",
            "imported_at",
        ] {
            assert!(skill_column_names.contains(&expected), "missing skills.{expected}");
        }
        let record_columns: Vec<(String,)> =
            sqlx::query_as("SELECT name FROM pragma_table_info('skill_import_records')")
                .fetch_all(db.pool())
                .await
                .unwrap();
        let record_column_names: Vec<&str> = record_columns.iter().map(|(name,)| name.as_str()).collect();
        for expected in [
            "source_url",
            "source_ref",
            "source_version",
            "content_sha256",
            "license",
        ] {
            assert!(
                record_column_names.contains(&expected),
                "missing skill_import_records.{expected}"
            );
        }

        let params = || UpsertSkillParams {
            name: "remote-skill",
            description: Some("Remote"),
            path: "/tmp/remote-skill",
            source: "user",
            enabled: true,
        };
        let row = repo
            .upsert_imported_for_user(
                USER_A,
                params(),
                SkillProvenanceParams {
                    source_url: Some("https://github.com/owner/repo"),
                    source_path: Some("skills/remote-skill"),
                    source_ref: Some("main@abc123"),
                    source_version: Some("1.0.0"),
                    content_sha256: Some("deadbeef"),
                    license: Some("MIT"),
                    has_scripts: true,
                    imported_at: Some(12345),
                },
            )
            .await
            .unwrap();
        assert_eq!(row.source_url.as_deref(), Some("https://github.com/owner/repo"));
        assert_eq!(row.source_path.as_deref(), Some("skills/remote-skill"));
        assert_eq!(row.source_ref.as_deref(), Some("main@abc123"));
        assert_eq!(row.source_version.as_deref(), Some("1.0.0"));
        assert_eq!(row.content_sha256.as_deref(), Some("deadbeef"));
        assert_eq!(row.license.as_deref(), Some("MIT"));
        assert!(row.has_scripts);
        assert_eq!(row.imported_at, Some(12345));

        // A local overwrite passes empty provenance and must clear the
        // remote-origin columns instead of keeping stale metadata.
        let cleared = repo
            .upsert_imported_for_user(USER_A, params(), SkillProvenanceParams::default())
            .await
            .unwrap();
        assert!(cleared.source_url.is_none());
        assert!(cleared.source_path.is_none());
        assert!(cleared.source_ref.is_none());
        assert!(cleared.source_version.is_none());
        assert!(cleared.content_sha256.is_none());
        assert!(cleared.license.is_none());
        assert!(!cleared.has_scripts);
        assert!(cleared.imported_at.is_some());
    }

    #[tokio::test]
    async fn import_records_persist_provenance_columns() {
        let (repo, _db) = setup().await;
        let row = repo
            .create_import_record_for_user(
                USER_A,
                CreateSkillImportRecordParams {
                    operation_id: "op-provenance",
                    source_label: "Anthropic Skills",
                    source_path: Some("skills/alpha"),
                    source_name: "alpha",
                    skill_id: None,
                    skill_name: Some("alpha"),
                    status: "imported",
                    error_code: None,
                    error_path: None,
                    actual_bytes: Some(100),
                    limit_bytes: None,
                    line: None,
                    column: None,
                    source_url: Some("https://github.com/anthropics/skills"),
                    source_ref: Some("main@abc123"),
                    source_version: Some("0.6.21"),
                    content_sha256: Some("cafebabe"),
                    license: Some("Apache-2.0"),
                },
            )
            .await
            .unwrap();
        assert_eq!(row.source_url.as_deref(), Some("https://github.com/anthropics/skills"));
        assert_eq!(row.source_ref.as_deref(), Some("main@abc123"));
        assert_eq!(row.source_version.as_deref(), Some("0.6.21"));
        assert_eq!(row.content_sha256.as_deref(), Some("cafebabe"));
        assert_eq!(row.license.as_deref(), Some("Apache-2.0"));
        let records = repo.list_import_records_for_user(USER_A, 5).await.unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].content_sha256.as_deref(), Some("cafebabe"));
    }

    #[tokio::test]
    async fn import_records_are_scoped_by_user() {
        let (repo, _db) = setup().await;

        for user_id in [USER_A, USER_B] {
            repo.create_import_record_for_user(
                user_id,
                CreateSkillImportRecordParams {
                    operation_id: user_id,
                    source_label: "pack",
                    source_path: None,
                    source_name: "skill",
                    skill_id: None,
                    skill_name: None,
                    status: "imported",
                    error_code: None,
                    error_path: None,
                    actual_bytes: None,
                    limit_bytes: None,
                    line: None,
                    column: None,
                    source_url: None,
                    source_ref: None,
                    source_version: None,
                    content_sha256: None,
                    license: None,
                },
            )
            .await
            .unwrap();
        }

        let a_records = repo.list_import_records_for_user(USER_A, 10).await.unwrap();
        let b_records = repo.list_import_records_for_user(USER_B, 10).await.unwrap();
        assert_eq!(a_records.len(), 1);
        assert_eq!(a_records[0].operation_id, USER_A);
        assert_eq!(b_records.len(), 1);
        assert_eq!(b_records[0].operation_id, USER_B);
    }
}
