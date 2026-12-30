use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use aionui_api_types::{
    ImportSkillResponse, SkillImportUrlItem, SkillMarketInstallRequest, SkillMarketInstallResponse, SkillMarketItem,
    SkillMarketListQuery, SkillMarketListResponse, SkillMarketSourceResponse,
};
use aionui_db::ISkillRepository;
use sha2::{Digest, Sha256};

use crate::error::ExtensionError;
use crate::skill_service::{self, RemoteImportedSkill, RemoteSkillImportContext, SkillPaths, ZipExtractLimits};

use super::archive;
use super::cache::{self, CachedSourceItem, MarketIndex, SourceSnapshot};
use super::fetcher::{self, FetchedBody, FetcherConfig};
use super::sources::{SOURCES, SourceDef};

/// Tuning knobs for the market service (overridable in tests).
#[derive(Debug, Clone)]
pub struct MarketConfig {
    pub fetcher: FetcherConfig,
    pub ttl_ms: i64,
    pub backoff_ms: [i64; 3],
    /// Test-only override of the upstream zip URL per source id.
    pub zip_url_overrides: HashMap<String, String>,
}

impl Default for MarketConfig {
    fn default() -> Self {
        Self {
            fetcher: FetcherConfig::default(),
            ttl_ms: 24 * 60 * 60 * 1000,
            backoff_ms: [60_000, 5 * 60_000, 30 * 60_000],
            zip_url_overrides: HashMap::new(),
        }
    }
}

/// Skills market and URL-import service (REQ-056).
pub struct SkillMarketService {
    skill_paths: SkillPaths,
    cache_root: PathBuf,
    cfg: MarketConfig,
    locks: tokio::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

impl SkillMarketService {
    pub fn new(skill_paths: SkillPaths) -> Self {
        Self::with_config(skill_paths, MarketConfig::default())
    }

    pub fn with_config(skill_paths: SkillPaths, cfg: MarketConfig) -> Self {
        let cache_root = cache::cache_root(&skill_paths.data_dir);
        Self {
            skill_paths,
            cache_root,
            cfg,
            locks: tokio::sync::Mutex::new(HashMap::new()),
        }
    }

    async fn source_lock(&self, source_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.locks.lock().await;
        locks
            .entry(source_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    fn zip_url(&self, source: &SourceDef) -> String {
        self.cfg
            .zip_url_overrides
            .get(source.id)
            .cloned()
            .unwrap_or_else(|| source.zip_url())
    }

    fn record_failure(
        &self,
        source: &SourceDef,
        snapshot: &mut SourceSnapshot,
        has_zip: bool,
        message: String,
        now: i64,
    ) {
        snapshot.consecutive_failures = snapshot.consecutive_failures.saturating_add(1);
        let index = (snapshot.consecutive_failures.saturating_sub(1) as usize).min(self.cfg.backoff_ms.len() - 1);
        snapshot.next_retry_at = Some(now + self.cfg.backoff_ms[index]);
        snapshot.last_error = Some(message.clone());
        if has_zip && snapshot.fetched_at.is_some() {
            snapshot.stale = true;
            snapshot.warning = Some(format!(
                "{}: using stale cache (refresh failed: {message})",
                source.name
            ));
        } else {
            snapshot.warning = Some(format!("{}: {message}", source.name));
        }
    }

    async fn ensure_source(&self, source: &SourceDef, index: &mut MarketIndex, force_refresh: bool) {
        let now = aionui_common::now_ms();
        let zip_path = cache::source_zip_path(&self.cache_root, source.id);
        let has_zip = zip_path.is_file();
        let snapshot = index.sources.get(source.id).cloned().unwrap_or_else(|| SourceSnapshot {
            id: source.id.to_owned(),
            ..Default::default()
        });
        let is_fresh = has_zip
            && snapshot
                .fetched_at
                .is_some_and(|t| now.saturating_sub(t) < self.cfg.ttl_ms);
        if !force_refresh && is_fresh {
            return;
        }
        if !force_refresh && snapshot.next_retry_at.is_some_and(|t| t > now) {
            return;
        }

        let lock = self.source_lock(source.id).await;
        let _guard = lock.lock().await;

        // Re-read disk state after acquiring the per-source lock in case a
        // concurrent request refreshed this source while we waited.
        let disk_index = cache::load_index(&self.cache_root);
        let mut snapshot = disk_index.sources.get(source.id).cloned().unwrap_or(snapshot);
        let now = aionui_common::now_ms();
        let zip_path = cache::source_zip_path(&self.cache_root, source.id);
        let has_zip = zip_path.is_file();
        if !force_refresh
            && has_zip
            && snapshot
                .fetched_at
                .is_some_and(|t| now.saturating_sub(t) < self.cfg.ttl_ms)
        {
            index.sources.insert(source.id.to_owned(), snapshot);
            return;
        }

        let zip_url = self.zip_url(source);
        let result = fetcher::fetch_url(
            &zip_url,
            snapshot.etag.as_deref(),
            &self.cfg.fetcher,
            self.cfg.fetcher.total_timeout,
            self.cfg.fetcher.zip_limit_bytes,
        )
        .await;

        match result {
            Ok(FetchedBody::Ok { bytes, etag, .. }) => match archive::scan_archive_skills(source, &bytes) {
                Ok(skills) => match cache::write_source_zip(&self.cache_root, source.id, &bytes).await {
                    Ok(_) => {
                        let sha256 = hex::encode(Sha256::digest(&bytes));
                        let short = &sha256[..sha256.len().min(12)];
                        let source_ref = format!("{}@{short}", source.branch);
                        snapshot.items = skills
                            .into_iter()
                            .map(|skill| CachedSourceItem {
                                name: skill.name,
                                description: skill.description,
                                path: skill.path,
                                version: skill.version.clone().or_else(|| Some(source_ref.clone())),
                                license: skill.license,
                                has_scripts: skill.has_scripts,
                                source_ref: Some(source_ref.clone()),
                            })
                            .collect();
                        snapshot.etag = etag;
                        snapshot.archive_sha256 = Some(sha256);
                        snapshot.fetched_at = Some(now);
                        snapshot.last_error = None;
                        snapshot.consecutive_failures = 0;
                        snapshot.next_retry_at = None;
                        snapshot.stale = false;
                        snapshot.warning = None;
                    }
                    Err(err) => self.record_failure(source, &mut snapshot, has_zip, err.to_string(), now),
                },
                Err(err) => self.record_failure(source, &mut snapshot, has_zip, err.to_string(), now),
            },
            Ok(FetchedBody::NotModified) if has_zip => {
                snapshot.fetched_at = Some(now);
                snapshot.last_error = None;
                snapshot.consecutive_failures = 0;
                snapshot.next_retry_at = None;
                snapshot.stale = false;
                snapshot.warning = None;
            }
            Ok(FetchedBody::NotModified) => {
                self.record_failure(
                    source,
                    &mut snapshot,
                    has_zip,
                    "source returned 304 without a cached archive".to_owned(),
                    now,
                );
            }
            Err(err) => self.record_failure(source, &mut snapshot, has_zip, err.to_string(), now),
        }

        index.sources.insert(source.id.to_owned(), snapshot);
        let _ = cache::save_index(&self.cache_root, index).await;
    }

    /// `GET /api/skills/market`.
    pub async fn list(
        &self,
        user_id: &str,
        repo: &dyn ISkillRepository,
        query: &SkillMarketListQuery,
    ) -> Result<SkillMarketListResponse, ExtensionError> {
        let mut index = cache::load_index(&self.cache_root);
        let in_scope: Vec<&SourceDef> = match query.source.as_deref() {
            Some(id) => SourceDef::find(id).into_iter().collect(),
            None => SOURCES.iter().collect(),
        };
        for source in &in_scope {
            let force = query.refresh.unwrap_or(false);
            self.ensure_source(source, &mut index, force).await;
        }
        let _ = cache::save_index(&self.cache_root, &index).await;

        let any_snapshot = in_scope
            .iter()
            .any(|source| index.sources.get(source.id).and_then(|s| s.fetched_at).is_some());
        if !in_scope.is_empty() && !any_snapshot {
            let details = in_scope
                .iter()
                .filter_map(|source| index.sources.get(source.id).and_then(|s| s.warning.clone()))
                .collect::<Vec<_>>()
                .join("; ");
            return Err(ExtensionError::SkillMarketUnavailable(if details.is_empty() {
                "no cached skills market catalog".to_owned()
            } else {
                details
            }));
        }
        if in_scope.is_empty() {
            return Ok(SkillMarketListResponse {
                items: Vec::new(),
                sources: Vec::new(),
                fetched_at: None,
                stale: false,
                warnings: Vec::new(),
            });
        }

        let rows = repo.list_for_user(user_id).await?;
        let q = query
            .q
            .as_deref()
            .map(|q| q.trim().to_ascii_lowercase())
            .filter(|q| !q.is_empty());

        let mut items = Vec::new();
        let mut sources = Vec::new();
        let mut warnings = Vec::new();
        let mut any_stale = false;
        let mut latest_fetched_at: Option<i64> = None;

        for source in &in_scope {
            let snapshot = index.sources.get(source.id).cloned().unwrap_or_else(|| SourceSnapshot {
                id: source.id.to_owned(),
                ..Default::default()
            });
            if let Some(warning) = &snapshot.warning {
                warnings.push(warning.clone());
            }
            any_stale |= snapshot.stale;
            if let Some(fetched_at) = snapshot.fetched_at {
                latest_fetched_at = Some(latest_fetched_at.map_or(fetched_at, |cur| cur.max(fetched_at)));
            }
            sources.push(SkillMarketSourceResponse {
                id: source.id.to_owned(),
                name: source.name.to_owned(),
                kind: source.kind,
                repo_url: source.repo_url(),
                license: Some(source.license.to_owned()),
                skill_count: snapshot.items.len(),
                fetched_at: snapshot.fetched_at,
                stale: snapshot.stale,
                warning: snapshot.warning.clone(),
            });

            let repo_url = source.repo_url();
            for cached in &snapshot.items {
                if let Some(q) = &q
                    && !cached.name.to_ascii_lowercase().contains(q)
                    && !cached.description.to_ascii_lowercase().contains(q)
                {
                    continue;
                }
                let installed_row = rows.iter().find(|row| {
                    row.name == cached.name
                        && row.source_url.as_deref() == Some(repo_url.as_str())
                        && row.source_path.as_deref() == Some(cached.path.as_str())
                });
                items.push(SkillMarketItem {
                    name: cached.name.clone(),
                    description: cached.description.clone(),
                    source: source.id.to_owned(),
                    source_name: source.name.to_owned(),
                    source_kind: source.kind,
                    url: source.skill_page_url(&cached.path),
                    repo_url: repo_url.clone(),
                    path: cached.path.clone(),
                    version: cached.version.clone(),
                    license: cached.license.clone(),
                    stars: None,
                    installed: installed_row.is_some(),
                    installed_version: installed_row.and_then(|row| row.source_version.clone()),
                    has_scripts: cached.has_scripts,
                    source_ref: cached.source_ref.clone(),
                });
            }
        }

        Ok(SkillMarketListResponse {
            items,
            sources,
            fetched_at: latest_fetched_at,
            stale: any_stale,
            warnings,
        })
    }

    /// `POST /api/skills/market/install`.
    pub async fn install(
        &self,
        user_id: &str,
        repo: &dyn ISkillRepository,
        req: &SkillMarketInstallRequest,
    ) -> Result<SkillMarketInstallResponse, ExtensionError> {
        let name = req.name.trim();
        if name.is_empty() {
            return Err(ExtensionError::InvalidRequest(
                "skill name must not be empty".to_owned(),
            ));
        }

        let targets: Vec<&SourceDef> = match req.source.as_deref() {
            Some(id) => {
                vec![SourceDef::find(id).ok_or_else(|| ExtensionError::SkillMarketSourceUnknown(id.to_owned()))?]
            }
            None => SOURCES.iter().collect(),
        };

        let mut index = cache::load_index(&self.cache_root);
        for source in &targets {
            self.ensure_source(source, &mut index, false).await;
        }
        let _ = cache::save_index(&self.cache_root, &index).await;

        let mut candidates: Vec<(&SourceDef, CachedSourceItem)> = Vec::new();
        for source in &targets {
            if let Some(snapshot) = index.sources.get(source.id) {
                for item in &snapshot.items {
                    if item.name == name {
                        candidates.push((source, item.clone()));
                    }
                }
            }
        }
        if candidates.is_empty() {
            let any_snapshot = targets
                .iter()
                .any(|source| index.sources.get(source.id).and_then(|s| s.fetched_at).is_some());
            if !any_snapshot {
                if let Some(id) = &req.source
                    && let Some(error) = index.sources.get(id).and_then(|s| s.last_error.clone())
                {
                    return Err(ExtensionError::SkillMarketFetchFailed(error));
                }
                return Err(ExtensionError::SkillMarketUnavailable(
                    "skills market has no cached catalog".to_owned(),
                ));
            }
            return Err(ExtensionError::SkillMarketSkillNotFound(name.to_owned()));
        }
        if candidates.len() > 1 {
            return Err(ExtensionError::SkillMarketAmbiguous(name.to_owned()));
        }
        let (source, item) = candidates.remove(0);

        if skill_service::builtin_skill_exists(&self.skill_paths, &item.name) {
            return Err(ExtensionError::SkillMarketBuiltinConflict(item.name));
        }

        let zip_path = cache::source_zip_path(&self.cache_root, source.id);
        if !zip_path.is_file() {
            return Err(ExtensionError::SkillMarketFetchFailed(
                "cached source archive is missing".to_owned(),
            ));
        }
        let zip_bytes = tokio::fs::read(&zip_path).await?;
        let archive_skill = archive::find_archive_skill(source, &zip_bytes, &item.name)?
            .ok_or_else(|| ExtensionError::SkillMarketSkillNotFound(name.to_owned()))?;

        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let temp_root = self
            .skill_paths
            .user_skills_dir
            .join(".import-tmp")
            .join(format!("market-{}-{nonce}", std::process::id()));
        let extract_dir = temp_root.join("skill");

        let result = async {
            tokio::fs::create_dir_all(&temp_root).await?;
            skill_service::extract_zip_prefix_from_archive(
                &zip_path,
                &archive_skill.path,
                &extract_dir,
                ZipExtractLimits::default(),
            )
            .map_err(map_zip_extract_error)?;
            let ctx = RemoteSkillImportContext {
                operation_id: aionui_common::generate_prefixed_id("skill_import_op"),
                source_label: source.name.to_owned(),
                source_url: source.repo_url(),
                source_ref: item.source_ref.clone(),
                license_fallback: archive_skill.license.clone().or_else(|| item.license.clone()),
                version_fallback: item.version.clone(),
                validate_remote: true,
            };
            let imported: RemoteImportedSkill = skill_service::import_remote_skill_dir_for_user(
                &self.skill_paths,
                repo,
                user_id,
                &extract_dir,
                Some(archive_skill.path.as_str()),
                &ctx,
            )
            .await?;
            Ok::<RemoteImportedSkill, ExtensionError>(imported)
        }
        .await;

        let _ = tokio::fs::remove_dir_all(&temp_root).await;
        let _ = tokio::fs::remove_dir(self.skill_paths.user_skills_dir.join(".import-tmp")).await;

        let imported = result?;
        Ok(SkillMarketInstallResponse {
            skill_name: imported.name.clone(),
            skill_names: vec![imported.name],
            failed: Vec::new(),
            source: source.id.to_owned(),
            source_url: source.repo_url(),
            source_path: archive_skill.path,
            source_ref: item.source_ref,
            version: imported.version,
            license: imported.license,
            content_sha256: Some(imported.content_sha256),
            has_scripts: imported.has_scripts,
            overwritten: imported.overwritten,
            installed_at: aionui_common::now_ms(),
        })
    }

    /// `POST /api/skills/import-url`.
    pub async fn import_url(
        &self,
        user_id: &str,
        repo: &dyn ISkillRepository,
        raw_url: &str,
    ) -> Result<ImportSkillResponse, ExtensionError> {
        let plan = fetcher::plan_import_url(raw_url, self.cfg.fetcher.allow_loopback)?;
        let markdown_hint = plan.markdown_hint;
        let timeout = if markdown_hint {
            self.cfg.fetcher.markdown_timeout
        } else {
            self.cfg.fetcher.total_timeout
        };
        let limit = if markdown_hint {
            self.cfg.fetcher.markdown_limit_bytes
        } else {
            self.cfg.fetcher.zip_limit_bytes
        };
        let fetched = fetcher::fetch_url(&plan.fetch_url, None, &self.cfg.fetcher, timeout, limit).await?;
        let (bytes, content_type) = match fetched {
            FetchedBody::Ok {
                bytes, content_type, ..
            } => (bytes, content_type),
            FetchedBody::NotModified => {
                return Err(ExtensionError::SkillImportUrlFetchFailed(
                    "unexpected 304 response".to_owned(),
                ));
            }
        };

        let content_type_lower = content_type.as_deref().unwrap_or("").to_ascii_lowercase();
        let is_zip = bytes.starts_with(&[0x50, 0x4b, 0x03, 0x04]) || content_type_lower.contains("zip");

        if !is_zip {
            let looks_textual = content_type_lower.starts_with("text/")
                || content_type_lower.contains("markdown")
                || markdown_hint
                || bytes.starts_with(b"---");
            if !looks_textual {
                return Err(ExtensionError::SkillImportUrlUnsupportedType(
                    "response is neither a zip archive nor a SKILL.md document".to_owned(),
                ));
            }
            let content = String::from_utf8(bytes.clone())
                .map_err(|_| ExtensionError::SkillImportUrlUnsupportedType("response is not valid UTF-8".to_owned()))?;
            if skill_service::parse_skill_frontmatter_meta(&content).is_none() {
                return Err(ExtensionError::SkillImportUrlUnsupportedType(
                    "response does not contain a valid SKILL.md frontmatter".to_owned(),
                ));
            }
            if bytes.len() as u64 > self.cfg.fetcher.markdown_limit_bytes {
                return Err(ExtensionError::SkillImportUrlTooLarge {
                    limit_bytes: self.cfg.fetcher.markdown_limit_bytes,
                    actual_bytes: Some(bytes.len() as u64),
                });
            }

            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            let temp_root = self
                .skill_paths
                .user_skills_dir
                .join(".import-tmp")
                .join(format!("url-{}-{nonce}", std::process::id()));
            let skill_dir = temp_root.join("skill");
            let result = async {
                tokio::fs::create_dir_all(&skill_dir).await?;
                tokio::fs::write(skill_dir.join("SKILL.md"), &bytes).await?;
                let ctx = RemoteSkillImportContext {
                    operation_id: aionui_common::generate_prefixed_id("skill_import_op"),
                    source_label: plan.canonical_source_url.clone(),
                    source_url: plan.canonical_source_url.clone(),
                    source_ref: plan.source_ref.clone(),
                    license_fallback: None,
                    version_fallback: None,
                    validate_remote: true,
                };
                skill_service::import_remote_skill_dir_for_user(
                    &self.skill_paths,
                    repo,
                    user_id,
                    &skill_dir,
                    Some("SKILL.md"),
                    &ctx,
                )
                .await
            }
            .await;
            let _ = tokio::fs::remove_dir_all(&temp_root).await;
            let _ = tokio::fs::remove_dir(self.skill_paths.user_skills_dir.join(".import-tmp")).await;
            let imported = result?;
            return Ok(ImportSkillResponse {
                skill_name: imported.name.clone(),
                skill_names: vec![imported.name.clone()],
                failed: Vec::new(),
                source_url: Some(plan.canonical_source_url),
                source_ref: plan.source_ref,
                version: imported.version.clone(),
                license: imported.license.clone(),
                content_sha256: Some(imported.content_sha256.clone()),
                skills: vec![SkillImportUrlItem {
                    name: imported.name,
                    source_path: Some("SKILL.md".to_owned()),
                    content_sha256: Some(imported.content_sha256),
                    has_scripts: imported.has_scripts,
                    version: imported.version,
                    license: imported.license,
                }],
            });
        }

        // Zip archive import (single or multi-skill).
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let temp_root = self
            .skill_paths
            .user_skills_dir
            .join(".import-tmp")
            .join(format!("url-{}-{nonce}", std::process::id()));
        let zip_path = temp_root.join("download.zip");
        let extract_root = temp_root.join("extracted");

        let result = async {
            tokio::fs::create_dir_all(&extract_root).await?;
            tokio::fs::write(&zip_path, &bytes).await?;
            let archive_path = zip_path.clone();
            let destination = extract_root.clone();
            let extracted = tokio::task::spawn_blocking(move || {
                skill_service::extract_zip_archive_with_limits(&archive_path, &destination, ZipExtractLimits::default())
            })
            .await
            .map_err(|err| ExtensionError::SkillImportInvalidZip(format!("Zip extraction task failed: {err}")))?;
            extracted.map_err(map_zip_extract_error)?;

            let mut skill_dirs = Vec::new();
            collect_remote_skill_dirs(&extract_root, &mut skill_dirs).await?;
            skill_dirs.sort();
            skill_dirs.dedup();
            if skill_dirs.is_empty() {
                return Err(ExtensionError::SkillImportNoSkillFound(
                    plan.canonical_source_url.clone(),
                ));
            }
            // Pre-validate every skill directory so a failure leaves no
            // partial imports or leftover directories.
            for dir in &skill_dirs {
                skill_service::validate_remote_skill_dir(dir).await?;
            }
            let ctx = RemoteSkillImportContext {
                operation_id: aionui_common::generate_prefixed_id("skill_import_op"),
                source_label: plan.canonical_source_url.clone(),
                source_url: plan.canonical_source_url.clone(),
                source_ref: plan.source_ref.clone(),
                license_fallback: None,
                version_fallback: None,
                validate_remote: true,
            };
            let mut imported: Vec<RemoteImportedSkill> = Vec::new();
            for dir in &skill_dirs {
                let relative = dir
                    .strip_prefix(&extract_root)
                    .map(|path| path.to_string_lossy().replace('\\', "/"))
                    .ok();
                match skill_service::import_remote_skill_dir_for_user(
                    &self.skill_paths,
                    repo,
                    user_id,
                    dir,
                    relative.as_deref(),
                    &ctx,
                )
                .await
                {
                    Ok(skill) => imported.push(skill),
                    Err(err) => {
                        // P5-1772 (REQ-056): a failed batch rolls back the
                        // newly created skills that already landed (newest
                        // first) and then surfaces the original failure.
                        // Overwritten skills keep their new content (see
                        // `rollback_imported_skill_for_user`).
                        for skill in imported.iter().rev() {
                            skill_service::rollback_imported_skill_for_user(&self.skill_paths, repo, user_id, skill)
                                .await;
                        }
                        return Err(err);
                    }
                }
            }
            Ok::<Vec<RemoteImportedSkill>, ExtensionError>(imported)
        }
        .await;

        let _ = tokio::fs::remove_dir_all(&temp_root).await;
        let _ = tokio::fs::remove_dir(self.skill_paths.user_skills_dir.join(".import-tmp")).await;
        let imported = result?;

        let skill_names: Vec<String> = imported.iter().map(|item| item.name.clone()).collect();
        let single = imported.len() == 1;
        let skills: Vec<SkillImportUrlItem> = imported
            .iter()
            .map(|item| SkillImportUrlItem {
                name: item.name.clone(),
                source_path: item.source_path.clone(),
                content_sha256: Some(item.content_sha256.clone()),
                has_scripts: item.has_scripts,
                version: item.version.clone(),
                license: item.license.clone(),
            })
            .collect();
        Ok(ImportSkillResponse {
            skill_name: skill_names.first().cloned().unwrap_or_default(),
            skill_names,
            failed: Vec::new(),
            source_url: Some(plan.canonical_source_url),
            source_ref: plan.source_ref,
            version: if single {
                imported.first().and_then(|item| item.version.clone())
            } else {
                None
            },
            license: if single {
                imported.first().and_then(|item| item.license.clone())
            } else {
                None
            },
            content_sha256: if single {
                imported.first().map(|item| item.content_sha256.clone())
            } else {
                None
            },
            skills,
        })
    }
}

fn map_zip_extract_error(err: ExtensionError) -> ExtensionError {
    match err {
        ExtensionError::PathTraversal(entry) => {
            ExtensionError::SkillImportInvalidZip(format!("unsafe zip entry path: {entry}"))
        }
        other => other,
    }
}

fn is_excluded_remote_dir_name(name: &str) -> bool {
    matches!(name, ".git" | "node_modules" | "target")
}

async fn collect_remote_skill_dirs(dir: &Path, result: &mut Vec<PathBuf>) -> Result<(), ExtensionError> {
    if dir.join("SKILL.md").is_file() {
        result.push(dir.to_path_buf());
        return Ok(());
    }
    let mut entries = tokio::fs::read_dir(dir).await?;
    while let Ok(Some(entry)) = entries.next_entry().await {
        let path = entry.path();
        let metadata = tokio::fs::symlink_metadata(&path).await?;
        if metadata.file_type().is_symlink() {
            return Err(ExtensionError::SkillImportSymlinkEntry(path.display().to_string()));
        }
        if !metadata.is_dir() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().to_ascii_lowercase();
        if is_excluded_remote_dir_name(&name) {
            continue;
        }
        let parent_is_tests = dir
            .file_name()
            .is_some_and(|parent| parent.to_string_lossy().eq_ignore_ascii_case("tests"));
        if name == "fixtures" && parent_is_tests {
            continue;
        }
        Box::pin(collect_remote_skill_dirs(&path, result)).await?;
    }
    Ok(())
}
