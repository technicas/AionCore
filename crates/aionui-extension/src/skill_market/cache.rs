use std::collections::HashMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::error::ExtensionError;

/// One skill entry derived from a source archive and cached in `index.json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CachedSourceItem {
    pub name: String,
    pub description: String,
    pub path: String,
    pub version: Option<String>,
    pub license: Option<String>,
    pub has_scripts: bool,
    pub source_ref: Option<String>,
}

/// Per-source cache state persisted in `{data_dir}/skills-market/index.json`.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SourceSnapshot {
    pub id: String,
    pub etag: Option<String>,
    pub archive_sha256: Option<String>,
    pub fetched_at: Option<i64>,
    pub last_error: Option<String>,
    pub consecutive_failures: u32,
    pub next_retry_at: Option<i64>,
    pub items: Vec<CachedSourceItem>,
    pub stale: bool,
    pub warning: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MarketIndex {
    pub sources: HashMap<String, SourceSnapshot>,
}

pub fn cache_root(data_dir: &Path) -> PathBuf {
    data_dir.join("skills-market")
}

pub fn source_zip_path(cache_root: &Path, source_id: &str) -> PathBuf {
    cache_root.join("cache").join(format!("{source_id}.zip"))
}

pub fn index_path(cache_root: &Path) -> PathBuf {
    cache_root.join("index.json")
}

pub fn load_index(cache_root: &Path) -> MarketIndex {
    let path = index_path(cache_root);
    match std::fs::read(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_default(),
        Err(_) => MarketIndex::default(),
    }
}

pub async fn save_index(cache_root: &Path, index: &MarketIndex) -> Result<(), ExtensionError> {
    tokio::fs::create_dir_all(cache_root).await?;
    let path = index_path(cache_root);
    let tmp = cache_root.join(format!("index.json.tmp-{}", std::process::id()));
    let rendered = serde_json::to_vec_pretty(index)?;
    tokio::fs::write(&tmp, rendered).await?;
    if tokio::fs::rename(&tmp, &path).await.is_err() {
        let _ = tokio::fs::remove_file(&path).await;
        tokio::fs::rename(&tmp, &path).await?;
    }
    Ok(())
}

pub async fn write_source_zip(cache_root: &Path, source_id: &str, bytes: &[u8]) -> Result<PathBuf, ExtensionError> {
    let path = source_zip_path(cache_root, source_id);
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    let tmp = path.with_extension(format!("zip.tmp-{}", std::process::id()));
    tokio::fs::write(&tmp, bytes).await?;
    if tokio::fs::rename(&tmp, &path).await.is_err() {
        let _ = tokio::fs::remove_file(&path).await;
        tokio::fs::rename(&tmp, &path).await?;
    }
    Ok(path)
}
