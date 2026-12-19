//! Path-security policy for channel file sending (BUG-152 §4.3/§4.4).
//!
//! Implements [`aionui_channel::attachment::AttachmentResolver`]: allowed roots
//! are the conversation workspace, the bound project's explorer roots, the
//! user-configured `channel.fileSend.allowedDirs` preference and the
//! `AIONUI_CHANNEL_FILE_ROOTS` env list. Relative paths resolve only against the
//! workspace; absolute paths must canonicalize inside an allowed root (blocking
//! `..` and symlink escapes). The file is validated for extension, sensitive
//! names, size and non-empty bytes, then read into memory so the channel plugin
//! never touches the filesystem.

use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use aionui_channel::attachment::{
    AttachmentError, AttachmentResolver, BatchRateLimiter, MAX_ATTACHMENT_FILE_BYTES, MAX_ATTACHMENT_IMAGE_BYTES,
};
use aionui_common::channel_send::{ChannelSendBlock, ChannelSendKind, sanitize_file_name};
use aionui_db::{IClientPreferenceRepository, IConversationRepository};
use aionui_project::{ProjectService, canonical};
use async_trait::async_trait;
use tracing::{debug, warn};

use aionui_channel::types::{MediaKind, OutboundAttachment};

/// Env list of extra allowed roots (platform PATH separator).
pub const CHANNEL_FILE_ROOTS_ENV: &str = "AIONUI_CHANNEL_FILE_ROOTS";
/// Client preference key holding a JSON array of allowed directories.
pub const CHANNEL_FILE_ALLOWED_DIRS_KEY: &str = "channel.fileSend.allowedDirs";
/// Strict sandbox env (same one `aionui_file`/`fs_sandbox` use).
const FS_ALLOWED_ROOTS_ENV: &str = "AIONUI_FS_ALLOWED_ROOTS";

const ALLOWED_FILE_EXTENSIONS: &[&str] = &[
    "pdf", "doc", "docx", "xls", "xlsx", "ppt", "pptx", "txt", "md", "csv", "json", "zip", "7z", "rar",
];
const ALLOWED_IMAGE_EXTENSIONS: &[&str] = &["png", "jpg", "jpeg", "webp", "gif", "bmp", "ico", "tif", "tiff", "heic"];
const DENIED_EXTENSIONS: &[&str] = &[
    "exe", "bat", "cmd", "com", "scr", "ps1", "vbs", "js", "msi", "dll", "so", "dylib", "sh", "lnk", "jar",
];
const SENSITIVE_DIRS: &[&str] = &[".ssh", ".gnupg", ".aws", ".azure", ".kube"];

/// App-layer attachment resolver with the full BUG-152 path policy.
pub struct ChannelAttachmentPolicy {
    conversations: Arc<dyn IConversationRepository>,
    projects: ProjectService,
    preferences: Arc<dyn IClientPreferenceRepository>,
    data_dir: PathBuf,
    _work_dir: PathBuf,
    env_file_roots: Vec<PathBuf>,
    strict_roots: Option<Vec<PathBuf>>,
    batch_limiter: BatchRateLimiter,
}

impl ChannelAttachmentPolicy {
    pub fn new(
        conversations: Arc<dyn IConversationRepository>,
        projects: ProjectService,
        preferences: Arc<dyn IClientPreferenceRepository>,
        data_dir: PathBuf,
        work_dir: PathBuf,
    ) -> Self {
        let env_file_roots = parse_path_env(std::env::var_os(CHANNEL_FILE_ROOTS_ENV).as_deref());
        let strict_roots = parse_optional_strict_roots(std::env::var_os(FS_ALLOWED_ROOTS_ENV).as_deref());
        Self {
            conversations,
            projects,
            preferences,
            data_dir,
            _work_dir: work_dir,
            env_file_roots,
            strict_roots,
            batch_limiter: BatchRateLimiter::default(),
        }
    }

    /// Override env-derived roots (tests; `None` clears strict mode).
    #[cfg(test)]
    pub fn with_roots_override(mut self, file_roots: Option<Vec<PathBuf>>, strict_roots: Option<Vec<PathBuf>>) -> Self {
        if let Some(roots) = file_roots {
            self.env_file_roots = roots;
        }
        self.strict_roots = strict_roots;
        self
    }

    async fn collect_allowed_roots(
        &self,
        user_id: &str,
        conversation_id: &str,
    ) -> Result<AllowedRoots, AttachmentError> {
        let row = self
            .conversations
            .get(user_id, conversation_id)
            .await
            .map_err(|_| AttachmentError::NotFound)?
            .ok_or(AttachmentError::NotFound)?;
        let extra: serde_json::Value = serde_json::from_str(&row.extra).unwrap_or_default();

        let mut roots: Vec<PathBuf> = Vec::new();
        // 1. Conversation workspace.
        let workspace = extra
            .get("workspace")
            .and_then(serde_json::Value::as_str)
            .filter(|value| !value.trim().is_empty())
            .map(PathBuf::from);
        let mut workspace_canonical: Option<PathBuf> = None;
        if let Some(workspace) = &workspace
            && let Ok(canonical) = std::fs::canonicalize(workspace)
            && canonical.is_dir()
        {
            workspace_canonical = Some(canonical.clone());
            push_unique(&mut roots, canonical);
        }

        // 2. Bound project explorer roots (workspace + attached folders).
        if let Some(project_id) = row.project_id.as_deref() {
            match self.projects.get_project(user_id, project_id).await {
                Ok(detail) => {
                    for entry in detail.explorer.entries {
                        if let Ok(path) = canonical::uri_to_path(&entry.folder.resource_canonical)
                            && let Ok(canonical) = std::fs::canonicalize(&path)
                            && canonical.is_dir()
                        {
                            push_unique(&mut roots, canonical);
                        }
                    }
                }
                Err(error) => {
                    warn!(conversation_id, %error, "channel attachment: project roots unavailable");
                }
            }
        }

        // 3. User preference `channel.fileSend.allowedDirs` (JSON array).
        if let Ok(prefs) = self
            .preferences
            .get_by_keys(user_id, &[CHANNEL_FILE_ALLOWED_DIRS_KEY])
            .await
        {
            for pref in prefs {
                if let Ok(dirs) = serde_json::from_str::<Vec<String>>(&pref.value) {
                    for dir in dirs {
                        if let Ok(canonical) = std::fs::canonicalize(Path::new(dir.trim()))
                            && canonical.is_dir()
                        {
                            push_unique(&mut roots, canonical);
                        }
                    }
                }
            }
        }

        // 4. Env allowed dirs (`AIONUI_CHANNEL_FILE_ROOTS`).
        for dir in &self.env_file_roots {
            if let Ok(canonical) = std::fs::canonicalize(dir)
                && canonical.is_dir()
            {
                push_unique(&mut roots, canonical);
            }
        }

        // Strict sandbox: every allowed root AND target must be inside the
        // configured registration roots. Fail closed when strict yields nothing.
        if let Some(strict) = &self.strict_roots {
            let canonical_strict: Vec<PathBuf> = strict
                .iter()
                .filter_map(|root| std::fs::canonicalize(root).ok())
                .filter(|root| root.is_dir())
                .collect();
            if canonical_strict.is_empty() {
                return Ok(AllowedRoots {
                    roots: Vec::new(),
                    workspace,
                    workspace_canonical,
                    strict_roots: Some(Vec::new()),
                });
            }
            roots.retain(|root| canonical_strict.iter().any(|strict_root| root.starts_with(strict_root)));
            return Ok(AllowedRoots {
                roots,
                workspace,
                workspace_canonical,
                strict_roots: Some(canonical_strict),
            });
        }

        Ok(AllowedRoots {
            roots,
            workspace,
            workspace_canonical,
            strict_roots: None,
        })
    }
}

struct AllowedRoots {
    roots: Vec<PathBuf>,
    workspace: Option<PathBuf>,
    /// Canonical conversation workspace (only when it exists and is a
    /// directory); used to exempt its files from the data_dir exclusion.
    workspace_canonical: Option<PathBuf>,
    strict_roots: Option<Vec<PathBuf>>,
}

#[async_trait]
impl AttachmentResolver for ChannelAttachmentPolicy {
    async fn resolve(
        &self,
        user_id: &str,
        conversation_id: &str,
        block: &ChannelSendBlock,
    ) -> Result<OutboundAttachment, AttachmentError> {
        let path = validate_path_syntax(&block.path).inspect_err(|_| {
            warn!(
                conversation_id,
                rule = "invalid_path",
                "channel attachment policy rejected"
            );
        })?;
        let allowed = self.collect_allowed_roots(user_id, conversation_id).await?;

        let candidate = if path.is_absolute() {
            path
        } else {
            let Some(workspace) = allowed.workspace.as_ref() else {
                warn!(
                    conversation_id,
                    rule = "no_workspace",
                    "channel attachment policy rejected"
                );
                return Err(AttachmentError::OutsideAllowedRoots);
            };
            workspace.join(path)
        };

        let canonical = std::fs::canonicalize(&candidate).map_err(|_| AttachmentError::NotFound)?;
        let metadata = std::fs::metadata(&canonical).map_err(|_| AttachmentError::NotFound)?;
        if !metadata.is_file() {
            return Err(AttachmentError::UnsupportedType);
        }

        // Containment: canonical target must start with an allowed root, and
        // (in strict mode) inside a registration root.
        if !allowed.roots.iter().any(|root| canonical.starts_with(root)) {
            warn!(
                conversation_id,
                rule = "outside_allowed_roots",
                "channel attachment policy rejected"
            );
            return Err(AttachmentError::OutsideAllowedRoots);
        }
        if let Some(strict) = &allowed.strict_roots
            && !strict.iter().any(|root| canonical.starts_with(root))
        {
            warn!(
                conversation_id,
                rule = "strict_roots",
                "channel attachment policy rejected"
            );
            return Err(AttachmentError::OutsideAllowedRoots);
        }

        // Never expose the AionUi data directory (DB/credentials/config). The
        // sole exception (BUG-172) is a file inside the current conversation's
        // own workspace when that canonical workspace itself lives under
        // data_dir: default local deployments keep temp session workspaces at
        // `<data_dir>/conversations/users/<user>/<date>/claude-temp-<id>`.
        // The workspace must be strictly below data_dir (never data_dir itself
        // or an ancestor of it), and every other data_dir file — DB/WAL/SHM,
        // config, credentials, logs, other sessions' workspaces — stays denied.
        if let Ok(data_dir) = std::fs::canonicalize(&self.data_dir)
            && canonical.starts_with(&data_dir)
        {
            let workspace_exempt = allowed.workspace_canonical.as_deref().is_some_and(|workspace| {
                workspace != data_dir && workspace.starts_with(&data_dir) && canonical.starts_with(workspace)
            });
            if !workspace_exempt {
                warn!(conversation_id, rule = "data_dir", "channel attachment policy rejected");
                return Err(AttachmentError::OutsideAllowedRoots);
            }
        }
        // Sensitive path segments / credential filenames.
        if is_sensitive_path(&canonical) {
            warn!(
                conversation_id,
                rule = "sensitive_path",
                "channel attachment policy rejected"
            );
            return Err(AttachmentError::OutsideAllowedRoots);
        }

        let media_kind = match block.kind {
            ChannelSendKind::File => MediaKind::File,
            ChannelSendKind::Image => MediaKind::Image,
        };
        let actual_name = canonical
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("file")
            .to_owned();
        let actual_ext = extension_of(&actual_name).ok_or(AttachmentError::UnsupportedType)?;
        if !extension_allowed(&actual_ext, media_kind) || has_denied_extension_token(&actual_name) {
            return Err(AttachmentError::UnsupportedType);
        }
        let file_name = resolve_display_name(block.file_name.as_deref(), &actual_name, &actual_ext, media_kind)?;
        if is_sensitive_name(&file_name) {
            warn!(
                conversation_id,
                rule = "sensitive_name",
                "channel attachment policy rejected"
            );
            return Err(AttachmentError::OutsideAllowedRoots);
        }

        validate_size(media_kind, metadata.len())?;
        let bytes = std::fs::read(&canonical).map_err(|error| {
            debug!(conversation_id, %error, "channel attachment read failed");
            AttachmentError::Unreadable
        })?;
        validate_size(media_kind, bytes.len() as u64)?;

        debug!(
            conversation_id,
            bytes = bytes.len(),
            ext = %actual_ext,
            "channel attachment resolved"
        );
        Ok(OutboundAttachment {
            file_name,
            media_kind,
            bytes,
        })
    }

    fn allow_batch(&self, conversation_id: &str) -> bool {
        self.batch_limiter.allow(conversation_id)
    }
}

fn push_unique(roots: &mut Vec<PathBuf>, root: PathBuf) {
    if !roots.iter().any(|existing| existing == &root) {
        roots.push(root);
    }
}

/// Parse a PATH-style root list from env. Relative/empty entries are kept here
/// and rejected by canonicalize (unavailable) during resolution.
fn parse_path_env(value: Option<&std::ffi::OsStr>) -> Vec<PathBuf> {
    value
        .map(std::env::split_paths)
        .into_iter()
        .flatten()
        .filter(|path| !path.as_os_str().is_empty())
        .collect()
}

/// `Some(roots)` only when `AIONUI_FS_ALLOWED_ROOTS` is set non-empty; an empty
/// or absent list means strict mode is off.
fn parse_optional_strict_roots(value: Option<&std::ffi::OsStr>) -> Option<Vec<PathBuf>> {
    let value = value?;
    let roots = parse_path_env(Some(value));
    if roots.is_empty() { None } else { Some(roots) }
}

fn validate_path_syntax(raw: &str) -> Result<PathBuf, AttachmentError> {
    if raw.trim().is_empty() || raw.contains('\0') {
        return Err(AttachmentError::OutsideAllowedRoots);
    }
    let trimmed = raw.trim();
    if trimmed.starts_with('~') {
        return Err(AttachmentError::OutsideAllowedRoots);
    }
    if trimmed.contains('*') || trimmed.contains('?') {
        return Err(AttachmentError::OutsideAllowedRoots);
    }
    if contains_env_syntax(trimmed) {
        return Err(AttachmentError::OutsideAllowedRoots);
    }
    // Reject any two-separator prefix with arbitrary slash direction:
    // `\\server\share`, `//server/share`, `/\server\share`, `\/server/share`,
    // `//./pipe/...`, `\\?\C:\...`. Checked BEFORE any filesystem IO so a
    // UNC/DeviceNS path can never reach `fs::canonicalize` (would trigger SMB or
    // named-pipe access on Windows).
    let leading = trimmed.as_bytes();
    if leading.len() >= 2 && matches!(leading[0], b'/' | b'\\') && matches!(leading[1], b'/' | b'\\') {
        return Err(AttachmentError::OutsideAllowedRoots);
    }
    let path = PathBuf::from(trimmed);
    if path
        .components()
        .any(|component| matches!(component, Component::ParentDir))
    {
        return Err(AttachmentError::OutsideAllowedRoots);
    }
    // Windows: only drive-letter absolute paths (`Prefix::Disk`) are allowed.
    // UNC / DeviceNS / Verbatim / VerbatimUNC prefixes are refused outright.
    #[cfg(windows)]
    for component in path.components() {
        if let Component::Prefix(prefix) = component
            && !matches!(prefix.kind(), std::path::Prefix::Disk(_))
        {
            return Err(AttachmentError::OutsideAllowedRoots);
        }
    }
    if !path.is_absolute()
        && path
            .components()
            .any(|component| matches!(component, Component::Prefix(_) | Component::RootDir))
    {
        return Err(AttachmentError::OutsideAllowedRoots);
    }
    Ok(path)
}

fn contains_env_syntax(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    for (index, byte) in bytes.iter().enumerate() {
        if *byte == b'$'
            && bytes
                .get(index + 1)
                .is_some_and(|next| next.is_ascii_alphabetic() || *next == b'_' || *next == b'{')
        {
            return true;
        }
        if *byte == b'%' && raw[index + 1..].find('%').is_some_and(|offset| offset > 0) {
            return true;
        }
    }
    false
}

fn is_sensitive_path(path: &Path) -> bool {
    for component in path.components() {
        let Component::Normal(name) = component else {
            continue;
        };
        let name = name.to_string_lossy().to_ascii_lowercase();
        if SENSITIVE_DIRS.contains(&name.as_str()) {
            return true;
        }
        if is_sensitive_name(&name) {
            return true;
        }
    }
    false
}

fn is_sensitive_name(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower == ".env"
        || lower.starts_with(".env.")
        || lower.starts_with("id_rsa")
        || lower.starts_with("id_ed25519")
        || lower.ends_with(".pem")
        || lower.ends_with(".key")
        || lower.ends_with(".p12")
        || lower.ends_with(".pfx")
        || lower.ends_with(".kdbx")
        || lower.contains("credentials")
}

fn extension_of(name: &str) -> Option<String> {
    let (stem, ext) = name.rsplit_once('.')?;
    if stem.is_empty() || ext.trim().is_empty() {
        return None;
    }
    Some(ext.to_ascii_lowercase())
}

fn extension_allowed(ext: &str, kind: MediaKind) -> bool {
    let lower = ext.to_ascii_lowercase();
    if DENIED_EXTENSIONS.contains(&lower.as_str()) {
        return false;
    }
    match kind {
        MediaKind::File => ALLOWED_FILE_EXTENSIONS.contains(&lower.as_str()),
        MediaKind::Image => ALLOWED_IMAGE_EXTENSIONS.contains(&lower.as_str()),
    }
}

/// Reject double-extension smuggling such as `payload.exe.pdf` or
/// `tool.ps1.txt`: ANY dot-separated segment matching a denied executable/script
/// extension refuses the name (BUG-152 review L2).
fn has_denied_extension_token(name: &str) -> bool {
    name.to_ascii_lowercase()
        .split('.')
        .any(|segment| DENIED_EXTENSIONS.contains(&segment))
}

fn resolve_display_name(
    requested: Option<&str>,
    actual_name: &str,
    actual_ext: &str,
    kind: MediaKind,
) -> Result<String, AttachmentError> {
    let Some(requested) = requested.map(sanitize_file_name).filter(|name| !name.is_empty()) else {
        return Ok(sanitize_file_name(actual_name));
    };
    if has_denied_extension_token(&requested) {
        return Err(AttachmentError::UnsupportedType);
    }
    match extension_of(&requested) {
        Some(ext) => {
            // The display-name extension must match the real file's extension:
            // renaming `report.txt` to `report.pdf` would mislead the user and
            // make Lark's `file_type` disagree with the content (review L3).
            if !extension_allowed(&ext, kind) || ext != actual_ext {
                return Err(AttachmentError::UnsupportedType);
            }
            Ok(requested)
        }
        None => {
            let with_ext = format!("{requested}.{actual_ext}");
            Ok(sanitize_file_name(&with_ext))
        }
    }
}

fn validate_size(kind: MediaKind, len: u64) -> Result<(), AttachmentError> {
    let limit = match kind {
        MediaKind::File => MAX_ATTACHMENT_FILE_BYTES as u64,
        MediaKind::Image => MAX_ATTACHMENT_IMAGE_BYTES as u64,
    };
    if len == 0 || len > limit {
        return Err(AttachmentError::EmptyOrTooLarge);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use aionui_db::models::ConversationRow;
    use aionui_db::{
        IProjectStore, IUserRepository, SqliteClientPreferenceRepository, SqliteConversationRepository,
        SqliteProjectStore, SqliteUserRepository, init_database_memory,
    };

    async fn setup() -> (
        ChannelAttachmentPolicy,
        Arc<SqliteConversationRepository>,
        Arc<dyn IClientPreferenceRepository>,
        String,
        tempfile::TempDir,
    ) {
        let db = init_database_memory().await.unwrap();
        let users = SqliteUserRepository::new(db.pool().clone());
        let user = users.create_user("user-1", "hash").await.unwrap();
        let conversations = Arc::new(SqliteConversationRepository::new(db.pool().clone()));
        let prefs: Arc<dyn IClientPreferenceRepository> =
            Arc::new(SqliteClientPreferenceRepository::new(db.pool().clone()));
        let store: Arc<dyn IProjectStore> = Arc::new(SqliteProjectStore::new(db.pool().clone()));
        let root = tempfile::tempdir().unwrap();
        let projects = ProjectService::new(store, root.path().join("conversations"));
        let data_dir = root.path().join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let policy = ChannelAttachmentPolicy::new(
            conversations.clone(),
            projects,
            prefs.clone(),
            data_dir,
            root.path().to_path_buf(),
        )
        .with_roots_override(Some(Vec::new()), None);
        (policy, conversations, prefs, user.id, root)
    }

    async fn conversation_with_workspace(
        repo: &SqliteConversationRepository,
        user_id: &str,
        id: &str,
        workspace: &Path,
        project_id: Option<&str>,
    ) {
        repo.create(&ConversationRow {
            id: id.into(),
            user_id: user_id.into(),
            name: "c".into(),
            r#type: "acp".into(),
            extra: serde_json::json!({"workspace": workspace.to_string_lossy()}).to_string(),
            model: None,
            status: Some("running".into()),
            source: Some("lark".into()),
            channel_chat_id: Some("oc_1".into()),
            pinned: false,
            pinned_at: None,
            created_at: 1,
            updated_at: 1,
            project_id: project_id.map(str::to_owned),
            folder_id: None,
            name_source: None,
        })
        .await
        .unwrap();
    }

    fn block(kind: ChannelSendKind, path: &str) -> ChannelSendBlock {
        ChannelSendBlock {
            kind,
            path: path.into(),
            file_name: None,
            caption: None,
        }
    }

    #[tokio::test]
    async fn relative_and_absolute_paths_inside_workspace_resolve() {
        let (policy, repo, _prefs, user_id, root) = setup().await;
        let workspace = root.path().join("ws");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::write(workspace.join("report.pdf"), b"pdf-bytes").unwrap();
        conversation_with_workspace(&repo, &user_id, "conv-1", &workspace, None).await;

        let resolved = policy
            .resolve(&user_id, "conv-1", &block(ChannelSendKind::File, "report.pdf"))
            .await
            .unwrap();
        assert_eq!(resolved.file_name, "report.pdf");
        assert_eq!(resolved.bytes, b"pdf-bytes");
        assert_eq!(resolved.media_kind, MediaKind::File);

        let abs = workspace.join("report.pdf");
        let resolved = policy
            .resolve(&user_id, "conv-1", &block(ChannelSendKind::File, abs.to_str().unwrap()))
            .await
            .unwrap();
        assert_eq!(resolved.bytes, b"pdf-bytes");
    }

    #[tokio::test]
    async fn allowed_dirs_preference_and_env_roots_allow_external_files() {
        let (policy, repo, prefs, user_id, root) = setup().await;
        let workspace = root.path().join("ws");
        std::fs::create_dir_all(&workspace).unwrap();
        let doc_center = root.path().join("doc-center");
        std::fs::create_dir_all(doc_center.join("02-security")).unwrap();
        let target = doc_center.join("02-security").join("承诺书.docx");
        std::fs::write(&target, b"docx-bytes").unwrap();
        conversation_with_workspace(&repo, &user_id, "conv-1", &workspace, None).await;

        // Not allowed yet.
        let err = policy
            .resolve(
                &user_id,
                "conv-1",
                &block(ChannelSendKind::File, target.to_str().unwrap()),
            )
            .await
            .unwrap_err();
        assert_eq!(err, AttachmentError::OutsideAllowedRoots);

        // Preference `channel.fileSend.allowedDirs` JSON array.
        let value = serde_json::to_string(&vec![doc_center.to_string_lossy().to_string()]).unwrap();
        prefs
            .upsert_batch(&user_id, &[(CHANNEL_FILE_ALLOWED_DIRS_KEY, &value)])
            .await
            .unwrap();
        let resolved = policy
            .resolve(
                &user_id,
                "conv-1",
                &block(ChannelSendKind::File, target.to_str().unwrap()),
            )
            .await
            .unwrap();
        assert_eq!(resolved.file_name, "承诺书.docx");
        assert_eq!(resolved.bytes, b"docx-bytes");

        // A second external dir is allowed only through the env/extra roots.
        let env_dir = root.path().join("env-allowed");
        std::fs::create_dir_all(&env_dir).unwrap();
        let env_file = env_dir.join("notes.txt");
        std::fs::write(&env_file, b"env").unwrap();
        let env_policy = policy.with_roots_override(Some(vec![env_dir.clone()]), None);
        let resolved = env_policy
            .resolve(
                &user_id,
                "conv-1",
                &block(ChannelSendKind::File, env_file.to_str().unwrap()),
            )
            .await
            .unwrap();
        assert_eq!(resolved.file_name, "notes.txt");
    }

    #[cfg(unix)]
    fn make_symlink(target: &Path, link: &Path) -> std::io::Result<()> {
        std::os::unix::fs::symlink(target, link)
    }

    #[cfg(windows)]
    fn make_symlink(target: &Path, link: &Path) -> std::io::Result<()> {
        std::os::windows::fs::symlink_file(target, link)
    }

    #[tokio::test]
    async fn rejects_escape_syntax_sensitive_names_and_non_files() {
        let (policy, repo, _prefs, user_id, root) = setup().await;
        let workspace = root.path().join("ws");
        std::fs::create_dir_all(workspace.join(".ssh")).unwrap();
        std::fs::write(workspace.join(".env"), b"SECRET=1").unwrap();
        std::fs::write(workspace.join("secret.pem"), b"pem").unwrap();
        std::fs::write(workspace.join(".ssh").join("id_rsa"), b"key").unwrap();
        std::fs::create_dir_all(workspace.join("subdir")).unwrap();
        std::fs::write(workspace.join("empty.txt"), b"").unwrap();
        let outside = root.path().join("outside.txt");
        std::fs::write(&outside, b"outside").unwrap();
        conversation_with_workspace(&repo, &user_id, "conv-1", &workspace, None).await;

        for path in [
            "secret.pem",
            ".env",
            ".ssh/id_rsa",
            "../outside.txt",
            "~/.ssh/id_rsa",
            "$HOME/file.txt",
            "%USERPROFILE%\\file.txt",
            "*.txt",
            "subdir",
            "empty.txt",
        ] {
            let err = policy
                .resolve(&user_id, "conv-1", &block(ChannelSendKind::File, path))
                .await
                .unwrap_err();
            assert!(
                !matches!(err, AttachmentError::NotFound) || path == "missing",
                "path={path}: {err:?}"
            );
        }
        let err = policy
            .resolve(
                &user_id,
                "conv-1",
                &block(ChannelSendKind::File, outside.to_str().unwrap()),
            )
            .await
            .unwrap_err();
        assert_eq!(err, AttachmentError::OutsideAllowedRoots);
        let err = policy
            .resolve(&user_id, "conv-1", &block(ChannelSendKind::File, "missing.txt"))
            .await
            .unwrap_err();
        assert_eq!(err, AttachmentError::NotFound);

        // Symlink escape: only testable when symlink creation is permitted.
        let link = workspace.join("escape.txt");
        if make_symlink(&outside, &link).is_ok() {
            let err = policy
                .resolve(&user_id, "conv-1", &block(ChannelSendKind::File, "escape.txt"))
                .await
                .unwrap_err();
            assert_eq!(
                err,
                AttachmentError::OutsideAllowedRoots,
                "symlink escape must be rejected"
            );
        }
    }

    #[tokio::test]
    async fn extension_whitelist_display_name_and_size_rules() {
        let (policy, repo, _prefs, user_id, root) = setup().await;
        let workspace = root.path().join("ws");
        std::fs::create_dir_all(&workspace).unwrap();
        for name in ["REPORT.PDF", "tool.sh", "evil.exe", "image.png", "plain"] {
            std::fs::write(workspace.join(name), b"data").unwrap();
        }
        conversation_with_workspace(&repo, &user_id, "conv-1", &workspace, None).await;

        // Case-insensitive allowed extension.
        let resolved = policy
            .resolve(&user_id, "conv-1", &block(ChannelSendKind::File, "REPORT.PDF"))
            .await
            .unwrap();
        assert_eq!(resolved.file_name, "REPORT.PDF");

        // Executable/script and cross-kind extensions are rejected.
        for path in ["tool.sh", "evil.exe", "image.png", "plain"] {
            assert_eq!(
                policy
                    .resolve(&user_id, "conv-1", &block(ChannelSendKind::File, path))
                    .await
                    .unwrap_err(),
                AttachmentError::UnsupportedType,
                "{path}"
            );
        }
        // Image kind accepts the image extension and rejects pdf.
        assert!(
            policy
                .resolve(&user_id, "conv-1", &block(ChannelSendKind::Image, "image.png"))
                .await
                .is_ok()
        );
        assert_eq!(
            policy
                .resolve(&user_id, "conv-1", &block(ChannelSendKind::Image, "REPORT.PDF"))
                .await
                .unwrap_err(),
            AttachmentError::UnsupportedType
        );

        // Requested fileName: missing extension gets the actual one appended;
        // a disallowed requested extension is rejected.
        let mut b = block(ChannelSendKind::File, "REPORT.PDF");
        b.file_name = Some("named".into());
        let resolved = policy.resolve(&user_id, "conv-1", &b).await.unwrap();
        assert_eq!(resolved.file_name, "named.pdf");
        let mut b = block(ChannelSendKind::File, "REPORT.PDF");
        b.file_name = Some("named.exe".into());
        assert_eq!(
            policy.resolve(&user_id, "conv-1", &b).await.unwrap_err(),
            AttachmentError::UnsupportedType
        );
        let mut b = block(ChannelSendKind::File, "REPORT.PDF");
        b.file_name = Some(".env".into());
        assert_eq!(
            policy.resolve(&user_id, "conv-1", &b).await.unwrap_err(),
            AttachmentError::OutsideAllowedRoots,
            "sensitive requested name is refused"
        );

        // Pure size boundary checks.
        assert!(validate_size(MediaKind::File, 0).is_err());
        assert!(validate_size(MediaKind::File, MAX_ATTACHMENT_FILE_BYTES as u64).is_ok());
        assert!(validate_size(MediaKind::File, MAX_ATTACHMENT_FILE_BYTES as u64 + 1).is_err());
        assert!(validate_size(MediaKind::Image, MAX_ATTACHMENT_IMAGE_BYTES as u64).is_ok());
        assert!(validate_size(MediaKind::Image, MAX_ATTACHMENT_IMAGE_BYTES as u64 + 1).is_err());
    }

    #[tokio::test]
    async fn data_dir_and_strict_roots_are_refused() {
        let (policy, repo, _prefs, user_id, root) = setup().await;
        // Workspace is the temp root itself, which CONTAINS data_dir.
        let secret = root.path().join("data").join("secret.txt");
        std::fs::write(&secret, b"db").unwrap();
        conversation_with_workspace(&repo, &user_id, "conv-1", root.path(), None).await;
        let err = policy
            .resolve(
                &user_id,
                "conv-1",
                &block(ChannelSendKind::File, secret.to_str().unwrap()),
            )
            .await
            .unwrap_err();
        assert_eq!(
            err,
            AttachmentError::OutsideAllowedRoots,
            "AionUi data dir must be refused"
        );

        let workspace = root.path().join("ws");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::write(workspace.join("ok.txt"), b"ok").unwrap();
        conversation_with_workspace(&repo, &user_id, "conv-2", &workspace, None).await;
        let strict_dir = root.path().join("strict");
        std::fs::create_dir_all(&strict_dir).unwrap();
        let strict_policy = policy.with_roots_override(Some(Vec::new()), Some(vec![strict_dir.clone()]));
        let err = strict_policy
            .resolve(&user_id, "conv-2", &block(ChannelSendKind::File, "ok.txt"))
            .await
            .unwrap_err();
        assert_eq!(
            err,
            AttachmentError::OutsideAllowedRoots,
            "strict sandbox rejects outside roots"
        );

        // Non-existent strict root fails closed.
        let (policy2, repo2, _prefs2, user_id2, root2) = setup().await;
        let workspace2 = root2.path().join("ws");
        std::fs::create_dir_all(&workspace2).unwrap();
        std::fs::write(workspace2.join("ok.txt"), b"ok").unwrap();
        conversation_with_workspace(&repo2, &user_id2, "conv-2", &workspace2, None).await;
        let missing_strict = policy2.with_roots_override(Some(Vec::new()), Some(vec![root2.path().join("nope")]));
        assert_eq!(
            missing_strict
                .resolve(&user_id2, "conv-2", &block(ChannelSendKind::File, "ok.txt"))
                .await
                .unwrap_err(),
            AttachmentError::OutsideAllowedRoots
        );
    }

    #[tokio::test]
    async fn workspace_inside_data_dir_allows_only_its_own_files() {
        let (policy, repo, prefs, user_id, root) = setup().await;
        let data_dir = root.path().join("data");
        let sessions = data_dir
            .join("conversations")
            .join("users")
            .join("u1")
            .join("2026")
            .join("12")
            .join("19");
        let workspace = sessions.join("claude-temp-1");
        let sibling = sessions.join("claude-temp-2");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&sibling).unwrap();
        std::fs::write(workspace.join("report.docx"), b"docx-bytes").unwrap();
        std::fs::write(workspace.join(".env"), b"SECRET=1").unwrap();
        std::fs::write(workspace.join("secret.pem"), b"pem").unwrap();
        std::fs::write(sibling.join("report.docx"), b"sibling").unwrap();
        std::fs::write(data_dir.join("aionui-backend.db"), b"db").unwrap();
        std::fs::write(data_dir.join("aionui-backend.db-wal"), b"wal").unwrap();
        std::fs::write(data_dir.join("credentials.json"), b"{}").unwrap();
        std::fs::create_dir_all(data_dir.join("config")).unwrap();
        std::fs::write(data_dir.join("config").join("settings.json"), b"{}").unwrap();
        std::fs::create_dir_all(data_dir.join("logs")).unwrap();
        std::fs::write(data_dir.join("logs").join("aioncore.log"), b"log").unwrap();
        conversation_with_workspace(&repo, &user_id, "conv-1", &workspace, None).await;

        // Files inside the current session workspace (which lives under
        // data_dir) are allowed by relative and absolute path.
        for path in [
            "report.docx".to_owned(),
            "./report.docx".to_owned(),
            workspace.join("report.docx").to_string_lossy().to_string(),
        ] {
            let resolved = policy
                .resolve(&user_id, "conv-1", &block(ChannelSendKind::File, &path))
                .await
                .unwrap_or_else(|err| panic!("path={path}: {err:?}"));
            assert_eq!(resolved.file_name, "report.docx");
            assert_eq!(resolved.bytes, b"docx-bytes");
        }

        // data_dir root files stay refused even though the workspace itself is
        // under data_dir (DB/WAL/config/credentials/logs).
        for target in [
            data_dir.join("aionui-backend.db"),
            data_dir.join("aionui-backend.db-wal"),
            data_dir.join("credentials.json"),
            data_dir.join("config").join("settings.json"),
            data_dir.join("logs").join("aioncore.log"),
        ] {
            let err = policy
                .resolve(
                    &user_id,
                    "conv-1",
                    &block(ChannelSendKind::File, target.to_str().unwrap()),
                )
                .await
                .unwrap_err();
            assert_eq!(err, AttachmentError::OutsideAllowedRoots, "target={target:?}");
        }

        // Another session's workspace under the same data_dir is refused.
        let sibling_file = sibling.join("report.docx");
        let err = policy
            .resolve(
                &user_id,
                "conv-1",
                &block(ChannelSendKind::File, sibling_file.to_str().unwrap()),
            )
            .await
            .unwrap_err();
        assert_eq!(err, AttachmentError::OutsideAllowedRoots);

        // Sensitive filenames inside the workspace are still refused.
        for path in [".env", "secret.pem"] {
            let err = policy
                .resolve(&user_id, "conv-1", &block(ChannelSendKind::File, path))
                .await
                .unwrap_err();
            assert_eq!(err, AttachmentError::OutsideAllowedRoots, "path={path}");
        }

        // Symlink inside the workspace pointing at a data_dir root file or a
        // sibling workspace is resolved before containment and refused.
        for (name, target) in [
            ("link-db.docx", data_dir.join("aionui-backend.db")),
            ("link-sibling.docx", sibling.join("report.docx")),
        ] {
            let link = workspace.join(name);
            if make_symlink(&target, &link).is_ok() {
                let err = policy
                    .resolve(&user_id, "conv-1", &block(ChannelSendKind::File, name))
                    .await
                    .unwrap_err();
                assert_eq!(err, AttachmentError::OutsideAllowedRoots, "link={name}");
            }
        }

        // External absolute path outside every allowed root is refused, then
        // allowed once `channel.fileSend.allowedDirs` names its directory.
        let external_dir = root.path().join("doc-center");
        std::fs::create_dir_all(&external_dir).unwrap();
        let external = external_dir.join("notice.docx");
        std::fs::write(&external, b"docx").unwrap();
        let err = policy
            .resolve(
                &user_id,
                "conv-1",
                &block(ChannelSendKind::File, external.to_str().unwrap()),
            )
            .await
            .unwrap_err();
        assert_eq!(err, AttachmentError::OutsideAllowedRoots);
        let value = serde_json::to_string(&vec![external_dir.to_string_lossy().to_string()]).unwrap();
        prefs
            .upsert_batch(&user_id, &[(CHANNEL_FILE_ALLOWED_DIRS_KEY, &value)])
            .await
            .unwrap();
        let resolved = policy
            .resolve(
                &user_id,
                "conv-1",
                &block(ChannelSendKind::File, external.to_str().unwrap()),
            )
            .await
            .unwrap();
        assert_eq!(resolved.file_name, "notice.docx");

        // Strict sandbox still gates the data_dir workspace exemption.
        let unrelated_strict = root.path().join("strict-only");
        std::fs::create_dir_all(&unrelated_strict).unwrap();
        let strict_policy = policy.with_roots_override(Some(Vec::new()), Some(vec![unrelated_strict]));
        let err = strict_policy
            .resolve(&user_id, "conv-1", &block(ChannelSendKind::File, "report.docx"))
            .await
            .unwrap_err();
        assert_eq!(err, AttachmentError::OutsideAllowedRoots);
    }

    #[tokio::test]
    async fn workspace_equal_to_data_dir_does_not_exempt_data_dir_files() {
        let (policy, repo, _prefs, user_id, root) = setup().await;
        let data_dir = root.path().join("data");
        std::fs::write(data_dir.join("notes.txt"), b"data-root-file").unwrap();
        conversation_with_workspace(&repo, &user_id, "conv-1", &data_dir, None).await;
        let err = policy
            .resolve(&user_id, "conv-1", &block(ChannelSendKind::File, "notes.txt"))
            .await
            .unwrap_err();
        assert_eq!(
            err,
            AttachmentError::OutsideAllowedRoots,
            "a workspace equal to data_dir must not expose data_dir"
        );
    }

    #[tokio::test]
    async fn batch_rate_limit_allows_one_per_window() {
        let (policy, _repo, _prefs, _user_id, _root) = setup().await;
        assert!(policy.allow_batch("conv-1"));
        assert!(!policy.allow_batch("conv-1"));
        assert!(policy.allow_batch("conv-2"));
    }

    #[test]
    fn path_syntax_and_env_parsing_helpers() {
        assert!(validate_path_syntax("").is_err());
        assert!(validate_path_syntax("a\0b").is_err());
        assert!(validate_path_syntax("~user/file").is_err());
        assert!(validate_path_syntax("$VAR/file").is_err());
        assert!(validate_path_syntax("%VAR%/file").is_err());
        assert!(validate_path_syntax("a?b").is_err());
        assert!(validate_path_syntax("a*b").is_err());
        assert!(validate_path_syntax("dir/../file").is_err());
        assert!(validate_path_syntax("plain/100%.txt").is_ok());

        #[cfg(windows)]
        {
            assert!(validate_path_syntax(r"\\server\share\x.txt").is_err());
            assert!(validate_path_syntax(r"\\?\C:\x.txt").is_err());
            assert!(validate_path_syntax(r"\Windows\x.txt").is_err());
            assert!(validate_path_syntax("C:relative.txt").is_err());
            assert!(validate_path_syntax(r"C:\abs\x.txt").is_ok());
        }

        let sep = if cfg!(windows) { ";" } else { ":" };
        let raw = format!("/a{sep}/b{sep}");
        let parsed = parse_path_env(Some(std::ffi::OsStr::new(&raw)));
        assert_eq!(parsed, vec![PathBuf::from("/a"), PathBuf::from("/b")]);
        assert!(parse_optional_strict_roots(Some(std::ffi::OsStr::new(""))).is_none());
        assert!(parse_optional_strict_roots(None).is_none());
        assert!(parse_optional_strict_roots(Some(std::ffi::OsStr::new("/a"))).is_some());
    }

    #[test]
    fn unc_and_device_paths_are_rejected_before_any_io() {
        for raw in [
            "\\\\server\\share\\x.txt",
            "//server/share/x.txt",
            "/\\server\\share\\x.txt",
            "\\/server/share/x.txt",
            "//./pipe/x",
            "\\\\.\\pipe\\x",
            "\\\\?\\C:\\Windows\\x.txt",
            "//?/C:/Windows/x.txt",
        ] {
            assert_eq!(
                validate_path_syntax(raw),
                Err(AttachmentError::OutsideAllowedRoots),
                "must be rejected by syntax validation: {raw}"
            );
        }
        // Legitimate disk-letter absolute paths and relative paths still pass
        // syntax validation (containment is checked later).
        #[cfg(windows)]
        {
            assert!(validate_path_syntax(r"C:\temp\report.pdf").is_ok());
            assert!(validate_path_syntax(r"D:\doc-center\02-security\a.docx").is_ok());
        }
        assert!(validate_path_syntax("sub/report.pdf").is_ok());
    }

    #[tokio::test]
    async fn unc_paths_are_rejected_before_conversation_or_fs_lookup() {
        let (policy, _repo, _prefs, user_id, _root) = setup().await;
        // The conversation does not exist; if syntax validation did not run
        // first (before DB / allowed-root lookup / canonicalize), this would be
        // NotFound instead of OutsideAllowedRoots. No filesystem access occurs.
        for raw in [
            "//server/share/x.txt",
            "/\\server\\share\\x.txt",
            "\\/server/share/x.txt",
            "//./pipe/x",
        ] {
            let started = std::time::Instant::now();
            let err = policy
                .resolve(&user_id, "conv-does-not-exist", &block(ChannelSendKind::File, raw))
                .await
                .unwrap_err();
            assert_eq!(err, AttachmentError::OutsideAllowedRoots, "{raw}");
            assert!(
                started.elapsed() < std::time::Duration::from_secs(1),
                "must return immediately without touching a UNC path: {raw}"
            );
        }
    }

    #[tokio::test]
    async fn double_extension_executables_are_rejected() {
        let (policy, repo, _prefs, user_id, root) = setup().await;
        let workspace = root.path().join("ws");
        std::fs::create_dir_all(&workspace).unwrap();
        for name in ["payload.exe.pdf", "tool.ps1.txt", "script.js.csv", "ok.pdf"] {
            std::fs::write(workspace.join(name), b"data").unwrap();
        }
        conversation_with_workspace(&repo, &user_id, "conv-1", &workspace, None).await;
        for name in ["payload.exe.pdf", "tool.ps1.txt", "script.js.csv"] {
            assert_eq!(
                policy
                    .resolve(&user_id, "conv-1", &block(ChannelSendKind::File, name))
                    .await
                    .unwrap_err(),
                AttachmentError::UnsupportedType,
                "{name}"
            );
        }
        assert!(
            policy
                .resolve(&user_id, "conv-1", &block(ChannelSendKind::File, "ok.pdf"))
                .await
                .is_ok()
        );
        // Requested fileName carrying an executable inner extension is refused too.
        let mut b = block(ChannelSendKind::File, "ok.pdf");
        b.file_name = Some("report.exe.pdf".into());
        assert_eq!(
            policy.resolve(&user_id, "conv-1", &b).await.unwrap_err(),
            AttachmentError::UnsupportedType
        );
    }

    #[tokio::test]
    async fn requested_file_name_extension_must_match_the_real_file() {
        let (policy, repo, _prefs, user_id, root) = setup().await;
        let workspace = root.path().join("ws");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::write(workspace.join("report.txt"), b"text").unwrap();
        conversation_with_workspace(&repo, &user_id, "conv-1", &workspace, None).await;

        // Mismatched allowed extension (txt disguised as pdf) is rejected.
        let mut b = block(ChannelSendKind::File, "report.txt");
        b.file_name = Some("report.pdf".into());
        assert_eq!(
            policy.resolve(&user_id, "conv-1", &b).await.unwrap_err(),
            AttachmentError::UnsupportedType
        );
        // Same extension (case-insensitive) is accepted.
        let mut b = block(ChannelSendKind::File, "report.txt");
        b.file_name = Some("summary.TXT".into());
        let resolved = policy.resolve(&user_id, "conv-1", &b).await.unwrap();
        assert_eq!(resolved.file_name, "summary.TXT");
        // No extension in fileName gets the real extension appended.
        let mut b = block(ChannelSendKind::File, "report.txt");
        b.file_name = Some("summary".into());
        let resolved = policy.resolve(&user_id, "conv-1", &b).await.unwrap();
        assert_eq!(resolved.file_name, "summary.txt");
    }
}
