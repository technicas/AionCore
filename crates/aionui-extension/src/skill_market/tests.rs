#![allow(clippy::disallowed_types)]
use std::collections::HashMap as StdHashMap;
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aionui_api_types::{SkillMarketInstallRequest, SkillMarketListQuery, SkillMarketSourceKind};
use aionui_common::ApiError;
use aionui_db::{ISkillRepository, SqliteSkillRepository, init_database_memory};
use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use tempfile::TempDir;
use tokio::net::TcpListener;
use zip::write::SimpleFileOptions;

use super::install::{MarketConfig, SkillMarketService};
use super::sources::SOURCES;
use crate::error::ExtensionError;
use crate::skill_market::fetcher::FetcherConfig;
use crate::skill_service::{self, SkillPaths};

const USER: &str = "system_default_user";

// ---------------------------------------------------------------------------
// Mock HTTP server
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct MockRoute {
    status: u16,
    body: Vec<u8>,
    content_type: Option<String>,
    etag: Option<String>,
    location: Option<String>,
    delay_ms: u64,
}

impl MockRoute {
    fn ok_bytes(body: Vec<u8>, content_type: &str) -> Self {
        Self {
            status: 200,
            body,
            content_type: Some(content_type.to_owned()),
            etag: None,
            location: None,
            delay_ms: 0,
        }
    }

    fn ok_text(content_type: &str, body: &str) -> Self {
        Self::ok_bytes(body.as_bytes().to_vec(), content_type)
    }

    fn status(status: u16) -> Self {
        Self {
            status,
            body: Vec::new(),
            content_type: None,
            etag: None,
            location: None,
            delay_ms: 0,
        }
    }

    fn redirect(location: &str) -> Self {
        Self {
            status: 302,
            body: Vec::new(),
            content_type: None,
            etag: None,
            location: Some(location.to_owned()),
            delay_ms: 0,
        }
    }

    fn with_etag(mut self, etag: &str) -> Self {
        self.etag = Some(etag.to_owned());
        self
    }

    fn with_delay(mut self, delay_ms: u64) -> Self {
        self.delay_ms = delay_ms;
        self
    }
}

#[derive(Clone, Default)]
struct MockServer {
    routes: Arc<Mutex<StdHashMap<String, MockRoute>>>,
    hits: Arc<Mutex<StdHashMap<String, usize>>>,
}

impl MockServer {
    fn new() -> Self {
        Self::default()
    }

    fn set(&self, path: &str, route: MockRoute) {
        self.routes.lock().unwrap().insert(path.to_owned(), route);
    }

    fn hit_count(&self, path: &str) -> usize {
        self.hits.lock().unwrap().get(path).copied().unwrap_or(0)
    }
}

async fn mock_handle(State(server): State<MockServer>, req: Request) -> Response {
    let path = req.uri().path().to_owned();
    *server.hits.lock().unwrap().entry(path.clone()).or_insert(0) += 1;
    let route = server.routes.lock().unwrap().get(&path).cloned();
    let Some(route) = route else {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    };
    if route.delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(route.delay_ms)).await;
    }
    if let Some(etag) = &route.etag {
        let if_none_match = req
            .headers()
            .get(header::IF_NONE_MATCH)
            .and_then(|value| value.to_str().ok());
        if if_none_match == Some(etag.as_str()) {
            return Response::builder()
                .status(StatusCode::NOT_MODIFIED)
                .header(header::ETAG, etag.as_str())
                .body(Body::empty())
                .unwrap();
        }
    }
    let mut builder = Response::builder().status(StatusCode::from_u16(route.status).unwrap());
    if let Some(content_type) = &route.content_type {
        builder = builder.header(header::CONTENT_TYPE, content_type.as_str());
    }
    if let Some(etag) = &route.etag {
        builder = builder.header(header::ETAG, etag.as_str());
    }
    if let Some(location) = &route.location {
        builder = builder.header(header::LOCATION, location.as_str());
    }
    builder.body(Body::from(route.body)).unwrap()
}

async fn start_mock(server: MockServer) -> String {
    let app = Router::new().fallback(mock_handle).with_state(server);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{}", addr)
}

// ---------------------------------------------------------------------------
// Fixtures & helpers
// ---------------------------------------------------------------------------

fn skill_md(name: &str, description: &str) -> String {
    format!("---\nname: {name}\ndescription: {description}\n---\n\n# {name}\n")
}

fn build_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut cursor = std::io::Cursor::new(Vec::new());
    {
        let mut writer = zip::ZipWriter::new(&mut cursor);
        let options = SimpleFileOptions::default();
        for (path, content) in entries {
            writer.start_file(*path, options).unwrap();
            writer.write_all(content).unwrap();
        }
        writer.finish().unwrap();
    }
    cursor.into_inner()
}

fn build_zip_with_symlink(entries: &[(&str, &[u8])], symlink_path: &str) -> Vec<u8> {
    let mut cursor = std::io::Cursor::new(Vec::new());
    {
        let mut writer = zip::ZipWriter::new(&mut cursor);
        let options = SimpleFileOptions::default();
        for (path, content) in entries {
            writer.start_file(*path, options).unwrap();
            writer.write_all(content).unwrap();
        }
        writer
            .add_symlink(symlink_path, "../../etc/passwd", SimpleFileOptions::default())
            .unwrap();
        writer.finish().unwrap();
    }
    cursor.into_inner()
}

fn test_paths() -> (TempDir, SkillPaths) {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().to_path_buf();
    let paths = SkillPaths {
        data_dir: root.clone(),
        user_skills_dir: root.join("skills"),
        cron_skills_dir: root.join("cron").join("skills"),
        builtin_skills_dir: root.join("builtin-skills"),
        builtin_rules_dir: root.join("builtin-rules"),
        assistant_rules_dir: root.join("assistant-rules"),
        assistant_skills_dir: root.join("assistant-skills"),
    };
    (tmp, paths)
}

async fn test_repo() -> SqliteSkillRepository {
    let db = init_database_memory().await.unwrap();
    SqliteSkillRepository::new(db.pool().clone())
}

fn overrides(base: &str, specific: &[(&str, &str)]) -> StdHashMap<String, String> {
    let mut map = StdHashMap::new();
    for source in SOURCES {
        let matched = specific
            .iter()
            .find(|(id, _)| *id == source.id)
            .map(|(_, path)| format!("{base}{path}"))
            .unwrap_or_else(|| format!("{base}/missing-{}.zip", source.id));
        map.insert(source.id.to_owned(), matched);
    }
    map
}

fn market_config(overrides: StdHashMap<String, String>) -> MarketConfig {
    MarketConfig {
        fetcher: FetcherConfig {
            // Generous test budgets: these tests run many local mock fetches
            // and 2s total timeouts flaked under gate load. Timeout-specific
            // cases build their own config with an explicit tight budget.
            connect_timeout: Duration::from_secs(5),
            total_timeout: Duration::from_secs(10),
            markdown_timeout: Duration::from_secs(10),
            zip_limit_bytes: 256 * 1024,
            markdown_limit_bytes: 8 * 1024,
            max_redirects: 3,
            allow_loopback: true,
        },
        ttl_ms: 24 * 60 * 60 * 1000,
        backoff_ms: [60_000, 300_000, 1_800_000],
        zip_url_overrides: overrides,
    }
}

fn anthropic_zip() -> Vec<u8> {
    let alpha = skill_md("alpha", "Alpha skill description");
    let beta = skill_md("beta", "Beta skill description");
    build_zip(&[
        ("skills-main/skills/alpha/SKILL.md", alpha.as_bytes()),
        ("skills-main/skills/alpha/references/guide.md", b"guide"),
        ("skills-main/skills/beta/SKILL.md", beta.as_bytes()),
        ("skills-main/README.md", b"# repo"),
    ])
}

fn expect_api_error_code(err: ExtensionError, expected_status: StatusCode, expected_code: &str) {
    let api: ApiError = err.into();
    match api {
        ApiError::Coded { status, code, .. } => {
            assert_eq!(status, expected_status);
            assert_eq!(code, expected_code);
        }
        other => panic!("expected coded ApiError, got {other:?}"),
    }
}

#[test]
fn error_codes_map_to_expected_statuses() {
    expect_api_error_code(
        ExtensionError::SkillImportUrlInvalid("x".into()),
        StatusCode::BAD_REQUEST,
        "SKILL_IMPORT_URL_INVALID",
    );
    expect_api_error_code(
        ExtensionError::SkillImportUrlForbiddenTarget("x".into()),
        StatusCode::BAD_REQUEST,
        "SKILL_IMPORT_URL_FORBIDDEN_TARGET",
    );
    expect_api_error_code(
        ExtensionError::SkillImportUrlUnsupported("x".into()),
        StatusCode::BAD_REQUEST,
        "SKILL_IMPORT_URL_UNSUPPORTED",
    );
    expect_api_error_code(
        ExtensionError::SkillImportUrlUnsupportedType("x".into()),
        StatusCode::BAD_REQUEST,
        "SKILL_IMPORT_URL_UNSUPPORTED_TYPE",
    );
    expect_api_error_code(
        ExtensionError::SkillImportUrlTooLarge {
            limit_bytes: 100,
            actual_bytes: Some(200),
        },
        StatusCode::PAYLOAD_TOO_LARGE,
        "SKILL_IMPORT_URL_TOO_LARGE",
    );
    expect_api_error_code(
        ExtensionError::SkillImportUrlTimeout("x".into()),
        StatusCode::GATEWAY_TIMEOUT,
        "SKILL_IMPORT_URL_TIMEOUT",
    );
    expect_api_error_code(
        ExtensionError::SkillImportUrlFetchFailed("x".into()),
        StatusCode::BAD_GATEWAY,
        "SKILL_IMPORT_URL_FETCH_FAILED",
    );
    expect_api_error_code(
        ExtensionError::SkillImportDisallowedFileType { path: "a.exe".into() },
        StatusCode::BAD_REQUEST,
        "SKILL_IMPORT_DISALLOWED_FILE_TYPE",
    );
    expect_api_error_code(
        ExtensionError::SkillImportTooManyFiles { count: 600, limit: 500 },
        StatusCode::BAD_REQUEST,
        "SKILL_IMPORT_TOO_MANY_FILES",
    );
    expect_api_error_code(
        ExtensionError::SkillMarketSourceUnknown("x".into()),
        StatusCode::NOT_FOUND,
        "SKILL_MARKET_SOURCE_UNKNOWN",
    );
    expect_api_error_code(
        ExtensionError::SkillMarketSkillNotFound("x".into()),
        StatusCode::NOT_FOUND,
        "SKILL_MARKET_SKILL_NOT_FOUND",
    );
    expect_api_error_code(
        ExtensionError::SkillMarketAmbiguous("x".into()),
        StatusCode::CONFLICT,
        "SKILL_MARKET_AMBIGUOUS",
    );
    expect_api_error_code(
        ExtensionError::SkillMarketFetchFailed("x".into()),
        StatusCode::BAD_GATEWAY,
        "SKILL_MARKET_FETCH_FAILED",
    );
    expect_api_error_code(
        ExtensionError::SkillMarketUnavailable("x".into()),
        StatusCode::SERVICE_UNAVAILABLE,
        "SKILL_MARKET_UNAVAILABLE",
    );
    expect_api_error_code(
        ExtensionError::SkillMarketBuiltinConflict("x".into()),
        StatusCode::CONFLICT,
        "SKILL_MARKET_BUILTIN_CONFLICT",
    );
}

// ---------------------------------------------------------------------------
// Market list
// ---------------------------------------------------------------------------

#[tokio::test]
async fn market_list_caches_filters_and_reports_fields() {
    let server = MockServer::new();
    server.set(
        "/anthropics.zip",
        MockRoute::ok_bytes(anthropic_zip(), "application/zip").with_etag("\"etag-1\""),
    );
    let base = start_mock(server.clone()).await;
    let (_tmp, paths) = test_paths();
    let repo = test_repo().await;
    let service = SkillMarketService::with_config(
        paths.clone(),
        market_config(overrides(&base, &[("anthropics-skills", "/anthropics.zip")])),
    );
    let query = SkillMarketListQuery {
        source: Some("anthropics-skills".into()),
        q: None,
        refresh: None,
    };

    let resp = service.list(USER, &repo, &query).await.unwrap();
    assert_eq!(resp.items.len(), 2);
    let alpha = &resp.items[0];
    assert_eq!(alpha.name, "alpha");
    assert_eq!(alpha.description, "Alpha skill description");
    assert_eq!(alpha.source, "anthropics-skills");
    assert_eq!(alpha.source_name, "Anthropic Skills");
    assert_eq!(alpha.source_kind, SkillMarketSourceKind::Official);
    assert_eq!(alpha.repo_url, "https://github.com/anthropics/skills");
    assert_eq!(alpha.url, "https://github.com/anthropics/skills/tree/main/skills/alpha");
    assert_eq!(alpha.path, "skills/alpha");
    assert_eq!(alpha.license.as_deref(), Some("Apache-2.0"));
    assert!(alpha.version.as_deref().unwrap().starts_with("main@"));
    assert_eq!(alpha.source_ref, alpha.version);
    assert_eq!(alpha.stars, None);
    assert!(!alpha.installed);
    assert!(alpha.installed_version.is_none());
    assert!(!alpha.has_scripts);
    assert!(!resp.stale);
    assert!(resp.warnings.is_empty());
    assert_eq!(resp.sources.len(), 1);
    assert_eq!(resp.sources[0].id, "anthropics-skills");
    assert_eq!(resp.sources[0].skill_count, 2);
    assert_eq!(resp.sources[0].kind, SkillMarketSourceKind::Official);
    assert!(!resp.sources[0].stale);
    assert!(resp.fetched_at.is_some());
    assert_eq!(server.hit_count("/anthropics.zip"), 1);

    // Cached catalog: no network hit on the second call.
    let resp_cached = service.list(USER, &repo, &query).await.unwrap();
    assert_eq!(resp_cached.items.len(), 2);
    assert_eq!(server.hit_count("/anthropics.zip"), 1);

    // Case-insensitive `q` filter on name/description.
    let filtered = service
        .list(
            USER,
            &repo,
            &SkillMarketListQuery {
                source: Some("anthropics-skills".into()),
                q: Some("BET".into()),
                refresh: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(filtered.items.len(), 1);
    assert_eq!(filtered.items[0].name, "beta");

    // refresh=true sends If-None-Match; mock answers 304 and items are kept.
    let refreshed = service
        .list(
            USER,
            &repo,
            &SkillMarketListQuery {
                source: Some("anthropics-skills".into()),
                q: None,
                refresh: Some(true),
            },
        )
        .await
        .unwrap();
    assert_eq!(server.hit_count("/anthropics.zip"), 2);
    assert_eq!(refreshed.items.len(), 2);
    assert!(!refreshed.stale);
    assert!(refreshed.warnings.is_empty());
}

#[tokio::test]
async fn market_list_keeps_stale_cache_on_failure_and_is_503_without_cache() {
    let server = MockServer::new();
    server.set(
        "/anthropics.zip",
        MockRoute::ok_bytes(anthropic_zip(), "application/zip"),
    );
    let base = start_mock(server.clone()).await;
    let (_tmp, paths) = test_paths();
    let repo = test_repo().await;
    let service = SkillMarketService::with_config(
        paths.clone(),
        market_config(overrides(&base, &[("anthropics-skills", "/anthropics.zip")])),
    );
    let query = SkillMarketListQuery {
        source: Some("anthropics-skills".into()),
        q: None,
        refresh: None,
    };
    let first = service.list(USER, &repo, &query).await.unwrap();
    assert_eq!(first.items.len(), 2);

    server.set("/anthropics.zip", MockRoute::status(500));
    let stale = service
        .list(
            USER,
            &repo,
            &SkillMarketListQuery {
                source: Some("anthropics-skills".into()),
                q: None,
                refresh: Some(true),
            },
        )
        .await
        .unwrap();
    assert!(stale.stale);
    assert_eq!(stale.items.len(), 2);
    assert!(!stale.warnings.is_empty());
    assert!(stale.sources[0].stale);
    assert!(stale.sources[0].warning.is_some());

    // No cache at all + source unreachable → 503 SKILL_MARKET_UNAVAILABLE.
    let (_tmp2, paths2) = test_paths();
    let service2 = SkillMarketService::with_config(paths2, market_config(overrides(&base, &[])));
    let err = service2.list(USER, &repo, &query).await.unwrap_err();
    expect_api_error_code(err, StatusCode::SERVICE_UNAVAILABLE, "SKILL_MARKET_UNAVAILABLE");
}

// ---------------------------------------------------------------------------
// Market install
// ---------------------------------------------------------------------------

#[tokio::test]
async fn market_install_writes_provenance_tracks_installed_and_delete() {
    let server = MockServer::new();
    let scripted = skill_md("scripted", "Skill with a helper script");
    let zip = build_zip(&[
        (
            "skills-main/skills/alpha/SKILL.md",
            skill_md("alpha", "Alpha skill description").as_bytes(),
        ),
        ("skills-main/skills/alpha/references/guide.md", b"guide"),
        ("skills-main/skills/scripted/SKILL.md", scripted.as_bytes()),
        ("skills-main/skills/scripted/scripts/helper.py", b"print('hi')"),
    ]);
    server.set("/anthropics.zip", MockRoute::ok_bytes(zip, "application/zip"));
    let base = start_mock(server.clone()).await;
    let (_tmp, paths) = test_paths();
    let repo = test_repo().await;
    let service = SkillMarketService::with_config(
        paths.clone(),
        market_config(overrides(&base, &[("anthropics-skills", "/anthropics.zip")])),
    );
    let req = SkillMarketInstallRequest {
        name: "alpha".into(),
        source: Some("anthropics-skills".into()),
    };

    let installed = service.install(USER, &repo, &req).await.unwrap();
    assert_eq!(installed.skill_name, "alpha");
    assert_eq!(installed.skill_names, vec!["alpha".to_string()]);
    assert_eq!(installed.source, "anthropics-skills");
    assert_eq!(installed.source_url, "https://github.com/anthropics/skills");
    assert_eq!(installed.source_path, "skills/alpha");
    assert!(installed.source_ref.as_deref().unwrap().starts_with("main@"));
    assert_eq!(installed.version, installed.source_ref);
    assert_eq!(installed.license.as_deref(), Some("Apache-2.0"));
    assert_eq!(installed.content_sha256.as_deref().map(str::len), Some(64));
    assert!(!installed.has_scripts);
    assert!(!installed.overwritten);
    assert!(installed.installed_at > 0);

    let row = repo.find_by_name_for_user(USER, "alpha").await.unwrap().unwrap();
    assert_eq!(row.source, "user");
    assert_eq!(row.source_url.as_deref(), Some("https://github.com/anthropics/skills"));
    assert_eq!(row.source_path.as_deref(), Some("skills/alpha"));
    assert_eq!(row.content_sha256, installed.content_sha256);
    assert_eq!(row.license.as_deref(), Some("Apache-2.0"));
    assert!(!row.has_scripts);
    assert!(row.imported_at.is_some());
    assert!(std::path::Path::new(&row.path).join("SKILL.md").is_file());
    assert!(std::path::Path::new(&row.path).join("references/guide.md").is_file());

    let records = repo.list_import_records_for_user(USER, 10).await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].status, "imported");
    assert_eq!(
        records[0].source_url.as_deref(),
        Some("https://github.com/anthropics/skills")
    );
    assert_eq!(records[0].content_sha256, installed.content_sha256);
    assert_eq!(records[0].license.as_deref(), Some("Apache-2.0"));
    assert_eq!(records[0].source_version, installed.version);

    // Market list now marks it installed.
    let list = service
        .list(
            USER,
            &repo,
            &SkillMarketListQuery {
                source: Some("anthropics-skills".into()),
                q: None,
                refresh: None,
            },
        )
        .await
        .unwrap();
    let alpha_item = list.items.iter().find(|item| item.name == "alpha").unwrap();
    assert!(alpha_item.installed);
    assert_eq!(alpha_item.installed_version, installed.version);

    // Re-install overwrites.
    let again = service.install(USER, &repo, &req).await.unwrap();
    assert!(again.overwritten);
    let records = repo.list_import_records_for_user(USER, 10).await.unwrap();
    assert_eq!(records[0].status, "overwritten");

    // Script-bearing skill reports has_scripts=true.
    let scripted_resp = service
        .install(
            USER,
            &repo,
            &SkillMarketInstallRequest {
                name: "scripted".into(),
                source: Some("anthropics-skills".into()),
            },
        )
        .await
        .unwrap();
    assert!(scripted_resp.has_scripts);
    let scripted_row = repo.find_by_name_for_user(USER, "scripted").await.unwrap().unwrap();
    assert!(scripted_row.has_scripts);

    // DELETE /api/skills/{name} semantics: soft-delete → installed=false.
    skill_service::delete_skill_with_repo_for_user(&paths, &repo, USER, "alpha")
        .await
        .unwrap();
    let list = service
        .list(
            USER,
            &repo,
            &SkillMarketListQuery {
                source: Some("anthropics-skills".into()),
                q: None,
                refresh: None,
            },
        )
        .await
        .unwrap();
    let alpha_item = list.items.iter().find(|item| item.name == "alpha").unwrap();
    assert!(!alpha_item.installed);

    // Reinstall after delete clears deleted_at and is not "overwritten".
    let reinstall = service.install(USER, &repo, &req).await.unwrap();
    assert!(!reinstall.overwritten);
    let restored = repo.find_by_name_for_user(USER, "alpha").await.unwrap().unwrap();
    assert!(restored.deleted_at.is_none());
}

#[tokio::test]
async fn market_install_error_paths() {
    let server = MockServer::new();
    let shared = skill_md("shared", "Shared name skill");
    server.set(
        "/shared-a.zip",
        MockRoute::ok_bytes(
            build_zip(&[
                (
                    "skills-main/skills/alpha/SKILL.md",
                    skill_md("alpha", "Alpha skill description").as_bytes(),
                ),
                ("skills-main/skills/shared/SKILL.md", shared.as_bytes()),
            ]),
            "application/zip",
        ),
    );
    server.set(
        "/shared-b.zip",
        MockRoute::ok_bytes(
            build_zip(&[("superpowers-main/skills/shared/SKILL.md", shared.as_bytes())]),
            "application/zip",
        ),
    );
    let base = start_mock(server.clone()).await;
    let (_tmp, paths) = test_paths();
    let repo = test_repo().await;
    let service = SkillMarketService::with_config(
        paths.clone(),
        market_config(overrides(
            &base,
            &[
                ("anthropics-skills", "/shared-a.zip"),
                ("obra-superpowers", "/shared-b.zip"),
            ],
        )),
    );

    let err = service
        .install(
            USER,
            &repo,
            &SkillMarketInstallRequest {
                name: "alpha".into(),
                source: Some("does-not-exist".into()),
            },
        )
        .await
        .unwrap_err();
    expect_api_error_code(err, StatusCode::NOT_FOUND, "SKILL_MARKET_SOURCE_UNKNOWN");

    let err = service
        .install(
            USER,
            &repo,
            &SkillMarketInstallRequest {
                name: "missing-skill".into(),
                source: Some("anthropics-skills".into()),
            },
        )
        .await
        .unwrap_err();
    expect_api_error_code(err, StatusCode::NOT_FOUND, "SKILL_MARKET_SKILL_NOT_FOUND");

    let err = service
        .install(
            USER,
            &repo,
            &SkillMarketInstallRequest {
                name: "shared".into(),
                source: None,
            },
        )
        .await
        .unwrap_err();
    expect_api_error_code(err, StatusCode::CONFLICT, "SKILL_MARKET_AMBIGUOUS");

    // Built-in skill name cannot be overwritten from the market.
    let builtin_dir = paths.builtin_skills_dir.join("alpha");
    std::fs::create_dir_all(&builtin_dir).unwrap();
    std::fs::write(builtin_dir.join("SKILL.md"), skill_md("alpha", "builtin")).unwrap();
    let err = service
        .install(
            USER,
            &repo,
            &SkillMarketInstallRequest {
                name: "alpha".into(),
                source: Some("anthropics-skills".into()),
            },
        )
        .await
        .unwrap_err();
    expect_api_error_code(err, StatusCode::CONFLICT, "SKILL_MARKET_BUILTIN_CONFLICT");
}

#[tokio::test]
async fn market_install_rejects_disallowed_file_and_symlink_entries() {
    let server = MockServer::new();
    let evil_zip = build_zip(&[
        (
            "skills-main/skills/evil/SKILL.md",
            skill_md("evil", "Evil skill").as_bytes(),
        ),
        ("skills-main/skills/evil/payload.exe", b"MZ"),
    ]);
    server.set("/evil.zip", MockRoute::ok_bytes(evil_zip, "application/zip"));
    let sym_zip = build_zip_with_symlink(
        &[(
            "skills-main/skills/sym/SKILL.md",
            skill_md("sym", "Symlink skill").as_bytes(),
        )],
        "skills-main/skills/sym/link",
    );
    server.set("/sym.zip", MockRoute::ok_bytes(sym_zip, "application/zip"));
    let base = start_mock(server.clone()).await;
    let (_tmp, paths) = test_paths();
    let repo = test_repo().await;

    let service = SkillMarketService::with_config(
        paths.clone(),
        market_config(overrides(&base, &[("anthropics-skills", "/evil.zip")])),
    );
    let err = service
        .install(
            USER,
            &repo,
            &SkillMarketInstallRequest {
                name: "evil".into(),
                source: Some("anthropics-skills".into()),
            },
        )
        .await
        .unwrap_err();
    expect_api_error_code(err, StatusCode::BAD_REQUEST, "SKILL_IMPORT_DISALLOWED_FILE_TYPE");
    assert!(repo.find_by_name_for_user(USER, "evil").await.unwrap().is_none());

    let (_tmp_sym, paths_sym) = test_paths();
    let service = SkillMarketService::with_config(
        paths_sym,
        market_config(overrides(&base, &[("anthropics-skills", "/sym.zip")])),
    );
    let err = service
        .install(
            USER,
            &repo,
            &SkillMarketInstallRequest {
                name: "sym".into(),
                source: Some("anthropics-skills".into()),
            },
        )
        .await
        .unwrap_err();
    expect_api_error_code(err, StatusCode::BAD_REQUEST, "SKILL_IMPORT_SYMLINK_ENTRY");
    assert!(repo.find_by_name_for_user(USER, "sym").await.unwrap().is_none());
}

// ---------------------------------------------------------------------------
// import-url
// ---------------------------------------------------------------------------

#[tokio::test]
async fn import_url_zip_multi_and_single_skill_and_markdown() {
    let server = MockServer::new();
    let multi = build_zip(&[
        (
            "repo-main/skills/one/SKILL.md",
            skill_md("one", "First skill").as_bytes(),
        ),
        (
            "repo-main/skills/two/SKILL.md",
            skill_md("two", "Second skill").as_bytes(),
        ),
        ("repo-main/skills/two/scripts/run.sh", b"echo hi"),
        (
            "repo-main/tests/fixtures/fake/SKILL.md",
            skill_md("fake", "Fixture").as_bytes(),
        ),
    ]);
    server.set("/pkg.zip", MockRoute::ok_bytes(multi, "application/zip"));
    let single = build_zip(&[(
        "single/skills/solo/SKILL.md",
        b"---\nname: solo\ndescription: Solo skill\nversion: 1.0.0\nlicense: MIT\n---\n# solo\n".as_slice(),
    )]);
    server.set("/single.zip", MockRoute::ok_bytes(single, "application/zip"));
    server.set(
        "/SKILL.md",
        MockRoute::ok_text(
            "text/markdown",
            "---\nname: md-skill\ndescription: Markdown skill\n---\n# md\n",
        ),
    );
    server.set(
        "/plain-doc",
        MockRoute::ok_text(
            "text/plain",
            "---\nname: plain-skill\ndescription: Plain skill\n---\n# plain\n",
        ),
    );
    let base = start_mock(server.clone()).await;
    let (_tmp, paths) = test_paths();
    let repo = test_repo().await;
    let service = SkillMarketService::with_config(paths.clone(), market_config(overrides(&base, &[])));

    let resp = service
        .import_url(USER, &repo, &format!("{base}/pkg.zip"))
        .await
        .unwrap();
    let mut names = resp.skill_names.clone();
    names.sort();
    assert_eq!(names, vec!["one".to_string(), "two".to_string()]);
    assert_eq!(resp.failed.len(), 0);
    assert_eq!(resp.source_url.as_deref(), Some(format!("{base}/pkg.zip").as_str()));
    assert_eq!(resp.source_ref, None);
    assert_eq!(resp.version, None);
    assert_eq!(resp.license, None);
    assert_eq!(resp.content_sha256, None);
    assert_eq!(resp.skills.len(), 2);
    for item in &resp.skills {
        assert_eq!(item.content_sha256.as_deref().map(str::len), Some(64));
    }
    let one = resp.skills.iter().find(|item| item.name == "one").unwrap();
    assert!(!one.has_scripts);
    let two = resp.skills.iter().find(|item| item.name == "two").unwrap();
    assert!(two.has_scripts);
    let one_row = repo.find_by_name_for_user(USER, "one").await.unwrap().unwrap();
    assert_eq!(one_row.source_url.as_deref(), Some(format!("{base}/pkg.zip").as_str()));
    assert!(one_row.source_path.as_deref().unwrap().ends_with("skills/one"));

    let solo = service
        .import_url(USER, &repo, &format!("{base}/single.zip"))
        .await
        .unwrap();
    assert_eq!(solo.skill_names, vec!["solo".to_string()]);
    assert_eq!(solo.version.as_deref(), Some("1.0.0"));
    assert_eq!(solo.license.as_deref(), Some("MIT"));
    assert!(solo.content_sha256.as_deref().is_some_and(|hash| hash.len() == 64));
    let solo_row = repo.find_by_name_for_user(USER, "solo").await.unwrap().unwrap();
    assert_eq!(solo_row.source_version.as_deref(), Some("1.0.0"));
    assert_eq!(solo_row.license.as_deref(), Some("MIT"));

    let md = service
        .import_url(USER, &repo, &format!("{base}/SKILL.md"))
        .await
        .unwrap();
    assert_eq!(md.skill_names, vec!["md-skill".to_string()]);
    assert_eq!(md.skills.len(), 1);
    assert_eq!(md.skills[0].source_path.as_deref(), Some("SKILL.md"));
    assert!(md.content_sha256.as_deref().is_some_and(|hash| hash.len() == 64));

    let plain = service
        .import_url(USER, &repo, &format!("{base}/plain-doc"))
        .await
        .unwrap();
    assert_eq!(plain.skill_names, vec!["plain-skill".to_string()]);
}

#[tokio::test]
async fn import_url_validation_errors_do_not_touch_network() {
    let (_tmp, paths) = test_paths();
    let repo = test_repo().await;
    // Production-like config: loopback NOT allowed.
    let mut cfg = market_config(StdHashMap::new());
    cfg.fetcher.allow_loopback = false;
    let service = SkillMarketService::with_config(paths, cfg);

    for invalid in [
        "http://example.com/x.zip",
        "file:///etc/passwd",
        "https://user:pass@example.com/x.zip",
        "https://example.com:8443/x.zip",
        "not a url",
    ] {
        let err = service.import_url(USER, &repo, invalid).await.unwrap_err();
        expect_api_error_code(err, StatusCode::BAD_REQUEST, "SKILL_IMPORT_URL_INVALID");
    }
    for forbidden in [
        "https://127.0.0.1/x.zip",
        "https://localhost/x.zip",
        "https://10.0.0.1/x.zip",
        "https://172.16.0.1/x.zip",
        "https://192.168.1.1/x.zip",
        "https://169.254.169.254/x.zip",
        "https://[::1]/x.zip",
        "https://service.local/x.zip",
    ] {
        let err = service.import_url(USER, &repo, forbidden).await.unwrap_err();
        expect_api_error_code(err, StatusCode::BAD_REQUEST, "SKILL_IMPORT_URL_FORBIDDEN_TARGET");
    }
    let err = service
        .import_url(USER, &repo, "https://github.com/owner/repo/blob/main/SKILL.md")
        .await
        .unwrap_err();
    expect_api_error_code(err, StatusCode::BAD_REQUEST, "SKILL_IMPORT_URL_UNSUPPORTED");
}

#[tokio::test]
async fn import_url_fetch_type_size_timeout_and_redirect_errors() {
    let server = MockServer::new();
    server.set("/pkg.zip", MockRoute::ok_bytes(anthropic_zip(), "application/zip"));
    server.set(
        "/html",
        MockRoute::ok_text("text/html", "<html><body>nope</body></html>"),
    );
    server.set(
        "/bin",
        MockRoute::ok_bytes(vec![0, 1, 2, 3], "application/octet-stream"),
    );
    server.set(
        "/big.zip",
        MockRoute::ok_bytes(vec![b'A'; 320 * 1024], "application/zip"),
    );
    server.set(
        "/slow.zip",
        MockRoute::ok_bytes(anthropic_zip(), "application/zip").with_delay(1500),
    );
    server.set("/r1", MockRoute::redirect("/r2"));
    server.set("/r2", MockRoute::redirect("/r3"));
    server.set("/r3", MockRoute::redirect("/pkg.zip"));
    server.set("/r0", MockRoute::redirect("/r1"));
    let slip = build_zip(&[("../evil/SKILL.md", skill_md("evil", "Evil").as_bytes())]);
    server.set("/slip.zip", MockRoute::ok_bytes(slip, "application/zip"));
    let sym = build_zip_with_symlink(
        &[("src/skills/sym/SKILL.md", skill_md("sym", "Sym").as_bytes())],
        "src/skills/sym/link",
    );
    server.set("/sym.zip", MockRoute::ok_bytes(sym, "application/zip"));
    let no_skill = build_zip(&[("src/README.md", b"hello")]);
    server.set("/no-skill.zip", MockRoute::ok_bytes(no_skill, "application/zip"));
    let bad_ext = build_zip(&[
        ("src/skills/bad/SKILL.md", skill_md("bad", "Bad").as_bytes()),
        ("src/skills/bad/tool.dll", b"MZ"),
    ]);
    server.set("/bad-ext.zip", MockRoute::ok_bytes(bad_ext, "application/zip"));
    let big_md = format!("---\nname: huge\ndescription: {}\n---\n", "x".repeat(12 * 1024));
    server.set("/huge.md", MockRoute::ok_text("text/markdown", &big_md));
    let many = {
        let mut entries: Vec<(String, Vec<u8>)> = vec![(
            "src/skills/many/SKILL.md".to_owned(),
            skill_md("many", "Many").into_bytes(),
        )];
        for index in 0..501 {
            entries.push((format!("src/skills/many/files/f{index}.txt"), b"x".to_vec()));
        }
        let refs: Vec<(&str, &[u8])> = entries.iter().map(|(p, c)| (p.as_str(), c.as_slice())).collect();
        build_zip(&refs)
    };
    server.set("/many.zip", MockRoute::ok_bytes(many, "application/zip"));
    let base = start_mock(server.clone()).await;
    let (_tmp, paths) = test_paths();
    let repo = test_repo().await;
    let cfg = market_config(overrides(&base, &[]));
    let service = SkillMarketService::with_config(paths.clone(), cfg);
    // Only the timeout sub-case needs a tight total budget: the slow route
    // sleeps 1500ms, so a 500ms budget must still time out deterministically
    // without starving the redirect/zip/size sub-cases of the main service.
    let mut slow_cfg = market_config(overrides(&base, &[]));
    slow_cfg.fetcher.total_timeout = Duration::from_millis(500);
    let slow_service = SkillMarketService::with_config(paths.clone(), slow_cfg);

    let err = service
        .import_url(USER, &repo, &format!("{base}/missing.zip"))
        .await
        .unwrap_err();
    expect_api_error_code(err, StatusCode::BAD_GATEWAY, "SKILL_IMPORT_URL_FETCH_FAILED");

    let err = service
        .import_url(USER, &repo, &format!("{base}/html"))
        .await
        .unwrap_err();
    expect_api_error_code(err, StatusCode::BAD_REQUEST, "SKILL_IMPORT_URL_UNSUPPORTED_TYPE");

    let err = service
        .import_url(USER, &repo, &format!("{base}/bin"))
        .await
        .unwrap_err();
    expect_api_error_code(err, StatusCode::BAD_REQUEST, "SKILL_IMPORT_URL_UNSUPPORTED_TYPE");

    let err = service
        .import_url(USER, &repo, &format!("{base}/big.zip"))
        .await
        .unwrap_err();
    expect_api_error_code(err, StatusCode::PAYLOAD_TOO_LARGE, "SKILL_IMPORT_URL_TOO_LARGE");

    let err = slow_service
        .import_url(USER, &repo, &format!("{base}/slow.zip"))
        .await
        .unwrap_err();
    expect_api_error_code(err, StatusCode::GATEWAY_TIMEOUT, "SKILL_IMPORT_URL_TIMEOUT");

    // Three redirects are allowed; a fourth fails.
    let ok = service.import_url(USER, &repo, &format!("{base}/r1")).await.unwrap();
    assert!(ok.skill_names.contains(&"alpha".to_string()));
    let err = service
        .import_url(USER, &repo, &format!("{base}/r0"))
        .await
        .unwrap_err();
    expect_api_error_code(err, StatusCode::BAD_GATEWAY, "SKILL_IMPORT_URL_FETCH_FAILED");

    let err = service
        .import_url(USER, &repo, &format!("{base}/slip.zip"))
        .await
        .unwrap_err();
    expect_api_error_code(err, StatusCode::BAD_REQUEST, "SKILL_IMPORT_INVALID_ZIP");

    let err = service
        .import_url(USER, &repo, &format!("{base}/sym.zip"))
        .await
        .unwrap_err();
    expect_api_error_code(err, StatusCode::BAD_REQUEST, "SKILL_IMPORT_SYMLINK_ENTRY");

    let err = service
        .import_url(USER, &repo, &format!("{base}/no-skill.zip"))
        .await
        .unwrap_err();
    expect_api_error_code(err, StatusCode::BAD_REQUEST, "SKILL_IMPORT_NO_SKILL_FOUND");

    let err = service
        .import_url(USER, &repo, &format!("{base}/bad-ext.zip"))
        .await
        .unwrap_err();
    expect_api_error_code(err, StatusCode::BAD_REQUEST, "SKILL_IMPORT_DISALLOWED_FILE_TYPE");

    let err = service
        .import_url(USER, &repo, &format!("{base}/huge.md"))
        .await
        .unwrap_err();
    expect_api_error_code(err, StatusCode::PAYLOAD_TOO_LARGE, "SKILL_IMPORT_URL_TOO_LARGE");

    let err = service
        .import_url(USER, &repo, &format!("{base}/many.zip"))
        .await
        .unwrap_err();
    expect_api_error_code(err, StatusCode::BAD_REQUEST, "SKILL_IMPORT_TOO_MANY_FILES");

    // Failed imports leave no active DB rows behind.
    let active = repo.list_for_user(USER).await.unwrap();
    for name in ["evil", "sym", "bad", "many"] {
        assert!(
            active.iter().all(|row| row.name != name),
            "unexpected active row {name}"
        );
    }
}

#[tokio::test]
async fn import_url_rolls_back_earlier_skills_when_a_later_one_fails() {
    let server = MockServer::new();
    // Sorted order: a-good imports first, z-bad fails on its invalid name
    // (`validate_filename` runs inside the loop, after pre-validation passed).
    let mixed = build_zip(&[
        (
            "repo-main/skills/a-good/SKILL.md",
            skill_md("good", "Good skill").as_bytes(),
        ),
        (
            "repo-main/skills/z-bad/SKILL.md",
            skill_md("bad/name", "Bad name").as_bytes(),
        ),
    ]);
    server.set("/mixed.zip", MockRoute::ok_bytes(mixed, "application/zip"));
    let base = start_mock(server.clone()).await;
    let (_tmp, paths) = test_paths();
    let repo = test_repo().await;
    let service = SkillMarketService::with_config(paths.clone(), market_config(overrides(&base, &[])));

    let err = service
        .import_url(USER, &repo, &format!("{base}/mixed.zip"))
        .await
        .unwrap_err();
    assert!(
        matches!(err, ExtensionError::PathTraversal(_)),
        "the invalid second skill name must fail the batch, got {err:?}"
    );

    // P5-1772: the first skill had already landed (directory + DB row + import
    // record) when the batch failed; rollback must undo all three.
    let user_root = paths
        .user_skills_dir
        .join("users")
        .join(aionui_common::user_dir_name(USER).unwrap_or_else(|_| USER.to_owned()));
    assert!(
        !user_root.join("good").exists(),
        "rollback must remove the earlier skill directory ({})",
        user_root.join("good").display()
    );
    assert!(
        repo.find_by_name_for_user(USER, "good").await.unwrap().is_none(),
        "rollback must soft-delete the earlier skill row"
    );
    let records = repo.list_import_records_for_user(USER, 20).await.unwrap();
    assert!(
        records
            .iter()
            .all(|record| record.skill_name.as_deref() != Some("good")),
        "rollback must delete the earlier import record, got {records:?}"
    );
}

#[tokio::test]
async fn import_url_keeps_an_overwritten_skill_when_a_later_one_fails() {
    let server = MockServer::new();
    let first = build_zip(&[("v1/skills/dup/SKILL.md", skill_md("dup", "Original dup").as_bytes())]);
    let second = build_zip(&[
        (
            "v2/skills/a-dup/SKILL.md",
            skill_md("dup", "Replacement dup").as_bytes(),
        ),
        ("v2/skills/z-bad/SKILL.md", skill_md("bad/name", "Bad name").as_bytes()),
    ]);
    server.set("/v1.zip", MockRoute::ok_bytes(first, "application/zip"));
    server.set("/v2.zip", MockRoute::ok_bytes(second, "application/zip"));
    let base = start_mock(server.clone()).await;
    let (_tmp, paths) = test_paths();
    let repo = test_repo().await;
    let service = SkillMarketService::with_config(paths.clone(), market_config(overrides(&base, &[])));

    let seeded = service
        .import_url(USER, &repo, &format!("{base}/v1.zip"))
        .await
        .unwrap();
    assert_eq!(seeded.skill_names, vec!["dup".to_string()]);

    // The batch overwrites `dup` first and then fails on `bad/name`.
    let err = service
        .import_url(USER, &repo, &format!("{base}/v2.zip"))
        .await
        .unwrap_err();
    assert!(matches!(err, ExtensionError::PathTraversal(_)), "got {err:?}");

    // P5-1772 known limitation: an overwritten skill keeps its new content —
    // the previous directory was already replaced at copy time and cannot be
    // restored, so rollback must not soft-delete the row.
    let row = repo
        .find_by_name_for_user(USER, "dup")
        .await
        .unwrap()
        .expect("the overwritten skill must stay active");
    assert!(
        std::path::Path::new(&row.path).is_dir(),
        "the overwritten skill directory must stay in place"
    );
}
