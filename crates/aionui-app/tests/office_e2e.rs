//! E2E tests for office HTTP endpoints.
//!
//! Covers test-plan items:
//! - AU-1/AU-2: Unauthenticated access rejected
//! - DC-1/DC-4/DC-9: Document conversion (Excel→JSON, file not found, invalid target)
//! - RP-2/RP-4: Proxy SSRF protection (inactive port rejected)
//! - WP-4: Word preview start when officecli not available
//!
//! Items requiring real officecli or mock HTTP backends (WP-1..3, WP-5..6, EP-1..2,
//! PP-1..3, RP-1/RP-3, RP-5..7, DC-5..8) are tested at the service
//! integration level in `aionui-office/tests/`.

mod common;

use std::sync::Arc;

use axum::http::StatusCode;
use serde_json::json;
use tower::ServiceExt;

use common::{body_json, get_with_token, json_with_token, setup_and_login};

use aionui_app::{AppConfig, AppServices, build_module_states, create_router_with_states};
use aionui_office::{ConversionService, OfficeRouterState, OfficecliWatchManager, ProxyService};

// ── Helpers ──────────────────────────────────────────────────────────

async fn build_office_app() -> (axum::Router, AppServices, tempfile::TempDir) {
    let default_roots = vec![
        std::env::temp_dir(),
        dirs::home_dir().unwrap_or_else(std::env::temp_dir),
    ];
    build_office_app_with_roots(default_roots).await
}

async fn build_office_app_with_roots(
    allowed_roots: Vec<std::path::PathBuf>,
) -> (axum::Router, AppServices, tempfile::TempDir) {
    let tmp = tempfile::TempDir::new().unwrap();
    let data_dir = tmp.path().to_path_buf();

    let db = aionui_db::init_database_memory().await.unwrap();
    let config = AppConfig {
        data_dir: data_dir.clone(),
        work_dir: data_dir,
        ..Default::default()
    };
    let services = AppServices::from_config_for_tests(db, &config).await.unwrap();
    let (mut states, _) = build_module_states(&services).await.expect("build module states");

    states.office = build_test_office_state(allowed_roots, std::sync::Arc::new(services.project_service.clone()));

    let router = create_router_with_states(&services, states);
    (router, services, tmp)
}

async fn build_office_app_with_spawner(
    spawner: Arc<dyn aionui_office::ProcessSpawner>,
) -> (axum::Router, AppServices, tempfile::TempDir) {
    let tmp = tempfile::TempDir::new().unwrap();
    let data_dir = tmp.path().to_path_buf();

    let db = aionui_db::init_database_memory().await.unwrap();
    let config = AppConfig {
        data_dir: data_dir.clone(),
        work_dir: data_dir,
        ..Default::default()
    };
    let services = AppServices::from_config_for_tests(db, &config).await.unwrap();
    let (mut states, _) = build_module_states(&services).await.expect("build module states");

    let default_roots = vec![
        std::env::temp_dir(),
        dirs::home_dir().unwrap_or_else(std::env::temp_dir),
    ];
    states.office = build_test_office_state_with_spawner(
        default_roots,
        std::sync::Arc::new(services.project_service.clone()),
        spawner,
    );

    let router = create_router_with_states(&services, states);
    (router, services, tmp)
}

fn build_test_office_state(
    allowed_roots: Vec<std::path::PathBuf>,
    project: std::sync::Arc<aionui_project::ProjectService>,
) -> OfficeRouterState {
    use aionui_office::error::OfficeError;
    use aionui_office::types::DocType;
    use aionui_office::{ProcessHandle, ProcessSpawner};

    struct NoopSpawner;

    #[async_trait::async_trait]
    impl ProcessSpawner for NoopSpawner {
        async fn spawn_officecli(
            &self,
            _file_path: &str,
            _port: u16,
            _doc_type: DocType,
        ) -> Result<Box<dyn ProcessHandle>, OfficeError> {
            Err(OfficeError::OfficecliNotFound)
        }
        async fn install_officecli(&self) -> Result<aionui_office::InstalledOfficecli, OfficeError> {
            Err(OfficeError::InstallFailed("not available in test".into()))
        }
        async fn is_officecli_installed(&self) -> bool {
            false
        }
        async fn installed_officecli(&self) -> Option<aionui_office::InstalledOfficecli> {
            None
        }
    }

    build_test_office_state_with_spawner(allowed_roots, project, Arc::new(NoopSpawner))
}

fn build_test_office_state_with_spawner(
    allowed_roots: Vec<std::path::PathBuf>,
    project: std::sync::Arc<aionui_project::ProjectService>,
    spawner: Arc<dyn aionui_office::ProcessSpawner>,
) -> OfficeRouterState {
    struct NoopBroadcaster;
    impl aionui_realtime::EventBroadcaster for NoopBroadcaster {
        fn broadcast(&self, _msg: aionui_api_types::WebSocketMessage<serde_json::Value>) {}
    }

    let bc: Arc<dyn aionui_realtime::EventBroadcaster> = Arc::new(NoopBroadcaster);
    // BUG-125: pin the legacy env switch off so tests are independent of the
    // host environment.
    let wm = Arc::new(OfficecliWatchManager::new(spawner, bc).with_auto_install(false));

    let conversion = Arc::new(ConversionService::new(None));
    let proxy = Arc::new(ProxyService::new(wm.clone()));

    OfficeRouterState {
        watch_manager: wm,
        conversion_service: conversion,
        proxy_service: proxy,
        allowed_roots,
        trust_client_roots: true,
        project,
    }
}

// ── AU-1/AU-2: Unauthenticated requests ─────────────────────────────

#[tokio::test]
async fn au1_unauthenticated_preview_start_returns_403() {
    let (app, _services, _tmp) = build_office_app().await;
    let req = common::get_request("/api/word-preview/start");
    let resp = app.oneshot(req).await.unwrap();
    assert!(
        resp.status() == StatusCode::UNAUTHORIZED || resp.status() == StatusCode::FORBIDDEN,
        "expected 401 or 403, got {}",
        resp.status()
    );
}

#[tokio::test]
async fn au2_unauthenticated_all_office_endpoints() {
    let endpoints = [
        "/api/word-preview/start",
        "/api/excel-preview/start",
        "/api/ppt-preview/start",
        "/api/document/convert",
        "/api/office/officecli/install",
    ];

    // One app instance serves every endpoint: building a fresh app per
    // endpoint repeated the full registry hydration five times for read-only
    // unauthenticated requests.
    let (app, _services, _tmp) = build_office_app().await;
    for endpoint in endpoints {
        let body = json!({});
        let req = axum::http::Request::builder()
            .method("POST")
            .uri(endpoint)
            .header("content-type", "application/json")
            .body(axum::body::Body::from(serde_json::to_vec(&body).unwrap()))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert!(
            resp.status() == StatusCode::UNAUTHORIZED || resp.status() == StatusCode::FORBIDDEN,
            "endpoint {endpoint}: expected 401 or 403, got {}",
            resp.status()
        );
    }
}

// ── WP-4: Word preview start (officecli not available) ───────────────

#[tokio::test]
async fn wp4_word_preview_officecli_not_available() {
    let (mut app, services, tmp) = build_office_app().await;
    let (token, csrf) = setup_and_login(&mut app, &services, "user1", "pass123").await;

    let file_path = tmp.path().join("test.docx");
    std::fs::write(&file_path, b"docx").unwrap();

    let body = json!({"file_path": file_path.to_str().unwrap()});
    let req = json_with_token("POST", "/api/word-preview/start", body, &token, &csrf);
    let resp = app.clone().oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["success"], true);
    let url = json["data"]["url"].as_str().unwrap();
    assert!(url.is_empty(), "url should be empty when officecli unavailable");
    assert_missing_consent(&json);
}

#[tokio::test]
async fn wp5_word_preview_with_workspace_accepts_non_sandbox_path() {
    let sandbox = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let file_path = outside.path().join("demo.docx");
    std::fs::write(&file_path, b"docx").unwrap();

    let (mut app, services, _tmp) = build_office_app_with_roots(vec![sandbox.path().to_path_buf()]).await;
    let (token, csrf) = setup_and_login(&mut app, &services, "user2", "pass123").await;

    let body = json!({
        "file_path": file_path.to_str().unwrap(),
        "workspace": outside.path().to_str().unwrap()
    });
    let req = json_with_token("POST", "/api/word-preview/start", body, &token, &csrf);
    let resp = app.clone().oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["success"], true);
    assert_missing_consent(&json);
}

#[tokio::test]
async fn wp6_word_preview_without_workspace_rejects_non_sandbox_path() {
    let sandbox = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let file_path = outside.path().join("demo.docx");
    std::fs::write(&file_path, b"docx").unwrap();

    let (mut app, services, _tmp) = build_office_app_with_roots(vec![sandbox.path().to_path_buf()]).await;
    let (token, csrf) = setup_and_login(&mut app, &services, "user3", "pass123").await;

    let body = json!({
        "file_path": file_path.to_str().unwrap()
    });
    let req = json_with_token("POST", "/api/word-preview/start", body, &token, &csrf);
    let resp = app.clone().oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "PATH_OUTSIDE_SANDBOX");
}

#[tokio::test]
async fn ep1_excel_preview_with_workspace_accepts_non_sandbox_path() {
    let sandbox = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let file_path = outside.path().join("demo.xlsx");
    std::fs::write(&file_path, b"xlsx").unwrap();

    let (mut app, services, _tmp) = build_office_app_with_roots(vec![sandbox.path().to_path_buf()]).await;
    let (token, csrf) = setup_and_login(&mut app, &services, "user4", "pass123").await;

    let body = json!({
        "file_path": file_path.to_str().unwrap(),
        "workspace": outside.path().to_str().unwrap()
    });
    let req = json_with_token("POST", "/api/excel-preview/start", body, &token, &csrf);
    let resp = app.clone().oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["success"], true);
    assert_missing_consent(&json);
}

#[tokio::test]
async fn pp1_ppt_preview_with_workspace_accepts_non_sandbox_path() {
    let sandbox = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let file_path = outside.path().join("demo.pptx");
    std::fs::write(&file_path, b"pptx").unwrap();

    let (mut app, services, _tmp) = build_office_app_with_roots(vec![sandbox.path().to_path_buf()]).await;
    let (token, csrf) = setup_and_login(&mut app, &services, "user5", "pass123").await;

    let body = json!({
        "file_path": file_path.to_str().unwrap(),
        "workspace": outside.path().to_str().unwrap()
    });
    let req = json_with_token("POST", "/api/ppt-preview/start", body, &token, &csrf);
    let resp = app.clone().oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["success"], true);
    assert_missing_consent(&json);
}

// ── SO-1: Star Office detect route removed ───────────────────────────

#[tokio::test]
async fn so1_detect_route_removed() {
    let (mut app, services, _tmp) = build_office_app().await;
    let (token, csrf) = setup_and_login(&mut app, &services, "user1", "pass123").await;

    let body = json!({});
    let req = json_with_token("POST", "/api/star-office/detect", body, &token, &csrf);
    let resp = app.clone().oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

// ── SO-2: Star Office detect route removed with preferred URL ───────

#[tokio::test]
async fn so2_detect_route_removed_with_preferred_url() {
    let (mut app, services, _tmp) = build_office_app().await;
    let (token, csrf) = setup_and_login(&mut app, &services, "user1", "pass123").await;

    let body = json!({"preferred_url": "http://localhost:19000"});
    let req = json_with_token("POST", "/api/star-office/detect", body, &token, &csrf);
    let resp = app.clone().oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

// ── DC-1: Excel → JSON ──────────────────────────────────────────────

#[tokio::test]
async fn dc1_excel_to_json() {
    let (mut app, services, tmp) = build_office_app().await;
    let (token, csrf) = setup_and_login(&mut app, &services, "user1", "pass123").await;

    let xlsx_path = tmp.path().join("test.xlsx");
    create_test_xlsx(&xlsx_path);

    let body = json!({
        "file_path": xlsx_path.to_str().unwrap(),
        "to": "excel-json"
    });
    let req = json_with_token("POST", "/api/document/convert", body, &token, &csrf);
    let resp = app.clone().oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["success"], true);
    assert_eq!(json["data"]["to"], "excel-json");
    assert_eq!(json["data"]["result"]["success"], true);

    let sheets = json["data"]["result"]["data"]["sheets"].as_array().unwrap();
    assert!(!sheets.is_empty());
    assert!(sheets[0]["name"].is_string());
    assert!(sheets[0]["data"].is_array());
}

// ── DC-4: Excel → JSON (file not found) ─────────────────────────────

#[tokio::test]
async fn dc4_excel_file_not_found() {
    let (mut app, services, _tmp) = build_office_app().await;
    let (token, csrf) = setup_and_login(&mut app, &services, "user1", "pass123").await;

    let body = json!({
        "file_path": "/nonexistent/file.xlsx",
        "to": "excel-json"
    });
    let req = json_with_token("POST", "/api/document/convert", body, &token, &csrf);
    let resp = app.clone().oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "BAD_REQUEST");
}

#[tokio::test]
async fn dc5_document_convert_rejects_outside_sandbox() {
    let sandbox = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let xlsx_path = outside.path().join("test.xlsx");
    create_test_xlsx(&xlsx_path);

    let (mut app, services, _tmp) = build_office_app_with_roots(vec![sandbox.path().to_path_buf()]).await;
    let (token, csrf) = setup_and_login(&mut app, &services, "user6", "pass123").await;

    let body = json!({
        "file_path": xlsx_path.to_str().unwrap(),
        "to": "excel-json"
    });
    let req = json_with_token("POST", "/api/document/convert", body, &token, &csrf);
    let resp = app.clone().oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    let json = body_json(resp).await;
    assert_eq!(json["code"], "PATH_OUTSIDE_SANDBOX");
}

// ── DC-9: Invalid conversion target ─────────────────────────────────

#[tokio::test]
async fn dc9_invalid_conversion_target() {
    let (mut app, services, _tmp) = build_office_app().await;
    let (token, csrf) = setup_and_login(&mut app, &services, "user1", "pass123").await;

    let body = json!({
        "file_path": "/path/to/file.txt",
        "to": "invalid"
    });
    let req = json_with_token("POST", "/api/document/convert", body, &token, &csrf);
    let resp = app.clone().oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

// ── RP-2: PPT proxy SSRF protection ─────────────────────────────────

#[tokio::test]
async fn rp2_ppt_proxy_ssrf_inactive_port() {
    let (mut app, services, _tmp) = build_office_app().await;
    let (token, _csrf) = setup_and_login(&mut app, &services, "user1", "pass123").await;

    // Proxy routes require auth (preview ports are scoped to the active
    // Core user); the SSRF port check applies to authenticated requests.
    let req = get_with_token("/api/ppt-proxy/8080/index.html", &token);
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}

// ── RP-4: Office watch proxy SSRF protection ────────────────────────

#[tokio::test]
async fn rp4_office_watch_proxy_ssrf_inactive_port() {
    let (mut app, services, _tmp) = build_office_app().await;
    let (token, _csrf) = setup_and_login(&mut app, &services, "user1", "pass123").await;

    let req = get_with_token("/api/office-watch-proxy/9999/index.html", &token);
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}

// ── RP-root: proxy root path (no trailing path segment) ─────────────

#[tokio::test]
async fn ppt_proxy_root_path_returns_non_404() {
    let (mut app, services, _tmp) = build_office_app().await;
    let (token, _csrf) = setup_and_login(&mut app, &services, "user1", "pass123").await;

    let req = get_with_token("/api/ppt-proxy/19999", &token);
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn office_watch_proxy_root_path_returns_non_404() {
    let (mut app, services, _tmp) = build_office_app().await;
    let (token, _csrf) = setup_and_login(&mut app, &services, "user1", "pass123").await;

    let req = get_with_token("/api/office-watch-proxy/19999", &token);
    let resp = app.oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}

// ── BUG-125: officecli install consent + endpoint ────────────────────

fn assert_missing_consent(json: &serde_json::Value) {
    assert_eq!(json["data"]["url"], "");
    let supported = cfg!(any(
        all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        ),
        all(
            target_os = "macos",
            any(target_arch = "x86_64", target_arch = "aarch64")
        ),
        all(
            target_os = "windows",
            any(target_arch = "x86_64", target_arch = "aarch64")
        ),
    ));
    if supported {
        assert_eq!(json["data"]["error"], "OFFICECLI_INSTALL_CONSENT_REQUIRED");
        let plan = &json["data"]["install_plan"];
        assert_eq!(plan["reason"], "missing");
        assert_eq!(plan["mode"], "download_asset");
        assert_eq!(plan["target_version"], aionui_office::OFFICECLI_PINNED_VERSION);
        assert_eq!(plan["sha256"].as_str().unwrap().len(), 64);
        assert!(
            plan["source_url"]
                .as_str()
                .unwrap()
                .starts_with("https://d.officecli.ai/releases/download/v")
        );
        assert!(
            plan["fallback_url"]
                .as_str()
                .unwrap()
                .starts_with("https://github.com/iOfficeAI/OfficeCLI/releases/download/v")
        );
    } else {
        assert_eq!(json["data"]["error"], "OFFICECLI_UNSUPPORTED_PLATFORM");
        assert!(json["data"].get("install_plan").is_none());
    }
}

#[tokio::test]
async fn officecli_install_endpoint_reports_failure_and_does_not_leak_success() {
    let (mut app, services, _tmp) = build_office_app().await;
    let (token, csrf) = setup_and_login(&mut app, &services, "user-install-fail", "pass123").await;

    let req = json_with_token("POST", "/api/office/officecli/install", json!({}), &token, &csrf);
    let resp = app.clone().oneshot(req).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_json(resp).await;
    assert_eq!(json["success"], true);
    assert_eq!(json["data"]["ok"], false);
    assert_eq!(json["data"]["error"], "OFFICECLI_INSTALL_FAILED");
    assert!(json["data"]["error_details"].is_string());
    assert!(json["data"].get("installed_version").is_none());
    assert!(json["data"].get("install_path").is_none());
}

#[tokio::test]
async fn officecli_install_endpoint_succeeds_once() {
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

    struct InstallSpawner {
        installed: AtomicBool,
        install_count: AtomicU32,
    }

    #[async_trait::async_trait]
    impl aionui_office::ProcessSpawner for InstallSpawner {
        async fn spawn_officecli(
            &self,
            _file_path: &str,
            _port: u16,
            _doc_type: aionui_office::DocType,
        ) -> Result<Box<dyn aionui_office::ProcessHandle>, aionui_office::error::OfficeError> {
            Err(aionui_office::error::OfficeError::OfficecliNotFound)
        }
        async fn install_officecli(
            &self,
        ) -> Result<aionui_office::InstalledOfficecli, aionui_office::error::OfficeError> {
            self.install_count.fetch_add(1, Ordering::SeqCst);
            self.installed.store(true, Ordering::SeqCst);
            Ok(aionui_office::InstalledOfficecli {
                version: aionui_office::OFFICECLI_PINNED_VERSION.to_owned(),
                path: std::path::PathBuf::from("/mock/officecli"),
            })
        }
        async fn is_officecli_installed(&self) -> bool {
            self.installed.load(Ordering::SeqCst)
        }
        async fn installed_officecli(&self) -> Option<aionui_office::InstalledOfficecli> {
            self.installed
                .load(Ordering::SeqCst)
                .then(|| aionui_office::InstalledOfficecli {
                    version: aionui_office::OFFICECLI_PINNED_VERSION.to_owned(),
                    path: std::path::PathBuf::from("/mock/officecli"),
                })
        }
    }

    let spawner = Arc::new(InstallSpawner {
        installed: AtomicBool::new(false),
        install_count: AtomicU32::new(0),
    });
    let (mut app, services, _tmp) = build_office_app_with_spawner(spawner.clone()).await;
    let (token, csrf) = setup_and_login(&mut app, &services, "user-install-ok", "pass123").await;

    for _ in 0..2 {
        let req = json_with_token("POST", "/api/office/officecli/install", json!({}), &token, &csrf);
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let json = body_json(resp).await;
        assert_eq!(json["success"], true);
        assert_eq!(json["data"]["ok"], true);
        assert_eq!(
            json["data"]["installed_version"],
            aionui_office::OFFICECLI_PINNED_VERSION
        );
        assert_eq!(json["data"]["install_path"], "/mock/officecli");
        assert!(json["data"].get("error").is_none());
    }

    assert_eq!(
        spawner.install_count.load(Ordering::SeqCst),
        1,
        "a second install request when the pinned version is already present must not reinstall"
    );
}

// ── Test utilities ──────────────────────────────────────────────────

fn create_test_xlsx(path: &std::path::Path) {
    use rust_xlsxwriter::Workbook;

    let mut workbook = Workbook::new();
    let worksheet = workbook.add_worksheet();
    worksheet.write_string(0, 0, "Name").unwrap();
    worksheet.write_string(0, 1, "Age").unwrap();
    worksheet.write_string(1, 0, "Alice").unwrap();
    worksheet.write_number(1, 1, 30.0).unwrap();
    workbook.save(path).unwrap();
}
