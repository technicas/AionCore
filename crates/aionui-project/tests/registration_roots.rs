//! `ProjectService::with_registration_roots`: with roots configured, a folder can
//! only become a project workspace or an attached folder inside them. Without
//! them (the default), any existing directory is accepted.

use std::sync::Arc;

use aionui_api_types::ChatFileRef;
use aionui_db::{Database, IProjectStore, SqliteProjectStore, init_database_memory};
use aionui_project::ProjectService;
use aionui_project::canonical::to_file_uri;
use aionui_project::types::{AttachInput, FileOp, ProjectError, ReferenceInput};

const USER: &str = "system_default_user";

async fn service(roots: Option<Vec<std::path::PathBuf>>) -> (ProjectService, Database) {
    let db = init_database_memory().await.unwrap();
    let store: Arc<dyn IProjectStore> = Arc::new(SqliteProjectStore::new(db.pool().clone()));
    let mut svc = ProjectService::new(store, std::env::temp_dir());
    if let Some(roots) = roots {
        svc = svc.with_registration_roots(roots);
    }
    (svc, db)
}

fn uri(p: &std::path::Path) -> String {
    to_file_uri(p).unwrap()
}

#[tokio::test]
async fn standard_project_outside_the_roots_is_refused() {
    let sandbox = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let inside = sandbox.path().join("proj");
    std::fs::create_dir(&inside).unwrap();
    let (svc, _db) = service(Some(vec![sandbox.path().to_path_buf()])).await;

    let err = svc.create_standard(USER, uri(outside.path())).await.unwrap_err();
    assert!(matches!(err, ProjectError::FolderPermissionDenied { .. }), "{err:?}");
    let err = svc.resolve_existing(USER, uri(outside.path())).await.unwrap_err();
    assert!(matches!(err, ProjectError::FolderPermissionDenied { .. }), "{err:?}");

    svc.create_standard(USER, uri(&inside)).await.unwrap();
}

#[tokio::test]
async fn attaching_a_folder_outside_the_roots_is_refused() {
    let sandbox = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let (svc, _db) = service(Some(vec![sandbox.path().to_path_buf()])).await;
    let project = svc.create_standard(USER, uri(sandbox.path())).await.unwrap().project;

    let err = svc
        .attach_folder(
            USER,
            AttachInput {
                project_id: project.project_id.clone(),
                uri: uri(outside.path()),
                display_name: None,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ProjectError::FolderPermissionDenied { .. }), "{err:?}");
}

#[tokio::test]
async fn without_roots_any_existing_directory_is_accepted() {
    let anywhere = tempfile::tempdir().unwrap();
    let (svc, _db) = service(None).await;
    svc.create_standard(USER, uri(anywhere.path())).await.unwrap();
}

#[tokio::test]
async fn existing_project_outside_roots_is_refused_by_resolve_reference() {
    // A project registered before strict roots were configured (or by a
    // permissive path) must not stay reachable through `resolve_reference`.
    let sandbox = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let (svc, _db) = service(None).await;
    let created = svc.create_standard(USER, uri(outside.path())).await.unwrap();
    let restricted = svc.clone().with_registration_roots(vec![sandbox.path().to_path_buf()]);

    let err = restricted
        .resolve_reference(
            USER,
            ReferenceInput {
                pe_id: created.project_explorer.pe_id.clone(),
                relative_path: String::new(),
                op: FileOp::Read,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ProjectError::FolderPermissionDenied { .. }), "{err:?}");
}

#[tokio::test]
async fn local_chat_file_ref_respects_the_sandbox_roots() {
    let sandbox = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let inside_file = sandbox.path().join("inside.txt");
    let outside_file = outside.path().join("secret.txt");
    std::fs::write(&inside_file, "ok").unwrap();
    std::fs::write(&outside_file, "secret").unwrap();
    let upload_root = std::env::temp_dir();

    let (svc, _db) = service(Some(vec![sandbox.path().to_path_buf()])).await;
    let err = svc
        .resolve_chat_file_ref(
            USER,
            &ChatFileRef::Local {
                path: outside_file.to_string_lossy().into_owned(),
            },
            &upload_root,
            FileOp::Read,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ProjectError::FolderPermissionDenied { .. }), "{err:?}");

    let resolved = svc
        .resolve_chat_file_ref(
            USER,
            &ChatFileRef::Local {
                path: inside_file.to_string_lossy().into_owned(),
            },
            &upload_root,
            FileOp::Read,
        )
        .await
        .unwrap();
    assert!(resolved.ends_with("inside.txt"), "{resolved}");

    // Default (trusted) mode keeps the old permissive Local behaviour.
    let (permissive, _db2) = service(None).await;
    let resolved = permissive
        .resolve_chat_file_ref(
            USER,
            &ChatFileRef::Local {
                path: outside_file.to_string_lossy().into_owned(),
            },
            &upload_root,
            FileOp::Read,
        )
        .await
        .unwrap();
    assert!(resolved.ends_with("secret.txt"), "{resolved}");
}

async fn service_with_temp_root(
    roots: Option<Vec<std::path::PathBuf>>,
    temp_root: std::path::PathBuf,
) -> (ProjectService, Database) {
    let db = init_database_memory().await.unwrap();
    let store: Arc<dyn IProjectStore> = Arc::new(SqliteProjectStore::new(db.pool().clone()));
    let mut svc = ProjectService::new(store, temp_root);
    if let Some(roots) = roots {
        svc = svc.with_registration_roots(roots);
    }
    (svc, db)
}

#[tokio::test]
async fn temp_workspace_is_reachable_only_when_under_the_roots() {
    let sandbox = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();

    // Allowed: the temp root lives inside the configured roots (a hosted
    // deployment must include work_dir in AIONUI_FS_ALLOWED_ROOTS).
    let (allowed, _db) = service_with_temp_root(
        Some(vec![sandbox.path().to_path_buf()]),
        sandbox.path().join("conversations"),
    )
    .await;
    let created = allowed.create_temp(USER, None).await.unwrap();
    let ok = allowed
        .resolve_reference(
            USER,
            ReferenceInput {
                pe_id: created.project_explorer.pe_id.clone(),
                relative_path: String::new(),
                op: FileOp::Read,
            },
        )
        .await
        .unwrap();
    assert!(ok.absolute_path.is_some());

    // Refused: the temp root is outside the roots (work_dir not configured).
    let (refused, _db2) = service_with_temp_root(
        Some(vec![sandbox.path().to_path_buf()]),
        outside.path().join("conversations"),
    )
    .await;
    let created = refused.create_temp(USER, None).await.unwrap();
    let err = refused
        .resolve_reference(
            USER,
            ReferenceInput {
                pe_id: created.project_explorer.pe_id.clone(),
                relative_path: String::new(),
                op: FileOp::Read,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ProjectError::FolderPermissionDenied { .. }), "{err:?}");
}
