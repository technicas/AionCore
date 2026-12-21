//! REQ-053 worktree protocol tests through the SCM actor (WS `scm` envelope).

use std::path::PathBuf;
use std::sync::Arc;

use aionui_db::models::ConversationRow;
use aionui_db::{
    Database, IConversationRepository, IProjectStore, ISidebarStore, IUserRepository, SqliteConversationRepository,
    SqliteProjectStore, SqliteSidebarStore, SqliteUserRepository, init_database_memory,
};
use aionui_project::ProjectService;
use aionui_project::canonical::to_file_uri;
use aionui_project::scm::{RepoWorktreeUsageLookup, ScmActor, ScmInbound, ScmWirePush};
use serde_json::{Value, json};
use tokio::sync::mpsc::unbounded_channel;

struct CollectingPush {
    sent: std::sync::Mutex<Vec<(String, Value)>>,
}

impl ScmWirePush for CollectingPush {
    fn push(&self, session: &str, frame: Value) {
        self.sent
            .lock()
            .expect("push sink poisoned")
            .push((session.to_owned(), frame));
    }
}

struct Fixture {
    _db: Database,
    _repo_dir: tempfile::TempDir,
    service: Arc<ProjectService>,
    push: Arc<CollectingPush>,
    inbound: tokio::sync::mpsc::UnboundedSender<ScmInbound>,
    conv_repo: Arc<SqliteConversationRepository>,
    sidebar: SqliteSidebarStore,
    user_id: String,
    project_id: String,
    repo_dir: PathBuf,
}

async fn fixture() -> Fixture {
    let db = init_database_memory().await.expect("db");
    let store: Arc<dyn IProjectStore> = Arc::new(SqliteProjectStore::new(db.pool().clone()));
    let service = Arc::new(ProjectService::new(Arc::clone(&store), std::env::temp_dir()));
    let users = SqliteUserRepository::new(db.pool().clone());
    let user = users.create_user("scm-worktree-user", "hash").await.expect("user");
    let conv_repo = Arc::new(SqliteConversationRepository::new(db.pool().clone()));
    let sidebar = SqliteSidebarStore::new(db.pool().clone());

    let repo_dir = tempfile::tempdir().expect("tempdir");
    let repo = git2::Repository::init(repo_dir.path()).expect("init repo");
    {
        let mut cfg = repo.config().expect("config");
        cfg.set_str("user.name", "scm test").expect("name");
        cfg.set_str("user.email", "scm@test.local").expect("email");
    }
    std::fs::write(repo_dir.path().join("a.txt"), "base\n").expect("write");
    let mut index = repo.index().expect("index");
    index
        .add_all(["*"].iter(), git2::IndexAddOption::DEFAULT, None)
        .expect("add");
    index.write().expect("write index");
    let tree = repo.find_tree(index.write_tree().expect("tree")).expect("find tree");
    let sig = repo.signature().expect("sig");
    repo.commit(Some("HEAD"), &sig, &sig, "base", &tree, &[])
        .expect("commit");

    let created = service
        .create_standard(&user.id, to_file_uri(repo_dir.path()).expect("uri"))
        .await
        .expect("create project");
    let project_id = created.project.project_id.clone();

    let push = Arc::new(CollectingPush {
        sent: std::sync::Mutex::new(Vec::new()),
    });
    let usage = Arc::new(RepoWorktreeUsageLookup::new(
        Arc::clone(&conv_repo) as Arc<dyn IConversationRepository>
    ));
    let actor =
        ScmActor::new_with_worktree_usage(Arc::clone(&service), Arc::clone(&push) as Arc<dyn ScmWirePush>, usage)
            .expect("actor");
    let (inbound, inbound_rx) = unbounded_channel();
    tokio::spawn(actor.run(inbound_rx));

    let repo_path = repo_dir.path().to_path_buf();
    Fixture {
        _db: db,
        _repo_dir: repo_dir,
        service,
        push,
        inbound,
        conv_repo,
        sidebar,
        user_id: user.id,
        project_id,
        repo_dir: repo_path,
    }
}

impl Fixture {
    async fn call(&self, id: u64, method: &str, params: Value) -> Value {
        let before = self.push.sent.lock().expect("sink").len();
        self.inbound
            .send(ScmInbound::Frame {
                session: "conn-1".into(),
                user_id: self.user_id.clone(),
                frame: json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }),
            })
            .expect("actor alive");
        for _ in 0..300 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            let sent = self.push.sent.lock().expect("sink");
            if let Some((_, frame)) = sent
                .iter()
                .skip(before)
                .find(|(sess, f)| sess == "conn-1" && f.get("id").and_then(Value::as_u64) == Some(id))
            {
                return frame.clone();
            }
        }
        panic!("no reply for {method} within deadline");
    }

    fn notifications_since(&self, from: usize, method: &str) -> Vec<Value> {
        let sent = self.push.sent.lock().expect("sink");
        sent.iter()
            .skip(from)
            .filter(|(sess, frame)| sess == "conn-1" && frame.get("method").and_then(Value::as_str) == Some(method))
            .map(|(_, frame)| frame["params"].clone())
            .collect()
    }

    fn push_len(&self) -> usize {
        self.push.sent.lock().expect("sink").len()
    }

    async fn list_repos(&self, id: u64) -> Vec<Value> {
        let reply = self
            .call(id, "scm/listRepositories", json!({ "project_id": self.project_id }))
            .await;
        assert!(reply.get("result").is_some(), "listRepositories failed: {reply}");
        reply["result"]["repositories"]
            .as_array()
            .expect("repositories array")
            .clone()
    }

    async fn seed_conversation(&self, id: &str, workspace: &str) {
        let now = aionui_common::now_ms();
        self.conv_repo
            .create(&ConversationRow {
                id: id.into(),
                user_id: self.user_id.clone(),
                name: "wt session".into(),
                r#type: "aionrs".into(),
                extra: json!({ "workspace": workspace, "custom_workspace": true }).to_string(),
                model: None,
                status: Some("pending".into()),
                source: Some("aionui".into()),
                channel_chat_id: None,
                pinned: false,
                pinned_at: None,
                created_at: now,
                updated_at: now,
                project_id: None,
                folder_id: None,
                name_source: None,
            })
            .await
            .expect("seed conversation");
    }
}

#[tokio::test]
async fn create_worktree_pushes_added_and_lists_usage_with_archived_excluded() {
    let fx = fixture().await;
    let primary_list = fx.list_repos(1).await;
    assert_eq!(primary_list.len(), 1, "one primary repo");
    let primary_id = primary_list[0]["repo_id"].as_str().expect("primary id").to_owned();
    assert_eq!(primary_list[0]["capabilities"]["worktree"], true);

    let before = fx.push_len();
    let reply = fx
        .call(
            2,
            "scm/createWorktree",
            json!({ "repository": primary_id, "name": "feat-1" }),
        )
        .await;
    let result = reply.get("result").unwrap_or_else(|| panic!("create failed: {reply}"));
    let path = result["path"].as_str().expect("path").to_owned();
    assert_eq!(result["name"], "feat-1");
    assert_eq!(result["branch"], "feat-1");
    assert_eq!(result["relative_path"], ".worktrees/feat-1");
    assert_eq!(result["project_id"], fx.project_id);
    assert!(!result["from_commit"].as_str().unwrap_or_default().is_empty());
    let worktree_id = result["worktree"]["repo_id"].as_str().expect("worktree id").to_owned();
    assert_eq!(result["worktree"]["is_worktree"], true);
    assert_eq!(result["worktree"]["worktree_of"], primary_id);
    assert_eq!(result["worktree"]["root_path"], path);
    assert_eq!(result["worktree"]["capabilities"]["worktree"], true);
    assert!(path.ends_with(".worktrees/feat-1"), "path: {path}");
    let worktree_dir = PathBuf::from(&result["worktree"]["root_path"].as_str().unwrap());
    assert!(worktree_dir.join("a.txt").is_file(), "worktree checked out");

    // create pushes scm/repositoriesChanged{added:[worktree]} before replying.
    let changes = fx.notifications_since(before, "scm/repositoriesChanged");
    assert_eq!(changes.len(), 1, "one repositoriesChanged frame: {changes:?}");
    assert_eq!(changes[0]["project_id"], fx.project_id);
    assert_eq!(changes[0]["added"][0]["repo_id"], worktree_id);

    // A conversation bound to the worktree path shows up in worktree_used_by.
    fx.seed_conversation("conv-active", &path).await;
    let listed = fx.list_repos(3).await;
    assert_eq!(listed.len(), 2, "primary + worktree");
    let wt = listed
        .iter()
        .find(|r| r["repo_id"] == worktree_id)
        .expect("worktree listed");
    assert_eq!(wt["worktree_used_by"], json!(["conv-active"]));
    assert_eq!(wt["worktree_status"]["dirty"], false);
    assert_eq!(wt["capabilities"]["worktree"], true);

    // Another user's conversation on the same path does not count.
    let other_user = SqliteUserRepository::new(fx._db.pool().clone())
        .create_user("other-user", "hash")
        .await
        .expect("other user");
    fx.conv_repo
        .create(&ConversationRow {
            id: "conv-other-user".into(),
            user_id: other_user.id,
            name: "other".into(),
            r#type: "aionrs".into(),
            extra: json!({ "workspace": path }).to_string(),
            model: None,
            status: Some("pending".into()),
            source: Some("aionui".into()),
            channel_chat_id: None,
            pinned: false,
            pinned_at: None,
            created_at: aionui_common::now_ms(),
            updated_at: aionui_common::now_ms(),
            project_id: None,
            folder_id: None,
            name_source: None,
        })
        .await
        .expect("seed other-user conversation");

    // On case-folding platforms a differently-cased spelling of the same path
    // still counts as occupancy.
    #[cfg(any(target_os = "windows", target_os = "macos"))]
    fx.seed_conversation("conv-case-variant", &path.to_ascii_uppercase())
        .await;

    // Archived conversations no longer occupy the worktree.
    fx.seed_conversation("conv-archived", &path).await;
    fx.sidebar
        .set_conversation_archived(&fx.user_id, "conv-archived", Some(aionui_common::now_ms()))
        .await
        .expect("archive");
    let listed = fx.list_repos(4).await;
    let wt = listed
        .iter()
        .find(|r| r["repo_id"] == worktree_id)
        .expect("worktree listed");
    let used = wt["worktree_used_by"].as_array().expect("used_by array");
    assert!(used.contains(&json!("conv-active")), "active session counted: {used:?}");
    assert!(
        !used.contains(&json!("conv-archived")),
        "archived session must not be counted as occupancy: {used:?}"
    );
    assert!(
        !used.contains(&json!("conv-other-user")),
        "another user's session must not be counted: {used:?}"
    );
    #[cfg(any(target_os = "windows", target_os = "macos"))]
    assert!(
        used.contains(&json!("conv-case-variant")),
        "case variant of the same path counts on case-folding platforms: {used:?}"
    );
    let _ = &fx.repo_dir;
}

#[tokio::test]
async fn remove_worktree_enforces_in_use_and_dirty_then_force_removes_and_pushes() {
    let fx = fixture().await;
    let primary_id = fx.list_repos(1).await[0]["repo_id"].as_str().unwrap().to_owned();
    let reply = fx
        .call(
            2,
            "scm/createWorktree",
            json!({ "repository": primary_id, "name": "feat-2" }),
        )
        .await;
    let result = &reply["result"];
    let worktree_id = result["worktree"]["repo_id"].as_str().unwrap().to_owned();
    let path = result["path"].as_str().unwrap().to_owned();

    // Occupied by a non-archived conversation: force must not bypass.
    fx.seed_conversation("conv-2", &path).await;
    let reply = fx
        .call(
            3,
            "scm/removeWorktree",
            json!({ "repository": worktree_id, "force": true }),
        )
        .await;
    let err = reply
        .get("error")
        .unwrap_or_else(|| panic!("in-use must fail: {reply}"));
    assert_eq!(err["code"], -32053);
    assert_eq!(err["data"]["reason"], "worktree_in_use");
    assert_eq!(err["data"]["conversation_ids"], json!(["conv-2"]));

    // Archive frees occupancy; an untracked file then makes it dirty.
    fx.sidebar
        .set_conversation_archived(&fx.user_id, "conv-2", Some(aionui_common::now_ms()))
        .await
        .expect("archive");
    std::fs::write(PathBuf::from(&path).join("scratch.txt"), "wip").expect("write untracked");

    let status_reply = fx
        .call(4, "scm/worktreeStatus", json!({ "repository": worktree_id }))
        .await;
    assert_eq!(status_reply["result"]["modified"], 0);
    assert_eq!(status_reply["result"]["untracked"], 1);
    assert_eq!(status_reply["result"]["dirty"], true);

    let reply = fx
        .call(5, "scm/removeWorktree", json!({ "repository": worktree_id }))
        .await;
    let err = reply.get("error").unwrap_or_else(|| panic!("dirty must fail: {reply}"));
    assert_eq!(err["code"], -32053);
    assert_eq!(err["data"]["reason"], "worktree_dirty");
    assert_eq!(err["data"]["untracked"], 1);

    let before = fx.push_len();
    let reply = fx
        .call(
            6,
            "scm/removeWorktree",
            json!({ "repository": worktree_id, "force": true }),
        )
        .await;
    let removed = reply
        .get("result")
        .unwrap_or_else(|| panic!("force remove failed: {reply}"));
    assert_eq!(removed["removed"], true);
    assert_eq!(removed["repository"], worktree_id);
    assert_eq!(removed["branch_kept"], "feat-2");
    assert!(!PathBuf::from(&path).exists(), "worktree directory removed");

    let changes = fx.notifications_since(before, "scm/repositoriesChanged");
    assert_eq!(changes.len(), 1, "remove pushes repositoriesChanged: {changes:?}");
    assert_eq!(changes[0]["removed"], json!([worktree_id]));

    // Branch kept; worktree gone from the listing; primary remove refused.
    let repos = fx.list_repos(7).await;
    assert_eq!(repos.len(), 1, "only the primary remains");
    let reply = fx
        .call(8, "scm/removeWorktree", json!({ "repository": primary_id }))
        .await;
    let err = reply.get("error").expect("primary removal refused");
    assert_eq!(err["data"]["reason"], "worktree_is_primary");

    let reply = fx
        .call(
            9,
            "scm/createWorktree",
            json!({ "repository": worktree_id, "name": "nested" }),
        )
        .await;
    let err = reply.get("error").expect("unknown worktree repo refused");
    assert_eq!(err["code"], -32002);
}

#[tokio::test]
async fn invalid_name_ref_and_discover_releases_manually_deleted_worktree() {
    let fx = fixture().await;
    let primary_id = fx.list_repos(1).await[0]["repo_id"].as_str().unwrap().to_owned();

    let reply = fx
        .call(
            2,
            "scm/createWorktree",
            json!({ "repository": primary_id, "name": "../escape" }),
        )
        .await;
    let err = reply.get("error").expect("bad name refused");
    assert_eq!(err["code"], -32602);
    assert_eq!(err["data"]["reason"], "worktree_invalid_name");

    let reply = fx
        .call(
            3,
            "scm/createWorktree",
            json!({ "repository": primary_id, "name": "bad-ref", "from_ref": "no-such-ref" }),
        )
        .await;
    let err = reply.get("error").expect("bad ref refused");
    assert_eq!(err["code"], -32602);
    assert_eq!(err["data"]["reason"], "worktree_invalid_ref");

    // Create a worktree, then delete its directory by hand. The next
    // listRepositories must drop it from the listing AND release its runtime
    // state (subsequent status calls hit an unknown repository).
    let reply = fx
        .call(
            4,
            "scm/createWorktree",
            json!({ "repository": primary_id, "name": "gone" }),
        )
        .await;
    let result = &reply["result"];
    let worktree_id = result["worktree"]["repo_id"].as_str().unwrap().to_owned();
    let path = PathBuf::from(result["path"].as_str().unwrap());
    assert_eq!(fx.list_repos(5).await.len(), 2);

    std::fs::remove_dir_all(&path).expect("manual delete");
    let repos = fx.list_repos(6).await;
    assert_eq!(repos.len(), 1, "manually deleted worktree no longer listed");

    let reply = fx.call(7, "scm/status", json!({ "repository": worktree_id })).await;
    let err = reply.get("error").expect("released repo is unknown");
    assert_eq!(err["code"], -32002, "released worktree state: {err}");
    let _ = &fx.service;
}
