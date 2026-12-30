use super::*;
use std::{fs, path::PathBuf};

fn repository(root: &Path, name: &str) -> PathBuf {
    let repo = root.join(name);
    fs::create_dir(&repo).unwrap();
    git(&repo, &["init", "-b", "main"]);
    git(&repo, &["commit", "--allow-empty", "-m", "initial"]);
    repo
}

#[tokio::test]
async fn missing_project_subdirectory_rolls_back_branch_and_releases_both_locks() {
    let root = tempfile::tempdir().unwrap();
    let repo = repository(root.path(), "source");
    let foreign = repository(root.path(), "foreign");
    let sub = repo.join("sub");
    fs::create_dir(&sub).unwrap();
    let d = SessionDispatcher::open(root.path().join("daemon"))
        .await
        .unwrap();
    let project = d
        .directory
        .add_project(sub.to_str().unwrap())
        .await
        .unwrap();
    let original = git(&repo, &["worktree", "list", "--porcelain"]);
    let input = json!({"type":"workspace.create.request","requestId":"create","workspaceId":"wks_0123456789abcdef",
       "source":{"kind":"worktree","projectId":project["projectId"],"worktreeSlug":"topic","branchName":"feature"}});
    let mut wrong = input.clone();
    wrong["source"]["cwd"] = json!(foreign);
    for (request, message) in [
        (wrong, "Directory belongs to a different project"),
        (
            input.clone(),
            "Selected project directory is absent from checkout",
        ),
    ] {
        let response = d.dispatch(request).await;
        assert_eq!(response["type"], "rpc_error", "{response}");
        assert_eq!(response["payload"]["code"], "INVALID_REQUEST");
        assert_eq!(response["payload"]["error"], message);
        assert_eq!(git(&repo, &["worktree", "list", "--porcelain"]), original);
        assert!(git(&repo, &["branch", "--list", "feature"]).is_empty());
        assert!(d.storage().workspaces.list_active().is_empty());
        assert_eq!(d.storage().projects.list_active().len(), 1);
    }
    fs::write(sub.join("tracked"), "visible").unwrap();
    git(&repo, &["add", "sub/tracked"]);
    git(&repo, &["commit", "-m", "include subdirectory"]);
    let retry = d.dispatch(input).await;
    assert_eq!(retry["type"], "workspace.create.response", "{retry}");
    let ws = &retry["payload"]["workspace"];
    assert_eq!(ws["id"], "wks_0123456789abcdef");
    let path = Path::new(ws["workspaceDirectory"].as_str().unwrap());
    assert!(path.ends_with("topic/sub"));
    assert_eq!(fs::read_to_string(path.join("tracked")).unwrap(), "visible");
    assert_eq!(git(path, &["branch", "--show-current"]), "feature");
    assert_eq!(d.storage().workspaces.list_active().len(), 1);
    d.shutdown().await;
}

#[tokio::test]
async fn failed_registry_rename_fences_same_key_retry_and_preserves_existing_project() {
    let root = tempfile::tempdir().unwrap();
    let repo = repository(root.path(), "main");
    let home = root.path().join("daemon");
    let d = SessionDispatcher::open(&home).await.unwrap();
    let project = d
        .directory
        .add_project(repo.to_str().unwrap())
        .await
        .unwrap();
    let registry = home.join("projects/workspaces.json");
    fs::create_dir_all(&registry).unwrap();
    let input = json!({"type":"workspace.create.request","requestId":"create","idempotencyKey":"claim",
        "workspaceId":"wks_9876543210abcdef","source":{"kind":"worktree","cwd":repo,"worktreeSlug":"topic","branchName":"experiment"}});
    let original = git(&repo, &["worktree", "list", "--porcelain"]);
    let failure = d.dispatch(input.clone()).await;
    assert_eq!(failure["payload"]["code"], "INTERNAL_ERROR", "{failure}");
    assert_eq!(
        failure["payload"]["error"],
        "Workspace persistence failed; worktree rolled back"
    );
    fs::remove_dir(&registry).unwrap();
    d.shutdown().await;
    drop(d);
    let d = SessionDispatcher::open(&home).await.unwrap();
    let retry = d.dispatch(input.clone()).await;
    assert_eq!(retry["payload"]["code"], "CONFLICT", "{retry}");
    assert_eq!(
        retry["payload"]["error"],
        "Creation outcome requires reconciliation"
    );
    assert_eq!(git(&repo, &["worktree", "list", "--porcelain"]), original);
    assert!(git(&repo, &["branch", "--list", "experiment"]).is_empty());
    assert_eq!(d.storage().projects.list_active().len(), 1);
    assert!(d.storage().workspaces.list_active().is_empty());
    let mut fresh = input;
    fresh["idempotencyKey"] = json!("other");
    let response = d.dispatch(fresh).await;
    assert_eq!(response["type"], "workspace.create.response", "{response}");
    let ws = &response["payload"]["workspace"];
    assert_eq!(ws["projectId"], project["projectId"]);
    let cwd = ws["workspaceDirectory"].as_str().unwrap();
    let reopened = d.directory.open_project(cwd).await.unwrap();
    assert_eq!(reopened["id"], "wks_9876543210abcdef");
    assert_eq!(reopened["worktreeSlug"], "topic");
    assert_eq!(
        reopened["project"]["checkout"]["isPaseoOwnedWorktree"],
        true
    );
    assert_eq!(reopened["project"]["checkout"]["mainRepoRoot"], json!(repo));
    let nested = d
        .directory
        .create_workspace(&json!({"source":{"kind":"worktree","cwd":cwd,"branchName":"nested"}}))
        .await
        .unwrap();
    assert_eq!(nested["projectId"], project["projectId"]);
    assert_eq!(d.storage().workspaces.list_active().len(), 2);
    d.shutdown().await;
}

#[tokio::test]
async fn compound_agent_rejection_preserves_one_workspace_and_fences_replay_after_restart() {
    let root = tempfile::tempdir().unwrap();
    let repo = repository(root.path(), "source");
    let home = root.path().join("daemon");
    let d = SessionDispatcher::open(&home).await.unwrap();
    let ws_id = "wks_0123456789abcdef";
    let input = json!({"type":"workspace.create.request","requestId":"create","workspaceId":ws_id,
        "source":{"kind":"worktree","cwd":repo,"worktreeSlug":"topic","branchName":"topic"},
        "idempotencyKey":"compound","agent":{"config":{"provider":"codex","cwd":repo},
        "attachments":[{"type":"text","mimeType":"text/plain","text":"fixture"}]}});
    let expected = |rid: &str, code: &str, message: &str| {
        json!({"type":"rpc_error","payload":{
        "requestType":"workspace.create.request","requestId":rid,"code":code,"error":message}})
    };
    assert_eq!(
        d.dispatch(input.clone()).await,
        expected(
            "create",
            "UNSUPPORTED_REQUEST",
            "Legacy git and file attachments on agent creation are not integrated yet"
        )
    );
    let ws = d.storage().workspaces.get(ws_id).unwrap();
    let worktrees = git(&repo, &["worktree", "list", "--porcelain"]);
    assert!(worktrees.contains("branch refs/heads/topic"));
    assert!(d.storage().agents.list_all().is_empty());
    d.shutdown().await;
    drop(d);
    let d = SessionDispatcher::open(&home).await.unwrap();
    let mut retry = input;
    retry["requestId"] = json!("replay");
    assert_eq!(
        d.dispatch(retry).await,
        expected(
            "replay",
            "CONFLICT",
            "Creation outcome requires reconciliation"
        )
    );
    assert_eq!(git(&repo, &["worktree", "list", "--porcelain"]), worktrees);
    assert_eq!(
        d.storage().workspaces.list_active(),
        std::slice::from_ref(&ws)
    );
    assert!(d.storage().agents.list_all().is_empty());
    let cwd = &ws["cwd"];
    let attached = d
        .dispatch(json!({"type":"agent.create.request","requestId":"attach",
        "config":{"provider":"codex","cwd":cwd},"workspaceId":ws_id,
        "worktree":{"mode":"branch-off","newBranch":"unused"}}))
        .await;
    assert_eq!(attached["type"], "agent.create.response", "{attached}");
    assert_eq!(attached["payload"]["agent"]["cwd"], *cwd);
    assert_eq!(git(&repo, &["worktree", "list", "--porcelain"]), worktrees);
    assert_eq!(d.storage().agents.list_all().len(), 1);
    d.shutdown().await;
}
