//! Exercise checkout facts and optional worktree placement through the RPC.
use super::*;
use std::fs;
use tokio::time::{Duration, timeout};

#[tokio::test]
async fn status_rpc_uses_live_facts_and_falls_back_after_the_last_observer_leaves() {
    let root = tempfile::tempdir().unwrap();
    let repo = root.path().join("repo");
    fs::create_dir(&repo).unwrap();
    git(&repo, &["init", "-b", "main"]);
    git(&repo, &["commit", "--allow-empty", "-m", "base"]);
    let d = SessionDispatcher::open(root.path().join("daemon"))
        .await
        .unwrap();
    let cwd = repo.to_str().unwrap();
    let created = d
        .dispatch(
            json!({"type":"workspace.create.request","requestId":"register",
            "source":{"kind":"directory","path":cwd}}),
        )
        .await;
    assert_eq!(created["type"], "workspace.create.response", "{created}");
    let mut changed = d.checkout_pipeline.subscribe();
    let owner = d.checkout_pipeline.observe();
    timeout(Duration::from_secs(10), async {
        while d.checkout_pipeline.latest(cwd).is_none() {
            changed.recv().await.unwrap();
        }
    })
    .await
    .expect("checkout facts did not become available");
    let status = |rid: &str| json!({"type":"checkout_status_request","requestId":rid,"cwd":cwd});
    let fact = d.checkout_pipeline.latest(cwd).unwrap();
    let cached = d.dispatch(status("observed")).await;
    assert_eq!(cached["type"], "checkout_status_response");
    assert_eq!(cached["payload"]["requestId"], "observed");
    assert_eq!(cached["payload"]["cwd"], cwd);
    assert_eq!(cached["payload"]["currentBranch"], fact["currentBranch"]);
    assert_eq!(cached["payload"]["currentBranch"], "main");
    assert_eq!(cached["payload"]["isGit"], true);
    assert!(cached["payload"]["error"].is_null());

    drop(owner);
    assert!(d.checkout_pipeline.latest(cwd).is_none());
    git(&repo, &["branch", "-m", "after-release"]);
    // Dropping the observation retires the pipeline snapshot. External edits
    // also need to invalidate the independent GitService status cache.
    let refresh = d
        .dispatch(json!({"type":"checkout.refresh.request","requestId":"refresh","cwd":cwd}))
        .await;
    assert_eq!(
        refresh,
        json!({"type":"checkout.refresh.response","payload":{
            "requestId":"refresh","cwd":cwd,"success":true,"error":null
        }})
    );
    let fresh = d.dispatch(status("released")).await;
    assert_eq!(fresh["type"], "checkout_status_response");
    assert_eq!(fresh["payload"]["requestId"], "released");
    assert_eq!(fresh["payload"]["cwd"], cwd);
    assert_eq!(fresh["payload"]["currentBranch"], "after-release");
    assert_eq!(fresh["payload"]["isGit"], true);
    assert!(fresh["payload"]["error"].is_null());
    assert!(d.checkout_pipeline.latest(cwd).is_none());
    d.shutdown().await;
}

#[tokio::test]
async fn worktree_names_can_be_omitted_and_new_and_existing_branches_keep_separate_placements() {
    let root = tempfile::tempdir().unwrap();
    let repo = root.path().join("repo");
    fs::create_dir(&repo).unwrap();
    git(&repo, &["init", "-b", "main"]);
    git(&repo, &["commit", "--allow-empty", "-m", "base"]);
    git(&repo, &["branch", "review"]);
    let home = root.path().join("daemon");
    let d = SessionDispatcher::open(&home).await.unwrap();
    let mut placements = Vec::new();
    for (branch, target) in [
        ("topic", json!({"mode":"branch-off","newBranch":"topic"})),
        (
            "review",
            json!({"mode":"checkout-branch","branch":"review"}),
        ),
    ] {
        let response = d
            .dispatch(json!({"type":"agent.create.request","requestId":branch,
            "idempotencyKey":branch,"config":{"provider":"pi","cwd":repo},"worktree":target}))
            .await;
        assert_eq!(response["type"], "agent.create.response", "{response}");
        let payload = &response["payload"];
        assert_eq!(payload["requestId"], branch);
        assert_eq!(payload["creation"]["phase"], "completed");
        assert!(payload["error"].is_null());
        let cwd = Path::new(payload["agent"]["cwd"].as_str().unwrap());
        assert!(cwd.starts_with(&home));
        assert_eq!(git(cwd, &["branch", "--show-current"]), branch);
        assert_eq!(git(&repo, &["branch", "--show-current"]), "main");
        let id = payload["agent"]["id"].as_str().unwrap();
        assert_eq!(d.manager().get(id).await.unwrap().phase, AgentPhase::Idle);
        placements.push((cwd.to_owned(), payload["agent"]["workspaceId"].clone()));
    }
    assert_ne!(placements[0].0, placements[1].0);
    assert_ne!(placements[0].1, placements[1].1);
    assert_eq!(d.storage().workspaces.list_active().len(), 2);
    assert_eq!(d.storage().agents.list_all().len(), 2);
    d.shutdown().await;
}
