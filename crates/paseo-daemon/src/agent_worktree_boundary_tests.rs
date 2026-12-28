//! The agent RPC uses newBranch/base. The directory layer uses branchName/baseBranch.
use super::*;
use std::process::Command;

fn git(cwd: &Path, args: &[&str]) -> String {
    let output = Command::new("/usr/bin/git")
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", cwd)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .current_dir(cwd)
        .args([
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "-c",
            "core.hooksPath=/dev/null",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "local git command failed: {args:?}"
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

#[tokio::test]
async fn branch_off_respects_the_public_branch_and_base_and_rejects_invalid_input_before_allocation()
 {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("daemon");
    let repo = root.path().join("source");
    std::fs::create_dir(&repo).unwrap();
    git(&repo, &["init", "-b", "main"]);
    git(&repo, &["commit", "--allow-empty", "-m", "base"]);
    git(&repo, &["branch", "base"]);
    let base = git(&repo, &["rev-parse", "HEAD"]);
    git(&repo, &["commit", "--allow-empty", "-m", "tip"]);
    let tip = git(&repo, &["rev-parse", "HEAD"]);
    assert_ne!(base, tip);
    let d = SessionDispatcher::open(&home).await.unwrap();
    let create = |id: &str, worktree: Value| {
        json!({"type":"agent.create.request","requestId":id,
        "idempotencyKey":id,"worktreeName":id,"worktree":worktree,"config":{"provider":"pi","cwd":repo}})
    };
    let original = git(&repo, &["worktree", "list", "--porcelain"]);
    for (key, target, code, message) in [
        (
            "invalid",
            json!({"mode":"branch-off","newBranch":"bad..branch"}),
            "INVALID_REQUEST",
            "Invalid worktree or branch specification",
        ),
        (
            "pr",
            json!({"mode":"checkout-pr","prNumber":1}),
            "UNSUPPORTED_REQUEST",
            "PR worktree checkout is not integrated yet",
        ),
    ] {
        let result = d.dispatch(create(key, target)).await;
        assert_eq!(
            result,
            json!({"type":"rpc_error","payload":{"requestId":key,
            "requestType":"agent.create.request","code":code,"error":message}})
        );
        assert!(
            d.storage()
                .creations
                .read("agent", key)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(git(&repo, &["worktree", "list", "--porcelain"]), original);
        assert!(d.storage().agents.list_all().is_empty());
        assert!(d.storage().projects.list_active().is_empty());
        assert!(d.storage().workspaces.list_active().is_empty());
        assert!(d.manager().list(true).await.is_empty());
    }
    let mut placements = Vec::new();
    for (key, target, branch, commit) in [
        (
            "isolated",
            json!({"mode":"branch-off","newBranch":"chosen","base":"base"}),
            "chosen",
            base.as_str(),
        ),
        (
            "from-head",
            json!({"mode":"branch-off","newBranch":"current"}),
            "current",
            tip.as_str(),
        ),
        (
            "existing",
            json!({"mode":"checkout-branch","branch":"base"}),
            "base",
            base.as_str(),
        ),
    ] {
        let response = d.dispatch(create(key, target)).await;
        assert_eq!(response["type"], "agent.create.response", "{key}");
        let agent = &response["payload"]["agent"];
        let cwd = Path::new(agent["cwd"].as_str().unwrap());
        assert!(cwd.starts_with(&home));
        assert_eq!(cwd.file_name().unwrap(), key);
        assert_eq!(git(cwd, &["branch", "--show-current"]), branch);
        assert_eq!(git(cwd, &["rev-parse", "HEAD"]), commit);
        assert_eq!(git(&repo, &["branch", "--show-current"]), "main");
        assert_eq!(git(&repo, &["rev-parse", "HEAD"]), tip);
        assert_eq!(response["payload"]["creation"]["phase"], "completed");
        placements.push(agent.clone());
    }
    d.shutdown().await;
    drop(d);
    let d = SessionDispatcher::open(&home).await.unwrap();
    assert_eq!(d.manager().list(true).await.len(), 3);
    for expected in placements {
        let result = d
            .dispatch(
                json!({"type":"fetch_agent_request","requestId":"check","agentId":expected["id"]}),
            )
            .await;
        let actual = &result["payload"]["agent"];
        assert_eq!(actual["cwd"], expected["cwd"]);
        assert_eq!(actual["workspaceId"], expected["workspaceId"]);
        assert_eq!(actual["status"], "idle");
    }
    d.shutdown().await;
}

#[path = "checkout_history_tests.rs"]
mod checkout_history_tests;

#[path = "directory_rollback_tests.rs"]
mod directory_rollback_tests;

#[path = "checkout_rpc_boundary_tests.rs"]
mod checkout_rpc_boundary_tests;
