//! A checkout request must be correlated even when Git cannot use the saved base.
use super::*;
use std::{fs, path::PathBuf};
use tokio::time::{Duration, timeout};

async fn history(d: &SessionDispatcher, cwd: &str, id: &str) -> Value {
    let request = json!({"type":"checkout.commits.list.request","cwd":cwd,"requestId":id});
    let response = timeout(Duration::from_secs(10), d.dispatch(request))
        .await
        .expect("history read held the Git permit");
    assert_eq!(response["type"], "checkout.commits.list.response");
    let p = &response["payload"];
    assert_eq!(p["requestId"], id);
    assert_eq!(p["cwd"], cwd);
    p.clone()
}

#[tokio::test]
async fn invalid_directories_return_empty_correlated_results_and_do_not_launch_git() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let before = d.git_execution.service().metrics().git_commands;
    for cwd in ["", "bad\0path", &"x".repeat(4097)] {
        let p = history(&d, cwd, "invalid").await;
        assert_eq!(
            p["error"],
            json!({"code":"NOT_ALLOWED","message":"Invalid checkout directory"})
        );
        assert_eq!(p["commits"], json!([]));
        assert!(p["baseRef"].is_null());
    }
    assert_eq!(d.git_execution.service().metrics().git_commands, before);
    let missing = format!("~/{}", uuid::Uuid::new_v4());
    let p = history(&d, &missing, "missing").await;
    assert_eq!(p["commits"], json!([]));
    assert!(p["error"].is_null());
    d.shutdown().await;
}

#[tokio::test]
async fn worktree_metadata_is_optional_but_an_explicit_missing_branch_never_returns_partial_history()
 {
    let root = tempfile::tempdir().unwrap();
    let repo = root.path();
    git(repo, &["init", "-b", "main"]);
    git(repo, &["commit", "--allow-empty", "-m", "initial"]);
    let initial = git(repo, &["rev-parse", "HEAD"]);
    git(repo, &["tag", "start"]);
    git(repo, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
    git(repo, &["commit", "--allow-empty", "-m", "next"]);
    let next = git(repo, &["rev-parse", "HEAD"]);
    let work = repo.join("feature");
    let cwd = work.to_str().unwrap();
    git(repo, &["worktree", "add", "-b", "feature", cwd]);
    fs::write(work.join("blob"), [0, 1, 2]).unwrap();
    git(&work, &["add", "blob"]);
    git(&work, &["commit", "-m", "feature"]);
    let head = git(&work, &["rev-parse", "HEAD"]);
    let admin = PathBuf::from(git(&work, &["rev-parse", "--absolute-git-dir"])).join("paseo");
    fs::create_dir(&admin).unwrap();
    let path = admin.join("worktree.json");
    let d = SessionDispatcher::open(repo.join("daemon")).await.unwrap();
    for body in [
        None,
        Some(" "),
        Some("{"),
        Some("{}"),
        Some(r#"{"version":3,"baseRefName":"bad"}"#),
    ] {
        if let Some(body) = body {
            fs::write(&path, body).unwrap();
        }
        let p = history(&d, cwd, "fallback").await;
        assert!(p["error"].is_null());
        assert_eq!(p["baseRef"], "main");
        assert_eq!(p["commits"][0]["sha"], head);
        assert_eq!(p["commits"][1]["sha"], next);
        assert_eq!(p["commits"][1]["isOnBase"], true);
        assert_eq!(
            p["commits"][0]["files"],
            json!([{"path":"blob","status":"added","additions":0.0,"deletions":0.0}])
        );
    }
    let save = |name: &str| {
        fs::write(
            &path,
            json!({"version":2,"baseRefName":"main","baseRef":name}).to_string(),
        )
        .unwrap()
    };
    for missing in ["refs/heads/gone", "refs/remotes/origin/gone"] {
        save(missing);
        let p = history(&d, cwd, "removed").await;
        assert_eq!(
            p["error"],
            json!({"code":"UNKNOWN","message":format!("Base ref not found: {missing}")})
        );
        assert!(p["baseRef"].is_null());
        assert_eq!(p["commits"], json!([]));
    }
    for name in [
        "refs/tags/start",
        initial.as_str(),
        "refs/remotes/origin/main",
        "origin/main",
        "refs/heads/main",
        "refs/tags/gone",
    ] {
        save(name);
        let p = history(&d, cwd, "fixed").await;
        let base = match name {
            "origin/main" | "refs/tags/gone" => "main",
            other => other,
        };
        assert_eq!(p["baseRef"], base);
        assert!(p["error"].is_null());
        let rows = p["commits"].as_array().unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0]["isOnBase"], false);
        assert_eq!(
            rows[1]["isOnBase"],
            matches!(base, "main" | "refs/heads/main")
        );
        assert_eq!(rows[2]["isOnBase"], true);
        assert_eq!(rows[2]["sha"], initial);
        assert_eq!(rows[2]["isOnRemote"], true);
        assert_eq!(rows[1]["isOnRemote"], false);
    }
    assert_eq!(git(&work, &["rev-parse", "HEAD"]), head);
    d.shutdown().await;
}

#[tokio::test]
async fn detached_head_uses_only_a_valid_rebase_name_and_leaves_head_detached() {
    let root = tempfile::tempdir().unwrap();
    let repo = root.path();
    let cwd = repo.to_str().unwrap();
    git(repo, &["init", "-b", "main"]);
    git(repo, &["commit", "--allow-empty", "-m", "initial"]);
    git(repo, &["switch", "--detach"]);
    let d = SessionDispatcher::open(repo.join("daemon")).await.unwrap();
    let name = repo.join(".git/rebase-apply/head-name");
    fs::create_dir_all(&name).unwrap();
    let invalid = history(&d, cwd, "invalid").await;
    assert!(invalid["error"].is_null());
    assert_eq!(invalid["commits"], json!([]));
    fs::remove_dir(&name).unwrap();
    fs::write(&name, vec![b'x'; 65537]).unwrap();
    assert_eq!(history(&d, cwd, "oversize").await["commits"], json!([]));
    fs::write(&name, "refs/heads/topic\n").unwrap();
    let recovered = history(&d, cwd, "recover").await;
    assert_eq!(recovered["baseRef"], "main");
    assert_eq!(recovered["commits"][0]["subject"], "initial");
    assert_eq!(recovered["commits"][0]["isOnBase"], true);
    assert_eq!(git(repo, &["branch", "--show-current"]), "");
    d.shutdown().await;
}
