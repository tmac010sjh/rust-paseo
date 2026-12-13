//! rp-3f: public workspace RPCs with real Git and isolated local bare remotes.
//! No Providers, forge APIs, model calls, production home, or production ports.
use futures_util::{SinkExt, StreamExt};
use paseo_daemon::dispatch::SessionDispatcher;
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::Arc,
    time::Duration,
};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::TcpStream,
    time::timeout,
};
use tokio_tungstenite::{client_async, tungstenite::Message};

struct Fixture {
    temp: TempDir,
    home: PathBuf,
    repo: PathBuf,
    head: String,
}
impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().join("home");
        let repo = temp.path().join("repo 空格");
        let remote = temp.path().join("origin.git");
        std::fs::create_dir(&home).unwrap();
        std::fs::create_dir(&repo).unwrap();
        git(&repo, &["init", "-b", "main"]);
        std::fs::write(repo.join("content"), "base\n").unwrap();
        git(&repo, &["add", "."]);
        git(&repo, &["commit", "-m", "base"]);
        git(&repo, &["init", "--bare", remote.to_str().unwrap()]);
        git(
            &repo,
            &["remote", "add", "origin", remote.to_str().unwrap()],
        );
        git(&repo, &["push", "origin", "main"]);
        git(&repo, &["checkout", "-b", "pr-fixture"]);
        std::fs::write(repo.join("content"), "PR head\n").unwrap();
        git(&repo, &["commit", "-am", "PR"]);
        let head = git(&repo, &["rev-parse", "HEAD"]);
        for reference in ["refs/pull/42/head", "refs/merge-requests/42/head"] {
            git(&repo, &["push", "origin", &format!("HEAD:{reference}")]);
        }
        git(&repo, &["checkout", "main"]);
        git(&repo, &["branch", "available", "main"]);
        Self {
            temp,
            home,
            repo,
            head,
        }
    }
    fn source(&self) -> Value {
        json!({"kind":"worktree", "cwd":self.repo, "checkoutSource":{"kind":"change_request", "number":42}})
    }
    fn assert_no_resources(&self, dispatcher: &SessionDispatcher) {
        assert!(dispatcher.storage().workspaces.list_all().is_empty());
        assert!(dispatcher.storage().projects.list_all().is_empty());
        assert_eq!(
            git(&self.repo, &["worktree", "list", "--porcelain"])
                .matches("worktree ")
                .count(),
            1
        );
        assert!(git(&self.repo, &["for-each-ref", "refs/paseo/"]).is_empty());
        assert!(git(&self.repo, &["for-each-ref", "refs/heads/pr-42"]).is_empty());
    }
}
fn git(cwd: &Path, args: &[&str]) -> String {
    let mut command = Command::new("/usr/bin/git");
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("GIT_") {
            command.env_remove(key);
        }
    }
    let output = command
        .current_dir(cwd)
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .env("HOME", cwd)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_AUTHOR_NAME", "Fixture")
        .env("GIT_AUTHOR_EMAIL", "fixture@example.invalid")
        .env("GIT_COMMITTER_NAME", "Fixture")
        .env("GIT_COMMITTER_EMAIL", "fixture@example.invalid")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "isolated git: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}
async fn create(dispatcher: &SessionDispatcher, source: Value, id: &str) -> Value {
    dispatcher
        .dispatch(json!({"type":"workspace.create.request", "requestId":id, "source":source}))
        .await
}
fn workspace(response: &Value) -> &Value {
    assert_eq!(response["type"], "workspace.create.response", "{response}");
    &response["payload"]["workspace"]
}
fn assert_checkout(
    f: &Fixture,
    dispatcher: &SessionDispatcher,
    response: &Value,
    expected_branch: &str,
) {
    let ws = workspace(response);
    let path = Path::new(ws["workspaceDirectory"].as_str().unwrap());
    assert!(path.starts_with(f.home.join("worktrees")));
    assert_eq!(ws["workspaceKind"], "worktree");
    assert_eq!(
        std::fs::read_to_string(path.join("content")).unwrap(),
        "PR head\n"
    );
    assert_eq!(git(path, &["rev-parse", "HEAD"]), f.head);
    assert_eq!(git(path, &["branch", "--show-current"]), expected_branch);
    let stored = dispatcher
        .storage()
        .workspaces
        .get(ws["id"].as_str().unwrap())
        .unwrap();
    assert_eq!(stored["branch"], expected_branch);
    assert_eq!(stored["cwd"], ws["workspaceDirectory"]);
    assert_eq!(stored["mainRepoRoot"], f.repo.to_str().unwrap());
    assert_eq!(stored["isPaseoOwnedWorktree"], true);
    assert!(git(&f.repo, &["for-each-ref", "refs/paseo/"]).is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_explicit_forges_legacy_precedence_and_persisted_reopen() {
    let f = Fixture::new();
    let dispatcher = SessionDispatcher::open(&f.home).await.unwrap();
    let first = create(&dispatcher, f.source(), "default").await;
    assert_checkout(&f, &dispatcher, &first, "pr-42");
    for (i, forge) in ["github", "gitlab", "gitea", "forgejo", "codeberg"]
        .into_iter()
        .enumerate()
    {
        let mut source = f.source();
        source["checkoutSource"]["forge"] = json!(forge);
        source["action"] = json!("checkout");
        let result = create(&dispatcher, source, forge).await;
        assert_checkout(&f, &dispatcher, &result, &format!("pr-42-{}", i + 1));
    }
    let legacy = create(
        &dispatcher,
        json!({"kind":"worktree", "cwd":f.repo, "githubPrNumber":42}),
        "legacy",
    )
    .await;
    assert_checkout(&f, &dispatcher, &legacy, "pr-42-6");
    let mut source = f.source();
    source["githubPrNumber"] = json!(999);
    source["refName"] = json!("topic/explicit");
    let explicit = create(&dispatcher, source, "precedence").await;
    assert_checkout(&f, &dispatcher, &explicit, "topic/explicit");
    dispatcher.shutdown().await;
    drop(dispatcher);
    let reopened = SessionDispatcher::open(&f.home).await.unwrap();
    let listed = reopened
        .dispatch(json!({"type":"fetch_workspaces_request", "requestId":"reopen"}))
        .await;
    let list = listed["payload"]["entries"].as_array().unwrap();
    assert_eq!(list.len(), 8);
    assert!(list.iter().any(|ws| ws["id"] == workspace(&first)["id"]
        && ws["workspaceDirectory"] == workspace(&first)["workspaceDirectory"]));
    assert_checkout(&f, &reopened, &first, "pr-42");
    reopened.shutdown().await;
}

#[tokio::test]
async fn json_integer_number_representations_match_node_for_modern_and_legacy_sources() {
    let f = Fixture::new();
    let dispatcher = SessionDispatcher::open(&f.home).await.unwrap();
    // serde_json preserves a floating representation for 42.0 and 4.2e1;
    // Node's integer schema accepts both as the same positive safe integer.
    for (i, text) in ["42.0", "4.2e1"].into_iter().enumerate() {
        let number: Value = serde_json::from_str(text).unwrap();
        let source = if i == 0 {
            let mut source = f.source();
            source["checkoutSource"]["number"] = number;
            source
        } else {
            json!({"kind":"worktree", "cwd":f.repo, "githubPrNumber":number})
        };
        let response = create(&dispatcher, source, text).await;
        let branch = if i == 0 { "pr-42" } else { "pr-42-1" };
        assert_checkout(&f, &dispatcher, &response, branch);
    }
    dispatcher.shutdown().await;
}

#[tokio::test]
async fn branch_off_from_pr_and_ordinary_branch_off_and_checkout_regressions() {
    let f = Fixture::new();
    let dispatcher = SessionDispatcher::open(&f.home).await.unwrap();
    let mut source = f.source();
    source["action"] = json!("branch-off");
    source["branchName"] = json!("stacked");
    source["baseBranch"] = json!("main");
    let pr = create(&dispatcher, source, "pr-branch-off").await;
    assert_checkout(&f, &dispatcher, &pr, "stacked");
    let stored = dispatcher
        .storage()
        .workspaces
        .get(workspace(&pr)["id"].as_str().unwrap())
        .unwrap();
    assert_eq!(stored["baseBranch"], "main");
    let project_id = workspace(&pr)["projectId"].clone();
    for (action, branch) in [("branch-off", "ordinary"), ("checkout", "available")] {
        let response = create(&dispatcher, json!({"kind":"worktree", "projectId":project_id, "action":action, "branchName":branch, "refName":if action == "branch-off" { "main" } else { "available" }}), action).await;
        let path = Path::new(workspace(&response)["workspaceDirectory"].as_str().unwrap());
        assert_eq!(
            std::fs::read_to_string(path.join("content")).unwrap(),
            "base\n"
        );
        assert_eq!(git(path, &["branch", "--show-current"]), branch);
    }
    dispatcher.shutdown().await;
}

#[tokio::test]
async fn malformed_or_unsupported_input_has_no_git_project_workspace_or_receipt_side_effects() {
    let f = Fixture::new();
    let dispatcher = SessionDispatcher::open(&f.home).await.unwrap();
    let mut cases = Vec::new();
    let mut missing_repo = f.source();
    missing_repo.as_object_mut().unwrap().remove("cwd");
    cases.push((missing_repo, "INVALID_REQUEST"));
    let mut invalid_project = f.source();
    invalid_project["projectId"] = json!("../escape");
    cases.push((invalid_project, "INVALID_REQUEST"));
    for number in [
        json!(0),
        json!(-1),
        json!(1.5),
        json!("42"),
        json!(null),
        json!(9_007_199_254_740_992_u64),
    ] {
        let mut source = f.source();
        source["checkoutSource"]["number"] = number;
        cases.push((source, "INVALID_REQUEST"));
    }
    for value in [
        json!(null),
        json!(false),
        json!({"kind":"branch", "number":42}),
    ] {
        let mut source = f.source();
        source["checkoutSource"] = value;
        cases.push((source, "INVALID_REQUEST"));
    }
    for (key, value, code) in [
        ("action", json!("checkout_pr"), "INVALID_REQUEST"),
        ("action", json!(false), "INVALID_REQUEST"),
        ("worktreeSlug", json!("../outside"), "INVALID_REQUEST"),
        ("worktreeSlug", json!("--help"), "INVALID_REQUEST"),
        ("worktreeSlug", json!("a/b"), "INVALID_REQUEST"),
        ("refName", json!("--upload-pack=bad"), "INVALID_REQUEST"),
        ("refName", json!("../../escape"), "INVALID_REQUEST"),
        ("githubPrNumber", json!(0), "INVALID_REQUEST"),
    ] {
        let mut source = f.source();
        source[key] = value;
        cases.push((source, code));
    }
    let mut unknown = f.source();
    unknown["checkoutSource"]["forge"] = json!("bitbucket");
    cases.push((unknown, "UNSUPPORTED_REQUEST"));
    let mut cross_project = f.source();
    cross_project["checkoutSource"]["projectPath"] = json!("../../other");
    cases.push((cross_project, "UNSUPPORTED_REQUEST"));
    let mut bad_forge = f.source();
    bad_forge["checkoutSource"]["forge"] = Value::Null;
    cases.push((bad_forge, "INVALID_REQUEST"));
    for (i, (source, code)) in cases.into_iter().enumerate() {
        let response = dispatcher.dispatch(json!({"type":"workspace.create.request", "requestId":format!("bad-{i}"), "idempotencyKey":format!("invalid-{i}"), "source":source})).await;
        assert_eq!(response["type"], "rpc_error", "{response}");
        assert_eq!(response["payload"]["code"], code, "{response}");
        f.assert_no_resources(&dispatcher);
    }
    for id in ["../escape", "/outside", "--bad/../../bad", ""] {
        let response = dispatcher.dispatch(json!({"type":"workspace.create.request", "requestId":"id", "workspaceId":id, "source":f.source()})).await;
        assert_eq!(response["payload"]["code"], "INVALID_REQUEST");
        f.assert_no_resources(&dispatcher);
    }
    assert!(!f.home.join("worktrees").exists());
    let creations = std::fs::read_dir(f.home.join("creations"))
        .map(|entries| entries.count())
        .unwrap_or(0);
    assert_eq!(creations, 0);
    dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_same_id_and_slug_conflict_while_distinct_requests_and_receipt_replays_work() {
    let f = Fixture::new();
    let dispatcher = SessionDispatcher::open(&f.home).await.unwrap();
    let request = json!({"type":"workspace.create.request", "requestId":"race", "workspaceId":"wks_0123456789abcdef", "source":f.source()});
    let (a, b) = tokio::join!(
        dispatcher.dispatch(request.clone()),
        dispatcher.dispatch(request)
    );
    assert!(
        a["type"] == "workspace.create.response" || b["type"] == "workspace.create.response",
        "{a} / {b}"
    );
    assert!(a["payload"]["code"] == "CONFLICT" || b["payload"]["code"] == "CONFLICT");
    let mut source = f.source();
    source["worktreeSlug"] = json!("fixed");
    let (a, b) = tokio::join!(
        create(&dispatcher, source.clone(), "a"),
        create(&dispatcher, source, "b")
    );
    assert!(a["payload"]["code"] == "CONFLICT" || b["payload"]["code"] == "CONFLICT");
    let mut jobs = tokio::task::JoinSet::new();
    for i in 0..4 {
        let dispatcher = Arc::clone(&dispatcher);
        let source = f.source();
        jobs.spawn(async move { create(&dispatcher, source, &format!("parallel-{i}")).await });
    }
    while let Some(result) = jobs.join_next().await {
        workspace(&result.unwrap());
    }
    let request = json!({"type":"workspace.create.request", "requestId":"replay", "idempotencyKey":"replay-key", "source":f.source()});
    let first = dispatcher.dispatch(request.clone()).await;
    let replay = dispatcher.dispatch(request).await;
    assert_eq!(workspace(&first), workspace(&replay));
    assert_eq!(dispatcher.storage().workspaces.list_all().len(), 7);
    assert_eq!(
        git(
            &f.repo,
            &["for-each-ref", "--format=%(refname)", "refs/heads/"]
        )
        .lines()
        .filter(|branch| branch.starts_with("refs/heads/pr-42"))
        .count(),
        7
    );
    dispatcher.shutdown().await;
}

#[tokio::test]
async fn failed_fetch_and_storage_commit_never_publish_or_leave_owned_worktrees() {
    let f = Fixture::new();
    let dispatcher = SessionDispatcher::open(&f.home).await.unwrap();
    let mut source = f.source();
    source["checkoutSource"]["number"] = json!(999);
    let failed = create(&dispatcher, source, "missing").await;
    assert_eq!(failed["payload"]["code"], "INTERNAL_ERROR");
    f.assert_no_resources(&dispatcher);
    // Deterministic atomic-rename failure, independent of root/permissions.
    let registry = f.home.join("projects/workspaces.json");
    std::fs::create_dir_all(&registry).unwrap();
    let failed = create(&dispatcher, f.source(), "disk-failure").await;
    assert_eq!(failed["payload"]["code"], "INTERNAL_ERROR", "{failed}");
    assert!(
        failed["payload"]["error"]
            .as_str()
            .unwrap()
            .contains("rolled back")
    );
    f.assert_no_resources(&dispatcher);
    // Rollback of an ordinary existing-branch checkout must retain that branch.
    let failed = create(
        &dispatcher,
        json!({"kind":"worktree", "cwd":f.repo, "action":"checkout", "refName":"available"}),
        "ordinary-disk-failure",
    )
    .await;
    assert_eq!(failed["payload"]["code"], "INTERNAL_ERROR");
    assert!(!git(&f.repo, &["for-each-ref", "refs/heads/available"]).is_empty());
    f.assert_no_resources(&dispatcher);
    std::fs::remove_dir(registry).unwrap();
    let success = create(&dispatcher, f.source(), "retry").await;
    assert_checkout(&f, &dispatcher, &success, "pr-42");
    dispatcher.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn symlinked_owned_root_and_malformed_project_id_cannot_write_outside_home() {
    let f = Fixture::new();
    let dispatcher = SessionDispatcher::open(&f.home).await.unwrap();
    let outside = f.temp.path().join("outside");
    std::fs::create_dir(&outside).unwrap();
    std::os::unix::fs::symlink(&outside, f.home.join("worktrees")).unwrap();
    let response = create(&dispatcher, f.source(), "escape").await;
    assert_eq!(response["payload"]["code"], "INVALID_REQUEST");
    assert_eq!(std::fs::read_dir(&outside).unwrap().count(), 0);
    f.assert_no_resources(&dispatcher);
    std::fs::remove_file(f.home.join("worktrees")).unwrap();
    dispatcher
        .storage()
        .projects
        .upsert(json!({"projectId":"../outside", "rootPath":f.repo, "archivedAt":null}))
        .await
        .unwrap();
    let response = create(&dispatcher, f.source(), "project-escape").await;
    assert_eq!(response["payload"]["code"], "INVALID_REQUEST");
    assert_eq!(std::fs::read_dir(&outside).unwrap().count(), 0);
    assert!(dispatcher.storage().workspaces.list_all().is_empty());
    dispatcher.shutdown().await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disconnected_rpc_caller_does_not_skip_workspace_persistence() {
    use std::os::unix::fs::PermissionsExt;
    let f = Fixture::new();
    let gate = f.temp.path().join("smudge-gate");
    let started = f.temp.path().join("smudge.started");
    let release = f.temp.path().join("smudge.release");
    std::fs::write(
        &gate,
        r#"#!/usr/bin/python3
import pathlib, sys, time
root = pathlib.Path(__file__).parent
(root / 'smudge.started').touch()
while not (root / 'smudge.release').exists():
    time.sleep(0.01)
sys.stdout.buffer.write(sys.stdin.buffer.read())
"#,
    )
    .unwrap();
    std::fs::set_permissions(&gate, std::fs::Permissions::from_mode(0o700)).unwrap();
    git(&f.repo, &["config", "filter.gate.required", "true"]);
    git(
        &f.repo,
        &["config", "filter.gate.smudge", gate.to_str().unwrap()],
    );
    std::fs::write(f.repo.join(".git/info/attributes"), "content filter=gate\n").unwrap();
    let dispatcher = SessionDispatcher::open(&f.home).await.unwrap();
    let other = dispatcher.clone();
    let source = f.source();
    let task = tokio::spawn(async move { create(&other, source, "disconnect").await });
    timeout(Duration::from_secs(10), async {
        while !started.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    task.abort();
    std::fs::write(release, "").unwrap();
    let record = timeout(Duration::from_secs(10), async {
        loop {
            if let Some(record) = dispatcher
                .storage()
                .workspaces
                .list_all()
                .into_iter()
                .next()
            {
                break record;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let path = Path::new(record["cwd"].as_str().unwrap());
    assert_eq!(git(path, &["rev-parse", "HEAD"]), f.head);
    assert_eq!(
        std::fs::read_to_string(path.join("content")).unwrap(),
        "PR head\n"
    );
    dispatcher.shutdown().await;
    drop(dispatcher);
    let reopened = SessionDispatcher::open(&f.home).await.unwrap();
    assert_eq!(reopened.storage().workspaces.list_all().len(), 1);
    assert_eq!(
        reopened
            .storage()
            .workspaces
            .get(record["workspaceId"].as_str().unwrap())
            .unwrap()["cwd"],
        record["cwd"]
    );
    reopened.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_isolated_daemon_websocket_rpc_fetches_pr_and_reopens_persistence() {
    let f = Fixture::new();
    std::fs::write(
        f.home.join("config.json"),
        json!({"daemon":{"relay":{"enabled":false}}}).to_string(),
    )
    .unwrap();
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_paseo-daemon"))
        .arg("--home")
        .arg(&f.home)
        .args(["--listen", "127.0.0.1:0", "--worker-threads", "2"])
        .env("HOME", &f.home)
        .env("XDG_CONFIG_HOME", &f.home)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
    let ready: Value = serde_json::from_str(
        &timeout(Duration::from_secs(15), output.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let address = ready["address"].as_str().unwrap();
    assert!(address.starts_with("127.0.0.1:"));
    assert!(!address.ends_with(":6767"));
    let token = std::fs::read_to_string(f.home.join("local-credential")).unwrap();
    let stream = TcpStream::connect(address).await.unwrap();
    let (mut socket, _) = client_async(format!("ws://{address}"), stream)
        .await
        .unwrap();
    socket.send(Message::text(json!({"type":"hello", "clientId":"pr-checkout-e2e", "clientType":"cli", "protocolVersion":1, "auth":{"kind":"localCredential", "token":token.trim()}}).to_string())).await.unwrap();
    // Exactly the workspace.create request shape used by the existing CLI.
    socket.send(Message::text(json!({"type":"session", "message":{"type":"workspace.create.request", "requestId":"real-pr", "source":f.source()}}).to_string())).await.unwrap();
    let response = timeout(Duration::from_secs(15), async {
        loop {
            let frame = socket.next().await.unwrap().unwrap();
            let value: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
            if value["message"]["payload"]["requestId"] == "real-pr" {
                break value["message"].clone();
            }
        }
    })
    .await
    .unwrap();
    let ws = workspace(&response).clone();
    let path = Path::new(ws["workspaceDirectory"].as_str().unwrap());
    assert_eq!(git(path, &["rev-parse", "HEAD"]), f.head);
    assert_eq!(
        std::fs::read_to_string(path.join("content")).unwrap(),
        "PR head\n"
    );
    socket.close(None).await.unwrap();
    assert!(
        tokio::process::Command::new("/bin/kill")
            .arg("-TERM")
            .arg(child.id().unwrap().to_string())
            .status()
            .await
            .unwrap()
            .success()
    );
    assert!(
        timeout(Duration::from_secs(15), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    let reopened = SessionDispatcher::open(&f.home).await.unwrap();
    assert_checkout(&f, &reopened, &response, "pr-42");
    reopened.shutdown().await;
}
