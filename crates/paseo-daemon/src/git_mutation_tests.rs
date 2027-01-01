use super::*;
use crate::git_execution::DiffSpec;
use paseo_git::{GitService, GitServiceOptions};
use std::{os::unix::fs::PermissionsExt, path::Path, time::Duration};
use tokio::{process::Command, time::timeout};

const WAIT: Duration = Duration::from_secs(12);
async fn git(cwd: &Path, args: &[&str]) -> Vec<u8> {
    let output = Command::new("/usr/bin/git")
        .current_dir(cwd)
        .args([
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
        ])
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "fixture Git command failed: {args:?}"
    );
    output.stdout
}
async fn repository(path: &Path) {
    git(path, &["init", "-q", "--initial-branch=main"]).await;
    tokio::fs::write(path.join("file"), "base\n").await.unwrap();
    git(path, &["add", "."]).await;
    git(path, &["commit", "-qm", "base"]).await;
}
async fn execution(program: Option<PathBuf>) -> GitExecution {
    let git = tokio::task::spawn_blocking(|| {
        GitService::new(GitServiceOptions {
            cache_ttl: Duration::from_secs(600),
            error_ttl: Duration::from_secs(600),
            ..Default::default()
        })
        .unwrap()
    })
    .await
    .unwrap();
    program.map_or_else(
        || GitExecution::new(git.clone()),
        |p| GitExecution::with_program(git.clone(), p),
    )
}
async fn call(execution: &GitExecution, cwd: &Path, branch: Option<&str>) -> Value {
    let mut request = json!({"type":"checkout.refresh.request","cwd":cwd,"requestId":"mutation"});
    if let Some(branch) = branch {
        request["type"] = "checkout.rename_branch.request".into();
        request["branch"] = branch.into();
    }
    let response = timeout(WAIT, route(execution, &request))
        .await
        .unwrap()
        .unwrap();
    serde_json::from_value::<paseo_protocol::DaemonSessionMessage>(response.clone()).unwrap();
    response["payload"].clone()
}
async fn until(mut condition: impl AsyncFnMut() -> bool) {
    timeout(WAIT, async {
        while !condition().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}
async fn wrapper(control: &Path, source: String) -> PathBuf {
    let program = control.join("git-wrapper");
    tokio::fs::write(&program, source).await.unwrap();
    tokio::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700))
        .await
        .unwrap();
    program
}
fn diff() -> DiffSpec {
    DiffSpec::Checkout {
        mode: "uncommitted".into(),
        base_ref: None,
        ignore_whitespace: false,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mutations_recover_from_cached_non_repository_after_git_init() {
    let execution = execution(None).await;
    for branch in [None, Some("initialized")] {
        let root = tempfile::tempdir().unwrap();
        // Keep a failed path resolution alive for 600 seconds. A mutation must
        // discover the new repository without waiting for error_ttl to expire.
        assert!(matches!(
            execution.service().probe(root.path()).await,
            Err(GitError::NotWorkingTree(_))
        ));
        repository(root.path()).await;
        assert!(execution.service().probe(root.path()).await.is_err());
        let response = call(&execution, root.path(), branch).await;
        assert_eq!(response["success"], true, "{response}");
        assert_eq!(
            execution
                .service()
                .status(root.path())
                .await
                .unwrap()
                .branch
                .as_deref(),
            Some(branch.unwrap_or("main"))
        );
    }
    execution.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rename_invalidates_long_lived_caches_in_every_linked_worktree() {
    let root = tempfile::tempdir().unwrap();
    repository(root.path()).await;
    let linked = root.path().join("linked");
    git(
        root.path(),
        &["worktree", "add", "-qb", "side", linked.to_str().unwrap()],
    )
    .await;
    let execution = execution(None).await;
    let service = execution.service();
    for cwd in [root.path(), linked.as_path()] {
        service.status(cwd).await.unwrap();
        service.branches(cwd).await.unwrap();
        service.list_worktrees(cwd).await.unwrap();
        execution
            .read(
                cwd.to_str().unwrap(),
                DiffSpec::Checkout {
                    mode: "base".into(),
                    base_ref: Some("main".into()),
                    ignore_whitespace: false,
                },
            )
            .await
            .unwrap();
    }
    let head = git(root.path(), &["rev-parse", "HEAD"]).await;
    let index = tokio::fs::read(root.path().join(".git/index"))
        .await
        .unwrap();
    let response = call(&execution, root.path(), Some("topic/renamed")).await;
    assert_eq!(response["success"], true, "{response}");
    assert_eq!(response["currentBranch"], "topic/renamed");
    for cwd in [root.path(), linked.as_path()] {
        assert_eq!(
            service.status(cwd).await.unwrap().branch.as_deref(),
            Some(if cwd == root.path() {
                "topic/renamed"
            } else {
                "side"
            })
        );
        let branches = service.branches(cwd).await.unwrap();
        assert!(branches.iter().any(|b| b.name == "topic/renamed"));
        assert!(!branches.iter().any(|b| b.name == "main"));
        let trees = service.list_worktrees(cwd).await.unwrap();
        assert_eq!(
            trees
                .iter()
                .find(|t| t.path == root.path())
                .unwrap()
                .branch
                .as_deref(),
            Some("refs/heads/topic/renamed")
        );
        assert_eq!(
            execution
                .read(
                    cwd.to_str().unwrap(),
                    DiffSpec::Checkout {
                        mode: "base".into(),
                        base_ref: Some("main".into()),
                        ignore_whitespace: false,
                    }
                )
                .await,
            Err(DiffError::RefNotFound)
        );
    }
    assert_eq!(git(root.path(), &["rev-parse", "HEAD"]).await, head);
    assert_eq!(
        tokio::fs::read(root.path().join(".git/index"))
            .await
            .unwrap(),
        index
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partially_successful_rename_still_invalidates_caches_before_error_response() {
    let root = tempfile::tempdir().unwrap();
    let linked = tempfile::tempdir().unwrap();
    repository(root.path()).await;
    git(
        root.path(),
        &[
            "worktree",
            "add",
            "-qb",
            "side",
            linked.path().to_str().unwrap(),
        ],
    )
    .await;
    let control = tempfile::tempdir().unwrap();
    let program = wrapper(
        control.path(),
        r#"#!/usr/bin/python3
import subprocess, sys
out = subprocess.run(['/usr/bin/git', *sys.argv[1:]], capture_output=True)
sys.stdout.buffer.write(out.stdout)
sys.stderr.buffer.write(out.stderr)
# Simulate a late error after Git has already changed the branch.
sys.exit(1 if 'branch' in sys.argv and '-m' in sys.argv else out.returncode)
"#
        .to_owned(),
    )
    .await;
    let execution = execution(Some(program)).await;
    let base = DiffSpec::Checkout {
        mode: "base".into(),
        base_ref: Some("main".into()),
        ignore_whitespace: false,
    };
    for cwd in [root.path(), linked.path()] {
        execution.service().status(cwd).await.unwrap();
        execution.service().branches(cwd).await.unwrap();
        execution.service().list_worktrees(cwd).await.unwrap();
        execution
            .read(cwd.to_str().unwrap(), base.clone())
            .await
            .unwrap();
    }
    let response = call(&execution, root.path(), Some("late-error")).await;
    assert_eq!(response["success"], false);
    assert_eq!(response["currentBranch"], Value::Null);
    assert_eq!(response["error"]["message"], "Git operation failed");
    for cwd in [root.path(), linked.path()] {
        assert_eq!(
            execution
                .service()
                .status(cwd)
                .await
                .unwrap()
                .branch
                .as_deref(),
            Some(if cwd == root.path() {
                "late-error"
            } else {
                "side"
            })
        );
        let branches = execution.service().branches(cwd).await.unwrap();
        assert!(branches.iter().any(|b| b.name == "late-error"));
        assert!(!branches.iter().any(|b| b.name == "main"));
        let trees = execution.service().list_worktrees(cwd).await.unwrap();
        assert_eq!(
            trees
                .iter()
                .find(|t| t.path == root.path())
                .unwrap()
                .branch
                .as_deref(),
            Some("refs/heads/late-error")
        );
        assert_eq!(
            execution.read(cwd.to_str().unwrap(), base.clone()).await,
            Err(DiffError::RefNotFound)
        );
    }
    execution.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refresh_detaches_old_diff_flight_and_never_recaches_its_result() {
    let root = tempfile::tempdir().unwrap();
    repository(root.path()).await;
    let control = tempfile::tempdir().unwrap();
    let started = control.path().join("started");
    let gate = control.path().join("release");
    let program = wrapper(
        control.path(),
        format!(
            r#"#!/usr/bin/python3
import os, subprocess, sys, time
out = subprocess.run(['/usr/bin/git', *sys.argv[1:]], capture_output=True)
if 'diff' in sys.argv:
    try:
        with open({started:?}, 'x') as f: f.write(str(os.getpid()))
        while not os.path.exists({gate:?}): time.sleep(0.01)
    except FileExistsError: pass
sys.stdout.buffer.write(out.stdout)
sys.stderr.buffer.write(out.stderr)
sys.exit(out.returncode)
"#
        ),
    )
    .await;
    let execution = execution(Some(program)).await;
    assert!(
        !execution
            .service()
            .status(root.path())
            .await
            .unwrap()
            .is_dirty()
    );
    tokio::fs::write(root.path().join("file"), "old\n")
        .await
        .unwrap();
    let old = {
        let execution = execution.clone();
        let cwd = root.path().to_str().unwrap().to_owned();
        tokio::spawn(async move { execution.read(&cwd, diff()).await.unwrap() })
    };
    until(async || tokio::fs::try_exists(&started).await.unwrap()).await;
    let old_flight = execution.diff_flight(root.path(), diff()).unwrap();
    tokio::fs::write(root.path().join("file"), "new\n")
        .await
        .unwrap();
    assert_eq!(call(&execution, root.path(), None).await["success"], true);
    assert!(execution.diff_flight(root.path(), diff()).is_none());
    assert!(
        execution
            .service()
            .status(root.path())
            .await
            .unwrap()
            .is_dirty()
    );
    let new = timeout(WAIT, execution.read(root.path().to_str().unwrap(), diff()))
        .await
        .unwrap()
        .unwrap();
    let new_flight = execution.diff_flight(root.path(), diff()).unwrap();
    assert!(!old_flight.same_channel(&new_flight));
    tokio::fs::write(&gate, "release").await.unwrap();
    let old = timeout(WAIT, old).await.unwrap().unwrap();
    assert_ne!(old, new);
    // Inspect the stored flight directly: a read here could legitimately reload
    // after the 250ms TTL when the old subprocess or test task is descheduled.
    let cached = execution.diff_flight(root.path(), diff()).unwrap();
    assert!(cached.same_channel(&new_flight));
    {
        let state = cached.borrow();
        let (_, result) = state.as_ref().unwrap();
        assert!(Arc::ptr_eq(result.as_ref().unwrap(), &new));
    }
    assert_eq!(
        execution.metrics().2,
        2,
        "refresh must remove the old flight without recaching it"
    );
    let pid = tokio::fs::read_to_string(&started).await.unwrap();
    assert!(
        !tokio::fs::try_exists(format!("/proc/{}", pid.trim()))
            .await
            .unwrap()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_owner_keeps_queue_and_waiters_leave_other_repositories_free() {
    let root = tempfile::tempdir().unwrap();
    let peer = tempfile::tempdir().unwrap();
    let linked = tempfile::tempdir().unwrap();
    repository(root.path()).await;
    repository(peer.path()).await;
    git(
        root.path(),
        &[
            "worktree",
            "add",
            "-qb",
            "side",
            linked.path().to_str().unwrap(),
        ],
    )
    .await;
    let control = tempfile::tempdir().unwrap();
    let started = control.path().join("started");
    let gate = control.path().join("release");
    let program = wrapper(
        control.path(),
        format!(
            r#"#!/usr/bin/python3
import os, sys, time
if 'branch' in sys.argv and os.getcwd() == {cwd:?}:
    try:
        with open({started:?}, 'x') as f: f.write(str(os.getpid()))
        while not os.path.exists({gate:?}): time.sleep(0.01)
    except FileExistsError: pass
os.execv('/usr/bin/git', ['git', *sys.argv[1:]])
"#,
            cwd = root.path()
        ),
    )
    .await;
    let execution = execution(Some(program)).await;
    let owner = {
        let e = execution.clone();
        let cwd = root.path().to_owned();
        tokio::spawn(async move { call(&e, &cwd, Some("after-disconnect")).await })
    };
    until(async || tokio::fs::try_exists(&started).await.unwrap()).await;
    owner.abort();
    let _ = owner.await;
    let mut waiters = Vec::new();
    for index in 0..4 {
        let e = execution.clone();
        // Both paths share common_dir. A queue keyed by worktree root would
        // let linked refreshes overtake the still-blocked rename.
        let cwd = if index % 2 == 0 {
            root.path()
        } else {
            linked.path()
        }
        .to_owned();
        waiters.push(tokio::spawn(async move { call(&e, &cwd, None).await }));
    }
    until(async || execution.mutations().admission.available_permits() == 59).await;
    let peer_result = timeout(
        Duration::from_secs(4),
        call(&execution, peer.path(), Some("peer-free")),
    )
    .await
    .unwrap();
    assert_eq!(
        peer_result["success"], true,
        "same-repo waiters must not hold global execution slots"
    );
    let draining = {
        let e = execution.clone();
        tokio::spawn(async move { e.shutdown().await })
    };
    until(async || *execution.mutations().closed.lock().unwrap()).await;
    assert!(!draining.is_finished());
    let rejected = call(&execution, peer.path(), Some("must-not-run")).await;
    assert_eq!(rejected["success"], false);
    tokio::fs::write(&gate, "go").await.unwrap();
    for waiter in waiters {
        assert_eq!(
            timeout(WAIT, waiter).await.unwrap().unwrap()["success"],
            true
        );
    }
    timeout(WAIT, draining).await.unwrap().unwrap();
    assert_eq!(
        git(root.path(), &["branch", "--show-current"]).await,
        b"after-disconnect\n"
    );
    assert_eq!(execution.mutations().admission.available_permits(), 64);
    let pid = tokio::fs::read_to_string(&started).await.unwrap();
    assert!(
        !tokio::fs::try_exists(format!("/proc/{}", pid.trim()))
            .await
            .unwrap()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admission_limit_rejects_without_starting_more_owners() {
    let execution = execution(None).await;
    let permits: Vec<_> = (0..64)
        .map(|_| execution.mutations().admit().unwrap())
        .collect();
    let response = call(
        &execution,
        Path::new("/unused-isolated-fixture"),
        Some("unused"),
    )
    .await;
    assert_eq!(response["success"], false);
    assert_eq!(
        response["error"]["message"],
        "Git service is busy or closing"
    );
    drop(permits);
    execution.shutdown().await;
}

async fn local_request(execution: &GitExecution, root: &Path, mut request: Value) -> Value {
    request["cwd"] = json!(root);
    request["requestId"] = json!("local");
    let response = timeout(WAIT, route(execution, &request))
        .await
        .unwrap()
        .unwrap();
    serde_json::from_value::<paseo_protocol::DaemonSessionMessage>(response.clone()).unwrap();
    assert_eq!(response["payload"]["cwd"], request["cwd"]);
    assert_eq!(response["payload"]["requestId"], "local");
    response["payload"].clone()
}

#[tokio::test]
async fn local_writes_reject_unsafe_inputs_before_changing_index_or_head() {
    let root = tempfile::tempdir().unwrap();
    let cwd = root.path();
    repository(cwd).await;
    let exec = execution(None).await;
    let original = git(cwd, &["rev-parse", "HEAD"]).await;
    for name in [
        "--detach", "@{-1}", "HEAD", "HEAD~1", "main:foo", "--force", "",
    ] {
        for input in [
            json!({"type":"checkout_switch_branch_request","branch":name}),
            json!({"type":"checkout_merge_from_base_request","baseRef":name}),
        ] {
            let response = local_request(&exec, cwd, input).await;
            assert_eq!(response["success"], false, "{response}");
            assert!(response.get("source").is_none());
        }
    }
    tokio::fs::write(cwd.join("file"), "changed\n")
        .await
        .unwrap();
    for input in [
        json!({"type":"checkout_commit_request","message":" \u{feff} "}),
        json!({"type":"checkout_commit_request","message":"x\0y"}),
        json!({"type":"checkout_commit_request"}),
        json!({"type":"stash_pop_request","stashIndex":-1}),
    ] {
        assert_eq!(local_request(&exec, cwd, input).await["success"], false);
    }
    assert_eq!(git(cwd, &["diff", "--cached"]).await, b"");
    assert_eq!(git(cwd, &["rev-parse", "HEAD"]).await, original);
    assert_eq!(
        git(cwd, &["symbolic-ref", "HEAD"]).await,
        b"refs/heads/main\n"
    );
    assert_eq!(
        tokio::fs::read(cwd.join("file")).await.unwrap(),
        b"changed\n"
    );
    exec.shutdown().await;
}

#[tokio::test]
async fn merge_refuses_to_abort_an_existing_unresolved_merge() {
    let root = tempfile::tempdir().unwrap();
    let cwd = root.path();
    repository(cwd).await;
    // Git checks the committer before attempting a non-fast-forward merge.
    git(cwd, &["config", "user.name", "Fixture"]).await;
    git(cwd, &["config", "user.email", "fixture@example.invalid"]).await;
    git(cwd, &["switch", "-qc", "topic"]).await;
    tokio::fs::write(cwd.join("file"), "topic\n").await.unwrap();
    git(cwd, &["commit", "-qam", "topic"]).await;
    git(cwd, &["switch", "-q", "main"]).await;
    tokio::fs::write(cwd.join("file"), "main\n").await.unwrap();
    git(cwd, &["commit", "-qam", "main"]).await;
    let exec = execution(None).await;
    let request = json!({"type":"checkout_merge_from_base_request","baseRef":"topic","requireCleanTarget":false});
    let first = local_request(&exec, cwd, request.clone()).await;
    assert_eq!(first["error"]["code"], "MERGE_CONFLICT", "{first}");
    assert!(!cwd.join(".git/MERGE_HEAD").exists());
    assert!(git(cwd, &["status", "--porcelain"]).await.is_empty());
    let status = Command::new("/usr/bin/git")
        .current_dir(cwd)
        .args([
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "merge",
            "topic",
        ])
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .await
        .unwrap();
    assert!(!status.status.success());
    let index = git(cwd, &["ls-files", "-u"]).await;
    assert!(!index.is_empty());
    let head = git(cwd, &["rev-parse", "MERGE_HEAD"]).await;
    let second = local_request(&exec, cwd, request).await;
    assert_eq!(second["success"], false);
    assert_eq!(git(cwd, &["ls-files", "-u"]).await, index);
    assert_eq!(git(cwd, &["rev-parse", "MERGE_HEAD"]).await, head);
    exec.shutdown().await;
}
