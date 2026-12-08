use futures_util::{SinkExt, StreamExt};
use paseo_daemon::dispatch::SessionDispatcher;
use paseo_daemon::{
    auth::LocalCredential,
    git_execution::{DiffError, DiffSpec, GitExecution},
    server::{SessionServer, SessionServerConfig},
};
use paseo_git::GitService;
use paseo_protocol::DaemonSessionMessage;
use serde_json::{Value, json};
use std::path::Path;
use std::{sync::Arc, time::Duration};
use tokio::net::TcpStream;
use tokio::{process::Command, time::timeout};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

async fn call(dispatcher: &SessionDispatcher, request: Value) -> Value {
    let value = timeout(Duration::from_secs(10), dispatcher.dispatch(request))
        .await
        .unwrap();
    assert_ne!(value["type"], "rpc_error", "{value}");
    serde_json::from_value::<DaemonSessionMessage>(value.clone()).unwrap();
    value
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_git_routes_resolve_subdirectories_and_concurrent_requests() {
    let home = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    assert!(
        Command::new("/usr/bin/git")
            .args(["init", "--initial-branch=main"])
            .arg(repo.path())
            .output()
            .await
            .unwrap()
            .status
            .success()
    );
    tokio::fs::create_dir(repo.path().join("sub"))
        .await
        .unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for n in 0..32 {
        let dispatcher = Arc::clone(&dispatcher);
        let cwd = repo.path().join("sub");
        tasks.spawn(async move {
            let response=call(&dispatcher,json!({"type":"checkout_status_request","requestId":format!("status-{n}"),"cwd":cwd})).await;
            assert_eq!(response["payload"]["isGit"],true);
            assert_eq!(response["payload"]["currentBranch"],"main");
            assert_eq!(response["payload"]["isDirty"],false);
        });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
    tokio::fs::write(repo.path().join("file"), "untracked\n")
        .await
        .unwrap();
    // Fresh dispatcher has no pre-edit Git cache.
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let status = call(
        &dispatcher,
        json!({"type":"checkout_status_request","requestId":"dirty","cwd":repo.path()}),
    )
    .await;
    assert_eq!(status["payload"]["isDirty"], true);
    let trees=call(&dispatcher,json!({"type":"checkout.worktrees.list.request","requestId":"trees","cwd":repo.path().join("sub")})).await;
    assert_eq!(trees["payload"]["worktrees"][0]["containsCwd"], true);
    assert_eq!(trees["payload"]["worktrees"][0]["branchName"], "main");
    call(
        &dispatcher,
        json!({"type":"branch_suggestions_request","requestId":"branches","cwd":repo.path()}),
    )
    .await;
    let non_git = call(
        &dispatcher,
        json!({"type":"checkout_status_request","requestId":"plain","cwd":home.path()}),
    )
    .await;
    assert_eq!(non_git["payload"]["isGit"], false);
}

async fn git(repo: &Path, args: &[&str]) -> Vec<u8> {
    let result = Command::new("/usr/bin/git")
        .args([
            "--no-optional-locks",
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
        ])
        .args(args)
        .current_dir(repo)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .await
        .unwrap();
    assert!(result.status.success(), "Git fixture failed: {:?}", args);
    result.stdout
}

async fn diff_repo() -> tempfile::TempDir {
    let repo = tempfile::tempdir().unwrap();
    git(repo.path(), &["init", "--initial-branch=main"]).await;
    tokio::fs::write(repo.path().join("text.txt"), "one\ntwo\n")
        .await
        .unwrap();
    tokio::fs::write(repo.path().join("binary.bin"), [0, 1, 255])
        .await
        .unwrap();
    tokio::fs::write(repo.path().join("space name.txt"), "same\n")
        .await
        .unwrap();
    git(repo.path(), &["add", "."]).await;
    git(repo.path(), &["commit", "-qm", "seed"]).await;
    tokio::fs::write(repo.path().join("text.txt"), "one\nsecond\n")
        .await
        .unwrap();
    git(repo.path(), &["commit", "-qam", "second"]).await;
    repo
}

async fn fingerprint(repo: &Path) -> Vec<Vec<u8>> {
    vec![
        git(repo, &["rev-parse", "HEAD"]).await,
        tokio::fs::read(repo.join(".git/index")).await.unwrap(),
        git(repo, &["status", "--porcelain=v2", "-z"]).await,
        git(repo, &["diff", "--binary", "HEAD"]).await,
    ]
}
fn checkout(cwd: &Path, mode: &str) -> Value {
    json!({"type":"checkout.diff.get.request","cwd":cwd,"requestId":"diff","compare":{"mode":mode,"baseRef":"HEAD~1"}})
}
fn file<'a>(response: &'a Value, path: &str) -> &'a Value {
    response["payload"]["files"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["path"] == path)
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn patches_cover_index_worktree_revisions_binary_untracked_empty_and_errors() {
    let home = tempfile::tempdir().unwrap();
    let repo = diff_repo().await;
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let empty = call(&dispatcher, checkout(repo.path(), "uncommitted")).await;
    assert_eq!(empty["payload"]["files"], json!([]));
    assert!(empty["payload"]["error"].is_null());
    let legacy = call(
        &dispatcher,
        json!({"type":"subscribe_checkout_diff_request","subscriptionId":"legacy-test","cwd":repo.path(),"requestId":"legacy-diff","compare":{"mode":"uncommitted"}}),
    )
    .await;
    assert_eq!(legacy["type"], "subscribe_checkout_diff_response");
    assert_eq!(legacy["payload"]["subscriptionId"], "legacy-test");
    assert_eq!(legacy["payload"]["files"], json!([]));
    assert!(legacy["payload"]["error"].is_null());
    tokio::fs::write(repo.path().join("text.txt"), "one\nindexed\n")
        .await
        .unwrap();
    git(repo.path(), &["add", "text.txt"]).await;
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let staged = call(&dispatcher, checkout(repo.path(), "uncommitted")).await;
    assert_eq!(
        file(&staged, "text.txt")["hunks"][0]["lines"][3]["content"],
        "indexed"
    );
    tokio::fs::write(repo.path().join("text.txt"), "one\nworking\n")
        .await
        .unwrap();
    tokio::fs::write(repo.path().join("binary.bin"), [0, 2, 254])
        .await
        .unwrap();
    tokio::fs::write(repo.path().join("space name.txt"), "changed\n")
        .await
        .unwrap();
    tokio::fs::write(repo.path().join("untracked.txt"), "new\n")
        .await
        .unwrap();
    tokio::fs::write(repo.path().join("quoted\t雪.txt"), "unicode\n")
        .await
        .unwrap();
    tokio::fs::write(repo.path().join("invalid-utf8.txt"), [255, 254, b'\n'])
        .await
        .unwrap();
    let before = fingerprint(repo.path()).await;
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let worktree = call(&dispatcher, checkout(repo.path(), "uncommitted")).await;
    assert_eq!(
        file(&worktree, "text.txt")["hunks"][0]["lines"][3]["content"],
        "working"
    );
    assert_eq!(file(&worktree, "binary.bin")["status"], "binary");
    assert_eq!(file(&worktree, "binary.bin")["hunks"], json!([]));
    assert_eq!(file(&worktree, "invalid-utf8.txt")["status"], "binary");
    assert_eq!(file(&worktree, "untracked.txt")["isNew"], true);
    assert_eq!(file(&worktree, "space name.txt")["additions"], 1.0);
    assert_eq!(file(&worktree, "quoted\t雪.txt")["additions"], 1.0);
    let base = call(&dispatcher, checkout(repo.path(), "base")).await;
    assert_eq!(base["payload"]["files"].as_array().unwrap().len(), 1);
    assert_eq!(
        file(&base, "text.txt")["hunks"][0]["lines"][3]["content"],
        "second"
    );
    let all = call(&dispatcher, checkout(repo.path(), "all")).await;
    assert_eq!(
        file(&all, "text.txt")["hunks"][0]["lines"][3]["content"],
        "working"
    );
    let commit = call(&dispatcher, json!({"type":"checkout.commits.file_diff.request","requestId":"commit","cwd":repo.path(),"sha":"HEAD","path":"text.txt"})).await;
    assert_eq!(
        commit["payload"]["file"]["hunks"][0]["lines"][3]["content"],
        "second"
    );
    for path in ["../escape", "/etc/passwd", ":(glob)*"] {
        let response = call(&dispatcher, json!({"type":"checkout.commits.file_diff.request","requestId":"bad-path","cwd":repo.path(),"sha":"HEAD","path":path})).await;
        if path == ":(glob)*" {
            assert!(response["payload"]["file"].is_null());
        } else {
            assert_eq!(response["payload"]["error"]["code"], "NOT_ALLOWED");
        }
    }
    let missing = call(&dispatcher, json!({"type":"checkout.commits.file_diff.request","requestId":"missing-ref","cwd":repo.path(),"sha":"missing-reference","path":"text.txt"})).await;
    assert_eq!(
        missing["payload"]["error"]["message"],
        "Diff reference not found"
    );
    let non_git = call(&dispatcher, checkout(home.path(), "uncommitted")).await;
    assert_eq!(non_git["payload"]["error"]["code"], "NOT_GIT_REPO");
    assert_eq!(
        before,
        fingerprint(repo.path()).await,
        "reads must preserve HEAD, index and worktree"
    );
    tokio::fs::write(repo.path().join("large.txt"), "long line ".repeat(12_000))
        .await
        .unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let large = call(&dispatcher, checkout(repo.path(), "uncommitted")).await;
    assert_eq!(large["payload"]["diffTooLarge"], true);
    assert_eq!(large["payload"]["files"], json!([]));
    assert!(!large["payload"]["error"].is_null());
}

const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
async fn connect(address: std::net::SocketAddr) -> WebSocketStream<TcpStream> {
    let stream = TcpStream::connect(address).await.unwrap();
    let (mut socket, _) = client_async(format!("ws://{address}"), stream)
        .await
        .unwrap();
    socket.send(Message::text(json!({"type":"hello","clientId":"git-test","clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":TOKEN}}).to_string())).await.unwrap();
    let _ = timeout(Duration::from_secs(5), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    socket
}
async fn ws_call(socket: &mut WebSocketStream<TcpStream>, request: Value) -> Value {
    socket
        .send(Message::text(
            json!({"type":"session","message":request}).to_string(),
        ))
        .await
        .unwrap();
    timeout(Duration::from_secs(5), async {
        loop {
            let frame = socket.next().await.unwrap().unwrap();
            if let Message::Text(text) = frame {
                let message: Value = serde_json::from_str(&text).unwrap();
                let response = message["message"].clone();
                serde_json::from_value::<DaemonSessionMessage>(response.clone()).unwrap();
                if response["payload"]["requestId"] == request["requestId"] {
                    return response;
                }
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_ws_diff_and_healthy_peer_during_concurrent_reads() {
    let home = tempfile::tempdir().unwrap();
    let repo = diff_repo().await;
    tokio::fs::write(repo.path().join("text.txt"), "WS patch\n")
        .await
        .unwrap();
    let before = fingerprint(repo.path()).await;
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let server = SessionServer::bind(
        SessionServerConfig::default(),
        dispatcher,
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap();
    let mut socket = connect(server.local_addr()).await;
    let result = ws_call(&mut socket, checkout(repo.path(), "uncommitted")).await;
    assert_eq!(result["type"], "checkout.diff.get.response");
    assert_eq!(file(&result, "text.txt")["additions"], 1.0);
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..12 {
        let mut peer = connect(server.local_addr()).await;
        let request = checkout(repo.path(), "all");
        tasks.spawn(async move {
            assert!(ws_call(&mut peer, request).await["payload"]["error"].is_null());
        });
    }
    let start = std::time::Instant::now();
    assert_eq!(
        ws_call(&mut socket, json!({"type":"ping","requestId":"healthy"})).await["type"],
        "pong"
    );
    assert!(start.elapsed() < Duration::from_secs(2));
    while let Some(task) = tasks.join_next().await {
        task.unwrap();
    }
    assert_eq!(before, fingerprint(repo.path()).await);
    socket.close(None).await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_callers_keep_real_subprocess_capacity_and_singleflight() {
    use std::os::unix::fs::PermissionsExt;
    let repositories: Vec<_> = (0..12).map(|_| tempfile::tempdir().unwrap()).collect();
    for repo in &repositories {
        git(repo.path(), &["init", "--initial-branch=main"]).await;
    }
    let control = tempfile::tempdir().unwrap();
    let gate = control.path().join("release");
    let log = control.path().join("starts");
    let program = control.path().join("git-delayed");
    tokio::fs::write(&program, format!("#!/bin/sh\nprintf '%s\\n' \"$$\" >> '{}'\nwhile [ ! -f '{}' ]; do /bin/sleep 0.01; done\nexec /usr/bin/git \"$@\"\n", log.display(), gate.display())).await.unwrap();
    tokio::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700))
        .await
        .unwrap();
    let execution = GitExecution::with_program(GitService::default(), program);
    let spec = DiffSpec::Checkout {
        mode: "uncommitted".into(),
        base_ref: None,
        ignore_whitespace: false,
    };
    let mut tasks = Vec::new();
    for repo in &repositories {
        let execution = execution.clone();
        let spec = spec.clone();
        let cwd = repo.path().to_str().unwrap().to_owned();
        tasks.push(tokio::spawn(
            async move { execution.read(&cwd, spec).await },
        ));
    }
    timeout(Duration::from_secs(5), async {
        loop {
            let starts = tokio::fs::read_to_string(&log)
                .await
                .unwrap_or_default()
                .lines()
                .count();
            if starts == 4 && execution.metrics().2 == repositories.len() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    for task in tasks {
        task.abort();
        let _ = task.await;
    }
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        execution.metrics().0,
        4,
        "permits outlive cancelled callers"
    );
    assert_eq!(
        tokio::fs::read_to_string(&log)
            .await
            .unwrap()
            .lines()
            .count(),
        4,
        "only four actual processes may start"
    );
    tokio::fs::write(&gate, "go").await.unwrap();
    timeout(Duration::from_secs(8), async {
        while execution.metrics().0 != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(execution.metrics().1, 4);
    assert_eq!(execution.metrics().2, 12);
    let empty_repo = tempfile::tempdir().unwrap();
    git(empty_repo.path(), &["init", "--initial-branch=main"]).await;
    let fresh = GitExecution::new(GitService::default());
    let mut joins = tokio::task::JoinSet::new();
    let cwd = empty_repo.path().to_str().unwrap().to_owned();
    for _ in 0..32 {
        let fresh = fresh.clone();
        let spec = spec.clone();
        let cwd = cwd.clone();
        joins.spawn(async move { fresh.read(&cwd, spec).await.unwrap() });
    }
    while let Some(task) = joins.join_next().await {
        task.unwrap();
    }
    assert_eq!(fresh.metrics().2, 1, "same-key reads share a single worker");
    assert_eq!(
        fresh
            .read(
                empty_repo.path().to_str().unwrap(),
                DiffSpec::CommitFile {
                    sha: "HEAD".into(),
                    path: "../invalid".into()
                }
            )
            .await,
        Err(DiffError::Invalid)
    );
}
