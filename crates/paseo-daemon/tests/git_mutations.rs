//! Real authenticated TCP/Unix mutation requests; homes and Git data are temporary.
use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    server::{SessionServer, SessionServerConfig},
};
use paseo_protocol::{ClientSessionMessage, DaemonSessionMessage};
use serde_json::{Value, json};
use std::{path::Path, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpStream, UnixStream},
    process::Command,
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const WAIT: Duration = Duration::from_secs(10);
struct Client<S>(WebSocketStream<S>);
impl<S: AsyncRead + AsyncWrite + Unpin> Client<S> {
    async fn hello(mut socket: WebSocketStream<S>) -> Self {
        socket.send(Message::text(json!({"type":"hello","clientId":"mutation-test","clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":TOKEN}}).to_string())).await.unwrap();
        let mut client = Self(socket);
        assert_eq!(client.next().await["type"], "status");
        client
    }
    async fn send(&mut self, request: Value) {
        serde_json::from_value::<ClientSessionMessage>(request.clone()).unwrap();
        self.0
            .send(Message::text(
                json!({"type":"session","message":request}).to_string(),
            ))
            .await
            .unwrap();
    }
    async fn next(&mut self) -> Value {
        let frame = timeout(WAIT, self.0.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let envelope: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
        assert_eq!(envelope["type"], "session");
        let message = envelope["message"].clone();
        serde_json::from_value::<DaemonSessionMessage>(message.clone()).unwrap();
        message
    }
    async fn call(&mut self, request: Value) -> Value {
        let id = request["requestId"].clone();
        self.send(request).await;
        let response = self.next().await;
        assert_ne!(response["type"], "rpc_error", "{response}");
        assert_eq!(response["payload"]["requestId"], id);
        response["payload"].clone()
    }
    async fn rename(&mut self, cwd: &Path, branch: &str) -> Value {
        self.call(rename(cwd, branch)).await
    }
    async fn refresh(&mut self, cwd: &Path) -> Value {
        self.call(json!({"type":"checkout.refresh.request","cwd":cwd,"requestId":"refresh"}))
            .await
    }
    async fn status(&mut self, cwd: &Path) -> Value {
        self.call(json!({"type":"checkout_status_request","cwd":cwd,"requestId":"status"}))
            .await
    }
}
fn rename(cwd: &Path, branch: &str) -> Value {
    json!({"type":"checkout.rename_branch.request","cwd":cwd,"branch":branch,"requestId":"rename"})
}
async fn git(cwd: &Path, args: &[&str]) -> Vec<u8> {
    let output = Command::new("/usr/bin/git")
        .current_dir(cwd)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .args([
            "--no-optional-locks",
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
        ])
        .args(args)
        .output()
        .await
        .unwrap();
    assert!(output.status.success(), "Git fixture failed: {args:?}");
    output.stdout
}
async fn repository(root: &Path) {
    git(root, &["init", "-q", "--initial-branch=main"]).await;
    tokio::fs::write(root.join("file.txt"), "base\n")
        .await
        .unwrap();
    git(root, &["add", "."]).await;
    git(root, &["commit", "-qm", "base"]).await;
    tokio::fs::create_dir(root.join("sub")).await.unwrap();
}
async fn fingerprint(root: &Path) -> Vec<Vec<u8>> {
    let dir = git(root, &["rev-parse", "--absolute-git-dir"]).await;
    let dir = std::str::from_utf8(&dir).unwrap().trim();
    vec![
        git(root, &["rev-parse", "HEAD"]).await,
        tokio::fs::read(Path::new(dir).join("index")).await.unwrap(),
        git(root, &["status", "--porcelain=v2", "-z"]).await,
        git(root, &["diff", "--binary", "HEAD"]).await,
        tokio::fs::read(root.join("file.txt")).await.unwrap(),
    ]
}
async fn start(home: &Path) -> SessionServer {
    let dispatcher = SessionDispatcher::open(home).await.unwrap();
    let mut config = SessionServerConfig::default();
    config.transport.unix_socket = Some(home.join("local.sock"));
    SessionServer::bind(
        config,
        dispatcher,
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap()
}
async fn tcp(server: &SessionServer) -> Client<TcpStream> {
    let stream = TcpStream::connect(server.local_addr()).await.unwrap();
    stream.set_nodelay(true).unwrap();
    Client::hello(
        client_async(format!("ws://{}", server.local_addr()), stream)
            .await
            .unwrap()
            .0,
    )
    .await
}
async fn unix(home: &Path) -> Client<UnixStream> {
    Client::hello(
        client_async(
            "ws://localhost/",
            UnixStream::connect(home.join("local.sock")).await.unwrap(),
        )
        .await
        .unwrap()
        .0,
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_unix_rename_refresh_preserve_dirty_tree_and_return_fresh_reads() {
    let home = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    repository(repo.path()).await;
    let linked = repo.path().join("linked");
    git(
        repo.path(),
        &["worktree", "add", "-qb", "side", linked.to_str().unwrap()],
    )
    .await;
    tokio::fs::write(repo.path().join("file.txt"), "staged\n")
        .await
        .unwrap();
    git(repo.path(), &["add", "file.txt"]).await;
    tokio::fs::write(repo.path().join("file.txt"), "working\n")
        .await
        .unwrap();
    tokio::fs::write(repo.path().join("untracked.txt"), "untracked\n")
        .await
        .unwrap();
    let server = start(home.path()).await;
    let mut a = tcp(&server).await;
    let mut b = unix(home.path()).await;
    assert_eq!(a.status(repo.path()).await["currentBranch"], "main");
    assert_eq!(b.status(&linked).await["currentBranch"], "side");
    let before = fingerprint(repo.path()).await;
    let cwd = repo.path().join("sub");
    let renamed = a.rename(&cwd, "topic/renamed").await;
    assert_eq!(renamed["success"], true, "{renamed}");
    assert_eq!(renamed["currentBranch"], "topic/renamed");
    assert_eq!(renamed["cwd"], json!(cwd));
    assert_eq!(a.status(&cwd).await["currentBranch"], "topic/renamed");
    let trees = b
        .call(json!({"type":"checkout.worktrees.list.request","cwd":linked,"requestId":"trees"}))
        .await;
    assert!(
        trees["worktrees"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["branchName"] == "topic/renamed")
    );
    let branches = b
        .call(json!({"type":"branch_suggestions_request","cwd":linked,"requestId":"branches"}))
        .await;
    assert!(
        branches["branches"]
            .as_array()
            .unwrap()
            .contains(&json!("topic/renamed"))
    );
    assert!(
        !branches["branches"]
            .as_array()
            .unwrap()
            .contains(&json!("main"))
    );
    assert_eq!(fingerprint(repo.path()).await, before);
    let linked_before = fingerprint(&linked).await;
    assert_eq!(b.rename(&linked, "side-renamed").await["success"], true);
    assert_eq!(fingerprint(&linked).await, linked_before);
    let diff = json!({"type":"checkout.diff.get.request","cwd":cwd,"requestId":"diff","compare":{"mode":"uncommitted"}});
    let previous = a.call(diff.clone()).await;
    tokio::fs::write(repo.path().join("file.txt"), "after-refresh\n")
        .await
        .unwrap();
    let before_refresh = fingerprint(repo.path()).await;
    assert_eq!(b.refresh(&cwd).await["success"], true);
    let after = a.call(diff).await;
    assert_ne!(previous["files"], after["files"]);
    assert_eq!(after["error"], Value::Null);
    assert_eq!(fingerprint(repo.path()).await, before_refresh);
    assert_eq!(
        b.rename(&cwd, "topic/renamed").await["success"],
        true,
        "same-name rename follows Git/Node"
    );
    assert_eq!(a.rename(&cwd, "main").await["success"], true);
    let nested_name = a.rename(&cwd, "main/child").await;
    assert_eq!(nested_name["success"], true, "{nested_name}");
    assert_eq!(nested_name["currentBranch"], "main/child");
    assert_eq!(fingerprint(repo.path()).await, before_refresh);
    drop((a, b));
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_and_conflicting_renames_are_structured_and_do_not_modify_git_data() {
    let home = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    repository(repo.path()).await;
    git(repo.path(), &["branch", "existing"]).await;
    let server = start(home.path()).await;
    let mut client = tcp(&server).await;
    let before = fingerprint(repo.path()).await;
    for branch in [
        "",
        "UPPER",
        "with space",
        "-bad",
        "bad-",
        "bad--name",
        "a..b",
        "a@{b",
        "/",
        "/bad",
        "bad/",
        "bad//name",
        "existing",
        "existing/child",
        "--help",
        "name\n",
        "é",
        &"a".repeat(101),
        &"🦀".repeat(51),
    ] {
        let response = client.rename(repo.path(), branch).await;
        assert_eq!(response["success"], false, "accepted {branch:?}");
        assert_eq!(response["currentBranch"], Value::Null);
        assert_eq!(response["error"]["code"], "UNKNOWN");
        assert!(
            !response["error"]["message"]
                .as_str()
                .unwrap()
                .contains(repo.path().to_str().unwrap()),
            "raw stderr leaked"
        );
    }
    assert_eq!(
        client.rename(repo.path(), "").await["error"]["message"],
        "Branch name cannot be empty"
    );
    assert_eq!(
        client.rename(repo.path(), &"🦀".repeat(51)).await["error"]["message"],
        "Branch name too long (max 100 characters)"
    );
    assert_eq!(fingerprint(repo.path()).await, before);
    git(repo.path(), &["checkout", "--detach", "-q"]).await;
    let detached = fingerprint(repo.path()).await;
    assert_eq!(
        client.rename(repo.path(), "detached").await["error"]["message"],
        "Cannot rename branch in detached HEAD state"
    );
    assert_eq!(fingerprint(repo.path()).await, detached);
    let unborn = tempfile::tempdir().unwrap();
    git(unborn.path(), &["init", "-q", "--initial-branch=main"]).await;
    let unborn_head = tokio::fs::read(unborn.path().join(".git/HEAD"))
        .await
        .unwrap();
    assert_eq!(
        client.rename(unborn.path(), "unborn").await["success"],
        false
    );
    assert_eq!(
        tokio::fs::read(unborn.path().join(".git/HEAD"))
            .await
            .unwrap(),
        unborn_head
    );
    assert_eq!(client.refresh(unborn.path()).await["success"], true);
    for response in [
        client.rename(home.path(), "non-git").await,
        client.refresh(home.path()).await,
    ] {
        assert_eq!(response["success"], false);
        assert_eq!(response["error"]["code"], "NOT_GIT_REPO");
    }
    drop(client);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn socket_disconnect_does_not_cancel_accepted_rename_and_peer_keeps_working() {
    let home = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    repository(repo.path()).await;
    let server = start(home.path()).await;
    let mut abandoned = tcp(&server).await;
    let mut peer = unix(home.path()).await;
    abandoned
        .send(rename(repo.path(), "after-disconnect"))
        .await;
    // A later RPC on this socket confirms the rename frame was accepted.
    // Its response may win the race; cancellation during blocked execution is
    // covered separately by the deterministic subprocess-gate unit test.
    abandoned
        .send(json!({"type":"project.list.request","requestId":"accepted-barrier"}))
        .await;
    loop {
        if abandoned.next().await["payload"]["requestId"] == "accepted-barrier" {
            break;
        }
    }
    drop(abandoned);
    assert!(
        timeout(
            Duration::from_secs(2),
            peer.call(json!({"type":"project.list.request","requestId":"healthy"}))
        )
        .await
        .is_ok()
    );
    timeout(WAIT, async {
        loop {
            if git(repo.path(), &["branch", "--show-current"]).await == b"after-disconnect\n" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        peer.status(repo.path()).await["currentBranch"],
        "after-disconnect"
    );
    drop(peer);
    server.shutdown().await.unwrap();
}
