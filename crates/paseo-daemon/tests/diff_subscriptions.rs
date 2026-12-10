//! Real authenticated TCP/Unix diff streams, isolated repositories and daemon home.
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
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};
const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const WAIT: Duration = Duration::from_secs(8);

struct Client<S>(WebSocketStream<S>);
impl<S: AsyncRead + AsyncWrite + Unpin> Client<S> {
    async fn hello(mut socket: WebSocketStream<S>) -> Self {
        socket.send(Message::text(json!({"type":"hello","clientId":"diff-test","clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":TOKEN}}).to_string())).await.unwrap();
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
    async fn subscribe(&mut self, cwd: &Path, id: &str, request: &str) -> Value {
        self.send(json!({"type":"subscribe_checkout_diff_request","requestId":request,"subscriptionId":id,"cwd":cwd,"compare":{"mode":"uncommitted"}})).await;
        let reply = self.next().await;
        assert_eq!(reply["type"], "subscribe_checkout_diff_response", "{reply}");
        assert_eq!(reply["payload"]["requestId"], request);
        assert_eq!(reply["payload"]["subscriptionId"], id);
        reply
    }
    async fn update(&mut self, id: &str) -> Value {
        let event = self.next().await;
        assert_eq!(event["type"], "checkout_diff_update", "{event}");
        assert_eq!(event["payload"]["subscriptionId"], id);
        assert!(event["payload"].get("requestId").is_none());
        event
    }
    async fn quiet(&mut self) {
        assert!(
            timeout(Duration::from_millis(1100), self.0.next())
                .await
                .is_err()
        );
    }
    async fn barrier(&mut self, id: &str) {
        self.send(json!({"type":"project.list.request","requestId":id}))
            .await;
        assert_eq!(self.next().await["payload"]["requestId"], id);
    }
}
async fn git(cwd: &Path, args: &[&str]) {
    let output = tokio::process::Command::new("/usr/bin/git")
        .current_dir(cwd)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .args(args)
        .output()
        .await
        .unwrap();
    assert!(output.status.success(), "git fixture failed");
}
async fn repository(root: &Path) {
    git(root, &["init", "-q"]).await;
    tokio::fs::write(root.join("file.txt"), "base\n")
        .await
        .unwrap();
    git(root, &["add", "file.txt"]).await;
    git(
        root,
        &[
            "-c",
            "user.name=fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "commit",
            "-qm",
            "base",
        ],
    )
    .await;
}
async fn start(home: &Path) -> (SessionServer, std::sync::Arc<SessionDispatcher>) {
    let dispatcher = SessionDispatcher::open(home).await.unwrap();
    let mut config = SessionServerConfig::default();
    config.transport.unix_socket = Some(home.join("local.sock"));
    let server = SessionServer::bind(
        config,
        dispatcher.clone(),
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap();
    (server, dispatcher)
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
    let stream = UnixStream::connect(home.join("local.sock")).await.unwrap();
    Client::hello(client_async("ws://localhost/", stream).await.unwrap().0).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_unix_diff_fanout_cancel_and_reconnect_are_connection_local() {
    let home = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    repository(repo.path()).await;
    let (server, dispatcher) = start(home.path()).await;
    let mut a = tcp(&server).await;
    let mut b = unix(home.path()).await;
    for initial in [
        a.subscribe(repo.path(), "same", "a").await,
        b.subscribe(repo.path(), "same", "b").await,
    ] {
        assert_eq!(initial["payload"]["files"], json!([]));
        assert!(initial["payload"]["error"].is_null());
    }
    tokio::fs::write(repo.path().join("file.txt"), "first\n")
        .await
        .unwrap();
    let (left, right) = tokio::join!(a.update("same"), b.update("same"));
    assert_eq!(left, right);
    assert_eq!(left["payload"]["files"].as_array().unwrap().len(), 1);
    a.send(json!({"type":"unsubscribe_checkout_diff_request","subscriptionId":"same"}))
        .await;
    a.send(json!({"type":"subscribe_checkout_diff_request","requestId":"cancel-fence","subscriptionId":"sentinel","cwd":repo.path(),"compare":{"mode":"base","baseRef":"HEAD"}})).await;
    assert_eq!(a.next().await["payload"]["requestId"], "cancel-fence");
    tokio::fs::write(repo.path().join("file.txt"), "second\n")
        .await
        .unwrap();
    let second = b.update("same").await;
    assert_ne!(left, second);
    a.quiet().await;
    drop(b);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut b = unix(home.path()).await;
    let reconnect = b.subscribe(repo.path(), "same", "reconnect").await;
    assert_eq!(reconnect["payload"]["files"], second["payload"]["files"]);
    b.quiet().await;
    git(repo.path(), &["checkout", "--", "file.txt"]).await;
    assert_eq!(b.update("same").await["payload"]["files"], json!([]));
    drop((a, b));
    server.shutdown().await.unwrap();
    dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replacing_diff_slot_stops_old_repository_and_errors_can_recover() {
    let home = tempfile::tempdir().unwrap();
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    repository(first.path()).await;
    repository(second.path()).await;
    let (server, dispatcher) = start(home.path()).await;
    let mut client = tcp(&server).await;
    client.subscribe(first.path(), "slot", "first").await;
    client.subscribe(second.path(), "slot", "replace").await;
    tokio::fs::write(first.path().join("file.txt"), "old slot\n")
        .await
        .unwrap();
    client.quiet().await;
    tokio::fs::write(second.path().join("file.txt"), "new slot\n")
        .await
        .unwrap();
    assert_eq!(
        client.update("slot").await["payload"]["cwd"],
        json!(second.path())
    );
    client
        .send(json!({"type":"unsubscribe_checkout_diff_request","subscriptionId":"slot"}))
        .await;
    client.barrier("removed").await;
    let nonrepo = tempfile::tempdir().unwrap();
    let error = client.subscribe(nonrepo.path(), "recover", "not-git").await;
    assert_eq!(error["payload"]["error"]["code"], "NOT_GIT_REPO");
    repository(nonrepo.path()).await;
    let recovered = client.update("recover").await;
    assert!(recovered["payload"]["error"].is_null());
    assert_eq!(recovered["payload"]["files"], json!([]));
    tokio::fs::write(nonrepo.path().join("large.txt"), "long line ".repeat(12000))
        .await
        .unwrap();
    let oversized = client.update("recover").await;
    assert_eq!(oversized["payload"]["diffTooLarge"], true);
    assert_eq!(oversized["payload"]["files"], json!([]));
    assert_eq!(
        oversized["payload"]["error"]["message"],
        "Diff too large to display"
    );
    tokio::fs::remove_file(nonrepo.path().join("large.txt"))
        .await
        .unwrap();
    let recovered = client.update("recover").await;
    assert!(recovered["payload"]["error"].is_null());
    assert!(recovered["payload"]["diffTooLarge"].is_null());
    drop(client);
    server.shutdown().await.unwrap();
    dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn diff_slot_limit_allows_replacement_and_releases_capacity() {
    let home = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    repository(repo.path()).await;
    let (server, dispatcher) = start(home.path()).await;
    let mut client = tcp(&server).await;
    for n in 0..32 {
        client
            .subscribe(repo.path(), &format!("slot-{n}"), &format!("req-{n}"))
            .await;
    }
    client.send(json!({"type":"subscribe_checkout_diff_request","requestId":"overflow","subscriptionId":"extra","cwd":repo.path(),"compare":{"mode":"uncommitted"}})).await;
    let error = client.next().await;
    assert_eq!(error["type"], "rpc_error");
    assert_eq!(error["payload"]["code"], "CONFLICT");
    client.subscribe(repo.path(), "slot-0", "replacement").await;
    client
        .send(json!({"type":"unsubscribe_checkout_diff_request","subscriptionId":"slot-0"}))
        .await;
    client.barrier("released").await;
    client.subscribe(repo.path(), "extra", "admitted").await;
    client.barrier("responsive").await;
    drop(client);
    server.shutdown().await.unwrap();
    dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_one_shot_burst_leaves_room_for_asynchronous_releases_and_other_rpc() {
    let home = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    repository(repo.path()).await;
    let (server, dispatcher) = start(home.path()).await;
    let mut client = tcp(&server).await;
    let mut peer = unix(home.path()).await;
    // Official SDK getCheckoutDiff falls back to subscribe and enqueues each
    // release only after its snapshot arrives, behind the outstanding requests.
    for n in 0..24 {
        client.send(json!({"type":"subscribe_checkout_diff_request","requestId":format!("once-{n}"),"subscriptionId":format!("legacy:{n}"),"cwd":repo.path(),"compare":{"mode":"uncommitted"}})).await;
    }
    peer.barrier("healthy-during-burst").await;
    for n in 0..24 {
        let response = client.next().await;
        assert_eq!(
            response["type"], "subscribe_checkout_diff_response",
            "{response}"
        );
        assert_eq!(response["payload"]["requestId"], format!("once-{n}"));
        client.send(json!({"type":"unsubscribe_checkout_diff_request","subscriptionId":format!("legacy:{n}")})).await;
    }
    // This final diff-lane acknowledgement fences all queued releases. Its base
    // comparison is stable under worktree changes, so any update is a leaked read.
    client.send(json!({"type":"subscribe_checkout_diff_request","requestId":"released","subscriptionId":"sentinel","cwd":repo.path(),"compare":{"mode":"base","baseRef":"HEAD"}})).await;
    assert_eq!(client.next().await["payload"]["requestId"], "released");
    tokio::fs::write(repo.path().join("file.txt"), "after releases\n")
        .await
        .unwrap();
    client.quiet().await;
    client.barrier("same-connection-healthy").await;
    drop((client, peer));
    server.shutdown().await.unwrap();
    dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn back_to_back_diff_controls_preserve_wire_order_and_the_final_owner() {
    let home = tempfile::tempdir().unwrap();
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    repository(first.path()).await;
    repository(second.path()).await;
    let (server, dispatcher) = start(home.path()).await;
    let mut client = unix(home.path()).await;
    // Queue controls without awaiting any reply. A concurrent RPC JoinSet can
    // reorder these and let an old unsubscribe cancel the final replacement.
    for n in 0..4 {
        client.send(json!({"type":"subscribe_checkout_diff_request","requestId":format!("burst-{n}"),"subscriptionId":"slot","cwd":first.path(),"compare":{"mode":"uncommitted"}})).await;
        client
            .send(json!({"type":"unsubscribe_checkout_diff_request","subscriptionId":"slot"}))
            .await;
    }
    client.send(json!({"type":"subscribe_checkout_diff_request","requestId":"final","subscriptionId":"slot","cwd":second.path(),"compare":{"mode":"uncommitted"}})).await;
    for n in 0..4 {
        let response = client.next().await;
        assert_eq!(response["type"], "subscribe_checkout_diff_response");
        assert_eq!(response["payload"]["requestId"], format!("burst-{n}"));
    }
    assert_eq!(client.next().await["payload"]["requestId"], "final");
    tokio::fs::write(first.path().join("file.txt"), "stale owner\n")
        .await
        .unwrap();
    client.quiet().await;
    tokio::fs::write(second.path().join("file.txt"), "final owner\n")
        .await
        .unwrap();
    assert_eq!(
        client.update("slot").await["payload"]["cwd"],
        json!(second.path())
    );
    drop(client);
    server.shutdown().await.unwrap();
    dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn omitted_and_whitespace_ids_use_node_legacy_replacement_and_release_rules() {
    let home = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    repository(repo.path()).await;
    let (server, dispatcher) = start(home.path()).await;
    let mut client = tcp(&server).await;
    let request = json!({"type":"subscribe_checkout_diff_request","requestId":"generated","cwd":repo.path(),"compare":{"mode":"uncommitted"}});
    client.send(request.clone()).await;
    let first = client.next().await;
    let old_id = first["payload"]["subscriptionId"]
        .as_str()
        .unwrap()
        .to_owned();
    uuid::Uuid::parse_str(&old_id).unwrap();
    client.send(request).await;
    let replaced = client.next().await;
    let new_id = replaced["payload"]["subscriptionId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(old_id, new_id);
    tokio::fs::write(repo.path().join("file.txt"), "only new generated owner\n")
        .await
        .unwrap();
    client.update(&new_id).await;
    client.quiet().await;
    client
        .send(json!({"type":"unsubscribe_checkout_diff_request","subscriptionId":new_id}))
        .await;
    client.send(json!({"type":"subscribe_checkout_diff_request","requestId":"trimmed","subscriptionId":"  trim-me  ","cwd":repo.path(),"compare":{"mode":"uncommitted"}})).await;
    assert_eq!(client.next().await["payload"]["subscriptionId"], "trim-me");
    client
        .send(json!({"type":"unsubscribe_checkout_diff_request","subscriptionId":"trim-me"}))
        .await;
    // Another acknowledgement in the diff lane proves both releases completed.
    client.subscribe(repo.path(), "sentinel", "fence").await;
    tokio::fs::write(
        repo.path().join("file.txt"),
        "released generated and trimmed owners\n",
    )
    .await
    .unwrap();
    client.update("sentinel").await;
    client.quiet().await;
    drop(client);
    server.shutdown().await.unwrap();
    dispatcher.shutdown().await;
}
