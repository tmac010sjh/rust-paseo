//! Isolated TCP/Unix checkout status subscriptions and durable branch snapshots.
use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    server::{SessionServer, SessionServerConfig},
};
use paseo_protocol::{ClientSessionMessage, DaemonSessionMessage};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc, time::Duration};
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
    async fn hello(mut socket: WebSocketStream<S>, modern: bool) -> Self {
        socket.send(Message::text(json!({"type":"hello","clientId":"checkout-test","clientType":"cli","protocolVersion":1,
            "capabilities":{"owned_subscriptions":modern},"auth":{"kind":"localCredential","token":TOKEN}}).to_string())).await.unwrap();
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
        assert_eq!(
            response["payload"]["requestId"], id,
            "ACK must precede status replay"
        );
        response["payload"].clone()
    }
    async fn observe(&mut self, id: &str) -> String {
        self.call(json!({"type":"session.events.set_subscription.request","requestId":id,"events":["checkout_status_update"]})).await["subscriptionId"].as_str().unwrap().to_owned()
    }
    async fn release(&mut self, id: &str) {
        self.call(json!({"type":"subscription.release.request","requestId":"release","subscriptionId":id})).await;
    }
    async fn quiet(&mut self) {
        assert!(
            timeout(Duration::from_millis(650), self.0.next())
                .await
                .is_err(),
            "unexpected update after release/without demand"
        );
    }
    async fn status_update(&mut self, branch: &str, id: Option<&str>, count: usize) -> Vec<Value> {
        let mut updates = Vec::new();
        while updates.len() < count {
            let message = self.next().await;
            assert_eq!(message["type"], "checkout_status_update", "{message}");
            let payload = &message["payload"];
            assert_eq!(payload["currentBranch"], branch);
            assert_eq!(payload["subscriptionId"].as_str(), id);
            assert_eq!(
                payload["requestId"],
                format!("subscription:{}", payload["cwd"].as_str().unwrap())
            );
            updates.push(payload.clone());
        }
        updates
    }
}
async fn git(cwd: &Path, args: &[&str]) {
    let output = Command::new("/usr/bin/git")
        .current_dir(cwd)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .args([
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
}
async fn fixture() -> (
    tempfile::TempDir,
    tempfile::TempDir,
    Arc<SessionDispatcher>,
    SessionServer,
) {
    let home = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    git(repo.path(), &["init", "-q", "--initial-branch=main"]).await;
    tokio::fs::write(repo.path().join("file"), "base\n")
        .await
        .unwrap();
    git(repo.path(), &["add", "."]).await;
    git(repo.path(), &["commit", "-qm", "base"]).await;
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let mut config = SessionServerConfig::default();
    config.transport.unix_socket = Some(home.path().join("local.sock"));
    let server = SessionServer::bind(
        config,
        dispatcher.clone(),
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap();
    (home, repo, dispatcher, server)
}
async fn tcp(server: &SessionServer, modern: bool) -> Client<TcpStream> {
    let stream = TcpStream::connect(server.local_addr()).await.unwrap();
    stream.set_nodelay(true).unwrap();
    Client::hello(
        client_async(format!("ws://{}", server.local_addr()), stream)
            .await
            .unwrap()
            .0,
        modern,
    )
    .await
}
async fn unix(home: &Path, modern: bool) -> Client<UnixStream> {
    Client::hello(
        client_async(
            "ws://localhost/",
            UnixStream::connect(home.join("local.sock")).await.unwrap(),
        )
        .await
        .unwrap()
        .0,
        modern,
    )
    .await
}
async fn workspace(dispatcher: &SessionDispatcher, cwd: &Path) -> String {
    let response = dispatcher.dispatch(json!({"type":"workspace.create.request","requestId":"workspace","source":{"kind":"directory","path":cwd}})).await;
    assert_eq!(response["type"], "workspace.create.response", "{response}");
    response["payload"]["workspace"]["id"]
        .as_str()
        .unwrap()
        .to_owned()
}
async fn until(mut predicate: impl FnMut() -> bool) {
    timeout(WAIT, async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}
async fn rename(dispatcher: &SessionDispatcher, cwd: &Path, branch: &str) {
    let response = dispatcher.dispatch(json!({"type":"checkout.rename_branch.request","requestId":"rename","cwd":cwd,"branch":branch})).await;
    assert_eq!(response["payload"]["success"], true, "{response}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_unix_ack_replay_fanout_release_and_reconnect_persist_alias_branches() {
    let (home, repo, dispatcher, server) = fixture().await;
    let sub = repo.path().join("sub");
    tokio::fs::create_dir(&sub).await.unwrap();
    let ids = [
        workspace(&dispatcher, repo.path()).await,
        workspace(&dispatcher, &sub).await,
    ];
    let mut a = tcp(&server, true).await;
    let mut b = unix(home.path(), true).await;
    a.quiet().await;
    let a_id = a.observe("a").await;
    let initial = a.status_update("main", Some(&a_id), 2).await;
    assert_ne!(initial[0]["cwd"], initial[1]["cwd"]);
    let b_id = b.observe("b").await;
    b.status_update("main", Some(&b_id), 2).await;
    let a_second = a.observe("a-second").await;
    a.status_update("main", Some(&a_second), 2).await;
    a.release(&a_id).await;
    rename(&dispatcher, &sub, "renamed").await;
    a.status_update("renamed", Some(&a_second), 2).await;
    b.status_update("renamed", Some(&b_id), 2).await;
    until(|| {
        ids.iter()
            .all(|id| dispatcher.storage().workspaces.get(id).unwrap()["branch"] == "renamed")
    })
    .await;
    a.release(&a_second).await;
    b.release(&b_id).await;
    rename(&dispatcher, repo.path(), "offline").await;
    a.quiet().await;
    b.quiet().await;
    // All observation is retired: no hidden background persistence demand.
    assert!(
        ids.iter()
            .all(|id| dispatcher.storage().workspaces.get(id).unwrap()["branch"] == "renamed")
    );
    drop(b);
    let mut b = unix(home.path(), true).await;
    let reconnected = b.observe("reconnected").await;
    b.status_update("offline", Some(&reconnected), 2).await;
    until(|| {
        ids.iter()
            .all(|id| dispatcher.storage().workspaces.get(id).unwrap()["branch"] == "offline")
    })
    .await;
    drop((a, b));
    server.shutdown().await.unwrap();
    let restarted = SessionDispatcher::open(home.path()).await.unwrap();
    assert!(
        ids.iter()
            .all(|id| restarted.storage().workspaces.get(id).unwrap()["branch"] == "offline")
    );
    restarted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_implicit_demand_survives_empty_owner_replacement_and_release() {
    let (_home, repo, dispatcher, server) = fixture().await;
    workspace(&dispatcher, repo.path()).await;
    let mut client = tcp(&server, false).await;
    client.status_update("main", None, 1).await;
    let prior = client.observe("explicit").await;
    // Legacy set replaces the events owner, but implicit demand still exists.
    client.call(json!({"type":"session.events.set_subscription.request","requestId":"empty","events":[]})).await;
    client.release(&prior).await;
    rename(&dispatcher, repo.path(), "legacy").await;
    client.status_update("legacy", None, 1).await;
    client.quiet().await;
    drop(client);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipelined_event_controls_are_ordered_and_bounded_without_stalling_peer() {
    let (home, repo, dispatcher, server) = fixture().await;
    workspace(&dispatcher, repo.path()).await;
    let mut client = tcp(&server, true).await;
    // Empty owners avoid status traffic while checking exact socket ACK order.
    for n in 0..32 {
        client.send(json!({"type":"session.events.set_subscription.request","requestId":format!("owner-{n}"),"events":[]})).await;
    }
    let mut ids = Vec::new();
    for n in 0..32 {
        let response = client.next().await;
        assert_eq!(response["type"], "session.events.set_subscription.response");
        assert_eq!(response["payload"]["requestId"], format!("owner-{n}"));
        ids.push(
            response["payload"]["subscriptionId"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
    }
    client.send(json!({"type":"session.events.set_subscription.request","requestId":"over-limit","events":[]})).await;
    assert_eq!(client.next().await["type"], "rpc_error");
    client.release(&ids[0]).await;
    let active = client.observe("recovered-slot").await;
    client.status_update("main", Some(&active), 1).await;
    client.send(json!({"type":"session.events.set_subscription.request","requestId":"unsupported","events":["project.update"]})).await;
    assert_eq!(client.next().await["type"], "rpc_error");
    rename(&dispatcher, repo.path(), "still-active").await;
    client.status_update("still-active", Some(&active), 1).await;
    let mut peer = unix(home.path(), true).await;
    assert!(
        peer.call(json!({"type":"project.list.request","requestId":"healthy"}))
            .await["projects"]
            .is_array()
    );
    drop((client, peer));
    server.shutdown().await.unwrap();
}
