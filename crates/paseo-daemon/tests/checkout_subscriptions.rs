//! Isolated TCP/Unix event negotiation, legacy delivery and durable branches.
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
    async fn hello(mut socket: WebSocketStream<S>, offered: Option<bool>) -> Self {
        let mut hello = json!({"type":"hello","clientId":"checkout-test","clientType":"cli","protocolVersion":1,
            "auth":{"kind":"localCredential","token":TOKEN}});
        if let Some(offered) = offered {
            hello["capabilities"] = json!({"owned_subscriptions":offered});
        }
        socket.send(Message::text(hello.to_string())).await.unwrap();
        let mut client = Self(socket);
        let status = client.next().await;
        assert_eq!(status["type"], "status");
        assert_eq!(status["payload"]["features"]["ownedSubscriptions"], true);
        assert_ne!(
            status["payload"]["features"]["explicitEventSubscriptions"],
            true
        );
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
        assert_eq!(response["payload"]["requestId"], id, "{response}");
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
            "unexpected update"
        );
    }
    async fn status_update(&mut self, branch: &str, count: usize) -> Vec<Value> {
        let mut updates = Vec::new();
        while updates.len() < count {
            let message = self.next().await;
            assert_eq!(message["type"], "checkout_status_update", "{message}");
            let payload = &message["payload"];
            assert_eq!(payload["currentBranch"], branch);
            assert!(
                payload.get("subscriptionId").is_none(),
                "legacy delivery: {payload}"
            );
            assert_eq!(
                payload["requestId"],
                format!("subscription:{}", payload["cwd"].as_str().unwrap())
            );
            updates.push(payload.clone());
        }
        updates
    }
    async fn close(mut self) {
        self.0.close(None).await.unwrap();
        timeout(WAIT, async { while self.0.next().await.is_some() {} })
            .await
            .unwrap();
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
async fn tcp(server: &SessionServer, offered: Option<bool>) -> Client<TcpStream> {
    let stream = TcpStream::connect(server.local_addr()).await.unwrap();
    stream.set_nodelay(true).unwrap();
    Client::hello(
        client_async(format!("ws://{}", server.local_addr()), stream)
            .await
            .unwrap()
            .0,
        offered,
    )
    .await
}
async fn unix(home: &Path, offered: Option<bool>) -> Client<UnixStream> {
    Client::hello(
        client_async(
            "ws://localhost/",
            UnixStream::connect(home.join("local.sock")).await.unwrap(),
        )
        .await
        .unwrap()
        .0,
        offered,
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sidebar_without_service_policy_keeps_empty_scripts_and_owned_project_events() {
    let (_home, repo, dispatcher, server) = fixture().await;
    let workspace_id = workspace(&dispatcher, repo.path()).await;
    let mut browser = tcp(&server, Some(true)).await;
    let scripts = browser
        .call(json!({
            "type":"workspace.script.list.request", "requestId":"scripts", "workspaceId":workspace_id
        }))
        .await;
    assert_eq!(scripts["workspaceId"], workspace_id);
    assert_eq!(scripts["scripts"], json!([]));
    assert_eq!(scripts.get("error"), Some(&Value::Null));

    let mut previous = None;
    for request_id in ["sidebar", "replacement"] {
        let ack = browser
            .call(json!({
                "type":"session.events.set_subscription.request", "requestId":request_id,
                "events":["project.update", "providers_snapshot_update", "script_status_update"]
            }))
            .await;
        let owner = ack["subscriptionId"].as_str().unwrap();
        assert_ne!(previous.as_deref(), Some(owner));
        let project = tempfile::tempdir().unwrap();
        let added = dispatcher
            .dispatch(
                json!({"type":"project.add.request", "requestId":"add", "cwd":project.path()}),
            )
            .await;
        assert!(added["payload"]["project"]["projectId"].is_string());
        let update = browser.next().await;
        assert_eq!(update["type"], "project.update");
        assert_eq!(update["payload"]["subscriptionId"], owner);
        assert_eq!(update["payload"]["project"], added["payload"]["project"]);
        browser.release(owner).await;
        previous = Some(owner.to_owned());
    }
    browser.close().await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn directory_observers_track_membership_beyond_page_and_isolate_connection_release() {
    let (home, repo, dispatcher, server) = fixture().await;
    let ws = workspace(&dispatcher, repo.path()).await;
    let mut browser = tcp(&server, Some(true)).await;
    let mut peer = unix(home.path(), Some(true)).await;
    let mut writer = tcp(&server, Some(true)).await;
    let mut ids = vec![];
    for name in ["Alpha", "Bravo"] {
        let created = writer
            .call(
                json!({"type":"agent.create.request","requestId":name,"workspaceId":ws,
            "config":{"provider":"pi","cwd":repo.path(),"title":name}}),
            )
            .await;
        ids.push(created["agent"]["id"].as_str().unwrap().to_owned());
    }
    let query = json!({"type":"fetch_agents_request","requestId":"init","subscribe":{"subscriptionId":"client-id"},
        "sync":{"generation":"stale","afterSeq":9},"page":{"limit":1},"sort":[{"key":"title","direction":"asc"}],"filter":{"workspaceId":ws}});
    let initial = browser.call(query.clone()).await;
    assert_eq!(initial["entries"][0]["agent"]["id"], ids[0]);
    assert_eq!(initial["pageInfo"]["hasMore"], true);
    let owner = initial["subscriptionId"].as_str().unwrap();
    assert_ne!(owner, "client-id");
    let mut filtered = query;
    filtered["filter"]["labels"] = json!({"scope":"visible"});
    let other = peer.call(filtered).await;
    assert_eq!(other["entries"], json!([]));
    let peer_owner = other["subscriptionId"].as_str().unwrap();
    assert_ne!(owner, peer_owner);
    peer.release(owner).await;
    writer.call(json!({"type":"update_agent_request","requestId":"rename","agentId":ids[1],"name":"Charlie","labels":{"scope":"visible"}})).await;
    for (event, expected) in [
        (browser.next().await, owner),
        (peer.next().await, peer_owner),
    ] {
        assert_eq!(event["type"], "agent_update", "{event}");
        assert_eq!(event["payload"]["subscriptionId"], expected);
        assert_eq!(event["payload"]["agent"]["id"], ids[1]);
        assert_eq!(event["payload"]["agent"]["title"], "Charlie");
    }
    browser.release(owner).await;
    writer
        .call(
            json!({"type":"update_agent_request","requestId":"hide","agentId":ids[1],"labels":{}}),
        )
        .await;
    assert_eq!(
        peer.next().await,
        json!({"type":"agent_update","payload":{"kind":"remove","agentId":ids[1],"subscriptionId":peer_owner}})
    );
    peer.release(peer_owner).await;
    browser.quiet().await;
    let labels = browser
        .call(json!({"type":"workspace.label.list.request","requestId":"labels","subscribe":{}}))
        .await;
    assert_eq!(labels["labels"], json!([]));
    assert_eq!(labels["sync"]["mode"], "snapshot");
    browser
        .release(labels["subscriptionId"].as_str().unwrap())
        .await;
    let snapshot = browser
        .call(json!({"type":"fetch_workspaces_request","requestId":"workspaces","subscribe":{}}))
        .await;
    let workspace_owner = &snapshot["subscriptionId"];
    let project = &snapshot["entries"][0]["projectId"];
    writer.call(json!({"type":"workspace.title.set.request","requestId":"title","workspaceId":ws,"title":"  Changed  "})).await;
    let update = browser.next().await;
    assert_eq!(update["payload"]["subscriptionId"], *workspace_owner);
    assert_eq!(update["payload"]["workspace"]["name"], "Changed");
    writer
        .call(json!({"type":"archive_workspace_request","workspaceId":ws,"requestId":"archive"}))
        .await;
    let removal = timeout(WAIT, async {
        loop {
            let event = browser.next().await;
            if event["payload"]["kind"] == "remove" {
                break event;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(removal["type"], "workspace_update");
    assert_eq!(removal["payload"]["id"], ws);
    assert_eq!(removal["payload"]["emptyProject"]["projectId"], *project);
    browser.close().await;
    let mut reconnect = tcp(&server, Some(true)).await;
    let after = reconnect
        .call(json!({"type":"fetch_workspaces_request","requestId":"reconnect","subscribe":{}}))
        .await;
    assert_eq!(after["entries"], json!([]));
    assert_eq!(after["emptyProjects"][0]["projectId"], *project);
    assert_ne!(after["subscriptionId"], *workspace_owner);
    reconnect.close().await;
    peer.close().await;
    writer.close().await;
    server.shutdown().await.unwrap();
}

async fn watch_workspace_across_rename(
    client: &mut Client<TcpStream>,
    ws: &str,
) -> (String, String) {
    let watch = |id: &str| json!({"type":"fetch_workspaces_request","requestId":id,"subscribe":{},"page":{"limit":1}});
    let mut first = client.call(watch("observe")).await;
    let observer = first["subscriptionId"].as_str().unwrap().to_owned();
    let row = &mut first["entries"][0];
    assert_eq!(row["id"], ws);
    assert_eq!(row.get("title"), Some(&Value::Null));
    assert!(row.get("updatedAt").is_none());

    client
        .send(
            json!({"type":"workspace.title.set.request","requestId":"name",
        "workspaceId":ws,"title":"  初始 🌱  "}),
        )
        .await;
    for key in ["name", "title"] {
        row[key] = json!("初始 🌱");
    }
    row["project"]["workspaceName"] = json!("初始 🌱");
    assert_eq!(
        client.next().await,
        json!({"type":"workspace_update","payload":{
            "subscriptionId":observer,"kind":"upsert","workspace":row}})
    );
    assert_eq!(
        client.next().await,
        json!({"type":"workspace.title.set.response","payload":{
            "requestId":"name","workspaceId":ws,"accepted":true,"title":"初始 🌱","error":null}})
    );

    // The late subscriber starts at the same row that the first just received.
    let page = client.call(watch("watch")).await;
    let owner = page["subscriptionId"].as_str().unwrap().to_owned();
    assert_ne!(observer, owner);
    first["requestId"] = json!("watch");
    first["subscriptionId"] = json!(owner);
    assert_eq!(page, first);
    (observer, owner)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workspace_title_concurrent_renames_follow_commits_and_precede_their_socket_replies() {
    use std::collections::{BTreeMap, BTreeSet};

    let (home, repo, dispatcher, server) = fixture().await;
    let ws = workspace(&dispatcher, repo.path()).await;
    let mut client = tcp(&server, Some(true)).await;
    let (released, owner) = watch_workspace_across_rename(&mut client, &ws).await;

    // A rejected write must not enqueue a frame for either owner. The
    // surviving subscription must still deliver every subsequent rename.
    let file = home.path().join("projects/workspaces.json");
    let before = std::fs::read(&file).unwrap();
    let [mut named]: [Value; 1] = serde_json::from_slice(&before).unwrap();
    assert_eq!(named["workspaceId"], ws);
    assert_eq!(named["title"], "初始 🌱");
    let mut commits = dispatcher.storage().workspaces.subscribe_commits();
    let rejected = client
        .call(
            json!({"type":"workspace.title.set.request","requestId":"reject-rename",
            "workspaceId":"missing","title":"orphan"}),
        )
        .await;
    assert_eq!(
        rejected,
        json!({"requestId":"reject-rename","workspaceId":"missing","accepted":false,
            "title":null,"error":"Workspace not found"})
    );
    assert_eq!(std::fs::read(&file).unwrap(), before);
    assert!(commits.is_empty());
    client.release(&released).await;

    // The remaining 0.18 observer cannot see updatedAt. A same-title write
    // still commits, but its reply must be the very next frame.
    let retry = client
        .call(
            json!({"type":"workspace.title.set.request","requestId":"retry",
        "workspaceId":ws,"title":"初始 🌱"}),
        )
        .await;
    assert_eq!(
        retry,
        json!({"requestId":"retry","workspaceId":ws,
        "accepted":true,"title":"初始 🌱","error":null})
    );
    let commit = commits.try_recv().unwrap();
    let [paseo_storage::RegistryChange::Upsert(saved)] = commit.changes.as_slice() else {
        panic!("expected one committed retry");
    };
    named["updatedAt"] = saved["updatedAt"].clone();
    assert_eq!(saved.as_ref(), &named);
    let [on_disk]: [Value; 1] = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    assert_eq!(on_disk, named);

    let mut requests = BTreeMap::new();
    for i in 0..8 {
        let id = format!("rename-{i}");
        let title = format!("Title {i}");
        client
            .send(json!({"type":"workspace.title.set.request","requestId":id,
            "workspaceId":ws,"title":title}))
            .await;
        requests.insert(id, title);
    }

    // Concurrent requests can acquire the lock in any order. Use the actual
    // commits for update order and correlate each reply with its own update.
    let mut delivered = BTreeSet::new();
    let mut last_update = None;
    for _ in 0..2 * requests.len() {
        let message = client.next().await;
        let payload = &message["payload"];
        match message["type"].as_str() {
            Some("workspace_update") => {
                assert_eq!(payload["subscriptionId"], owner);
                assert_eq!(payload["kind"], "upsert");
                let commit = commits.try_recv().unwrap();
                let [paseo_storage::RegistryChange::Upsert(saved)] = commit.changes.as_slice()
                else {
                    panic!("expected one committed workspace");
                };
                let row = &payload["workspace"];
                assert_eq!(saved["workspaceId"], ws);
                assert_eq!(row["id"], ws);
                assert_eq!(row["title"], saved["title"]);
                assert_eq!(row["name"], row["title"]);
                assert_eq!(row["project"]["workspaceName"], row["title"]);
                assert!(delivered.insert(row["title"].as_str().unwrap().to_owned()));
                last_update = Some((Arc::clone(saved), row.clone()));
            }
            Some("workspace.title.set.response") => {
                let title = requests
                    .remove(payload["requestId"].as_str().unwrap())
                    .unwrap();
                assert_eq!(payload["accepted"], true);
                assert_eq!(payload["workspaceId"], ws);
                assert_eq!(payload["title"], title);
                assert!(
                    delivered.remove(&title),
                    "reply preceded update for {title}"
                );
            }
            _ => panic!("unexpected workspace frame: {message}"),
        }
    }
    assert!(requests.is_empty() && delivered.is_empty());
    assert!(matches!(
        commits.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    client.release(&owner).await;
    // Read back without a subscription. The last commit determines the title,
    // even when the final RPC reply belongs to an earlier rename.
    let (last_commit, last_row) = last_update.unwrap();
    let read = client
        .call(json!({"type":"fetch_workspaces_request","requestId":"read-back"}))
        .await;
    assert!(read.get("subscriptionId").is_none());
    assert_eq!(read["entries"], json!([last_row]));
    let [saved]: [Value; 1] = serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
    assert_eq!(&saved, last_commit.as_ref());
    client.close().await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipelined_legacy_directory_replacement_and_release_follow_socket_order() {
    let (_home, repo, dispatcher, server) = fixture().await;
    let workspace_id = workspace(&dispatcher, repo.path()).await;
    let mut client = tcp(&server, Some(false)).await;
    client.status_update("main", 1).await;

    // Legacy clients know the ID before the snapshot arrives. They can replace
    // a query and release the replacement without waiting for either response.
    for id in ["first", "replacement"] {
        client
            .send(json!({
                "type":"fetch_agents_request", "requestId":id,
                "subscribe":{"subscriptionId":id}, "filter":{"workspaceId":workspace_id}
            }))
            .await;
    }
    client.send(json!({
        "type":"subscription.release.request", "requestId":"release", "subscriptionId":"replacement"
    })).await;
    for (request, subscription) in [
        ("first", "first"),
        ("replacement", "replacement"),
        ("release", "replacement"),
    ] {
        let message = client.next().await;
        assert_eq!(message["payload"]["requestId"], request, "{message}");
        assert_eq!(message["payload"]["subscriptionId"], subscription);
    }
    let created = dispatcher
        .dispatch(json!({
            "type":"agent.create.request", "requestId":"after-release", "workspaceId":workspace_id,
            "config":{"provider":"pi", "cwd":repo.path(), "title":"After release"}
        }))
        .await;
    assert_eq!(created["type"], "agent.create.response", "{created}");
    client.quiet().await;
    client.close().await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn negotiated_owned_events_have_two_ids_source_isolation_and_release_fences() {
    let (home, repo, dispatcher, server) = fixture().await;
    workspace(&dispatcher, repo.path()).await;
    let mut client = tcp(&server, Some(true)).await;
    let mut peer = unix(home.path(), Some(true)).await;
    client.quiet().await;
    peer.quiet().await;
    for id in ["a", "b"] {
        client.send(json!({"type":"session.events.set_subscription.request","requestId":id,"events":["checkout_status_update"]})).await;
    }
    let mut ids = std::collections::BTreeMap::new();
    let mut snapshots = std::collections::BTreeSet::new();
    while ids.len() < 2 || snapshots.len() < 2 {
        let message = client.next().await;
        let payload = &message["payload"];
        if message["type"] == "session.events.set_subscription.response" {
            ids.insert(
                payload["requestId"].as_str().unwrap().to_owned(),
                payload["subscriptionId"].as_str().unwrap().to_owned(),
            );
        } else {
            assert_eq!(message["type"], "checkout_status_update");
            assert_eq!(payload["currentBranch"], "main");
            snapshots.insert(payload["subscriptionId"].as_str().unwrap().to_owned());
        }
    }
    assert_eq!(snapshots, ids.values().cloned().collect());
    peer.release(&ids["a"]).await;
    client.release(&ids["a"]).await;
    client.release(&ids["a"]).await;
    rename(&dispatcher, repo.path(), "owned").await;
    let message = client.next().await;
    assert_eq!(message["type"], "checkout_status_update");
    assert_eq!(message["payload"]["subscriptionId"], ids["b"]);
    assert_eq!(message["payload"]["currentBranch"], "owned");
    client.release(&ids["b"]).await;
    rename(&dispatcher, repo.path(), "no-subscribers").await;
    client.quiet().await;
    peer.quiet().await;
    client.close().await;
    peer.close().await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_unix_explicit_legacy_capability_keeps_implicit_events_and_reconnects() {
    let (home, repo, dispatcher, server) = fixture().await;
    let sub = repo.path().join("sub");
    tokio::fs::create_dir(&sub).await.unwrap();
    let ids = [
        workspace(&dispatcher, repo.path()).await,
        workspace(&dispatcher, &sub).await,
    ];
    // Explicit legacy negotiation keeps the broadcast-era replacement contract.
    let mut a = tcp(&server, Some(false)).await;
    let mut b = unix(home.path(), Some(false)).await;
    let initial = a.status_update("main", 2).await;
    assert_ne!(initial[0]["cwd"], initial[1]["cwd"]);
    b.status_update("main", 2).await;
    let prior = a.observe("a").await;
    let current = a.observe("a-replaced").await;
    assert_ne!(prior, current);
    a.release(&prior).await;
    // Releasing another source's ID is harmless.
    b.release(&current).await;
    rename(&dispatcher, &sub, "renamed").await;
    a.status_update("renamed", 2).await;
    b.status_update("renamed", 2).await;
    until(|| {
        ids.iter()
            .all(|id| dispatcher.storage().workspaces.get(id).unwrap()["branch"] == "renamed")
    })
    .await;
    a.release(&current).await;
    rename(&dispatcher, repo.path(), "released-listeners").await;
    a.status_update("released-listeners", 2).await;
    b.status_update("released-listeners", 2).await;
    until(|| {
        ids.iter().all(|id| {
            dispatcher.storage().workspaces.get(id).unwrap()["branch"] == "released-listeners"
        })
    })
    .await;
    a.close().await;
    b.close().await;
    // Close acknowledgement has no domain-cleanup ACK; allow session teardown.
    tokio::time::sleep(Duration::from_millis(150)).await;
    rename(&dispatcher, repo.path(), "offline").await;
    tokio::time::sleep(Duration::from_millis(650)).await;
    assert!(ids.iter().all(
        |id| dispatcher.storage().workspaces.get(id).unwrap()["branch"] == "released-listeners"
    ));
    let mut b = unix(home.path(), Some(false)).await;
    b.status_update("offline", 2).await;
    until(|| {
        ids.iter()
            .all(|id| dispatcher.storage().workspaces.get(id).unwrap()["branch"] == "offline")
    })
    .await;
    b.close().await;
    server.shutdown().await.unwrap();
    let restarted = SessionDispatcher::open(home.path()).await.unwrap();
    assert!(
        ids.iter()
            .all(|id| restarted.storage().workspaces.get(id).unwrap()["branch"] == "offline")
    );
    restarted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_and_missing_client_capability_keep_implicit_demand_after_release() {
    let (home, repo, dispatcher, server) = fixture().await;
    workspace(&dispatcher, repo.path()).await;
    let mut legacy = tcp(&server, Some(false)).await;
    let mut missing = unix(home.path(), None).await;
    legacy.status_update("main", 1).await;
    missing.status_update("main", 1).await;
    let prior = legacy.observe("explicit").await;
    legacy.call(json!({"type":"session.events.set_subscription.request","requestId":"empty","events":[]})).await;
    legacy.release(&prior).await;
    rename(&dispatcher, repo.path(), "legacy").await;
    legacy.status_update("legacy", 1).await;
    missing.status_update("legacy", 1).await;
    legacy.quiet().await;
    legacy.close().await;
    missing.close().await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipelined_legacy_controls_replace_one_slot_and_preserve_peer_delivery() {
    let (home, repo, dispatcher, server) = fixture().await;
    let mut client = tcp(&server, Some(false)).await;
    // No workspaces yet: check exact socket ACK order without status traffic.
    // More than 32 registrations must still fit the legacy replacement slot.
    let mut ids = std::collections::HashSet::new();
    // Exercise 40 replacements, in pipelined groups below the 32-frame transport
    // capacity. An undrained 40-frame burst is allowed to close a slow reader;
    // that is independent of the owned-subscription limit tested here.
    for start in (0..40).step_by(10) {
        for n in start..start + 10 {
            client.send(json!({"type":"session.events.set_subscription.request","requestId":format!("owner-{n}"),"events":[]})).await;
        }
        for n in start..start + 10 {
            let response = client.next().await;
            assert_eq!(response["type"], "session.events.set_subscription.response");
            assert_eq!(response["payload"]["requestId"], format!("owner-{n}"));
            assert!(
                ids.insert(
                    response["payload"]["subscriptionId"]
                        .as_str()
                        .unwrap()
                        .to_owned()
                )
            );
        }
    }
    client.release(ids.iter().next().unwrap()).await;
    workspace(&dispatcher, repo.path()).await;
    client.status_update("main", 1).await;
    client.send(json!({"type":"session.events.set_subscription.request","requestId":"unsupported","events":["plugin.notification"]})).await;
    let error = client.next().await;
    assert_eq!(error["type"], "rpc_error");
    assert_eq!(error["payload"]["code"], "UNSUPPORTED_REQUEST");
    rename(&dispatcher, repo.path(), "still-active").await;
    client.status_update("still-active", 1).await;
    let mut peer = unix(home.path(), Some(false)).await;
    peer.status_update("still-active", 1).await;
    assert!(
        peer.call(json!({"type":"project.list.request","requestId":"healthy"}))
            .await["projects"]
            .is_array()
    );
    client.close().await;
    peer.close().await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn project_removal_emits_removed_project_id_without_empty_project() {
    let (_home, repo, dispatcher, server) = fixture().await;
    let info = dispatcher.initial_state();
    assert_eq!(info["payload"]["features"]["projectList"], json!(true));
    assert_eq!(info["payload"]["features"]["projectRemove"], json!(true));
    let ws = workspace(&dispatcher, repo.path()).await;
    let mut browser = tcp(&server, Some(true)).await;
    let mut writer = tcp(&server, Some(true)).await;
    let snapshot = browser
        .call(json!({"type":"fetch_workspaces_request","requestId":"workspaces","subscribe":{}}))
        .await;
    let project = snapshot["entries"][0]["projectId"]
        .as_str()
        .unwrap()
        .to_owned();
    let removed = writer
        .call(json!({"type":"project.remove.request","requestId":"rm","projectId":project}))
        .await;
    assert_eq!(removed["accepted"], json!(true));
    assert_eq!(removed["removedWorkspaceIds"], json!([ws]));
    let removal = timeout(WAIT, async {
        loop {
            let event = browser.next().await;
            if event["type"] == "workspace_update" && event["payload"]["kind"] == "remove" {
                break event;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(removal["payload"]["id"], ws);
    assert_eq!(removal["payload"]["removedProjectId"], json!(project));
    assert!(
        removal["payload"].get("emptyProject").is_none()
            || removal["payload"]["emptyProject"].is_null(),
        "project removal must not emit phantom emptyProject: {removal}"
    );
    browser.close().await;
    writer.close().await;
    server.shutdown().await.unwrap();
}
