//! v0.21 openProject over authenticated, ephemeral loopback sessions.
use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    server::{SessionServer, SessionServerConfig},
};
use paseo_protocol::DaemonSessionMessage;
use serde_json::{Value, json};
use std::{path::Path, sync::Arc, time::Duration};
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

const WAIT: Duration = Duration::from_secs(8);
struct Daemon {
    dispatcher: Arc<SessionDispatcher>,
    server: SessionServer,
    token: String,
}

impl Daemon {
    async fn start(home: &Path) -> Self {
        let dispatcher = SessionDispatcher::open(home).await.unwrap();
        let token = dispatcher
            .storage()
            .home
            .rotate_local_credential()
            .await
            .unwrap();
        let mut config = SessionServerConfig::default();
        config.transport.listen = "127.0.0.1:0".parse().unwrap();
        let server = SessionServer::bind(
            config,
            dispatcher.clone(),
            LocalCredential::load(home).await.unwrap(),
        )
        .await
        .unwrap();
        assert!(server.local_addr().ip().is_loopback());
        assert_ne!(server.local_addr().port(), 6767);
        Self {
            dispatcher,
            server,
            token,
        }
    }

    async fn socket(&self) -> Client {
        let addr = self.server.local_addr();
        let stream = TcpStream::connect(addr).await.unwrap();
        Client(
            client_async(format!("ws://{addr}/"), stream)
                .await
                .unwrap()
                .0,
        )
    }

    async fn connect(&self, name: &str) -> Client {
        let mut client = self.socket().await;
        let hello = json!({"type":"hello","protocolVersion":1,"clientId":name,"clientType":"browser",
            "auth":{"kind":"localCredential","token":self.token},"capabilities":{"owned_subscriptions":true}});
        client
            .0
            .send(Message::text(hello.to_string()))
            .await
            .unwrap();
        let info = client.next().await;
        assert_eq!(info["payload"]["status"], "server_info");
        assert!(
            info["payload"]["permissions"]
                .as_array()
                .unwrap()
                .contains(&json!("workspace.manage"))
        );
        client
    }

    async fn stop(self) {
        self.server.shutdown().await.unwrap();
        self.dispatcher.shutdown().await;
    }
}

struct Client(WebSocketStream<TcpStream>);
impl Client {
    async fn send(&mut self, request: Value) {
        let frame = json!({"type":"session","message":request});
        self.0.send(Message::text(frame.to_string())).await.unwrap();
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

    // Deliberately don't skip events: a client without subscriptions must not
    // receive a workspace.create-style unsolicited upsert on openProject.
    async fn call(&mut self, request: Value, response_type: &str) -> Value {
        let id = request["requestId"].clone();
        self.send(request).await;
        let response = self.next().await;
        assert_eq!(response["type"], response_type, "{response}");
        assert_eq!(response["payload"]["requestId"], id);
        response["payload"].clone()
    }

    async fn open(&mut self, id: &str, cwd: &Path) -> Value {
        let payload = self
            .call(
                json!({"type":"open_project_request","requestId":id,"cwd":cwd}),
                "open_project_response",
            )
            .await;
        let workspace = &payload["workspace"];
        assert_eq!(
            payload,
            json!({"requestId":id,"workspace":workspace,"error":null})
        );
        assert!(workspace["id"].as_str().is_some_and(|s| !s.is_empty()));
        assert!(
            workspace["projectId"]
                .as_str()
                .is_some_and(|s| !s.is_empty())
        );
        assert_eq!(workspace["status"], "done");
        for field in ["activityAt", "statusEnteredAt", "setupStatus", "diffStat"] {
            assert_eq!(workspace.get(field), Some(&Value::Null), "{field}");
        }
        assert_eq!(workspace["project"]["projectKey"], workspace["projectId"]);
        assert_eq!(
            workspace["project"]["checkout"]["cwd"],
            workspace["workspaceDirectory"]
        );
        workspace.clone()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_first_open_repeats_same_names_and_restart_keep_exact_identity() {
    let home = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let a = root.path().join("a/same");
    let b = root.path().join("b/same");
    for dir in [&a, &b] {
        std::fs::create_dir_all(dir).unwrap();
    }
    let daemon = Daemon::start(home.path()).await;
    let mut one = daemon.connect("first").await;
    let mut two = daemon.connect("parallel").await;
    let alias = a.join("../same");
    let (first, parallel) = tokio::join!(one.open("first", &a), two.open("alias", &alias));
    assert_eq!(first, parallel);
    let second = one.open("second", &b).await;
    for (workspace, path) in [(&first, &a), (&second, &b)] {
        assert_eq!(workspace["workspaceDirectory"], json!(path));
        assert_eq!(workspace["projectRootPath"], json!(path));
        assert_eq!(workspace["projectDisplayName"], "same");
        assert_eq!(workspace["workspaceKind"], "directory");
        assert_eq!(workspace["projectKind"], "non_git");
        assert_eq!(workspace["project"]["checkout"]["isGit"], false);
    }
    assert_ne!(first["id"], second["id"]);
    assert_ne!(first["projectId"], second["projectId"]);
    assert_eq!(one.open("repeat", &a).await, first);
    assert!(daemon.dispatcher.storage().agents.list_all().is_empty());
    drop((one, two));
    daemon.stop().await;

    let daemon = Daemon::start(home.path()).await;
    let mut client = daemon.connect("restart").await;
    // These reads precede any potential repair by another open.
    let projects = client
        .call(
            json!({"type":"project.list.request","requestId":"projects"}),
            "project.list.response",
        )
        .await;
    let page = client
        .call(
            json!({"type":"fetch_workspaces_request","requestId":"list"}),
            "fetch_workspaces_response",
        )
        .await;
    assert_eq!(projects["projects"].as_array().unwrap().len(), 2);
    let entries = page["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    for expected in [&first, &second] {
        assert!(entries.iter().any(|row| row["id"] == expected["id"]
            && row["projectId"] == expected["projectId"]
            && row["workspaceDirectory"] == expected["workspaceDirectory"]));
    }
    assert_eq!(client.open("b-again", &b).await, second);
    assert_eq!(client.open("a-again", &a).await, first);
    daemon.stop().await;
}

#[tokio::test]
async fn unauthenticated_malformed_and_invalid_paths_do_not_allocate() {
    let home = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let daemon = Daemon::start(home.path()).await;
    let mut unauthenticated = daemon.socket().await;
    unauthenticated
        .send(json!({"type":"open_project_request","requestId":"early","cwd":root.path()}))
        .await;
    let frame = timeout(WAIT, unauthenticated.0.next()).await.unwrap();
    assert!(matches!(
        frame,
        None | Some(Err(_)) | Some(Ok(Message::Close(_)))
    ));

    let mut client = daemon.connect("invalid").await;
    let malformed = client
        .call(
            json!({"type":"open_project_request","requestId":"bad","cwd":null}),
            "rpc_error",
        )
        .await;
    assert_eq!(malformed["code"], "INVALID_REQUEST");
    assert_eq!(malformed["requestType"], "open_project_request");
    let file = root.path().join("file");
    std::fs::write(&file, b"not a directory").unwrap();
    for (id, path) in [
        ("missing", root.path().join("absent")),
        ("file", file),
        ("empty", "".into()),
    ] {
        let payload = client
            .call(
                json!({"type":"open_project_request","requestId":id,"cwd":path}),
                "open_project_response",
            )
            .await;
        assert_eq!(
            payload,
            json!({"requestId":id,"workspace":null,"errorCode":"directory_not_found",
            "error":format!("Directory not found: {}", path.display())})
        );
    }
    assert!(daemon.dispatcher.storage().projects.list_all().is_empty());
    assert!(daemon.dispatcher.storage().workspaces.list_all().is_empty());
    daemon.stop().await;
}

#[tokio::test]
async fn failed_project_commit_is_not_misreported_as_a_missing_directory() {
    let home = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let daemon = Daemon::start(home.path()).await;
    let mut client = daemon.connect("storage-error").await;
    // Prevent the atomic rename in this isolated home; the requested cwd exists.
    std::fs::create_dir_all(home.path().join("projects/projects.json")).unwrap();
    let payload = client
        .call(
            json!({"type":"open_project_request","requestId":"io","cwd":root.path()}),
            "open_project_response",
        )
        .await;
    assert_eq!(
        payload,
        json!({"requestId":"io","workspace":null,"error":"Persistent storage operation failed"})
    );
    assert!(daemon.dispatcher.storage().projects.list_all().is_empty());
    assert!(daemon.dispatcher.storage().workspaces.list_all().is_empty());
    daemon.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscribed_upserts_are_scoped_and_unchanged_reopen_does_not_republish() {
    let home = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let daemon = Daemon::start(home.path()).await;
    let mut observer = daemon.connect("observer").await;
    let mut writer = daemon.connect("writer").await;
    let projects = observer
        .call(
            json!({"type":"session.events.set_subscription.request",
                   "requestId":"projects", "events":["project.update"]}),
            "session.events.set_subscription.response",
        )
        .await;
    let page = observer
        .call(
            json!({"type":"fetch_workspaces_request","requestId":"page","subscribe":{}}),
            "fetch_workspaces_response",
        )
        .await;
    assert_eq!(page["entries"], json!([]));
    assert!(page["subscriptionId"].is_string() && projects["subscriptionId"].is_string());
    let workspace = writer.open("write", root.path()).await;
    // Independent registry observers can publish in either order.
    let events = [observer.next().await, observer.next().await];
    for (kind, owner, key) in [
        ("workspace_update", &page, "workspace"),
        ("project.update", &projects, "project"),
    ] {
        let event = events.iter().find(|e| e["type"] == kind).unwrap();
        let update = &event["payload"];
        assert_eq!(update["kind"], "upsert");
        assert_eq!(update["subscriptionId"], owner["subscriptionId"]);
        assert_eq!(update[key]["projectId"], workspace["projectId"]);
        assert_eq!(update[key]["projectRootPath"], json!(root.path()));
        if key == "workspace" {
            assert_eq!(update[key]["id"], workspace["id"]);
        }
    }
    // A commit fence rather than a sleep: no duplicate disk writes or events.
    let mut project_commits = daemon.dispatcher.storage().projects.subscribe_commits();
    let mut workspace_commits = daemon.dispatcher.storage().workspaces.subscribe_commits();
    assert_eq!(writer.open("repeat", root.path()).await, workspace);
    use tokio::sync::broadcast::error::TryRecvError::Empty;
    assert!(matches!(project_commits.try_recv(), Err(Empty)));
    assert!(matches!(workspace_commits.try_recv(), Err(Empty)));
    observer
        .call(
            json!({"type":"project.list.request","requestId":"fence"}),
            "project.list.response",
        )
        .await;
    daemon.stop().await;
}

#[tokio::test]
async fn public_open_ignores_background_and_restores_archive_with_fresh_git_placement() {
    let home = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let daemon = Daemon::start(home.path()).await;
    let mut client = daemon.connect("restore").await;
    let background = client
        .call(
            json!({"type":"workspace.create.request","requestId":"private",
        "source":{"kind":"directory","path":root.path()},"background":true}),
            "workspace.create.response",
        )
        .await;
    assert_eq!(background["workspace"]["background"], true);
    let public = client.open("public", root.path()).await;
    assert_ne!(public["id"], background["workspace"]["id"]);
    assert_eq!(public["projectId"], background["workspace"]["projectId"]);
    let id = &public["id"];
    client
        .call(
            json!({"type":"workspace.title.set.request","requestId":"title",
                   "workspaceId":id,"title":"Keep me"}),
            "workspace.title.set.response",
        )
        .await;
    client
        .call(
            json!({"type":"archive_workspace_request","requestId":"hide","workspaceId":id}),
            "archive_workspace_response",
        )
        .await;
    // External Git changes are cached briefly. Restart to exercise persisted
    // archive selection and a cold probe without a timing-dependent sleep.
    drop(client);
    daemon.stop().await;
    let init = tokio::process::Command::new("/usr/bin/git")
        .current_dir(root.path())
        .env_clear()
        .env("HOME", root.path())
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .args(["init", "-q", "-b", "fixture"])
        .output()
        .await
        .unwrap();
    assert!(init.status.success());
    let daemon = Daemon::start(home.path()).await;
    let mut client = daemon.connect("restore-after-restart").await;
    let restored = client.open("restore", root.path()).await;
    assert_eq!(restored["id"], *id);
    assert_eq!(restored["projectId"], public["projectId"]);
    assert_eq!(restored["name"], "Keep me");
    assert_eq!(restored["workspaceKind"], "local_checkout");
    assert_eq!(restored["projectKind"], "git");
    assert_eq!(restored["project"]["checkout"]["currentBranch"], "fixture");
    assert_eq!(
        daemon.dispatcher.storage().workspaces.list_active().len(),
        2
    );
    daemon.stop().await;
}
