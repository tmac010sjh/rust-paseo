//! rp-3g: real loopback HTTP/WS and persisted project contracts. No models.
use std::{net::SocketAddr, sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::{LocalCredential, SessionAdmission},
    dispatch::SessionDispatcher,
    server::{SessionServer, SessionServerConfig},
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{Message, client::IntoClientRequest, http::header::SEC_WEBSOCKET_PROTOCOL},
};

const WAIT: Duration = Duration::from_secs(10);
// Public synthetic fixtures; do not print subprotocol or auth payloads.
const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const BEARER: &str = "paseo.bearer.synthetic";

async fn receive(socket: &mut WebSocketStream<TcpStream>) -> Value {
    timeout(WAIT, async {
        loop {
            let frame = socket
                .next()
                .await
                .expect("connection ended")
                .expect("frame rejected");
            if let Message::Text(text) = frame {
                return serde_json::from_str(&text).expect("JSON response");
            }
        }
    })
    .await
    .expect("response deadline")
}
async fn send(socket: &mut WebSocketStream<TcpStream>, message: Value) {
    socket
        .send(Message::text(message.to_string()))
        .await
        .expect("send failed");
}
async fn socket(address: SocketAddr, protocols: Option<&str>) -> WebSocketStream<TcpStream> {
    assert_ne!(address.port(), 6767);
    let mut request = format!("ws://{address}/ws").into_client_request().unwrap();
    if let Some(protocols) = protocols {
        request
            .headers_mut()
            .insert(SEC_WEBSOCKET_PROTOCOL, protocols.parse().unwrap());
    }
    let result = client_async(request, TcpStream::connect(address).await.unwrap()).await;
    assert!(result.is_ok(), "strict WebSocket upgrade failed");
    let (socket, response) = result.ok().unwrap();
    if let Some(protocols) = protocols {
        assert!(
            response
                .headers()
                .get(SEC_WEBSOCKET_PROTOCOL)
                .is_some_and(|selected| protocols
                    .split(',')
                    .any(|p| p.trim().as_bytes() == selected.as_bytes())),
            "server must select a requested protocol"
        );
    } else {
        assert!(!response.headers().contains_key(SEC_WEBSOCKET_PROTOCOL));
    }
    socket
}
async fn raw_upgrade(address: SocketAddr, headers: &str) -> (u16, Option<String>) {
    assert_ne!(address.port(), 6767);
    let mut stream = TcpStream::connect(address).await.unwrap();
    let request = format!(
        "GET /ws HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n{headers}\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    timeout(WAIT, async {
        while !response.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            if stream.read(&mut byte).await.unwrap() == 0 {
                break;
            }
            response.push(byte[0]);
            assert!(response.len() <= 16384);
        }
    })
    .await
    .unwrap();
    let response = String::from_utf8(response).unwrap();
    let status = response
        .split_ascii_whitespace()
        .nth(1)
        .unwrap_or("0")
        .parse()
        .unwrap();
    let selected = response.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("sec-websocket-protocol")
            .then(|| value.trim().to_owned())
    });
    (status, selected)
}

#[tokio::test]
async fn protocol_selection_matches_node_order_with_and_without_password() {
    for password in [false, true] {
        let home = tempfile::tempdir().unwrap();
        let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
        let credential = LocalCredential::from_token(TOKEN).unwrap();
        let mut config = json!({"daemon":{"auth":{"mode":"nodeCompatible"}}});
        if password {
            config["daemon"]["auth"]["password"] =
                json!(bcrypt::hash("synthetic-password", 4).unwrap());
        }
        let admission = SessionAdmission::from_config(Some(&config), credential).unwrap();
        let server = SessionServer::bind_with_admission(
            SessionServerConfig::default(),
            dispatcher.clone(),
            Arc::new(admission),
            None,
        )
        .await
        .unwrap();
        for (header, first, bearer) in [
            ("", None, None),
            (
                "Sec-WebSocket-Protocol: ordinary\r\n",
                Some("ordinary"),
                None,
            ),
            (
                "Sec-WebSocket-Protocol: ordinary, paseo.bearer.synthetic, last\r\n",
                Some("ordinary"),
                Some(BEARER),
            ),
            (
                "Sec-WebSocket-Protocol: paseo.bearer.a.b, paseo.bearer.other\r\n",
                Some("paseo.bearer.a.b"),
                Some("paseo.bearer.a.b"),
            ),
            (
                "Sec-WebSocket-Protocol: paseo.bearer\r\n",
                Some("paseo.bearer"),
                None,
            ),
            (
                "Sec-WebSocket-Protocol: paseo.bearer.\r\n",
                Some("paseo.bearer."),
                Some("paseo.bearer."),
            ),
            (
                "Sec-WebSocket-Protocol: ordinary\r\nSec-WebSocket-Protocol: paseo.bearer.synthetic\r\n",
                Some("ordinary"),
                Some(BEARER),
            ),
        ] {
            let (status, selected) = raw_upgrade(server.local_addr(), header).await;
            assert_eq!(status, 101);
            assert!(
                selected.as_deref() == if password { bearer } else { first },
                "protocol selection order differs"
            );
        }
        for invalid in [
            "",
            ",ordinary",
            "ordinary,",
            "ordinary,,last",
            "ordinary, ordinary",
            "ordinary, bad/value",
            "ordinary, bad value",
            "ordinary, \"quoted\"",
            "ordinary, paseo.bearer.synthetic, ordinary",
        ] {
            let (status, selected) = raw_upgrade(
                server.local_addr(),
                &format!("Sec-WebSocket-Protocol: {invalid}\r\n"),
            )
            .await;
            assert_eq!(status, 400, "invalid protocol list must fail before 101");
            assert!(selected.is_none());
        }
        let (status, _) = raw_upgrade(
            server.local_addr(),
            "Sec-WebSocket-Protocol: same\r\nSec-WebSocket-Protocol: same\r\n",
        )
        .await;
        assert_eq!(status, 400);
        server.shutdown().await.unwrap();
        dispatcher.shutdown().await;
    }
}

#[tokio::test]
async fn strict_upgrade_never_substitutes_for_hello_authentication() {
    let home = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let server = SessionServer::bind(
        SessionServerConfig::default(),
        dispatcher.clone(),
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap();
    for protocols in [None, Some(BEARER), Some("first, paseo.bearer.synthetic")] {
        for (auth, rejection) in [
            (None, Some("password_required")),
            (
                Some(json!({"kind":"localCredential","token":"wrong"})),
                Some("incorrect_password"),
            ),
            (Some(json!({"kind":"localCredential","token":TOKEN})), None),
        ] {
            let mut socket = socket(server.local_addr(), protocols).await;
            let mut hello = json!({"type":"hello","clientId":"hosted-fixture","clientType":"browser","protocolVersion":1});
            if let Some(auth) = auth {
                hello["auth"] = auth;
            }
            send(&mut socket, hello).await;
            let response = receive(&mut socket).await;
            if let Some(reason) = rejection {
                assert_eq!(response["type"], "hello.rejected");
                assert_eq!(response["reason"], reason);
            } else {
                assert_eq!(response["message"]["payload"]["status"], "server_info");
                send(&mut socket, json!({"type":"session","message":{"type":"project.list.request","requestId":"authenticated"}})).await;
                assert_eq!(
                    receive(&mut socket).await["message"]["type"],
                    "project.list.response"
                );
            }
        }
    }
    // Even a selected bearer plus an RPC (without hello) cannot mutate storage.
    let mut unauthenticated = socket(server.local_addr(), Some(BEARER)).await;
    send(&mut unauthenticated, json!({"type":"session","message":{"type":"project.add.request","requestId":"untrusted","cwd":home.path()}})).await;
    let result = timeout(WAIT, unauthenticated.next()).await.unwrap();
    assert!(matches!(
        result,
        None | Some(Err(_)) | Some(Ok(Message::Close(_)))
    ));
    assert!(dispatcher.storage().projects.list_all().is_empty());
    server.shutdown().await.unwrap();
    dispatcher.shutdown().await;
}

async fn authenticate(socket: &mut WebSocketStream<TcpStream>) {
    send(socket, json!({"type":"hello","clientId":"project-fixture","clientType":"browser","protocolVersion":1,"auth":{"kind":"localCredential","token":TOKEN}})).await;
    assert_eq!(
        receive(socket).await["message"]["payload"]["status"],
        "server_info"
    );
}
async fn rpc(socket: &mut WebSocketStream<TcpStream>, request: Value) -> Value {
    let id = request["requestId"].clone();
    send(socket, json!({"type":"session","message":request})).await;
    loop {
        let response = receive(socket).await;
        if response["message"]["payload"]["requestId"] == id {
            let response = response["message"].clone();
            assert!(
                serde_json::from_value::<paseo_protocol::DaemonSessionMessage>(response.clone())
                    .is_ok(),
                "response schema"
            );
            return response;
        }
    }
}
fn git(cwd: &std::path::Path, args: &[&str]) {
    let output = std::process::Command::new("/usr/bin/git")
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", cwd)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_AUTHOR_NAME", "Fixture")
        .env("GIT_AUTHOR_EMAIL", "fixture@example.invalid")
        .env("GIT_COMMITTER_NAME", "Fixture")
        .env("GIT_COMMITTER_EMAIL", "fixture@example.invalid")
        .current_dir(cwd)
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(output.status.success(), "isolated Git fixture failed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn actual_project_rpc_concurrency_exact_subdirectories_and_persisted_workspace_references() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path().join("home");
    let repo = temp.path().join("project 空格");
    let sub = repo.join("selected");
    std::fs::create_dir_all(&sub).unwrap();
    std::fs::write(sub.join("content"), "fixture").unwrap();
    git(&repo, &["init", "-b", "main"]);
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-m", "base"]);
    let alias = temp.path().join("alias");
    std::os::unix::fs::symlink(&sub, &alias).unwrap();
    let dispatcher = SessionDispatcher::open(&home).await.unwrap();
    let server = SessionServer::bind(
        SessionServerConfig::default(),
        dispatcher.clone(),
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap();
    let address = server.local_addr();
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..24 {
        let path = if i % 2 == 0 {
            sub.clone()
        } else {
            alias.clone()
        };
        tasks.spawn(async move {
            let mut socket = socket(address, Some(BEARER)).await;
            authenticate(&mut socket).await;
            let response = rpc(&mut socket, json!({"type":"project.add.request","requestId":format!("add-{i}"),"cwd":path,"futureField":true})).await;
            assert_eq!(response["type"], "project.add.response");
            assert!(response["payload"]["error"].is_null());
            response["payload"]["project"].clone()
        });
    }
    let mut added = Vec::new();
    while let Some(task) = timeout(WAIT, tasks.join_next()).await.unwrap() {
        added.push(task.unwrap());
    }
    assert!(added.iter().all(|p| p == &added[0]));
    let project = &added[0];
    assert_eq!(project["projectRootPath"], json!(sub));
    assert_eq!(project["projectKind"], "git");
    assert!(project["projectId"].as_str().unwrap().starts_with("prj_"));
    assert_eq!(dispatcher.storage().projects.list_all().len(), 1);
    assert!(dispatcher.storage().workspaces.list_all().is_empty());
    let mut socket = socket(address, None).await;
    authenticate(&mut socket).await;
    let root_project = rpc(
        &mut socket,
        json!({"type":"project.add.request","requestId":"root","cwd":repo}),
    )
    .await["payload"]["project"]
        .clone();
    assert_ne!(project["projectId"], root_project["projectId"]);
    let listed = rpc(
        &mut socket,
        json!({"type":"project.list.request","requestId":"list"}),
    )
    .await;
    assert_eq!(listed["payload"]["projects"].as_array().unwrap().len(), 2);
    let ws = rpc(&mut socket, json!({"type":"workspace.create.request","requestId":"ws","source":{"kind":"directory","path":sub,"projectId":project["projectId"]}})).await["payload"]["workspace"].clone();
    assert_eq!(ws["projectId"], project["projectId"]);
    assert_eq!(ws["projectRootPath"], json!(sub));
    // Existing legacy SDK callers may omit projectId and still reuse placement.
    let reused = rpc(&mut socket, json!({"type":"workspace.create.request","requestId":"reuse","source":{"kind":"directory","path":alias}})).await;
    assert_eq!(reused["payload"]["workspace"]["id"], ws["id"]);
    let worktree = rpc(&mut socket, json!({"type":"workspace.create.request","requestId":"worktree","source":{"kind":"worktree","projectId":project["projectId"],"branchName":"selected-worktree","baseBranch":"main"}})).await;
    let wt = &worktree["payload"]["workspace"];
    assert_eq!(wt["projectId"], project["projectId"]);
    assert!(std::path::Path::new(wt["workspaceDirectory"].as_str().unwrap()).ends_with("selected"));
    assert!(
        std::path::Path::new(wt["workspaceDirectory"].as_str().unwrap())
            .join("content")
            .is_file()
    );
    // Unknown persisted metadata survives an allocation/reopen; IDs are never re-derived.
    let mut stored = (*dispatcher
        .storage()
        .projects
        .get(project["projectId"].as_str().unwrap())
        .unwrap())
    .clone();
    stored["futureMetadata"] = json!({"keep":true});
    dispatcher.storage().projects.upsert(stored).await.unwrap();
    drop(socket);
    server.shutdown().await.unwrap();
    dispatcher.shutdown().await;
    drop(dispatcher);
    let reopened = SessionDispatcher::open(&home).await.unwrap();
    let repeated = reopened
        .dispatch(json!({"type":"project.add.request","requestId":"reopen","cwd":sub}))
        .await;
    assert_eq!(repeated["payload"]["project"], *project);
    assert_eq!(
        reopened
            .storage()
            .projects
            .get(project["projectId"].as_str().unwrap())
            .unwrap()["futureMetadata"]["keep"],
        true
    );
    let list = reopened
        .dispatch(json!({"type":"fetch_workspaces_request","requestId":"workspaces"}))
        .await;
    let entries = list["payload"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    assert!(
        entries
            .iter()
            .all(|entry| entry["projectId"] == project["projectId"])
    );
    reopened.shutdown().await;
}

#[tokio::test]
async fn project_and_workspace_errors_do_not_allocate_resources_or_change_existing_identity() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path().join("home");
    let first = temp.path().join("first");
    let second = temp.path().join("second");
    std::fs::create_dir(&first).unwrap();
    std::fs::create_dir(&second).unwrap();
    let file = temp.path().join("file");
    std::fs::write(&file, "not a directory").unwrap();
    let dispatcher = SessionDispatcher::open(&home).await.unwrap();
    for cwd in [
        json!(temp.path().join("absent")),
        json!(file),
        json!(""),
        json!("bad\u{0}path"),
        json!(null),
        json!(12),
    ] {
        let response = dispatcher
            .dispatch(json!({"type":"project.add.request","requestId":"bad","cwd":cwd}))
            .await;
        assert!(response["type"] == "rpc_error" || response["payload"]["project"].is_null());
        assert!(dispatcher.storage().projects.list_all().is_empty());
        assert!(dispatcher.storage().workspaces.list_all().is_empty());
    }
    let project = dispatcher
        .dispatch(json!({"type":"project.add.request","requestId":"first","cwd":first}))
        .await["payload"]["project"]
        .clone();
    // Kind refresh retains the ID and preserves unknown metadata.
    git(&first, &["init", "-b", "main"]);
    // External Git edits become visible after the existing bounded cache expires
    // or on reopen; use reopen here without a timing-dependent sleep.
    dispatcher.shutdown().await;
    drop(dispatcher);
    let dispatcher = SessionDispatcher::open(&home).await.unwrap();
    let refreshed = dispatcher
        .dispatch(json!({"type":"project.add.request","requestId":"refresh","cwd":first}))
        .await["payload"]["project"]
        .clone();
    assert_eq!(refreshed["projectId"], project["projectId"]);
    assert_eq!(refreshed["projectKind"], "git");
    for id in [json!("prj_unknown"), project["projectId"].clone()] {
        let response = dispatcher.dispatch(json!({"type":"workspace.create.request","requestId":"bad-reference","source":{"kind":"directory","path":second,"projectId":id}})).await;
        assert_eq!(response["type"], "rpc_error");
        assert_eq!(dispatcher.storage().projects.list_all().len(), 1);
        assert!(dispatcher.storage().workspaces.list_all().is_empty());
    }
    let created = dispatcher.dispatch(json!({"type":"workspace.create.request","requestId":"known-id","source":{"kind":"directory","path":first}})).await;
    let workspace_id = created["payload"]["workspace"]["id"].clone();
    let response = dispatcher.dispatch(json!({"type":"workspace.create.request","requestId":"conflict","workspaceId":workspace_id,"source":{"kind":"directory","path":second}})).await;
    assert_eq!(response["type"], "rpc_error");
    assert_eq!(dispatcher.storage().projects.list_all().len(), 1);
    assert_eq!(dispatcher.storage().workspaces.list_all().len(), 1);
    dispatcher.shutdown().await;
}
