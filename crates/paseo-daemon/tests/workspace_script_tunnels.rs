//! Real WS, PTY and TCP. Only the synthetic peer and temporary state are used.
use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::{LocalCredential, SessionAdmission},
    auth_admission::AdmissionPolicy,
    dispatch::SessionDispatcher,
    server::{SessionServer, SessionServerConfig},
};
use serde_json::{Value, json};
use std::{
    fs,
    net::SocketAddr,
    os::unix::fs::{PermissionsExt, symlink},
    path::PathBuf,
    process::Command,
    sync::Arc,
    time::Duration,
};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{sleep, timeout},
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
const WORKSPACE: &str = "wks_0123456789abcdef";
const SYNTHETIC: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

struct Fixture {
    _root: TempDir,
    home: PathBuf,
    cwd: PathBuf,
    program: PathBuf,
}
impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let cwd = root.path().join("workspace");
        fs::create_dir(&home).unwrap();
        fs::create_dir(&cwd).unwrap();
        let program = root.path().join("service");
        fs::write(&program, include_bytes!("workspace_script_tunnels/peer.py")).unwrap();
        fs::set_permissions(&program, fs::Permissions::from_mode(0o700)).unwrap();
        let policy = home.join("workspace-services.json");
        fs::write(
            &policy,
            json!([{"workspaceId":WORKSPACE,"cwd":cwd,"scriptName":"web","argv":[program]}])
                .to_string(),
        )
        .unwrap();
        fs::set_permissions(&policy, fs::Permissions::from_mode(0o600)).unwrap();
        fs::write(
            cwd.join("paseo.json"),
            json!({"scripts":{"web":{"type":"service","command":program}}}).to_string(),
        )
        .unwrap();
        Self {
            _root: root,
            home,
            cwd,
            program,
        }
    }

    async fn serve(&self) -> SessionServer {
        let dispatcher = SessionDispatcher::open(&self.home).await.unwrap();
        // Restart reopens the same home. Replay the original workspace creation.
        let created = dispatcher
            .dispatch(json!({
                "type":"workspace.create.request", "requestId":"create",
                "idempotencyKey":"tunnel-fixture", "workspaceId":WORKSPACE,
                "source":{"kind":"directory","path":self.cwd}
            }))
            .await;
        assert_eq!(
            created["payload"]["workspace"]["id"], WORKSPACE,
            "{created}"
        );
        Self::bind(dispatcher).await
    }

    async fn reopen(&self) -> SessionServer {
        let dispatcher = SessionDispatcher::open(&self.home).await.unwrap();
        let workspace = dispatcher.storage().workspaces.get(WORKSPACE).unwrap();
        assert_eq!(workspace["workspaceId"], WORKSPACE);
        assert_eq!(workspace["cwd"], json!(self.cwd));
        Self::bind(dispatcher).await
    }

    async fn bind(dispatcher: Arc<SessionDispatcher>) -> SessionServer {
        let denied = dispatcher.dispatch(call("tunnel.open")).await;
        assert_eq!(denied["payload"]["code"], "access_denied");
        let admission = SessionAdmission::NodeCompatible(AdmissionPolicy::new(
            None,
            Some(LocalCredential::from_token(SYNTHETIC).unwrap()),
            1.try_into().unwrap(),
        ));
        let mut cfg = SessionServerConfig::default();
        cfg.transport.listen = "127.0.0.1:0".parse().unwrap();
        SessionServer::bind_with_admission(cfg, dispatcher, Arc::new(admission), None)
            .await
            .unwrap()
    }

    async fn start(&self, socket: &mut Socket) -> Value {
        self.start_named(socket, "web", "ready").await
    }

    async fn start_named(&self, socket: &mut Socket, name: &str, marker: &str) -> Value {
        let _ = fs::remove_file(self.cwd.join(marker));
        let started = rpc(socket, call_named("start", name)).await;
        assert_eq!(started["script"]["lifecycle"], "running", "{started}");
        assert!(started["script"]["tunnel"].is_null());
        let port = started["script"]["port"].to_string();
        timeout(Duration::from_secs(5), async {
            while fs::read_to_string(self.cwd.join(marker)).ok().as_ref() != Some(&port) {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("peer did not bind its assigned port");
        started["script"].clone()
    }
}

async fn connect(server: &SessionServer, auth: bool) -> Socket {
    let (mut socket, _) = connect_async(format!("ws://{}/ws", server.local_addr()))
        .await
        .unwrap();
    let mut hello = json!({"type":"hello","protocolVersion":1,"clientType":"browser","clientId":uuid::Uuid::new_v4().to_string(),"capabilities":{"owned_subscriptions":true}});
    if auth {
        hello["auth"] = json!({"kind":"localCredential","token":SYNTHETIC});
    }
    socket.send(Message::text(hello.to_string())).await.unwrap();
    let info = receive(&mut socket, |m| m["payload"]["status"] == "server_info").await;
    assert_eq!(
        info["payload"]["features"]["frameCodecs"],
        json!(["deflate-raw"])
    );
    if auth {
        assert_eq!(info["payload"]["features"]["workspaceScriptTunnels"], true);
        assert!(
            info["payload"]["permissions"]
                .as_array()
                .unwrap()
                .contains(&json!("tunnel.manage"))
        );
        for feature in [
            "tunnelProviders",
            "workspaceScriptManagement",
            "routedNetworkTunnel",
        ] {
            assert!(info["payload"]["features"].get(feature).is_none());
        }
    } else {
        assert!(
            info["payload"]["features"]
                .get("workspaceScriptTunnels")
                .is_none()
        );
    }
    socket
}

fn call(action: &str) -> Value {
    call_named(action, "web")
}

fn call_named(action: &str, name: &str) -> Value {
    let mut request = json!({"type":format!("workspace.script.{action}.request"),"workspaceId":WORKSPACE,"requestId":uuid::Uuid::new_v4().to_string()});
    if action != "list" {
        request["scriptName"] = json!(name);
    }
    if action == "tunnel.open" {
        request["providerId"] = json!("loopback");
    }
    request
}

async fn receive(socket: &mut Socket, predicate: impl Fn(&Value) -> bool) -> Value {
    timeout(Duration::from_secs(8), async {
        loop {
            if let Message::Text(text) = socket.next().await.unwrap().unwrap() {
                assert!(paseo_protocol::decode_daemon(text.as_bytes()).is_ok());
                let frame: Value = serde_json::from_str(&text).unwrap();
                let message = &frame["message"];
                if predicate(message) {
                    return message.clone();
                }
            }
        }
    })
    .await
    .expect("missing response")
}
async fn rpc(socket: &mut Socket, message: Value) -> Value {
    socket
        .send(Message::text(
            json!({"type":"session","message":message}).to_string(),
        ))
        .await
        .unwrap();
    let received = receive(socket, |m| {
        m["payload"]["requestId"] == message["requestId"]
    })
    .await;
    if received["type"] != "rpc_error" {
        assert_eq!(
            received["type"],
            message["type"]
                .as_str()
                .unwrap()
                .replace("request", "response")
        );
    }
    received["payload"].clone()
}
fn address(payload: &Value) -> SocketAddr {
    let script = &payload["script"];
    let tunnel = &script["tunnel"];
    assert_eq!(tunnel["state"], "ready", "{payload}");
    let name = payload["scriptName"].as_str().unwrap();
    assert_eq!(script["scriptName"], name);
    assert_eq!(tunnel["exposureId"], format!("service:{WORKSPACE}:{name}"));
    assert_eq!(tunnel["stability"], "ephemeral");
    assert_eq!(tunnel["providerId"], "loopback");
    assert_eq!(tunnel["url"], script["proxyUrl"]);
    assert_eq!(tunnel["url"], script["publicProxyUrl"]);
    assert!(script["localProxyUrl"].is_null());
    let addr: SocketAddr = tunnel["url"]
        .as_str()
        .unwrap()
        .strip_prefix("http://")
        .unwrap()
        .parse()
        .unwrap();
    assert!(addr.ip().is_loopback());
    assert_ne!(addr.port(), script["port"].as_u64().unwrap() as u16);
    addr
}
async fn echo(addr: SocketAddr) {
    expect_echo(addr, b"echo-sample").await;
}

async fn expect_echo(addr: SocketAddr, expected: &[u8]) {
    timeout(Duration::from_secs(3), async {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(b"sample").await.unwrap();
        let mut output = vec![0; expected.len()];
        stream.read_exact(&mut output).await.unwrap();
        assert_eq!(output, expected);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_service_concurrency_events_disconnect_and_idempotent_close() {
    let f = Fixture::new();
    let server = f.serve().await;
    let mut first = connect(&server, true).await;
    let mut other = connect(&server, true).await;
    let mut observer = connect(&server, true).await;
    let sub=rpc(&mut observer,json!({"type":"session.events.set_subscription.request","requestId":"events","events":["script_status_update"]})).await;
    let started = f.start(&mut first).await;
    assert_eq!(
        rpc(&mut other, call("start")).await["error"],
        "Script 'web' is already running"
    );
    let mut unknown = call("tunnel.open");
    unknown["providerId"] = json!("unknown");
    assert_eq!(
        rpc(&mut other, unknown).await["error"],
        "Unknown tunnel provider: unknown"
    );
    let (a, b) = tokio::join!(
        rpc(&mut first, call("tunnel.open")),
        rpc(&mut other, call("tunnel.open"))
    );
    let (ok, duplicate) = if a["error"].is_null() { (a, b) } else { (b, a) };
    assert_eq!(
        duplicate["error"],
        format!("Tunnel exposure \"service:{WORKSPACE}:web\" is already active")
    );
    let addr = address(&ok);
    let connecting = receive(&mut observer, |m| {
        m["type"] == "script_status_update"
            && m["payload"]["scripts"][0]["tunnel"]["state"] == "connecting"
    })
    .await;
    assert_eq!(
        connecting["payload"]["subscriptionId"],
        sub["subscriptionId"]
    );
    assert!(connecting["payload"]["scripts"][0]["publicProxyUrl"].is_null());
    let update = receive(&mut observer, |m| {
        m["type"] == "script_status_update"
            && m["payload"]["scripts"][0]["tunnel"]["state"] == "ready"
    })
    .await;
    assert_eq!(update["payload"]["subscriptionId"], sub["subscriptionId"]);
    assert_eq!(update["payload"]["scripts"][0], ok["script"]);
    first.close(None).await.unwrap();
    other.close(None).await.unwrap();
    let mut guest = connect(&server, false).await;
    for action in ["stop", "tunnel.close"] {
        assert_eq!(rpc(&mut guest, call(action)).await["code"], "access_denied");
    }
    let kill = rpc(
        &mut guest,
        json!({"type":"kill_terminal_request","requestId":"kill","terminalId":started["terminalId"]}),
    )
    .await;
    assert_eq!(kill["success"], false);
    echo(addr).await;
    let mut rejoined = connect(&server, true).await;
    assert_eq!(
        rpc(&mut rejoined, call("list")).await["scripts"][0],
        ok["script"]
    );
    for _ in 0..2 {
        let closed = rpc(&mut rejoined, call("tunnel.close")).await;
        assert_eq!(closed["script"], started);
        assert!(TcpStream::connect(addr).await.is_err());
    }
    let closed = receive(&mut observer, |m| {
        m["type"] == "script_status_update" && m["payload"]["scripts"][0] == started
    })
    .await;
    assert_eq!(closed["payload"]["subscriptionId"], sub["subscriptionId"]);
    let addr = address(&rpc(&mut rejoined, call("tunnel.open")).await);
    echo(addr).await;
    assert_eq!(
        rpc(&mut rejoined, call("stop")).await["script"]["lifecycle"],
        "stopped"
    );
    assert!(TcpStream::connect(addr).await.is_err());
    assert_eq!(fs::read_to_string(f.cwd.join("starts")).unwrap(), "start\n");
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn releasing_a_mixed_subscription_preserves_the_other_script_owner() {
    async fn subscribe(socket: &mut Socket, id: &str, events: &[&str]) -> String {
        let response = rpc(
            socket,
            json!({"type":"session.events.set_subscription.request","requestId":id,"events":events}),
        )
        .await;
        response["subscriptionId"].as_str().unwrap().to_owned()
    }

    async fn next_update(socket: &mut Socket) -> (String, Value) {
        // Read every script update in wire order, including any misrouted ones.
        let update = receive(socket, |m| m["type"] == "script_status_update").await;
        let payload = &update["payload"];
        assert_eq!(payload["workspaceId"], WORKSPACE);
        assert_eq!(payload["scripts"].as_array().unwrap().len(), 1);
        (
            payload["subscriptionId"].as_str().unwrap().to_owned(),
            payload["scripts"][0].clone(),
        )
    }

    let f = Fixture::new();
    let server = f.serve().await;
    let mut owner = connect(&server, true).await;
    let started = f.start(&mut owner).await;
    let mut observer = connect(&server, true).await;
    let scripts = "script_status_update";
    let children = "agent.provider_subagents.update";
    let kept = subscribe(&mut observer, "scripts", &[scripts]).await;
    let mixed = subscribe(
        &mut observer,
        "mixed",
        &[
            scripts,
            children,
            "project.update",
            "providers_snapshot_update",
        ],
    )
    .await;
    let other = subscribe(&mut observer, "children", &[children]).await;
    assert!(kept != mixed && kept != other && mixed != other);

    let opened = rpc(&mut owner, call("tunnel.open")).await;
    let addr = address(&opened);
    for state in ["connecting", "ready"] {
        let (a, first) = next_update(&mut observer).await;
        let (b, second) = next_update(&mut observer).await;
        assert!((a == kept && b == mixed) || (a == mixed && b == kept));
        assert_eq!(first, second);
        assert_eq!(first["tunnel"]["state"], state);
    }
    let released = rpc(
        &mut observer,
        json!({"type":"subscription.release.request","requestId":"release","subscriptionId":mixed}),
    )
    .await;
    assert_eq!(released["subscriptionId"], mixed);
    echo(addr).await;

    let closed = rpc(&mut owner, call("tunnel.close")).await;
    assert_eq!(closed["script"], started);
    let reopened = rpc(&mut owner, call("tunnel.open")).await;
    echo(address(&reopened)).await;
    let stopped = rpc(&mut owner, call("stop")).await;
    assert_eq!(stopped["script"]["lifecycle"], "stopped");
    // Stop withdraws the exposure before publishing the terminal exit.
    for expected in [
        Some(&started),
        None,
        Some(&reopened["script"]),
        Some(&started),
        Some(&stopped["script"]),
    ] {
        let (id, script) = next_update(&mut observer).await;
        assert_eq!(id, kept);
        if let Some(expected) = expected {
            assert_eq!(&script, expected);
        } else {
            assert_eq!(script["tunnel"]["state"], "connecting");
        }
    }
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saturated_tunnel_queues_until_a_slot_is_free_and_drains_on_close() {
    let f = Fixture::new();
    let server = f.serve().await;
    let mut owner = connect(&server, true).await;
    let started = f.start(&mut owner).await;
    let addr = address(&rpc(&mut owner, call("tunnel.open")).await);
    timeout(Duration::from_secs(8), async {
        let mut active = Vec::new();
        let mut reply = [0; 6];
        for byte in b"12345678" {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            stream.write_u8(*byte).await.unwrap();
            stream.read_exact(&mut reply).await.unwrap();
            assert_eq!(&reply[..5], b"echo-");
            assert_eq!(reply[5], *byte);
            active.push(stream);
        }
        // A TCP handshake can complete in the listener backlog. Only the
        // service's reply proves the ninth stream got a forwarding slot.
        let mut queued = TcpStream::connect(addr).await.unwrap();
        queued.write_u8(b'9').await.unwrap();
        active[0].write_u8(b'a').await.unwrap();
        active[0].read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"echo-a");
        assert!(
            timeout(Duration::from_millis(150), queued.read_u8())
                .await
                .is_err()
        );
        drop(active.pop().unwrap());
        queued.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"echo-9");
        active.push(queued);
        let closed = rpc(&mut owner, call("tunnel.close")).await;
        assert_eq!(closed["script"], started);
        for mut stream in active {
            assert_eq!(stream.read(&mut reply).await.unwrap(), 0);
        }
        assert!(TcpStream::connect(addr).await.is_err());
    })
    .await
    .expect("forwarding budget or close failed to make progress");
    echo(address(&rpc(&mut owner, call("tunnel.open")).await)).await;
    assert_eq!(fs::read_to_string(f.cwd.join("starts")).unwrap(), "start\n");
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_services_in_one_workspace_forward_and_close_independently() {
    let f = Fixture::new();
    fs::write(
        f.home.join("workspace-services.json"),
        json!([
            {"workspaceId":WORKSPACE,"cwd":f.cwd,"scriptName":"web","argv":[f.program]},
            {"workspaceId":WORKSPACE,"cwd":f.cwd,"scriptName":"api","argv":[f.program,"api"]}
        ])
        .to_string(),
    )
    .unwrap();
    fs::write(
        f.cwd.join("paseo.json"),
        json!({"scripts":{
            "web":{"type":"service","command":f.program},
            "api":{"type":"service","command":format!("{} api", f.program.display())}
        }})
        .to_string(),
    )
    .unwrap();
    let server = f.serve().await;
    let mut first = connect(&server, true).await;
    let mut second = connect(&server, true).await;
    let web = f.start(&mut first).await;
    let api = f.start_named(&mut second, "api", "ready-api").await;
    assert_ne!(web["terminalId"], api["terminalId"]);
    assert_ne!(web["port"], api["port"]);
    let (opened_web, opened_api) = tokio::join!(
        rpc(&mut first, call("tunnel.open")),
        rpc(&mut second, call_named("tunnel.open", "api"))
    );
    let web_addr = address(&opened_web);
    let api_addr = address(&opened_api);
    assert_ne!(web_addr, api_addr);
    tokio::join!(echo(web_addr), expect_echo(api_addr, b"api-sample"));
    assert_eq!(
        rpc(&mut first, call("list")).await["scripts"],
        json!([opened_api["script"], opened_web["script"]])
    );
    assert_eq!(rpc(&mut second, call("tunnel.close")).await["script"], web);
    assert!(TcpStream::connect(web_addr).await.is_err());
    assert_eq!(
        rpc(&mut first, call("stop")).await["script"]["lifecycle"],
        "stopped"
    );
    assert_eq!(
        rpc(&mut second, call("list")).await["scripts"][0],
        opened_api["script"]
    );
    expect_echo(api_addr, b"api-sample").await;
    server.shutdown().await.unwrap();
    assert!(TcpStream::connect(api_addr).await.is_err());
    assert_eq!(
        fs::read_to_string(f.cwd.join("starts")).unwrap(),
        "start\nstart\n"
    );
}

#[tokio::test]
async fn host_policy_rejects_unsafe_grants_and_enforces_size_and_count_limits() {
    async fn rejected(f: &Fixture) {
        let Err(error) = SessionDispatcher::open(&f.home).await else {
            panic!("invalid policy admitted");
        };
        assert_eq!(error.code, "INVALID_REQUEST");
        assert_eq!(error.message, "Invalid workspace service policy");
        assert!(!f.cwd.join("starts").exists());
    }

    let f = Fixture::new();
    let policy = f.home.join("workspace-services.json");
    let saved = f.home.join("original.json");
    fs::set_permissions(&policy, fs::Permissions::from_mode(0o644)).unwrap();
    rejected(&f).await;
    fs::set_permissions(&policy, fs::Permissions::from_mode(0o600)).unwrap();
    fs::rename(&policy, &saved).unwrap();
    symlink(&saved, &policy).unwrap();
    rejected(&f).await;
    fs::remove_file(&policy).unwrap();
    fs::rename(saved, &policy).unwrap();

    let grant = json!({"workspaceId":WORKSPACE,"cwd":f.cwd,"scriptName":"web","argv":[f.program]});
    let other = f.cwd.join("subdir");
    fs::create_dir(&other).unwrap();
    let mut conflicting = grant.clone();
    conflicting["scriptName"] = json!("other");
    conflicting["cwd"] = json!(other);
    for second in [grant.clone(), conflicting] {
        fs::write(&policy, json!([grant, second]).to_string()).unwrap();
        rejected(&f).await;
    }

    // Both copies are the inert test peer. One is inside the repo, the other
    // has a forbidden shell name outside it. Neither should ever be launched.
    let local = f.cwd.join("service");
    let shell = f.program.with_file_name("sh");
    fs::copy(&f.program, &local).unwrap();
    fs::copy(&f.program, &shell).unwrap();
    for argv in [json!([local]), json!([shell]), json!([f.program, ";"])] {
        let mut invalid = grant.clone();
        invalid["argv"] = argv;
        fs::write(&policy, json!([invalid]).to_string()).unwrap();
        rejected(&f).await;
    }

    let mut grants = Vec::new();
    for i in 0..17 {
        let mut item = grant.clone();
        item["scriptName"] = json!(format!("web{i}"));
        grants.push(item);
    }
    fs::write(&policy, serde_json::to_vec(&grants).unwrap()).unwrap();
    rejected(&f).await;
    grants.pop();
    let mut bytes = serde_json::to_vec(&grants).unwrap();
    bytes.resize(64 * 1024 + 1, b' ');
    fs::write(&policy, &bytes).unwrap();
    rejected(&f).await;
    fs::write(&policy, &bytes[..64 * 1024]).unwrap();
    SessionDispatcher::open(&f.home)
        .await
        .unwrap()
        .shutdown()
        .await;
    assert!(!f.cwd.join("starts").exists());
}

#[tokio::test]
async fn rejected_auth_identity_config_and_malformed_inputs_do_not_launch() {
    let f = Fixture::new();
    let server = f.serve().await;
    let mut guest = connect(&server, false).await;
    for op in ["start", "tunnel.open", "tunnel.close", "list", "stop"] {
        assert_eq!(rpc(&mut guest, call(op)).await["code"], "access_denied");
    }
    let mut owner = connect(&server, true).await;
    for (field, value) in [
        ("providerId", json!("")),
        ("providerId", json!("x".repeat(257))),
        ("scriptName", json!("../other")),
        ("workspaceId", json!("a:b")),
    ] {
        let mut invalid = call("tunnel.open");
        invalid[field] = value;
        assert_eq!(rpc(&mut owner, invalid).await["code"], "INVALID_REQUEST");
    }
    for field in ["host", "port", "cwd", "command", "args", "env"] {
        let mut invalid = call("start");
        invalid[field] = json!("not allowed");
        assert_eq!(rpc(&mut owner, invalid).await["code"], "INVALID_REQUEST");
    }
    let mut missing = call("start");
    missing["workspaceId"] = json!("elsewhere");
    assert_eq!(
        rpc(&mut owner, missing).await["error"],
        "Workspace not found: elsewhere"
    );
    assert_eq!(
        rpc(&mut owner, call("tunnel.open")).await["error"],
        "Service 'web' is not running"
    );
    let config = f.cwd.join("paseo.json");
    let outside = f.home.join("elsewhere");
    fs::rename(&config, &outside).unwrap();
    symlink(&outside, &config).unwrap();
    assert!(rpc(&mut owner, call("start")).await["error"].is_string());
    fs::remove_file(&config).unwrap();
    for command in [format!("{} ; exit", f.program.display()), "x".repeat(65536)] {
        fs::write(
            &config,
            json!({"scripts":{"web":{"command":command,"type":"service"}}}).to_string(),
        )
        .unwrap();
        assert!(rpc(&mut owner, call("start")).await["error"].is_string());
    }
    fs::rename(&outside, &config).unwrap();
    let moved = f.home.join("moved");
    fs::rename(&f.cwd, &moved).unwrap();
    fs::create_dir(&f.cwd).unwrap();
    fs::copy(moved.join("paseo.json"), &config).unwrap();
    assert!(rpc(&mut owner, call("start")).await["error"].is_string());
    assert!(!moved.join("starts").exists());
    fs::remove_file(&config).unwrap();
    fs::remove_dir(&f.cwd).unwrap();
    fs::rename(moved, &f.cwd).unwrap();
    fs::set_permissions(&f.program, fs::Permissions::from_mode(0o777)).unwrap();
    assert!(rpc(&mut owner, call("start")).await["error"].is_string());
    assert!(!f.cwd.join("starts").exists());
    assert!(rpc(&mut owner, call("list")).await["scripts"][0]["terminalId"].is_null());
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn denied_requests_neither_probe_a_live_service_nor_interrupt_an_open_stream() {
    let f = Fixture::new();
    let server = f.serve().await;
    let mut owner = connect(&server, true).await;
    let mut guest = connect(&server, false).await;
    let started = f.start(&mut owner).await;
    assert_eq!(
        rpc(&mut guest, call("tunnel.open")).await["code"],
        "access_denied"
    );
    for (field, value) in [
        ("host", json!("127.0.0.1")),
        ("port", started["port"].clone()),
        ("providerId", json!("🦀".repeat(129))),
    ] {
        let mut invalid = call("tunnel.open");
        invalid[field] = value;
        assert_eq!(rpc(&mut owner, invalid).await["code"], "INVALID_REQUEST");
    }
    let mut other = call("tunnel.open");
    other["workspaceId"] = json!("other");
    assert_eq!(
        rpc(&mut owner, other).await["error"],
        "Workspace not found: other"
    );
    let mut unknown = call("tunnel.open");
    let provider = "🦀".repeat(128);
    unknown["providerId"] = json!(provider);
    assert_eq!(
        rpc(&mut owner, unknown).await["error"],
        format!("Unknown tunnel provider: {provider}")
    );
    assert_eq!(rpc(&mut owner, call("list")).await["scripts"][0], started);

    let opened = rpc(&mut owner, call("tunnel.open")).await;
    let mut stream = TcpStream::connect(address(&opened)).await.unwrap();
    // TCP accept order includes the successful readiness probe. Counting on
    // the forwarded stream makes any earlier probe visible without a sleep.
    async fn check_connections(stream: &mut TcpStream) {
        stream.write_u8(b'?').await.unwrap();
        assert_eq!(
            timeout(Duration::from_secs(3), stream.read_u32())
                .await
                .unwrap()
                .unwrap(),
            2
        );
    }
    check_connections(&mut stream).await;
    assert_eq!(
        rpc(&mut guest, call("tunnel.close")).await["code"],
        "access_denied"
    );
    for field in ["providerId", "host"] {
        let mut invalid = call("tunnel.close");
        invalid[field] = json!("loopback");
        assert_eq!(rpc(&mut owner, invalid).await["code"], "INVALID_REQUEST");
    }
    check_connections(&mut stream).await;
    assert_eq!(
        rpc(&mut owner, call("list")).await["scripts"][0],
        opened["script"]
    );
    assert_eq!(
        rpc(&mut owner, call("tunnel.close")).await["script"],
        started
    );
    assert_eq!(
        timeout(Duration::from_secs(3), stream.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn removed_config_only_projects_a_service_while_it_is_running() {
    let f = Fixture::new();
    let server = f.serve().await;
    let mut owner = connect(&server, true).await;
    let config = f.cwd.join("paseo.json");
    let saved = f.cwd.join("saved.json");
    let stopped = rpc(&mut owner, call("tunnel.close")).await;
    assert_eq!(stopped["script"]["lifecycle"], "stopped");
    fs::rename(&config, &saved).unwrap();
    let missing = "Script 'web' did not produce a status record";
    let closed = rpc(&mut owner, call("tunnel.close")).await;
    assert_eq!(closed["error"], missing);
    assert!(closed["script"].is_null());
    assert_eq!(rpc(&mut owner, call("list")).await["scripts"], json!([]));
    assert!(rpc(&mut owner, call("start")).await["error"].is_string());
    assert!(!f.cwd.join("starts").exists());
    fs::rename(&saved, &config).unwrap();
    let started = f.start(&mut owner).await;
    let opened = rpc(&mut owner, call("tunnel.open")).await;
    let addr = address(&opened);
    fs::rename(&config, &saved).unwrap();
    assert_eq!(
        rpc(&mut owner, call("list")).await["scripts"][0],
        opened["script"]
    );
    assert_eq!(
        rpc(&mut owner, call("tunnel.close")).await["script"],
        started
    );
    assert!(TcpStream::connect(addr).await.is_err());
    let stopped = rpc(&mut owner, call("stop")).await;
    assert_eq!(stopped["error"], missing);
    assert!(stopped["script"].is_null());
    assert!(
        TcpStream::connect(("127.0.0.1", started["port"].as_u64().unwrap() as u16))
            .await
            .is_err()
    );
    assert_eq!(rpc(&mut owner, call("list")).await["scripts"], json!([]));
    fs::rename(&saved, &config).unwrap();
    let restored = rpc(&mut owner, call("tunnel.close")).await;
    assert_eq!(restored["script"]["lifecycle"], "stopped");
    assert_eq!(restored["script"]["terminalId"], started["terminalId"]);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn another_listener_on_the_assigned_port_never_receives_a_probe() {
    let f = Fixture::new();
    fs::write(f.cwd.join("wait-for-bind"), b"").unwrap();
    let server = f.serve().await;
    let mut socket = connect(&server, true).await;
    let started = rpc(&mut socket, call("start")).await;
    let port = started["script"]["port"].as_u64().unwrap() as u16;
    let unrelated = tokio::net::TcpListener::bind(("127.0.0.1", port))
        .await
        .unwrap();
    let denied = rpc(&mut socket, call("tunnel.open")).await;
    assert!(denied["script"].is_null());
    assert_eq!(
        denied["error"],
        format!("Service 'web' is not accepting connections on port {port}")
    );
    assert!(
        timeout(Duration::from_millis(100), unrelated.accept())
            .await
            .is_err()
    );
    assert!(rpc(&mut socket, call("list")).await["scripts"][0]["tunnel"].is_null());
    drop(unrelated);
    fs::remove_file(f.cwd.join("wait-for-bind")).unwrap();
    timeout(Duration::from_secs(5), async {
        while !f.cwd.join("ready").exists() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let addr = address(&rpc(&mut socket, call("tunnel.open")).await);
    echo(addr).await;
    server.shutdown().await.unwrap();
    assert!(TcpStream::connect(addr).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_preserves_the_service_tree_but_stop_and_shutdown_reap_it_before_returning() {
    let f = Fixture::new();
    fs::write(f.cwd.join("with-child"), b"").unwrap();
    let server = f.serve().await;
    let mut socket = connect(&server, true).await;
    let mut server = Some(server);
    for shutdown in [false, true] {
        f.start(&mut socket).await;
        // The peer closes this file before publishing its ready port.
        let pids: [u32; 2] =
            serde_json::from_slice(&fs::read(f.cwd.join("processes.json")).unwrap()).unwrap();
        assert_ne!(pids[0], pids[1]);
        let processes = pids.map(|pid| PathBuf::from(format!("/proc/{pid}")));
        let first = address(&rpc(&mut socket, call("tunnel.open")).await);
        echo(first).await;
        let closed = rpc(&mut socket, call("tunnel.close")).await;
        assert_eq!(closed["script"]["lifecycle"], "running");
        assert!(closed["script"]["tunnel"].is_null());
        assert!(TcpStream::connect(first).await.is_err());
        assert!(processes.iter().all(|path| path.is_dir()));

        let addr = address(&rpc(&mut socket, call("tunnel.open")).await);
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(b"x").await.unwrap();
        let mut buf = [0; 6];
        timeout(Duration::from_secs(3), stream.read_exact(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf, b"echo-x");
        if shutdown {
            server.take().unwrap().shutdown().await.unwrap();
        } else {
            let stopped = rpc(&mut socket, call("stop")).await;
            assert_eq!(stopped["script"]["lifecycle"], "stopped");
            assert!(stopped["script"]["tunnel"].is_null());
        }
        // Check immediately, including zombies. Do not poll after the ACK.
        for process in processes {
            assert_eq!(
                fs::metadata(process).unwrap_err().kind(),
                std::io::ErrorKind::NotFound
            );
        }
        assert!(TcpStream::connect(addr).await.is_err());
        let read = timeout(Duration::from_secs(3), stream.read(&mut buf))
            .await
            .unwrap();
        assert_eq!(read.unwrap(), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn service_exit_restart_and_archive_remove_all_exposures() {
    let f = Fixture::new();
    let server = f.serve().await;
    let mut socket = connect(&server, true).await;
    f.start(&mut socket).await;
    let addr = address(&rpc(&mut socket, call("tunnel.open")).await);
    TcpStream::connect(addr)
        .await
        .unwrap()
        .write_all(b"exit")
        .await
        .unwrap();
    timeout(Duration::from_secs(5), async {
        loop {
            let list = rpc(&mut socket, call("list")).await;
            if list["scripts"][0]["lifecycle"] == "stopped" {
                assert_eq!(list["scripts"][0]["exitCode"].as_f64(), Some(17.0));
                assert!(list["scripts"][0]["tunnel"].is_null());
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(TcpStream::connect(addr).await.is_err());
    let started = f.start(&mut socket).await;
    let addr = address(&rpc(&mut socket, call("tunnel.open")).await);
    server.shutdown().await.unwrap();
    assert!(TcpStream::connect(addr).await.is_err());
    assert!(
        TcpStream::connect(("127.0.0.1", started["port"].as_u64().unwrap() as u16))
            .await
            .is_err()
    );
    let server = f.reopen().await;
    let mut socket = connect(&server, true).await;
    assert_eq!(
        rpc(&mut socket, call("tunnel.open")).await["error"],
        "Service 'web' is not running"
    );
    f.start(&mut socket).await;
    let addr = address(&rpc(&mut socket, call("tunnel.open")).await);
    let result = rpc(
        &mut socket,
        json!({"type":"archive_workspace_request","requestId":"archive","workspaceId":WORKSPACE}),
    )
    .await;
    assert!(result["error"].is_null());
    assert!(TcpStream::connect(addr).await.is_err());
    assert_eq!(
        rpc(&mut socket, call("start")).await["error"],
        format!("Workspace not found: {WORKSPACE}")
    );
    server.shutdown().await.unwrap();
}

fn sdk_evidence(mode: &str, success: bool, stdout: &str) -> Option<String> {
    let marker = stdout.trim();
    (success && marker == "v0.21.0-sdk-and-manager-ok").then(|| format!("{mode} {marker}"))
}

#[test]
fn sdk_evidence_requires_exit_zero_and_the_exact_marker() {
    let ok = "v0.21.0-sdk-and-manager-ok\n";
    assert_eq!(
        sdk_evidence("disabled", true, ok).as_deref(),
        Some("disabled v0.21.0-sdk-and-manager-ok")
    );
    assert_eq!(sdk_evidence("enabled", false, ok), None);
    assert_eq!(sdk_evidence("enabled", true, "failed-feature-gate"), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the read-only upstream v0.21.0 Node installation"]
async fn official_v021_node_sdk_and_tunnel_manager() {
    let f = Fixture::new();
    let policy = f.home.join("workspace-services.json");
    let disabled = f.home.join("disabled");
    fs::rename(&policy, &disabled).unwrap();
    for enabled in [false, true] {
        if enabled {
            fs::rename(&disabled, &policy).unwrap();
        }
        let server = f.serve().await;
        let mode = if enabled { "enabled" } else { "disabled" };
        let mut node = Command::new("node");
        node.env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("HOME", &f.home)
            .current_dir(&f.cwd)
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/workspace_script_tunnels/sdk.mjs"
            ))
            .arg(server.local_addr().to_string())
            .arg(WORKSPACE)
            .arg(mode);
        let output = tokio::task::spawn_blocking(move || node.output())
            .await
            .unwrap()
            .unwrap();
        server.shutdown().await.unwrap();
        let step = String::from_utf8_lossy(&output.stdout);
        let evidence = sdk_evidence(mode, output.status.success(), &step)
            .unwrap_or_else(|| panic!("Node {mode} check failed ({}): {step}", output.status));
        assert_eq!(f.cwd.join("starts").exists(), enabled, "{mode}");
        println!("{evidence}");
    }
}
