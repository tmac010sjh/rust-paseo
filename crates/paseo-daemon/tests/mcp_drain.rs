//! Exercise listener shutdown over authenticated TCP, without starting any provider.
use std::{
    io::ErrorKind,
    net::{Ipv4Addr, SocketAddr},
    path::Path,
    sync::Arc,
    time::Duration,
};

use paseo_daemon::{
    auth::LocalCredential, dispatch::SessionDispatcher, mcp_gateway::McpTcpServer,
    provider_runs::ProviderLaunchConfig,
};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpStream, UnixListener, UnixStream},
    time::{sleep, timeout},
};
use uuid::Uuid;

const CALL_ID: u32 = 3;
const INPUT_BYTES: usize = 64 * 1024;
const STOP_LIMIT: Duration = Duration::from_secs(5);

struct Instance {
    listener: McpTcpServer,
    dispatcher: Arc<SessionDispatcher>,
    token: String,
    _home: TempDir,
}

impl Instance {
    async fn bind(addr: SocketAddr) -> Self {
        let home = tempfile::tempdir().unwrap();
        let config = ProviderLaunchConfig {
            pi: home.path().join("disabled-pi"),
            claude: home.path().join("disabled-claude"),
            codex: home.path().join("disabled-codex"),
            antigravity: home.path().join("disabled-agy"),
            ..ProviderLaunchConfig::default()
        };
        let dispatcher = SessionDispatcher::open_with_providers(home.path(), config)
            .await
            .unwrap();
        // An ephemeral 43-byte test credential, kept in memory only.
        let token = format!("test-drain-{}", Uuid::new_v4().simple());
        let listener = McpTcpServer::bind_with_tool_allowlist(
            addr,
            dispatcher.clone(),
            LocalCredential::from_token(&token).unwrap(),
            ["send_terminal_keys", "list_terminals"],
        )
        .await
        .unwrap();
        Self {
            listener,
            dispatcher,
            token,
            _home: home,
        }
    }

    async fn connect(&self) -> Client {
        let stream = TcpStream::connect(self.listener.local_addr())
            .await
            .unwrap();
        stream.set_nodelay(true).unwrap();
        let mut client = Client(BufReader::new(stream));
        client
            .send(json!({"jsonrpc":"2.0","id":1,"method":"paseo/authenticate",
            "params":{"token":self.token}}))
            .await;
        assert!(client.result(1).await["authorized"] == true);
        client
            .send(
                json!({"jsonrpc":"2.0","id":2,"method":"initialize","params":{
                    "protocolVersion":"2025-06-18","capabilities":{},
                    "clientInfo":{"name":"drain-test","version":"1"}
                }}),
            )
            .await;
        assert_eq!(client.result(2).await["protocolVersion"], "2025-06-18");
        client
            .send(json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
            .await;
        client
    }
}

struct Client(BufReader<TcpStream>);

impl Client {
    async fn send(&mut self, request: Value) {
        let mut bytes = serde_json::to_vec(&request).unwrap();
        bytes.push(b'\n');
        self.0.get_mut().write_all(&bytes).await.unwrap();
    }

    async fn receive(&mut self) -> Option<Value> {
        let mut line = String::new();
        match self.0.read_line(&mut line).await {
            Ok(0) => None,
            Err(e) if e.kind() == ErrorKind::ConnectionReset && line.is_empty() => None,
            Err(e) => panic!("MCP read failed: {e}"),
            Ok(_) => {
                assert!(line.ends_with('\n'), "truncated MCP frame");
                let frame: Value = serde_json::from_str(&line).expect("invalid MCP response");
                assert!(frame["jsonrpc"] == "2.0");
                Some(frame)
            }
        }
    }

    async fn result(&mut self, id: u32) -> Value {
        let mut frame = self.receive().await.expect("premature MCP disconnect");
        assert!(
            frame["id"] == id && frame.get("error").is_none() && frame["result"].is_object(),
            "expected a successful response for request {id}"
        );
        frame["result"].take()
    }

    async fn ping(&mut self) {
        self.send(json!({"jsonrpc":"2.0","id":4,"method":"ping"}))
            .await;
        assert_eq!(self.result(4).await, json!({}));
    }

    async fn expect_closed(&mut self, pending: bool) {
        // Stopping the listener need not send a cancellation response. If one
        // arrives, it cannot be a success for the still-blocked write.
        if let Some(frame) = self.receive().await {
            assert!(
                pending && frame["id"] == CALL_ID,
                "unexpected shutdown reply"
            );
            match (frame.get("error"), frame.get("result")) {
                (Some(error), None) => {
                    assert!(error["code"].is_i64() && error["message"].is_string());
                }
                (None, Some(result)) => {
                    assert!(result["isError"] == true);
                    assert!(result["structuredContent"]["error"]["code"].is_string());
                }
                _ => panic!("expected exactly one of error or result"),
            }
            assert!(self.receive().await.is_none(), "extra reply on shutdown");
        }
    }
}

// Connecting signals raw mode. Echoing the first input byte proves that the
// real tool reached the PTY. A 64 KiB write cannot finish until we drain it.
// EOF on the private socket also releases the peer if a test unwinds.
const PEER: &str = r#"
import os, signal, socket, sys, tty
signal.alarm(25)
tty.setraw(0)
with socket.socket(socket.AF_UNIX) as gate:
    gate.connect('gate')
    gate.sendall(os.read(0, 1))
    if gate.recv(1) == b'G':
        remaining = int(sys.argv[1]) - 1
        assert sys.stdin.buffer.read(remaining) == b'x' * remaining
        gate.sendall(b'D')
        gate.recv(1)
"#;

async fn start_blocked_call(
    dispatcher: &SessionDispatcher,
    cwd: &Path,
    client: &mut Client,
) -> UnixStream {
    let gate = UnixListener::bind(cwd.join("gate")).unwrap();
    let created = dispatcher
        .dispatch(
            json!({"type":"workspace.create.request","requestId":"workspace",
        "source":{"kind":"directory","path":cwd}}),
        )
        .await;
    let workspace = created["payload"]["workspace"]["id"].as_str().unwrap();
    let terminal = dispatcher
        .dispatch(json!({"type":"create_terminal_request","requestId":"pty",
        "cwd":cwd,"workspaceId":workspace,"command":"/usr/bin/python3",
        "args":["-I","-c",PEER,INPUT_BYTES.to_string()]}))
        .await;
    let id = terminal["payload"]["terminal"]["id"].as_str().unwrap();
    let (mut peer, _) = gate.accept().await.unwrap();
    client.send(json!({"jsonrpc":"2.0","id":CALL_ID,"method":"tools/call","params":{
        "name":"send_terminal_keys","arguments":{"terminalId":id,"keys":"x".repeat(INPUT_BYTES),"literal":true}
    }})).await;
    assert_eq!(peer.read_u8().await.unwrap(), b'x');
    client.ping().await; // The call has started but has not replied.
    peer
}

async fn finish(mut dispatcher: Arc<SessionDispatcher>) {
    // Nested request/writer tasks may take another scheduler turn to drop.
    // Recover ownership *before* dispatcher shutdown can unblock the PTY.
    let dispatcher = timeout(STOP_LIMIT, async move {
        loop {
            match Arc::try_unwrap(dispatcher) {
                Ok(owned) => break owned,
                Err(busy) => dispatcher = busy,
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("MCP tasks retained the dispatcher");
    timeout(STOP_LIMIT, dispatcher.shutdown())
        .await
        .expect("dispatcher shutdown stalled");
}

async fn exercise(stop_in_flight: bool) {
    let mut instance = Instance::bind((Ipv4Addr::LOCALHOST, 0).into()).await;
    let addr = instance.listener.local_addr();
    let cwd = tempfile::tempdir().unwrap();
    let mut idle = instance.connect().await;
    idle.ping().await;
    let mut active = instance.connect().await;
    let mut gate = start_blocked_call(&instance.dispatcher, cwd.path(), &mut active).await;

    if !stop_in_flight {
        gate.write_all(b"G").await.unwrap();
        assert_eq!(gate.read_u8().await.unwrap(), b'D');
        let result = active.result(CALL_ID).await;
        assert_eq!(result["isError"], false);
        assert_eq!(result["structuredContent"]["success"], true);
        active.ping().await;
    }
    // An idle client lost during the call must not count as a shutdown EOF.
    idle.ping().await;
    if stop_in_flight {
        timeout(STOP_LIMIT, instance.listener.shutdown())
            .await
            .expect("shutdown waited for the blocked tool")
            .unwrap();
    } else {
        instance.listener.request_shutdown();
        timeout(STOP_LIMIT, instance.listener.wait())
            .await
            .expect("listener did not exit after tool completion")
            .unwrap();
    }
    timeout(STOP_LIMIT, async {
        idle.expect_closed(false).await;
        active.expect_closed(stop_in_flight).await;
    })
    .await
    .expect("listener left a client connected");
    finish(instance.dispatcher).await;
    // Keep our end open: dispatcher cleanup must stop the PTY peer on its own.
    let read = timeout(STOP_LIMIT, gate.read(&mut [0]))
        .await
        .expect("PTY peer outlived dispatcher shutdown");
    assert_eq!(read.unwrap(), 0, "unexpected data from PTY peer");

    // A new listener, home and credential must actually serve the old port.
    let fresh = Instance::bind(addr).await;
    let mut client = fresh.connect().await;
    client
        .send(json!({"jsonrpc":"2.0","id":CALL_ID,"method":"tools/call",
        "params":{"name":"list_terminals","arguments":{"all":true}}}))
        .await;
    let result = client.result(CALL_ID).await;
    assert_eq!(result["isError"], false);
    assert_eq!(result["structuredContent"]["terminals"], json!([]));
    fresh.listener.shutdown().await.unwrap();
    client.expect_closed(false).await;
    finish(fresh.dispatcher).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn completed_call_returns_before_listener_exit_and_rebind() {
    timeout(Duration::from_secs(15), exercise(false))
        .await
        .expect("natural completion timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_releases_idle_and_inflight_connections_before_rebind() {
    timeout(Duration::from_secs(15), exercise(true))
        .await
        .expect("in-flight shutdown timed out");
}
