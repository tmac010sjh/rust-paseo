//! Real PTYs and authenticated TCP/Unix WS, exclusively temporary homes/ports.
use std::{
    collections::VecDeque,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    server::{SessionServer, SessionServerConfig},
};
use paseo_protocol::{ClientSessionMessage, DaemonSessionMessage};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpStream, UnixStream},
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const DEADLINE: Duration = Duration::from_secs(10);

struct Client<S> {
    socket: WebSocketStream<S>,
    serial: usize,
    events: VecDeque<Value>,
    binary: VecDeque<Vec<u8>>,
}

enum Frame {
    Json(Value),
    Binary(Vec<u8>),
}
impl<S: AsyncRead + AsyncWrite + Unpin> Client<S> {
    async fn hello(mut socket: WebSocketStream<S>) -> Self {
        socket.send(Message::text(json!({"type":"hello","clientId":"terminal-test","clientType":"cli","protocolVersion":1,
            "auth":{"kind":"localCredential","token":TOKEN}}).to_string())).await.unwrap();
        let mut client = Self {
            socket,
            serial: 0,
            events: VecDeque::new(),
            binary: VecDeque::new(),
        };
        let Frame::Json(initial) = client.next().await else {
            panic!("expected server status");
        };
        assert_eq!(initial["type"], "status");
        client
    }

    async fn next(&mut self) -> Frame {
        let frame = timeout(DEADLINE, self.socket.next())
            .await
            .unwrap()
            .expect("open connection")
            .unwrap();
        match frame {
            Message::Text(text) => {
                let wrapped: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(wrapped["type"], "session");
                let value = wrapped["message"].clone();
                serde_json::from_value::<DaemonSessionMessage>(value.clone()).unwrap();
                Frame::Json(value)
            }
            Message::Binary(bytes) => {
                assert!(bytes.len() >= 2);
                Frame::Binary(bytes.to_vec())
            }
            _ => panic!("unexpected WS control frame"),
        }
    }

    async fn send(&mut self, request: Value) {
        serde_json::from_value::<ClientSessionMessage>(request.clone()).unwrap();
        self.socket
            .send(Message::text(
                json!({"type":"session","message":request}).to_string(),
            ))
            .await
            .unwrap();
    }

    async fn rpc(&mut self, mut request: Value) -> Value {
        self.serial += 1;
        let id = format!("test-{}", self.serial);
        request["requestId"] = json!(id);
        self.send(request).await;
        loop {
            match self.next().await {
                Frame::Json(value) if value["payload"]["requestId"] == id => return value,
                Frame::Json(value) => self.events.push_back(value),
                Frame::Binary(bytes) => self.binary.push_back(bytes),
            }
        }
    }

    async fn subscribe(&mut self, terminal: &str) -> u8 {
        let response = self.rpc(json!({"type":"subscribe_terminal_request","terminalId":terminal,"restore":{"mode":"live"}})).await;
        assert_eq!(response["type"], "subscribe_terminal_response");
        assert!(response["payload"]["error"].is_null(), "{response}");
        response["payload"]["slot"].as_u64().unwrap() as u8
    }

    async fn input(&mut self, slot: u8, bytes: &[u8]) {
        let mut frame = vec![2, slot];
        frame.extend_from_slice(bytes);
        self.socket
            .send(Message::Binary(frame.into()))
            .await
            .unwrap();
    }

    async fn resize(&mut self, slot: u8, size: Value) {
        let mut frame = vec![3, slot];
        frame.extend_from_slice(&serde_json::to_vec(&size).unwrap());
        self.socket
            .send(Message::Binary(frame.into()))
            .await
            .unwrap();
    }

    async fn output_until(&mut self, slot: u8, needle: &[u8]) -> Vec<u8> {
        timeout(DEADLINE, async {
            let mut output = vec![];
            loop {
                let frame = if let Some(bytes) = self.binary.pop_front() {
                    Frame::Binary(bytes)
                } else {
                    self.next().await
                };
                match frame {
                    Frame::Binary(bytes) => {
                        assert_eq!(&bytes[..2], &[1, slot]);
                        output.extend_from_slice(&bytes[2..]);
                        if output.windows(needle.len()).any(|window| window == needle) {
                            return output;
                        }
                    }
                    Frame::Json(value) => self.events.push_back(value),
                }
            }
        })
        .await
        .unwrap()
    }

    async fn exit(&mut self, terminal: &str) -> Value {
        timeout(DEADLINE, async {
            loop {
                if let Some(index) = self.events.iter().position(|event| {
                    event["type"] == "terminal_stream_exit"
                        && event["payload"]["terminalId"] == terminal
                }) {
                    return self.events.remove(index).unwrap();
                }
                match self.next().await {
                    Frame::Json(value) => self.events.push_back(value),
                    Frame::Binary(bytes) => self.binary.push_back(bytes),
                }
            }
        })
        .await
        .unwrap()
    }
}

struct Fixture {
    _home: TempDir,
    cwd: TempDir,
    dispatcher: Arc<SessionDispatcher>,
    server: SessionServer,
    workspace: Value,
    socket_path: PathBuf,
}
impl Fixture {
    async fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
        let workspace = dispatcher.dispatch(json!({"type":"workspace.create.request","requestId":"workspace","source":{"kind":"directory","path":cwd.path()}})).await["payload"]["workspace"].clone();
        assert!(workspace["id"].is_string());
        let socket_path = home.path().join("local.sock");
        let mut config = SessionServerConfig::default();
        config.transport.unix_socket = Some(socket_path.clone());
        let server = SessionServer::bind(
            config,
            dispatcher.clone(),
            LocalCredential::from_token(TOKEN).unwrap(),
        )
        .await
        .unwrap();
        Self {
            _home: home,
            cwd,
            dispatcher,
            server,
            workspace,
            socket_path,
        }
    }
    async fn tcp(&self) -> Client<TcpStream> {
        let stream = TcpStream::connect(self.server.local_addr()).await.unwrap();
        stream.set_nodelay(true).unwrap();
        let (socket, _) = client_async(format!("ws://{}", self.server.local_addr()), stream)
            .await
            .unwrap();
        Client::hello(socket).await
    }
    async fn unix(&self) -> Client<UnixStream> {
        let stream = UnixStream::connect(&self.socket_path).await.unwrap();
        let (socket, _) = client_async("ws://localhost/", stream).await.unwrap();
        Client::hello(socket).await
    }
    async fn peer<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        client: &mut Client<S>,
        label: &str,
    ) -> (String, Value) {
        let ready = self.cwd.path().join(format!("{label}.json"));
        let response = client.rpc(json!({"type":"create_terminal_request","cwd":self.cwd.path(),"workspaceId":self.workspace["id"],"name":"Peer",
            "command":"/usr/bin/python3","args":[concat!(env!("CARGO_MANIFEST_DIR"),"/tests/fixtures/terminal_peer.py"),ready],"size":{"rows":24,"cols":80}})).await;
        assert_eq!(response["type"], "create_terminal_response");
        assert!(response["payload"]["error"].is_null(), "{response}");
        let terminal = response["payload"]["terminal"]["id"]
            .as_str()
            .unwrap()
            .to_owned();
        let pids = ready_file(&ready).await;
        assert_eq!(pids["home"], json!(self._home.path().join("terminal-home")));
        (terminal, pids)
    }
}

async fn ready_file(path: &Path) -> Value {
    timeout(DEADLINE, async {
        loop {
            if let Ok(bytes) = tokio::fs::read(path).await
                && let Ok(value) = serde_json::from_slice(&bytes)
            {
                return value;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

async fn reaped(pids: &Value) {
    timeout(DEADLINE, async {
        loop {
            let mut alive = false;
            for key in ["pid", "child"] {
                alive |= tokio::fs::try_exists(format!("/proc/{}", pids[key].as_u64().unwrap()))
                    .await
                    .unwrap();
            }
            if !alive {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("terminal process tree must be reaped");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_and_unix_live_fanout_keep_bytes_ack_order_and_binary_input_resize_order() {
    let fixture = Fixture::new().await;
    let mut tcp = fixture.tcp().await;
    let mut unix = fixture.unix().await;
    let (terminal, pids) = fixture.peer(&mut tcp, "fanout").await;
    let a = tcp.subscribe(&terminal).await;
    let b = unix.subscribe(&terminal).await;
    // A second connection has no slots yet: this must not target terminal slot 0
    // on another connection or resolve a daemon-global slot.
    let mut stranger = fixture.tcp().await;
    stranger.input(a, b"echo:UNAUTHORIZED\n").await;
    assert_eq!(stranger.rpc(json!({"type":"ping"})).await["type"], "pong");
    tcp.input(a, b"binary\n").await;
    let expected = b"RAW:\x00\xff\xc3\x28:END\n";
    assert_eq!(tcp.output_until(a, b":END\n").await, expected);
    assert_eq!(unix.output_until(b, b":END\n").await, expected);
    tcp.resize(a, json!({"rows":39,"cols":117,"intent":"claim"}))
        .await;
    tcp.input(a, b"size\n").await;
    assert_eq!(tcp.output_until(a, b"\n").await, b"SIZE:39x117\n");
    assert_eq!(unix.output_until(b, b"\n").await, b"SIZE:39x117\n");
    // JSON terminal input and resize are fire-and-forget; no fabricated ack.
    unix.send(json!({"type":"terminal_input","terminalId":terminal,"message":{"type":"resize","rows":42,"cols":103}})).await;
    // A following response is a barrier for this completed resize: observe the
    // actual state until it is applied instead of assuming RPC scheduling order.
    timeout(DEADLINE, async {
        loop {
            unix.input(b, b"size\n").await;
            let output = unix.output_until(b, b"\n").await;
            let _ = tcp.output_until(a, b"\n").await;
            if output == b"SIZE:42x103\n" {
                break;
            }
        }
    })
    .await
    .unwrap();
    unix.send(json!({"type":"terminal_input","terminalId":terminal,"message":{"type":"input","data":"echo:JSON\n"}})).await;
    assert_eq!(unix.output_until(b, b"\n").await, b"JSON\n");
    assert_eq!(tcp.output_until(a, b"\n").await, b"JSON\n");
    // Timeline replacement must not abort terminal subscription tasks.
    tcp.rpc(json!({"type":"agent.timeline.set_subscription.request","agentIds":[]}))
        .await;
    let replacement = tcp.subscribe(&terminal).await;
    assert_ne!(replacement, a);
    assert!(
        tcp.binary.is_empty(),
        "subscribe ack must precede new live output"
    );
    tcp.input(a, b"echo:STALE\n").await;
    tcp.input(replacement, b"echo:NEW\n").await;
    assert_eq!(tcp.output_until(replacement, b"\n").await, b"NEW\n");
    assert_eq!(unix.output_until(b, b"\n").await, b"NEW\n");
    let killed = tcp
        .rpc(json!({"type":"kill_terminal_request","terminalId":terminal}))
        .await;
    assert_eq!(killed["payload"]["success"], true);
    assert!(tcp.exit(&terminal).await["payload"].get("error").is_none());
    unix.exit(&terminal).await;
    reaped(&pids).await;
    fixture.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disconnect_keeps_pty_alive_and_reconnect_live_does_not_misrepresent_raw_replay_as_screen()
{
    let fixture = Fixture::new().await;
    let mut first = fixture.tcp().await;
    let mut control = fixture.unix().await;
    let (terminal, pids) = fixture.peer(&mut first, "reconnect").await;
    let slot = first.subscribe(&terminal).await;
    first.input(slot, b"echo:OLD\n").await;
    assert_eq!(first.output_until(slot, b"\n").await, b"OLD\n");
    first.socket.close(None).await.unwrap();
    control.send(json!({"type":"terminal_input","terminalId":terminal,"message":{"type":"input","data":"echo:OFFLINE\n"}})).await;
    // Subscribe control after the offline write, drain a marker to establish the
    // cut, then reconnect another client. No retained raw history is sent to it.
    let control_slot = control.subscribe(&terminal).await;
    control.input(control_slot, b"echo:CUT\n").await;
    control.output_until(control_slot, b"CUT\n").await;
    let mut reconnected = fixture.tcp().await;
    let fresh = reconnected.subscribe(&terminal).await;
    reconnected.input(fresh, b"echo:RECONNECTED\n").await;
    assert_eq!(
        reconnected.output_until(fresh, b"\n").await,
        b"RECONNECTED\n"
    );
    assert!(
        tokio::fs::try_exists(format!("/proc/{}", pids["pid"]))
            .await
            .unwrap()
    );
    fixture.server.shutdown().await.unwrap();
    reaped(&pids).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unsupported_restores_and_invalid_creates_fail_explicitly_without_duplicate_processes() {
    let fixture = Fixture::new().await;
    let mut client = fixture.tcp().await;
    for extra in [
        json!({"size":{"rows":65536,"cols":80}}),
        json!({"defaultColors":{"foreground":"#ffffff","background":"#000000"}}),
        json!({"agentId":"unsupported-agent"}),
    ] {
        let mut request = json!({"type":"create_terminal_request","cwd":fixture.cwd.path(),"workspaceId":fixture.workspace["id"]});
        request
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let response = client.rpc(request).await;
        assert!(response["payload"]["terminal"].is_null());
        assert!(response["payload"]["error"].is_string());
    }
    assert!(
        client.rpc(json!({"type":"list_terminals_request"})).await["payload"]["terminals"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let (terminal, pids) = fixture.peer(&mut client, "validation").await;
    for restore in [
        Value::Null,
        json!({"mode":"full-snapshot"}),
        json!({"mode":"visible-snapshot"}),
    ] {
        let mut request = json!({"type":"subscribe_terminal_request","terminalId":terminal});
        if !restore.is_null() {
            request["restore"] = restore;
        }
        let response = client.rpc(request).await;
        assert_eq!(response["type"], "subscribe_terminal_response");
        assert!(response["payload"].get("slot").is_none());
        assert!(
            response["payload"]["error"]
                .as_str()
                .unwrap()
                .contains("restore.mode=live")
        );
    }
    let capture = client
        .rpc(json!({"type":"capture_terminal_request","terminalId":terminal,"stripAnsi":true}))
        .await;
    assert_eq!(capture["type"], "rpc_error");
    let rename = client
        .rpc(json!({"type":"terminal.rename.request","terminalId":terminal,"title":"  Renamed  "}))
        .await;
    assert_eq!(rename["payload"]["success"], true);
    let list = client
        .rpc(json!({"type":"list_terminals_request","workspaceId":fixture.workspace["id"]}))
        .await;
    assert_eq!(list["payload"]["terminals"][0]["title"], "Renamed");
    let slot = client.subscribe(&terminal).await;
    client.resize(slot, json!({"rows":-1,"cols":80})).await;
    assert!(matches!(
        timeout(DEADLINE, client.socket.next()).await.unwrap(),
        Some(Ok(Message::Close(_))) | None
    ));
    // Malformed input closes only the source connection and never kills its PTY.
    let mut healthy = fixture.tcp().await;
    let slot = healthy.subscribe(&terminal).await;
    healthy.input(slot, b"echo:HEALTHY\n").await;
    assert_eq!(healthy.output_until(slot, b"\n").await, b"HEALTHY\n");
    fixture.server.shutdown().await.unwrap();
    reaped(&pids).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn natural_exit_drains_final_bytes_and_workspace_archive_and_batch_close_reap_trees() {
    let fixture = Fixture::new().await;
    let mut client = fixture.tcp().await;
    let (terminal, pids) = fixture.peer(&mut client, "natural").await;
    let slot = client.subscribe(&terminal).await;
    client.input(slot, b"exit\n").await;
    assert_eq!(client.output_until(slot, b"\n").await, b"FINAL\n");
    client.exit(&terminal).await;
    reaped(&pids).await;
    let close = client
        .rpc(json!({"type":"close_items_request","terminalIds":[terminal],"agentIds":[]}))
        .await;
    assert_eq!(close["payload"]["terminals"][0]["success"], true);
    let (archived, pids) = fixture.peer(&mut client, "archive").await;
    client.subscribe(&archived).await;
    let result = fixture.dispatcher.dispatch(json!({"type":"archive_workspace_request","workspaceId":fixture.workspace["id"],"requestId":"archive"})).await;
    assert!(result["payload"]["error"].is_null(), "{result}");
    client.exit(&archived).await;
    reaped(&pids).await;
    assert!(
        client.rpc(json!({"type":"list_terminals_request"})).await["payload"]["terminals"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let rejected = client.rpc(json!({"type":"create_terminal_request","cwd":fixture.cwd.path(),"workspaceId":fixture.workspace["id"]})).await;
    assert!(rejected["payload"]["terminal"].is_null());
    fixture.server.shutdown().await.unwrap();
}
