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
    async fn hello(socket: WebSocketStream<S>) -> Self {
        Self::hello_with_replay(socket, false).await
    }

    async fn hello_with_replay(mut socket: WebSocketStream<S>, chunked: bool) -> Self {
        socket.send(Message::text(json!({"type":"hello","clientId":"terminal-test","clientType":"cli","protocolVersion":1,
            "capabilities":{"terminal_chunked_replay":chunked},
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

    async fn replay(&mut self, slot: u8, chunked: bool) -> (Value, Vec<u8>) {
        let mut metadata = Value::Null;
        let mut data = vec![];
        loop {
            let Frame::Binary(frame) = self.next().await else {
                panic!("replay precedes stream exit and live output");
            };
            assert_eq!(frame[1], slot);
            match frame[0] {
                5 if !chunked => return (metadata, frame[2..].to_vec()),
                6 if chunked && metadata.is_null() => {
                    metadata = serde_json::from_slice(&frame[2..]).unwrap();
                }
                7 if chunked && !metadata.is_null() => {
                    assert!(frame.len() <= 16 * 1024 + 2);
                    data.extend_from_slice(&frame[2..]);
                }
                8 if chunked && !metadata.is_null() => return (metadata, data),
                _ => panic!("unexpected replay opcode or order"),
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
        self.tcp_with_replay(false).await
    }
    async fn tcp_with_replay(&self, chunked: bool) -> Client<TcpStream> {
        let stream = TcpStream::connect(self.server.local_addr()).await.unwrap();
        stream.set_nodelay(true).unwrap();
        let (socket, _) = client_async(format!("ws://{}", self.server.local_addr()), stream)
            .await
            .unwrap();
        Client::hello_with_replay(socket, chunked).await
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
        self.peer_sized(client, label, json!({"rows":24,"cols":80}))
            .await
    }

    async fn peer_sized<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        client: &mut Client<S>,
        label: &str,
        size: Value,
    ) -> (String, Value) {
        let ready = self.cwd.path().join(format!("{label}.json"));
        let response = client.rpc(json!({"type":"create_terminal_request","cwd":self.cwd.path(),"workspaceId":self.workspace["id"],"name":"Peer",
            "command":"/usr/bin/python3","args":[concat!(env!("CARGO_MANIFEST_DIR"),"/tests/fixtures/terminal_peer.py"),ready],"size":size})).await;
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
async fn restored_subscriptions_and_invalid_creates_preserve_validation_and_process_ownership() {
    let fixture = Fixture::new().await;
    let mut client = fixture.tcp().await;
    for extra in [
        json!({"size":{"rows":65536,"cols":80}}),
        json!({"size":{"rows":129,"cols":80}}),
        json!({"size":{"rows":24,"cols":257}}),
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
        assert!(response["payload"]["error"].is_null());
        let Frame::Binary(replay) = client.next().await else {
            panic!("expected legacy restore after ack");
        };
        assert_eq!(replay[0], 5);
        assert_eq!(replay[1] as u64, response["payload"]["slot"]);
        let mut rendered = vt100::Parser::default();
        rendered.process(&replay[2..]);
        assert!(rendered.screen().contents().trim().is_empty());
    }
    let capture = client
        .rpc(json!({"type":"capture_terminal_request","terminalId":terminal,"stripAnsi":true}))
        .await;
    assert_eq!(capture["type"], "capture_terminal_response");
    assert_eq!(capture["payload"]["totalLines"], 24);
    assert_eq!(capture["payload"]["lines"].as_array().unwrap().len(), 24);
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chunked_default_and_legacy_reconnect_restore_offline_screen_and_continue_live_without_gaps()
 {
    let fixture = Fixture::new().await;
    let mut control = fixture.unix().await;
    let (terminal, pids) = fixture
        .peer_sized(&mut control, "screen", json!({"rows":3,"cols":16}))
        .await;
    let slot = control.subscribe(&terminal).await;
    let initial = b"one\r\ntwo\r\nthree\r\nfour\r\n\x1b[31mLAST\x1b[0m";
    let hex: String = initial.iter().map(|byte| format!("{byte:02x}")).collect();
    control
        .input(slot, format!("emit:{hex}\n").as_bytes())
        .await;
    assert_eq!(control.output_until(slot, b"\x1b[0m").await, initial);
    let mut client = fixture.tcp_with_replay(true).await;
    let response = client
        .rpc(json!({"type":"subscribe_terminal_request","terminalId":terminal}))
        .await;
    assert!(response["payload"]["error"].is_null());
    let restored_slot = response["payload"]["slot"].as_u64().unwrap() as u8;
    let (metadata, replay) = client.replay(restored_slot, true).await;
    assert_eq!(
        metadata,
        json!({"rows":3,"cols":16,"retainedHistoryLines":2})
    );
    let capture = control
        .rpc(json!({"type":"capture_terminal_request","terminalId":terminal}))
        .await;
    assert_eq!(
        capture["payload"]["lines"],
        json!(["one", "two", "three", "four", "LAST"])
    );
    let mut model = vt100::Parser::new(3.try_into().unwrap(), 16.try_into().unwrap(), 256);
    model.process(&replay);
    assert_eq!(model.screen().contents(), "three\nfour\nLAST");
    client.input(restored_slot, b"echo:+LIVE\n").await;
    let live = client.output_until(restored_slot, b"+LIVE\n").await;
    assert_eq!(live, b"+LIVE\n");
    model.process(&live);
    control.output_until(slot, b"+LIVE\n").await;
    client.socket.close(None).await.unwrap();
    control.input(slot, b"echo:OFFLINE\n").await;
    control.output_until(slot, b"OFFLINE\n").await;
    model.process(b"OFFLINE\n");
    let mut reconnect = fixture.tcp().await;
    let response = reconnect.rpc(json!({"type":"subscribe_terminal_request","terminalId":terminal,"restore":{"mode":"full-snapshot"}})).await;
    let new_slot = response["payload"]["slot"].as_u64().unwrap() as u8;
    let (_, replay) = reconnect.replay(new_slot, false).await;
    let mut recovered = vt100::Parser::new(3.try_into().unwrap(), 16.try_into().unwrap(), 256);
    recovered.process(&replay);
    assert_eq!(recovered.screen().contents(), model.screen().contents());
    assert_eq!(
        recovered.screen().cursor_position(),
        model.screen().cursor_position()
    );
    let range = reconnect.rpc(json!({"type":"capture_terminal_request","terminalId":terminal,"start":-2,"end":-1,"stripAnsi":false})).await;
    assert_eq!(range["payload"]["lines"].as_array().unwrap().len(), 2);
    assert!(range["payload"]["totalLines"].as_u64().unwrap() > 3);
    let visible = reconnect.rpc(json!({"type":"subscribe_terminal_request","terminalId":terminal,"restore":{"mode":"visible-snapshot","scrollbackLines":0}})).await;
    let new_slot = visible["payload"]["slot"].as_u64().unwrap() as u8;
    let (_, replay) = reconnect.replay(new_slot, false).await;
    let mut visible = vt100::Parser::new(3.try_into().unwrap(), 16.try_into().unwrap(), 256);
    visible.process(&replay);
    assert_eq!(visible.screen().scrollback_len(), 0);
    assert_eq!(visible.screen().contents(), model.screen().contents());
    fixture.server.shutdown().await.unwrap();
    reaped(&pids).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconnect_restores_origin_margins_and_keeps_live_scroll_out_of_headers() {
    let fixture = Fixture::new().await;
    let mut control = fixture.unix().await;
    let (terminal, pids) = fixture
        .peer_sized(&mut control, "origin-region", json!({"rows":4,"cols":8}))
        .await;
    let control_slot = control.subscribe(&terminal).await;
    let initial = b"HEAD\r\nregion\r\nbody\r\nFOOT\x1b[2;3r\x1b[?6h\x1b[44m";
    let hex: String = initial.iter().map(|byte| format!("{byte:02x}")).collect();
    control
        .input(control_slot, format!("emit:{hex}\n").as_bytes())
        .await;
    assert_eq!(
        control.output_until(control_slot, b"\x1b[44m").await,
        initial
    );
    let parser = || vt100::Parser::new(4.try_into().unwrap(), 8.try_into().unwrap(), 256);
    let mut source = parser();
    source.process(initial);
    let assert_state = |actual: &vt100::Parser, source: &vt100::Parser| {
        let actual = actual.screen();
        let expected = source.screen();
        assert!(actual.origin_mode());
        assert_eq!(actual.scroll_region(), (1, 2));
        assert_eq!(actual.cursor_position(), expected.cursor_position());
        assert_eq!(
            actual.attributes_formatted(),
            expected.attributes_formatted()
        );
        assert_eq!(actual.scrollback_len(), 0, "region scroll is not history");
        for row in 0..4 {
            for col in 0..8 {
                assert_eq!(actual.cell(row, col), expected.cell(row, col));
            }
        }
        assert_eq!(actual.cell(0, 0).unwrap().contents(), "H");
        assert_eq!(actual.cell(3, 0).unwrap().contents(), "F");
    };
    for round in 0..6 {
        let chunked = round % 2 == 0;
        let mut client = fixture.tcp_with_replay(chunked).await;
        let mut request = json!({"type":"subscribe_terminal_request","terminalId":terminal});
        if round > 1 {
            request["restore"] = json!({"mode":if round < 4 { "full-snapshot" } else { "visible-snapshot" },"scrollbackLines":0});
        }
        let response = client.rpc(request).await;
        assert!(response["payload"]["error"].is_null(), "{response}");
        let slot = response["payload"]["slot"].as_u64().unwrap() as u8;
        let (_, replay) = client.replay(slot, chunked).await;
        let mut restored = parser();
        restored.process(&replay);
        assert_state(&restored, &source);
        let suffix = b"\x1b[2;1HX\r\nY\r\nZ\x1b[1;1H\x1bM!\x1b[0m";
        let hex: String = suffix.iter().map(|byte| format!("{byte:02x}")).collect();
        client.input(slot, format!("emit:{hex}\n").as_bytes()).await;
        let live = client.output_until(slot, b"\x1b[0m").await;
        assert_eq!(live, suffix);
        assert_eq!(control.output_until(control_slot, b"\x1b[0m").await, suffix);
        source.process(suffix);
        restored.process(&live);
        assert_state(&restored, &source);
        client.socket.close(None).await.unwrap();
    }
    fixture.server.shutdown().await.unwrap();
    reaped(&pids).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn split_tab_and_saved_slot_controls_survive_alternate_reconnects() {
    let fixture = Fixture::new().await;
    let mut control = fixture.unix().await;
    let (terminal, pids) = fixture
        .peer_sized(
            &mut control,
            "tabs-saved-slots",
            json!({"rows":4,"cols":16}),
        )
        .await;
    let control_slot = control.subscribe(&terminal).await;
    let parser = || vt100::Parser::new(4.try_into().unwrap(), 16.try_into().unwrap(), 256);
    let mut source = parser();
    // Each part is observed live before the next is emitted, so the kernel
    // must retain CSI/ESC tails across distinct PTY output chunks.
    for part in [
        b"\x1b[3".as_slice(),
        b"g\x1b[5G\x1b",
        b"H\x1b[2;3H\x1b[31;44m\x1b[?1048",
        b"h\x1b[?1049h\x1b[3g\x1b[11G\x1bH\x1b[3;5H\x1b[32;45m\x1b",
        b"7\x1b[0m\x1b[1;2H",
    ] {
        let hex: String = part.iter().map(|byte| format!("{byte:02x}")).collect();
        control
            .input(control_slot, format!("emit:{hex}\n").as_bytes())
            .await;
        assert_eq!(control.output_until(control_slot, part).await, part);
        source.process(part);
    }
    for (round, suffix) in [
        b"\t!\x1b8+\x1b[0m".as_slice(),
        b"\x1b[?1049l\x1b[?1048l@\t!\x1b[0m",
        b"\x1b[?47h\x1b8#\x1b[0m",
        b"\x1b[?47l\x1b[?47h\r\t!\x1b[0m",
    ]
    .into_iter()
    .enumerate()
    {
        let chunked = round % 2 == 0;
        let mut client = fixture.tcp_with_replay(chunked).await;
        let response = client
            .rpc(json!({"type":"subscribe_terminal_request","terminalId":terminal}))
            .await;
        assert!(response["payload"]["error"].is_null(), "{response}");
        let slot = response["payload"]["slot"].as_u64().unwrap() as u8;
        let (_, replay) = client.replay(slot, chunked).await;
        let mut restored = parser();
        restored.process(&replay);
        let hex: String = suffix.iter().map(|byte| format!("{byte:02x}")).collect();
        client.input(slot, format!("emit:{hex}\n").as_bytes()).await;
        assert_eq!(client.output_until(slot, b"\x1b[0m").await, suffix);
        assert_eq!(control.output_until(control_slot, b"\x1b[0m").await, suffix);
        source.process(suffix);
        restored.process(suffix);
        assert_eq!(
            restored.screen().alternate_screen(),
            source.screen().alternate_screen()
        );
        assert_eq!(
            restored.screen().attributes_formatted(),
            source.screen().attributes_formatted()
        );
        for alternate in [false, true] {
            let actual = restored.screen().buffer_view(alternate);
            let expected = source.screen().buffer_view(alternate);
            assert_eq!(actual.tab_stops(), expected.tab_stops());
            assert_eq!(actual.cursor_position(), expected.cursor_position());
            for row in 0..4 {
                for col in 0..16 {
                    assert_eq!(actual.cell(row, col), expected.cell(row, col));
                }
            }
        }
        client.socket.close(None).await.unwrap();
    }
    fixture.server.shutdown().await.unwrap();
    reaped(&pids).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hidden_tabs_refuse_snapshot_without_replacing_live_owner_and_can_recover() {
    let fixture = Fixture::new().await;
    let mut control = fixture.unix().await;
    let (terminal, pids) = fixture.peer(&mut control, "hidden-tabs").await;
    let slot = control.subscribe(&terminal).await;
    control.resize(slot, json!({"rows":4,"cols":8})).await;
    control.input(slot, b"emit:5245414459\n").await;
    assert_eq!(control.output_until(slot, b"READY").await, b"READY");
    for chunked in [false, true] {
        let mut other = fixture.tcp_with_replay(chunked).await;
        let response = control
            .rpc(json!({"type":"subscribe_terminal_request","terminalId":terminal}))
            .await;
        assert_eq!(
            response["payload"]["error"],
            "Terminal has tab stops outside the current viewport; resize or clear tabs before restoring"
        );
        assert!(response["payload"]["slot"].is_null());
        let rejected = other
            .rpc(json!({"type":"subscribe_terminal_request","terminalId":terminal}))
            .await;
        assert!(rejected["payload"]["error"].is_string());
        let list = other.rpc(json!({"type":"list_terminals_request"})).await;
        assert_eq!(list["payload"]["terminals"][0]["id"], terminal);
        // The failed replacement must leave the old live input/output slot usable.
        control.input(slot, b"echo:LIVE\n").await;
        assert_eq!(control.output_until(slot, b"LIVE\n").await, b"LIVE\n");
        other.socket.close(None).await.unwrap();
    }
    // Clear the inaccessible stops, then create one inside the viewport.
    let initial = b"\x1b[3g\x1b[5G\x1bH\r";
    let hex: String = initial.iter().map(|byte| format!("{byte:02x}")).collect();
    control
        .input(slot, format!("emit:{hex}\n").as_bytes())
        .await;
    assert_eq!(control.output_until(slot, initial).await, initial);
    for chunked in [false, true] {
        let mut other = fixture.tcp_with_replay(chunked).await;
        let ack = other
            .rpc(json!({"type":"subscribe_terminal_request","terminalId":terminal}))
            .await;
        assert!(ack["payload"]["error"].is_null(), "{ack}");
        let restored_slot = ack["payload"]["slot"].as_u64().unwrap() as u8;
        let (_, replay) = other.replay(restored_slot, chunked).await;
        let mut model = vt100::Parser::new(4.try_into().unwrap(), 8.try_into().unwrap(), 256);
        model.process(&replay);
        assert_eq!(model.screen().tab_stops(), vec![4]);
        other.input(restored_slot, b"emit:0d0921\n").await;
        let live = other.output_until(restored_slot, b"\r\t!").await;
        assert_eq!(control.output_until(slot, b"\r\t!").await, live);
        model.process(&live);
        assert_eq!(model.screen().cursor_position().1, 5);
        other.socket.close(None).await.unwrap();
    }
    fixture.server.shutdown().await.unwrap();
    reaped(&pids).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipelined_unsubscribe_subscribe_and_json_input_preserve_socket_order() {
    let fixture = Fixture::new().await;
    let mut client = fixture.tcp().await;
    let (terminal, pids) = fixture.peer(&mut client, "ordered-control").await;
    client.subscribe(&terminal).await;
    for turn in 0..64 {
        let request_id = format!("replace-{turn}");
        let marker = format!("TURN-{turn}\n");
        // No response barrier or sleep between these frames. A late unsubscribe
        // or early input used to remove/miss the acknowledged new observer.
        client
            .send(json!({"type":"unsubscribe_terminal_request","terminalId":terminal}))
            .await;
        client.send(json!({"type":"subscribe_terminal_request","terminalId":terminal,"requestId":request_id,"restore":{"mode":"live"}})).await;
        client.send(json!({"type":"terminal_input","terminalId":terminal,"message":{"type":"input","data":format!("echo:{marker}")}})).await;
        let response = loop {
            let Frame::Json(response) = client.next().await else {
                panic!("new ack precedes pipelined input output");
            };
            if response["payload"]["requestId"] == request_id {
                break response;
            }
            client.events.push_back(response);
        };
        assert!(response["payload"]["error"].is_null(), "{response}");
        let slot = response["payload"]["slot"].as_u64().unwrap() as u8;
        assert_eq!(
            client.output_until(slot, marker.as_bytes()).await,
            marker.as_bytes()
        );
    }
    fixture.server.shutdown().await.unwrap();
    reaped(&pids).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chunked_snapshot_and_pipelined_live_share_one_cut_and_never_interleave() {
    let fixture = Fixture::new().await;
    let mut control = fixture.unix().await;
    let (terminal, pids) = fixture.peer(&mut control, "replay-cut").await;
    let slot = control.subscribe(&terminal).await;
    control.resize(slot, json!({"rows":48,"cols":128})).await;
    control.input(slot, b"size\n").await;
    assert_eq!(control.output_until(slot, b"\n").await, b"SIZE:48x128\n");
    // Enough independently styled cells to require multiple 16 KiB data frames.
    let initial = (0..48)
        .map(|_| "\x1b[31ma\x1b[32mb".repeat(64))
        .collect::<Vec<_>>()
        .join("\r\n");
    for part in initial.as_bytes().chunks(8 * 1024) {
        let hex: String = part.iter().map(|byte| format!("{byte:02x}")).collect();
        control
            .input(slot, format!("emit:{hex}\n").as_bytes())
            .await;
        let mut bytes = Vec::new();
        timeout(DEADLINE, async {
            while bytes.len() < part.len() {
                if let Frame::Binary(frame) = control.next().await {
                    assert_eq!(&frame[..2], &[1, slot]);
                    bytes.extend_from_slice(&frame[2..]);
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(bytes, part);
    }
    let mut restored = fixture.tcp_with_replay(true).await;
    restored
        .send(json!({"type":"subscribe_terminal_request","terminalId":terminal,"requestId":"cut"}))
        .await;
    // The ordered lane admits this input after the snapshot cut but while its
    // multi-frame replay is still being delivered by the stream task.
    restored.send(json!({"type":"terminal_input","terminalId":terminal,"message":{"type":"input","data":"echo:AFTER-CUT\n"}})).await;
    let response = loop {
        let Frame::Json(response) = restored.next().await else {
            panic!("ack before replay");
        };
        if response["payload"]["requestId"] == "cut" {
            break response;
        }
    };
    assert!(response["payload"]["error"].is_null());
    let slot = response["payload"]["slot"].as_u64().unwrap() as u8;
    let (_, replay) = restored.replay(slot, true).await;
    assert!(
        replay.len() > 16 * 1024,
        "fixture must require multiple ReplayData frames"
    );
    assert!(!replay.windows(9).any(|bytes| bytes == b"AFTER-CUT"));
    let live = restored.output_until(slot, b"AFTER-CUT\n").await;
    assert_eq!(live, b"AFTER-CUT\n");
    let mut expected =
        vt100::Parser::new(48_u16.try_into().unwrap(), 128_u16.try_into().unwrap(), 256);
    // The output barrier used to confirm resize also belongs to the screen.
    expected.process(b"SIZE:48x128\n");
    expected.process(initial.as_bytes());
    expected.process(&live);
    let mut actual =
        vt100::Parser::new(48_u16.try_into().unwrap(), 128_u16.try_into().unwrap(), 256);
    actual.process(&replay);
    actual.process(&live);
    assert_eq!(actual.screen().contents(), expected.screen().contents());
    assert_eq!(
        actual.screen().cursor_position(),
        expected.screen().cursor_position()
    );
    fixture.server.shutdown().await.unwrap();
    reaped(&pids).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_terminal_control_lane_closes_only_its_owner_and_preserves_other_rpc_and_pty() {
    let fixture = Fixture::new().await;
    let mut stalled = fixture.tcp().await;
    let mut healthy = fixture.unix().await;
    let (paused, paused_pids) = fixture.peer(&mut stalled, "blocked-input").await;
    let slot = stalled.subscribe(&paused).await;
    stalled.input(slot, b"pause\n").await;
    assert_eq!(stalled.output_until(slot, b"PAUSED\n").await, b"PAUSED\n");
    // The peer has stopped reading. One write fills the PTY and waits, while
    // subsequent tiny input frames saturate only this session's control lane.
    stalled.send(json!({"type":"terminal_input","terminalId":paused,"message":{"type":"input","data":"x".repeat(48 * 1024)}})).await;
    for _ in 0..32 {
        let frame = json!({"type":"session","message":{"type":"terminal_input","terminalId":paused,"message":{"type":"input","data":"x"}}});
        if stalled
            .socket
            .send(Message::text(frame.to_string()))
            .await
            .is_err()
        {
            break;
        }
    }
    assert!(matches!(
        timeout(DEADLINE, stalled.socket.next()).await.unwrap(),
        Some(Ok(Message::Close(_))) | None | Some(Err(_))
    ));
    assert_eq!(healthy.rpc(json!({"type":"ping"})).await["type"], "pong");
    let (other, other_pids) = fixture.peer(&mut healthy, "independent-input").await;
    let slot = healthy.subscribe(&other).await;
    healthy.input(slot, b"echo:HEALTHY\n").await;
    assert_eq!(healthy.output_until(slot, b"HEALTHY\n").await, b"HEALTHY\n");
    assert!(
        tokio::fs::try_exists(format!("/proc/{}", paused_pids["pid"]))
            .await
            .unwrap()
    );
    fixture.server.shutdown().await.unwrap();
    reaped(&paused_pids).await;
    reaped(&other_pids).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ended_terminal_can_restore_final_screen_before_exit_and_missing_capture_is_empty() {
    let fixture = Fixture::new().await;
    let mut client = fixture.tcp().await;
    let (terminal, pids) = fixture.peer(&mut client, "ended-screen").await;
    let slot = client.subscribe(&terminal).await;
    client.input(slot, b"echo:retained\nexit\n").await;
    client.output_until(slot, b"FINAL\n").await;
    client.exit(&terminal).await;
    reaped(&pids).await;
    let mut late = fixture.tcp_with_replay(true).await;
    let response = late
        .rpc(json!({"type":"subscribe_terminal_request","terminalId":terminal}))
        .await;
    assert!(response["payload"]["error"].is_null());
    let slot = response["payload"]["slot"].as_u64().unwrap() as u8;
    let (_, replay) = late.replay(slot, true).await;
    let mut model = vt100::Parser::default();
    model.process(&replay);
    assert!(model.screen().contents().contains("retained"));
    assert!(model.screen().contents().contains("FINAL"));
    assert!(late.exit(&terminal).await["payload"].get("error").is_none());
    let missing = late
        .rpc(json!({"type":"capture_terminal_request","terminalId":"unknown"}))
        .await;
    assert_eq!(missing["payload"]["lines"], json!([]));
    assert_eq!(missing["payload"]["totalLines"], 0);
    fixture.server.shutdown().await.unwrap();
}
