//! Exercise MCP line boundaries and connection-local EOF on authenticated TCP.
use std::{collections::BTreeMap, net::Ipv4Addr, path::Path, time::Duration};

use paseo_daemon::{
    auth::LocalCredential, dispatch::SessionDispatcher, mcp_gateway::McpTcpServer,
    provider_runs::ProviderLaunchConfig,
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpStream, UnixListener, UnixStream},
    time::timeout,
};
use uuid::Uuid;

struct Client(BufReader<TcpStream>);

impl Client {
    async fn connect(listener: &McpTcpServer, token: &str) -> Self {
        let stream = TcpStream::connect(listener.local_addr()).await.unwrap();
        stream.set_nodelay(true).unwrap();
        let mut client = Self(BufReader::new(stream));
        let auth = client
            .request(json!({
                "jsonrpc":"2.0", "id":1, "method":"paseo/authenticate", "params":{"token":token}
            }))
            .await;
        assert!(auth["authorized"] == true);
        let init = client
            .request(json!({
                "jsonrpc":"2.0", "id":2, "method":"initialize", "params":{
                    "protocolVersion":"2025-06-18", "capabilities":{},
                    "clientInfo":{"name":"framing-test", "version":"1"}
                }
            }))
            .await;
        assert_eq!(init["protocolVersion"], "2025-06-18");
        client
            .send(&json!({"jsonrpc":"2.0", "method":"notifications/initialized"}))
            .await;
        client
    }

    async fn write(&mut self, bytes: &[u8]) {
        self.0.get_mut().write_all(bytes).await.unwrap();
    }

    async fn send(&mut self, message: &Value) {
        self.write(format!("{message}\n").as_bytes()).await;
    }

    async fn reply(&mut self) -> (u64, Value) {
        let mut line = String::new();
        self.0.read_line(&mut line).await.unwrap();
        assert!(line.ends_with('\n'), "EOF before complete MCP response");
        let mut frame: Value = serde_json::from_str(&line).unwrap();
        assert!(frame["jsonrpc"] == "2.0" && frame.get("error").is_none());
        let id = frame["id"].as_u64().expect("expected numeric request ID");
        assert!(
            frame["result"].is_object(),
            "missing result for request {id}"
        );
        (id, frame["result"].take())
    }

    async fn request(&mut self, request: Value) -> Value {
        self.send(&request).await;
        let (id, result) = self.reply().await;
        assert!(request["id"] == id, "unexpected reply ID {id}");
        result
    }

    async fn expect_eof(&mut self) {
        assert!(
            self.0.fill_buf().await.unwrap().is_empty(),
            "extra MCP reply"
        );
    }
}

// Connecting signals raw mode. Report exactly what reached the PTY up to
// the final newline, even if a disconnect suppressed the tool's reply.
const PEER: &str = r#"
import signal, socket, sys, tty
signal.alarm(20)
tty.setraw(0)
with socket.socket(socket.AF_UNIX) as peer:
    peer.connect('input.sock')
    peer.sendall(sys.stdin.buffer.readline(128))
"#;

async fn input_probe(dispatcher: &SessionDispatcher, cwd: &Path) -> (String, UnixStream) {
    let socket = UnixListener::bind(cwd.join("input.sock")).unwrap();
    let created = dispatcher
        .dispatch(json!({
            "type":"workspace.create.request", "requestId":"workspace",
            "source":{"kind":"directory", "path":cwd}
        }))
        .await;
    let workspace = created["payload"]["workspace"]["id"].as_str().unwrap();
    let terminal = dispatcher
        .dispatch(json!({
            "type":"create_terminal_request", "requestId":"pty", "cwd":cwd,
            "workspaceId":workspace, "command":"/usr/bin/python3", "args":["-I", "-c", PEER]
        }))
        .await;
    let id = terminal["payload"]["terminal"]["id"].as_str().unwrap();
    let (peer, _) = socket.accept().await.unwrap();
    (id.to_owned(), peer)
}

fn assert_sent(result: &Value) {
    assert_eq!(result["isError"], false);
    assert_eq!(result["structuredContent"]["success"], true);
}

async fn exercise() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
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
    let token = format!("test-frame-{}", Uuid::new_v4().simple());
    let listener = McpTcpServer::bind_with_tool_allowlist(
        (Ipv4Addr::LOCALHOST, 0).into(),
        dispatcher.clone(),
        LocalCredential::from_token(&token).unwrap(),
        ["send_terminal_keys"],
    )
    .await
    .unwrap();
    let (terminal, mut peer) = input_probe(&dispatcher, cwd.path()).await;
    let mut first = Client::connect(&listener, &token).await;
    let mut second = Client::connect(&listener, &token).await;
    let keys = |id: u64, text: &str| {
        json!({
            "jsonrpc":"2.0", "id":id, "method":"tools/call", "params":{
                "name":"send_terminal_keys", "arguments":{"terminalId":terminal, "keys":text, "literal":true}
            }
        })
    };
    let ping = |id: u64| json!({"jsonrpc":"2.0", "id":id, "method":"ping"});

    // Split inside a UTF-8 code point, then withhold only the delimiter.
    // The second connection's A must reach the PTY before the first call.
    let split = keys(3, "界").to_string();
    let (prefix, suffix) = split.as_bytes().split_at(split.find('界').unwrap() + 1);
    first.write(prefix).await;
    assert_eq!(second.request(ping(3)).await, json!({}));
    first.write(suffix).await;
    assert_sent(&second.request(keys(4, "A")).await);
    first.write(b"\n").await;
    let (id, result) = first.reply().await;
    assert_eq!(id, 3);
    assert_sent(&result);

    // One write, three frames. Control replies can overtake the tool.
    let list = json!({"jsonrpc":"2.0", "id":6, "method":"tools/list"});
    let batch = format!("{}\n{}\n{list}\n", keys(4, "B"), ping(5));
    first.write(batch.as_bytes()).await;
    let mut replies = BTreeMap::new();
    for _ in 0..3 {
        let (id, result) = first.reply().await;
        assert!(replies.insert(id, result).is_none(), "duplicate reply {id}");
    }
    assert_sent(&replies[&4]);
    assert_eq!(replies[&5], json!({}));
    assert_eq!(replies[&6]["tools"][0]["name"], "send_terminal_keys");

    // Valid JSON without LF. Read through EOF to catch any extra response,
    // including a late duplicate of an already completed request.
    let tail = keys(7, "X");
    first.write(tail.to_string().as_bytes()).await;
    first.0.get_mut().shutdown().await.unwrap();
    first.expect_eof().await;

    assert_eq!(second.request(ping(7)).await, json!({}));
    assert_sent(&second.request(keys(8, "|")).await);
    let mut fresh = Client::connect(&listener, &token).await;
    // Replay the same bytes with LF. Only this copy may write X, after |.
    assert_sent(&fresh.request(tail).await);
    assert_sent(&fresh.request(keys(8, "\n")).await);
    let mut observed = String::new();
    peer.read_to_string(&mut observed).await.unwrap();
    assert_eq!(observed, "A界B|X\n", "unexpected PTY input");

    listener.shutdown().await.unwrap();
    second.expect_eof().await;
    fresh.expect_eof().await;
    dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn split_and_coalesced_requests_reply_once_and_unterminated_eof_is_local() {
    timeout(Duration::from_secs(15), exercise())
        .await
        .expect("MCP framing test timed out");
}
