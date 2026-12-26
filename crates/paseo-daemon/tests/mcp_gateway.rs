//! Offline MCP over authenticated loopback TCP, using the real session dispatcher.
//! The provider protocol peer is a local fixture process, never a real model.
use std::{net::Ipv4Addr, os::unix::fs::PermissionsExt, sync::Arc, time::Duration};

use paseo_daemon::provider_runs::ProviderLaunchConfig;

use paseo_daemon::{auth::LocalCredential, dispatch::SessionDispatcher, mcp_gateway::McpTcpServer};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    time::timeout,
};

#[path = "mcp_gateway/permission_race.rs"]
mod permission_race;

struct Fixture {
    server: McpTcpServer,
    dispatcher: Arc<SessionDispatcher>,
    workspace: Value,
    cwd: TempDir,
    _home: TempDir,
}

impl Fixture {
    async fn start() -> Self {
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let peer = home.path().join("claude-peer");
        tokio::fs::write(&peer, include_bytes!("fixtures/provider_peer.py"))
            .await
            .unwrap();
        tokio::fs::set_permissions(&peer, std::fs::Permissions::from_mode(0o700))
            .await
            .unwrap();
        let config = ProviderLaunchConfig {
            claude: peer,
            pi: home.path().join("disabled-pi"),
            codex: home.path().join("disabled-codex"),
            antigravity: home.path().join("disabled-agy"),
            env: [(
                "DAEMON_PEER_LOG".into(),
                home.path()
                    .join("peer.jsonl")
                    .to_string_lossy()
                    .into_owned(),
            )]
            .into(),
            shutdown_timeout: Duration::from_millis(200),
            ..ProviderLaunchConfig::default()
        };
        let dispatcher = SessionDispatcher::open_with_providers(home.path(), config)
            .await
            .unwrap();
        let created = dispatcher
            .dispatch(json!({
                "type":"workspace.create.request", "requestId":"setup",
                "source":{"kind":"directory","path":cwd.path()}
            }))
            .await;
        assert_eq!(created["type"], "workspace.create.response", "{created}");
        let workspace = created["payload"]["workspace"]["id"].clone();
        assert!(workspace.is_string());
        let server = McpTcpServer::bind(
            (Ipv4Addr::LOCALHOST, 0).into(),
            dispatcher.clone(),
            LocalCredential::from_token(&"X".repeat(43)).unwrap(),
        )
        .await
        .unwrap();
        Self {
            server,
            dispatcher,
            workspace,
            cwd,
            _home: home,
        }
    }

    async fn connect(&self) -> Client {
        let stream = TcpStream::connect(self.server.local_addr()).await.unwrap();
        stream.set_nodelay(true).unwrap();
        let mut client = Client(BufReader::new(stream));
        let auth = client
            .rpc("paseo/authenticate", json!({"token":"X".repeat(43)}))
            .await;
        assert_eq!(auth["result"]["authorized"], true);
        let init = client
            .rpc(
                "initialize",
                json!({"protocolVersion":"2025-06-18", "capabilities":{},
            "clientInfo":{"name":"offline-tests","version":"1"}}),
            )
            .await;
        assert_eq!(init["result"]["protocolVersion"], "2025-06-18");
        client
            .write(json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
            .await;
        client
    }

    async fn stop(self) {
        self.server.shutdown().await.unwrap();
        self.dispatcher.shutdown().await;
    }
}

#[tokio::test]
async fn auth_requires_a_bounded_request_id_before_processing_pipelined_frames() {
    let f = Fixture::start().await;
    let at_limit = "界".repeat(85) + "a";
    assert_eq!(at_limit.len(), 256);
    for (id, correct_token, expected_error) in [
        (None, true, None),
        (Some(Value::Null), true, Some(-32600)),
        (Some(json!({"unexpected":1})), true, Some(-32600)),
        (Some(json!(format!("{at_limit}b"))), true, Some(-32600)),
        (Some(json!(7)), false, Some(-32001)),
        (Some(json!(at_limit)), true, None),
    ] {
        let stream = TcpStream::connect(f.server.local_addr()).await.unwrap();
        let mut client = Client(BufReader::new(stream));
        let token = if correct_token { "X" } else { "Y" };
        let mut auth = json!({"jsonrpc":"2.0","method":"paseo/authenticate",
            "params":{"token":token.repeat(43)}});
        if let Some(id) = &id {
            auth["id"] = id.clone();
        }
        let mut frames = serde_json::to_vec(&auth).unwrap();
        frames.extend_from_slice(b"\n{\"jsonrpc\":\"2.0\",\"id\":8,\"method\":\"ping\"}\n");
        client.0.get_mut().write_all(&frames).await.unwrap();
        if let Some(code) = expected_error {
            let reply = client.receive().await;
            assert_eq!(reply["error"]["code"], code);
            let expected_id = if correct_token { Value::Null } else { json!(7) };
            assert_eq!(reply.get("id"), Some(&expected_id));
            assert!(reply.get("result").is_none());
        } else if let Some(id) = id {
            let reply = client.receive().await;
            assert_eq!(reply["id"], id);
            assert_eq!(reply["result"]["authorized"], true);
            let pong = client.receive().await;
            assert_eq!(pong["id"], 8);
            assert_eq!(pong["result"], json!({}));
            continue;
        }
        let rest = timeout(Duration::from_secs(2), client.0.fill_buf())
            .await
            .expect("listener kept rejected client open")
            .unwrap();
        assert!(
            rest.is_empty(),
            "unexpected reply after failed authentication"
        );
    }
    f.stop().await;
}

struct Client(BufReader<TcpStream>);
impl Client {
    async fn write(&mut self, value: Value) {
        let mut frame = serde_json::to_vec(&value).unwrap();
        frame.push(b'\n');
        self.0.get_mut().write_all(&frame).await.unwrap();
    }

    async fn rpc(&mut self, method: &str, params: Value) -> Value {
        // Reuse the same completed ID on both connections to catch stale registrations.
        self.write(json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))
            .await;
        let response = self.receive().await;
        assert_eq!(response["id"], 1);
        response
    }

    async fn receive(&mut self) -> Value {
        let mut line = String::new();
        timeout(Duration::from_secs(10), self.0.read_line(&mut line))
            .await
            .unwrap()
            .unwrap();
        serde_json::from_str(&line).unwrap()
    }

    async fn call(&mut self, name: &str, arguments: Value) -> Value {
        self.rpc("tools/call", json!({"name":name,"arguments":arguments}))
            .await
    }

    async fn ok(&mut self, name: &str, arguments: Value) -> Value {
        let response = self.call(name, arguments).await;
        let result = &response["result"];
        assert_eq!(result["isError"], false, "{name}: {response}");
        let text = result["content"][0]["text"].as_str().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(text).unwrap(),
            result["structuredContent"]
        );
        result["structuredContent"].clone()
    }

    async fn error(&mut self, name: &str, arguments: Value, code: &str) {
        let response = self.call(name, arguments).await;
        assert_eq!(response["result"]["isError"], true, "{name}: {response}");
        assert_eq!(
            response["result"]["structuredContent"]["error"]["code"], code,
            "{name}: {response}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_clients_see_compact_agent_results_and_projected_activity() {
    let f = Fixture::start().await;
    let (mut a, mut b) = tokio::join!(f.connect(), f.connect());
    let args = |title: &str| json!({"cwd":f.cwd.path(),"workspaceId":f.workspace,"provider":"pi","title":title});
    let (first, second) = tokio::join!(
        a.ok("create_agent", args("first")),
        b.ok("create_agent", args("second"))
    );
    let id = first["agentId"].as_str().unwrap();
    assert_ne!(id, second["agentId"]);
    assert_eq!(first["type"], "pi");
    assert_eq!(first["status"], "idle");
    assert_eq!(first["workspaceId"], f.workspace);
    assert!(first.get("requestId").is_none());
    let (page, status) = tokio::join!(
        a.ok(
            "list_agents",
            json!({"workspaceId":f.workspace,"limit":1.0})
        ),
        b.ok("get_agent_status", json!({"agentId":id}))
    );
    assert_eq!(page["totalCount"], 2, "{page}");
    assert_eq!(page["hasMore"], true);
    assert_eq!(page["agents"].as_array().unwrap().len(), 1);
    assert_eq!(status["status"], "idle");
    assert_eq!(status["snapshot"]["id"], id);
    let filtered = a
        .ok("list_agents", json!({"query":"first","cwd":f.cwd.path()}))
        .await;
    assert_eq!(filtered["totalCount"], 1);
    assert_eq!(filtered["agents"][0]["agentId"], id);
    assert_eq!(filtered["agents"][0]["title"], "first");
    assert!(filtered["agents"][0].get("project").is_none());
    assert!(filtered["agents"][0].get("agent").is_none());

    for text in ["older", "recent"] {
        let row = serde_json::from_value(json!({"timestamp":"2026-12-09T00:00:00Z","provider":"pi",
            "item":{"type":"user_message","messageId":text,"text":text},"privateMetadata":"not-for-display"})).unwrap();
        f.dispatcher
            .storage()
            .timelines
            .append(id, row)
            .await
            .unwrap();
    }
    let activity = b
        .ok("get_agent_activity", json!({"agentId":id,"limit":1.0}))
        .await;
    assert_eq!(activity["updateCount"], 2, "{activity}");
    assert_eq!(activity["agentId"], id);
    assert_eq!(
        activity["currentModeId"],
        status["snapshot"]["currentModeId"]
    );
    assert!(
        activity["content"]
            .as_str()
            .unwrap()
            .contains("[User] recent"),
        "{activity}"
    );
    assert!(!activity.to_string().contains("older"));
    assert!(!activity.to_string().contains("not-for-display"));
    assert!(activity.get("entries").is_none());
    assert_eq!(
        a.ok("cancel_agent", json!({"agentId":id})).await,
        json!({"success":true})
    );
    let archived = f
        .dispatcher
        .dispatch(json!({"type":"archive_agent_request","agentId":id,"requestId":"archive"}))
        .await;
    assert_eq!(archived["type"], "agent_archived");
    assert!(
        f.dispatcher
            .storage()
            .agents
            .get(id)
            .unwrap()
            .archived_at
            .is_some()
    );
    b.error(
        "send_agent_prompt",
        json!({"agentId":id,"prompt":"must not launch"}),
        "PROMPT_REJECTED",
    )
    .await;
    assert_eq!(a.ok("list_agents", json!({})).await["totalCount"], 1);
    assert_eq!(
        a.ok("list_agents", json!({"includeArchived":true})).await["totalCount"],
        2
    );
    f.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn creation_uses_workspace_cwd_and_directory_agents_remain_discoverable() {
    let f = Fixture::start().await;
    let (mut a, mut b) = tokio::join!(f.connect(), f.connect());
    let hidden = a
        .ok(
            "create_agent",
            json!({
                "workspaceId":f.workspace,"provider":"pi","title":"background",
                "settings":{"modeId":"plan","thinkingOptionId":"high"},
                "background":true,"notifyOnFinish":false
            }),
        )
        .await;
    assert_eq!(hidden["cwd"], json!(f.cwd.path()));
    assert_eq!(hidden["workspaceId"], f.workspace);
    assert_eq!(hidden["currentModeId"], "plan");
    let status = b
        .ok("get_agent_status", json!({"agentId":hidden["agentId"]}))
        .await;
    assert_eq!(status["snapshot"]["thinkingOptionId"], "high");
    assert_eq!(status["snapshot"]["background"], true);
    assert_eq!(a.ok("list_agents", json!({})).await["totalCount"], 0);
    assert_eq!(
        b.ok("list_agents", json!({"includeBackground":true})).await["totalCount"],
        1
    );

    // Two callers targeting a new directory must share one workspace. Neither
    // record should disappear from the discovery projection after creation.
    let directory = tempfile::tempdir().unwrap();
    let args = json!({"provider":"pi", "cwd":directory.path()});
    let (left, right) = tokio::join!(
        a.ok("create_agent", args.clone()),
        b.ok("create_agent", args)
    );
    assert_ne!(left["agentId"], right["agentId"]);
    assert!(left["workspaceId"].is_string());
    assert_eq!(left["workspaceId"], right["workspaceId"]);
    assert_ne!(left["workspaceId"], f.workspace);
    assert_eq!(f.dispatcher.storage().workspaces.list_active().len(), 2);
    let listed = b
        .ok("list_agents", json!({"workspaceId":left["workspaceId"]}))
        .await;
    assert_eq!(listed["totalCount"], 2);
    assert!(!f._home.path().join("peer.jsonl").exists());
    f.stop().await;
}

#[tokio::test]
async fn cwd_creation_uses_a_stable_visible_workspace_alongside_web_sessions() {
    let f = Fixture::start().await;
    let mut client = f.connect().await;
    let directory = tempfile::tempdir().unwrap();
    let source = json!({"kind":"directory","path":directory.path()});
    let hidden = f
        .dispatcher
        .dispatch(json!({
            "type":"workspace.create.request","requestId":"hidden",
            "source":source,"background":true
        }))
        .await;
    let hidden = &hidden["payload"]["workspace"];
    assert_eq!(hidden["background"], true);

    let args = json!({"provider":"pi","cwd":directory.path()});
    let first = client.ok("create_agent", args.clone()).await;
    assert_ne!(first["workspaceId"], hidden["id"]);
    // Avoid ties in the millisecond timestamps used by directory discovery.
    f.dispatcher
        .storage()
        .workspaces
        .update(first["workspaceId"].as_str().unwrap(), |ws| {
            ws["createdAt"] = json!("2020-01-01T00:00:00Z");
            Ok(())
        })
        .await
        .unwrap()
        .unwrap();
    let mut web_ids = Vec::new();
    for title in ["Web A", "Web B"] {
        let created = f
            .dispatcher
            .dispatch(json!({
                "type":"workspace.create.request","requestId":title,
                "source":source,"firstAgentContext":{"prompt":title},
                "agent":{"config":{"provider":"pi","cwd":directory.path()}}
            }))
            .await;
        let workspace = &created["payload"]["workspace"];
        assert_eq!(workspace["projectId"], hidden["projectId"]);
        assert_ne!(workspace["id"], first["workspaceId"]);
        assert_eq!(created["payload"]["agent"]["workspaceId"], workspace["id"]);
        web_ids.push(workspace["id"].clone());
    }
    assert_ne!(web_ids[0], web_ids[1]);
    let second = client.ok("create_agent", args).await;
    assert_eq!(second["workspaceId"], first["workspaceId"]);
    let listed = client
        .ok("list_agents", json!({"workspaceId":first["workspaceId"]}))
        .await;
    assert_eq!(listed["totalCount"], 2);
    f.stop().await;
}

#[tokio::test]
async fn invalid_creation_does_not_allocate_a_workspace_or_start_a_provider() {
    let f = Fixture::start().await;
    let mut client = f.connect().await;
    let fresh = tempfile::tempdir().unwrap();
    let cwd = fresh.path();
    for args in [
        json!({"provider":"pi"}),
        json!({"provider":"pi","cwd":cwd,"notifyOnFinish":true}),
        json!({"provider":"pi","cwd":cwd,"title":"t".repeat(61)}),
        json!({"provider":"pi","cwd":cwd,"settings":{"unknown":true}}),
        json!({"provider":"pi","cwd":cwd,"settings":{"thinkingOptionId":1}}),
    ] {
        let response = client.call("create_agent", args).await;
        assert_eq!(response["error"]["code"], -32602, "{response}");
    }
    for (args, code) in [
        (
            json!({"provider":"pi","workspaceId":"absent"}),
            "WORKSPACE_NOT_FOUND",
        ),
        (json!({"provider":"other","cwd":cwd}), "INVALID_REQUEST"),
        (
            json!({"provider":"pi","cwd":cwd,"title":"   "}),
            "INVALID_TITLE",
        ),
        (
            json!({"provider":"pi","cwd":cwd,"initialPrompt":" \n "}),
            "INVALID_PROMPT",
        ),
        (
            json!({"provider":"pi","cwd":cwd,"settings":{"modeId":"unknown"}}),
            "INVALID_REQUEST",
        ),
        (
            json!({"provider":"pi","cwd":cwd,"workspaceId":f.workspace}),
            "INVALID_REQUEST",
        ),
    ] {
        client.error("create_agent", args, code).await;
    }
    assert!(f.dispatcher.storage().agents.list_all().is_empty());
    assert_eq!(f.dispatcher.storage().workspaces.list_all().len(), 1);
    assert!(!f._home.path().join("peer.jsonl").exists());
    f.stop().await;
}

async fn wait_for_line(client: &mut Client, id: &str, expected: &str) {
    timeout(Duration::from_secs(5), async {
        loop {
            let screen = client
                .ok("capture_terminal", json!({"terminalId":id}))
                .await;
            if screen["lines"]
                .as_array()
                .unwrap()
                .iter()
                .any(|line| line.as_str().is_some_and(|s| s.trim() == expected))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("PTY did not display expected marker");
}

async fn keys_peer(f: &Fixture, client: &mut Client, mode: &str) -> String {
    // Only test setup can select a command. MCP clients get the normal key tool.
    let created = f
        .dispatcher
        .dispatch(json!({
            "type":"create_terminal_request","requestId":"keys-peer",
            "cwd":f.cwd.path(),"workspaceId":f.workspace,"command":"/usr/bin/python3",
            "args":[concat!(env!("CARGO_MANIFEST_DIR"),"/tests/fixtures/mcp_keys_peer.py"),mode]
        }))
        .await;
    assert_eq!(created["type"], "create_terminal_response", "{created}");
    let id = created["payload"]["terminal"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    wait_for_line(client, &id, "READY").await;
    id
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_keys_match_raw_pty_bytes_and_invalid_input_has_no_effect() {
    let f = Fixture::start().await;
    let mut client = f.connect().await;
    let id = keys_peer(&f, &mut client, "bytes").await;
    for invalid in [
        json!({"terminalId":id,"keys":""}),
        json!({"terminalId":id,"keys":"a","literal":1}),
        json!({"terminalId":id,"keys":"界".repeat(21846)}),
        json!({"terminalId":id,"keys":"A".repeat(65537)}),
        json!({"terminalId":id,"keys":"b","extra":true}),
    ] {
        let response = client.call("send_terminal_keys", invalid).await;
        assert_eq!(response["error"]["code"], -32602);
    }
    for (keys, literal) in [
        ("Enter", true),
        ("好", false),
        ("Up", false),
        ("S-Enter", false),
        ("C-M-Left", false),
        ("C-d", false),
    ] {
        assert_eq!(
            client
                .ok(
                    "send_terminal_keys",
                    json!({"terminalId":id,"keys":keys,"literal":literal})
                )
                .await,
            json!({"success":true})
        );
    }
    let expected = "Enter好\x1bOA\x1b[13;2u\x1b[1;7D\x04";
    let hex: String = expected
        .as_bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    wait_for_line(&mut client, &id, &hex).await;
    client.ok("kill_terminal", json!({"terminalId":id})).await;
    client
        .error(
            "send_terminal_keys",
            json!({"terminalId":id,"keys":"Enter"}),
            "TERMINAL_NOT_FOUND",
        )
        .await;
    f.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocked_pty_write_cancel_is_local_and_releases_request_id() {
    let f = Fixture::start().await;
    let mut a = f.connect().await;
    let mut b = f.connect().await;
    let mut observer = f.connect().await;
    let first = keys_peer(&f, &mut a, "block").await;
    let second = keys_peer(&f, &mut b, "block").await;
    let send = |id: &str| {
        json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
        "params":{"name":"send_terminal_keys","arguments":{"terminalId":id,"keys":"é".repeat(32768)}}})
    };
    // Each raw peer reads a single byte, proving both 64 KiB chunks reached
    // independent PTY writers before cancellation, without timing assumptions.
    a.write(send(&first)).await;
    b.write(send(&second)).await;
    wait_for_line(&mut observer, &first, "BLOCKED").await;
    wait_for_line(&mut observer, &second, "BLOCKED").await;
    // Protocol traffic on B must still be serviced during input backpressure.
    b.write(json!({"jsonrpc":"2.0","id":2,"method":"ping"}))
        .await;
    assert_eq!(
        b.receive().await,
        json!({"jsonrpc":"2.0","id":2,"result":{}})
    );
    a.write(json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}}))
        .await;
    let cancelled = a.receive().await;
    assert_eq!(cancelled["id"], 1);
    assert_eq!(
        cancelled["result"]["structuredContent"]["error"]["code"],
        "REQUEST_CANCELLED"
    );
    // Reuse A's ID. Only closing the second PTY should end B's write.
    a.ok("kill_terminal", json!({"terminalId":first})).await;
    a.ok("kill_terminal", json!({"terminalId":second})).await;
    let closed = b.receive().await;
    assert_eq!(closed["id"], 1);
    assert_eq!(
        closed["result"]["structuredContent"]["error"]["code"],
        "TERMINAL_INPUT_FAILED"
    );
    f.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_pty_lifecycle_and_missing_terminal_errors() {
    let f = Fixture::start().await;
    let mut client = f.connect().await;
    let cwd = f.cwd.path();
    let invalid = client
        .call(
            "create_terminal",
            json!({"cwd":cwd,"name":"","workspaceId":f.workspace}),
        )
        .await;
    assert_eq!(invalid["error"]["code"], -32602);
    client
        .error(
            "create_terminal",
            json!({"cwd":cwd,"workspaceId":"not-a-workspace"}),
            "TERMINAL_CREATE_FAILED",
        )
        .await;
    assert_eq!(
        client.ok("list_terminals", json!({"all":true})).await["terminals"],
        json!([])
    );
    let terminal = client
        .ok("create_terminal", json!({"cwd":cwd,"name":"offline"}))
        .await;
    assert_eq!(terminal["name"], "offline");
    let id = terminal["id"].as_str().unwrap();
    let listed = client.ok("list_terminals", json!({"cwd":cwd})).await;
    assert_eq!(listed["terminals"][0]["id"], id);
    let screen = client
        .ok("capture_terminal", json!({"terminalId":id,"start":-1.0}))
        .await;
    assert_eq!(screen["terminalId"], id);
    assert!(screen["totalLines"].as_u64().unwrap() > 0);
    assert_eq!(screen["lines"].as_array().unwrap().len(), 1);
    assert!(screen.get("requestId").is_none());
    let history = client
        .ok(
            "capture_terminal",
            json!({"terminalId":id,"start":5,"end":1,"scrollback":true}),
        )
        .await;
    assert_eq!(history["lines"].as_array().unwrap().len(), 2);
    let bad = client
        .call("capture_terminal", json!({"terminalId":id,"start":1e30}))
        .await;
    assert_eq!(bad["error"]["code"], -32602);
    assert_eq!(
        client.ok("kill_terminal", json!({"terminalId":id})).await,
        json!({"success":true})
    );
    client
        .error(
            "capture_terminal",
            json!({"terminalId":id}),
            "TERMINAL_NOT_FOUND",
        )
        .await;
    client
        .error(
            "kill_terminal",
            json!({"terminalId":id}),
            "TERMINAL_KILL_FAILED",
        )
        .await;
    assert_eq!(
        client.ok("list_terminals", json!({})).await["terminals"],
        json!([])
    );
    f.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offline_provider_permission_is_resolved_once_and_active_run_can_be_cancelled() {
    let f = Fixture::start().await;
    let (mut sender, mut observer) = tokio::join!(f.connect(), f.connect());
    let created = sender
        .ok(
            "create_agent",
            json!({"provider":"claude", "cwd":f.cwd.path(), "workspaceId":f.workspace}),
        )
        .await;
    let id = created["agentId"].as_str().unwrap();
    let sent = sender
        .ok(
            "send_agent_prompt",
            json!({"agentId":id,"prompt":"perm-request"}),
        )
        .await;
    assert_eq!(sent["success"], true);
    assert_eq!(sent["disposition"], "turn_started");
    assert_eq!(sent["status"], "running");
    let permission = timeout(Duration::from_secs(10), async {
        loop {
            let list = observer.ok("list_pending_permissions", json!({})).await;
            if let Some(p) = list["permissions"].get(0) {
                break p.clone();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("provider never requested permission");
    assert_eq!(permission["agentId"], id);
    assert_eq!(permission["status"], "running");
    let request_id = permission["request"]["id"].as_str().unwrap();
    let mut reply = json!({"agentId":id,"requestId":request_id,"response":{"behavior":"deny","interrupt":true}});
    assert_eq!(
        sender.call("respond_to_permission", reply.clone()).await["error"]["code"],
        -32602
    );
    assert_eq!(
        observer.ok("list_pending_permissions", json!({})).await["permissions"][0],
        permission
    );
    reply["response"] = json!({"behavior":"deny","message":"offline"});
    assert_eq!(
        observer.ok("respond_to_permission", reply.clone()).await,
        json!({"success":true})
    );
    timeout(Duration::from_secs(10), async {
        loop {
            let activity = sender.ok("get_agent_activity", json!({"agentId":id})).await;
            let status = sender.ok("get_agent_status", json!({"agentId":id})).await;
            if status["status"] == "idle"
                && activity["content"]
                    .as_str()
                    .unwrap()
                    .contains("perm-deny:offline")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("permission decision did not reach the provider and timeline");
    sender
        .error("respond_to_permission", reply, "NOT_FOUND")
        .await;
    assert_eq!(
        observer.ok("list_pending_permissions", json!({})).await["permissions"],
        json!([])
    );
    let running = sender
        .ok("send_agent_prompt", json!({"agentId":id,"prompt":"hang"}))
        .await;
    assert_eq!(running["status"], "running");
    let queued = sender
        .ok(
            "send_agent_prompt",
            json!({"agentId":id,"prompt":"later","activeTurnBehavior":"queue"}),
        )
        .await;
    assert_eq!(queued["deliveryStatus"], "queued");
    assert!(queued["messageId"].is_string());
    assert!(queued.get("disposition").is_none());
    assert_eq!(
        observer.ok("cancel_agent", json!({"agentId":id})).await,
        json!({"success":true})
    );
    assert_eq!(
        sender.ok("get_agent_status", json!({"agentId":id})).await["status"],
        "idle"
    );
    f.stop().await;
}

#[tokio::test]
async fn permissions_reject_unsupported_decisions_and_missing_requests() {
    let f = Fixture::start().await;
    let mut client = f.connect().await;
    let created = client
        .ok("create_agent", json!({"cwd":f.cwd.path(),"provider":"pi"}))
        .await;
    let args = |response: Value| json!({"agentId":created["agentId"],"requestId":"none","response":response});
    for bad in [
        json!({}),
        json!({"behavior":"unknown"}),
        json!({"behavior":"deny","interrupt":true}),
        json!({"behavior":"allow","updatedInput":[]}),
        json!({"behavior":"allow","message":"deny"}),
        json!({"behavior":"deny","updatedInput":{}}),
    ] {
        let response = client.call("respond_to_permission", args(bad)).await;
        assert_eq!(response["error"]["code"], -32602, "{response}");
    }
    for decision in [
        json!({"behavior":"allow","updatedInput":{}}),
        json!({"behavior":"deny","message":"no"}),
    ] {
        client
            .error("respond_to_permission", args(decision), "NOT_FOUND")
            .await;
    }
    client
        .error(
            "respond_to_permission",
            json!({"agentId":"absent","requestId":"none","response":{"behavior":"deny"}}),
            "AGENT_NOT_FOUND",
        )
        .await;
    assert_eq!(
        client.ok("list_pending_permissions", json!({})).await,
        json!({"permissions":[]})
    );
    f.stop().await;
}

#[tokio::test]
async fn schedule_catalog_distinguishes_invalid_params_from_unavailable_service() {
    let f = Fixture::start().await;
    let mut client = f.connect().await;
    let catalog = client.rpc("tools/list", json!({})).await;
    let tools = catalog["result"]["tools"].as_array().unwrap();
    for name in [
        "inspect_schedule",
        "pause_schedule",
        "resume_schedule",
        "delete_schedule",
        "schedule_logs",
        "run_schedule_once",
        "update_schedule",
    ] {
        assert!(tools.iter().any(|tool| tool["name"] == name));
        assert_eq!(
            client.call(name, json!({"id":""})).await["error"]["code"],
            -32602
        );
        client
            .error(name, json!({"id":"missing"}), "SCHEDULE_UNAVAILABLE")
            .await;
    }
    client
        .error("list_schedules", json!({}), "SCHEDULE_UNAVAILABLE")
        .await;
    client
        .error(
            "update_schedule",
            json!({"id":"missing","maxRuns":null,"model":null}),
            "SCHEDULE_UNAVAILABLE",
        )
        .await;
    let schema =
        |name: &str| &tools.iter().find(|tool| tool["name"] == name).unwrap()["inputSchema"];
    let create = schema("create_schedule");
    assert!(
        create["required"]
            .as_array()
            .unwrap()
            .contains(&json!("provider"))
    );
    assert_eq!(create["properties"]["prompt"]["pattern"], r"\S");
    let update = schema("update_schedule");
    assert_eq!(update["properties"]["clearExpires"]["type"], "boolean");
    assert_eq!(
        update["dependentSchemas"]["timezone"]["required"],
        json!(["cron"])
    );
    for args in [
        json!({"id":"missing","timezone":"UTC"}),
        json!({"id":"missing","expiresIn":"1h","clearExpires":true}),
        json!({"id":"missing","clearExpires":"true"}),
        json!({"id":"missing","model":" \t"}),
        json!({"id":"missing","mode":"\u{3000}"}),
        json!({"id":"missing","maxRuns":9007199254740992_u64}),
    ] {
        let reply = client.call("update_schedule", args).await;
        assert_eq!(reply["error"]["code"], -32602, "{reply}");
    }
    for args in [
        json!({"id":"missing","clearExpires":true,"mode":null,"name":""}),
        json!({"id":"missing","expiresIn":"1h","clearExpires":false}),
        json!({"id":"missing","cron":"0 * * * *","timezone":"UTC","maxRuns":9007199254740991_u64}),
    ] {
        client
            .error("update_schedule", args, "SCHEDULE_UNAVAILABLE")
            .await;
    }
    let missing = json!({"prompt":"offline","cron":"0 * * * *"});
    assert_eq!(
        client.call("create_schedule", missing).await["error"]["code"],
        -32602
    );
    let mut args = json!({"prompt":"offline", "cron":"0 * * * *", "maxRuns":1,"isolation":"local","provider":"pi"});
    for key in ["prompt", "cron", "timezone", "provider", "cwd", "expiresIn"] {
        let mut blank = args.clone();
        blank[key] = json!("\u{feff} \n");
        let reply = client.call("create_schedule", blank).await;
        assert_eq!(reply["error"]["code"], -32602, "{key}: {reply}");
    }
    client
        .error("create_schedule", args.clone(), "SCHEDULE_UNAVAILABLE")
        .await;
    args["maxRuns"] = json!(0);
    assert_eq!(
        client.call("create_schedule", args).await["error"]["code"],
        -32602
    );
    assert!(f.dispatcher.storage().agents.list_all().is_empty());
    f.stop().await;
}

#[tokio::test]
async fn invalid_requests_and_missing_agents_do_not_allocate_resources() {
    let f = Fixture::start().await;
    let mut client = f.connect().await;
    for (name, args) in [
        (
            "create_agent",
            json!({"cwd":f.cwd.path(),"provider":"pi","initialPrompt":""}),
        ),
        ("list_agents", json!({"limit":1.5})),
        (
            "get_agent_activity",
            json!({"agentId":"absent","limit":201}),
        ),
        (
            "send_agent_prompt",
            json!({"agentId":"absent","prompt":"x","activeTurnBehavior":"unknown"}),
        ),
    ] {
        let response = client.call(name, args).await;
        assert_eq!(response["error"]["code"], -32602, "{name}: {response}");
    }
    client
        .error(
            "create_agent",
            json!({"cwd":f.cwd.path(),"provider":"pi","prompt":"a","initialPrompt":"b"}),
            "AMBIGUOUS_PROMPT",
        )
        .await;
    for name in ["get_agent_activity", "get_agent_status", "cancel_agent"] {
        client
            .error(name, json!({"agentId":"absent"}), "AGENT_NOT_FOUND")
            .await;
    }
    client
        .error(
            "send_agent_prompt",
            json!({"agentId":"absent","prompt":"x"}),
            "AGENT_NOT_FOUND",
        )
        .await;
    assert!(f.dispatcher.storage().agents.list_all().is_empty());
    assert!(!f._home.path().join("timelines/absent.jsonl").exists());
    f.stop().await;
}
