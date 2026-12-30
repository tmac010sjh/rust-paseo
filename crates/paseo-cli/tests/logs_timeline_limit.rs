//! bug-20261216-a3a006: real logs subprocesses use isolated persisted timelines,
//! Unix Socket / loopback WS and offline append requests; no host daemon or LLM.
use paseo_cli::timeline::{HistoryReader, Page};
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    provider_runs::ProviderLaunchConfig,
    server::{SessionServer, SessionServerConfig},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    path::Path,
    process::{Child, Command, Stdio},
    sync::Arc,
    time::{Duration, Instant},
};
use tempfile::TempDir;

const AGENT: &str = "00000000-0000-4000-8000-000000000618";
const TIMESTAMP: &str = "2026-12-16T00:00:00Z";

fn cli(home: &Path) -> Command {
    let binary = std::env::var_os("PASEO_LOGS_TEST_BINARY")
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_rust-paseo").into());
    let mut command = Command::new(binary);
    command
        .env_clear()
        .env("HOME", home)
        .env("PATH", "/usr/bin:/bin")
        .current_dir(home)
        .arg("--home")
        .arg(home);
    command
}

struct OwnedDaemon(Child);

impl Drop for OwnedDaemon {
    fn drop(&mut self) {
        // Only this test's child is signalled, including on assertion failure.
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Fixture {
    home: TempDir,
    dispatcher: Arc<SessionDispatcher>,
    server: SessionServer,
}

impl Fixture {
    async fn seed(items: &[Value]) -> Self {
        let home = tempfile::tempdir().unwrap();
        let unavailable = home.path().join("no-provider");
        let dispatcher = SessionDispatcher::open_with_providers(
            home.path(),
            ProviderLaunchConfig {
                pi: unavailable.clone(),
                claude: unavailable.clone(),
                codex: unavailable.clone(),
                antigravity: unavailable,
                ..ProviderLaunchConfig::default()
            },
        )
        .await
        .unwrap();
        let created = dispatcher
            .dispatch(json!({"type":"agent.create.request","requestId":"create",
            "agentId":AGENT,"config":{"provider":"pi","cwd":home.path()}}))
            .await;
        assert_eq!(created["type"], "agent.create.response", "{created}");
        let mut data = Vec::new();
        for (index, item) in items.iter().enumerate() {
            serde_json::from_value::<paseo_protocol::AgentTimelineItem>(item.clone()).unwrap();
            data.extend(
                serde_json::to_vec(&json!({"seq":index+1,"provider":"pi",
                "timestamp":TIMESTAMP,"item":item}))
                .unwrap(),
            );
            data.push(b'\n');
        }
        std::fs::create_dir_all(home.path().join("timelines")).unwrap();
        std::fs::write(
            home.path().join("timelines").join(format!("{AGENT}.jsonl")),
            data,
        )
        .unwrap();
        let token = dispatcher
            .storage()
            .home
            .rotate_local_credential()
            .await
            .unwrap();
        let mut config = SessionServerConfig::default();
        config.transport.listen = "127.0.0.1:0".parse().unwrap();
        config.transport.unix_socket = Some(home.path().join("session.sock"));
        let server = SessionServer::bind(
            config,
            dispatcher.clone(),
            LocalCredential::from_token(&token).unwrap(),
        )
        .await
        .unwrap();
        assert_ne!(server.local_addr().port(), 6767);
        std::fs::write(
            home.path().join("paseo.pid"),
            json!({"pid":std::process::id(),
            "listen":format!("unix://{}",home.path().join("session.sock").display())})
            .to_string(),
        )
        .unwrap();
        Self {
            home,
            dispatcher,
            server,
        }
    }

    async fn page(&self, options: Value) -> Value {
        let mut request = json!({"type":"fetch_agent_timeline_request","requestId":"page",
            "agentId":AGENT,"projection":"projected"});
        request
            .as_object_mut()
            .unwrap()
            .extend(options.as_object().unwrap().clone());
        let response = self.dispatcher.dispatch(request).await;
        assert_eq!(
            response["type"], "fetch_agent_timeline_response",
            "{response}"
        );
        response["payload"].clone()
    }

    fn logs(&self, args: &[&str], websocket: bool) -> std::process::Output {
        let mut command = cli(self.home.path());
        let listen = if websocket {
            self.server.local_addr().to_string()
        } else {
            format!("unix://{}", self.home.path().join("session.sock").display())
        };
        std::fs::write(
            self.home.path().join("paseo.pid"),
            json!({"pid":std::process::id(),"listen":listen}).to_string(),
        )
        .unwrap();
        command.args(["logs", AGENT]).args(args);
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "exit {:?}: {}",
            output.status.code(),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            output.stderr.is_empty(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }

    fn snapshot(&self, args: &[&str]) -> Vec<Value> {
        let mut args = args.to_vec();
        args.push("--json");
        let value: Value = serde_json::from_slice(&self.logs(&args, false).stdout).unwrap();
        assert_eq!(value["agentId"], AGENT);
        value["items"].as_array().unwrap().clone()
    }

    async fn append_item(&self, item: Value) {
        let response = self
            .dispatcher
            .dispatch(json!({"type":"agent.timeline.append.request",
            "requestId":"append", "agentId":AGENT, "item":item}))
            .await;
        assert_eq!(
            response["type"], "agent.timeline.append.response",
            "{response}"
        );
    }

    async fn append(&self, index: usize) {
        self.append_item(json!({"type":"plugin","id":format!("new-{index}"),
            "kind":"test","version":1,"data":index}))
            .await;
    }

    async fn shutdown(self) {
        self.server.shutdown().await.unwrap();
        self.dispatcher.shutdown().await;
    }
}

fn message(index: usize) -> Value {
    json!({"type":"assistant_message","messageId":format!("message-{index}"),"text":format!("log-{index}")})
}

fn interleaved(prefix: usize, span: usize) -> Vec<Value> {
    let mut rows: Vec<_> = (1..=prefix).map(message).collect();
    let mut tool = json!({"type":"tool_call","callId":"interleaved-tool","name":"shell",
        "detail":{"type":"shell","command":"true"},"status":"running","error":null});
    rows.push(tool.clone());
    rows.extend((prefix + 1..prefix + span).map(message));
    tool["status"] = json!("completed");
    rows.push(tool);
    rows
}

fn projected(items: &[Value], tool_index: usize) -> Vec<Value> {
    let mut expected = items[..items.len() - 1].to_vec();
    expected[tool_index] = items.last().unwrap().clone();
    expected
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn swarm_logs_tail_18_returns_latest_items_over_unix_and_websocket() {
    let rows = interleaved(5, 22);
    let f = Fixture::seed(&rows).await;
    let page = f.page(json!({"direction":"tail","limit":18})).await;
    assert_eq!(page["entries"].as_array().unwrap().len(), 22);
    assert_eq!(page["startCursor"]["seq"], 6);
    assert_eq!(page["hasOlder"], true);
    let expected = projected(&rows, 5);
    assert_eq!(
        f.snapshot(&["--tail", "18"]),
        expected[expected.len() - 18..]
    );
    for websocket in [false, true] {
        // Same argv shape and text output consumed by agent-swarm in the incident.
        let output = f.logs(&["--tail", "18"], websocket);
        let lines: Vec<_> = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        let texts: Vec<_> = expected[expected.len() - 18..]
            .iter()
            .map(|item| item["text"].as_str().unwrap())
            .collect();
        assert_eq!(lines, texts);
    }
    assert_eq!(
        f.snapshot(&["--filter", "text", "--tail", "18"]),
        expected[expected.len() - 18..]
    );
    assert_eq!(
        f.snapshot(&["--filter", "tools", "--tail", "18"]),
        vec![expected[5].clone()]
    );
    f.shutdown().await;
}

// bug-20261221-96a3c4: replay with PASEO_LOGS_TEST_BINARY pointing to 1552598.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn polling_tail_18_survives_a_late_update_outside_the_display_window() {
    let mut update = json!({"type":"plugin","pluginId":"external","id":"progress",
        "kind":"test","version":1.0,"data":"running"});
    let mut rows = vec![message(0), update.clone()];
    rows.extend((1..=18).map(message));
    let f = Fixture::seed(&rows).await;
    let expected = (1..=18).map(|i| format!("log-{i}\n")).collect::<String>();

    // A live update extends seq 2 through seq 21 without adding a display
    // item. The same poll must succeed both before and after the expansion.
    for count in [18, 19] {
        if count == 19 {
            update["data"] = json!("completed");
            f.append_item(update.clone()).await;
        }
        let page = f.page(json!({"direction":"tail","limit":18})).await;
        assert_eq!(page["entries"].as_array().unwrap().len(), count);
        if count == 19 {
            assert_eq!(page["entries"][0]["seqStart"], 2);
            assert_eq!(page["entries"][0]["seqEnd"], 21);
        }
        let output = f.logs(&["--tail", "18"], true);
        assert_eq!(output.stdout, expected.as_bytes());
        assert_eq!(f.snapshot(&["--tail", "18"]), rows[2..]);
    }
    f.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn logs_tail_18_handles_fewer_equal_and_more_entries() {
    for count in [0, 1, 17, 18, 19, 201, 1001] {
        let rows: Vec<_> = (1..=count).map(message).collect();
        let f = Fixture::seed(&rows).await;
        assert_eq!(
            f.snapshot(&["--tail", "18"]),
            rows[count.saturating_sub(18)..]
        );
        assert!(f.snapshot(&["--tail", "0"]).is_empty());
        if count == 1001 {
            // Read across the daemon's resident assistant tail in both modes.
            assert_eq!(f.snapshot(&["--tail", "801"]), rows[200..]);
            let all = f.logs(&["--json"], true);
            let snapshot: Value = serde_json::from_slice(&all.stdout).unwrap();
            assert_eq!(snapshot["items"].as_array().unwrap(), &rows);
        }
        f.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn expanded_tail_and_before_pages_keep_order_and_cover_every_anchor() {
    let rows = interleaved(430, 220);
    let expected = projected(&rows, 430);
    let f = Fixture::seed(&rows).await;
    let first = f.page(json!({"direction":"tail","limit":200})).await;
    assert_eq!(first["entries"].as_array().unwrap().len(), 220);
    assert_eq!(f.snapshot(&[]), expected);
    for tail in [200, 220, 221, 405, 650, 651] {
        assert_eq!(
            f.snapshot(&["--tail", &tail.to_string()]),
            expected[expected.len().saturating_sub(tail)..]
        );
    }
    f.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_appends_do_not_change_before_page_membership_or_loop() {
    let older_plugin = json!({"type":"plugin","pluginId":"external","id":"older-plugin",
        "kind":"test","version":1.0,"data":"running"});
    let mut rows = interleaved(430, 220);
    rows.insert(0, older_plugin.clone());
    let mut expected = projected(&rows, 431);
    let f = Fixture::seed(&rows).await;
    let mut reader = HistoryReader::new(None, None);
    let first = f.page(json!({"direction":"tail","limit":200})).await;
    reader
        .accept_page(serde_json::from_value::<Page>(first).unwrap())
        .unwrap();
    // An identity update extends an old entry's source coverage past the
    // snapshot cursor. Before-page membership must still use its stable anchor.
    let mut completed = older_plugin;
    completed["data"] = json!("completed");
    f.append_item(completed.clone()).await;
    expected[0] = completed;
    let mut pages = 1;
    while let Some(request) = reader.request() {
        assert!(
            pages < 5,
            "pagination must terminate despite concurrent appends"
        );
        let before = request.before.unwrap();
        let (payload, ()) = tokio::join!(
            f.page(json!({"direction":"before","limit":request.limit,"cursor":before})),
            f.append(pages)
        );
        reader
            .accept_page(serde_json::from_value(payload).unwrap())
            .unwrap();
        pages += 1;
    }
    assert_eq!(pages, 4);
    let items = reader.finish().unwrap();
    assert_eq!(items, expected);
    let ids: BTreeSet<_> = items
        .iter()
        .map(|item| match item["type"].as_str().unwrap() {
            "tool_call" => item["callId"].as_str().unwrap(),
            "plugin" => item["id"].as_str().unwrap(),
            _ => item["messageId"].as_str().unwrap(),
        })
        .collect();
    assert_eq!(ids.len(), items.len());
    // A fresh CLI snapshot includes appended events exactly once.
    let latest = f.snapshot(&[]);
    assert_eq!(&latest[..expected.len()], expected);
    assert_eq!(latest.len(), expected.len() + 3);
    assert_eq!(latest.last().unwrap()["id"], "new-3");
    f.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn foreground_deployment_reads_persisted_interleaved_logs_tail_18() {
    let rows = interleaved(5, 22);
    let expected = projected(&rows, 5);
    let f = Fixture::seed(&rows).await;
    // Reopen the exact same fixture through the deployed foreground worker.
    // The binary and argv may also be exercised with a release artifact.
    let home = f.home.path().to_path_buf();
    f.server.shutdown().await.unwrap();
    f.dispatcher.shutdown().await;
    std::fs::remove_file(home.join("paseo.pid")).unwrap();
    let mut daemon = OwnedDaemon(
        cli(&home)
            .args([
                "daemon",
                "start",
                "--foreground",
                "--listen",
                "127.0.0.1:0",
                "--json",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    let address: std::net::SocketAddr = loop {
        assert!(
            daemon.0.try_wait().unwrap().is_none(),
            "owned foreground daemon exited before ready"
        );
        let instance = std::fs::read(home.join("paseo.pid"))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
        if let Some(address) = instance
            .as_ref()
            .and_then(|v| v["listen"].as_str())
            .and_then(|s| s.parse::<std::net::SocketAddr>().ok())
            .filter(|address| address.port() > 0)
        {
            break address;
        }
        assert!(
            Instant::now() < deadline,
            "owned foreground daemon never became ready"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(address.ip().is_loopback());
    assert_ne!(address.port(), 6767);
    let output = cli(&home)
        .args(["logs", AGENT, "--tail", "18"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    let lines: Vec<_> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    let texts: Vec<_> = expected[expected.len() - 18..]
        .iter()
        .map(|item| item["text"].as_str().unwrap())
        .collect();
    assert_eq!(lines, texts);
    let stop = cli(&home)
        .args(["daemon", "stop", "--timeout", "10", "--json"])
        .output()
        .unwrap();
    assert!(
        stop.status.success(),
        "{}",
        String::from_utf8_lossy(&stop.stderr)
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = daemon.0.try_wait().unwrap() {
            assert!(status.success());
            break;
        }
        assert!(
            Instant::now() < deadline,
            "owned foreground daemon did not stop"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
