//! PRD: docs/prd/bug-20261216-b85087-logs-tail.md.
//! Real daemon + CLI regressions using only temporary homes and loopback port 0.
use paseo_cli::{
    activity,
    timeline::{HistoryReader, Page, logs_snapshot},
};
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    server::{SessionServer, SessionServerConfig},
};
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader},
    process::{Command, Stdio},
    sync::Arc,
};

const AGENT: &str = "c2167619-4d62-49fe-89f8-7384004e8fe9";

fn incident_rows() -> Vec<Value> {
    include_str!("fixtures/logs_tail_interleaved.jsonl")
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}
fn oracle() -> Value {
    serde_json::from_str(include_str!("fixtures/logs_tail_oracle.json")).unwrap()
}
fn notification(n: usize) -> Value {
    json!({"timestamp":"2026-12-16T11:15:00.000Z", "provider":"pi",
        "item":{"type":"notification","level":"info","message":format!("notice-{n}")}})
}
fn watchdog_activity_rows() -> Vec<Value> {
    vec![
        json!({"timestamp":"2026-12-19T08:00:00.000Z", "provider":"pi",
            "item":{"type":"user_message","text":"continue round","messageId":"message-1","clientMessageId":"client-1"}}),
        json!({"timestamp":"2026-12-19T08:00:01.000Z", "provider":"pi",
            "item":{"type":"tool_call","callId":"call-1","name":"bash","status":"completed",
                "detail":{"type":"shell","command":"cargo test -p paseo-cli"},"error":null}}),
        json!({"timestamp":"2026-12-19T08:00:02.000Z", "provider":"pi",
            "item":{"type":"tool_call","callId":"call-2","name":"read","status":"completed",
                "detail":{"type":"read","filePath":"crates/paseo-cli/src/execute.rs"},"error":null}}),
        json!({"timestamp":"2026-12-19T08:00:03.000Z", "provider":"pi",
            "item":{"type":"reasoning","text":"waiting for the command"}}),
    ]
}

struct Fixture {
    home: tempfile::TempDir,
    dispatcher: Arc<SessionDispatcher>,
    server: SessionServer,
}
impl Fixture {
    async fn new(rows: &[Value]) -> Self {
        let home = tempfile::tempdir().unwrap();
        let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
        let response = dispatcher
            .dispatch(json!({"type":"agent.create.request", "requestId":"create",
            "agentId":AGENT,"config":{"provider":"pi","cwd":home.path()}}))
            .await;
        assert_eq!(response["type"], "agent.create.response", "{response}");
        let timelines = home.path().join("timelines");
        std::fs::create_dir_all(&timelines).unwrap();
        let mut data = Vec::new();
        for (index, row) in rows.iter().enumerate() {
            let mut row = row.clone();
            row["seq"] = json!(index + 1);
            serde_json::from_value::<paseo_protocol::AgentTimelineItem>(row["item"].clone())
                .unwrap();
            data.extend(serde_json::to_vec(&row).unwrap());
            data.push(b'\n');
        }
        std::fs::write(timelines.join(format!("{AGENT}.jsonl")), data).unwrap();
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
            LocalCredential::from_token(&token).unwrap(),
        )
        .await
        .unwrap();
        assert_ne!(server.local_addr().port(), 6767);
        std::fs::write(
            home.path().join("paseo.pid"),
            json!({"pid":std::process::id(),
            "listen":server.local_addr().to_string()})
            .to_string(),
        )
        .unwrap();
        Self {
            home,
            dispatcher,
            server,
        }
    }
    async fn fetch(&self, direction: &str, limit: usize, cursor: Option<Value>) -> Value {
        let mut request = json!({"type":"fetch_agent_timeline_request", "requestId":"history",
            "agentId":AGENT,"projection":"projected","direction":direction,"limit":limit});
        if let Some(cursor) = cursor {
            request["cursor"] = cursor;
        }
        let response = self.dispatcher.dispatch(request).await;
        assert_eq!(
            response["type"], "fetch_agent_timeline_response",
            "{response}"
        );
        response["payload"].clone()
    }
    fn command(&self, args: &[&str]) -> std::process::Output {
        Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
            .env_clear()
            .env("HOME", self.home.path())
            .env("PATH", "/usr/bin:/bin")
            .arg("--home")
            .arg(self.home.path())
            .args(args)
            .output()
            .unwrap()
    }
    fn logs(&self, tail: &str) -> Value {
        let output = self.command(&["logs", AGENT, "--tail", tail, "--json"]);
        assert!(
            output.status.success(),
            "exit {:?}: {}",
            output.status.code(),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.stderr.is_empty());
        serde_json::from_slice(&output.stdout).unwrap()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn incident_tail_18_succeeds_for_json_and_agent_swarm_text_consumers() {
    let f = Fixture::new(&incident_rows()).await;
    let page = f.fetch("tail", 18, None).await;
    let expected = oracle();
    assert_eq!(page["entries"].as_array().unwrap().len(), 22);
    assert_eq!(page["startCursor"]["seq"], expected["tail18"]["start"]);
    assert_eq!(page["endCursor"]["seq"], expected["tail18"]["end"]);
    let logs = f.logs("18");
    let items = expected["items"].as_array().unwrap();
    assert_eq!(
        logs,
        json!({"agentId":AGENT,"items":&items[items.len()-18..]})
    );
    // Same argument form and plain output consumed by agent-swarm's paseo logs wrapper.
    let text = f.command(&["logs", AGENT, "--tail", "18"]);
    assert!(
        text.status.success(),
        "{}",
        String::from_utf8_lossy(&text.stderr)
    );
    assert!(text.stderr.is_empty());
    let actual = String::from_utf8(text.stdout).unwrap();
    let lines: Vec<_> = actual.lines().collect();
    let expected: Vec<_> = items[items.len() - 18..]
        .iter()
        .map(activity::format_item)
        .collect();
    assert_eq!(lines, expected);
    assert!(lines.iter().any(|line| line.starts_with("[Shell]")));
    assert!(lines.iter().all(|line| !line.trim_start().starts_with('{')));
    if let Ok(source) = std::env::var("PASEO_AGENT_SWARM_SOURCE") {
        let output = Command::new("python3")
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/agent_swarm_logs.py"
            ))
            .arg(env!("CARGO_BIN_EXE_rust-paseo"))
            .arg(f.home.path())
            .arg(AGENT)
            .arg(source)
            .env_clear()
            .env("HOME", f.home.path())
            .env("PATH", "/usr/bin:/bin")
            .env("PYTHONDONTWRITEBYTECODE", "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(String::from_utf8(output.stdout).unwrap(), actual);
    }
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plain_logs_emit_activity_labels_for_watchdog_tool_detection() {
    let rows = watchdog_activity_rows();
    let f = Fixture::new(&rows).await;
    let output = f.command(&["logs", AGENT, "--tail", "3"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    let text = String::from_utf8(output.stdout).unwrap();
    assert_eq!(
        text.lines().collect::<Vec<_>>(),
        vec![
            "[Shell] cargo test -p paseo-cli",
            "[Read] crates/paseo-cli/src/execute.rs",
            "[Thought] waiting for the command",
        ]
    );
    assert!(text.lines().any(|line| line.starts_with("[Shell]")));
    assert!(text.lines().any(|line| line.starts_with("[Read]")));
    assert!(!text.contains("\"tool_call\""));

    let machine_items: Vec<_> = rows.iter().map(|row| row["item"].clone()).collect();
    assert_eq!(f.logs("4")["items"], json!(machine_items));
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follow_yaml_logs_keep_raw_items_for_machine_consumers() {
    let rows = watchdog_activity_rows();
    let f = Fixture::new(&rows).await;
    let mut child = Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
        .env_clear()
        .env("HOME", f.home.path())
        .env("PATH", "/usr/bin:/bin")
        .arg("--home")
        .arg(f.home.path())
        .args([
            "logs",
            AGENT,
            "--tail",
            &rows.len().to_string(),
            "--follow",
            "--format=yaml",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let mut lines = BufReader::new(stdout).lines();
    let actual: Vec<_> = (0..rows.len())
        .map(|_| lines.next().unwrap().unwrap())
        .collect();

    let (sender, receiver) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        sender.send(lines.next()).unwrap();
    });
    let appended = json!({"type":"plugin","id":"live-item","pluginId":"external",
        "kind":"test","version":1.0,"data":{"activity":"read"}});
    let response = f
        .dispatcher
        .dispatch(
            json!({"type":"agent.timeline.append.request","requestId":"append-live",
            "agentId":AGENT,"item":appended}),
        )
        .await;
    assert_eq!(
        response["type"], "agent.timeline.append.response",
        "{response}"
    );
    let followed = receiver.recv_timeout(std::time::Duration::from_secs(5));
    unsafe {
        libc::kill(child.id() as libc::pid_t, libc::SIGINT);
    }
    let status = child.wait().unwrap();
    reader.join().unwrap();
    assert!(status.success(), "follow command exited with {status}");
    let followed = followed
        .expect("followed log event did not arrive")
        .expect("follow command closed before the appended event")
        .expect("followed log event was not valid UTF-8");
    let actual_items: Vec<_> = actual
        .iter()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect();
    let expected: Vec<_> = rows.iter().map(|row| row["item"].clone()).collect();
    assert_eq!(actual_items, expected);
    assert_eq!(serde_json::from_str::<Value>(&followed).unwrap(), appended);
    assert!(actual.iter().all(|line| !line.starts_with("[Shell]")));
    assert!(!followed.starts_with("[Read]"));
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tail_18_handles_less_equal_and_more_display_rows() {
    for count in [0, 17, 18, 19] {
        let rows: Vec<_> = (1..=count).map(notification).collect();
        let f = Fixture::new(&rows).await;
        let page = f.fetch("tail", 18, None).await;
        assert_eq!(page["entries"].as_array().unwrap().len(), count.min(18));
        let expected: Vec<_> = rows
            .iter()
            .skip(count.saturating_sub(18))
            .map(|r| r["item"].clone())
            .collect();
        assert_eq!(f.logs("18")["items"], json!(expected));
        assert_eq!(f.logs("0")["items"], json!([]));
        f.server.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tail_budget_counts_merged_display_rows_instead_of_source_events() {
    for count in [17_usize, 18, 19] {
        let rows: Vec<_> = (1..=count).flat_map(|n| {
            ["start", "end"].map(|text| json!({"timestamp":"2026-12-16T11:15:00.000Z", "provider":"pi", "turnId":"same-turn",
                "item":{"type":"assistant_message","messageId":format!("m-{n}"),"text":format!("{n}-{text};")}}))
        }).collect();
        let f = Fixture::new(&rows).await;
        let items: Vec<_> = (1..=count)
            .map(|n| {
                json!({"type":"assistant_message",
            "messageId":format!("m-{n}"),"text":format!("{n}-start;{n}-end;")})
            })
            .collect();
        let page = f.fetch("tail", 18, None).await;
        assert_eq!(page["entries"].as_array().unwrap().len(), count.min(18));
        assert_eq!(
            f.logs("18")["items"],
            json!(&items[count.saturating_sub(18)..])
        );
        f.server.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn coverage_expansion_at_200_row_boundary_pages_without_duplicates_or_omissions_during_append()
 {
    let mut rows: Vec<_> = (1..=205).map(notification).collect();
    rows.extend(incident_rows());
    rows.extend((206..=387).map(notification)); // 182 later display rows
    let expected = oracle();
    let mut all_items: Vec<_> = rows[..205].iter().map(|r| r["item"].clone()).collect();
    all_items.extend(expected["items"].as_array().unwrap().clone());
    all_items.extend(rows[355..].iter().map(|r| r["item"].clone()));
    for tail in [None, Some(205), Some(415)] {
        let f = Fixture::new(&rows).await;
        let mut append_handle = None;
        let mut reader = HistoryReader::new(tail, None);
        let mut anchors = Vec::new();
        let mut pages = 0;
        while let Some(request) = reader.request() {
            let cursor = request.before.map(|c| serde_json::to_value(c).unwrap());
            let page = f
                .fetch(
                    if cursor.is_some() { "before" } else { "tail" },
                    request.limit,
                    cursor,
                )
                .await;
            if pages == 0 {
                assert_eq!(page["entries"].as_array().unwrap().len(), 204);
            }
            anchors.extend(
                page["entries"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|e| e["seqStart"].as_u64().unwrap()),
            );
            reader
                .accept_page(serde_json::from_value::<Page>(page).unwrap())
                .unwrap();
            // A real writer commits concurrently with the next before-page read.
            if pages == 0 {
                let dispatcher = f.dispatcher.clone();
                let writer = tokio::spawn(async move {
                    for n in 1..=12 {
                        let response = dispatcher.dispatch(json!({"type":"agent.timeline.append.request", "requestId":format!("append-{n}"),
                            "agentId":AGENT,"item":{"type":"plugin","id":format!("new-{n}"),"pluginId":"test","kind":"test","version":1,"data":n}})).await;
                        assert_eq!(
                            response["type"], "agent.timeline.append.response",
                            "{response}"
                        );
                        tokio::task::yield_now().await;
                    }
                });
                // Keep the writer alive through subsequent requests; verify its completion below.
                append_handle = Some(writer);
            }
            pages += 1;
            assert!(pages <= 4);
        }
        let items = reader.finish().unwrap();
        let snapshot = logs_snapshot(AGENT, &items, None, tail);
        assert_eq!(
            snapshot["items"],
            json!(
                &all_items[all_items
                    .len()
                    .saturating_sub(tail.unwrap_or(all_items.len()))..]
            )
        );
        let unique: std::collections::BTreeSet<_> = anchors.iter().copied().collect();
        assert_eq!(unique.len(), anchors.len());
        if tail.is_none() {
            assert_eq!(items, all_items);
        }
        if let Some(handle) = append_handle.take() {
            handle.await.unwrap();
        }
        f.server.shutdown().await.unwrap();
    }
}
