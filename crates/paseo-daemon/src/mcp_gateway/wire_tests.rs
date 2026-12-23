//! Offline byte-stream regression and opt-in stress tests. Run each
//! wire_release_* benchmark in a fresh process for a distinct peak RSS.
use super::*;
use std::sync::atomic::AtomicUsize;
use std::{
    io,
    task::{Context, Poll},
    time::Instant,
};
use tokio::io::{DuplexStream, ReadBuf};

#[derive(Default)]
struct Observations {
    pending: tokio::sync::Notify,
    flushed: tokio::sync::Notify,
    service: std::sync::Mutex<Vec<Duration>>,
}

// Measure from the first write attempt through flush, including downstream
// backpressure but not queue time. Delegate every I/O operation to the stream.
struct Observe {
    stream: DuplexStream,
    stats: Arc<Observations>,
    first: Option<Instant>,
}

impl AsyncRead for Observe {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for Observe {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.first.get_or_insert_with(Instant::now);
        let result = Pin::new(&mut self.stream).poll_write(cx, buf);
        if result.is_pending() {
            self.stats.pending.notify_one();
        }
        result
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.stream).poll_flush(cx);
        if result.is_ready()
            && let Some(first) = self.first.take()
        {
            self.stats.service.lock().unwrap().push(first.elapsed());
            self.stats.flushed.notify_one();
        }
        result
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

type Peer = BufReader<DuplexStream>;
const INIT: &str = concat!(
    "{\"jsonrpc\":\"2.0\",\"method\":\"initialize\",\"id\":0,\"params\":{\"protocolVersion\":\"2025-06-18\",\"capabilities\":{},\"clientInfo\":{\"name\":\"wire\",\"version\":\"1\"}}}\n",
    "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n"
);
fn call(id: usize, tool: &str) -> String {
    format!(
        "{{\"jsonrpc\":\"2.0\",\"method\":\"tools/call\",\"id\":{id},\"params\":{{\"name\":\"{tool}\"}}}}\n"
    )
}

async fn recv(peer: &mut Peer) -> Value {
    let mut bytes = Vec::new();
    assert_ne!(peer.read_until(b'\n', &mut bytes).await.unwrap(), 0);
    serde_json::from_slice(&bytes).unwrap()
}

type Connection = (
    Peer,
    Arc<Observations>,
    tokio::task::JoinHandle<io::Result<()>>,
);

async fn connected(gateway: McpGateway, cap: usize) -> Connection {
    connected_mode(gateway, cap, true).await
}

fn open_stream(gateway: McpGateway, cap: usize, lookahead: bool) -> Connection {
    let (stream, client) = tokio::io::duplex(cap);
    let stats = Arc::new(Observations::default());
    let stream = Observe {
        stream,
        stats: stats.clone(),
        first: None,
    };
    let task = tokio::spawn(async move {
        if lookahead {
            gateway.serve_connection(stream).await
        } else {
            gateway.serve_stream(stream, false).await
        }
    });
    (BufReader::new(client), stats, task)
}

async fn connected_mode(gateway: McpGateway, cap: usize, lookahead: bool) -> Connection {
    let (mut peer, stats, task) = open_stream(gateway, cap, lookahead);
    peer.get_mut().write_all(INIT.as_bytes()).await.unwrap();
    assert!(recv(&mut peer).await["result"].is_object());
    (peer, stats, task)
}

// For a string value: 76 bytes of CallToolResult scaffolding and six
// bytes of string delimiters, including the two escaped inner quotes.
const PLAIN: usize = (MAX_RESULT_BYTES - 82) / 2;
const ESCAPED: usize = (MAX_RESULT_BYTES - 82) / 6;

async fn large_batch(unit: &'static str, len: usize, lookahead: bool) {
    let executions = Arc::new(AtomicUsize::new(0));
    let count = executions.clone();
    let tool = Tool::new(
        "big",
        "",
        json!({"type":"object","properties":{}}),
        move |_| {
            count.fetch_add(1, Ordering::Relaxed);
            async move { Ok(Value::String(unit.repeat(len))) }
        },
    );
    let gateway = McpGateway::new([tool], 32, Duration::from_secs(60)).unwrap();
    let (mut peer, stats, task) = connected_mode(gateway, 256 * 1024, lookahead).await;
    let value = Value::String(unit.repeat(len));
    let text = value.to_string();
    let expected =
        json!({"content":[{"type":"text","text":text}],"isError":false,"structuredContent":value});
    assert_eq!(
        serde_json::to_vec(&expected).unwrap().len(),
        MAX_RESULT_BYTES
    );
    let mut reference =
        serde_json::to_vec(&json!({"jsonrpc":"2.0","id":10,"result":expected})).unwrap();
    drop(expected);
    reference.push(b'\n');
    let pos = reference
        .windows(7)
        .position(|s| s == b"\"id\":10")
        .unwrap()
        + 5;
    let input: String = (10..42).map(|id| call(id, "big")).collect();
    let start = std::time::Instant::now();
    peer.get_mut().write_all(input.as_bytes()).await.unwrap();
    let mut line = Vec::with_capacity(reference.len());
    let mut seen = std::collections::BTreeSet::new();
    for _ in 0..32 {
        line.clear();
        assert_eq!(
            peer.read_until(b'\n', &mut line).await.unwrap(),
            reference.len()
        );
        let id: usize = std::str::from_utf8(&line[pos..pos + 2])
            .unwrap()
            .parse()
            .unwrap();
        assert!((10..42).contains(&id) && seen.insert(id));
        reference[pos..pos + 2].copy_from_slice(&line[pos..pos + 2]);
        assert!(line == reference, "mismatched response {id}");
    }
    // A peer can see the trailing LF just before the server polls flush.
    tokio::time::timeout(RESPONSE_WRITE_TIMEOUT, async {
        while stats.service.lock().unwrap().len() < 33 {
            stats.flushed.notified().await;
        }
    })
    .await
    .unwrap();
    let elapsed = start.elapsed();
    assert_eq!(executions.load(Ordering::Relaxed), seen.len());
    drop(peer);
    task.await.unwrap().unwrap();
    let mut samples = stats.service.lock().unwrap();
    assert_eq!(samples.len(), 33);
    samples.remove(0); // handshake
    samples.sort_unstable();
    let rss_kib = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| {
            status.lines().find_map(|line| {
                line.strip_prefix("VmHWM:")?
                    .split_whitespace()
                    .next()?
                    .parse::<u64>()
                    .ok()
            })
        });
    let sample = json!({
        "lookahead":lookahead, "unit":unit, "executed":executions.load(Ordering::Relaxed),
        "complete":seen.len(), "mib_per_s":128.0 / elapsed.as_secs_f64(),
        "write_p95_us":samples[30].as_secs_f64()*1e6, "peak_rss_kib":rss_kib
    });
    eprintln!("mcp_sample={sample}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "release throughput and peak RSS; run individually"]
async fn wire_release_plain() {
    large_batch("x", PLAIN, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "release throughput and peak RSS; run individually"]
async fn wire_release_escaped() {
    large_batch("\\", ESCAPED, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "release throughput and peak RSS; run individually"]
async fn wire_release_inline_plain() {
    large_batch("x", PLAIN, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "release throughput and peak RSS; run individually"]
async fn wire_release_inline_escaped() {
    large_batch("\\", ESCAPED, false).await;
}

// Keep a single queued build while resetting process-wide VmHWM each time.
// Reuse the running image on Linux even if a different worktree relinks the
// shared target after the build slot has been released.
fn isolated_case(case: &str) -> String {
    let home = tempfile::tempdir().unwrap();
    #[cfg(target_os = "linux")]
    let exe = "/proc/self/exe";
    #[cfg(not(target_os = "linux"))]
    let exe = std::env::current_exe().unwrap();
    let output = std::process::Command::new(exe)
        .env("HOME", home.path())
        .env("PASEO_HOME", home.path().join("paseo"))
        .args(["--ignored", "--exact", "--nocapture", "--color=never"])
        .arg(format!("mcp_gateway::wire_tests::wire_release_{case}"))
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        output.status.success() && stdout.contains("test result: ok. 1 passed;"),
        "{case} did not run exactly once: {stdout}\n{stderr}"
    );
    eprintln!("case={case} ok\n{stderr}");
    stderr
}

#[test]
#[ignore = "release only: 12 independent 128 MiB samples, backlog and cancellation"]
fn wire_release_matrix() {
    for shape in ["plain", "escaped"] {
        let mut groups = BTreeMap::<String, Vec<Value>>::new();
        let mut order = [format!("inline_{shape}"), shape.to_string()];
        for _ in 0..3 {
            for case in &order {
                let stderr = isolated_case(case);
                let sample = stderr
                    .lines()
                    .find_map(|line| line.strip_prefix("mcp_sample="))
                    .unwrap();
                let row: Value = serde_json::from_str(sample).unwrap();
                assert_eq!(row["complete"], 32);
                assert_eq!(row["executed"], 32);
                assert_eq!(row["lookahead"], case == shape);
                groups.entry(case.clone()).or_default().push(row);
            }
            order.reverse();
        }
        for (case, rows) in groups {
            let mut medians = json!({"case":case,"runs":rows.len()});
            for key in ["mib_per_s", "write_p95_us", "peak_rss_kib"] {
                let mut samples: Vec<_> = rows.iter().filter_map(|row| row[key].as_f64()).collect();
                samples.sort_by(f64::total_cmp);
                if samples.len() == 3 {
                    medians[key] = json!(samples[1]);
                } else {
                    assert_eq!(key, "peak_rss_kib");
                    medians[key] = Value::Null;
                }
            }
            eprintln!("mcp_median={medians}");
        }
    }
    isolated_case("backlog");
    isolated_case("cancellation");
}

fn ping(id: usize) -> String {
    format!("{{\"jsonrpc\":\"2.0\",\"method\":\"ping\",\"id\":{id}}}\n")
}

async fn immediate() {
    for (slots, burst) in [(1, 8), (32, 33), (32, 64)] {
        let tool = Tool::new(
            "ok",
            "",
            json!({"type":"object","properties":{}}),
            |_| async { Ok(json!(true)) },
        );
        let gateway = McpGateway::new([tool], slots, Duration::from_secs(10)).unwrap();
        let (mut peer, _, server) = connected(gateway, 16384).await;
        let input: String = (0..burst).map(|i| call(i, "ok")).collect();
        for round in 0..10 {
            peer.get_mut().write_all(input.as_bytes()).await.unwrap();
            let mut seen = vec![false; burst];
            for _ in 0..burst {
                let reply = recv(&mut peer).await;
                assert_eq!(
                    reply["result"]["structuredContent"], true,
                    "slots={slots} burst={burst} round={round}: {reply}"
                );
                let index = reply["id"].as_u64().unwrap() as usize;
                assert!(!std::mem::replace(&mut seen[index], true));
            }
        }
        drop(peer);
        server.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn wire_immediate_single() {
    immediate().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_immediate_two() {
    immediate().await;
}

#[tokio::test]
async fn wire_full_validates_before_overload() {
    let tool = Tool::new(
        "wait",
        "",
        json!({"type":"object","properties":{},"additionalProperties":false}),
        |_| std::future::pending(),
    );
    let gateway = McpGateway::new([tool], 256, Duration::from_secs(30)).unwrap();
    let (mut peer, _, server) = connected(gateway, 65536).await;
    let mut input: String = (1..=256).map(|i| call(i, "wait")).collect();
    input.push_str("{\"jsonrpc\":\"2.0\",\"id\":257,\"method\":\"tools/call\",\"params\":{\"name\":\"wait\",\"arguments\":{\"bad\":true}}}\n");
    input.push_str(&call(1, "wait"));
    input.push_str(&call(258, "wait"));
    peer.get_mut().write_all(input.as_bytes()).await.unwrap();
    for (id, code) in [(257, -32602), (1, -32600), (258, -32000)] {
        let response = recv(&mut peer).await;
        assert_eq!(response["id"], id);
        assert_eq!(response["error"]["code"], code);
    }
    drop(peer);
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn wire_completed_ids_are_reusable_but_replies_hold_tickets_until_flush() {
    let count = Arc::new(AtomicUsize::new(0));
    let executions = count.clone();
    let fast = Tool::new(
        "fast",
        "",
        json!({"type":"object","properties":{}}),
        move |_| {
            let serial = executions.fetch_add(1, Ordering::Relaxed);
            // The very first result alone exceeds the peer's receive window.
            async move { Ok(json!({"serial":serial,"text":"x".repeat(1024)})) }
        },
    );
    let gateway = McpGateway::new([fast], 1, Duration::from_secs(30)).unwrap();
    let (mut peer, stats, server) = connected(gateway, 1024).await;
    let mut input = call(7, "fast").repeat(MAX_CONNECTION_REQUESTS);
    input.push_str(&call(8, "fast"));
    // Put a whole additional frame larger than both the transport and
    // reader buffers behind #257. Finishing this send means the reader
    // already decided #257, before we allow even one response to drain.
    input.push_str(&" ".repeat(32 * 1024));
    input.push('\n');
    peer.get_mut().write_all(input.as_bytes()).await.unwrap();
    stats.pending.notified().await;
    assert_eq!(count.load(Ordering::Relaxed), MAX_CONNECTION_REQUESTS);
    let mut seen = std::collections::BTreeSet::new();
    let mut overload = 0;
    for _ in 0..=MAX_CONNECTION_REQUESTS {
        let response = recv(&mut peer).await;
        if response["id"] == 8 {
            assert_eq!(response["error"]["code"], -32000);
            overload += 1;
        } else {
            assert_eq!(response["id"], 7);
            let serial = response["result"]["structuredContent"]["serial"]
                .as_u64()
                .unwrap();
            assert!(seen.insert(serial));
        }
    }
    assert_eq!(overload, 1);
    assert_eq!(seen.len(), MAX_CONNECTION_REQUESTS);
    peer.get_mut()
        .write_all(call(9, "fast").as_bytes())
        .await
        .unwrap();
    let response = recv(&mut peer).await;
    assert_eq!(response["id"], 9);
    assert_eq!(
        response["result"]["structuredContent"]["serial"],
        MAX_CONNECTION_REQUESTS
    );
    drop(peer);
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn wire_escaping_and_exact_limit() {
    let tool = Tool::new(
        "utf",
        "",
        json!({"type":"object","properties":{}}),
        |_| async { Ok(json!({"x":[null,true,2.5,"\u{0000}\n\r\t\"\\😀中文".repeat(8192)]})) },
    );
    let big = Tool::new(
        "big",
        "",
        json!({"type":"object","properties":{}}),
        |_| async { Ok(Value::String("x".repeat(PLAIN + 1))) },
    );
    let gateway = McpGateway::new([tool, big], 2, Duration::from_secs(10)).unwrap();
    let (mut peer, _, server) = connected(gateway, 4096).await;
    peer.get_mut()
        .write_all(call(1, "utf").as_bytes())
        .await
        .unwrap();
    let value = recv(&mut peer).await;
    let result = &value["result"];
    assert_eq!(result["isError"], false);
    assert_eq!(
        result["content"][0]["text"],
        result["structuredContent"].to_string()
    );
    peer.get_mut()
        .write_all(call(2, "big").as_bytes())
        .await
        .unwrap();
    assert_eq!(
        recv(&mut peer).await["result"]["structuredContent"]["error"]["code"],
        "RESULT_TOO_LARGE"
    );
    drop(peer);
    server.await.unwrap().unwrap();
}

async fn backlog(len: usize) {
    let (tx, mut entered) = tokio::sync::mpsc::unbounded_channel();
    let tx2 = tx.clone();
    let big = Tool::new(
        "big",
        "",
        json!({"type":"object","properties":{}}),
        move |_| {
            tx.send("big").unwrap();
            async move { Ok(Value::String("x".repeat(len))) }
        },
    );
    let small = Tool::new(
        "small",
        "",
        json!({"type":"object","properties":{}}),
        move |_| {
            tx2.send("small").unwrap();
            async { Ok(json!(true)) }
        },
    );
    let gateway = McpGateway::new([big, small], 32, Duration::from_secs(30)).unwrap();
    // Even one response exceeds this duplex capacity. No request ticket can
    // be returned by a completed write until the peer starts draining below.
    let (mut peer, _, server) = connected(gateway, 4096).await;
    for group in [1..=8, 9..=40] {
        let input: String = group.clone().map(|id| call(id, "big")).collect();
        peer.get_mut().write_all(input.as_bytes()).await.unwrap();
        for _ in group {
            assert_eq!(entered.recv().await, Some("big"));
        }
    }
    peer.get_mut()
        .write_all(call(41, "small").as_bytes())
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(RESPONSE_WRITE_TIMEOUT, entered.recv())
            .await
            .expect("still waiting for first execution while stopped"),
        Some("small")
    );
    let mut seen = std::collections::BTreeSet::new();
    let expected = Value::String("x".repeat(len));
    let text = expected.to_string();
    for _ in 0..41 {
        let response = recv(&mut peer).await;
        let id = response["id"].as_u64().unwrap();
        assert!((1..=41).contains(&id) && seen.insert(id));
        let result = &response["result"];
        assert_eq!(result["isError"], false, "id={id}");
        if id == 41 {
            assert_eq!(result["structuredContent"], true);
        } else {
            assert!(result["structuredContent"] == expected);
            assert!(result["content"][0]["text"] == text);
        }
    }
    drop(peer);
    server.await.unwrap().unwrap();
    assert_eq!(entered.recv().await, None, "duplicate execution");
}

#[tokio::test]
async fn wire_first_small_call_after_forty_pending_replies() {
    backlog(4096).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "release: 160 MiB of fully drained wire data"]
async fn wire_release_backlog() {
    backlog(PLAIN).await;
}

struct DropSignal(tokio::sync::mpsc::UnboundedSender<tokio::time::Instant>);
impl Drop for DropSignal {
    fn drop(&mut self) {
        let _ = self.0.send(tokio::time::Instant::now());
    }
}

#[tokio::test(start_paused = true)]
async fn wire_handshake_keeps_writer_error_and_blocks_pipelined_calls() {
    for lookahead in [false, true] {
        for disconnect in [false, true] {
            let invoked = Arc::new(AtomicUsize::new(0));
            let calls = invoked.clone();
            let tool = Tool::new(
                "ok",
                "",
                json!({"type":"object","properties":{}}),
                move |_| {
                    calls.fetch_add(1, Ordering::Relaxed);
                    async { Ok(json!(true)) }
                },
            );
            let gateway = McpGateway::with_server_info(
                [tool],
                1,
                Duration::from_secs(30),
                "n".repeat(MAX_SERVER_INFO_BYTES),
                "v".repeat(MAX_SERVER_INFO_BYTES),
            )
            .unwrap();
            // The initialize response alone exceeds the receive window.
            let start = tokio::time::Instant::now();
            let (mut peer, stats, server) = open_stream(gateway, 256, lookahead);
            peer.get_mut()
                .write_all(format!("{INIT}{}", call(1, "ok")).as_bytes())
                .await
                .unwrap();
            stats.pending.notified().await;
            if disconnect {
                drop(peer);
                let error = server.await.unwrap().unwrap_err();
                assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
                assert!(start.elapsed() < RESPONSE_WRITE_TIMEOUT);
            } else {
                let error = server.await.unwrap().unwrap_err();
                assert_eq!(error.kind(), io::ErrorKind::TimedOut);
                assert_eq!(error.to_string(), "MCP response write timed out");
                let limit = RESPONSE_WRITE_TIMEOUT;
                assert!((limit..limit + Duration::from_millis(10)).contains(&start.elapsed()));
                let mut bytes = Vec::new();
                peer.read_to_end(&mut bytes).await.unwrap();
                assert_eq!(bytes.len(), 256);
                assert!(!bytes.contains(&b'\n'));
            }
            assert_eq!(invoked.load(Ordering::Relaxed), 0);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn wire_stalled_writer_aborts_handlers_even_during_a_partial_read() {
    let (drop_tx, mut dropped) = tokio::sync::mpsc::unbounded_channel();
    let hold = Tool::new(
        "hold",
        "z".repeat(4096),
        json!({"type":"object","properties":{}}),
        move |_| {
            let guard = DropSignal(drop_tx.clone());
            async move {
                let _guard = guard;
                std::future::pending().await
            }
        },
    );
    let gateway = McpGateway::new([hold], 1, Duration::from_secs(60)).unwrap();
    let (mut peer, stats, server) = connected(gateway, 1024).await;
    let input = call(1, "hold") + "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\"}\n{";
    peer.get_mut().write_all(input.as_bytes()).await.unwrap();
    stats.pending.notified().await;
    assert!(dropped.try_recv().is_err());
    tokio::time::advance(RESPONSE_WRITE_TIMEOUT).await;
    let error = server.await.unwrap().unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert_eq!(error.to_string(), "MCP response write timed out");
    assert!(
        dropped.try_recv().is_ok(),
        "handler outlived its connection"
    );
    let mut bytes = Vec::new();
    peer.read_to_end(&mut bytes).await.unwrap();
    assert_eq!(bytes.len(), 1024);
    assert!(!bytes.contains(&b'\n'));
}

async fn stopped_reader(kind: &str) -> Duration {
    let (drop_tx, mut dropped) = tokio::sync::mpsc::unbounded_channel();
    let (started, mut entered) = tokio::sync::mpsc::unbounded_channel();
    let start = started.clone();
    let release = Arc::new(tokio::sync::Notify::new());
    let finish = release.clone();
    let schema = json!({"type":"object","properties":{}});
    let x = Tool::new("x", "z".repeat(4096), schema.clone(), move |_| {
        let guard = DropSignal(drop_tx.clone());
        start.send(()).unwrap();
        async move {
            let _guard = guard;
            std::future::pending().await
        }
    });
    let y = Tool::new("y", "", schema, move |_| {
        let done = finish.clone();
        started.send(()).unwrap();
        async move {
            done.notified().await;
            Ok(json!("Y"))
        }
    });
    let gateway = McpGateway::new([x, y], 2, Duration::from_secs(60)).unwrap();
    let (mut peer, stats, server) = connected(gateway, 1024).await;
    peer.get_mut()
        .write_all((call(1, "x") + &call(2, "y")).as_bytes())
        .await
        .unwrap();
    for _ in 0..2 {
        entered.recv().await.unwrap();
    }
    // Put a catalog bigger than the socket first: even the first control
    // permit is still held when the 1024th ping is admitted for processing.
    let count = if kind == "full" { 1024 } else { 512 };
    let mut input = String::new();
    if matches!(kind, "catalog" | "full") {
        input.push_str("{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/list\"}\n");
    }
    for id in 10..10 + count {
        match kind {
            "parse" => input.push_str("{\n"),
            "overload" => input.push_str(&call(id, "x")),
            _ => input.push_str(&ping(id)),
        }
    }
    peer.get_mut().write_all(input.as_bytes()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), stats.pending.notified())
        .await
        .expect("writer was not blocked");
    let sent = tokio::time::Instant::now();
    peer.get_mut().write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\",\"params\":{\"requestId\":1}}\n").await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    if kind == "full" {
        assert!(dropped.try_recv().is_err());
        let catalog = recv(&mut peer).await;
        assert_eq!(catalog["id"], 3);
        assert_eq!(catalog["result"]["tools"].as_array().unwrap().len(), 2);
    }
    let when = if kind == "full" {
        tokio::time::timeout(Duration::from_secs(1), dropped.recv())
            .await
            .unwrap()
            .unwrap()
    } else {
        dropped
            .try_recv()
            .unwrap_or_else(|error| panic!("{kind}: X still running after 100 ms: {error}"))
    };
    let elapsed = when.duration_since(sent);
    if kind != "full" {
        assert!(elapsed < Duration::from_millis(100), "{kind}: {elapsed:?}");
    }
    release.notify_one();
    peer.get_mut().write_all(ping(4).as_bytes()).await.unwrap();
    let mut seen = [0usize; 5];
    let mut controls = vec![false; count];
    for _ in 0..count + 3 + usize::from(kind == "catalog") {
        let r = recv(&mut peer).await;
        let id = match r.get("id").expect("reply missing id") {
            Value::Null if kind == "parse" => 0,
            id => usize::try_from(id.as_u64().expect("unexpected response ID")).unwrap(),
        };
        if id < 5 {
            assert!(id != 0 || r["id"].is_null());
            seen[id] += 1;
        } else {
            assert!((10..10 + count).contains(&id) && kind != "parse");
            assert!(
                !std::mem::replace(&mut controls[id - 10], true),
                "duplicate control {id}"
            );
        }
        match id {
            0 => assert_eq!(r["error"]["code"], -32700),
            1 => assert_eq!(
                r["result"]["structuredContent"]["error"]["code"],
                "REQUEST_CANCELLED"
            ),
            2 => assert_eq!(r["result"]["structuredContent"], "Y"),
            3 => assert_eq!(r["result"]["tools"].as_array().unwrap().len(), 2),
            4 => assert!(r["result"].is_object()),
            _ if kind == "overload" => assert_eq!(r["error"]["code"], -32000),
            _ => assert!(r["result"].is_object()),
        }
    }
    assert!(
        controls
            .iter()
            .all(|&received| received == (kind != "parse"))
    );
    assert_eq!(
        seen,
        [
            if kind == "parse" { count } else { 0 },
            1,
            1,
            usize::from(kind == "catalog"),
            1
        ]
    );
    drop(peer);
    server.await.unwrap().unwrap();
    elapsed
}

// Run until quiescent before the 100 ms timer fires. Scheduling delays from
// parallel lib tests must not be mistaken for blocked cancellation. The
// two-worker release trials below keep the real clock and the same deadline.
#[tokio::test(start_paused = true)]
async fn wire_backpressure_and_cancel() {
    for kind in ["catalog", "parse", "overload", "full"] {
        stopped_reader(kind).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "300 x 100ms real-time stopped reader trials"]
async fn wire_release_cancellation() {
    for kind in ["catalog", "parse", "overload"] {
        let mut times = Vec::new();
        for _ in 0..100 {
            times.push(stopped_reader(kind).await);
        }
        times.sort_unstable();
        eprintln!("{kind} 100/100 p99={:?} max={:?}", times[98], times[99]);
    }
}
