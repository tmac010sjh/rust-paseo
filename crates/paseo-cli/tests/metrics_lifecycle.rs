#![cfg(target_os = "linux")]
//! The Cargo artifact only. No installed CLI, shared-path fallback or inherited endpoint.
use paseo_daemon::lifecycle::pid::{PidLockInfo, read_pid_lock};
use paseo_storage::HomeStorage;
use rustix::process::{
    Pid, PidfdFlags, Signal, WaitOptions, pidfd_open, pidfd_send_signal, set_child_subreaper, wait,
    waitpid,
};
use serde_json::Value;
use std::{
    fs::{self, File},
    net::{Ipv4Addr, SocketAddr},
    os::unix::fs::MetadataExt,
    path::Path,
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    process::{Child, Command},
    time::{sleep, timeout},
};

const CLI: &str = env!("CARGO_BIN_EXE_rust-paseo");
const LISTEN: &str = "127.0.0.1:0";
const SHORT: Duration = Duration::from_secs(4);
const LIMIT: Duration = Duration::from_secs(25);

fn command(home: &Path, binary: &str) -> Command {
    let mut cmd = Command::new(binary);
    cmd.env_clear()
        .env("HOME", home)
        .env("TMPDIR", home)
        .env("PATH", "/usr/bin:/bin")
        .current_dir(home)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    cmd
}

fn cli(home: &Path, action: &str) -> Command {
    let mut cmd = command(home, CLI);
    cmd.arg("--home")
        .arg(home)
        .args(["daemon", action, "--json"]);
    if action != "status" {
        cmd.args(["--timeout", "10"]);
    }
    if matches!(action, "start" | "restart") {
        cmd.args(["--listen", LISTEN]);
    }
    cmd
}

async fn invoke(home: &Path, action: &str) -> Value {
    let out = timeout(LIMIT, cli(home, action).output())
        .await
        .unwrap_or_else(|_| panic!("{action}: timeout"))
        .expect("spawn CLI");
    assert!(out.status.success(), "{action}: {}", out.status);
    serde_json::from_slice(&out.stdout).unwrap_or_else(|_| panic!("{action}: invalid JSON"))
}

async fn foreground(home: &Path) -> (Child, Value) {
    let mut child = cli(home, "start").arg("--foreground").spawn().unwrap();
    // Read the pretty-printed readiness document, not EOF: the CLI must stay alive.
    let mut reader = BufReader::new(child.stdout.take().unwrap().take(16 * 1024));
    let mut bytes = Vec::new();
    let ready: Value = timeout(LIMIT, async {
        loop {
            assert!(
                reader.read_until(b'\n', &mut bytes).await.unwrap() > 0,
                "foreground: no ready JSON"
            );
            if let Ok(doc) = serde_json::from_slice(&bytes) {
                break doc;
            }
        }
    })
    .await
    .expect("foreground: readiness timeout");
    assert!(ready["pid"] == child.id().unwrap(), "foreground: wrong PID");
    (child, ready)
}

async fn fingerprint(home: &Path, binary: &File) {
    let result = timeout(
        LIMIT,
        command(home, "/usr/bin/sha256sum")
            .stdin(binary.try_clone().unwrap())
            .output(),
    )
    .await
    .expect("fingerprint timeout")
    .unwrap();
    assert!(result.status.success());
    let digest = std::str::from_utf8(&result.stdout)
        .unwrap()
        .split_ascii_whitespace()
        .next()
        .unwrap();
    assert!(digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit()));
    eprintln!(
        "source=cargo bytes={} sha256={digest}",
        binary.metadata().unwrap().len()
    );
}

fn owner(home: &Path, binary: &File, ready: &Value) -> (PidLockInfo, SocketAddr) {
    let instance = read_pid_lock(home).unwrap().expect("missing PID record");
    assert!(
        ready["action"] == "started" && ready["pid"] == instance.pid,
        "start action/PID"
    );
    assert!(
        instance.process_start_ticks.is_some()
            && instance.boot_id.is_some()
            && instance.owner_running().unwrap(),
        "owner identity"
    );
    let running = fs::metadata(format!("/proc/{}/exe", instance.pid)).unwrap();
    let built = binary.metadata().unwrap();
    assert!(
        (running.dev(), running.ino()) == (built.dev(), built.ino()),
        "not the fingerprinted Cargo executable"
    );
    let address = instance.listen.as_deref().unwrap();
    assert!(ready["listen"] == address, "published listener mismatch");
    let addr: SocketAddr = address.parse().unwrap();
    assert!(
        addr.ip() == Ipv4Addr::LOCALHOST && !matches!(addr.port(), 0 | 6767),
        "unsafe listener"
    );
    (instance, addr)
}

async fn get(addr: SocketAddr, path: &str, token: &str, credentials: &[&str]) -> String {
    let mut request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n");
    for credential in credentials {
        request.push_str(&format!("Authorization: Bearer {credential}\r\n"));
    }
    request.push_str("Connection: close\r\n\r\n");
    let mut response = String::new();
    timeout(SHORT, async {
        let mut stream = TcpStream::connect(addr).await?;
        stream.write_all(request.as_bytes()).await?;
        stream.take(65537).read_to_string(&mut response).await
    })
    .await
    .expect("HTTP timeout")
    .expect("HTTP transport");
    assert!(
        response.len() <= 65536 && !response.contains(token),
        "response size or credential echo"
    );
    let (head, body) = response.split_once("\r\n\r\n").expect("HTTP framing");
    let status: u16 = head
        .split_ascii_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let authorized = credentials == [token];
    assert_eq!(
        status,
        if authorized { 200 } else { 401 },
        "{path} HTTP status"
    );
    let header = |key: &str| {
        let mut values = head
            .lines()
            .filter_map(|line| line.split_once(':'))
            .filter(|(name, _)| name.eq_ignore_ascii_case(key))
            .map(|(_, value)| value.trim());
        let first = values.next();
        assert!(values.next().is_none(), "{path} duplicate {key}");
        first
    };
    assert!(header("Cache-Control") == Some("no-store"), "cache control");
    assert!(
        header("Content-Length").and_then(|n| n.parse().ok()) == Some(body.len()),
        "content length"
    );
    let media = if authorized && path == "/metrics" {
        "text/plain; version=0.0.4; charset=utf-8"
    } else {
        "application/json"
    };
    assert!(
        header("Content-Type") == Some(media),
        "{path} expected {media}"
    );
    if !authorized {
        assert!(body == r#"{"error":"unauthorized"}"#, "denial body");
    }
    body.to_owned()
}

async fn probe(addr: SocketAddr, path: &str, token: &str) -> String {
    // Keep the wrong credential well-formed: a length-only check must fail.
    let mut wrong = token.to_owned();
    wrong.replace_range(..1, if token.starts_with('A') { "B" } else { "A" });
    for (mode, auth) in [
        ("missing", &[][..]),
        ("wrong", &[wrong.as_str()][..]),
        ("duplicate", &[token, token][..]),
    ] {
        eprintln!("route={path} auth={mode}");
        get(addr, path, token, auth).await;
    }
    eprintln!("route={path} auth=local");
    get(addr, path, token, &[token]).await
}

// Reuse the independent v1 test oracle for both histogram families, gauges and
// storage counters. Only the two already checked bodies go through private stdin.
async fn check_metrics(home: &Path, diagnostics: &str, metrics: &str) {
    const ORACLE: &str = r#"
import json, sys
sys.path.insert(0, sys.argv[1])
from contract import parse_diagnostics, parse_prometheus, require, ContractError
doc, text = json.load(sys.stdin)
try:
    route = 'diagnostics'
    d = parse_diagnostics(doc)
    route = 'metrics'
    m = parse_prometheus(text)
    route = 'comparison'
    require(d.storage == m.storage, 'storage_operations_total')
    require(d.histograms == m.histograms, 'histograms')
    for key in ('queueDepth', 'activeProviderProcesses'):
        require(d.gauges[key] == m.gauges[key] == 0, key)
    for key in ('rssBytes', 'openFileDescriptors'):
        require(all(s.gauges[key] and s.gauges[key] > 0 for s in (d, m)), key)
except ContractError as err:
    print(route + '_' + str(err))
    sys.exit(1)
"#;
    let mut parser = command(home, "/usr/bin/python3")
        .args(["-I", "-B", "-c", ORACLE])
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/metrics_contract"))
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    let out = timeout(SHORT, async {
        parser
            .stdin
            .take()
            .unwrap()
            .write_all(&serde_json::to_vec(&[diagnostics, metrics]).unwrap())
            .await
            .unwrap();
        parser.wait_with_output().await.unwrap()
    })
    .await
    .expect("metrics oracle timeout");
    if !out.status.success() {
        let code = std::str::from_utf8(&out.stdout).unwrap_or("").trim();
        assert!(code.len() <= 64 && code.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'));
        panic!("first_difference=metrics_contract check={code}");
    }
}

async fn verify(home: &Path, instance: &PidLockInfo, addr: SocketAddr) {
    let status = invoke(home, "status").await;
    assert!(
        status["localDaemon"] == "running" && status["connectedDaemon"] == "reachable",
        "CLI readiness"
    );
    assert!(
        status["pid"] == instance.pid && status["workerPid"].as_f64() == Some(instance.pid as f64),
        "CLI worker identity"
    );
    let token = HomeStorage::new(home)
        .read_local_credential()
        .await
        .unwrap()
        .expect("local credential");
    let health = probe(addr, "/health", &token).await;
    let snapshot: Value = serde_json::from_str(&health).expect("health JSON");
    assert!(
        snapshot["phase"] == "ready" && snapshot["schemaVersion"] == 1,
        "health ready v1"
    );
    for key in ["uptimeMs", "activeSessions", "activeConnections"] {
        assert!(snapshot[key].is_u64(), "health {key}");
    }
    let diagnostics = probe(addr, "/diagnostics", &token).await;
    let doc: Value = serde_json::from_str(&diagnostics).expect("diagnostics JSON");
    let nested = &doc["health"];
    assert!(
        nested["phase"] == "ready" && nested["schemaVersion"] == 1,
        "diagnostics ready v1"
    );
    assert!(
        nested["uptimeMs"].as_u64() >= snapshot["uptimeMs"].as_u64(),
        "uptime regressed"
    );
    let metrics = probe(addr, "/metrics", &token).await;
    check_metrics(home, &diagnostics, &metrics).await;
    assert!(
        instance.owner_running().unwrap(),
        "owner exited during probes"
    );
    eprintln!(
        "/health=200:ready-v1 /diagnostics=200:ready-v1 /metrics=200:prometheus-0.0.4 denials=9x401"
    );
}

async fn stop(home: &Path, owner: &PidLockInfo) {
    let stopped = invoke(home, "stop").await;
    assert!(
        stopped["action"] == "stopped" && stopped["pid"] == owner.pid && stopped["forced"] == false,
        "expected graceful stop of current daemon"
    );
}

async fn reap(old: &PidLockInfo) {
    let pid = Pid::from_raw(old.pid as i32).unwrap();
    timeout(SHORT, async {
        loop {
            if let Some((_, status)) = waitpid(Some(pid), WaitOptions::NOHANG).unwrap() {
                assert_eq!(status.exit_status(), Some(0), "daemon exit");
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("old daemon did not exit");
    assert!(!old.owner_running().unwrap());
}

// Tokio kills direct commands on cancellation. A detached daemon is instead
// adopted by this test executable; never signal a PID solely from a file.
struct Cleanup<'a>(&'a Path);
impl Drop for Cleanup<'_> {
    fn drop(&mut self) {
        let deadline = std::time::Instant::now() + SHORT;
        while std::time::Instant::now() < deadline {
            match wait(WaitOptions::NOHANG) {
                Err(rustix::io::Errno::CHILD) => return,
                Ok(Some(_)) => continue,
                _ => {}
            }
            if let Ok(Some(record)) = read_pid_lock(self.0)
                && let Some(pid) = Pid::from_raw(record.pid as i32)
                && let Ok(fd) = pidfd_open(pid, PidfdFlags::empty())
                && matches!(waitpid(Some(pid), WaitOptions::NOHANG), Ok(None))
                && record.owner_running().unwrap_or(false)
            {
                let _ = pidfd_send_signal(fd, Signal::KILL);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        eprintln!("cleanup timeout");
    }
}

#[tokio::test]
async fn cargo_cli_metrics_across_start_and_restart() {
    // This integration executable has one test. Adopt detached workers so that
    // even their exit status can be checked rather than inferring exit from a PID file.
    set_child_subreaper(Some(Pid::INIT)).unwrap();
    let root = tempfile::tempdir().unwrap();
    let home = root.path();
    let _cleanup = Cleanup(home);
    timeout(Duration::from_secs(90), exercise(home))
        .await
        .expect("lifecycle deadline");
    assert!(
        matches!(wait(WaitOptions::NOHANG), Err(rustix::io::Errno::CHILD)),
        "unreaped child"
    );
    eprintln!("workers=exited first_difference=none");
}

async fn exercise(home: &Path) {
    let binary = File::open(CLI).unwrap();
    fingerprint(home, &binary).await;

    eprintln!("stage=foreground");
    let (mut child, ready) = foreground(home).await;
    let (fg, address) = owner(home, &binary, &ready);
    verify(home, &fg, address).await;
    stop(home, &fg).await;
    assert!(
        timeout(SHORT, child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    assert!(!fg.owner_running().unwrap() && read_pid_lock(home).unwrap().is_none());

    eprintln!("stage=background");
    // Race the launchers inside this isolated subreaper. The final ECHILD
    // check also rejects losing daemon processes abandoned by their CLI.
    let (a, b, c) = tokio::join!(
        invoke(home, "start"),
        invoke(home, "start"),
        invoke(home, "start")
    );
    let replies = [a, b, c];
    let mut starters = replies.iter().filter(|r| r["action"] == "started");
    let (first, address) = owner(home, &binary, starters.next().expect("no starter"));
    assert!(starters.next().is_none(), "multiple starters");
    for reply in &replies {
        assert!(reply["action"] == "started" || reply["action"] == "already_running");
        assert_eq!(reply["pid"], first.pid);
        assert_eq!(reply["listen"], address.to_string());
    }
    verify(home, &first, address).await;

    eprintln!("stage=restart");
    let (next, address) = owner(home, &binary, &invoke(home, "restart").await);
    assert!(first.pid != next.pid, "restart kept old PID");
    reap(&first).await;
    verify(home, &next, address).await;
    stop(home, &next).await;
    reap(&next).await;
    assert!(read_pid_lock(home).unwrap().is_none());
}
