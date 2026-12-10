#![cfg(target_os = "linux")]

use paseo_daemon::lifecycle::{log::DEFAULT_LOG_MAX_BYTES, pid::read_pid_lock};
use serde_json::Value;
use std::{net::SocketAddr, os::unix::fs::MetadataExt, path::Path, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    process::{Child, Command},
    time::timeout,
};

fn command(home: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_paseo-daemon"));
    command
        .arg("--home")
        .arg(home)
        .args(["--listen", "127.0.0.1:0", "--worker-threads", "2"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    command
}

async fn start(home: &Path) -> (Child, SocketAddr) {
    let mut child = command(home).spawn().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
    let line = timeout(Duration::from_secs(15), output.next_line())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let ready: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(ready["event"], "listening");
    let address = ready["address"].as_str().unwrap().parse().unwrap();
    let pid = read_pid_lock(home).unwrap().unwrap();
    assert_eq!(pid.pid, child.id().unwrap());
    assert_eq!(
        pid.listen.as_deref(),
        Some(ready["address"].as_str().unwrap())
    );
    assert!(pid.server_id.as_deref().is_some_and(|id| !id.is_empty()));
    assert!(pid.owner_running().unwrap());
    (child, address)
}

async fn stop(child: &mut Child, signal: &str) {
    assert!(
        Command::new("/bin/kill")
            .args([signal, &child.id().unwrap().to_string()])
            .status()
            .await
            .unwrap()
            .success()
    );
    let exit = timeout(Duration::from_secs(20), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(exit.success(), signal != "-KILL");
}

fn logs(home: &Path) -> Vec<Value> {
    let bytes = std::fs::read(home.join("daemon.log")).unwrap();
    assert!(bytes.ends_with(b"\n"));
    bytes
        .split(|b| *b == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreground_excludes_competitors_flushes_logs_and_restarts_after_both_signals() {
    let home = tempfile::tempdir().unwrap();
    let (mut child, address) = start(home.path()).await;
    assert_ne!(address.port(), 0);
    let pid_bytes = std::fs::read(home.path().join("paseo.pid")).unwrap();
    let token = std::fs::read(home.path().join("local-credential")).unwrap();
    let competitor = timeout(Duration::from_secs(10), command(home.path()).output())
        .await
        .unwrap()
        .unwrap();
    assert!(!competitor.status.success());
    assert!(competitor.stdout.is_empty());
    assert_eq!(
        std::fs::read(home.path().join("paseo.pid")).unwrap(),
        pid_bytes
    );
    assert_eq!(
        std::fs::read(home.path().join("local-credential")).unwrap(),
        token
    );
    stop(&mut child, "-TERM").await;
    assert!(read_pid_lock(home.path()).unwrap().is_none());
    let rows = logs(home.path());
    assert_eq!(rows.iter().filter(|r| r["event"] == "started").count(), 1);
    assert_eq!(rows.last().unwrap()["event"], "stopped");
    assert_eq!(
        std::fs::metadata(home.path().join("daemon.log"))
            .unwrap()
            .mode()
            & 0o777,
        0o600
    );
    let (mut replacement, _) = start(home.path()).await;
    let replacement_id = replacement.id().unwrap();
    stop(&mut replacement, "-INT").await;
    assert!(read_pid_lock(home.path()).unwrap().is_none());
    let rows = logs(home.path());
    assert_eq!(rows.iter().filter(|r| r["event"] == "started").count(), 2);
    assert_eq!(rows.last().unwrap()["pid"], replacement_id);
    assert_eq!(rows.last().unwrap()["event"], "stopped");
    for row in rows {
        let fields = row.as_object().unwrap();
        assert_eq!(fields.len(), 6);
        assert!(fields.contains_key("time") && fields.contains_key("hostname"));
        assert!(row["level"].is_number() && row["msg"].is_string());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sigkill_reclaims_abandoned_pid_and_repairs_log_without_rewriting_committed_prefix() {
    use std::io::Write;
    let home = tempfile::tempdir().unwrap();
    let (mut child, _) = start(home.path()).await;
    stop(&mut child, "-KILL").await;
    let abandoned = read_pid_lock(home.path()).unwrap().unwrap();
    assert!(!abandoned.owner_running().unwrap());
    let path = home.path().join("daemon.log");
    let prefix = std::fs::read(&path).unwrap();
    assert!(prefix.ends_with(b"\n"));
    std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"{\"uncommitted\":\"")
        .unwrap();
    let (mut replacement, _) = start(home.path()).await;
    assert_ne!(
        read_pid_lock(home.path()).unwrap().unwrap().pid,
        abandoned.pid
    );
    stop(&mut replacement, "-TERM").await;
    let bytes = std::fs::read(path).unwrap();
    assert!(bytes.starts_with(&prefix));
    assert!(
        !bytes
            .windows(b"uncommitted".len())
            .any(|part| part == b"uncommitted")
    );
    assert_eq!(logs(home.path()).last().unwrap()["event"], "stopped");
}

async fn http_health(address: SocketAddr, authorization: Option<&str>) -> String {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let mut request = format!("GET /health HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n");
    if let Some(authorization) = authorization {
        request.push_str(&format!("Authorization: Bearer {authorization}\r\n"));
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut bytes = Vec::new();
    timeout(Duration::from_secs(5), stream.read_to_end(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    String::from_utf8(bytes).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn health_is_same_listener_authenticated_and_does_not_upgrade_to_websocket() {
    let home = tempfile::tempdir().unwrap();
    let (mut child, address) = start(home.path()).await;
    let token = std::fs::read_to_string(home.path().join("local-credential")).unwrap();
    let unauthorized = http_health(address, None).await;
    assert!(unauthorized.starts_with("HTTP/1.1 401"), "{unauthorized}");
    assert!(unauthorized.contains("unauthorized"));
    let authorized = http_health(address, Some(token.trim())).await;
    assert!(authorized.starts_with("HTTP/1.1 200"), "{authorized}");
    assert!(authorized.contains("\"schemaVersion\":1"));
    assert!(authorized.contains("\"phase\":\"ready\""));
    assert!(!authorized.contains(home.path().to_string_lossy().as_ref()));
    {
        use futures_util::{SinkExt, StreamExt};
        use serde_json::json;
        use tokio_tungstenite::{client_async, tungstenite::Message};
        let stream = TcpStream::connect(address).await.unwrap();
        let (mut socket, _) = client_async(format!("ws://{address}"), stream)
            .await
            .unwrap();
        socket.send(Message::text(json!({"type":"hello", "clientId":"metric-test", "clientType":"cli", "protocolVersion":1, "auth":{"kind":"localCredential","token":token.trim()}}).to_string())).await.unwrap();
        timeout(Duration::from_secs(5), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let response = http_health(address, Some(token.trim())).await;
        let (_, body) = response.split_once("\r\n\r\n").unwrap();
        let metrics: Value = serde_json::from_str(body).unwrap();
        assert_eq!(metrics["activeSessions"], 1);
        assert!(metrics["activeConnections"].as_u64().unwrap() >= 2);
        // Closing the actual WS session must release both RAII counters.
        drop(socket);
        timeout(Duration::from_secs(5), async {
            loop {
                let response = http_health(address, Some(token.trim())).await;
                let (_, body) = response.split_once("\r\n\r\n").unwrap();
                let metrics: Value = serde_json::from_str(body).unwrap();
                if metrics["activeSessions"] == 0 && metrics["activeConnections"] == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    stop(&mut child, "-TERM").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreground_runs_storage_ttl_cleanup_and_exposes_live_counts_before_shutdown() {
    use paseo_storage::CreationStore;
    use serde_json::json;
    use std::time::SystemTime;

    let home = tempfile::tempdir().unwrap();
    let directory = home.path().join("creations");
    let store = CreationStore::new(&directory);
    let mut held = Vec::new();
    for (key, days, active, in_flight) in [
        ("expired", 2, false, false),
        ("fresh", 0, false, false),
        ("active", 10, true, false),
        ("inflight", 10, false, true),
    ] {
        let lease = store
            .begin("agent", key, "fixture-fp".into(), json!({}))
            .await
            .unwrap();
        let mut record = lease.read().await.unwrap();
        record.snapshot["phase"] = json!("completed");
        if in_flight {
            record.in_flight = Some("prompt".into());
        }
        lease.save(record).await.unwrap();
        std::fs::File::open(directory.join(format!("{}.json", lease.identity())))
            .unwrap()
            .set_modified(SystemTime::now() - Duration::from_secs(days * 86400))
            .unwrap();
        if active {
            held.push(lease);
        }
    }
    let (mut child, address) = start(home.path()).await;
    let token = std::fs::read_to_string(home.path().join("local-credential")).unwrap();
    timeout(Duration::from_secs(5), async {
        loop {
            let response = http_health(address, Some(token.trim())).await;
            let (_, body) = response.split_once("\r\n\r\n").unwrap();
            let metrics: Value = serde_json::from_str(body).unwrap();
            if metrics["gcRemoved"] == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(store.read("agent", "expired").await.unwrap().is_none());
    for key in ["fresh", "active", "inflight"] {
        assert!(store.read("agent", key).await.unwrap().is_some());
    }
    stop(&mut child, "-TERM").await;
    assert!(read_pid_lock(home.path()).unwrap().is_none());
    assert!(
        logs(home.path())
            .iter()
            .any(|row| row["event"] == "gc_complete")
    );
    drop(held);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_bind_releases_pid_flushes_failure_and_allows_retry() {
    let home = tempfile::tempdir().unwrap();
    let occupied = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let output = timeout(
        Duration::from_secs(15),
        command(home.path())
            .args(["--listen", &occupied.local_addr().unwrap().to_string()])
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(read_pid_lock(home.path()).unwrap().is_none());
    assert!(
        logs(home.path())
            .iter()
            .any(|row| row["event"] == "startup_failed")
    );
    let (mut child, _) = start(home.path()).await;
    stop(&mut child, "-TERM").await;
    assert!(read_pid_lock(home.path()).unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_default_log_worker_rotates_ten_mib_and_retains_three_archives() {
    use std::io::Write;
    let home = tempfile::tempdir().unwrap();
    // An existing committed file exactly at the limit must rotate before startup
    // appends a single new event. Keep historical bytes byte-for-byte intact.
    let path = home.path().join("daemon.log");
    let mut file = std::fs::File::create(&path).unwrap();
    let chunk = vec![b' '; 8192];
    for _ in 0..(DEFAULT_LOG_MAX_BYTES - 1) / 8192 {
        file.write_all(&chunk).unwrap();
    }
    file.write_all(&vec![b' '; ((DEFAULT_LOG_MAX_BYTES - 1) % 8192) as usize])
        .unwrap();
    file.write_all(b"\n").unwrap();
    file.sync_all().unwrap();
    for (index, bytes) in [
        (1, b"older-one\n".as_slice()),
        (2, b"older-two\n"),
        (3, b"oldest\n"),
    ] {
        std::fs::write(home.path().join(format!("daemon.log.{index}")), bytes).unwrap();
    }
    let (mut child, _) = start(home.path()).await;
    stop(&mut child, "-TERM").await;
    assert_eq!(
        std::fs::metadata(home.path().join("daemon.log.1"))
            .unwrap()
            .len(),
        DEFAULT_LOG_MAX_BYTES
    );
    assert_eq!(
        std::fs::read(home.path().join("daemon.log.2")).unwrap(),
        b"older-one\n"
    );
    assert_eq!(
        std::fs::read(home.path().join("daemon.log.3")).unwrap(),
        b"older-two\n"
    );
    assert!(!home.path().join("daemon.log.4").exists());
    assert_eq!(logs(home.path()).last().unwrap()["event"], "stopped");
}
