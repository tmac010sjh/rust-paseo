//! Real local probes against an isolated daemon and its supervised offline Pi peers.
use super::*;
use paseo_cli::{client::Client, target::DaemonTarget};
use paseo_daemon::{
    auth::LocalCredential,
    lifecycle::pid::PidLock,
    transport::{LocalServer, LocalTransportConfig},
};

fn assert_ready(f: &Fixture, pid: u32) {
    assert!(process_identity(pid).is_ok());
    let (code, snapshot) = f.health(true);
    assert_eq!(code, 200);
    assert_eq!(snapshot["phase"], "ready");
    let status = f.invoke(&["daemon", "status", "--json"]);
    assert_eq!(status["pid"], pid);
    assert_eq!(status["localDaemon"], "running");
    assert_eq!(status["connectedDaemon"], "reachable");
    assert_eq!(status["workerPid"].as_f64(), Some(pid as f64));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn health_stays_ready_during_pi_handshake_timeouts_and_reaping() {
    let f = Fixture::new();
    // Read a real handshake, then force the guardian to escalate past TERM.
    std::fs::write(
        f.home().join("bin/pi"),
        "#!/bin/sh\ntrap '' TERM\nread -r request || exit 1\necho $$ >> peers\nexec /bin/sleep 60\n",
    )
    .unwrap();
    let ready = success(
        f.command(&["daemon", "start", "--listen", "127.0.0.1:0", "--json"])
            .env("PASEO_PROVIDER_STARTUP_TIMEOUT_SECS", "5")
            .output()
            .unwrap(),
    );
    let pid = ready["pid"].as_u64().unwrap() as u32;
    assert_ready(&f, pid);
    let target = DaemonTarget::Local {
        home: f.home().into(),
    };
    let mut requests = Vec::new();
    for _ in 0..2 {
        let mut client = Client::connect(&target, f.home()).await.unwrap();
        let request = json!({"type":"agent.create.request", "agentId":uuid::Uuid::new_v4().to_string(),
            "config":{"provider":"pi","cwd":f.home()},"initialPrompt":"offline"});
        requests.push(tokio::spawn(async move {
            client
                .request(request, Duration::from_secs(15))
                .await
                .unwrap_err()
        }));
    }
    let peers = || std::fs::read_to_string(f.home().join("peers")).unwrap_or_default();
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut probes = 0;
    while requests.iter().any(|request| !request.is_finished()) {
        assert!(Instant::now() < deadline, "Pi timeout did not complete");
        if peers().lines().count() == 2 {
            assert_ready(&f, pid);
            probes += 1;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    for request in requests {
        let error = request.await.unwrap();
        assert!(
            error
                .message
                .starts_with("Provider startup failed [timeout;"),
            "{error}"
        );
    }
    assert!(probes >= 3, "no overlap with provider handshakes");
    for child in peers().lines() {
        wait_dead(child.parse().unwrap());
    }
    for _ in 0..3 {
        assert_ready(&f, pid);
    }
    // Stop flushes the asynchronous journal. An admission timeout would not
    // exercise the same child cleanup as the reported Pi handshake failures.
    assert_eq!(f.invoke(&["daemon", "stop", "--json"])["forced"], false);
    let log = std::fs::read_to_string(f.home().join("daemon.log")).unwrap();
    let handshakes = log
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|event| {
            event["pid"] == pid
                && event["event"] == "provider_startup_failed"
                && event["provider"] == "pi"
                && event["stage"] == "handshake"
                && event["category"] == "timeout"
        })
        .count();
    assert_eq!(handshakes, 2);
    eprintln!(
        "{} successful HTTP + CLI probes ({probes} during startup/cleanup)",
        probes + 4
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn status_distinguishes_full_sessions_from_a_closed_listener_on_the_same_pid() {
    use paseo_daemon::{
        dispatch::SessionDispatcher,
        lifecycle::metrics::{Phase, RuntimeMetrics},
        server::{SessionServer, SessionServerConfig},
    };
    use std::sync::Arc;

    // One real session at a one-session limit reproduces overload without
    // consuming a host's worth of sockets. The owner outlives the listener.
    let f = Fixture::new();
    let mut owner = PidLock::acquire(f.home(), None).unwrap();
    let dispatcher = SessionDispatcher::open(f.home()).await.unwrap();
    let home = &dispatcher.storage().home;
    let token = home.rotate_local_credential().await.unwrap();
    let server_id = home.get_or_create_server_id().await.unwrap();
    let metrics = Arc::new(RuntimeMetrics::default());
    metrics.advance(Phase::Recovering);
    let mut config = SessionServerConfig::default();
    config.transport.max_connections = 1.try_into().unwrap();
    let server = SessionServer::bind_with_metrics(
        config,
        dispatcher,
        LocalCredential::from_token(&token).unwrap(),
        Some(metrics.clone()),
    )
    .await
    .unwrap();
    owner.publish_ready(server.local_addr(), server_id).unwrap();
    metrics.advance(Phase::Ready);
    let target = DaemonTarget::Local {
        home: f.home().into(),
    };
    let held = Client::connect(&target, f.home()).await.unwrap();
    let busy = f.invoke(&["daemon", "status", "--json"]);
    assert_eq!(busy["localDaemon"], "not_ready");
    assert_eq!(busy["reasonCode"], "DAEMON_BUSY", "{busy}");
    assert_eq!(f.health(true).1["phase"], "ready");
    drop(held);
    let status = f.invoke(&["daemon", "status", "--json"]);
    assert_eq!(status["connectedDaemon"], "reachable", "{status}");
    server.shutdown().await.unwrap();
    let closed = f.invoke(&["daemon", "status", "--json"]);
    assert_eq!(closed["localDaemon"], "not_ready");
    assert_eq!(closed["connectedDaemon"], "unreachable");
    assert_eq!(
        closed["reasonCode"], "DAEMON_CONNECTION_REFUSED",
        "{closed}"
    );
    owner.release().unwrap();
}

#[tokio::test]
async fn shortened_final_retry_preserves_the_listener_busy_reason() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    let f = Fixture::new();
    let mut owner = PidLock::acquire(f.home(), None).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    owner
        .publish_ready(listener.local_addr().unwrap(), "busy".into())
        .unwrap();
    let mut command = f.command(&["daemon", "status", "--json"]);
    let mut output = tokio::task::spawn_blocking(move || command.output().unwrap());
    let mut replies = 0;
    let status = 'accept: loop {
        let (stream, _) = tokio::select! {
            result = &mut output => break success(result.unwrap()),
            accepted = listener.accept() => accepted.unwrap(),
        };
        let mut stream = tokio::io::BufReader::new(stream);
        let mut header = String::new();
        while !header.ends_with("\r\n\r\n") {
            // The last socket may be cancelled before its header is complete.
            if !matches!(stream.read_line(&mut header).await, Ok(n) if n > 0) {
                continue 'accept;
            }
        }
        // 500 ms per 503 plus 100 ms between attempts leaves less than
        // one reply's latency for the final retry in a five-second window.
        tokio::time::sleep(Duration::from_millis(500)).await;
        if stream
            .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
            .await
            .is_ok()
        {
            replies += 1;
        }
    };
    assert!(replies >= 2);
    assert_eq!(status["localDaemon"], "not_ready");
    assert_eq!(status["connectedDaemon"], "unreachable");
    assert_eq!(status["reasonCode"], "DAEMON_BUSY", "{status}");
}

async fn listener(f: &Fixture) -> (PidLock, LocalServer) {
    let mut owner = PidLock::acquire(f.home(), None).unwrap();
    let token = "A".repeat(43);
    std::fs::write(f.home().join("local-credential"), &token).unwrap();
    let server = LocalServer::bind(
        LocalTransportConfig::default(),
        LocalCredential::from_token(&token).unwrap(),
    )
    .await
    .unwrap();
    owner
        .publish_ready(server.local_addr(), "offline".into())
        .unwrap();
    (owner, server)
}

#[tokio::test]
async fn slow_but_responsive_hello_can_finish_inside_the_local_connect_window() {
    let f = Fixture::new();
    let (_owner, mut server) = listener(&f).await;
    let mut command = f.command(&["daemon", "status", "--json"]);
    let mut output = tokio::task::spawn_blocking(move || command.output().unwrap());
    let mut sessions = tokio::task::JoinSet::new();
    let status = loop {
        tokio::select! {
            result = &mut output => break success(result.unwrap()),
            Some(session) = server.accept() => {
                sessions.spawn(async move {
                    // Every connection takes longer than the first attempt's
                    // one-second cutoff. Immediate reconnects don't help.
                    tokio::time::sleep(Duration::from_millis(1300)).await;
                    let _ = session.outbound.send(json!({"type":"status","payload":{
                        "status":"server_info", "features":{"daemonStatusRpc":false}
                    }})).await;
                    session.outbound.closed().await;
                    // Keep inbound and the revocation sender alive too: capturing
                    // only outbound would close the session before the delay.
                    drop(session);
                });
            }
        }
    };
    server.shutdown().await.unwrap();
    assert_eq!(status["connectedDaemon"], "reachable", "{status}");
    assert_eq!(status["localDaemon"], "running");
}

#[tokio::test]
async fn hello_alone_is_not_ready_if_advertised_status_rpc_fails() {
    for reason in [
        "DAEMON_CONNECTION_LOST",
        "DAEMON_STATUS_FAILED",
        "DAEMON_REQUEST_TIMEOUT",
    ] {
        assert_status_rpc_failure(reason).await;
    }
}

async fn assert_status_rpc_failure(reason: &str) {
    let f = Fixture::new();
    let (_owner, mut server) = listener(&f).await;
    let mut command = f.command(&["daemon", "status", "--json"]);
    let output = tokio::task::spawn_blocking(move || command.output().unwrap());
    let mut session = tokio::time::timeout(Duration::from_secs(5), server.accept())
        .await
        .unwrap()
        .unwrap();
    session
        .outbound
        .send(json!({"type":"status","payload":{
            "status":"server_info", "features":{"daemonStatusRpc":true}
        }}))
        .await
        .unwrap();
    let request = session.inbound.recv().await.unwrap();
    assert_eq!(request["type"], "daemon.get_status.request");
    match reason {
        "DAEMON_CONNECTION_LOST" => drop(session),
        "DAEMON_STATUS_FAILED" => {
            session.outbound.send(json!({"type":"rpc_error", "payload":{
                "requestId":request["requestId"], "code":"PEER_ONLY_CODE", "error":"PEER_ONLY_TEXT"
            }})).await.unwrap();
        }
        "DAEMON_REQUEST_TIMEOUT" => {} // keep the socket open but don't reply
        _ => unreachable!(),
    }
    let status = success(
        tokio::time::timeout(Duration::from_secs(8), output)
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(status["localDaemon"], "not_ready");
    assert_eq!(status["connectedDaemon"], "unreachable");
    assert_eq!(status["reasonCode"], reason);
    assert!(!status.to_string().contains("PEER_ONLY"));
    server.shutdown().await.unwrap();
}

#[test]
fn stopped_worker_with_live_pid_does_not_count_as_ready() {
    let f = Fixture::new();
    let pid = f.start()["pid"].as_u64().unwrap() as u32;
    assert_ready(&f, pid);
    // TCP can still connect to this listener's backlog, but no upgrade can complete.
    assert_eq!(unsafe { libc::kill(pid as i32, libc::SIGSTOP) }, 0);
    let result = f.command(&["daemon", "status", "--json"]).output();
    assert_eq!(unsafe { libc::kill(pid as i32, libc::SIGCONT) }, 0);
    let status = success(result.unwrap());
    assert_eq!(status["pid"], pid);
    assert_eq!(status["localDaemon"], "not_ready");
    assert_eq!(status["connectedDaemon"], "unreachable");
    assert_eq!(status["reasonCode"], "CONNECT_TIMEOUT", "{status}");
    assert_ready(&f, pid);
}
