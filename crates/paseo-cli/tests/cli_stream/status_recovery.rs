use super::*;
use std::fs;
use tokio::io::AsyncReadExt;

#[tokio::test]
async fn status_recovers_on_the_next_process_after_a_stalled_rpc() {
    let peer = Peer::new().await;
    let root = peer.home.path();
    let journal = root.join("paseo.pid");
    let owner = std::process::id();
    let record =
        json!({"pid":owner,"listen":format!("tcp://{}",peer.listener.local_addr().unwrap())})
            .to_string();
    fs::write(&journal, &record).unwrap();
    for stalled in [true, false] {
        let child = tokio::process::Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
            .env_clear()
            .env("HOME", root)
            .current_dir(root)
            .arg("--home")
            .arg(root)
            .args(["daemon", "status", "--json"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        #[cfg(target_os = "linux")]
        let pid = child.id().unwrap();
        let mut ws = peer.hello().await;
        let started = Instant::now();
        send(
            &mut ws,
            "status",
            json!({"status":"server_info","features":{"daemonStatusRpc":true}}),
        )
        .await;
        let request = receive(&mut ws).await;
        let message = &request["message"];
        assert_eq!(message["type"], "daemon.get_status.request");
        assert!(message["requestId"].is_string());
        if !stalled {
            send(
                &mut ws,
                "daemon.get_status.response",
                json!({"requestId":message["requestId"],"version":"1.2.3","pid":owner}),
            )
            .await;
        }
        let out = wait(child).await;
        assert_eq!(out.status.code(), Some(0));
        assert!(out.stderr.is_empty());
        #[cfg(target_os = "linux")]
        assert!(
            !std::path::Path::new(&format!("/proc/{pid}"))
                .try_exists()
                .unwrap()
        );
        let status: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(status["pid"], owner);
        if stalled {
            assert!(started.elapsed() >= Duration::from_secs(5));
            assert_eq!(status["localDaemon"], "not_ready");
            assert_eq!(status["connectedDaemon"], "unreachable");
            assert_eq!(status["reasonCode"], "DAEMON_REQUEST_TIMEOUT");
            assert_eq!(status["note"], "Daemon status request timed out");
        } else {
            assert_eq!(status["localDaemon"], "running");
            assert_eq!(status["connectedDaemon"], "reachable");
            assert_eq!(status["daemonVersion"], "1.2.3");
            assert_eq!(status["workerPid"], owner);
            assert!(status.get("reasonCode").is_none());
        }
        // The peer must see EOF without any duplicate request or reconnection.
        assert_eq!(
            timeout(Duration::from_secs(2), ws.get_mut().read(&mut [0]))
                .await
                .unwrap()
                .unwrap(),
            0
        );
        assert!(
            timeout(Duration::from_millis(50), peer.listener.accept())
                .await
                .is_err()
        );
        assert_eq!(fs::read_to_string(&journal).unwrap(), record);
        assert_eq!(fs::read_dir(root).unwrap().count(), 1);
    }
}
