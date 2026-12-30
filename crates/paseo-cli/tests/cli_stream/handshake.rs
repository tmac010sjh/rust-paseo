use super::*;
use std::fs;

#[tokio::test]
async fn status_rejects_malformed_messages_and_negative_acknowledgements() {
    for malformed in [true, false] {
        let peer = Peer::new().await;
        let root = peer.home.path();
        let record = json!({"listen":peer.listener.local_addr().unwrap().to_string()}).to_string();
        let invalid = "!".repeat(43);
        fs::write(root.join("paseo.pid"), &record).unwrap();
        fs::write(root.join("local-credential"), &invalid).unwrap();
        let child = peer
            .cli(&["status"])
            .env("PASEO_PASSWORD", "")
            .spawn()
            .unwrap();
        // Neither the empty override nor an invalid file should supply auth.
        let mut ws = peer.hello().await;
        let expected = if malformed {
            ws.send(Message::text(r#"{"type":"session","message":[]}"#))
                .await
                .unwrap();
            json!({"code":"PROTOCOL_ERROR","message":"Unexpected daemon frame"})
        } else {
            send(&mut ws, "agent_stream", json!({"sequence":1})).await;
            send(&mut ws, "status", json!({"status":"starting"})).await;
            send(
                &mut ws,
                "status",
                json!({"status":"server_info","features":{"daemonStatusRpc":true}}),
            )
            .await;
            // Neither an event nor an affirmative response to a different ID
            // may be mistaken for the answer to this status request.
            send(&mut ws, "agent_stream", json!({"sequence":2})).await;
            send(
                &mut ws,
                "daemon.get_status.response",
                json!({"requestId":"other","accepted":true}),
            )
            .await;
            reply(
                &mut ws,
                "daemon.get_status.request",
                "daemon.get_status.response",
                json!({"accepted":false}),
            )
            .await;
            json!({"code":"DAEMON_REQUEST_FAILED","message":"Daemon rejected the request"})
        };
        let out = wait(child).await;
        assert_eq!(out.status.code(), Some(1));
        assert!(out.stdout.is_empty());
        assert_eq!(
            serde_json::from_slice::<Value>(&out.stderr).unwrap(),
            json!({"error":expected})
        );
        assert_eq!(fs::read_to_string(root.join("paseo.pid")).unwrap(), record);
        assert!(fs::read_to_string(root.join("local-credential")).unwrap() == invalid);
        assert_eq!(fs::read_dir(root).unwrap().count(), 2);
    }
}

#[tokio::test]
async fn silent_explicit_peer_times_out_once_without_sending_a_request() {
    let peer = Peer::new().await;
    let start = Instant::now();
    let child = peer.cli(&["daemon", "status"]).spawn().unwrap();
    let mut ws = peer.hello().await;
    // Deliberately withhold server_info after the upgrade. Explicit targets
    // have one connection window, not the local daemon's startup retries.
    let output = wait(child).await;
    assert!(start.elapsed() >= Duration::from_secs(5));
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stderr).unwrap(),
        json!({"error":{"code":"CONNECT_TIMEOUT","message":"Daemon connection timed out"}})
    );
    // The process has exited. No request or second TCP connection should be
    // queued, and the held stream must have reached EOF.
    let mut byte = [0];
    use tokio::io::AsyncReadExt;
    let n = timeout(Duration::from_secs(1), ws.get_mut().read(&mut byte))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(n, 0);
    assert!(
        timeout(Duration::from_millis(100), peer.listener.accept())
            .await
            .is_err()
    );
    assert_eq!(fs::read_dir(peer.home.path()).unwrap().count(), 0);
}
