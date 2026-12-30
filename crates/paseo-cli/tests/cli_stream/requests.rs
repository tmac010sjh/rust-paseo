use super::*;
use std::fs;

#[tokio::test]
async fn reload_and_offer_failures_do_not_leak_details_or_replace_the_owner() {
    for case in [
        "reload",
        "offer",
        "blank-url",
        "disabled",
        "no-qr",
        "unsafe-restart",
        "invalidated",
    ] {
        let peer = Peer::new().await;
        let root = peer.home.path();
        let file = root.join("paseo.pid");
        let listen = peer.listener.local_addr().unwrap().to_string();
        let owner = json!({"pid":std::process::id(), "listen":listen}).to_string();
        fs::write(&file, &owner).unwrap();
        let child = tokio::process::Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
            .env_clear()
            .env("HOME", root)
            .env("PATH", "/usr/bin:/bin")
            .current_dir(root)
            .arg("--home")
            .arg(root)
            .args(["onboard", "--json", "--relay", "--port", "0"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut ws = peer.hello().await;
        send(&mut ws, "status", json!({"status":"server_info"})).await;
        let rejected = json!({"error":"untrusted diagnostics"});
        let reload = match case {
            "reload" => rejected.clone(),
            // This legacy record has no uid, boot ID or start ticks. A successful
            // reload RPC does not grant ownership to a stop command.
            "unsafe-restart" => json!({"restartRequiredPaths":["daemon.listen"]}),
            _ => json!({"restartRequiredPaths":[]}),
        };
        reply(
            &mut ws,
            "daemon.config.reload.request",
            "daemon.config.reload.response",
            reload,
        )
        .await;
        if !matches!(case, "reload" | "unsafe-restart") {
            if case == "invalidated" {
                fs::write(&file, b"{").unwrap();
            }
            let offer = match case {
                "offer" => rejected,
                "blank-url" => json!({"url":"","relayEnabled":true}),
                _ => json!({"url":"https://pair.invalid/","relayEnabled":case!="disabled"}),
            };
            reply(
                &mut ws,
                "daemon.get_pairing_offer.request",
                "daemon.get_pairing_offer.response",
                offer,
            )
            .await;
        }
        let out = wait(child).await;
        if case == "unsafe-restart" {
            use tokio::io::AsyncReadExt;
            // No offer request may follow a refused restart.
            let mut byte = [0];
            assert_eq!(
                timeout(Duration::from_secs(2), ws.get_mut().read(&mut byte))
                    .await
                    .unwrap()
                    .unwrap(),
                0
            );
        }
        assert_eq!(
            fs::read_to_string(file).unwrap(),
            if case == "invalidated" { "{" } else { &owner }
        );
        let config: Value =
            serde_json::from_slice(&fs::read(root.join("config.json")).unwrap()).unwrap();
        assert_eq!(config["daemon"]["relay"]["enabled"], true);
        assert_eq!(config["daemon"]["listen"], "127.0.0.1:0");
        assert_eq!(fs::read_dir(root).unwrap().count(), 2);
        if case == "no-qr" {
            assert_eq!(out.status.code(), Some(0));
            assert!(out.stderr.is_empty());
            let report: Value = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(report["alreadyRunning"], true);
            assert_eq!(report["pid"], std::process::id());
            assert_eq!(report["listen"], listen);
            assert_eq!(
                report["note"],
                "QR code is unavailable. Use the pairing link below."
            );
            assert!(report["qr"].is_null());
            assert!(report["url"] == "https://pair.invalid/");
        } else {
            assert_eq!(out.status.code(), Some(1));
            assert!(out.stdout.is_empty());
            let error: Value = serde_json::from_slice(&out.stderr).unwrap();
            let (code, message) = match case {
                "reload" => ("ONBOARD_RPC_FAILED", "Daemon configuration reload failed"),
                "offer" => ("ONBOARD_RPC_FAILED", "Daemon pairing offer request failed"),
                "unsafe-restart" => (
                    "ONBOARD_START_FAILED",
                    "Cannot safely restart selected daemon",
                ),
                "invalidated" => ("ONBOARD_START_FAILED", "Cannot inspect selected daemon"),
                _ => (
                    "ONBOARD_OFFER_UNAVAILABLE",
                    "Daemon did not provide a pairing offer",
                ),
            };
            assert!(
                error == json!({"error":{"code":code,"message":message}}),
                "unexpected or unsanitized {case} error"
            );
        }
    }
}

#[tokio::test]
async fn host_update_only_sends_the_intended_fields() {
    for (flag, value, patch) in [
        ("--label", "", json!({"label":null})),
        ("--remove-meta", "old", json!({"metadata":{"keep":"yes"}})),
    ] {
        let peer = Peer::new().await;
        let child = peer
            .cli(&["host", "update", "fixture", flag, value])
            .spawn()
            .unwrap();
        let mut ws = peer.hello().await;
        send(
            &mut ws,
            "status",
            json!({"status":"server_info","serverId":"manager","features":{"connectedHosts":true}}),
        )
        .await;
        let mut host = json!({
            "registrationId":"fixture", "serverId":"destination", "label":"old label",
            "source":{"id":"owner","key":"fixture"}, "metadata":{"keep":"yes","old":"gone"},
            "enabled":true, "status":"online", "targetDescription":"isolated",
            "lastOnlineAt":null, "nextRetryAt":null, "error":null
        });
        reply(
            &mut ws,
            "hosts.list.request",
            "hosts.list.response",
            json!({"directory":{"self":{"serverId":"manager"},"hosts":[host]}}),
        )
        .await;
        for (k, v) in patch.as_object().unwrap() {
            host[k] = v.clone()
        }
        let change = reply(
            &mut ws,
            "hosts.update.request",
            "hosts.update.response",
            json!({"host":host}),
        )
        .await;
        assert_eq!(change["registrationId"], "fixture");
        assert_eq!(change["patch"], patch);
        let out = wait(child).await;
        assert_eq!(out.status.code(), Some(0));
        assert!(out.stderr.is_empty());
        assert_eq!(serde_json::from_slice::<Value>(&out.stdout).unwrap(), host);
        assert_eq!(fs::read_dir(peer.home.path()).unwrap().count(), 0);
    }
}

#[tokio::test]
async fn send_from_a_worker_defers_to_the_daemon_but_preserves_explicit_behavior() {
    for (behavior, expected) in [
        (None, "queue"),
        (None, "steer"),
        (Some("queue"), "queue"),
        (Some("steer"), "steer"),
    ] {
        let peer = Peer::new().await;
        let mut cmd = peer.cli(&["send", "test-id", "isolated message", "--no-wait"]);
        cmd.env("PASEO_AGENT_ID", "caller");
        if let Some(b) = behavior {
            cmd.args(["--behavior", b]);
        }
        let child = cmd.spawn().unwrap();
        let mut ws = peer.hello().await;
        send(
            &mut ws,
            "status",
            json!({"status":"server_info","serverId":"local","features":{
                "agentMessageProvenance":true,"agentActiveTurnBehaviors":true
            }}),
        )
        .await;
        for id in ["test-id", "caller"] {
            let agent = json!({
                "id":id, "cwd":peer.home.path(), "provider":"pi", "status":"running",
                "createdAt":"2026-01-01T00:00:00Z", "updatedAt":"2026-01-01T00:00:00Z"
            });
            let lookup = reply(
                &mut ws,
                "fetch_agent_request",
                "fetch_agent_response",
                json!({"agent":agent}),
            )
            .await;
            assert_eq!(lookup["agentId"], id);
        }
        let delivery = if expected == "queue" {
            "queued"
        } else {
            "sent"
        };
        let message = reply(
            &mut ws,
            "send_agent_message_request",
            "send_agent_message_response",
            json!({"agentId":"test-id","accepted":true,"deliveryStatus":delivery,"activeTurnBehavior":expected}),
        )
        .await;
        assert_eq!(message["sourceAgentId"], "caller");
        assert_eq!(message["agentId"], "test-id");
        assert_eq!(message["text"], "isolated message");
        match behavior {
            Some(value) => assert_eq!(message["activeTurnBehavior"], value),
            None => assert!(message.get("activeTurnBehavior").is_none()),
        }
        assert!(uuid::Uuid::parse_str(message["messageId"].as_str().unwrap()).is_ok());
        let out = wait(child).await;
        assert_eq!(out.status.code(), Some(0));
        assert!(out.stderr.is_empty());
        let receipt: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(receipt["agentId"], "test-id");
        assert_eq!(receipt["status"], delivery);
        assert_eq!(receipt["activeTurnBehavior"], expected);
        assert_eq!(fs::read_dir(peer.home.path()).unwrap().count(), 0);
    }
}

#[tokio::test]
async fn status_distinguishes_explicit_endpoint_errors_from_local_health_reports() {
    for local in [false, true] {
        let peer = Peer::new().await;
        let root = peer.home.path();
        let file = root.join("paseo.pid");
        let record=json!({"pid":std::process::id(),"listen":format!("tcp://{}",peer.listener.local_addr().unwrap())}).to_string();
        let mut cmd = if local {
            fs::write(&file, &record).unwrap();
            let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_rust-paseo"));
            command
                .env_clear()
                .env("HOME", root)
                .current_dir(root)
                .arg("--home")
                .arg(root)
                .args(["daemon", "status", "--json"])
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true);
            command
        } else {
            peer.cli(&["status"])
        };
        let child = cmd.spawn().unwrap();
        let mut ws = peer.hello().await;
        send(
            &mut ws,
            "status",
            json!({"status":"server_info","features":{"daemonStatusRpc":true}}),
        )
        .await;
        reply(
            &mut ws,
            "daemon.get_status.request",
            "rpc_error",
            json!({"code":"SERVICE_PAUSED","error":"maintenance"}),
        )
        .await;
        let out = wait(child).await;
        if local {
            assert_eq!(out.status.code(), Some(0));
            assert!(out.stderr.is_empty());
            let report: Value = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(report["localDaemon"], "not_ready");
            assert_eq!(report["connectedDaemon"], "unreachable");
            assert_eq!(report["reasonCode"], "DAEMON_STATUS_FAILED");
            assert_eq!(report["note"], "Daemon status request failed");
            assert!(!report.to_string().contains("maintenance"));
            assert_eq!(fs::read_to_string(file).unwrap(), record);
        } else {
            assert_eq!(out.status.code(), Some(1));
            assert!(out.stdout.is_empty());
            assert_eq!(
                serde_json::from_slice::<Value>(&out.stderr).unwrap(),
                json!({"error":{"code":"SERVICE_PAUSED","message":"maintenance"}})
            );
            assert!(!file.try_exists().unwrap());
        }
    }
}

#[tokio::test]
async fn unrelated_not_found_error_never_triggers_prefix_lookup_or_delivery() {
    let peer = Peer::new().await;
    let child = peer
        .cli(&["send", "short", "must not be sent", "--no-wait"])
        .spawn()
        .unwrap();
    let mut ws = peer.hello().await;
    send(&mut ws, "status", json!({"status":"server_info"})).await;
    let request = reply(
        &mut ws,
        "fetch_agent_request",
        "rpc_error",
        json!({"code":"NOT_FOUND","error":"Workspace not found"}),
    )
    .await;
    assert_eq!(request["agentId"], "short");
    let out = wait(child).await;
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stderr).unwrap(),
        json!({"error":{"code":"NOT_FOUND","message":"Workspace not found"}})
    );
    assert!(!matches!(ws.next().await, Some(Ok(Message::Text(_)))));
}
