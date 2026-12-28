use super::*;
use crate::relay_bridge::RelayConfig;
use tokio::net::TcpListener;

#[test]
fn relay_limits_reject_each_excess_before_starting_a_supervisor() {
    let valid = RelayLimits {
        max_sessions: 4096usize.try_into().unwrap(),
        max_control_ids: 4096usize.try_into().unwrap(),
        max_wire_bytes: (16usize * 1024 * 1024).try_into().unwrap(),
        connect_timeout: Duration::from_secs(86400),
        ..Default::default()
    };
    valid.validate().unwrap();
    for limits in [
        RelayLimits {
            max_sessions: 4097usize.try_into().unwrap(),
            ..valid.clone()
        },
        RelayLimits {
            max_control_ids: 4097usize.try_into().unwrap(),
            ..valid.clone()
        },
        RelayLimits {
            max_wire_bytes: (16usize * 1024 * 1024 + 1).try_into().unwrap(),
            ..valid.clone()
        },
        RelayLimits {
            reconnect_initial: valid.reconnect_max + Duration::from_millis(1),
            ..valid.clone()
        },
        RelayLimits {
            ping_interval: valid.stale_timeout,
            ..valid.clone()
        },
        RelayLimits {
            handshake_timeout: Duration::ZERO,
            ..valid.clone()
        },
        RelayLimits {
            data_connect_timeout: Duration::from_secs(86401),
            ..valid.clone()
        },
    ] {
        assert!(matches!(
            limits.validate(),
            Err(BridgeError::Config("invalid relay limits"))
        ));
    }
}

struct NoSessions;
impl RelayDataHandler for NoSessions {
    async fn serve(&self, _: RelaySessionContext, _: RelayWebSocket) {
        panic!("no data sessions requested")
    }
}

fn local_config(listener: &TcpListener) -> ResolvedRelayConfig {
    RelayConfig {
        enabled: Some(true),
        endpoint: Some(listener.local_addr().unwrap().to_string()),
        use_tls: Some(false),
        ..RelayConfig::default()
    }
    .resolve()
    .unwrap()
}

#[tokio::test]
async fn failed_upgrade_enters_backoff_and_stop_does_not_wait_or_redial() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let limits = RelayLimits {
        reconnect_initial: Duration::from_secs(30),
        ..Default::default()
    };
    let bridge = RelayBridge::start(local_config(&listener), "local".into(), limits, NoSessions)
        .unwrap()
        .unwrap();
    let mut status = bridge.status();
    let (socket, _) = timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    drop(socket);
    let failed = *timeout(
        Duration::from_secs(5),
        status.wait_for(|s| s.phase == BridgePhase::Backoff),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!((failed.reconnect_attempt, failed.active_sessions), (1, 0));
    timeout(Duration::from_secs(2), bridge.stop())
        .await
        .unwrap()
        .unwrap();
    let stopped = *status.borrow_and_update();
    assert_eq!(stopped.phase, BridgePhase::Stopped);
    assert_eq!((stopped.reconnect_attempt, stopped.active_sessions), (1, 0));
    assert!(status.changed().await.is_err());
    // The supervisor has been joined and the sole status sender dropped.
    assert!(
        timeout(Duration::from_millis(20), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn immediate_stop_closes_the_status_channel_before_the_first_dial() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bridge = RelayBridge::start(
        local_config(&listener),
        "local".into(),
        RelayLimits::default(),
        NoSessions,
    )
    .unwrap()
    .unwrap();
    let mut status = bridge.status();
    // The current-thread runtime cannot poll the spawned supervisor yet.
    bridge.stop().await.unwrap();
    assert_eq!(status.borrow_and_update().phase, BridgePhase::Stopped);
    assert_eq!(status.borrow().reconnect_attempt, 0);
    assert!(status.changed().await.is_err());
    assert!(
        timeout(Duration::from_millis(20), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn only_a_valid_control_message_resets_consecutive_upgrade_failures() {
    timeout(Duration::from_secs(12), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let limits = RelayLimits {
            reconnect_initial: Duration::from_millis(200),
            reconnect_max: Duration::from_millis(400),
            ..Default::default()
        };
        let bridge =
            RelayBridge::start(local_config(&listener), "retry".into(), limits, NoSessions)
                .unwrap()
                .unwrap();
        let mut status = bridge.status();
        for attempt in 1..=2 {
            drop(listener.accept().await.unwrap());
            let failed = *status
                .wait_for(|s| s.phase == BridgePhase::Backoff)
                .await
                .unwrap();
            assert_eq!(
                (failed.reconnect_attempt, failed.active_sessions),
                (attempt, 0)
            );
        }
        let (stream, _) = listener.accept().await.unwrap();
        let mut control = tokio_tungstenite::accept_async(stream).await.unwrap();
        assert!(matches!(control.next().await, Some(Ok(Message::Ping(_)))));
        control
            .send(Message::Binary(b"invalid".to_vec().into()))
            .await
            .unwrap();
        control
            .send(Message::Ping(b"barrier".to_vec().into()))
            .await
            .unwrap();
        // The WebSocket Pong fences the invalid frame, but is not a control ACK.
        let Some(Ok(Message::Pong(payload))) = control.next().await else {
            panic!("missing transport pong")
        };
        assert_eq!(payload.as_ref(), b"barrier");
        let transport = *status.borrow_and_update();
        assert_eq!(transport.phase, BridgePhase::AwaitingReady);
        assert_eq!(transport.reconnect_attempt, 2);
        let ping = serde_json::json!({"type":"ping"}).to_string().into_bytes();
        control.send(Message::Binary(ping.into())).await.unwrap();
        let Some(Ok(Message::Text(pong))) = control.next().await else {
            panic!("missing control pong")
        };
        let reply: serde_json::Value = serde_json::from_str(pong.as_str()).unwrap();
        assert_eq!(reply["type"], "pong");
        assert!(reply["ts"].as_u64().unwrap() > 0);
        let ready = *status
            .wait_for(|s| s.phase == BridgePhase::Ready)
            .await
            .unwrap();
        assert_eq!((ready.reconnect_attempt, ready.active_sessions), (0, 0));
        control.close(None).await.unwrap();
        let failed = *status
            .wait_for(|s| s.phase == BridgePhase::Backoff)
            .await
            .unwrap();
        assert_eq!((failed.reconnect_attempt, failed.active_sessions), (1, 0));
        bridge.stop().await.unwrap();
        assert_eq!(status.borrow_and_update().phase, BridgePhase::Stopped);
        assert!(status.changed().await.is_err());
    })
    .await
    .expect("relay failed to recover or stop");
}

#[path = "relay_data_drain_tests.rs"]
mod relay_data_drain_tests;

#[tokio::test]
async fn invalid_authorities_and_oversized_identities_do_not_start_a_dial() {
    for endpoint in [":443", "[::1:443", "localhost:000001"] {
        let config = RelayConfig {
            enabled: Some(true),
            endpoint: Some(endpoint.to_owned()),
            use_tls: Some(false),
            ..Default::default()
        };
        assert!(matches!(
            config.resolve(),
            Err(BridgeError::Config("invalid relay host:port"))
        ));
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = local_config(&listener);
    let long = "a".repeat(1025);
    assert!(matches!(
        config.websocket_url(&long, None),
        Err(BridgeError::Config("invalid server identity"))
    ));
    assert!(matches!(
        config.websocket_url("server", Some(&long)),
        Err(BridgeError::Config("invalid relay connection identity"))
    ));
    assert!(
        config
            .websocket_url(&long[..1024], Some(&long[..1024]))
            .is_ok()
    );
}
