use std::{num::NonZeroUsize, time::Duration};

use paseo_daemon::relay_bridge::{
    ControlAction, ControlHealth, ControlMessage, ControlState, ReconnectBackoff, RelayConfig,
    RequestPriority, priority_channel,
};
use serde_json::{Value, json};
use tokio::time::{Instant, timeout};

fn n(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).unwrap()
}
fn parse(value: Value) -> ControlMessage {
    ControlMessage::parse(value.to_string().as_bytes(), 65536, 256).unwrap()
}
fn connected(id: &str) -> ControlMessage {
    parse(json!({"type":"connected","connectionId":id}))
}
fn opened(actions: Vec<ControlAction>) -> paseo_daemon::relay_bridge::SessionToken {
    match actions.into_iter().next().unwrap() {
        ControlAction::Open(token) => token,
        _ => panic!("expected open"),
    }
}

#[test]
fn persisted_config_is_scoped_and_public_endpoint_does_not_change_dial_target() {
    let config = RelayConfig::from_config_json(
        br#"{
        "version":1,"daemon":{"listen":"127.0.0.1:0","relay":{
        "enabled":true,"endpoint":"relay.example.com:443","useTls":true,
        "publicEndpoint":"pd-fixture.example.com:8443","publicUseTls":true,
        "requireProtectedSecurity":true}},"providers":{}}
    "#,
    )
    .unwrap()
    .resolve()
    .unwrap();
    assert!(
        config.enabled
            && config.use_tls
            && config.public_use_tls
            && config.require_protected_security
    );
    assert_eq!(config.public_endpoint, "pd-fixture.example.com:8443");
    assert_eq!(
        config
            .websocket_url("fixture", Some("a b"))
            .unwrap()
            .as_str(),
        "wss://relay.example.com/ws?serverId=fixture&role=server&v=2&connectionId=a+b"
    );
}

#[test]
fn config_defaults_and_explicit_tls_match_documented_contract() {
    let defaults = RelayConfig::from_config_json(b"{}")
        .unwrap()
        .resolve()
        .unwrap();
    assert!(!defaults.enabled);
    assert!(defaults.use_tls);
    let custom = RelayConfig {
        endpoint: Some("localhost:443".into()),
        ..RelayConfig::default()
    }
    .resolve()
    .unwrap();
    assert!(!custom.use_tls); // Node default depends on exact hosted endpoint.
    assert!(
        custom
            .websocket_url("fixture", None)
            .unwrap()
            .as_str()
            .starts_with("ws:")
    );
}

#[test]
fn invalid_endpoints_never_change_authority_or_echo_input() {
    for endpoint in [
        "",
        "localhost",
        "https://host:443",
        "a@host:443",
        "host/path:443",
        "host?x:443",
        "host#x:443",
        "host:0",
        "host:65536",
        "host:-1",
        "host:443/a",
        "::1:443",
        "[::1]:",
        "ho st:443",
        "host\\evil:443",
        "host%40evil:443",
    ] {
        let error = RelayConfig {
            endpoint: Some(endpoint.into()),
            ..RelayConfig::default()
        }
        .resolve()
        .unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with("invalid relay configuration:")
        );
    }
    let error =
        RelayConfig::from_config_json(br#"{"daemon":{"relay":{"enabled":"fixture-secret"}}}"#)
            .unwrap_err();
    assert!(!error.to_string().contains("fixture-secret"));
    let config = RelayConfig::default().resolve().unwrap();
    assert!(config.websocket_url(" ", None).is_err());
    assert!(config.websocket_url("fixture", Some("")).is_err());
}

#[test]
fn controls_match_offline_fixture_including_sync_whitespace() {
    let fixture: Value =
        serde_json::from_str(include_str!("../fixtures/relay-bridge/contracts.json")).unwrap();
    for case in fixture["control_cases"].as_array().unwrap() {
        let actual = ControlMessage::parse(case["raw"].as_str().unwrap().as_bytes(), 65536, 256);
        assert_eq!(
            serde_json::to_value(actual).unwrap(),
            case["expected"],
            "{}",
            case["name"]
        );
    }
}

#[test]
fn control_limits_reject_oversized_frames_and_lists() {
    let raw = br#"{"type":"sync","connectionIds":["a","b"]}"#;
    assert!(ControlMessage::parse(raw, raw.len() - 1, 2).is_none());
    assert!(ControlMessage::parse(raw, raw.len(), 1).is_none());
    let long_id = "x".repeat(1025);
    assert!(
        ControlMessage::parse(
            json!({"type":"connected","connectionId":long_id})
                .to_string()
                .as_bytes(),
            65536,
            256
        )
        .is_none()
    );
}

#[test]
fn additive_sync_deduplicates_and_respects_admission_limit() {
    let mut state = ControlState::new(n(2));
    let actions = state.apply(parse(
        json!({"type":"sync","connectionIds":["a","a","b","c"]}),
    ));
    assert_eq!(actions.len(), 2);
    assert_eq!(state.active_sessions(), 2);
    assert!(
        state
            .apply(parse(json!({"type":"sync","connectionIds":[]})))
            .is_empty()
    );
    assert_eq!(state.active_sessions(), 2); // sync does not prune absent clients.
    assert!(state.apply(connected("a")).is_empty());
    assert_eq!(
        state
            .apply(parse(json!({"type":"disconnected","connectionId":"a"})))
            .len(),
        1
    );
    assert_eq!(state.apply(connected("c")).len(), 1);
}

#[test]
fn late_completion_and_control_reset_cannot_delete_new_generation() {
    let mut state = ControlState::new(n(2));
    let old = opened(state.apply(connected("a")));
    assert_eq!(old.external_session_key(), "session:a");
    assert_eq!(state.reset(), vec![ControlAction::Close(old.clone())]);
    let new = opened(state.apply(connected("a")));
    assert!(new.generation > old.generation);
    state.complete(&old);
    assert_eq!(state.active_sessions(), 1);
    state.complete(&new);
    assert_eq!(state.active_sessions(), 0);
}

#[test]
fn exponential_retry_jitter_caps_resets_and_does_not_overflow() {
    let mut retry = ReconnectBackoff::new(Duration::from_secs(1), Duration::from_secs(30), 7);
    for (i, window) in [1, 2, 4, 8, 16, 30].into_iter().enumerate() {
        let delay = retry.next_delay();
        assert!((Duration::from_secs(window) / 2..=Duration::from_secs(window)).contains(&delay));
        assert_eq!(retry.attempt(), i as u32 + 1);
    }
    for _ in 0..10_000 {
        let delay = retry.next_delay();
        assert!((Duration::from_secs(15)..=Duration::from_secs(30)).contains(&delay));
    }
    retry.reset();
    assert!(retry.next_delay() <= Duration::from_secs(1));
    let a = ReconnectBackoff::new(Duration::from_secs(1), Duration::from_secs(30), 1).next_delay();
    let b = ReconnectBackoff::new(Duration::from_secs(1), Duration::from_secs(30), 2).next_delay();
    assert_ne!(a, b);
}

#[test]
fn tiny_retry_windows_still_reach_cap_after_32_attempts() {
    let mut retry = ReconnectBackoff::new(Duration::from_nanos(1), Duration::from_secs(30), 1);
    for _ in 0..35 {
        retry.next_delay();
    }
    assert!(retry.next_delay() >= Duration::from_secs(15));
}

#[tokio::test(start_paused = true)]
async fn protocol_pongs_do_not_bypass_control_ready_deadline() {
    let start = Instant::now();
    let mut health = ControlHealth::new(start, Duration::from_secs(8), Duration::from_secs(30));
    tokio::time::advance(Duration::from_secs(7)).await;
    health.observe_transport(Instant::now());
    assert!(!health.is_ready());
    assert!(!health.expired(Instant::now()));
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(health.expired(Instant::now()));
}

#[tokio::test(start_paused = true)]
async fn valid_control_resets_ready_once_and_liveness_uses_monotonic_time() {
    let start = Instant::now();
    let mut health = ControlHealth::new(start, Duration::from_secs(8), Duration::from_secs(30));
    assert!(health.observe_control(start));
    assert!(!health.observe_control(start));
    tokio::time::advance(Duration::from_secs(30)).await;
    assert!(!health.expired(Instant::now()));
    health.observe_transport(Instant::now());
    tokio::time::advance(Duration::from_secs(30) + Duration::from_nanos(1)).await;
    assert!(health.expired(Instant::now()));
}

#[tokio::test]
async fn remote_queue_bypasses_saturated_local_admission_and_preserves_fifo() {
    let (tx, mut rx) = priority_channel(n(2), n(1), n(8));
    tx.try_send(RequestPriority::Local, "local").unwrap();
    assert!(
        tx.try_send(RequestPriority::Local, "blocked-local")
            .is_err()
    );
    tx.try_send(RequestPriority::RemoteInteractive, "remote-1")
        .unwrap();
    tx.try_send(RequestPriority::RemoteInteractive, "remote-2")
        .unwrap();
    assert_eq!(
        rx.recv().await,
        Some((RequestPriority::RemoteInteractive, "remote-1"))
    );
    assert_eq!(
        rx.recv().await,
        Some((RequestPriority::RemoteInteractive, "remote-2"))
    );
    assert_eq!(rx.recv().await, Some((RequestPriority::Local, "local")));
    drop(tx);
    assert_eq!(rx.recv().await, None);
}

#[tokio::test]
async fn sustained_remote_traffic_gives_local_one_turn_per_burst() {
    let (tx, mut rx) = priority_channel(n(24), n(3), n(8));
    for i in 0..24 {
        tx.try_send(RequestPriority::RemoteInteractive, i).unwrap();
    }
    for i in 0..3 {
        tx.try_send(RequestPriority::Local, i).unwrap();
    }
    drop(tx);
    for local in 0..3 {
        for offset in 0..8 {
            assert_eq!(
                rx.recv().await,
                Some((RequestPriority::RemoteInteractive, local * 8 + offset))
            );
        }
        assert_eq!(rx.recv().await, Some((RequestPriority::Local, local)));
    }
    assert_eq!(rx.recv().await, None);
}

#[tokio::test(start_paused = true)]
async fn cancelled_receive_does_not_consume_the_next_message() {
    let (tx, mut rx) = priority_channel(n(1), n(1), n(8));
    assert!(timeout(Duration::from_millis(1), rx.recv()).await.is_err());
    tx.send(RequestPriority::RemoteInteractive, 42)
        .await
        .unwrap();
    assert_eq!(
        rx.recv().await,
        Some((RequestPriority::RemoteInteractive, 42))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_workload_delivers_every_item_with_bounded_queues() {
    let fixture: Value =
        serde_json::from_str(include_str!("../fixtures/relay-bridge/contracts.json")).unwrap();
    let workload = &fixture["workload"];
    let count = workload["remote_requests"].as_u64().unwrap() as usize;
    let capacity = workload["queue_capacity"].as_u64().unwrap() as usize;
    let (tx, mut rx) = priority_channel(n(capacity), n(capacity), n(8));
    let remote_tx = tx.clone();
    let remote = tokio::spawn(async move {
        for i in 0..count {
            remote_tx
                .send(RequestPriority::RemoteInteractive, i)
                .await
                .unwrap();
        }
    });
    let local = tokio::spawn(async move {
        for i in 0..count {
            tx.send(RequestPriority::Local, i).await.unwrap();
        }
    });
    let mut next_remote = 0;
    let mut next_local = 0;
    while let Some((priority, value)) = timeout(Duration::from_secs(5), rx.recv()).await.unwrap() {
        let next = if priority == RequestPriority::RemoteInteractive {
            &mut next_remote
        } else {
            &mut next_local
        };
        assert_eq!(value, *next);
        *next += 1;
    }
    remote.await.unwrap();
    local.await.unwrap();
    assert_eq!((next_remote, next_local), (count, count));
}
