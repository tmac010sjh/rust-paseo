//! Real loopback WebSocket tests for the outbound/control prototype. The test
//! handler records task lifetimes only: it performs no E2EE and emits no app
//! messages. Full encrypted session tests require the pending relay dependency.
use std::{collections::HashMap, num::NonZeroUsize, time::Duration};

use futures_util::{SinkExt, StreamExt};
use paseo_daemon::relay_bridge::{
    BridgePhase, BridgeStatus, RelayBridge, RelayConfig, RelayDataHandler, RelayLimits,
    RelaySessionContext, RelayWebSocket, SessionToken,
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, watch},
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async,
    tungstenite::{
        Message,
        handshake::server::{Request, Response},
    },
};
use url::Url;

type MockSocket = WebSocketStream<TcpStream>;
const DEADLINE: Duration = Duration::from_secs(5);

struct RecordingHandler {
    started: mpsc::UnboundedSender<RelaySessionContext>,
    dropped: mpsc::UnboundedSender<SessionToken>,
}

struct DropNotice {
    token: SessionToken,
    dropped: mpsc::UnboundedSender<SessionToken>,
}
impl Drop for DropNotice {
    fn drop(&mut self) {
        let _ = self.dropped.send(self.token.clone());
    }
}
impl RelayDataHandler for RecordingHandler {
    async fn serve(&self, context: RelaySessionContext, socket: RelayWebSocket) {
        let _notice = DropNotice {
            token: context.token.clone(),
            dropped: self.dropped.clone(),
        };
        let _socket = socket;
        self.started.send(context).unwrap();
        std::future::pending::<()>().await;
    }
}

fn handler() -> (
    RecordingHandler,
    mpsc::UnboundedReceiver<RelaySessionContext>,
    mpsc::UnboundedReceiver<SessionToken>,
) {
    let (started, starts) = mpsc::unbounded_channel();
    let (dropped, drops) = mpsc::unbounded_channel();
    (RecordingHandler { started, dropped }, starts, drops)
}

fn config(listener: &TcpListener) -> paseo_daemon::relay_bridge::ResolvedRelayConfig {
    RelayConfig {
        enabled: Some(true),
        endpoint: Some(listener.local_addr().unwrap().to_string()),
        use_tls: Some(false),
        require_protected_security: Some(true),
        ..RelayConfig::default()
    }
    .resolve()
    .unwrap()
}

fn fast_limits() -> RelayLimits {
    RelayLimits {
        reconnect_initial: Duration::from_millis(10),
        reconnect_max: Duration::from_millis(20),
        ..RelayLimits::default()
    }
}

async fn accept(listener: &TcpListener) -> (Url, MockSocket) {
    let (stream, _) = timeout(DEADLINE, listener.accept()).await.unwrap().unwrap();
    let mut url = None;
    let socket = timeout(
        DEADLINE,
        accept_hdr_async(stream, |request: &Request, response: Response| {
            url = Some(Url::parse(&format!("ws://fixture.invalid{}", request.uri())).unwrap());
            Ok(response)
        }),
    )
    .await
    .unwrap()
    .unwrap();
    (url.unwrap(), socket)
}

async fn send(socket: &mut MockSocket, value: Value) {
    timeout(
        DEADLINE,
        socket.send(Message::Text(value.to_string().into())),
    )
    .await
    .unwrap()
    .unwrap();
}

async fn recv_json(socket: &mut MockSocket) -> Value {
    timeout(DEADLINE, async {
        loop {
            match socket.next().await.unwrap().unwrap() {
                Message::Text(text) => return serde_json::from_str(&text).unwrap(),
                Message::Ping(_) | Message::Pong(_) => {}
                _ => panic!("unexpected mock relay frame"),
            }
        }
    })
    .await
    .unwrap()
}

async fn phase(status: &mut watch::Receiver<BridgeStatus>, expected: BridgePhase, sessions: usize) {
    timeout(DEADLINE, async {
        loop {
            let snapshot = *status.borrow_and_update();
            if snapshot.phase == expected && snapshot.active_sessions == sessions {
                return;
            }
            status.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
}

#[test]
fn disabled_config_creates_no_runtime_and_invalid_limits_are_rejected_before_spawn() {
    let (handler, _, _) = handler();
    assert!(
        RelayBridge::start(
            RelayConfig::default().resolve().unwrap(),
            "fixture".into(),
            RelayLimits::default(),
            handler
        )
        .unwrap()
        .is_none()
    );
    let (handler, _, _) = self::handler();
    let config = RelayConfig {
        enabled: Some(true),
        ..RelayConfig::default()
    }
    .resolve()
    .unwrap();
    let limits = RelayLimits {
        ping_interval: Duration::ZERO,
        ..RelayLimits::default()
    };
    assert!(RelayBridge::start(config, "fixture".into(), limits, handler).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mock_relay_multiplexes_deduplicates_and_reclaims_generations_on_reconnect() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (handler, mut starts, mut drops) = handler();
    let bridge = RelayBridge::start(
        config(&listener),
        "fixture-server".into(),
        fast_limits(),
        handler,
    )
    .unwrap()
    .unwrap();
    let mut status = bridge.status();
    let (url, mut control) = accept(&listener).await;
    assert_eq!(
        url.query_pairs()
            .collect::<HashMap<_, _>>()
            .get("v")
            .unwrap(),
        "2"
    );
    assert!(!url.query_pairs().any(|(key, _)| key == "connectionId"));
    send(
        &mut control,
        json!({"type":"sync","connectionIds":["a","a","b"]}),
    )
    .await;
    let mut peers = HashMap::new();
    for _ in 0..2 {
        let (url, socket) = accept(&listener).await;
        let id = url
            .query_pairs()
            .find(|(key, _)| key == "connectionId")
            .unwrap()
            .1
            .into_owned();
        assert!(peers.insert(id, socket).is_none());
    }
    let mut tokens = HashMap::new();
    for _ in 0..2 {
        let context = timeout(DEADLINE, starts.recv()).await.unwrap().unwrap();
        assert!(context.require_protected_security);
        assert_eq!(context.handshake_timeout, Duration::from_secs(15));
        tokens.insert(context.token.connection_id.clone(), context.token);
    }
    phase(&mut status, BridgePhase::Ready, 2).await;
    send(&mut control, json!({"type":"connected","connectionId":"a"})).await;
    send(&mut control, json!({"type":"sync","connectionIds":[]})).await;
    send(&mut control, json!({"type":"ping"})).await;
    let pong = recv_json(&mut control).await;
    assert_eq!(pong["type"], "pong");
    assert!(pong["ts"].as_u64().unwrap() > 0);
    assert!(starts.try_recv().is_err());
    assert_eq!(status.borrow().active_sessions, 2);
    // An old aborted task completes after a replacement has already been
    // admitted. Its generation must not remove that replacement from routing.
    send(
        &mut control,
        json!({"type":"disconnected","connectionId":"a"}),
    )
    .await;
    send(&mut control, json!({"type":"connected","connectionId":"a"})).await;
    let (url, replacement_peer) = accept(&listener).await;
    assert!(
        url.query_pairs()
            .any(|(k, v)| k == "connectionId" && v == "a")
    );
    let replacement = timeout(DEADLINE, starts.recv())
        .await
        .unwrap()
        .unwrap()
        .token;
    assert!(replacement.generation > tokens["a"].generation);
    assert_eq!(
        timeout(DEADLINE, drops.recv()).await.unwrap().unwrap(),
        tokens["a"]
    );
    peers.insert("a".to_owned(), replacement_peer);
    phase(&mut status, BridgePhase::Ready, 2).await;
    timeout(DEADLINE, control.close(None))
        .await
        .unwrap()
        .unwrap();
    let mut reclaimed = Vec::new();
    for _ in 0..2 {
        reclaimed.push(timeout(DEADLINE, drops.recv()).await.unwrap().unwrap());
    }
    assert!(reclaimed.contains(&replacement) && reclaimed.contains(&tokens["b"]));
    let (_, mut next_control) = accept(&listener).await;
    send(
        &mut next_control,
        json!({"type":"sync","connectionIds":["a"]}),
    )
    .await;
    let (_, _next_peer) = accept(&listener).await;
    let next = timeout(DEADLINE, starts.recv())
        .await
        .unwrap()
        .unwrap()
        .token;
    assert!(next.generation > replacement.generation);
    phase(&mut status, BridgePhase::Ready, 1).await;
    timeout(DEADLINE, bridge.stop()).await.unwrap().unwrap();
    assert_eq!(
        timeout(DEADLINE, drops.recv()).await.unwrap().unwrap(),
        next
    );
    assert_eq!(status.borrow().phase, BridgePhase::Stopped);
    assert_eq!(status.borrow().active_sessions, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_pongs_alone_cannot_prevent_ready_timeout_reconnect() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (handler, mut starts, _) = handler();
    let limits = RelayLimits {
        ready_timeout: Duration::from_millis(150),
        ping_interval: Duration::from_millis(25),
        stale_timeout: Duration::from_secs(1),
        ..fast_limits()
    };
    let bridge = RelayBridge::start(config(&listener), "fixture".into(), limits, handler)
        .unwrap()
        .unwrap();
    let (_, mut control) = accept(&listener).await;
    let peer = tokio::spawn(async move {
        // Read protocol Pings and let tungstenite flush automatic Pongs, but
        // deliberately never send any JSON relay readiness message.
        while matches!(control.next().await, Some(Ok(Message::Ping(_)))) {}
    });
    let (_, _replacement) = accept(&listener).await;
    assert!(starts.try_recv().is_err());
    timeout(DEADLINE, bridge.stop()).await.unwrap().unwrap();
    timeout(DEADLINE, peer).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn half_open_ready_control_connection_reconnects_after_liveness_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (handler, _, _) = handler();
    let limits = RelayLimits {
        ready_timeout: Duration::from_secs(1),
        ping_interval: Duration::from_millis(25),
        stale_timeout: Duration::from_millis(150),
        ..fast_limits()
    };
    let bridge = RelayBridge::start(config(&listener), "fixture".into(), limits, handler)
        .unwrap()
        .unwrap();
    let mut status = bridge.status();
    let (_, mut silent_control) = accept(&listener).await;
    send(
        &mut silent_control,
        json!({"type":"sync","connectionIds":[]}),
    )
    .await;
    phase(&mut status, BridgePhase::Ready, 0).await;
    // Retain the socket without polling it: the peer is connected but no Pong
    // can be flushed. Reconnection must not depend on a TCP close notification.
    let (_, _replacement) = accept(&listener).await;
    timeout(DEADLINE, bridge.stop()).await.unwrap().unwrap();
    drop(silent_control);
}

#[tokio::test]
async fn stop_cancels_a_hung_websocket_upgrade_without_waiting_connect_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (handler, _, _) = handler();
    let bridge = RelayBridge::start(config(&listener), "fixture".into(), fast_limits(), handler)
        .unwrap()
        .unwrap();
    let (_raw_unupgraded_tcp, _) = timeout(DEADLINE, listener.accept()).await.unwrap().unwrap();
    timeout(Duration::from_secs(1), bridge.stop())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drop_aborts_data_tasks_and_max_sessions_bounds_pending_handshakes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (handler, mut starts, mut drops) = handler();
    let limits = RelayLimits {
        max_sessions: NonZeroUsize::new(1).unwrap(),
        ..fast_limits()
    };
    let bridge = RelayBridge::start(config(&listener), "fixture".into(), limits, handler)
        .unwrap()
        .unwrap();
    let (_, mut control) = accept(&listener).await;
    send(
        &mut control,
        json!({"type":"sync","connectionIds":["a","b","c"]}),
    )
    .await;
    let (url, _peer) = accept(&listener).await;
    assert!(
        url.query_pairs()
            .any(|(key, value)| key == "connectionId" && value == "a")
    );
    let context = timeout(DEADLINE, starts.recv()).await.unwrap().unwrap();
    send(&mut control, json!({"type":"ping"})).await;
    assert_eq!(recv_json(&mut control).await["type"], "pong");
    assert_eq!(bridge.status().borrow().active_sessions, 1);
    drop(bridge);
    assert_eq!(
        timeout(DEADLINE, drops.recv()).await.unwrap().unwrap(),
        context.token
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn immediate_replacement_at_one_session_limit_is_not_lost_while_old_task_reaps() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (handler, mut starts, mut drops) = handler();
    let limits = RelayLimits {
        max_sessions: NonZeroUsize::new(1).unwrap(),
        ..fast_limits()
    };
    let bridge = RelayBridge::start(config(&listener), "fixture".into(), limits, handler)
        .unwrap()
        .unwrap();
    let mut status = bridge.status();
    let (_, mut control) = accept(&listener).await;
    send(&mut control, json!({"type":"connected","connectionId":"a"})).await;
    let (_, mut peer) = accept(&listener).await;
    let mut token = timeout(DEADLINE, starts.recv())
        .await
        .unwrap()
        .unwrap()
        .token;
    for _ in 0..8 {
        send(
            &mut control,
            json!({"type":"disconnected","connectionId":"a"}),
        )
        .await;
        send(&mut control, json!({"type":"connected","connectionId":"a"})).await;
        let (_, next_peer) = accept(&listener).await;
        let next_token = timeout(DEADLINE, starts.recv())
            .await
            .unwrap()
            .unwrap()
            .token;
        assert!(next_token.generation > token.generation);
        assert_eq!(
            timeout(DEADLINE, drops.recv()).await.unwrap().unwrap(),
            token
        );
        peer = next_peer;
        token = next_token;
        phase(&mut status, BridgePhase::Ready, 1).await;
    }
    timeout(DEADLINE, bridge.stop()).await.unwrap().unwrap();
    assert_eq!(
        timeout(DEADLINE, drops.recv()).await.unwrap().unwrap(),
        token
    );
    // Read after stop also proves the final socket is no longer owned by a task.
    timeout(DEADLINE, async {
        while matches!(peer.next().await, Some(Ok(Message::Ping(_)))) {}
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn tls_outbound_failure_retries_tls_and_never_falls_back_to_plain_websocket() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (handler, mut starts, _) = handler();
    let config = RelayConfig {
        enabled: Some(true),
        endpoint: Some(listener.local_addr().unwrap().to_string()),
        use_tls: Some(true),
        ..RelayConfig::default()
    }
    .resolve()
    .unwrap();
    let bridge = RelayBridge::start(config, "fixture".into(), fast_limits(), handler)
        .unwrap()
        .unwrap();
    for _ in 0..2 {
        let (mut peer, _) = timeout(DEADLINE, listener.accept()).await.unwrap().unwrap();
        let mut prefix = [0; 3];
        timeout(DEADLINE, peer.read_exact(&mut prefix))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            prefix[0], 0x16,
            "expected a TLS handshake record, never HTTP GET"
        );
        assert_eq!(prefix[1], 0x03);
        peer.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n")
            .await
            .unwrap();
    }
    assert!(starts.try_recv().is_err());
    timeout(DEADLINE, bridge.stop()).await.unwrap().unwrap();
}

struct PanickingHandler(mpsc::UnboundedSender<()>);
impl RelayDataHandler for PanickingHandler {
    async fn serve(&self, _: RelaySessionContext, _: RelayWebSocket) {
        let _ = self.0.send(());
        panic!("isolated test data task failure");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn panicking_data_task_is_reaped_and_does_not_leak_its_admission_slot() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (tx, mut panics) = mpsc::unbounded_channel();
    let limits = RelayLimits {
        max_sessions: NonZeroUsize::new(1).unwrap(),
        ..fast_limits()
    };
    let bridge = RelayBridge::start(
        config(&listener),
        "fixture".into(),
        limits,
        PanickingHandler(tx),
    )
    .unwrap()
    .unwrap();
    let mut status = bridge.status();
    let (_, mut control) = accept(&listener).await;
    for id in ["a", "b"] {
        send(&mut control, json!({"type":"connected","connectionId":id})).await;
        let (_, _peer) = accept(&listener).await;
        timeout(DEADLINE, panics.recv()).await.unwrap().unwrap();
        phase(&mut status, BridgePhase::Ready, 0).await;
    }
    timeout(DEADLINE, bridge.stop()).await.unwrap().unwrap();
}
