use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

// Exercise AdmissionState's generic stream path without exhausting host sockets.
#[tokio::test(start_paused = true)]
async fn health_reserve_is_bounded_and_a_stalled_header_releases_its_slot_at_timeout() {
    let (sessions, mut rx) = mpsc::channel(1);
    let (_stop, shutdown) = watch::channel(false);
    let metrics = Arc::new(RuntimeMetrics::default());
    let credential = LocalCredential::from_token(&"A".repeat(43)).unwrap();
    let state = AdmissionState {
        permits: Arc::new(Semaphore::new(1)),
        health_reserve: Arc::new(Semaphore::new(1)),
        config: Arc::new(LocalTransportConfig {
            handshake_timeout: Duration::from_secs(5),
            ..Default::default()
        }),
        credential: Arc::new(ConnectionAdmission {
            policy: Arc::new(SessionAdmission::LocalCredential(credential.clone())),
            ingress: None,
            health_credential: Some(credential),
        }),
        sessions,
        shutdown,
        socket_identity: None,
        metrics: Some(metrics.clone()),
        gate: AcceptGate::new(),
    };
    let busy = state.permits.acquire().await.unwrap();
    let mut tasks = JoinSet::new();
    let admit = |tasks: &mut JoinSet<()>| {
        let (client, stream) = tokio::io::duplex(4096);
        state.spawn(
            tasks,
            stream,
            crate::connected_clients::PeerIdentity {
                transport: "local_ipc",
                ip: None,
                user_agent: None,
            },
        );
        client
    };
    let mut stalled = admit(&mut tasks);
    stalled
        .write_all(b"GET /health HTTP/1.1\r\n")
        .await
        .unwrap();
    tokio::task::yield_now().await;
    assert_eq!(metrics.health_response().1.active_connections, 1);
    let mut rejected = admit(&mut tasks);
    assert_eq!(rejected.read(&mut [0; 1]).await.unwrap(), 0);
    assert_eq!(tasks.len(), 1);
    tokio::time::advance(Duration::from_millis(999)).await;
    assert!(tasks.try_join_next().is_none());
    assert_eq!(state.health_reserve.available_permits(), 0);
    tokio::time::advance(Duration::from_millis(2)).await;
    tasks.join_next().await.unwrap().unwrap();
    assert_eq!(stalled.read(&mut [0; 1]).await.unwrap(), 0);
    assert_eq!(state.health_reserve.available_permits(), 1);
    let mut retry = admit(&mut tasks);
    retry
        .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut reply = String::new();
    retry.read_to_string(&mut reply).await.unwrap();
    assert!(reply.starts_with("HTTP/1.1 401 Unauthorized\r\n"));
    assert!(reply.ends_with(r#"{"error":"unauthorized"}"#));
    tasks.join_next().await.unwrap().unwrap();
    assert_eq!(metrics.health_response().1.active_connections, 0);
    assert_eq!(state.health_reserve.available_permits(), 1);
    assert!(rx.try_recv().is_err());
    drop(busy);
    assert_eq!(state.permits.available_permits(), 1);
}
