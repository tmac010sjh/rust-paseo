use super::*;
use crate::{
    session_context::SessionContext,
    transport::{SessionFrame, SessionOutput},
};
use serde_json::json;

#[tokio::test]
async fn duplicate_bind_rolls_back_only_the_new_listener_and_shutdown_can_be_rejoined() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(home.path().join("config.json"), br#"{"daemon":{}}"#).unwrap();
    assert!(
        RelaySessionConfig::load(&paseo_storage::HomeStorage::new(home.path()))
            .await
            .unwrap()
            .is_none()
    );
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let credential = LocalCredential::from_token(&"A".repeat(43)).unwrap();
    let invalid = SessionServerConfig {
        shutdown_timeout: Duration::ZERO,
        ..Default::default()
    };
    let Err(error) = SessionServer::bind(invalid, d.clone(), credential.clone()).await else {
        panic!("zero shutdown deadline accepted")
    };
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    assert_eq!(error.to_string(), "shutdown timeout must be positive");
    let mut first = SessionServer::bind(Default::default(), d.clone(), credential.clone())
        .await
        .unwrap();
    let address = first.local_addr();
    let socket = home.path().join("second.sock");
    let mut second = SessionServerConfig::default();
    second.transport.unix_socket = Some(socket.clone());
    let Err(error) = SessionServer::bind(second, d.clone(), credential).await else {
        panic!("dispatcher rebound")
    };
    assert_eq!(
        error.to_string(),
        "dispatcher already bound to a session server"
    );
    assert!(!socket.exists());
    let connection = tokio::net::TcpStream::connect(address).await.unwrap();
    first.request_shutdown();
    timeout(Duration::from_secs(5), first.wait())
        .await
        .unwrap()
        .unwrap();
    first.shutdown().await.unwrap();
    drop(connection);
    drop(tokio::net::TcpListener::bind(address).await.unwrap());
    d.shutdown().await;
}

#[tokio::test]
async fn full_ordered_reply_channel_stops_dispatch_and_discards_later_mutations() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let (out, mut rx) = SessionOutput::channel(1);
    out.try_send(json!({"type":"existing"})).unwrap();
    let ctx = SessionContext::new(out, false);
    let metrics = Arc::new(RuntimeMetrics::default());
    let (tx, input) = mpsc::channel(2);
    for message in [
        json!({"type":"ping","requestId":"full"}),
        json!({"type":"agent.create.request","requestId":"skipped",
            "config":{"provider":"pi","cwd":home.path()}}),
    ] {
        assert!(
            tx.try_send(OrderedRequest::new(message, Some(&metrics)))
                .is_ok()
        );
    }
    assert_eq!(metrics.diagnostics_response().1.runtime.queue_depth, 2);
    serve_ordered_requests(
        input,
        d.clone(),
        ctx.clone(),
        Duration::from_secs(5),
        Some(metrics.clone()),
    )
    .await;
    assert!(tx.is_closed());
    assert_eq!(metrics.diagnostics_response().1.runtime.queue_depth, 0);
    assert!(*ctx.stopping.borrow());
    assert_eq!(metrics.diagnostics_response().1.runtime.requests.count, 1);
    assert!(d.storage().agents.list_all().is_empty());
    let SessionFrame::Json(existing) = rx.try_recv().unwrap() else {
        panic!("unexpected frame")
    };
    assert_eq!(existing, json!({"type":"existing"}));
    assert!(matches!(
        rx.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    ctx.shutdown();
    d.shutdown().await;
}

#[tokio::test]
async fn closed_password_watch_does_not_signal_a_spurious_status_change() {
    use futures_util::FutureExt;
    let (tx, rx) = watch::channel(1);
    let mut changes = Some(rx);
    tx.send_replace(2);
    password_status_changed(&mut changes).await;
    drop(tx);
    assert!(
        password_status_changed(&mut changes)
            .now_or_never()
            .is_none()
    );
}

#[path = "session_pressure_tests.rs"]
mod session_pressure_tests;

#[path = "session_drain_tests.rs"]
mod session_drain_tests;
