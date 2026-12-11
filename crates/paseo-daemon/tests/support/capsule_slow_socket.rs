//! Socket that stops reading must be evicted without affecting another subscriber.
use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    lifecycle::metrics::RuntimeMetrics,
    server::{SessionServer, SessionServerConfig},
};
use serde_json::{Value, json};
use std::{os::fd::AsRawFd, sync::Arc, time::Duration};
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};
type Socket = WebSocketStream<TcpStream>;
const AGENT: &str = "00000000-0000-4000-8000-000000000123";
const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
async fn recv(socket: &mut Socket) -> Value {
    let frame = timeout(Duration::from_secs(15), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(frame.to_text().unwrap()).unwrap()
}
async fn subscribed(address: std::net::SocketAddr, slow: bool) -> Socket {
    let stream = TcpStream::connect(address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    if slow {
        let size: libc::c_int = 4096;
        // SAFETY: a live TCP fd and correctly sized socket option value.
        assert_eq!(
            unsafe {
                libc::setsockopt(
                    stream.as_raw_fd(),
                    libc::SOL_SOCKET,
                    libc::SO_RCVBUF,
                    (&size as *const libc::c_int).cast(),
                    std::mem::size_of_val(&size) as libc::socklen_t,
                )
            },
            0
        );
    }
    let mut socket = client_async(format!("ws://{address}"), stream)
        .await
        .unwrap()
        .0;
    socket.send(Message::text(json!({"type":"hello","clientId":"slow-c2","clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":TOKEN}}).to_string())).await.unwrap();
    assert_eq!(recv(&mut socket).await["message"]["type"], "status");
    socket.send(Message::text(json!({"type":"session","message":{"type":"agent.timeline.set_subscription.request","requestId":"sub","agentIds":[AGENT]}}).to_string())).await.unwrap();
    assert_eq!(
        recv(&mut socket).await["message"]["type"],
        "agent.timeline.set_subscription.response"
    );
    socket
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stopped_socket_is_isolated_and_healthy_delivery_stays_contiguous() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let created = dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":AGENT,"config":{"provider":"pi","cwd":cwd.path()}})).await;
    assert_eq!(created["type"], "agent.create.response");
    let mut config = SessionServerConfig::default();
    config.transport.write_timeout = Duration::from_millis(100);
    let metrics = Arc::new(RuntimeMetrics::default());
    let server = SessionServer::bind_with_metrics(
        config,
        dispatcher.clone(),
        LocalCredential::from_token(TOKEN).unwrap(),
        Some(metrics.clone()),
    )
    .await
    .unwrap();
    let slow = subscribed(server.local_addr(), true).await;
    let mut healthy = subscribed(server.local_addr(), false).await;
    let snapshot = metrics.health_response().1;
    assert_eq!(snapshot.active_connections, 2);
    assert_eq!(snapshot.active_sessions, 2);
    let healthy = tokio::spawn(async move {
        for seq in 1..=420 {
            let frame = recv(&mut healthy).await;
            assert_eq!(frame["message"]["type"], "agent_stream");
            assert_eq!(frame["message"]["payload"]["seq"], seq);
        }
        healthy
            .send(Message::text("{\"type\":\"ping\"}"))
            .await
            .unwrap();
        assert_eq!(recv(&mut healthy).await, json!({"type":"pong"}));
        healthy
    });
    let text = "🦀中\"null\\".repeat(1500);
    for n in 1..=420 {
        let response = dispatcher.dispatch(json!({"type":"agent.timeline.append.request","requestId":format!("row-{n}"),"agentId":AGENT,"item":{"type":"plugin","id":format!("row-{n}"),"kind":"c2","version":1,"data":{"text":text}}})).await;
        assert_eq!(response["payload"]["seq"], n, "{response}");
    }
    let mut healthy = timeout(Duration::from_secs(20), healthy)
        .await
        .unwrap()
        .unwrap();
    // Do not drain the slow socket: its tiny receive window may take minutes
    // to expose EOF for bytes the kernel accepted before server-side eviction.
    // Observe both server guards instead, while keeping the healthy peer open.
    timeout(Duration::from_secs(5), async {
        loop {
            let snapshot = metrics.health_response().1;
            if snapshot.active_connections == 1 && snapshot.active_sessions == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("stopped peer must release its server connection and session");
    healthy
        .send(Message::text("{\"type\":\"ping\"}"))
        .await
        .unwrap();
    assert_eq!(recv(&mut healthy).await, json!({"type":"pong"}));
    drop((slow, healthy));
    server.shutdown().await.unwrap();
    let snapshot = metrics.health_response().1;
    assert_eq!(snapshot.active_connections, 0);
    assert_eq!(snapshot.active_sessions, 0);
}
