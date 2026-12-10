//! Short, reproducible loopback transport benchmark using a fixture dispatcher.
//! Two response frames model status followed by output; no Provider or storage.
//! Both server and clients share this process. This is not the production SLO.
//! Optional first argument selects a JSON workload file; defaults to 50 clients.
use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::LocalCredential,
    transport::{LocalServer, LocalSession, LocalTransportConfig},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{num::NonZeroUsize, sync::Arc, time::Instant};
use tokio::{
    net::TcpStream,
    sync::{Barrier, oneshot},
    task::JoinSet,
    time::{Duration, timeout},
};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

#[derive(Deserialize)]
struct Workload {
    clients: usize,
    rounds_per_client: usize,
    payload_bytes: usize,
    timeout_seconds: u64,
}

async fn send(socket: &mut WebSocketStream<TcpStream>, message: Value) {
    socket
        .send(Message::text(message.to_string()))
        .await
        .unwrap();
}

async fn receive(socket: &mut WebSocketStream<TcpStream>) -> Value {
    let frame = socket.next().await.unwrap().unwrap();
    serde_json::from_str(frame.to_text().unwrap()).unwrap()
}

async fn echo(mut session: LocalSession) {
    while let Some(request) = session.inbound.recv().await {
        assert_eq!(request["type"], "fixture.request");
        let seq = &request["seq"];
        // Separate frames deliberately exercise the small-frame Nagle/ACK case.
        for message in [
            json!({"type":"fixture.ack","seq":seq}),
            json!({"type":"fixture.echo","seq":seq,"text":request["text"]}),
        ] {
            if session.outbound.send(message).await.is_err() {
                return;
            }
        }
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let mut args = std::env::args().skip(1);
    let input = match args.next() {
        Some(path) => tokio::fs::read_to_string(path).await.unwrap(),
        None => include_str!("../fixtures/transport-workload.json").to_owned(),
    };
    assert!(
        args.next().is_none(),
        "expected at most one workload file path"
    );
    let workload: Workload = serde_json::from_str(&input).unwrap();
    let result = timeout(Duration::from_secs(workload.timeout_seconds), run(workload))
        .await
        .expect("transport benchmark exceeded its bounded duration");
    println!("{}", serde_json::to_string_pretty(&result).unwrap());
}

async fn run(workload: Workload) -> Value {
    assert!(workload.clients > 0 && workload.rounds_per_client > 0);
    let home = tempfile::tempdir().unwrap();
    // Synthetic fixture credential, isolated from the real daemon's home.
    let token = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    tokio::fs::write(home.path().join("local-credential"), format!("{token}\n"))
        .await
        .unwrap();
    let mut server = LocalServer::bind(
        LocalTransportConfig {
            pending_sessions: NonZeroUsize::new(workload.clients).unwrap(),
            max_connections: NonZeroUsize::new(workload.clients).unwrap(),
            ..Default::default()
        },
        LocalCredential::load(home.path()).await.unwrap(),
    )
    .await
    .unwrap();
    let address = server.local_addr();
    let (stop_tx, mut stop_rx) = oneshot::channel();
    let dispatcher = tokio::spawn(async move {
        let mut tasks = JoinSet::new();
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                Some(result) = tasks.join_next(), if !tasks.is_empty() => { result.unwrap(); },
                session = server.accept() => {
                    let Some(session) = session else { break; };
                    tasks.spawn(echo(session));
                },
            }
        }
        server.shutdown().await.unwrap();
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
    });
    let barrier = Arc::new(Barrier::new(workload.clients + 1));
    let mut clients = JoinSet::new();
    for client in 0..workload.clients {
        let barrier = barrier.clone();
        let payload = "x".repeat(workload.payload_bytes);
        let rounds = workload.rounds_per_client;
        clients.spawn(async move {
            let stream = TcpStream::connect(address).await.unwrap();
            stream.set_nodelay(true).unwrap();
            let mut socket = client_async(format!("ws://{address}/ws"), stream)
                .await
                .unwrap()
                .0;
            send(&mut socket, json!({"type":"hello","clientId":format!("fixture-{client}"),"clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":token}})).await;
            send(&mut socket, json!({"type":"ping"})).await;
            assert_eq!(receive(&mut socket).await, json!({"type":"pong"}));
            barrier.wait().await;
            let mut latency_ns = Vec::with_capacity(rounds);
            for seq in 1..=rounds {
                let started = Instant::now();
                send(&mut socket, json!({"type":"session","message":{"type":"fixture.request","seq":seq,"text":payload}})).await;
                let ack = receive(&mut socket).await;
                assert_eq!(ack, json!({"type":"session","message":{"type":"fixture.ack","seq":seq}}));
                let response = receive(&mut socket).await;
                assert_eq!(response, json!({"type":"session","message":{"type":"fixture.echo","seq":seq,"text":payload}}));
                latency_ns.push(started.elapsed().as_nanos() as u64);
            }
            socket.close(None).await.unwrap();
            latency_ns
        });
    }
    // Start after all clients have authenticated. Include socket shutdown/join
    // in elapsed throughput, but not in the per-request latency samples.
    barrier.wait().await;
    let started = Instant::now();
    let mut latencies = Vec::with_capacity(workload.clients * workload.rounds_per_client);
    while let Some(result) = clients.join_next().await {
        latencies.extend(result.unwrap());
    }
    let elapsed = started.elapsed();
    stop_tx.send(()).unwrap();
    dispatcher.await.unwrap();
    latencies.sort_unstable();
    let requests = workload.clients * workload.rounds_per_client;
    assert_eq!(latencies.len(), requests);
    let percentile_ms = |percent: usize| {
        latencies[(latencies.len() * percent).div_ceil(100).saturating_sub(1)] as f64 / 1_000_000.0
    };
    json!({
        "scope":"short loopback fixture only; clients and server share four workers; no Provider/storage/Node baseline or daemon RSS measurement",
        "profile":if cfg!(debug_assertions) {"debug"} else {"release"},
        "runtime_workers":4,
        "clients":workload.clients,
        "rounds_per_client":workload.rounds_per_client,
        "payload_bytes":workload.payload_bytes,
        "requests":requests,
        "response_frames":requests * 2,
        "lost_or_reordered_frames":0,
        "elapsed_ms":elapsed.as_secs_f64() * 1000.0,
        "requests_per_second":requests as f64 / elapsed.as_secs_f64(),
        "round_trip_p50_ms":percentile_ms(50),
        "round_trip_p99_ms":percentile_ms(99),
        "round_trip_max_ms":*latencies.last().unwrap() as f64 / 1_000_000.0,
    })
}
