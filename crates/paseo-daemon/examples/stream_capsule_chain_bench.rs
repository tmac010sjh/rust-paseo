//! Actual loopback Local + durable writer benchmark; temporary home, fixture plugin.
use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    server::{SessionServer, SessionServerConfig},
};
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use tokio::{net::TcpStream, task::JoinSet, time::timeout};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};
const AGENT: &str = "00000000-0000-4000-8000-000000000123";
const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
type Socket = WebSocketStream<TcpStream>;
async fn recv(socket: &mut Socket) -> Value {
    let frame = timeout(Duration::from_secs(20), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(frame.to_text().unwrap()).unwrap()
}
async fn connect(address: std::net::SocketAddr) -> Socket {
    let stream = TcpStream::connect(address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let mut socket = client_async(format!("ws://{address}"), stream)
        .await
        .unwrap()
        .0;
    socket.send(Message::text(json!({"type":"hello","clientId":"capsule-bench","clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":TOKEN}}).to_string())).await.unwrap();
    assert_eq!(recv(&mut socket).await["message"]["type"], "status");
    socket
}
fn p99(mut times: Vec<u64>) -> f64 {
    if times.is_empty() {
        return 0.0;
    }
    times.sort_unstable();
    times[(times.len() * 99).div_ceil(100) - 1] as f64 / 1000.0
}
#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let args: Vec<_> = std::env::args().collect();
    let readers: usize = args[1].parse().unwrap();
    let events: usize = args.get(2).map_or(800, |s| s.parse().unwrap());
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let created = dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":AGENT,"config":{"provider":"pi","cwd":cwd.path()}})).await;
    assert_eq!(created["type"], "agent.create.response");
    let server = SessionServer::bind(
        SessionServerConfig::default(),
        dispatcher.clone(),
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap();
    let mut control = connect(server.local_addr()).await;
    let mut sockets = Vec::new();
    for i in 0..readers {
        let mut socket = connect(server.local_addr()).await;
        socket.send(Message::text(json!({"type":"session","message":{"type":"agent.timeline.set_subscription.request","requestId":format!("subscribe-{i}"),"agentIds":[AGENT]}}).to_string())).await.unwrap();
        assert_eq!(
            recv(&mut socket).await["message"]["type"],
            "agent.timeline.set_subscription.response"
        );
        sockets.push(socket);
    }
    let started = Instant::now();
    let mut receivers = JoinSet::new();
    for mut socket in sockets {
        receivers.spawn(async move {
            let mut times = Vec::with_capacity(events);
            for seq in 1..=events {
                let event = recv(&mut socket).await;
                assert_eq!(event["message"]["payload"]["seq"], seq as u64);
                let origin = event["message"]["payload"]["event"]["item"]["data"]["start_ns"]
                    .as_u64()
                    .unwrap();
                times.push((started.elapsed().as_nanos() as u64).saturating_sub(origin));
            }
            times
        });
    }
    let mut publication = Vec::new();
    let mut controls = Vec::new();
    let text = "中🦀 null \\\"subscriptionId\\\":null".repeat(320);
    for n in 0..events {
        let tick = Instant::now();
        let response = dispatcher.dispatch(json!({"type":"agent.timeline.append.request","requestId":format!("row-{n}"),"agentId":AGENT,"item":{"type":"plugin","id":format!("row-{n}"),"kind":"c2","version":1,"data":{"start_ns":started.elapsed().as_nanos() as u64,"nested":{"subscriptionId":null,"text":text}}}})).await;
        assert_eq!(
            response["type"], "agent.timeline.append.response",
            "{response}"
        );
        publication.push(tick.elapsed().as_nanos() as u64);
        if n % 16 == 0 {
            let tick = Instant::now();
            control
                .send(Message::text("{\"type\":\"ping\"}"))
                .await
                .unwrap();
            assert_eq!(recv(&mut control).await, json!({"type":"pong"}));
            controls.push(tick.elapsed().as_nanos() as u64);
        }
    }
    let mut delivered = Vec::new();
    while let Some(result) = receivers.join_next().await {
        delivered.extend(result.unwrap());
    }
    let wall_ms = started.elapsed().as_secs_f64() * 1000.0;
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let hwm_kib: u64 = status
        .lines()
        .find(|line| line.starts_with("VmHWM:"))
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    // SAFETY: libc fills one correctly sized rusage.
    let cpu_ms = unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        assert_eq!(libc::getrusage(libc::RUSAGE_SELF, &mut usage), 0);
        (usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) as f64 * 1000.0
            + (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) as f64 / 1000.0
    };
    assert_eq!(delivered.len(), events * readers);
    println!(
        "{}",
        json!({"readers":readers,"events":events,"wall_ms":wall_ms,"cpu_ms":cpu_ms,"vmhwm_kib":hwm_kib,"publish_p99_us":p99(publication),"control_p99_us":p99(controls),"delivery_p99_us":p99(delivered),"writer_rejections":0,"delivered":events*readers,"scope":"real Local socket + durable writer; plugin fixture, no provider"})
    );
    drop(control);
    server.shutdown().await.unwrap();
}
