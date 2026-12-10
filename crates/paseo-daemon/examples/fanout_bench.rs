//! Reproducible in-memory prototype benchmark. No sockets, disk, or providers.
//! This does not replace the full 50-client/5-minute workload from the core PRD.
use paseo_daemon::{
    manager::{AgentManager, NewAgent},
    timeline::TimelineLimits,
};
use serde::Deserialize;
use serde_json::json;
use std::{
    num::NonZeroUsize,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::Barrier, task::JoinSet, time::timeout};

#[derive(Deserialize)]
struct Workload {
    agents: usize,
    events_per_agent: usize,
    subscribers_per_agent: usize,
    payload_bytes: usize,
    shards: usize,
    history_entries: usize,
    broadcast_entries: usize,
}
fn n(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("positive workload limits")
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let workload: Workload =
        serde_json::from_str(include_str!("../fixtures/concurrency-workload.json")).unwrap();
    let manager = Arc::new(AgentManager::new(
        workload.shards,
        TimelineLimits {
            history_entries: n(workload.history_entries),
            broadcast_entries: n(workload.broadcast_entries),
            ..Default::default()
        },
    ));
    let barrier = Arc::new(Barrier::new(workload.agents + 1));
    let mut writers = JoinSet::new();
    let mut subscribers = JoinSet::new();
    for agent_index in 0..workload.agents {
        let id = format!("fixture-{agent_index}");
        manager
            .create(NewAgent {
                id: id.clone(),
                provider: "fixture".into(),
                cwd: "/isolated/fixture".into(),
                workspace_id: None,
                title: None,
            })
            .await
            .unwrap();
        for _ in 0..workload.subscribers_per_agent {
            let mut subscription = manager.subscribe(&id, None).await.unwrap();
            let count = workload.events_per_agent;
            subscribers.spawn(async move {
                for seq in 1..=count {
                    assert_eq!(subscription.recv().await.unwrap().seq, seq as u64);
                }
                count
            });
        }
        let (manager, barrier) = (manager.clone(), barrier.clone());
        let payload = json!({"type":"fixture.event","text":"x".repeat(workload.payload_bytes)});
        let count = workload.events_per_agent;
        writers.spawn(async move {
            let mut latency_ns = Vec::with_capacity(count);
            barrier.wait().await;
            for _ in 0..count {
                let payload = payload.clone();
                let started = Instant::now();
                manager.append(&id, None, payload).await.unwrap();
                latency_ns.push(started.elapsed().as_nanos() as u64);
            }
            latency_ns
        });
    }
    let started = Instant::now();
    barrier.wait().await;
    let (mut latencies, delivered) = timeout(Duration::from_secs(30), async {
        let mut latencies = Vec::new();
        while let Some(result) = writers.join_next().await {
            latencies.extend(result.unwrap());
        }
        let mut delivered = 0;
        while let Some(result) = subscribers.join_next().await {
            delivered += result.unwrap();
        }
        (latencies, delivered)
    })
    .await
    .unwrap();
    let elapsed = started.elapsed();
    latencies.sort_unstable();
    let events = workload.agents * workload.events_per_agent;
    assert_eq!(latencies.len(), events);
    assert_eq!(delivered, events * workload.subscribers_per_agent);
    let percentile_us = |percent: usize| {
        latencies[(latencies.len() * percent).div_ceil(100).saturating_sub(1)] as f64 / 1000.0
    };
    println!("{}", serde_json::to_string_pretty(&json!({
        "scope":"in-memory prototype only; no Node baseline, disk/provider work, WS latency or RSS measurement",
        "profile":if cfg!(debug_assertions) {"debug"} else {"release"},
        "runtime_workers":4,
        "agents":workload.agents,
        "subscribers":workload.agents * workload.subscribers_per_agent,
        "events":events,
        "delivered_events":delivered,
        "lost_events":0,
        "elapsed_ms":elapsed.as_secs_f64() * 1000.0,
        "events_per_second":events as f64 / elapsed.as_secs_f64(),
        "append_p50_us":percentile_us(50),
        "append_p99_us":percentile_us(99),
    })).unwrap());
}
