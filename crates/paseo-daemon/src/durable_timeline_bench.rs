//! Repeatable offline writer + logs selector workload, no provider processes.
use super::*;
use std::time::Instant;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual release performance comparison"]
async fn timeline_mixed_load_benchmark() {
    let home = tempfile::tempdir().unwrap();
    let dispatcher = crate::dispatch::SessionDispatcher::open(home.path())
        .await
        .unwrap();
    let id = "00000000-0000-4000-8000-000000000999";
    let response = dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":id,"config":{"provider":"pi","cwd":home.path()}})).await;
    assert_eq!(response["type"], "agent.create.response");
    let timeline = Arc::new(DurableTimeline::new(
        dispatcher.storage().snapshot(),
        dispatcher.manager().clone(),
    ));
    timeline.publish(id, event(0, 0)).await.unwrap();
    let barrier = Arc::new(tokio::sync::Barrier::new(25));
    let start = Instant::now();
    let mut workers = Vec::new();
    for worker in 0..24 {
        let timeline = timeline.clone();
        let barrier = barrier.clone();
        workers.push(tokio::spawn(async move {
            barrier.wait().await;
            let mut elapsed = Vec::new();
            let mut errors = 0;
            let mut busy = 0;
            for seq in 0..120 {
                let started = Instant::now();
                let result = if worker < 8 {
                    timeline.publish(id, event(worker, seq)).await
                } else {
                    timeline
                        .fetch(&json!({"agentId":id,"limit":20}), json!({"provider":"pi"}))
                        .await
                };
                match result {
                    Ok(_) => elapsed.push(started.elapsed().as_secs_f64() * 1000.0),
                    Err(error) if worker >= 8 && error.message == "Timeline readers are busy" => {
                        busy += 1
                    }
                    Err(_) => errors += 1,
                }
            }
            (worker < 8, elapsed, errors, busy)
        }));
    }
    barrier.wait().await;
    let mut appends = Vec::new();
    let mut logs = Vec::new();
    let mut errors = 0;
    let mut busy = 0;
    for worker in workers {
        let (append, elapsed, failed, rejected) = worker.await.unwrap();
        errors += failed;
        busy += rejected;
        if append {
            appends.extend(elapsed);
        } else {
            logs.extend(elapsed);
        }
    }
    let total = start.elapsed().as_secs_f64();
    let summary = |mut values: Vec<f64>| {
        values.sort_by(f64::total_cmp);
        let pct = |n: usize| values[(values.len() * n).div_ceil(100) - 1];
        json!({"samples":values.len(),"p50_ms":pct(50),"p95_ms":pct(95),"p99_ms":pct(99)})
    };
    println!(
        "P2_BENCH {}",
        json!({"append":summary(appends),"logs_selector":summary(logs),"errors":errors,"reader_busy":busy,"seconds":total,"append_per_sec":960.0 / total})
    );
    assert_eq!(errors, 0);
    assert_eq!(
        timeline.storage.timelines.snapshot(id).await.unwrap().head,
        961
    );
}

fn event(worker: usize, seq: usize) -> Value {
    json!({"type":"timeline","provider":"pi","item":{"type":"assistant_message","messageId":format!("{worker}-{seq}"),"text":"x".repeat(512)}})
}
