use super::*;
use futures_util::poll;

fn conflict<T>(result: Result<T>, message: &str) {
    let Err(err) = result else {
        panic!("admission unexpectedly succeeded")
    };
    assert_eq!((err.code, err.message.as_ref()), ("CONFLICT", message));
}

#[tokio::test]
async fn saturated_process_queue_reclaims_abandoned_tickets_and_drains_on_close() {
    let f = Fixture::new("").await;
    let runs = &f.runs;
    let limit = runs.inner.config.max_processes;
    let capacity = runs
        .inner
        .processes
        .clone()
        .try_acquire_many_owned(limit as u32)
        .unwrap();
    let mut waiters = Vec::new();
    // Poll each real acquisition to Pending before checking the exact queue boundary.
    for _ in 0..limit * 8 {
        let mut waiter = Box::pin(runs.acquire_process());
        assert!(poll!(&mut waiter).is_pending());
        waiters.push(waiter);
    }
    conflict(
        runs.acquire_process().await,
        "Provider admission queue is full; retry",
    );
    assert_eq!(runs.admission_snapshot()["queued"], limit * 8);
    waiters.truncate(1);
    assert_eq!(runs.admission_snapshot()["queued"], 1);
    runs.shutdown().await;
    conflict(
        waiters.pop().unwrap().await,
        "Provider process admission closed",
    );
    conflict(
        runs.acquire_process().await,
        "Provider process admission closed",
    );
    drop(capacity);
    assert_eq!(runs.inner.processes.available_permits(), limit);
    assert_eq!(
        runs.admission_snapshot(),
        json!({"limit":limit,"queued":0,"inflight":0,"total_admitted":0,"total_cancelled":0})
    );
    assert!(!f.home.path().join("peer.jsonl").exists());
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn expired_process_request_preserves_idle_state_and_creates_no_receipt_or_late_worker() {
    let f = Fixture::new("").await;
    let runs = f.dispatcher.provider_runs();
    let before = f.dispatcher.manager().get(&f.agent).await.unwrap();
    let limit = runs.inner.config.max_processes;
    let capacity = runs
        .inner
        .processes
        .clone()
        .try_acquire_many_owned(limit as u32)
        .unwrap();
    let message = json!({"type":"send_agent_message_request","requestId":"blocked","messageId":"held","agentId":f.agent,"text":"offline"});
    let mut request = Box::pin(f.dispatcher.dispatch(message));
    timeout(Duration::from_secs(10), async {
        loop {
            assert!(poll!(&mut request).is_pending());
            if runs.admission_snapshot()["queued"] == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("request never reached process admission");
    tokio::time::pause();
    // A send shares a shorter deadline across lock and provider waits.
    // The underlying process queue still has its own 30 second ceiling.
    tokio::time::advance(Duration::from_secs(10)).await;
    assert!(poll!(&mut request).is_pending());
    tokio::time::advance(Duration::from_secs(10)).await;
    let response = request.await;
    tokio::time::resume();
    assert_eq!(
        response,
        json!({"type":"send_agent_message_response","payload":{"requestId":"blocked","agentId":f.agent,"accepted":false,"error":"Send deadline expired during provider startup; check the timeline before retrying"}})
    );
    drop(capacity);
    assert_eq!(
        runs.admission_snapshot(),
        json!({"limit":limit,"queued":0,"inflight":0,"total_admitted":0,"total_cancelled":0})
    );
    let mut admitted = runs.acquire_process().await.unwrap();
    admitted.complete();
    drop(admitted);
    let canceled = runs.acquire_process().await.unwrap();
    drop(canceled);
    assert_eq!(
        runs.admission_snapshot(),
        json!({"limit":limit,"queued":0,"inflight":0,"total_admitted":2,"total_cancelled":1})
    );
    assert_eq!(runs.inner.processes.available_permits(), limit);
    assert_eq!(f.dispatcher.manager().get(&f.agent).await.unwrap(), before);
    assert_eq!(
        f.dispatcher
            .storage()
            .agents
            .get(&f.agent)
            .unwrap()
            .last_status,
        "idle"
    );
    assert!(
        f.dispatcher
            .storage()
            .timelines
            .tail(&f.agent, 4)
            .await
            .unwrap()
            .rows
            .is_empty()
    );
    assert!(runs.queue().list(&f.agent).await.unwrap().is_empty());
    assert!(!f.home.path().join("peer.jsonl").exists());
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn stop_after_process_admission_prevents_a_new_timeline_receipt() {
    let f = Fixture::new("").await;
    let runs = &f.runs;
    let record = f.dispatcher.storage().agents.get(&f.agent).unwrap();
    let guard = runs.inner.agent_locks.lock(f.agent.clone()).await;
    let permit = runs.acquire_process().await.unwrap();
    let mut stop = Box::pin(runs.lock_for_stop(&f.agent, Instant::now() + Duration::from_secs(8)));
    assert!(poll!(&mut stop).is_pending());
    let queued = QueuedTurn {
        id: "pending".into(),
        seq: 0,
        enqueued_at: crate::dispatch::now(),
        text: "offline".into(),
        message_id: Some("pending".into()),
        images: vec![],
        fingerprint: "pending-input".into(),
        sender: json!({"kind":"user"}),
        held: false,
        dispatching: false,
        urgent: false,
        provider_switch: None,
        session_mode: None,
    };
    let Err(error) = runs.admit_batch(&record, &[queued]).await else {
        panic!("stop arrived before admission but a turn was committed");
    };
    assert_eq!(error.code, START_CANCELED);
    drop(permit);
    drop(guard);
    drop(stop.await.expect("stop should acquire the released lock"));
    assert_eq!(runs.admission_snapshot()["inflight"], 0);
    assert!(
        f.dispatcher
            .storage()
            .timelines
            .tail(&f.agent, 1)
            .await
            .unwrap()
            .rows
            .is_empty()
    );
    assert!(f.logs("spawn").await.is_empty());
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn startup_timeout_reports_the_stage_and_the_next_waiter_can_acquire() {
    use paseo_providers::startup::{StartupCategory, StartupStage};
    let f = Fixture::new("").await;
    let runs = &f.runs;
    let slots = runs.inner.startup_processes.clone();
    let limit = slots.available_permits();
    let held = slots.clone().try_acquire_many_owned(limit as u32).unwrap();
    tokio::time::pause();
    let mut acquire = Box::pin(runs.acquire_startup("pi"));
    assert!(poll!(&mut acquire).is_pending());
    tokio::time::advance(runs.inner.config.startup_timeout).await;
    let err = acquire.await.unwrap_err();
    tokio::time::resume();
    assert_eq!(err.code, "INTERNAL_ERROR");
    let diagnostic = err.startup.unwrap();
    assert_eq!(diagnostic.provider, "pi");
    assert_eq!(diagnostic.failure.category, StartupCategory::Timeout);
    assert_eq!(diagnostic.failure.stage, StartupStage::StartupQueue);
    assert_eq!(diagnostic.active_provider_processes, 0);
    assert!(err.message.contains(&diagnostic.correlation_id));
    drop(held);
    drop(runs.acquire_startup("pi").await.unwrap());
    assert_eq!(slots.available_permits(), limit);
    slots.close();
    conflict(
        runs.acquire_startup("pi").await,
        "Provider startup queue is closed",
    );
    assert!(!f.home.path().join("peer.jsonl").exists());
    f.dispatcher.shutdown().await;
}
