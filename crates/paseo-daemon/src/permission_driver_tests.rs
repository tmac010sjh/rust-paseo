//! Replay provider retransmits through the actual driver, storage and
//! permission broadcasts while a real offline Claude session owns the pipes.
use super::*;
use futures_util::FutureExt;

#[tokio::test]
async fn duplicate_permission_and_cancellation_each_publish_once_and_settle_the_turn() {
    timeout(Duration::from_secs(15), exercise())
        .await
        .expect("permission drain timed out");
}

async fn exercise() {
    let f = Fixture::with_limit(1, "").await;
    let timeline = f.runs.inner.timeline.clone();
    let id = &f.agent;
    let token = timeline
        .begin_run(
            id,
            json!({"type":"timeline","provider":"claude","turnId":"current",
        "item":{"type":"user_message","text":"offline"}}),
            "fp".into(),
        )
        .await
        .unwrap();
    let mut live = timeline.subscribe(id, None).await.unwrap();
    let mut session = f.prepare("claude").await.unwrap().handle;
    let (tx, events) = mpsc::channel(8);
    let _native = std::mem::replace(&mut session.events, events);
    let (_stop, stopped) = watch::channel(false);
    let (_perm, perm_rx) = mpsc::channel(1);
    let (_steer, steer_rx) = mpsc::channel(1);
    let run = Run {
        runs: f.runs.clone(),
        timeline: timeline.clone(),
        agent_id: id.clone(),
        provider_name: "claude".into(),
        turn_id: "current".into(),
        token,
        stopped,
        pending_permissions: Default::default(),
        metrics: None,
        _permit: f.runs.acquire_process().await.unwrap(),
    };
    let pending = run.pending_permissions.clone();
    let mut updates = timeline.permission_events();
    for item in [
        request(Some("current"), json!({"path":"first"})),
        request(Some("current"), json!({"path":"duplicate"})),
        PermissionCancelled {
            request_id: "approve".into(),
        },
        PermissionCancelled {
            request_id: "approve".into(),
        },
        TurnFinished {
            turn_id: "current".into(),
            outcome: TurnOutcome::Completed,
        },
    ] {
        tx.try_send(item).unwrap();
    }
    drop(tx);
    drive(RunningProvider::Codec(session), run, perm_rx, steer_rx)
        .await
        .unwrap();
    assert!(pending.lock().await.is_empty());
    let first = live.recv().await.unwrap();
    assert_eq!(first["payload"]["event"]["type"], "permission_requested");
    assert_eq!(
        first["payload"]["event"]["request"]["input"]["path"],
        "first"
    );
    let resolved = live.recv().await.unwrap();
    assert_eq!(
        resolved["payload"]["event"],
        json!({"type":"permission_resolved","provider":"claude",
        "requestId":"approve","resolution":{"behavior":"deny","interrupt":true}})
    );
    let done = live.recv().await.unwrap();
    assert_eq!(done["payload"]["event"]["type"], "turn_completed");
    assert_eq!(done["payload"]["event"]["turnId"], "current");
    assert!(live.recv().now_or_never().is_none());
    assert_eq!(
        updates.try_recv().unwrap()["type"],
        "agent_permission_request"
    );
    assert_eq!(
        updates.try_recv().unwrap()["type"],
        "agent_permission_resolved"
    );
    assert!(matches!(
        updates.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    assert_eq!(
        f.dispatcher.manager().get(id).await.unwrap().phase,
        AgentPhase::Idle
    );
    assert_eq!(f.runs.inner.processes.available_permits(), 1);
    assert_eq!(f.runs.admission_snapshot()["inflight"], 0);
    assert_eq!(
        f.dispatcher
            .storage()
            .timelines
            .snapshot(id)
            .await
            .unwrap()
            .head,
        1
    );
    f.runs.shutdown().await;
    f.reaped().await;
    f.dispatcher.shutdown().await;
}
