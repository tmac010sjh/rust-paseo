//! Stop ownership faults use a gated worker join, never a real external provider.
use super::*;

async fn gated_run(
    f: &Fixture,
) -> (
    ProviderRuns,
    oneshot::Sender<Result<()>>,
    watch::Receiver<bool>,
) {
    let runs = f.dispatcher.provider_runs();
    let (stop, stopped) = watch::channel(false);
    let (release, gate) = oneshot::channel();
    let (perm_tx, _) = mpsc::channel(1);
    let token = f.dispatcher.manager().begin_run(&f.agent).await.unwrap();
    let active = ActiveRun {
        id: f.agent.clone(),
        token,
        provider_name: "claude".into(),
        stop,
        perm_tx,
        pending_permissions: Arc::new(Mutex::new(BTreeMap::new())),
        steer_tx: mpsc::channel(1).0,
        task: tokio::spawn(async move { gate.await.unwrap() }),
        closed: None,
    };
    runs.inner
        .active
        .write(&f.agent, |map| {
            map.insert(f.agent.clone(), active);
        })
        .await;
    (runs, release, stopped)
}
fn cancel_request(id: &str, key: &str) -> Value {
    json!({"type":"cancel_agent_request","requestId":key,"agentId":id})
}
async fn wait_stopping(stopped: &mut watch::Receiver<bool>) {
    timeout(Duration::from_secs(2), async {
        while !*stopped.borrow_and_update() {
            stopped.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_deadline_retains_cleanup_lock_and_other_control_requests_progress() {
    let f = Fixture::new("").await;
    let (runs, release, mut stopped) = gated_run(&f).await;
    let dispatcher = f.dispatcher.clone();
    let request = cancel_request(&f.agent, "slow-join");
    let stop = tokio::spawn(async move { dispatcher.dispatch(request).await });
    wait_stopping(&mut stopped).await;
    let dispatcher = f.dispatcher.clone();
    let request = cancel_request(&f.agent, "concurrent-slow-join");
    let concurrent_stop = tokio::spawn(async move { dispatcher.dispatch(request).await });
    let control = timeout(
        Duration::from_secs(1),
        f.dispatcher.dispatch(
            json!({"type":"fetch_agent_request","requestId":"control","agentId":f.agent}),
        ),
    )
    .await
    .unwrap();
    assert_eq!(control["type"], "fetch_agent_response");
    let response = timeout(Duration::from_secs(10), stop)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response["payload"]["code"], "STOP_TIMEOUT", "{response}");
    assert!(
        response["payload"]["error"]
            .as_str()
            .unwrap()
            .contains("provider_join"),
        "{response}"
    );
    let duplicate = timeout(Duration::from_secs(2), concurrent_stop)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(duplicate["payload"]["code"], "STOP_TIMEOUT", "{duplicate}");
    assert!(
        duplicate["payload"]["error"]
            .as_str()
            .unwrap()
            .contains("agent_lock"),
        "{duplicate}"
    );
    // It is unsafe to let a retry see the temporarily absent active entry.
    assert!(
        timeout(
            Duration::from_millis(30),
            runs.inner.agent_locks.lock(f.agent.clone())
        )
        .await
        .is_err()
    );
    release.send(Ok(())).unwrap();
    // The whole workspace also runs fsync-heavy timeline tests. Retry uses the
    // caller's real 15s deadline; the handler still enforces its own 8s budget.
    let response = timeout(
        Duration::from_secs(15),
        f.dispatcher.dispatch(cancel_request(&f.agent, "retry")),
    )
    .await
    .unwrap();
    assert_eq!(response["type"], "cancel_agent_response", "{response}");
    f.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_signals_before_stalled_queue_persistence_and_retains_ownership() {
    let f = Fixture::new("").await;
    let (runs, release, mut stopped) = gated_run(&f).await;
    let disk_gate = runs.inner.queues.stall_for_test(&f.agent).await.unwrap();
    let dispatcher = f.dispatcher.clone();
    let request = cancel_request(&f.agent, "slow-disk");
    let stop = tokio::spawn(async move { dispatcher.dispatch(request).await });
    wait_stopping(&mut stopped).await;
    release.send(Ok(())).unwrap();
    let response = timeout(Duration::from_secs(10), stop)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response["payload"]["code"], "STOP_TIMEOUT", "{response}");
    assert!(
        response["payload"]["error"]
            .as_str()
            .unwrap()
            .contains("queue_hold"),
        "{response}"
    );
    assert!(
        timeout(
            Duration::from_millis(30),
            runs.inner.agent_locks.lock(f.agent.clone())
        )
        .await
        .is_err()
    );
    drop(disk_gate);
    let response = timeout(
        Duration::from_secs(15),
        f.dispatcher
            .dispatch(cancel_request(&f.agent, "disk-retry")),
    )
    .await
    .unwrap();
    assert_eq!(response["type"], "cancel_agent_response", "{response}");
    f.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_failure_still_joins_worker_and_never_reports_success() {
    let f = Fixture::new("").await;
    let (runs, release, mut stopped) = gated_run(&f).await;
    let dir = f.home.path().join("agent-queues");
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let path = dir.join(format!("{}.json", request_fingerprint(&json!(f.agent))));
    tokio::fs::write(&path, b"invalid queue").await.unwrap();
    let dispatcher = f.dispatcher.clone();
    let request = cancel_request(&f.agent, "failed-disk");
    let stop = tokio::spawn(async move { dispatcher.dispatch(request).await });
    wait_stopping(&mut stopped).await;
    assert!(
        timeout(
            Duration::from_millis(30),
            runs.inner.agent_locks.lock(f.agent.clone())
        )
        .await
        .is_err()
    );
    release.send(Ok(())).unwrap();
    let response = timeout(Duration::from_secs(2), stop)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response["type"], "rpc_error", "{response}");
    assert!(
        response["payload"]["error"]
            .as_str()
            .unwrap()
            .contains("queue"),
        "{response}"
    );
    assert!(runs.inner.active.read(&f.agent, |run| run.is_none()).await);
    tokio::fs::remove_file(path).await.unwrap();
    let response = f
        .dispatcher
        .dispatch(cancel_request(&f.agent, "disk-fixed"))
        .await;
    assert_eq!(response["type"], "cancel_agent_response", "{response}");
    f.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_owner_panic_remains_a_failure_on_repeated_stop() {
    let f = Fixture::new("").await;
    let (_, release, _) = gated_run(&f).await;
    // The gated worker panics when its sender is dropped; no process is spawned.
    drop(release);
    for key in ["owner-panic", "owner-panic-retry"] {
        let response = timeout(
            Duration::from_secs(2),
            f.dispatcher.dispatch(cancel_request(&f.agent, key)),
        )
        .await
        .unwrap();
        assert_eq!(response["payload"]["code"], "STOP_FAILED", "{response}");
        assert!(
            response["payload"]["error"]
                .as_str()
                .unwrap()
                .contains("termination is not confirmed")
        );
    }
    f.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn abandoned_stop_keeps_its_owner_and_join_failure_is_never_replayed_as_success() {
    let f = Fixture::new("").await;
    let (runs, release, mut stopped) = gated_run(&f).await;
    let dispatcher = f.dispatcher.clone();
    let request = cancel_request(&f.agent, "abandoned");
    let stop = tokio::spawn(async move { dispatcher.dispatch(request).await });
    wait_stopping(&mut stopped).await;
    stop.abort();
    assert!(stop.await.unwrap_err().is_cancelled());
    assert!(
        timeout(
            Duration::from_millis(30),
            runs.inner.agent_locks.lock(f.agent.clone())
        )
        .await
        .is_err()
    );
    release
        .send(Err(DispatchError::coded(
            "STOP_FAILED",
            "Injected unconfirmed provider termination",
        )))
        .unwrap();
    for key in ["retry-1", "retry-2"] {
        let response = timeout(
            Duration::from_secs(2),
            f.dispatcher.dispatch(cancel_request(&f.agent, key)),
        )
        .await
        .unwrap();
        assert_eq!(response["payload"]["code"], "STOP_FAILED", "{response}");
    }
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn failed_join_fences_repeated_provider_switch_before_target_preparation() {
    let f = Fixture::new("").await;
    let (runs, release, _) = gated_run(&f).await;
    release
        .send(Err(DispatchError::conflict("Peer cleanup failed")))
        .unwrap();
    timeout(Duration::from_secs(2), async {
        while !runs
            .inner
            .active
            .read(&f.agent, |v| v.unwrap().task.is_finished())
            .await
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let before = f.dispatcher.storage().agents.get(&f.agent).unwrap();
    for key in ["first", "second"] {
        let result = f
            .dispatcher
            .dispatch(
                json!({"type":"agent.provider.switch.request","requestId":key,
            "messageId":"switch","provider":"codex","agentId":f.agent,"text":"never sent"}),
            )
            .await;
        assert_eq!(result["type"], "agent.provider.switch.response");
        assert_eq!(result["payload"]["accepted"], false);
        assert_eq!(result["payload"]["error"], "Peer cleanup failed");
        assert!(runs.inner.active.read(&f.agent, |v| v.is_some()).await);
        f.assert_source_unchanged(&before).await;
        assert!(f.logs("spawn").await.is_empty());
    }
    f.dispatcher.shutdown().await;
    assert!(runs.inner.active.read(&f.agent, |v| v.is_none()).await);
}
