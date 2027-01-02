//! Exercise the live-session path with real queue/timeline writes and offline workers.
use super::*;
use crate::{
    lifecycle::{
        log_worker::{LogWorker, LogWorkerConfig},
        metrics::RuntimeMetrics,
    },
    session_context::SessionContext,
    transport::{SessionFrame, SessionOutput},
};
use futures_util::poll;

async fn control_log(f: &Fixture) -> LogWorker {
    let logs = LogWorker::start(
        f.home.path(),
        "offline".into(),
        LogWorkerConfig::default(),
        Arc::new(RuntimeMetrics::default()),
    )
    .await
    .unwrap();
    f.dispatcher.bind_control_log(logs.handle());
    logs
}

async fn logged_events<const N: usize>(f: &Fixture, logs: LogWorker) -> [Value; N] {
    logs.shutdown().await.unwrap();
    let raw = std::fs::read_to_string(f.home.path().join("daemon.log")).unwrap();
    assert!(!raw.contains("untrusted/request"));
    assert!(!raw.contains("once"));
    let mut rows = raw
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap());
    let events = std::array::from_fn(|_| rows.next().unwrap());
    assert!(rows.next().is_none());
    events
}

async fn send_events<const N: usize>(f: &Fixture, logs: LogWorker) -> [Value; N] {
    let events = logged_events(f, logs).await;
    assert_eq!(events[0]["event"], "agent_send_ack");
    assert_eq!(events[N - 1]["event"], "agent_send_finished");
    for event in &events {
        assert_eq!(event["agent_id"], f.agent);
        assert_eq!(event["request_id"], "<redacted>");
    }
    events
}

#[tokio::test]
async fn expired_lock_waiter_never_sends_even_if_the_lock_is_ready_at_the_deadline() {
    let f = Fixture::new("").await;
    let runs = f.dispatcher.provider_runs();
    let (out, rx) = SessionOutput::channel(2);
    let session = SessionContext::new(out, false);
    let before = f.dispatcher.storage().agents.get(&f.agent).unwrap();
    for budget in [0, 50] {
        let held = runs.inner.agent_locks.lock(f.agent.clone()).await;
        let mut request = message(&f.agent);
        request["sendAckTimeoutMs"] = json!(budget);
        let mut send = Box::pin(f.dispatcher.dispatch_session(request, &session));
        tokio::time::pause();
        if budget > 0 {
            assert!(poll!(&mut send).is_pending());
            tokio::time::advance(Duration::from_millis(budget)).await;
        }
        drop(held);
        let response = send.await.unwrap();
        tokio::time::resume();
        assert_eq!(response["payload"]["code"], "SEND_ADMISSION_TIMEOUT");
        assert!(
            response["payload"]["error"]
                .as_str()
                .unwrap()
                .contains("agent_lock")
        );
    }
    assert_eq!(rx.len(), 0);
    assert_eq!(runs.admission_snapshot()["total_admitted"], 0);
    f.assert_source_unchanged(&before).await;
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn expired_stop_at_lock_handoff_does_not_block_the_next_no_wait_send() {
    let f = Fixture::new("").await;
    let runs = f.dispatcher.provider_runs();
    let started = f
        .dispatcher
        .dispatch(json!({
            "type":"send_agent_message_request", "agentId":f.agent, "requestId":"start",
            "messageId":"running", "text":"hang"
        }))
        .await;
    assert_eq!(started["payload"]["accepted"], true);

    let held = runs.inner.agent_locks.lock(f.agent.clone()).await;
    let mut stop = Box::pin(f.dispatcher.dispatch(json!({
        "type":"cancel_agent_request", "agentId":f.agent, "requestId":"stop"
    })));
    let (out, rx) = SessionOutput::channel(2);
    let session = SessionContext::new(out, false);
    let mut request = message(&f.agent);
    request["activeTurnBehavior"] = json!("queue");
    let mut send = Box::pin(f.dispatcher.dispatch_session(request, &session));

    // Queue stop first, then make both its timer and the lock ready in one poll.
    tokio::time::pause();
    assert!(poll!(&mut stop).is_pending());
    assert!(poll!(&mut send).is_pending());
    tokio::time::advance(Duration::from_secs(8)).await;
    drop(held);
    let stopped = stop.await;
    tokio::time::resume();

    let receipt = timeout(Duration::from_secs(5), send)
        .await
        .unwrap()
        .unwrap();
    let queued = runs.queue().list(&f.agent).await.unwrap();
    f.dispatcher.shutdown().await;
    f.reaped().await;
    assert_eq!(stopped["payload"]["code"], "STOP_TIMEOUT");
    assert!(
        stopped["payload"]["error"]
            .as_str()
            .unwrap()
            .contains("agent_lock"),
        "{stopped}"
    );
    assert_eq!(receipt["payload"]["deliveryStatus"], "queued");
    assert_eq!(receipt["payload"]["messageId"], "once");
    assert_eq!(rx.len(), 0);
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].id, "once");
    assert_eq!(f.logs("prompt").await.len(), 1);
}

#[tokio::test]
async fn no_wait_send_expires_while_an_admitted_stop_still_owns_cleanup() {
    let f = Fixture::new("").await;
    let runs = f.dispatcher.provider_runs();
    let before = f.dispatcher.storage().agents.get(&f.agent).unwrap();
    let gate = runs.queue().stall_for_test(&f.agent).await.unwrap();
    let mut stop = Box::pin(f.dispatcher.dispatch(json!({
        "type":"cancel_agent_request", "agentId":f.agent, "requestId":"stop"
    })));
    let mut follow_up = Box::pin(f.dispatcher.dispatch(json!({
        "type":"cancel_agent_request", "agentId":f.agent, "requestId":"follow-up"
    })));
    let (out, rx) = SessionOutput::channel(2);
    let session = SessionContext::new(out, false);
    let mut send = Box::pin(f.dispatcher.dispatch_session(message(&f.agent), &session));

    tokio::time::pause();
    let started = Instant::now();
    assert!(poll!(&mut stop).is_pending());
    assert!(poll!(&mut send).is_pending());
    tokio::time::advance(Duration::from_secs(8)).await;
    let stopped = stop.await;
    // A second stop queues behind the send. Its own timeout must neither
    // release the first owner's lock nor restart the waiting send's budget.
    assert!(poll!(&mut follow_up).is_pending());
    tokio::time::advance(Duration::from_secs(8)).await;
    let second = follow_up.await;
    assert_eq!(second["payload"]["code"], "STOP_TIMEOUT");
    assert!(
        second["payload"]["error"]
            .as_str()
            .unwrap()
            .contains("agent_lock")
    );
    // Anchor the check to the original dispatch even if either stop timer
    // rounded up to the next millisecond.
    tokio::time::advance(Duration::from_millis(19_999) - started.elapsed()).await;
    assert!(poll!(&mut send).is_pending());
    let response = timeout(Duration::from_millis(2), send)
        .await
        .expect("send exceeded the original 20s acknowledgement budget")
        .unwrap();
    assert_eq!(stopped["payload"]["code"], "STOP_TIMEOUT");
    assert!(
        stopped["payload"]["error"]
            .as_str()
            .unwrap()
            .contains("queue_hold")
    );
    assert_eq!(response["type"], "rpc_error");
    assert_eq!(response["payload"]["code"], "SEND_ADMISSION_TIMEOUT");
    assert_eq!(response["payload"]["requestId"], "first");
    assert!(
        response["payload"]["error"]
            .as_str()
            .unwrap()
            .contains("agent_lock")
    );
    // Disconnect after the error. The original stop must still own the lock
    // at the caller's 30s deadline and release it only after cleanup.
    session.shutdown();
    let mut lock = Box::pin(runs.inner.agent_locks.lock(f.agent.clone()));
    tokio::time::advance(Duration::from_secs(30) - started.elapsed()).await;
    assert!(poll!(&mut lock).is_pending());
    assert_eq!(rx.len(), 0);
    assert_eq!(runs.admission_snapshot()["total_admitted"], 0);
    tokio::time::resume();
    drop(gate);
    drop(timeout(Duration::from_secs(5), lock).await.unwrap());
    assert!(runs.queue().list(&f.agent).await.unwrap().is_empty());
    assert_eq!(runs.admission_snapshot()["total_admitted"], 0);
    assert_eq!(rx.len(), 0);
    f.assert_source_unchanged(&before).await;
    assert!(f.logs("spawn").await.is_empty());
    f.dispatcher.shutdown().await;
}

#[test]
fn no_wait_send_replays_a_held_message_after_stop_without_rescanning_history() {
    check_queued_retry(QueuedRetry::Held);
}

#[test]
fn no_wait_send_replays_an_unclaimed_message_after_stop_fails_to_persist_hold() {
    check_queued_retry(QueuedRetry::HoldFailed);
}

#[test]
fn no_wait_send_replays_a_queued_message_while_the_active_timeline_is_writing() {
    check_queued_retry(QueuedRetry::Active);
}

#[test]
fn no_wait_send_replays_an_active_claim_after_queue_completion_fails() {
    check_queued_retry(QueuedRetry::ActiveClaim);
}

#[test]
fn no_wait_send_replays_an_unclaimed_message_behind_an_interrupted_claim() {
    check_queued_retry(QueuedRetry::ClaimedPrefix);
}

#[derive(PartialEq, Eq)]
enum QueuedRetry {
    Active,
    ActiveClaim,
    Held,
    HoldFailed,
    ClaimedPrefix,
}

// Preserve the last committed queue while failing the next atomic write.
async fn fail_queue_write<T>(f: &Fixture, operation: impl Future<Output = T>) -> T {
    let path = f.home.path().join("agent-queues");
    let saved = f.home.path().join("saved-queues");
    std::fs::rename(&path, &saved).unwrap();
    std::fs::write(&path, b"not a directory").unwrap();
    let result = operation.await;
    std::fs::remove_file(&path).unwrap();
    std::fs::rename(saved, path).unwrap();
    result
}

async fn fail_queue_completion(f: &Fixture, request: &Value) {
    let runs = f.dispatcher.provider_runs();
    let (out, rx) = SessionOutput::channel(2);
    let session = SessionContext::new(out, false);
    // Pause after the durable claim. Only the completion write fails,
    // leaving the live turn in both queue and timeline.
    let slot = runs.inner.processes.clone().try_acquire_owned().unwrap();
    let mut send = Box::pin(f.dispatcher.dispatch_session(request.clone(), &session));
    wait_for_capacity(&runs, send.as_mut()).await;
    drop(slot);
    let failed = fail_queue_write(f, send).await.unwrap();
    assert_eq!(failed["payload"]["accepted"], false, "{failed}");
    assert_eq!(failed["payload"]["error"], "Queue persistence failed");
    assert_eq!(rx.len(), 0);
    assert!(runs.has_active_run(&f.agent).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_wait_send_replays_an_active_claim_then_drains_the_next_message_on_completion() {
    check_claim_handoff(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_wait_send_replays_an_active_claim_then_promotes_the_next_message() {
    check_claim_handoff(true).await;
}

async fn check_claim_handoff(promote: bool) {
    timeout(Duration::from_secs(20), async {
        let f = Fixture::with_limit(1, "").await;
        let runs = f.dispatcher.provider_runs();
        let mut permissions = runs.inner.timeline.permission_events();
        let mut request = message(&f.agent);
        request["activeTurnBehavior"] = json!("queue");
        request["text"] = json!("perm-request");
        fail_queue_completion(&f, &request).await;
        let permission = permissions.recv().await.unwrap();
        let key = permission["payload"]["request"]["id"].as_str().unwrap();
        let owner = runs.inner.active.read(&f.agent, |r| r.unwrap().token).await;

        let (out, rx) = SessionOutput::channel(2);
        let session = SessionContext::new(out, false);
        request["requestId"] = json!("retry");
        let replay = f
            .dispatcher
            .dispatch_session(request.clone(), &session)
            .await
            .unwrap();
        assert_eq!(replay["payload"]["messageId"], "once");
        assert!(replay["payload"]["guidance"].is_string());
        request["requestId"] = json!("enqueue-next");
        request["messageId"] = json!("next");
        request["text"] = json!("follow-up");
        let queued = f
            .dispatcher
            .dispatch_session(request, &session)
            .await
            .unwrap();
        assert_eq!(queued["payload"]["deliveryStatus"], "queued");
        let pending = runs.queue().list(&f.agent).await.unwrap();
        assert_eq!(pending.len(), 2);
        assert!(pending[0].dispatching && !pending[1].dispatching);
        assert_eq!(rx.len(), 0);

        if promote {
            let promoted = f
                .dispatcher
                .dispatch(json!({
                    "type":"agent.queue.promote.request","agentId":f.agent,"requestId":"promote",
                    "messageId":"next","activeTurnBehavior":"interrupt"
                }))
                .await;
            assert_eq!(
                promoted["payload"]["dispatchedIds"],
                json!(["next"]),
                "{promoted}"
            );
        } else {
            // Finish naturally without a sync, stop or retry that could
            // repair the queue on behalf of the automatic drain.
            runs.reply_permission(&f.agent, key, json!({"behavior":"deny"}))
                .await
                .unwrap();
            while runs
                .inner
                .active
                .read(&f.agent, |r| r.is_some_and(|r| r.token == owner))
                .await
            {
                tokio::task::yield_now().await;
            }
        }
        // Removal from the active registry precedes the automatic claim.
        // Acquiring the same lock fences the entire drain and its disk writes.
        let guard = runs.inner.agent_locks.lock(f.agent.clone()).await;
        let disk = DurableQueue::new(f.home.path().join("agent-queues"));
        assert!(
            disk.list(&f.agent).await.unwrap().is_empty(),
            "stale claim blocked the next turn"
        );
        drop(guard);
        f.dispatcher.shutdown().await;
        f.reaped().await;
        let prompts = f.logs("prompt").await;
        assert_eq!(prompts.len(), 2);
        assert_eq!(prompts[0]["text"], "perm-request");
        assert_eq!(prompts[1]["text"], "follow-up");
    })
    .await
    .expect("failed queue completion retained the agent lock or process permit");
}

fn check_queued_retry(state: QueuedRetry) {
    tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let active_claim = state == QueuedRetry::ActiveClaim;
            let f = if active_claim {
                Fixture::with_limit(1, "").await
            } else {
                Fixture::new("").await
            };
            // Exceed the writer's retained window before starting the live turn.
            let dir = f.home.path().join("timelines");
            std::fs::create_dir_all(&dir).unwrap();
            let mut history = Vec::new();
            for seq in 1..=600 {
                serde_json::to_writer(
                    &mut history,
                    &json!({
                        "seq":seq,"timestamp":"2026-12-09T00:00:00Z","provider":"claude",
                        "turnId":"previous","item":{"type":"assistant_message","text":"earlier"}
                    }),
                )
                .unwrap();
                history.push(b'\n');
            }
            std::fs::write(dir.join(format!("{}.jsonl", f.agent)), history).unwrap();
            let runs = f.dispatcher.provider_runs();
            let queue = runs.queue();
            let (out, rx) = SessionOutput::channel(2);
            let session = SessionContext::new(out, false);
            let mut request = message(&f.agent);
            request["activeTurnBehavior"] = json!("queue");
            let mut first = request.clone();
            first["requestId"] = json!("enqueue-earlier");
            first["messageId"] = json!("earlier");
            first["text"] = json!("earlier prompt");
            let mut permissions = runs.inner.timeline.permission_events();
            if active_claim {
                request["text"] = json!("perm-request");
                fail_queue_completion(&f, &request).await;
            } else {
                let started = f
                    .dispatcher
                    .dispatch(json!({
                        "type":"send_agent_message_request","agentId":f.agent,"requestId":"start",
                        "messageId":"running","text":"perm-request"
                    }))
                    .await;
                assert_eq!(started["payload"]["accepted"], true);
                if state == QueuedRetry::ClaimedPrefix {
                    let queued = f.dispatcher.dispatch(first.clone()).await;
                    assert_eq!(queued["payload"]["deliveryStatus"], "queued");
                }
                let queued = f.dispatcher.dispatch(request.clone()).await;
                assert_eq!(queued["payload"]["deliveryStatus"], "queued");
            }
            // Wait for the peer to park before blocking disk. Otherwise a late
            // first output can stall the writer ahead of the warm receipt check.
            timeout(Duration::from_secs(5), permissions.recv())
                .await
                .expect("offline peer never reached its permission wait")
                .unwrap();
            let stop = || {
                f.dispatcher.dispatch(json!({
                    "type":"cancel_agent_request","requestId":"stop","agentId":f.agent
                }))
            };
            let after_stop = !matches!(state, QueuedRetry::Active | QueuedRetry::ActiveClaim);
            if after_stop {
                if state == QueuedRetry::HoldFailed {
                    let stopped = fail_queue_write(&f, stop()).await;
                    assert_eq!(stopped["type"], "rpc_error", "{stopped}");
                    assert_eq!(stopped["payload"]["error"], "Queue persistence failed");
                } else {
                    assert_eq!(stop().await["type"], "cancel_agent_response");
                }
                f.reaped().await;
            }

            if state == QueuedRetry::ClaimedPrefix {
                // Interrupt a promotion after the claim commits but before launch.
                queue.promote(&f.agent, "earlier").await.unwrap().unwrap();
                let claimed = queue.claim_batch(&f.agent, Some("earlier")).await.unwrap();
                assert_eq!(claimed.len(), 1);
                assert_eq!(claimed[0].id, "earlier");
            }
            // Keep disk work blocked across both warm and cold history lookups.
            let _live = runs.inner.timeline.subscribe(&f.agent, None).await.unwrap();
            let (release, wait) = std::sync::mpsc::channel::<()>();
            let (started, ready) = oneshot::channel();
            let disk = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                let _ = wait.recv();
            });
            ready.await.unwrap();
            // Only the active claim has reached the timeline.
            let queued = queue.receipt(&f.agent, "once").await.unwrap().unwrap();
            assert_eq!(queued.dispatching, active_claim);
            let receipt = runs
                .inner
                .timeline
                .receipt(&f.agent, "once", &queued.fingerprint);
            assert_eq!(
                timeout(Duration::from_secs(5), receipt)
                    .await
                    .expect("loaded timeline rescanned history")
                    .unwrap(),
                active_claim
            );
            // Block the writer on a cold history load after stop or a live
            // append during the turn. Neither changes the queued receipt.
            let mut append = Box::pin(runs.inner.timeline.publish(
                &f.agent,
                json!({"type":"timeline","provider":"claude",
                    "item":{"type":"assistant_message","text":"in progress"}}),
            ));
            if after_stop {
                runs.inner.timeline.retire(&f.agent).await;
            } else {
                assert!(poll!(&mut append).is_pending());
            }
            let retry = async |mut input: Value, id: &str| {
                input["requestId"] = json!(id);
                input["sendAckTimeoutMs"] = json!(500);
                timeout(
                    Duration::from_secs(5),
                    f.dispatcher.dispatch_session(input, &session),
                )
                .await
                .expect("retry blocked while holding the agent lock")
                .unwrap()
            };
            // A queue miss must still check history. Leave that read stalled
            // while retrying the queued message under the same agent lock.
            let mut fresh = request.clone();
            fresh["messageId"] = json!("new");
            let missed = retry(fresh, "miss").await;
            let check_conflict = async |mut input: Value, id: &str| {
                input["text"] = json!("different");
                let conflict = retry(input, id).await;
                assert_eq!(conflict["payload"]["requestId"], id);
                assert_eq!(conflict["payload"]["accepted"], false, "{conflict}");
                assert_eq!(
                    conflict["payload"]["error"],
                    "Message ID was used with different input"
                );
            };
            if state == QueuedRetry::ClaimedPrefix {
                // A conflicting retry must not start recovery or hold the agent
                // lock while the interrupted claim's history is unavailable.
                check_conflict(first.clone(), "claimed-conflict").await;
            }
            check_conflict(request.clone(), "conflict").await;
            let reply = retry(request.clone(), "retry").await;
            drop(release);
            disk.await.unwrap();
            if !after_stop {
                append.await.unwrap();
            }
            // Idle recovery can write to disk. Use the original acknowledgement
            // budget now that the stalled writer has been released.
            let recover = async |mut input: Value| {
                input["requestId"] = json!("recover");
                let replay = timeout(
                    Duration::from_secs(5),
                    f.dispatcher.dispatch_session(input.clone(), &session),
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(replay["payload"]["accepted"], true, "{replay}");
                assert_eq!(replay["payload"]["messageId"], input["messageId"]);
                queue.list(&f.agent).await.unwrap()
            };
            let pending = queue.list(&f.agent).await.unwrap();
            let pending = if state == QueuedRetry::ClaimedPrefix {
                assert_eq!(pending.len(), 2);
                assert_eq!(pending[0].id, "earlier");
                assert!(pending[0].dispatching);
                // A claim without a timeline receipt must remain held.
                let recovered = recover(first).await;
                assert_eq!(recovered.len(), 2);
                assert_eq!(recovered[0].id, "earlier");
                assert!(recovered[0].held && !recovered[0].dispatching);
                assert_eq!(recovered[1].payload(), pending[1].payload());
                &pending[1..]
            } else {
                &pending[..]
            };
            if active_claim {
                let owner = runs.inner.active.read(&f.agent, |r| r.unwrap().token).await;
                assert_eq!(stop().await["type"], "cancel_agent_response");
                // A delayed drain no longer owns the stopped turn.
                runs.clone().drain_next_queued(f.agent.clone(), owner).await;
                let stopped = queue.list(&f.agent).await.unwrap();
                assert_eq!(stopped.len(), 1);
                assert!(stopped[0].held && stopped[0].dispatching);
                // A second persistence failure must leave the claim recoverable
                // both in memory and on disk, and release the agent lock.
                let failed =
                    fail_queue_write(&f, f.dispatcher.dispatch_session(request.clone(), &session))
                        .await
                        .unwrap();
                assert_eq!(failed["payload"]["accepted"], false, "{failed}");
                assert_eq!(failed["payload"]["error"], "Queue persistence failed");
                let disk = DurableQueue::new(f.home.path().join("agent-queues"));
                for saved in [queue.as_ref(), &disk] {
                    let items = saved.list(&f.agent).await.unwrap();
                    assert_eq!(items.len(), 1);
                    assert_eq!(items[0].payload(), stopped[0].payload());
                    assert_eq!(items[0].fingerprint, queued.fingerprint);
                }
                assert!(recover(request.clone()).await.is_empty());
            }
            f.dispatcher.shutdown().await;
            f.reaped().await;
            assert_eq!(
                missed["payload"]["code"], "SEND_ADMISSION_TIMEOUT",
                "{missed}"
            );
            assert!(
                missed["payload"]["error"]
                    .as_str()
                    .unwrap()
                    .contains("timeline_receipt")
            );
            assert_eq!(reply["payload"]["accepted"], true, "{reply}");
            assert_eq!(reply["payload"]["messageId"], "once");
            assert_eq!(reply["payload"]["requestId"], "retry");
            assert!(reply["payload"]["guidance"].is_string());
            assert_eq!(rx.len(), 0);
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].id, "once");
            assert_eq!(pending[0].text, request["text"]);
            assert_eq!(
                pending[0].held,
                matches!(state, QueuedRetry::Held | QueuedRetry::ClaimedPrefix)
            );
            assert_eq!(pending[0].dispatching, queued.dispatching);
            assert_eq!(pending[0].fingerprint, queued.fingerprint);
            assert_eq!(f.logs("prompt").await.len(), 1);
        });
}

#[tokio::test]
async fn no_wait_send_replays_an_active_message_while_the_queue_is_locked() {
    let f = Fixture::new("").await;
    let mut request = message(&f.agent);
    request["text"] = json!("hang");
    let started = f.dispatcher.dispatch(request.clone()).await;
    assert_eq!(started["payload"]["accepted"], true, "{started}");

    // The active turn's receipt is already durable in the timeline. A queue
    // writer must not delay either replay or conflict detection for that ID.
    let runs = f.dispatcher.provider_runs();
    let gate = runs.queue().stall_for_test(&f.agent).await.unwrap();
    let (out, rx) = SessionOutput::channel(2);
    let session = SessionContext::new(out, false);
    let retry = async |id: &str, text: &str| {
        let mut input = request.clone();
        input["requestId"] = json!(id);
        input["text"] = json!(text);
        input["sendAckTimeoutMs"] = json!(500);
        timeout(
            Duration::from_secs(5),
            f.dispatcher.dispatch_session(input, &session),
        )
        .await
        .expect("retry stalled on the queue")
        .unwrap()
    };
    let replay = retry("retry", "hang").await;
    let conflict = retry("conflict", "different").await;
    drop(gate);
    f.dispatcher.shutdown().await;
    f.reaped().await;
    assert_eq!(replay["payload"]["accepted"], true, "{replay}");
    assert_eq!(replay["payload"]["requestId"], "retry");
    assert_eq!(replay["payload"]["messageId"], "once");
    assert_eq!(conflict["payload"]["accepted"], false, "{conflict}");
    assert_eq!(conflict["payload"]["requestId"], "conflict");
    assert_eq!(
        conflict["payload"]["error"],
        "Message ID was used with different input"
    );
    assert_eq!(rx.len(), 0);
    assert!(runs.queue().list(&f.agent).await.unwrap().is_empty());
    assert_eq!(f.logs("prompt").await.len(), 1);
}

#[tokio::test]
async fn stalled_queue_reconciliation_replies_before_release_and_cannot_admit_late() {
    let f = Fixture::new("").await;
    let logs = control_log(&f).await;
    let runs = f.dispatcher.provider_runs();
    let before = f.dispatcher.storage().agents.get(&f.agent).unwrap();
    let gate = runs.queue().stall_for_test(&f.agent).await.unwrap();
    let (out, mut rx) = SessionOutput::channel(2);
    let session = SessionContext::new(out, false);
    let mut request = message(&f.agent);
    request["requestId"] = json!("untrusted/request");
    request["sendAckTimeoutMs"] = json!(500);
    request["activeTurnBehavior"] = json!("queue");
    let mut send = Box::pin(f.dispatcher.dispatch_session(request, &session));
    tokio::time::pause();
    let started = Instant::now();
    assert!(poll!(&mut send).is_pending());
    tokio::time::advance(Duration::from_millis(499)).await;
    assert!(poll!(&mut send).is_pending());
    assert_eq!(rx.len(), 0);
    tokio::time::advance(Duration::from_millis(2)).await;
    assert!(poll!(&mut send).is_pending());
    let SessionFrame::Json(response) = rx.try_recv().unwrap() else {
        panic!("expected deadline response while the queue is stalled");
    };
    assert_eq!(response["type"], "rpc_error");
    assert_eq!(response["payload"]["requestId"], "untrusted/request");
    assert_eq!(response["payload"]["code"], "SEND_ADMISSION_TIMEOUT");
    assert!(
        response["payload"]["error"]
            .as_str()
            .unwrap()
            .contains("queue_reconcile")
    );
    session.shutdown();
    // The single pending sample is relative to dispatch, even with a short
    // acknowledgement budget and a disconnected caller. Keep the queue
    // stalled through a second interval to catch repeated reports.
    tokio::time::advance(Duration::from_millis(29_999) - started.elapsed()).await;
    assert!(poll!(&mut send).is_pending());
    tokio::time::advance(Duration::from_millis(2)).await;
    assert!(poll!(&mut send).is_pending());
    tokio::time::advance(Duration::from_secs(31)).await;
    assert!(poll!(&mut send).is_pending());
    tokio::time::resume();
    drop(gate);
    assert!(
        timeout(Duration::from_secs(5), send)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(rx.len(), 0);
    assert!(runs.queue().list(&f.agent).await.unwrap().is_empty());
    f.assert_source_unchanged(&before).await;
    assert!(f.logs("spawn").await.is_empty());
    f.dispatcher.shutdown().await;
    let [event, pending, finished] = send_events(&f, logs).await;
    assert_eq!(event["phase"], "queue_reconcile");
    assert_eq!(event["outcome"], "admission_timeout");
    assert_eq!(event["phase_ms"], 501);
    assert_eq!(pending["event"], "agent_send_pending");
    assert_eq!(pending["outcome"], "pending");
    assert_eq!(pending["phase"], "queue_reconcile");
    assert_eq!(pending["elapsed_ms"], 30_001);
    assert_eq!(pending["phase_ms"], 30_001);
    assert_eq!(finished["phase"], "queue_reconcile");
    assert_eq!(finished["outcome"], "admission_timeout");
    assert!(finished["phase_ms"].as_u64().unwrap() >= 61_001);
}

#[tokio::test]
async fn completion_ready_with_the_pending_timer_skips_the_stale_sample() {
    let f = Fixture::new("").await;
    let logs = control_log(&f).await;
    let gate = f
        .dispatcher
        .provider_runs()
        .queue()
        .stall_for_test(&f.agent)
        .await
        .unwrap();
    let (out, mut rx) = SessionOutput::channel(2);
    let session = SessionContext::new(out, false);
    let mut send = Box::pin(f.dispatcher.dispatch_session(message(&f.agent), &session));
    tokio::time::pause();
    assert!(poll!(&mut send).is_pending());
    tokio::time::advance(Duration::from_secs(21)).await;
    assert!(poll!(&mut send).is_pending());
    let SessionFrame::Json(response) = rx.try_recv().unwrap() else {
        panic!("missing admission timeout");
    };
    assert_eq!(response["payload"]["code"], "SEND_ADMISSION_TIMEOUT");
    // Release the queue without polling the send until the sample is due too.
    drop(gate);
    tokio::time::advance(Duration::from_secs(10)).await;
    assert!(send.await.is_none());
    tokio::time::resume();
    assert_eq!(rx.len(), 0);
    f.dispatcher.shutdown().await;
    let [deadline, finished] = send_events(&f, logs).await;
    assert_eq!(deadline["phase"], "queue_reconcile");
    assert_eq!(finished["outcome"], "admission_timeout");
    assert_eq!(finished["elapsed_ms"], 31_000);
}

fn message(id: &str) -> Value {
    json!({
        "type":"send_agent_message_request", "agentId":id, "requestId":"first",
        "messageId":"once", "text":"offline", "sendAckTimeoutMs":u64::MAX
    })
}

#[test]
fn slow_queue_write_reports_unknown_then_finishes_once_after_disconnect() {
    check_slow_write("queue_write");
}

#[test]
fn slow_timeline_write_reports_unknown_then_finishes_once_after_disconnect() {
    check_slow_write("timeline_write");
}

fn check_slow_write(phase: &str) {
    tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let f = Fixture::new("").await;
            let logs = control_log(&f).await;
            let runs = f.dispatcher.provider_runs();
            // Warm both readers so the receipt lookup needs no disk scan.
            let queue = runs.queue();
            assert!(queue.list(&f.agent).await.unwrap().is_empty());
            runs.inner.timeline.publish(&f.agent, json!({
                "type":"timeline","provider":"claude","item":{"type":"assistant_message","text":"earlier"}
            })).await.unwrap();
            let (out, mut rx) = SessionOutput::channel(2);
            let session = SessionContext::new(out, false);
            let mut request = message(&f.agent);
            if phase == "queue_write" {
                request["activeTurnBehavior"] = json!("queue");
            }
            let mut send = Box::pin(f.dispatcher.dispatch_session(request.clone(), &session));
            if phase == "timeline_write" {
                // Drive the interrupt and rewind checks through process admission.
                // Its control read precedes the gate on the single blocking thread.
                timeout(Duration::from_secs(5), async {
                    while runs.admission_snapshot()["inflight"] == 0 {
                        assert!(poll!(&mut send).is_pending());
                        tokio::task::yield_now().await;
                    }
                }).await.expect("send never reached timeline admission");
            }
            let (ready, wait) = oneshot::channel();
            let (release, blocked) = std::sync::mpsc::channel();
            let disk = tokio::task::spawn_blocking(move || {
                ready.send(()).unwrap();
                blocked.recv_timeout(Duration::from_secs(10)).unwrap();
            });
            wait.await.unwrap();
            if phase == "queue_write" {
                timeout(Duration::from_secs(5), async {
                    loop {
                        assert!(poll!(&mut send).is_pending());
                        if poll!(Box::pin(queue.list(&f.agent))).is_pending() {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                }).await.expect("enqueue did not acquire the queue cell");
            } else {
                assert!(poll!(&mut send).is_pending());
                tokio::task::yield_now().await;
            }
            assert_eq!(rx.len(), 0);
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(21)).await;
            assert!(poll!(&mut send).is_pending());
            tokio::time::resume();
            let SessionFrame::Json(error) = rx.try_recv().unwrap() else {
                panic!("missing ambiguous write response");
            };
            assert_eq!(error["type"], "rpc_error");
            assert_eq!(error["payload"]["code"], "SEND_ACK_TIMEOUT");
            assert!(error["payload"]["error"].as_str().unwrap().contains(phase));
            assert!(error["payload"].get("accepted").is_none());
            assert!(poll!(Box::pin(runs.inner.agent_locks.lock(f.agent.clone()))).is_pending());
            session.shutdown();
            release.send(()).unwrap();
            disk.await.unwrap();
            assert!(timeout(Duration::from_secs(10), send).await.unwrap().is_none());
            assert_eq!(rx.len(), 0);
            request["requestId"] = json!("retry");
            let replay = f.dispatcher.dispatch(request).await;
            assert_eq!(replay["payload"]["messageId"], "once");
            assert_eq!(replay["payload"]["accepted"], true);
            assert_eq!(f.logs("prompt").await.len(), 1);
            assert!(queue.list(&f.agent).await.unwrap().is_empty());
            f.dispatcher.shutdown().await;
            f.reaped().await;
            let [deadline, finished] = send_events(&f, logs).await;
            assert_eq!(deadline["outcome"], "outcome_unknown");
            assert_eq!(deadline["phase"], phase);
            assert_eq!(finished["outcome"], "accepted");
            assert_eq!(finished["phase"], phase);
            assert!(finished["phase_ms"].as_u64().unwrap() >= 21_000);
        });
}

async fn wait_for_capacity(
    runs: &ProviderRuns,
    mut send: std::pin::Pin<&mut impl Future<Output = Option<Value>>>,
) {
    timeout(Duration::from_secs(10), async {
        loop {
            assert!(poll!(&mut send).is_pending());
            if runs.admission_snapshot()["queued"] == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("send never reached the process queue");
}

#[tokio::test]
async fn process_deadline_releases_the_waiter_without_admitting_or_launching_later() {
    let f = Fixture::with_limit(1, "").await;
    let runs = f.dispatcher.provider_runs();
    let slot = runs.inner.processes.clone().try_acquire_owned().unwrap();
    let before = f.dispatcher.storage().agents.get(&f.agent).unwrap();
    let (out, rx) = SessionOutput::channel(2);
    let session = SessionContext::new(out, false);
    let mut send = Box::pin(f.dispatcher.dispatch_session(message(&f.agent), &session));
    wait_for_capacity(&runs, send.as_mut()).await;
    // Even an oversized client budget cannot extend admission to the legacy 30s.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(20)).await;
    let response = send.await.unwrap();
    tokio::time::resume();
    assert_eq!(response["type"], "rpc_error");
    assert_eq!(response["payload"]["code"], "SEND_ADMISSION_TIMEOUT");
    assert!(
        response["payload"]["error"]
            .as_str()
            .unwrap()
            .contains("process_admission")
    );
    assert_eq!(rx.len(), 0);
    assert_eq!(runs.admission_snapshot()["queued"], 0);
    drop(slot);
    assert_eq!(runs.inner.processes.available_permits(), 1);
    assert!(runs.queue().list(&f.agent).await.unwrap().is_empty());
    f.assert_source_unchanged(&before).await;
    assert!(f.logs("spawn").await.is_empty());
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn durable_queue_ack_survives_disconnect_and_retry_with_a_new_deadline() {
    let f = Fixture::with_limit(1, "").await;
    let runs = f.dispatcher.provider_runs();
    let slot = runs.inner.processes.clone().try_acquire_owned().unwrap();
    let (out, mut rx) = SessionOutput::channel(2);
    let session = SessionContext::new(out, false);
    let mut request = message(&f.agent);
    request["activeTurnBehavior"] = json!("queue");
    let mut send = Box::pin(f.dispatcher.dispatch_session(request.clone(), &session));
    wait_for_capacity(&runs, send.as_mut()).await;
    assert_eq!(rx.len(), 0);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(20)).await;
    assert!(poll!(&mut send).is_pending());
    tokio::time::resume();
    let SessionFrame::Json(receipt) = rx.try_recv().unwrap() else {
        panic!("missing pending receipt");
    };
    assert_eq!(receipt["type"], "send_agent_message_response");
    let payload = &receipt["payload"];
    assert_eq!(payload["requestId"], "first");
    assert_eq!(payload["messageId"], "once");
    assert_eq!(payload["accepted"], true);
    assert_eq!(payload["deliveryStatus"], "queued");
    assert_eq!(payload["activeTurnBehavior"], "queue");
    assert_eq!(payload["startupPending"], true);
    let disk = DurableQueue::new(f.home.path().join("agent-queues"));
    let pending = disk.list(&f.agent).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].id, "once");
    assert!(f.logs("spawn").await.is_empty());
    session.shutdown();
    drop(slot);
    assert_eq!(timeout(Duration::from_secs(10), send).await.unwrap(), None);
    assert_eq!(rx.len(), 0);
    assert!(runs.queue().list(&f.agent).await.unwrap().is_empty());

    let (out, rx) = SessionOutput::channel(2);
    let next = SessionContext::new(out, false);
    request["requestId"] = json!("retry");
    request["sendAckTimeoutMs"] = json!(10_000);
    let replay = f
        .dispatcher
        .dispatch_session(request.clone(), &next)
        .await
        .unwrap();
    assert_eq!(replay["payload"]["accepted"], true);
    assert_eq!(replay["payload"]["messageId"], "once");
    assert!(replay["payload"].get("startupPending").is_none());
    request["text"] = json!("different");
    let conflict = f.dispatcher.dispatch_session(request, &next).await.unwrap();
    assert_eq!(conflict["payload"]["accepted"], false);
    assert_eq!(rx.len(), 0);
    assert_eq!(f.logs("prompt").await.len(), 1);
    f.dispatcher.shutdown().await;
    f.reaped().await;
}

async fn pi_fixture(fault: &str) -> Fixture {
    let f = Fixture::new(fault).await;
    f.dispatcher
        .storage()
        .agents
        .update(&f.agent, |record| {
            record.provider = "pi".into();
            Ok(())
        })
        .await
        .unwrap();
    f.dispatcher
        .manager()
        .restore_provider(&f.agent, "pi")
        .await
        .unwrap();
    f
}

async fn assert_durable_receipt(f: &Fixture, receipt: &Value) {
    assert_eq!(receipt["payload"]["accepted"], true);
    assert_eq!(receipt["payload"]["startupPending"], true);
    assert_eq!(receipt["payload"]["messageId"], "once");
    // The receipt must already be on disk while startup is still blocked.
    let saved = f
        .dispatcher
        .storage()
        .timelines
        .tail(&f.agent, 10)
        .await
        .unwrap();
    let mut messages = saved
        .rows
        .iter()
        .filter(|row| row.entry.item["type"] == "user_message");
    assert_eq!(
        messages.next().unwrap().entry.item["clientMessageId"],
        receipt["payload"]["messageId"]
    );
    assert!(messages.next().is_none());
}

#[tokio::test]
async fn no_wait_send_acknowledges_before_a_followup_stop_times_out_in_codex_handshake() {
    let f = Fixture::with_provider("codex", "hang", ProviderLaunchConfig::default()).await;
    let logs = control_log(&f).await;
    f.dispatcher.set_provider_log(logs.handle());
    let (out, mut rx) = SessionOutput::channel(2);
    let session = SessionContext::new(out, false);
    let mut request = message(&f.agent);
    request["requestId"] = json!("cli-101-1");
    let mut send = Box::pin(f.dispatcher.dispatch_session(request.clone(), &session));
    timeout(Duration::from_secs(5), async {
        while f.logs("descendant").await.is_empty() {
            assert!(poll!(&mut send).is_pending());
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("offline Codex peer did not reach the handshake");

    // The 20s receipt must precede the caller's 30s watchdog, even though
    // the send still owns the agent lock for the 45s handshake.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(20)).await;
    assert!(poll!(&mut send).is_pending());
    tokio::time::resume();
    let SessionFrame::Json(receipt) = rx.try_recv().unwrap() else {
        panic!("missing handshake receipt");
    };
    assert_eq!(receipt["payload"]["requestId"], "cli-101-1");
    assert_durable_receipt(&f, &receipt).await;
    session.shutdown();

    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(10)).await;
    assert!(poll!(&mut send).is_pending());
    let stop = f.dispatcher.dispatch(json!({
        "type":"cancel_agent_request", "agentId":f.agent, "requestId":"cli-102-1"
    }));
    let stopped = tokio::select! {
        _ = &mut send => panic!("handshake finished before the stop deadline"),
        result = timeout(Duration::from_secs(9), stop) => result.unwrap(),
    };
    assert_eq!(stopped["payload"]["code"], "STOP_TIMEOUT");
    assert!(
        stopped["payload"]["error"]
            .as_str()
            .unwrap()
            .contains("agent_lock")
    );
    tokio::time::advance(Duration::from_secs(8)).await;
    tokio::time::resume();
    assert_eq!(timeout(Duration::from_secs(5), send).await.unwrap(), None);
    assert_eq!(rx.len(), 0);

    // A new session must be able to reacquire the lock and replay the durable
    // receipt after the handshake fails, without starting another provider.
    let (out, retry_rx) = SessionOutput::channel(2);
    let retry_session = SessionContext::new(out, false);
    request["requestId"] = json!("cli-103-1");
    let replay = timeout(
        Duration::from_secs(5),
        f.dispatcher.dispatch_session(request, &retry_session),
    )
    .await
    .expect("retry stalled after handshake cleanup")
    .unwrap();
    assert_eq!(replay["payload"]["requestId"], "cli-103-1");
    assert_eq!(replay["payload"]["accepted"], true);
    assert_eq!(
        replay["payload"]["messageId"],
        receipt["payload"]["messageId"]
    );
    assert!(replay["payload"].get("startupPending").is_none());
    assert_eq!(retry_rx.len(), 0);
    let history = f
        .dispatcher
        .storage()
        .timelines
        .tail(&f.agent, 10)
        .await
        .unwrap();
    f.dispatcher.shutdown().await;
    f.reaped().await;
    assert_eq!(f.logs("spawn").await.len(), 1);
    assert!(f.logs("prompt").await.is_empty());

    let [ack, pending, started, timed_out, failed, startup, finished] =
        logged_events(&f, logs).await;
    assert_eq!(ack["event"], "agent_send_ack");
    assert_eq!(ack["outcome"], "admitted");
    assert!((20_000..30_000).contains(&ack["elapsed_ms"].as_u64().unwrap()));
    assert_eq!(pending["event"], "agent_send_pending");
    assert!(pending["elapsed_ms"].as_u64().unwrap() >= 30_000);
    assert!(timed_out["phase_ms"].as_u64().unwrap() >= 8_000);
    for (event, outcome) in [
        (started, "started"),
        (timed_out, "timeout"),
        (failed, "failed"),
    ] {
        assert_eq!(event["event"], "agent_stop");
        assert_eq!(event["agent_id"], f.agent);
        assert_eq!(event["request_id"], "cli-102-1");
        assert_eq!(event["phase"], "agent_lock");
        assert_eq!(event["outcome"], outcome);
    }
    assert_eq!(finished["event"], "agent_send_finished");
    assert_eq!(finished["outcome"], "failed");
    assert!(finished["phase_ms"].as_u64().unwrap() >= 45_000);
    for event in [ack, pending, finished] {
        assert_eq!(event["agent_id"], f.agent);
        assert_eq!(event["request_id"], receipt["payload"]["requestId"]);
        assert_eq!(event["phase"], "provider_handshake");
    }

    // The startup log has no agent ID. Link it to the admitted message via
    // the persisted turn and its failure diagnostic after the CLI disconnects.
    assert_eq!(startup["event"], "provider_startup_failed");
    assert_eq!(startup["provider"], "codex");
    assert_eq!(startup["stage"], "handshake");
    assert_eq!(startup["category"], "timeout");
    let correlation = startup["correlation_id"].as_str().unwrap();
    let [admitted, failure] = history.rows.as_slice() else {
        panic!("expected one admitted message and its startup failure");
    };
    assert_eq!(
        admitted.entry.item["clientMessageId"],
        receipt["payload"]["messageId"]
    );
    assert_eq!(
        failure.entry.extra["turnId"],
        admitted.entry.extra["turnId"]
    );
    assert_eq!(failure.entry.item["type"], "error");
    assert_eq!(
        failure.entry.item["message"],
        format!("Provider startup failed [timeout; correlation_id={correlation}]")
    );
}

#[tokio::test]
async fn no_wait_send_acknowledges_pi_in_the_startup_queue_before_spawn() {
    let f = pi_fixture("").await;
    let logs = control_log(&f).await;
    let runs = f.dispatcher.provider_runs();
    let slots = &runs.inner.startup_processes;
    let capacity = slots.available_permits();
    let held = slots.try_acquire_many(capacity as u32).unwrap();
    let (out, mut rx) = SessionOutput::channel(2);
    let session = SessionContext::new(out, false);
    let mut request = message(&f.agent);
    request["sendAckTimeoutMs"] = json!(2_000);
    let mut send = Box::pin(f.dispatcher.dispatch_session(request, &session));
    // Hold only startup capacity. A process permit must still be available
    // for the durable admission that precedes the handshake.
    let frame = tokio::select! {
        _ = &mut send => panic!("send finished before a startup slot was released"),
        result = timeout(Duration::from_secs(5), rx.recv()) => result.unwrap().unwrap(),
    };
    let SessionFrame::Json(receipt) = frame else {
        panic!("missing startup queue receipt");
    };
    assert_durable_receipt(&f, &receipt).await;
    assert!(f.logs("spawn").await.is_empty());
    assert_eq!(runs.admission_snapshot()["inflight"], 1);
    session.shutdown();
    drop(held);
    assert!(
        timeout(Duration::from_secs(5), send)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(rx.len(), 0);
    assert_eq!(slots.available_permits(), capacity);
    f.dispatcher.shutdown().await;
    f.reaped().await;
    assert_eq!(f.logs("spawn").await.len(), 1);
    assert_eq!(f.logs("prompt").await.len(), 1);
    let [deadline, finished] = send_events(&f, logs).await;
    assert_eq!(deadline["phase"], "startup_queue");
    assert_eq!(deadline["outcome"], "admitted");
    assert_eq!(finished["outcome"], "accepted");
}

#[tokio::test]
async fn no_wait_send_rejects_invalid_pi_identity_before_cleanup_finishes() {
    let f = pi_fixture("pi-identity").await;
    let logs = control_log(&f).await;
    let runs = f.dispatcher.provider_runs();
    let slots = &runs.inner.startup_processes;
    let capacity = slots.available_permits();
    let (out, mut rx) = SessionOutput::channel(2);
    let session = SessionContext::new(out, false);
    let mut send = Box::pin(f.dispatcher.dispatch_session(message(&f.agent), &session));

    // The peer omits its session ID. The poll that releases the startup
    // permit also rejects that identity and starts joining the Pi actor.
    timeout(Duration::from_secs(5), async {
        for expected in [capacity - 1, capacity] {
            loop {
                assert!(poll!(&mut send).is_pending());
                if slots.available_permits() == expected {
                    break;
                }
                sleep(Duration::from_millis(5)).await;
            }
        }
    })
    .await
    .unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(21)).await;
    assert!(poll!(&mut send).is_pending());
    tokio::time::resume();
    let SessionFrame::Json(response) = rx.try_recv().unwrap() else {
        panic!("missing Pi validation failure");
    };
    assert_eq!(response["payload"]["accepted"], false);
    assert!(response["payload"].get("startupPending").is_none());
    assert!(
        response["payload"]["error"]
            .as_str()
            .unwrap()
            .contains("Provider startup failed")
    );
    session.shutdown();
    assert!(
        timeout(Duration::from_secs(5), send)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(rx.len(), 0);
    f.dispatcher.shutdown().await;
    f.reaped().await;
    assert!(f.logs("prompt").await.is_empty());
    let [deadline, finished] = send_events(&f, logs).await;
    assert_eq!(deadline["phase"], "failure_cleanup");
    assert_eq!(deadline["outcome"], "startup_failed");
    assert_eq!(finished["outcome"], "failed");
}

#[tokio::test]
async fn no_wait_send_distinguishes_pi_resume_from_a_fresh_handshake() {
    for phase in ["provider_handshake", "resume_handshake"] {
        let f = pi_fixture("").await;
        if phase == "resume_handshake" {
            let mut prior = f.prepare_pi().await.unwrap();
            prior.session.close().await.unwrap();
            f.dispatcher
                .storage()
                .agents
                .update(&f.agent, |record| {
                    record
                        .extra
                        .insert("providerResume".into(), prior.persistence);
                    Ok(())
                })
                .await
                .unwrap();
        }
        let peer = f.home.path().join("pi-peer");
        let script = std::fs::read_to_string(&peer).unwrap().replace(
            r#"        if kind == "get_state":"#,
            r#"        if kind == "get_state":
            log("prompt_pending")
            wait_gate("wait-gate:" + str(Path(__file__).with_name("read-gate")))"#,
        );
        std::fs::write(peer, script).unwrap();
        check_pending_pi(f, "offline".into(), phase).await;
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn no_wait_send_distinguishes_a_blocked_pi_prompt_write_from_first_turn() {
    let f = pi_fixture("").await;

    // Let get_state complete, then hold a real pipe smaller than the prompt.
    // Wait for the first bytes so the deadline cannot land in the handshake.
    let peer = f.home.path().join("pi-peer");
    let script = std::fs::read_to_string(&peer).unwrap().replace(
        "for line in sys.stdin:",
        "import fcntl, select\nfcntl.fcntl(sys.stdin, fcntl.F_SETPIPE_SZ, 4096)\nfor line in sys.stdin:",
    ).replace(
        r#"        elif kind == "prompt":"#,
        r#"            if select.select([sys.stdin], [], [], 5)[0]:
                log("prompt_pending")
                wait_gate("wait-gate:" + str(Path(__file__).with_name("read-gate")))
        elif kind == "prompt":"#,
    );
    std::fs::write(peer, script).unwrap();
    check_pending_pi(f, "x".repeat(128 * 1024), "prompt_submit").await;
}

#[tokio::test]
async fn no_wait_send_reports_first_turn_after_pi_reads_the_prompt() {
    let f = pi_fixture("").await;
    let peer = f.home.path().join("pi-peer");
    let script = std::fs::read_to_string(&peer).unwrap().replace(
        r#"            pi_reply(message, {"agentInvoked": True})"#,
        r#"            log("prompt_pending")
            wait_gate("wait-gate:" + str(Path(__file__).with_name("read-gate")))
            pi_reply(message, {"agentInvoked": True})"#,
    );
    std::fs::write(peer, script).unwrap();
    check_pending_pi(f, "offline".into(), "first_turn").await;
}

async fn check_pending_pi(f: Fixture, prompt: String, phase: &str) {
    let logs = control_log(&f).await;
    let (out, mut rx) = SessionOutput::channel(2);
    let session = SessionContext::new(out, false);
    let mut request = message(&f.agent);
    request["text"] = json!(prompt);
    let budget_ms = 3_000;
    request["sendAckTimeoutMs"] = json!(budget_ms);
    let mut send = Box::pin(f.dispatcher.dispatch_session(request, &session));
    timeout(Duration::from_secs(5), async {
        while f.logs("prompt_pending").await.is_empty() {
            assert!(poll!(&mut send).is_pending());
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("Pi did not reach the gate");
    // The peer can read the prompt while the dispatcher still needs a poll
    // to observe the completed write and begin waiting for its response.
    assert!(poll!(&mut send).is_pending());
    assert_eq!(rx.len(), 0);
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(budget_ms + 1)).await;
    assert!(poll!(&mut send).is_pending());
    tokio::time::resume();
    let SessionFrame::Json(receipt) = rx.try_recv().unwrap() else {
        panic!("missing durable receipt during {phase}");
    };
    assert_durable_receipt(&f, &receipt).await;
    assert_eq!(
        f.logs("prompt").await.len(),
        usize::from(phase == "first_turn")
    );
    session.shutdown();
    std::fs::write(f.home.path().join("read-gate"), b"go").unwrap();
    assert!(
        timeout(Duration::from_secs(5), send)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(rx.len(), 0);
    f.dispatcher.shutdown().await;
    f.reaped().await;
    let prompts = f.logs("prompt").await;
    assert_eq!(prompts.len(), 1);
    assert!(prompts[0]["text"] == prompt);
    let [deadline, finished] = send_events(&f, logs).await;
    assert_eq!(deadline["phase"], phase);
    assert_eq!(deadline["outcome"], "admitted");
    assert!(deadline["phase_ms"].as_u64().unwrap() >= budget_ms);
    assert_eq!(finished["phase"], phase);
    assert_eq!(finished["outcome"], "accepted");
}

#[tokio::test]
async fn first_turn_timeout_observed_at_ack_deadline_is_not_reported_as_pending() {
    let f = Fixture::new("").await;
    let logs = control_log(&f).await;
    // Keep the real codec process alive without sending message_start.
    let peer = f.home.path().join("claude-peer");
    let script = std::fs::read_to_string(&peer).unwrap().replace(
        r#"log("prompt", text=text)"#,
        r#"log("waiting_start"); signal.pause()"#,
    );
    std::fs::write(peer, script).unwrap();
    let (out, mut rx) = SessionOutput::channel(2);
    let session = SessionContext::new(out, false);
    let mut send = Box::pin(f.dispatcher.dispatch_session(message(&f.agent), &session));
    timeout(Duration::from_secs(5), async {
        while f.logs("waiting_start").await.is_empty() {
            assert!(poll!(&mut send).is_pending());
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    // Both timers are ready on the same poll. The first-turn timeout is
    // observed before the acknowledgement timer, but cleanup still has to join.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(21)).await;
    assert!(poll!(&mut send).is_pending());
    tokio::time::resume();
    let SessionFrame::Json(response) = rx.try_recv().unwrap() else {
        panic!("missing first-turn failure");
    };
    session.shutdown();
    assert!(
        timeout(Duration::from_secs(10), send)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(rx.len(), 0);
    f.dispatcher.shutdown().await;
    f.reaped().await;
    let [deadline, finished] = send_events(&f, logs).await;
    assert_eq!(deadline["phase"], "failure_cleanup");
    assert_eq!(deadline["outcome"], "startup_failed");
    assert_eq!(finished["outcome"], "failed");
    assert_eq!(finished["phase"], "first_turn");
    assert!(finished["phase_ms"].as_u64().unwrap() >= 21_000);
    let payload = &response["payload"];
    assert_eq!(payload["accepted"], false);
    assert!(payload.get("startupPending").is_none());
    assert!(
        payload["error"]
            .as_str()
            .unwrap()
            .contains("Provider startup failed")
    );
}

#[tokio::test]
async fn immediate_startup_failure_preserves_the_provider_error_without_a_pending_receipt() {
    let f = Fixture::new("turn-claude").await;
    let (out, rx) = SessionOutput::channel(2);
    let session = SessionContext::new(out, false);
    let response = f
        .dispatcher
        .dispatch_session(message(&f.agent), &session)
        .await
        .unwrap();
    assert_eq!(response["type"], "send_agent_message_response");
    assert_eq!(response["payload"]["accepted"], false);
    assert!(
        response["payload"]["error"]
            .as_str()
            .unwrap()
            .contains("Provider startup failed")
    );
    assert_eq!(rx.len(), 0);
    assert_eq!(f.logs("rejected_prompt").await.len(), 1);
    f.dispatcher.shutdown().await;
    f.reaped().await;
}
