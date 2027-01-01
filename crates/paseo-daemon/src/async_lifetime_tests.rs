//! Linux-only, real multi-thread dispatcher, writer, process and semaphore regressions.
use super::*;
use crate::durable_timeline::LiveTimeline;
use futures_util::FutureExt;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
};

struct Replay {
    f: Fixture,
    gates: UnixListener,
    live: LiveTimeline,
    terminals: Vec<(String, String)>,
}

impl Replay {
    async fn open() -> Self {
        Self::with_idle(PROVIDER_TOOL_IDLE_TIMEOUT).await
    }
    async fn with_idle(idle: Duration) -> Self {
        assert_eq!(ProviderLaunchConfig::default().max_processes, 64);
        let mut f = Fixture::with_limits(1, "", idle).await;
        // Use precisely the dispatcher-owned registry, not the separate preparation fixture.
        f.runs = f.dispatcher.provider_runs();
        let gates = UnixListener::bind(f.home.path().join("gate")).unwrap();
        let path = f.home.path().join("claude-peer");
        let peer = std::fs::read_to_string(&path).unwrap()
            .replace("def wait_gate(text):", concat!(include_str!("../tests/fixtures/async_lifetime_gate.py"), "\ndef wait_gate(text):\n    if text.startswith('audit:'):\n        audit_gate(text)"))
            .replace("            # A Claude turn is admitted", "            if text == 'before-start':\n                audit_gate(text)\n            # A Claude turn is admitted");
        std::fs::write(path, peer).unwrap();
        let live = f
            .runs
            .inner
            .timeline
            .subscribe(&f.agent, None)
            .await
            .unwrap();
        Self {
            f,
            gates,
            live,
            terminals: vec![],
        }
    }
    fn send(&self, id: &str, text: &str, behavior: &str) -> JoinHandle<Value> {
        let dispatcher = self.f.dispatcher.clone();
        let request = json!({"type":"send_agent_message_request","requestId":id,"agentId":self.f.agent,"messageId":id,"text":text,"activeTurnBehavior":behavior});
        tokio::spawn(async move { dispatcher.dispatch(request).await })
    }
    async fn gate(&self, expected: &str) -> UnixStream {
        let (mut stream, _) = self.gates.accept().await.unwrap();
        let mut text = vec![0; expected.len() + 1];
        stream.read_exact(&mut text).await.unwrap();
        assert_eq!(text, format!("{expected}\n").as_bytes());
        stream
    }
    async fn event(&mut self, kind: &str) -> String {
        loop {
            let frame = self.live.recv().await.unwrap();
            let event = &frame["payload"]["event"];
            let name = event["type"].as_str().unwrap();
            if matches!(name, "turn_completed" | "turn_failed" | "turn_canceled") {
                if name == "turn_failed" {
                    assert_eq!(event["code"], "WORKER_LIVENESS_TIMEOUT");
                }
                self.terminals.push((
                    event["turnId"].as_str().unwrap().to_owned(),
                    name.to_owned(),
                ));
                assert_eq!(name, kind, "unexpected terminal");
            }
            if name == kind {
                return event["turnId"].as_str().unwrap().to_owned();
            }
        }
    }
    async fn cancel(&self) {
        let response = self
            .f
            .dispatcher
            .dispatch(json!({
                "type":"cancel_agent_request", "requestId":"stop", "agentId":self.f.agent
            }))
            .await;
        assert_eq!(response["type"], "cancel_agent_response", "{response}");
        assert_eq!(response["payload"]["error"], Value::Null);
    }

    async fn token(&self) -> RunToken {
        self.f
            .runs
            .inner
            .active
            .read(&self.f.agent, |run| run.unwrap().token)
            .await
    }

    async fn stale(&self, old: RunToken, turn: &str) {
        let id = &self.f.agent;
        let inner = &self.f.runs.inner;
        let before = self.token().await;
        assert_ne!(before, old);
        let record = inner.storage.agents.get(id).unwrap();
        let timeline = &inner.timeline;
        let stale = json!({"type":"timeline", "provider":"claude", "turnId":turn,
            "item":{"type":"assistant_message", "text":"stale"}});
        assert_eq!(
            timeline.publish_run(id, old, stale).await.unwrap_err().code,
            "STALE_RUN"
        );
        assert_eq!(
            timeline
                .resume_run(id, old, json!({"native_id":"stale"}))
                .await
                .unwrap_err()
                .code,
            "STALE_RUN"
        );
        let done = json!({"type":"turn_completed", "provider":"claude", "turnId":turn});
        assert_eq!(
            timeline.finish_run(id, old, done).await.unwrap_err().code,
            "STALE_RUN"
        );
        timeline
            .cancel_if_turn(id, Some(turn.into()))
            .await
            .unwrap();
        self.f.runs.clone().drain_next_queued(id.clone(), old).await;
        assert_eq!(inner.storage.agents.get(id).unwrap(), record);
        assert_eq!(self.token().await, before);
        self.f
            .dispatcher
            .manager()
            .validate_run(id, before)
            .await
            .unwrap();
        assert_eq!(inner.processes.available_permits(), 0);
        assert_eq!(self.f.runs.admission_snapshot()["inflight"], 1);
    }

    async fn settled(&mut self, count: usize) {
        let inner = &self.f.runs.inner;
        while inner.active.read(&self.f.agent, |r| r.is_some()).await {
            tokio::task::yield_now().await;
        }
        let ledger = self.f.runs.admission_snapshot();
        assert_eq!(ledger["queued"], 0);
        assert_eq!(ledger["inflight"], 0);
        assert_eq!(ledger["total_admitted"], count);
        assert_eq!(inner.processes.available_permits(), 1);
        assert_eq!(inner.startup_processes.available_permits(), 1);
        assert_eq!(
            self.f
                .dispatcher
                .manager()
                .get(&self.f.agent)
                .await
                .unwrap()
                .phase,
            AgentPhase::Idle
        );
        assert_eq!(
            inner.storage.agents.get(&self.f.agent).unwrap().last_status,
            if self.terminals.last().unwrap().1 == "turn_failed" {
                "error"
            } else {
                "idle"
            }
        );
        // No outstanding driver or pending writer command remains. Catch
        // duplicate terminals even on the last generation, without a sleep.
        assert_eq!(self.terminals.len(), count);
        assert!(
            self.live.recv().now_or_never().is_none(),
            "extra event after settlement"
        );
        let leaders = self.f.logs("spawn").await;
        assert_eq!(leaders.len(), count);
        let descendants = self.f.logs("descendant").await;
        let reaped = leaders.len() + descendants.len();
        for row in leaders.into_iter().chain(descendants) {
            let pid = row["pid"].as_u64().unwrap();
            while Path::new(&format!("/proc/{pid}")).try_exists().unwrap() {
                tokio::task::yield_now().await;
            }
        }
        eprintln!(
            "settled terminal={} admitted={} queued={} inflight={} permits={} startup={} reaped={reaped}",
            self.terminals.last().unwrap().1,
            ledger["total_admitted"],
            ledger["queued"],
            ledger["inflight"],
            inner.processes.available_permits(),
            inner.startup_processes.available_permits()
        );
    }
}

async fn completion(seed: u8, cancel_first: bool) {
    let order = if cancel_first {
        "cancel>finish"
    } else {
        "finish>cancel"
    };
    eprintln!("seed={seed} order={order}>replace>stale>reuse");
    timeout(Duration::from_secs(15), async {
        let mut case = Replay::open().await;
        let response = case.send("old", "audit:tree", "interrupt").await.unwrap();
        assert_eq!(response["payload"]["accepted"], true, "{response}");
        let mut gate = case.gate("audit:tree").await;
        let old = case.token().await;
        let turn = case.event("turn_started").await;
        assert_eq!(case.f.logs("descendant").await.len(), 1);
        if cancel_first {
            case.cancel().await;
            assert_eq!(case.event("turn_canceled").await, turn);
        } else {
            gate.write_all(b"G").await.unwrap();
            assert_eq!(case.event("turn_completed").await, turn);
            case.cancel().await;
        }
        case.settled(1).await;
        let response = case.send("new", "audit:new", "interrupt").await.unwrap();
        assert_eq!(response["payload"]["accepted"], true, "{response}");
        let mut gate = case.gate("audit:new").await;
        let new = case.event("turn_started").await;
        assert_ne!(new, turn);
        case.stale(old, &turn).await;
        gate.write_all(b"G").await.unwrap();
        assert_eq!(case.event("turn_completed").await, new);
        case.settled(2).await;
        assert_eq!(
            case.f.runs.admission_snapshot()["total_cancelled"],
            u8::from(cancel_first)
        );
        case.f.dispatcher.shutdown().await;
    })
    .await
    .expect("cancel/finish or replacement did not settle");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_before_finish() {
    completion(3, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finish_before_cancel() {
    completion(4, false).await;
}

async fn retry(seed: u8, cancel_first: bool) {
    let order = if cancel_first {
        "cancel>retry"
    } else {
        "retry>cancel"
    };
    eprintln!("seed={seed} order=claim>abort-rpc>{order}>promote>stale>reuse");
    timeout(Duration::from_secs(15), async {
        let mut case = Replay::open().await;
        let response = case.send("old", "audit:old", "interrupt").await.unwrap();
        assert_eq!(response["payload"]["accepted"], true, "{response}");
        let _old_gate = case.gate("audit:old").await;
        let old = case.token().await;
        let turn = case.event("turn_started").await;
        let response = case.send("retry", "audit:retry", "queue").await.unwrap();
        assert_eq!(
            response["payload"]["deliveryStatus"], "queued",
            "{response}"
        );
        if cancel_first {
            // Force the driver to exit before the stop owner can finish holding
            // the queue. Its fallback EOF must not win the terminal race.
            let inner = &case.f.runs.inner;
            let id = &case.f.agent;
            let stalled = inner.queues.stall_for_test(id).await.unwrap();
            tokio::join!(case.cancel(), async {
                while !inner
                    .active
                    .read(id, |r| r.unwrap().task.is_finished())
                    .await
                {
                    tokio::task::yield_now().await;
                }
                drop(stalled);
            });
        } else {
            case.cancel().await;
        }
        assert_eq!(case.event("turn_canceled").await, turn);
        case.settled(1).await;

        let runs = case.f.runs.clone();
        let id = case.f.agent.clone();
        let request = json!({"agentId":id, "messageId":"retry"});
        // Expose the dispatching-without-receipt window using the real
        // admission semaphore. Drop that RPC only after the queue commit.
        let slot = runs.inner.processes.clone().try_acquire_owned().unwrap();
        let promote = {
            let (runs, id, request) = (runs.clone(), id.clone(), request.clone());
            tokio::spawn(async move {
                let _lock = runs.inner.agent_locks.lock(id).await;
                runs.promote_queue(&request).await
            })
        };
        while runs.admission_snapshot()["queued"] != 1 {
            assert!(!promote.is_finished());
            tokio::task::yield_now().await;
        }
        promote.abort();
        assert!(promote.await.unwrap_err().is_cancelled());
        assert_eq!(runs.admission_snapshot()["queued"], 0);
        drop(slot);
        let queue = &runs.inner.queues;
        let pending = queue.list(&id).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert!(pending[0].dispatching);
        if cancel_first {
            case.cancel().await;
        }
        {
            let _lock = runs.inner.agent_locks.lock(id.clone()).await;
            runs.reconcile_queue(&id).await.unwrap();
        }
        if !cancel_first {
            case.cancel().await;
        }
        let reopened = DurableQueue::new(case.f.home.path().join("agent-queues"));
        for q in [queue.as_ref(), &reopened] {
            let items = q.list(&id).await.unwrap();
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].id, "retry");
            assert_eq!(items[0].seq, pending[0].seq);
            assert!(items[0].held && !items[0].dispatching && !items[0].urgent);
            assert!(q.claim_batch(&id, None).await.unwrap().is_empty());
        }
        {
            let _lock = runs.inner.agent_locks.lock(id.clone()).await;
            let response = runs.promote_queue(&request).await.unwrap();
            assert_eq!(response["dispatchedIds"], json!(["retry"]));
        }
        let mut gate = case.gate("audit:retry").await;
        let new = case.event("turn_started").await;
        assert_ne!(new, turn);
        case.stale(old, &turn).await;
        let replay = case.send("retry", "audit:retry", "queue").await.unwrap();
        assert_eq!(replay["payload"]["accepted"], true, "{replay}");
        assert!(
            replay["payload"]["guidance"].is_string(),
            "receipt not replayed"
        );
        gate.write_all(b"G").await.unwrap();
        assert_eq!(case.event("turn_completed").await, new);
        case.settled(2).await;
        assert_eq!(case.f.logs("prompt").await.len(), 2);
        assert!(queue.list(&id).await.unwrap().is_empty());
        assert!(
            DurableQueue::new(case.f.home.path().join("agent-queues"))
                .list(&id)
                .await
                .unwrap()
                .is_empty()
        );
        case.f.dispatcher.shutdown().await;
    })
    .await
    .expect("cancel/retry did not settle");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_before_retry() {
    retry(5, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_before_cancel() {
    retry(6, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_timeout_before_late_callback() {
    eprintln!("seed=11 order=idle-timeout>replace>stale>reuse");
    timeout(Duration::from_secs(15), async {
        let mut case = Replay::with_idle(Duration::from_secs(2)).await;
        let response = case.send("old", "audit:idle", "interrupt").await.unwrap();
        assert_eq!(response["payload"]["accepted"], true, "{response}");
        let _blocked = case.gate("audit:idle").await;
        let turn = case.event("turn_started").await;
        let token = case.token().await;
        assert_eq!(case.event("turn_failed").await, turn);
        case.settled(1).await;
        let response = case.send("new", "audit:new", "interrupt").await.unwrap();
        assert_eq!(response["payload"]["accepted"], true, "{response}");
        let mut gate = case.gate("audit:new").await;
        let new = case.event("turn_started").await;
        assert_ne!(new, turn);
        case.stale(token, &turn).await;
        gate.write_all(b"G").await.unwrap();
        assert_eq!(case.event("turn_completed").await, new);
        case.settled(2).await;
        case.f.dispatcher.shutdown().await;
    })
    .await
    .expect("timeout recovery deadlocked");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_before_late_registration() {
    eprintln!("seed=10 order=begin>prompt>shutdown>ready>reject");
    timeout(Duration::from_secs(12), async {
        let mut case = Replay::open().await;
        let send = case.send("late", "before-start", "interrupt");
        let mut gate = case.gate("before-start").await;
        let old = case.event("turn_started").await;
        case.f.runs.shutdown().await;
        gate.write_all(b"G").await.unwrap();
        let response = send.await.unwrap();
        let late = case
            .f
            .runs
            .inner
            .active
            .read(&case.f.agent, |run| run.is_some())
            .await;
        // A second shutdown is cleanup for the red path only.
        if late {
            case.f.runs.shutdown().await;
        }
        assert!(!late, "late registration escaped the shutdown sweep");
        assert_eq!(response["payload"]["accepted"], false, "{response}");
        assert_eq!(case.event("turn_canceled").await, old);
        case.settled(1).await;
        case.f.dispatcher.shutdown().await;
    })
    .await
    .expect("late registration deadlocked");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_interrupts_first_turn_admission_and_preserves_the_receipt() {
    let mut case = Replay::open().await;
    let send = case.send("pending", "before-start", "interrupt");
    let _gate = timeout(Duration::from_secs(5), case.gate("before-start"))
        .await
        .unwrap();
    let turn = case.event("turn_started").await;
    // Keep the native acknowledgement blocked past stop. The provider's own
    // startup timeout is five seconds, so waiting for it cannot pass this test.
    timeout(Duration::from_secs(3), case.cancel())
        .await
        .expect("stop waited for first-turn admission under the agent lock");
    let response = send.await.unwrap();
    assert_eq!(response["payload"]["accepted"], false, "{response}");
    assert!(
        response["payload"]["error"]
            .as_str()
            .unwrap()
            .contains("stop")
    );
    assert_eq!(case.event("turn_canceled").await, turn);
    case.settled(1).await;

    let replay = case
        .send("pending", "before-start", "interrupt")
        .await
        .unwrap();
    assert_eq!(replay["payload"]["messageId"], "pending");
    assert!(replay["payload"]["guidance"].is_string());
    let fresh = case.send("fresh", "fresh", "interrupt").await.unwrap();
    assert_eq!(fresh["payload"]["accepted"], true);
    let next = case.event("turn_started").await;
    assert_ne!(next, turn);
    assert_eq!(case.event("turn_completed").await, next);
    case.settled(2).await;
    case.f.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_start_after_begin() {
    eprintln!("seed=8 order=begin>prompt>abort-rpc>cancel>reuse");
    timeout(Duration::from_secs(12), async {
        let mut case = Replay::open().await;
        let send = case.send("dropped", "before-start", "interrupt");
        let _gate = case.gate("before-start").await;
        let old = case.event("turn_started").await;
        assert_eq!(case.f.runs.admission_snapshot()["inflight"], 1);
        send.abort();
        assert!(send.await.unwrap_err().is_cancelled());
        let canceled = timeout(Duration::from_secs(4), case.event("turn_canceled"))
            .await
            .expect("RPC dropped after durable Begin left Running without a driver");
        assert_eq!(canceled, old);
        case.settled(1).await;
        let response = case.send("fresh", "fresh", "interrupt").await.unwrap();
        assert_eq!(response["payload"]["accepted"], true, "{response}");
        let new = case.event("turn_started").await;
        assert_ne!(new, old);
        assert_eq!(case.event("turn_completed").await, new);
        case.settled(2).await;
        case.f.dispatcher.shutdown().await;
    })
    .await
    .expect("dropped startup deadlocked");
}

#[path = "cancel_receipt_boundary_tests.rs"]
mod cancel_receipt_boundary_tests;

#[path = "drain_boundary_tests.rs"]
mod drain_boundary_tests;

#[path = "permission_wait_boundary_tests.rs"]
mod permission_wait_boundary_tests;

#[path = "question_cancel_tests.rs"]
mod question_cancel_tests;

#[path = "permission_overflow_tests.rs"]
mod permission_overflow_tests;

#[path = "queue_steer_tests.rs"]
mod queue_steer_tests;

#[path = "commit_failure_lifetime_tests.rs"]
mod commit_failure_lifetime_tests;

#[path = "queue_write_retry_tests.rs"]
mod queue_write_retry_tests;

#[path = "steer_capacity_tests.rs"]
mod steer_capacity_tests;

#[tokio::test]
async fn send_lock_timeout_leaves_no_late_message_or_stop_intent() {
    use futures_util::poll;
    let case = Replay::open().await;
    let f = &case.f;
    let guard = f.runs.inner.agent_locks.lock(f.agent.clone()).await;
    let deadline = Instant::now() + Duration::from_secs(8);
    let mut stop = Box::pin(f.runs.lock_for_stop(&f.agent, deadline));
    assert!(poll!(&mut stop).is_pending());
    let mut duplicate = Box::pin(f.runs.lock_for_stop(&f.agent, deadline));
    assert!(poll!(&mut duplicate).is_pending());
    drop(stop);
    assert_eq!(
        f.runs.launch_interrupted(&f.agent).await.code,
        START_CANCELED
    );
    drop(duplicate);

    tokio::time::pause();
    let request = json!({"type":"send_agent_message_request","requestId":"blocked",
        "agentId":f.agent,"messageId":"held","text":"must never execute"});
    let response = timeout(Duration::from_secs(6), f.dispatcher.dispatch(request))
        .await
        .unwrap();
    tokio::time::resume();
    assert_eq!(response["type"], "send_agent_message_response");
    assert_eq!(response["payload"]["accepted"], false);
    assert!(
        response["payload"]["error"]
            .as_str()
            .unwrap()
            .contains("agent_lock")
    );
    drop(guard);
    assert!(f.runs.launch_interrupted(&f.agent).now_or_never().is_none());
    assert!(f.runs.queue().list(&f.agent).await.unwrap().is_empty());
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
    assert_eq!(f.runs.admission_snapshot()["total_admitted"], 0);
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn send_lock_timeout_and_stop_reject_a_lock_granted_at_the_deadline() {
    use futures_util::poll;
    let f = Fixture::new("").await;
    let runs = f.dispatcher.provider_runs();
    let lock = runs.inner.agent_locks.get(f.agent.clone()).await;
    for (request, seconds) in [
        (
            json!({"type":"send_agent_message_request","requestId":"late-send",
            "agentId":f.agent,"messageId":"late","text":"must not run"}),
            5,
        ),
        (
            json!({"type":"cancel_agent_request","requestId":"late-stop","agentId":f.agent}),
            8,
        ),
    ] {
        let sending = request["type"] == "send_agent_message_request";
        let guard = lock.lock().await;
        tokio::time::pause();
        let mut response = Box::pin(f.dispatcher.dispatch(request));
        assert!(poll!(&mut response).is_pending());
        // Do not poll the waiter until both the timer and the mutex are ready.
        tokio::time::advance(Duration::from_secs(seconds)).await;
        drop(guard);
        let response = response.await;
        tokio::time::resume();
        let payload = &response["payload"];
        assert!(
            payload["error"]
                .as_str()
                .is_some_and(|message| message.contains("agent_lock")),
            "{response}"
        );
        if sending {
            assert_eq!(payload["accepted"], false);
        } else {
            assert_eq!(payload["code"], "STOP_TIMEOUT");
        }
        assert!(lock.try_lock().is_ok());
        assert!(runs.launch_interrupted(&f.agent).now_or_never().is_none());
    }
    assert_eq!(runs.admission_snapshot()["total_admitted"], 0);
    assert!(f.logs("spawn").await.is_empty());
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn stop_interrupts_process_and_startup_queues_without_a_late_launch() {
    timeout(Duration::from_secs(8), async {
        for before_receipt in [true, false] {
            let mut case = Replay::open().await;
            let inner = &case.f.runs.inner;
            let slots = if before_receipt {
                &inner.processes
            } else {
                &inner.startup_processes
            };
            let held = slots.clone().try_acquire_owned().unwrap();
            let send = case.send("blocked", "offline", "interrupt");
            if before_receipt {
                while case.f.runs.admission_snapshot()["queued"] == 0 {
                    tokio::task::yield_now().await;
                }
            } else {
                case.event("turn_started").await;
            }
            case.cancel().await;
            let response = send.await.unwrap();
            assert_eq!(response["payload"]["accepted"], false);
            assert!(
                response["payload"]["error"]
                    .as_str()
                    .unwrap()
                    .contains("stop")
            );
            drop(held);
            if !before_receipt {
                case.event("turn_canceled").await;
            }
            let f = &case.f;
            let page = f
                .dispatcher
                .storage()
                .timelines
                .tail(&f.agent, 5)
                .await
                .unwrap();
            assert_eq!(page.rows.len(), usize::from(!before_receipt));
            assert!(f.logs("spawn").await.is_empty());
            assert_eq!(f.runs.admission_snapshot()["queued"], 0);
            assert_eq!(f.runs.admission_snapshot()["inflight"], 0);
            f.dispatcher.shutdown().await;
        }
    })
    .await
    .expect("stop was blocked by provider capacity");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_interrupts_native_handshake_and_joins_the_offline_peer() {
    for (provider, fault) in [("pi", "pi-stall"), ("codex", "stall")] {
        let f = Fixture::with_limit(1, fault).await;
        let id = uuid::Uuid::new_v4().to_string();
        let created = f
            .dispatcher
            .dispatch(json!({"type":"agent.create.request",
            "requestId":"create-peer","agentId":id,
            "config":{"provider":provider,"cwd":f._cwd.path()}}))
            .await;
        assert_eq!(created["type"], "agent.create.response");
        let dispatcher = f.dispatcher.clone();
        let request = json!({"type":"send_agent_message_request","requestId":"handshake",
            "agentId":id,"messageId":"held","text":"offline"});
        let send = tokio::spawn(async move { dispatcher.dispatch(request).await });
        timeout(Duration::from_secs(5), async {
            while f.logs("descendant").await.is_empty() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("peer never entered handshake");
        let stop = timeout(
            Duration::from_secs(3),
            f.dispatcher.dispatch(json!({
                "type":"cancel_agent_request","requestId":"stop","agentId":id
            })),
        )
        .await
        .expect("stop waited for native handshake");
        assert_eq!(stop["type"], "cancel_agent_response", "{stop}");
        let sent = send.await.unwrap();
        assert_eq!(sent["payload"]["accepted"], false, "{sent}");
        assert!(sent["payload"]["error"].as_str().unwrap().contains("stop"));
        assert!(f.logs("prompt").await.is_empty());
        for kind in ["spawn", "descendant"] {
            for row in f.logs(kind).await {
                let pid = row["pid"].as_u64().unwrap();
                assert!(
                    !Path::new(&format!("/proc/{pid}")).exists(),
                    "unreaped {kind}"
                );
            }
        }
        assert_eq!(
            f.dispatcher.provider_runs().admission_snapshot()["inflight"],
            0
        );
        assert_eq!(
            f.dispatcher.storage().agents.get(&id).unwrap().last_status,
            "idle"
        );
        f.dispatcher.shutdown().await;
    }
}
