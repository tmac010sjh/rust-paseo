//! Warm Codex ownership with real, offline app-server processes.
use super::*;

pub(super) async fn codex(fixture: &Fixture) -> AgentRecord {
    let agent = uuid::Uuid::new_v4().to_string();
    let created = fixture
        .dispatcher
        .dispatch(json!({
            "type": "agent.create.request", "requestId": "codex", "agentId": agent,
            "config": {"provider": "codex", "cwd":fixture._cwd.path()}
        }))
        .await;
    assert_eq!(created["type"], "agent.create.response", "{created}");
    assert_eq!(created["payload"]["requestId"], "codex");
    (*fixture.dispatcher.storage().agents.get(&agent).unwrap()).clone()
}

async fn peer(fixture: &Fixture, record: &AgentRecord) -> (SessionHandle, u64) {
    let count = fixture.logs("spawn").await.len();
    let codec = fixture
        .runs
        .prepare_codec(
            record,
            fixture.home.path().join(&record.id),
            BTreeMap::new(),
        )
        .await
        .unwrap();
    let spawns = fixture.logs("spawn").await;
    assert_eq!(spawns.len(), count + 1);
    (codec.handle, spawns[count]["pid"].as_u64().unwrap())
}

fn exited(pid: u64) -> bool {
    !std::path::Path::new(&format!("/proc/{pid}")).exists()
}

fn alive(pid: u64) -> bool {
    !exited(pid)
}

#[tokio::test]
async fn warm_rejection_closes_invalid_peers_and_preserves_agent_and_history() {
    let f = Fixture::with_limit(3, "").await;
    let record = codex(&f).await;
    for reason in [
        "buffered",
        "closed",
        "missing",
        "wrong provider",
        "archived",
    ] {
        let (mut handle, pid) = peer(&f, &record).await;
        let (sender, receiver) = mpsc::channel(1);
        let mut keeper = Some(sender);
        // Deliberately gate just the event channel for these two conditions.
        // The original handle still owns and joins its real app-server.
        let _peer_events = matches!(reason, "buffered" | "closed")
            .then(|| std::mem::replace(&mut handle.events, receiver));
        let mut archived = record.clone();
        archived.archived_at = Some("2026-12-01T00:00:00Z".into());
        let target = match reason {
            "buffered" => {
                keeper
                    .as_ref()
                    .unwrap()
                    .try_send(CodecEvent::Ready)
                    .unwrap();
                &record.id
            }
            "closed" => {
                drop(keeper.take());
                &record.id
            }
            "missing" => "unknown-agent",
            "wrong provider" => &f.agent,
            "archived" => {
                f.dispatcher
                    .storage()
                    .agents
                    .upsert(archived.clone())
                    .await
                    .unwrap();
                &record.id
            }
            _ => unreachable!(),
        };
        assert!(alive(pid));
        assert!(!f.runs.park_warm_codex(target, handle).await, "{reason}");
        assert!(exited(pid), "rejected peer retained for {reason}");
        assert!(f.runs.inner.warm_codex.lock().await.is_empty());
        assert_eq!(
            f.dispatcher
                .storage()
                .agents
                .get(&record.id)
                .unwrap()
                .as_ref(),
            if reason == "archived" {
                &archived
            } else {
                &record
            }
        );
        assert!(
            f.dispatcher
                .storage()
                .timelines
                .tail(&record.id, 10)
                .await
                .unwrap()
                .rows
                .is_empty()
        );
        assert_eq!(f.runs.inner.startup_processes.available_permits(), 3);
    }
    assert!(f.logs("prompt").await.is_empty());
    f.runs.shutdown().await;
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn warm_key_change_expiration_and_buffered_events_require_a_cold_session() {
    let f = Fixture::with_limit(2, "").await;
    let record = codex(&f).await;
    for reason in ["key", "ttl", "buffered", "closed"] {
        let (mut handle, pid) = peer(&f, &record).await;
        let (sender, receiver) = mpsc::channel(1);
        let mut keeper = Some(sender);
        let _peer_events = matches!(reason, "buffered" | "closed")
            .then(|| std::mem::replace(&mut handle.events, receiver));
        assert!(f.runs.park_warm_codex(&record.id, handle).await);
        assert!(alive(pid));
        let mut desired = record.clone();
        match reason {
            "key" => {
                desired
                    .extra
                    .insert("model".into(), json!("offline-model-changed"));
                f.dispatcher
                    .storage()
                    .agents
                    .upsert(desired.clone())
                    .await
                    .unwrap();
            }
            "ttl" => {
                let mut warm = f.runs.inner.warm_codex.lock().await;
                warm.get_mut(&record.id).unwrap().parked_at -= WARM_CODEX_IDLE_TTL;
            }
            "buffered" => keeper
                .as_ref()
                .unwrap()
                .try_send(CodecEvent::Ready)
                .unwrap(),
            "closed" => drop(keeper.take()),
            _ => unreachable!(),
        }
        let (mut cold, cold_pid) = peer(&f, &desired).await;
        assert!(exited(pid), "stale peer retained for {reason}");
        assert_ne!(cold_pid, pid);
        assert!(alive(cold_pid));
        assert!(f.runs.inner.warm_codex.lock().await.is_empty());
        cold.close().await.unwrap();
        assert!(exited(cold_pid));
        assert_eq!(
            f.dispatcher
                .storage()
                .agents
                .get(&record.id)
                .unwrap()
                .as_ref(),
            &desired
        );
        // Subsequent trials start with the same durable configuration.
        f.dispatcher
            .storage()
            .agents
            .upsert(record.clone())
            .await
            .unwrap();
    }
    assert!(f.logs("prompt").await.is_empty());
    assert_eq!(f.runs.inner.startup_processes.available_permits(), 2);
    f.runs.shutdown().await;
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn warm_capacity_and_replacement_close_only_the_owners_they_evict() {
    let f = Fixture::with_limit(2, "").await;
    let [a, b, c] = [codex(&f).await, codex(&f).await, codex(&f).await];
    let (first, first_pid) = peer(&f, &a).await;
    let (replacement, replacement_pid) = peer(&f, &a).await;
    let (second, second_pid) = peer(&f, &b).await;
    let (third, third_pid) = peer(&f, &c).await;
    assert!(f.runs.park_warm_codex(&a.id, first).await);
    assert!(f.runs.park_warm_codex(&a.id, replacement).await);
    assert!(exited(first_pid) && alive(replacement_pid));
    assert!(f.runs.park_warm_codex(&b.id, second).await);
    // Age A enough to make it unambiguously oldest without expiring the entry.
    f.runs
        .inner
        .warm_codex
        .lock()
        .await
        .get_mut(&a.id)
        .unwrap()
        .parked_at -= Duration::from_secs(1);
    assert!(f.runs.park_warm_codex(&c.id, third).await);
    assert!(exited(replacement_pid) && alive(second_pid) && alive(third_pid));
    assert_eq!(
        f.runs
            .inner
            .warm_codex
            .lock()
            .await
            .keys()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>(),
        [b.id.clone(), c.id.clone()].into_iter().collect()
    );

    // A later insertion must reap entries already past their TTL even if
    // their timers have not run.
    f.runs
        .inner
        .warm_codex
        .lock()
        .await
        .get_mut(&b.id)
        .unwrap()
        .parked_at -= WARM_CODEX_IDLE_TTL;
    let (new_a, new_a_pid) = peer(&f, &a).await;
    assert!(f.runs.park_warm_codex(&a.id, new_a).await);
    assert!(exited(second_pid) && alive(third_pid) && alive(new_a_pid));
    assert!(f.logs("prompt").await.is_empty());

    f.runs.shutdown().await;
    assert!(exited(third_pid) && exited(new_a_pid));
    assert!(f.runs.inner.warm_codex.lock().await.is_empty());
    assert_eq!(f.runs.admission_snapshot()["queued"], 0);
    assert_eq!(f.runs.admission_snapshot()["inflight"], 0);
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn warm_shutdown_reaps_the_process_and_releases_the_owner_before_ttl() {
    let f = Fixture::with_limit(2, "").await;
    let record = codex(&f).await;
    let (handle, pid) = peer(&f, &record).await;
    assert!(f.runs.park_warm_codex(&record.id, handle).await);
    let weak = Arc::downgrade(&f.runs.inner);
    timeout(Duration::from_secs(5), f.runs.shutdown())
        .await
        .unwrap();
    assert!(exited(pid));
    assert!(f.runs.inner.warm_codex.lock().await.is_empty());
    assert_eq!(f.runs.admission_snapshot()["queued"], 0);
    assert_eq!(f.runs.admission_snapshot()["inflight"], 0);
    let fault = f
        .runs
        .acquire_process()
        .await
        .err()
        .expect("closed admission");
    assert_eq!(fault.code, "CONFLICT");
    assert_eq!(fault.message, "Provider process admission closed");
    f.dispatcher.shutdown().await;
    drop(f);
    assert!(
        weak.upgrade().is_none(),
        "warm expiry timer retained the daemon owner"
    );
}

#[tokio::test]
async fn warm_expiry_cannot_close_a_replacement_before_its_own_deadline() {
    let f = Fixture::with_limit(2, "").await;
    let record = codex(&f).await;
    let (first, first_pid) = peer(&f, &record).await;
    let (second, second_pid) = peer(&f, &record).await;

    // Exercise real processes on real time, then control only the expiry
    // deadlines. Yield while each timer is spawned to register its sleep.
    tokio::time::pause();
    assert!(f.runs.park_warm_codex(&record.id, first).await);
    tokio::task::yield_now().await;
    tokio::time::advance(WARM_CODEX_IDLE_TTL / 2).await;
    tokio::time::resume();

    // Close the first process while the clock is running, then let the
    // second timer register before advancing past the first deadline.
    assert!(f.runs.park_warm_codex(&record.id, second).await);
    assert!(exited(first_pid));
    tokio::time::pause();
    tokio::task::yield_now().await;
    tokio::time::advance(WARM_CODEX_IDLE_TTL / 2 + Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert!(
        f.runs
            .inner
            .warm_codex
            .lock()
            .await
            .contains_key(&record.id)
    );
    assert!(alive(second_pid));

    tokio::time::advance(WARM_CODEX_IDLE_TTL).await;
    tokio::task::yield_now().await;
    tokio::time::resume();
    timeout(Duration::from_secs(5), async {
        while !exited(second_pid) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("replacement peer remained alive after its own TTL");
    assert!(f.runs.inner.warm_codex.lock().await.is_empty());
    assert!(f.logs("prompt").await.is_empty());
    f.runs.shutdown().await;
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn warm_late_park_loses_to_shutdown_inside_the_cache_lock() {
    let f = Fixture::with_limit(2, "").await;
    let record = codex(&f).await;
    let (late, late_pid) = peer(&f, &record).await;
    let held = f.runs.inner.warm_codex.lock().await;
    let park = f.runs.park_warm_codex(&record.id, late);
    tokio::pin!(park);
    // Poll through the first shutdown check until park queues for the mutex.
    tokio::select! {
        biased;
        _ = &mut park => panic!("park ignored the held cache lock"),
        _ = std::future::ready(()) => {}
    }
    let closing = f.runs.shutdown();
    tokio::pin!(closing);
    // Shutdown sets the flag and then waits for the same lock. FIFO means
    // the late parker must see the flag before the drain scans the cache.
    tokio::select! {
        biased;
        _ = &mut closing => panic!("shutdown ignored the held cache lock"),
        _ = std::future::ready(()) => {}
    }
    assert!(f.runs.inner.shutting_down.load(Ordering::Acquire));
    drop(held);
    let (parked, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(&mut park, &mut closing)
    })
    .await
    .unwrap();
    assert!(!parked);
    assert!(exited(late_pid));
    assert!(f.runs.inner.warm_codex.lock().await.is_empty());
    assert_eq!(f.runs.admission_snapshot()["queued"], 0);
    assert_eq!(f.runs.admission_snapshot()["inflight"], 0);
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn pending_rewind_and_shutdown_each_forbid_reusing_the_native_process() {
    let f = Fixture::with_limit(1, "").await;
    let record = codex(&f).await;
    let id = &record.id;
    let timeline = &f.runs.inner.timeline;
    timeline
        .publish(
            id,
            json!({"type":"timeline","provider":"codex","turnId":"turn",
        "providerMessageId":"native-message","item":{"type":"user_message",
        "messageId":"m","clientMessageId":"client-m","text":"offline"}}),
        )
        .await
        .unwrap();
    let (warm, pid) = peer(&f, &record).await;
    assert!(f.runs.park_warm_codex(id, warm).await);
    f.dispatcher
        .storage()
        .timelines
        .begin_rewind(id, "pending", "m")
        .await
        .unwrap();
    let pending = f.dispatcher.storage().timelines.control(id).await.unwrap();
    assert!(pending.rewind.is_some());
    assert!(
        f.runs
            .take_warm_codex(&record, &BTreeMap::new())
            .await
            .is_none()
    );
    assert!(exited(pid));
    assert_eq!(
        f.dispatcher.storage().timelines.control(id).await.unwrap(),
        pending
    );
    f.dispatcher
        .storage()
        .timelines
        .abandon_rewind(id, "pending")
        .await
        .unwrap();
    let (late, pid) = peer(&f, &record).await;
    f.runs.shutdown().await;
    assert!(!f.runs.park_warm_codex(id, late).await);
    assert!(exited(pid));
    assert!(f.runs.inner.warm_codex.lock().await.is_empty());
    assert!(f.logs("prompt").await.is_empty());
    assert_eq!(f.runs.admission_snapshot()["inflight"], 0);
    f.dispatcher.shutdown().await;
}

#[path = "warm_drain_tests.rs"]
mod warm_drain_tests;
