use super::*;
use futures_util::poll;
use tokio::sync::broadcast::error::TryRecvError;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_fences_drains_both_before_and_while_waiting_for_the_agent_lock() {
    timeout(Duration::from_secs(20), async {
        let mut case = Replay::open().await;
        let ack = case.send("owner", "audit:tree", "interrupt").await.unwrap();
        assert_eq!(ack["payload"]["accepted"], true);
        let _gate = case.gate("audit:tree").await;
        let turn = case.event("turn_started").await;
        let token = case.token().await;
        let id = case.f.agent.clone();
        let runs = case.f.runs.clone();
        let queue = runs.queue();
        let pending = case.send("next", "later", "queue").await.unwrap();
        assert_eq!(pending["payload"]["deliveryStatus"], "queued");
        let before = queue.sync(&id, &Value::Null).await.unwrap();
        let mut changes = queue.subscribe(&id).await.unwrap();
        let guard = runs.inner.agent_locks.lock(id.clone()).await;
        let mut waiting = runs.clone().drain_next_queued(id.clone(), token);
        assert!(poll!(&mut waiting).is_pending());
        runs.shutdown().await;
        // A drain arriving after shutdown must not even wait for this lock.
        runs.clone().drain_next_queued(id.clone(), token).await;
        drop(guard);
        waiting.await;
        assert_eq!(case.event("turn_canceled").await, turn);
        case.settled(1).await;
        assert_eq!(case.f.logs("prompt").await.len(), 1);
        assert_eq!(runs.admission_snapshot()["total_cancelled"], 1);
        let delta = changes.try_recv().unwrap();
        assert_eq!(delta["prevSeq"], before["sync"]["headSeq"]);
        assert_eq!(delta["event"]["meta"]["held"], true);
        let mut held = before["snapshot"]["items"][0]["value"].clone();
        held["held"] = json!(true);
        assert_eq!(delta["event"]["upserts"][0]["value"], held);
        let disk = DurableQueue::new(case.f.home.path().join("agent-queues"));
        let saved = disk.list(&id).await.unwrap();
        assert_eq!(saved.len(), 1);
        assert_eq!(saved[0].payload(), held);
        assert!(disk.claim_batch(&id, None).await.unwrap().is_empty());
        runs.shutdown().await;
        assert_eq!(changes.try_recv(), Err(TryRecvError::Empty));
        assert!(runs.inner.processes.is_closed());
        case.f.dispatcher.shutdown().await;
    })
    .await
    .expect("shutdown blocked behind a queued drain");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_automatic_claim_preserves_the_inbox_and_a_manual_retry_dispatches_once() {
    timeout(Duration::from_secs(20), async {
        let mut case = Replay::open().await;
        let ack = case
            .send("owner", "audit:first", "interrupt")
            .await
            .unwrap();
        assert_eq!(ack["payload"]["accepted"], true);
        let mut gate = case.gate("audit:first").await;
        let turn = case.event("turn_started").await;
        let id = case.f.agent.clone();
        let runs = case.f.runs.clone();
        let queue = runs.queue();
        let ack = case.send("next", "audit:retry", "queue").await.unwrap();
        assert_eq!(ack["payload"]["deliveryStatus"], "queued");
        let before = queue.sync(&id, &Value::Null).await.unwrap();
        let mut changes = queue.subscribe(&id).await.unwrap();
        let path = case.f.home.path().join("agent-queues");
        let backup = case.f.home.path().join("saved-inbox");
        std::fs::rename(&path, &backup).unwrap();
        std::fs::write(&path, b"occupied").unwrap();
        gate.write_all(b"G").await.unwrap();
        assert_eq!(case.event("turn_completed").await, turn);
        case.settled(1).await;
        // Removal from the active registry precedes the claim. The same
        // agent lock fences completion of the failed disk transaction.
        let guard = runs.inner.agent_locks.lock(id.clone()).await;
        assert_eq!(queue.sync(&id, &Value::Null).await.unwrap(), before);
        assert_eq!(changes.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(case.f.logs("prompt").await.len(), 1);
        std::fs::remove_file(&path).unwrap();
        std::fs::rename(backup, &path).unwrap();
        let saved = DurableQueue::new(path.clone()).list(&id).await.unwrap();
        assert_eq!(saved.len(), 1);
        assert_eq!(saved[0].payload(), before["snapshot"]["items"][0]["value"]);
        drop(guard);
        let promote = json!({"type":"agent.queue.promote.request","requestId":"retry","agentId":id,
            "messageId":"next","activeTurnBehavior":"interrupt"});
        let reply = case.f.dispatcher.dispatch(promote).await;
        assert_eq!(reply["type"], "agent.queue.promote.response");
        let p = &reply["payload"];
        assert_eq!(p["requestId"], "retry");
        assert_eq!(p["promoted"], true);
        assert_eq!(p["error"], Value::Null);
        let mut retry = case.gate("audit:retry").await;
        let second = case.event("turn_started").await;
        assert_ne!(second, turn);
        let claim = changes.try_recv().unwrap();
        assert_eq!(claim["prevSeq"], before["sync"]["headSeq"]);
        assert_eq!(
            claim["event"]["upserts"][0]["value"]["state"],
            "dispatching"
        );
        let removal = changes.try_recv().unwrap();
        assert_eq!(removal["prevSeq"], claim["seq"]);
        assert_eq!(
            removal["event"]["removals"],
            json!([{"id":"next","seq":removal["seq"]}])
        );
        let duplicate = case.send("next", "audit:retry", "queue").await.unwrap();
        assert_eq!(duplicate["payload"]["accepted"], true);
        assert!(duplicate["payload"]["guidance"].is_string());
        retry.write_all(b"G").await.unwrap();
        assert_eq!(case.event("turn_completed").await, second);
        case.settled(2).await;
        assert_eq!(case.f.logs("prompt").await.len(), 2);
        assert_eq!(changes.try_recv(), Err(TryRecvError::Empty));
        assert!(DurableQueue::new(path).list(&id).await.unwrap().is_empty());
        case.f.dispatcher.shutdown().await;
    })
    .await
    .expect("failed claim did not release the queue and the process permit");
}
