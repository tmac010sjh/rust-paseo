//! A failed enqueue leaves the active turn and observer cursor unchanged.
use super::*;
use std::fs;
use tokio::sync::broadcast::error::TryRecvError;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_enqueue_keeps_the_live_turn_and_allows_the_same_message_id_to_retry() {
    timeout(Duration::from_secs(30), async {
        let mut case = Replay::open().await;
        let initial = case
            .send("first", "audit:first", "interrupt")
            .await
            .unwrap();
        assert_eq!(initial["payload"]["accepted"], true);
        let mut first_gate = case.gate("audit:first").await;
        let first = case.event("turn_started").await;
        let id = case.f.agent.clone();
        let d = case.f.dispatcher.clone();
        let token = case.token().await;
        let before_run = d.manager().get(&id).await.unwrap();
        let queue = case.f.runs.queue();
        let before_queue = queue.sync(&id, &Value::Null).await.unwrap();
        let mut changes = queue.subscribe(&id).await.unwrap();
        let dir = case.f.home.path().join("agent-queues");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(format!(
            "{}.json",
            paseo_storage::request_fingerprint(&json!(id))
        ));
        fs::create_dir(&path).unwrap();
        assert_eq!(
            case.send("retry", "audit:retry", "queue").await.unwrap(),
            json!({"type":"send_agent_message_response","payload":{
                "requestId":"retry","agentId":id,"accepted":false,"error":"Queue persistence failed"
            }})
        );
        assert_eq!(d.manager().get(&id).await.unwrap(), before_run);
        d.manager().validate_run(&id, token).await.unwrap();
        assert_eq!(case.f.runs.admission_snapshot()["inflight"], 1);
        assert_eq!(case.f.logs("prompt").await.len(), 1);
        assert_eq!(queue.sync(&id, &Value::Null).await.unwrap(), before_queue);
        assert_eq!(changes.try_recv(), Err(TryRecvError::Empty));
        assert!(path.is_dir());
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
        fs::remove_dir(&path).unwrap();

        let retry = case.send("retry", "audit:retry", "queue").await.unwrap();
        assert_eq!(
            retry,
            json!({"type":"send_agent_message_response","payload":{
                "requestId":"retry","agentId":id,"messageId":"retry","accepted":true,"deliveryStatus":"queued",
                "activeTurnBehavior":"queue","error":null
            }})
        );
        let disk = DurableQueue::new(dir);
        let queued = disk.list(&id).await.unwrap();
        assert_eq!(queued.len(), 1);
        assert_eq!((queued[0].id.as_str(), queued[0].seq), ("retry", 1));
        let delta = changes.try_recv().unwrap();
        assert_eq!(delta["prevSeq"], before_queue["sync"]["headSeq"]);
        assert_eq!(delta["event"]["upserts"][0]["value"], queued[0].payload());

        first_gate.write_all(b"G").await.unwrap();
        assert_eq!(case.event("turn_completed").await, first);
        let mut second_gate = case.gate("audit:retry").await;
        let second = case.event("turn_started").await;
        assert_ne!(first, second);
        second_gate.write_all(b"G").await.unwrap();
        assert_eq!(case.event("turn_completed").await, second);
        case.settled(2).await;
        assert_eq!(case.f.runs.admission_snapshot()["total_cancelled"], 0);
        assert_eq!(case.f.logs("prompt").await.len(), 2);
        assert!(
            DurableQueue::new(case.f.home.path().join("agent-queues"))
                .list(&id)
                .await
                .unwrap()
                .is_empty()
        );
        let claim = changes.try_recv().unwrap();
        let removal = changes.try_recv().unwrap();
        assert_eq!(claim["prevSeq"], delta["seq"]);
        assert_eq!(
            claim["event"]["upserts"][0]["value"]["state"],
            "dispatching"
        );
        assert_eq!(removal["prevSeq"], claim["seq"]);
        assert_eq!(
            removal["event"]["removals"],
            json!([{"id":"retry","seq":removal["seq"]}])
        );
        assert_eq!(changes.try_recv(), Err(TryRecvError::Empty));
        d.shutdown().await;
    })
    .await
    .expect("queue write failure or retry retained the agent lock");
}
