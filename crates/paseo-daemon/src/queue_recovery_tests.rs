use super::*;
use crate::dispatch::SessionDispatcher;
use std::{fs, time::Duration};
use tokio::sync::broadcast::error::TryRecvError;

#[tokio::test]
async fn unreadable_or_invalid_saved_queue_is_never_cached_as_empty() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path().join("queue");
    let queue = DurableQueue::new(root.clone());
    let file = queue.path("agent");
    let rejected = |message: &'static str| {
        let queue = &queue;
        async move {
            let err = queue.sync("agent", &Value::Null).await.unwrap_err();
            assert_eq!(
                (err.code, err.message.as_ref()),
                ("INTERNAL_ERROR", message)
            );
        }
    };
    fs::write(&root, b"not a directory").unwrap();
    rejected("Queue read failed").await;
    fs::remove_file(&root).unwrap();
    fs::create_dir_all(&file).unwrap();
    rejected("Queue read failed").await;
    fs::remove_dir(&file).unwrap();
    fs::File::create(&file)
        .unwrap()
        .set_len(MAX_FILE_BYTES + 1)
        .unwrap();
    rejected("Queue file exceeds limit").await;
    fs::write(&file, b"{").unwrap();
    rejected("Invalid queue data").await;

    let mut item = turn("valid");
    item.seq = 1;
    let invalid = [
        Saved {
            next_seq: 0,
            items: VecDeque::new(),
        },
        Saved {
            next_seq: 2,
            items: vec![item.clone(); MAX_DEPTH + 1].into(),
        },
        Saved {
            next_seq: 2,
            items: [turn("")].into(),
        },
        Saved {
            next_seq: 1,
            items: [item.clone()].into(),
        },
    ];
    for saved in invalid {
        let bytes = serde_json::to_vec(&saved).unwrap();
        fs::write(&file, &bytes).unwrap();
        rejected("Invalid queue data").await;
        assert_eq!(fs::read(&file).unwrap(), bytes);
    }
    fs::write(
        &file,
        serde_json::to_vec(&Saved {
            next_seq: 2,
            items: [item.clone()].into(),
        })
        .unwrap(),
    )
    .unwrap();
    let restored = queue.list("agent").await.unwrap();
    assert_eq!(restored.len(), 1);
    assert_eq!(restored[0].payload(), item.payload());
    queue.enqueue("agent", turn("next")).await.unwrap();
    let reopened = DurableQueue::new(root).list("agent").await.unwrap();
    assert_eq!(
        reopened
            .iter()
            .map(|t| (t.id.as_str(), t.seq))
            .collect::<Vec<_>>(),
        [("valid", 1), ("next", 2)]
    );
}

#[tokio::test]
async fn promotion_respects_an_inflight_prefix_and_noop_writes_emit_no_delta() {
    let home = tempfile::tempdir().unwrap();
    let queue = DurableQueue::new(home.path().into());
    let id = "agent";
    let mut first = turn("a");
    first.images.push(json!({"id":"upload","fileName":"frame.webp","path":"frame.webp","mimeType":"image/webp","size":128,"extra":"private"}));
    queue.enqueue(id, first).await.unwrap();
    let first = queue.claim_batch(id, None).await.unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(
        first[0].payload()["attachments"],
        json!([{"type":"uploaded_file","role":"image","id":"upload","fileName":"frame.webp","path":"frame.webp","mimeType":"image/webp","size":128}])
    );
    queue
        .enqueue(
            id,
            QueuedTurn {
                held: true,
                ..turn("b")
            },
        )
        .await
        .unwrap();
    let mut changes = queue.subscribe(id).await.unwrap();
    let before = queue.sync(id, &Value::Null).await.unwrap();
    let duplicate = queue.enqueue(id, turn("b")).await.unwrap_err();
    assert_eq!(
        (duplicate.code, duplicate.message.as_ref()),
        ("CONFLICT", "Queue ID already exists")
    );
    assert_eq!(
        queue.promote(id, "a").await.unwrap(),
        Err("already_dispatching")
    );
    queue.retry(id, "missing").await.unwrap();
    queue.complete(id, "missing").await.unwrap();
    assert_eq!(queue.sync(id, &Value::Null).await.unwrap(), before);
    assert_eq!(changes.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(queue.promote(id, "b").await.unwrap().unwrap(), ["b"]);
    let update = changes.try_recv().unwrap();
    assert_eq!(update["prevSeq"], before["sync"]["headSeq"]);
    assert_eq!(update["event"]["upserts"].as_array().unwrap().len(), 1);
    assert_eq!(update["event"]["upserts"][0]["value"]["id"], "b");
    assert!(queue.claim_batch(id, None).await.unwrap().is_empty());
    assert_eq!(changes.try_recv(), Err(TryRecvError::Empty));
    let durable = DurableQueue::new(home.path().into());
    let items = durable.list(id).await.unwrap();
    assert!(items[0].dispatching && !items[0].urgent);
    assert!(!items[1].dispatching && items[1].urgent && !items[1].held);
    durable.complete(id, "a").await.unwrap();
    let batch = durable.claim_batch(id, None).await.unwrap();
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].id, "b");
}

pub(super) async fn dispatcher_agent() -> (tempfile::TempDir, Arc<SessionDispatcher>, String) {
    let home = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let create = json!({"type":"agent.create.request", "requestId":"create",
        "config":{"provider":"pi","cwd":home.path()}});
    let created = dispatcher.dispatch(create).await;
    assert_eq!(created["type"], "agent.create.response");
    let id = created["payload"]["agent"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    (home, dispatcher, id)
}

#[tokio::test]
async fn withdrawal_and_promotion_report_failed_disk_commit_then_only_one_retry_wins() {
    tokio::time::timeout(Duration::from_secs(30), exercise_withdrawal())
        .await
        .expect("queue or dispatcher lock was not released");
}

async fn exercise_withdrawal() {
    let (home, d, id) = dispatcher_agent().await;
    let queue = d.provider_runs().queue();
    queue
        .enqueue(
            &id,
            QueuedTurn {
                held: true,
                ..turn("m")
            },
        )
        .await
        .unwrap();
    let mut changes = queue.subscribe(&id).await.unwrap();
    let before = queue.sync(&id, &Value::Null).await.unwrap();
    let item = &before["snapshot"]["items"][0]["value"];
    let head = before["sync"]["headSeq"].as_u64().unwrap();
    let epoch = &before["sync"]["epoch"];
    let snapshot = d.manager().get(&id).await.unwrap();
    let root = home.path().join("agent-queues");
    let saved = home.path().join("prior");
    fs::rename(&root, &saved).unwrap();
    fs::write(&root, b"not a directory").unwrap();
    let withdraw = |rid: &str| {
        json!({
            "type":"agent.queue.withdraw.request", "requestId":rid, "agentId":id, "messageId":"m"
        })
    };
    let reply = |rid: &str, success: bool, reason: Option<&str>, error: Option<&str>| {
        json!({"type":"agent.queue.withdraw.response","payload":{
            "requestId":rid,"agentId":id,"messageId":"m", "withdrawn":success,
            "item":success.then_some(item),"reason":reason,"error":error
        }})
    };
    let failed = d.dispatch(withdraw("failed")).await;
    assert_eq!(
        failed,
        reply("failed", false, None, Some("Queue persistence failed"))
    );
    let promote = json!({
        "type":"agent.queue.promote.request", "agentId":id,"messageId":"m",
        "requestId":"promote", "activeTurnBehavior":"interrupt"
    });
    assert_eq!(
        d.dispatch(promote).await,
        json!({
            "type":"agent.queue.promote.response","payload":{
                "requestId":"promote","agentId":id,"messageId":"m",
                "promoted":false,"reason":null,"error":"Queue persistence failed"
            }
        })
    );
    assert_eq!(queue.sync(&id, &Value::Null).await.unwrap(), before);
    assert_eq!(changes.try_recv(), Err(TryRecvError::Empty));
    fs::remove_file(&root).unwrap();
    fs::rename(saved, &root).unwrap();
    let disk = DurableQueue::new(root.clone()).list(&id).await.unwrap();
    assert_eq!(disk.len(), 1);
    assert_eq!(disk[0].payload(), *item);
    assert!(!disk[0].urgent);
    let (a, b) = tokio::join!(d.dispatch(withdraw("left")), d.dispatch(withdraw("right")));
    let left = a["payload"]["withdrawn"] == true;
    assert_eq!(a, reply("left", left, (!left).then_some("not_found"), None));
    assert_eq!(b, reply("right", !left, left.then_some("not_found"), None));
    let delta = json!({"upserts":[],"removals":[{"id":"m","seq":head+2}],"meta":{"held":false}});
    assert_eq!(
        changes.try_recv().unwrap(),
        json!({"epoch":epoch,"prevSeq":head,"seq":head+2,"event":delta})
    );
    assert_eq!(changes.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(
        queue
            .sync(&id, &json!({"epoch":epoch,"afterSeq":head}))
            .await
            .unwrap()["delta"],
        delta
    );
    assert!(DurableQueue::new(root).list(&id).await.unwrap().is_empty());
    assert_eq!(d.manager().get(&id).await.unwrap(), snapshot);
    queue.enqueue(&id, turn("m")).await.unwrap();
    assert_eq!(queue.claim_batch(&id, None).await.unwrap()[0].seq, 2);
    assert_eq!(
        d.dispatch(withdraw("late")).await,
        reply("late", false, Some("already_dispatching"), None)
    );
    assert!(queue.list(&id).await.unwrap()[0].dispatching);
    d.shutdown().await;
}
