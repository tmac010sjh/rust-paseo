use super::*;
use crate::dispatch::SessionDispatcher;
use std::time::Duration;
use tokio::time::timeout;

const AGENT: &str = "00000000-0000-4000-8000-000000000999";
async fn fixture() -> (tempfile::TempDir, DurableTimeline) {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let response = dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":AGENT,"config":{"provider":"pi","cwd":cwd.path()}})).await;
    assert_eq!(response["type"], "agent.create.response", "{response}");
    let timeline = DurableTimeline::new(dispatcher.storage().clone());
    (home, timeline)
}
fn event(text: &str) -> Value {
    json!({"type":"timeline","provider":"pi","item":{"type":"assistant_message","text":text}})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn accepted_append_survives_dropped_response_and_commits_before_broadcast() {
    let (_home, timeline) = fixture().await;
    let mut live = timeline.subscribe(AGENT, None).await.unwrap();
    let sender = timeline.cell(AGENT).await.unwrap();
    let (tx, rx) = oneshot::channel();
    assert!(
        sender
            .try_send(Command::Publish(event("committed"), tx))
            .is_ok()
    );
    drop(rx);
    let row = timeout(Duration::from_secs(5), live.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row["payload"]["seq"], 1);
    // Delivery proves the disk transaction, not just in-memory acceptance.
    let persisted = timeline.storage.timelines.tail(AGENT, 1).await.unwrap();
    assert_eq!(persisted.rows[0].seq, 1);
    assert_eq!(persisted.rows[0].entry.item["text"], "committed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_storage_write_does_not_advance_head_or_publish_and_can_retry() {
    let (home, timeline) = fixture().await;
    let mut live = timeline.subscribe(AGENT, None).await.unwrap();
    let path = home.path().join("timelines").join(format!("{AGENT}.jsonl"));
    tokio::fs::create_dir_all(&path).await.unwrap();
    let error = timeline
        .publish(AGENT, event("must fail"))
        .await
        .unwrap_err();
    assert_eq!(error.code, "INTERNAL_ERROR");
    let snapshot = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert_eq!(snapshot.head, 0);
    assert!(
        timeout(Duration::from_millis(30), live.recv())
            .await
            .is_err()
    );
    tokio::fs::remove_dir(&path).await.unwrap();
    assert_eq!(
        timeline.publish(AGENT, event("retry")).await.unwrap()["payload"]["seq"],
        1
    );
    assert_eq!(live.recv().await.unwrap()["payload"]["seq"], 1);
}

#[tokio::test]
async fn event_mailbox_admission_is_bounded_and_abandoned_readers_do_not_block_writer() {
    let (_home, timeline) = fixture().await;
    let sender = timeline.cell(AGENT).await.unwrap();
    let mut last = None;
    // Current-thread runtime: the writer cannot run during this non-await loop.
    for _ in 0..COMMANDS {
        let (tx, rx) = oneshot::channel();
        assert!(sender.try_send(Command::Snapshot(tx)).is_ok());
        last = Some(rx);
    }
    let (tx, _rx) = oneshot::channel();
    assert!(matches!(
        sender.try_send(Command::Snapshot(tx)),
        Err(mpsc::error::TrySendError::Full(_))
    ));
    timeout(Duration::from_secs(5), last.unwrap())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        timeline
            .publish(AGENT, event("after pressure"))
            .await
            .unwrap()["payload"]["seq"],
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_lag_is_explicit_and_freshness_only_calls_the_exact_head_current() {
    let (_home, timeline) = fixture().await;
    let mut slow = timeline.subscribe(AGENT, None).await.unwrap();
    let epoch = slow.epoch.clone();
    assert!(!slow.current);
    for _ in 0..=LIVE_EVENTS {
        timeline.publish(AGENT, event("chunk")).await.unwrap();
    }
    assert!(matches!(
        slow.recv().await,
        Err(broadcast::error::RecvError::Lagged(_))
    ));
    let behind = timeline
        .subscribe(AGENT, Some(&json!({"epoch":epoch,"seq":1})))
        .await
        .unwrap();
    assert!(!behind.current);
    let current = timeline
        .subscribe(AGENT, Some(&json!({"epoch":epoch,"seq":LIVE_EVENTS+1})))
        .await
        .unwrap();
    assert!(current.current);
}

#[tokio::test]
async fn invalid_or_oversized_events_never_enter_durable_history() {
    let (_home, timeline) = fixture().await;
    assert_eq!(
        timeline
            .publish(AGENT, json!({"type":"fake"}))
            .await
            .unwrap_err()
            .code,
        "INVALID_REQUEST"
    );
    assert_eq!(
        timeline
            .publish(AGENT, event(&"x".repeat(EVENT_BYTES)))
            .await
            .unwrap_err()
            .code,
        "INVALID_REQUEST"
    );
    assert!(
        timeline
            .storage
            .timelines
            .tail(AGENT, 1)
            .await
            .unwrap()
            .rows
            .is_empty()
    );
}
