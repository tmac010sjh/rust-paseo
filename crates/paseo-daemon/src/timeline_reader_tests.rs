//! Deterministic reader-pool saturation, recovery and permit ownership regressions.
use super::*;
use crate::dispatch::SessionDispatcher;
use futures_util::poll;
use std::time::Duration;
use tokio::time::timeout;

const AGENT: &str = "00000000-0000-4000-8000-000000000789";
const OTHER: &str = "00000000-0000-4000-8000-000000000790";

async fn fixture() -> (tempfile::TempDir, DurableTimeline) {
    let home = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    for id in [AGENT, OTHER] {
        let created = dispatcher
            .dispatch(
                json!({"type":"agent.create.request","requestId":id,"agentId":id,
            "config":{"provider":"pi","cwd":home.path()}}),
            )
            .await;
        assert_eq!(created["type"], "agent.create.response", "{created}");
    }
    let timeline = DurableTimeline::new(
        dispatcher.storage().snapshot(),
        dispatcher.manager().clone(),
    );
    timeline.publish(AGENT, event(1)).await.unwrap();
    (home, timeline)
}

fn event(seq: u64) -> Value {
    json!({"type":"timeline","provider":"pi","item":{"type":"assistant_message",
        "messageId":format!("message-{seq}"),"text":format!("line-{seq}")}})
}

#[tokio::test]
async fn projected_tail_waits_for_transient_reader_contention() {
    let (_home, timeline) = fixture().await;
    let held = timeline
        .readers
        .clone()
        .acquire_many_owned(2)
        .await
        .unwrap();
    let request = json!({"agentId":AGENT,"projection":"projected","limit":18});
    let mut read = std::pin::pin!(timeline.fetch(&request, json!({"provider":"pi"})));
    assert!(poll!(read.as_mut()).is_pending());
    // The writer's FIFO response fences the read's snapshot, so the next
    // poll deterministically reaches reader admission without any sleeps.
    timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert!(
        poll!(read.as_mut()).is_pending(),
        "transient saturation must wait instead of returning Timeline readers are busy"
    );
    drop(held);
    let page = timeout(Duration::from_secs(1), read)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(page["payload"]["entries"][0]["item"]["text"], "line-1");
    assert_eq!(timeline.readers.available_permits(), 2);
}

#[tokio::test]
async fn canonical_cold_history_waits_for_transient_reader_contention() {
    let (_home, timeline) = fixture().await;
    let held = timeline
        .readers
        .clone()
        .acquire_many_owned(2)
        .await
        .unwrap();
    // One retained row cannot satisfy this tail, forcing the cold scan branch.
    let request = json!({"agentId":AGENT,"projection":"canonical","limit":18});
    let mut read = std::pin::pin!(timeline.fetch(&request, json!({"provider":"pi"})));
    assert!(poll!(read.as_mut()).is_pending());
    timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert!(poll!(read.as_mut()).is_pending());
    drop(held);
    let page = timeout(Duration::from_secs(1), read)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(page["payload"]["entries"][0]["seqEnd"], 1);
    assert_eq!(timeline.readers.available_permits(), 2);
}

async fn child_fixture(timeline: &DurableTimeline) {
    for event in [
        json!({"type":"upsert","id":"child","toolCallId":"spawn","status":"running",
            "timestamp":"2026-12-16T00:00:00Z"}),
        json!({"type":"timeline","id":"child","timestamp":"2026-12-16T00:00:00Z",
            "item":{"type":"assistant_message","text":"child log"}}),
    ] {
        timeline
            .storage
            .timelines
            .apply_child(AGENT, "claude", event)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn child_history_waits_for_transient_reader_contention() {
    let (_home, timeline) = fixture().await;
    child_fixture(&timeline).await;
    let held = timeline
        .readers
        .clone()
        .acquire_many_owned(2)
        .await
        .unwrap();
    let request = json!({"parentAgentId":AGENT,"subagentId":"child","limit":18});
    let mut read = std::pin::pin!(timeline.fetch_child(&request));
    assert!(poll!(read.as_mut()).is_pending());
    drop(held);
    let page = timeout(Duration::from_secs(1), read)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(page["rows"][0]["item"]["text"], "child log");
    assert_eq!(timeline.readers.available_permits(), 2);
}

#[tokio::test]
async fn sustained_saturation_times_out_at_a_fixed_deadline_and_recovers() {
    let (_home, timeline) = fixture().await;
    let held = timeline
        .readers
        .clone()
        .acquire_many_owned(2)
        .await
        .unwrap();
    let request = json!({"agentId":AGENT,"limit":18});
    let mut read = Box::pin(timeline.fetch(&request, json!({"provider":"pi"})));
    assert!(poll!(read.as_mut()).is_pending());
    timeline.request(AGENT, Command::Snapshot).await.unwrap();
    tokio::time::pause();
    assert!(poll!(read.as_mut()).is_pending());
    tokio::time::advance(Duration::from_millis(4999)).await;
    assert!(poll!(read.as_mut()).is_pending());
    tokio::time::advance(Duration::from_millis(2)).await;
    let busy = read.await.unwrap_err();
    assert_eq!(busy.code, "CONFLICT");
    assert_eq!(
        busy.message,
        "Timeline readers are busy (waited 5s for a reader permit)"
    );
    assert_eq!(timeline.readers.available_permits(), 0);
    drop(held);
    assert_eq!(timeline.readers.available_permits(), 2);
    tokio::time::resume();
    timeline
        .fetch(&request, json!({"provider":"pi"}))
        .await
        .unwrap();
    assert_eq!(timeline.readers.available_permits(), 2);
}

#[tokio::test]
async fn cancelled_waiters_and_unpolled_grants_never_consume_reader_capacity() {
    let (_home, timeline) = fixture().await;
    for (projection, grant_before_cancel) in ["projected", "canonical", "child"]
        .into_iter()
        .flat_map(|projection| {
            [false, true]
                .into_iter()
                .cycle()
                .take(32)
                .map(move |grant| (projection, grant))
        })
    {
        let held = timeline
            .readers
            .clone()
            .acquire_many_owned(2)
            .await
            .unwrap();
        let mut read = Box::pin(async {
            if projection == "child" {
                timeline
                    .fetch_child(&json!({"parentAgentId":AGENT,"subagentId":"child","limit":18}))
                    .await
                    .map(Value::Object)
            } else {
                timeline
                    .fetch(
                        &json!({"agentId":AGENT,"projection":projection,"limit":18}),
                        json!({"provider":"pi"}),
                    )
                    .await
            }
        });
        assert!(poll!(read.as_mut()).is_pending());
        timeline.request(AGENT, Command::Snapshot).await.unwrap();
        assert!(poll!(read.as_mut()).is_pending());
        if grant_before_cancel {
            drop(held);
            drop(read);
        } else {
            drop(read);
            drop(held);
        }
        assert_eq!(timeline.readers.available_permits(), 2);
    }
    let permits = timeline.readers.clone().try_acquire_many_owned(2).unwrap();
    drop(permits);
}

#[tokio::test]
async fn canonical_scan_errors_release_the_permit_and_allow_retry() {
    let (_home, timeline) = fixture().await;
    let path = timeline
        .storage
        .home
        .path()
        .join("timelines")
        .join(format!("{AGENT}.jsonl"));
    let bytes = std::fs::read(&path).unwrap();
    // The loaded snapshot pins this inode/length. Corrupt only isolated test data
    // to fail inside the admitted blocking scan, then repair it for a retry.
    std::fs::write(&path, b"not json\n").unwrap();
    let request = json!({"agentId":AGENT,"projection":"canonical","limit":18});
    let error = timeline
        .fetch(&request, json!({"provider":"pi"}))
        .await
        .unwrap_err();
    assert_eq!(error.code, "INTERNAL_ERROR");
    assert_eq!(timeline.readers.available_permits(), 2);
    std::fs::write(&path, bytes).unwrap();
    let page = timeline
        .fetch(&request, json!({"provider":"pi"}))
        .await
        .unwrap();
    assert_eq!(page["payload"]["entries"][0]["seqEnd"], 1);
    assert_eq!(timeline.readers.available_permits(), 2);
}

#[tokio::test]
async fn projected_selection_errors_release_the_permit_and_allow_smaller_pages() {
    let (_home, timeline) = fixture().await;
    for seq in 2..=100 {
        let mut row = event(seq);
        row["item"]["text"] = json!("x".repeat(24 * 1024));
        timeline.publish(AGENT, row).await.unwrap();
    }
    let request = json!({"agentId":AGENT,"limit":0});
    let error = timeline
        .fetch(&request, json!({"provider":"pi"}))
        .await
        .unwrap_err();
    assert_eq!(
        error.message,
        "Projected timeline page exceeds response budget"
    );
    assert_eq!(timeline.readers.available_permits(), 2);
    let page = timeline
        .fetch(
            &json!({"agentId":AGENT,"limit":18}),
            json!({"provider":"pi"}),
        )
        .await
        .unwrap();
    assert_eq!(page["payload"]["entries"].as_array().unwrap().len(), 18);
    assert_eq!(timeline.readers.available_permits(), 2);
}

#[tokio::test]
async fn closed_reader_pool_is_diagnosed_instead_of_retried_forever() {
    let (_home, timeline) = fixture().await;
    timeline.readers.close();
    for projection in ["projected", "canonical"] {
        let request = json!({"agentId":AGENT,"projection":projection,"limit":18});
        let error = timeout(
            Duration::from_secs(1),
            timeline.fetch(&request, json!({"provider":"pi"})),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(error.code, "INTERNAL_ERROR");
        assert_eq!(error.message, "Timeline reader pool is closed");
    }
    let error = timeline
        .fetch_child(&json!({"parentAgentId":AGENT,"subagentId":"child"}))
        .await
        .unwrap_err();
    assert_eq!(error.message, "Timeline reader pool is closed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_slow_reader_does_not_block_other_agents_reads_or_continuous_writes() {
    let (_home, timeline) = fixture().await;
    timeline.publish(OTHER, event(1)).await.unwrap();
    for id in [AGENT, OTHER] {
        for seq in 2..=24 {
            timeline.publish(id, event(seq)).await.unwrap();
        }
    }
    let timeline = Arc::new(timeline);
    // A single indefinitely slow scan still leaves capacity for all other
    // agents. The semaphore is held here without using real disk delays.
    let slow = timeline.readers.clone().acquire_owned().await.unwrap();
    let barrier = Arc::new(tokio::sync::Barrier::new(52));
    let mut reads = tokio::task::JoinSet::new();
    for n in 0..50 {
        let timeline = timeline.clone();
        let barrier = barrier.clone();
        reads.spawn(async move {
            barrier.wait().await;
            let page = timeline
                .fetch(
                    &json!({"agentId":if n % 2 == 0 {AGENT} else {OTHER},"limit":18}),
                    json!({"provider":"pi"}),
                )
                .await
                .unwrap();
            let entries = page["payload"]["entries"].as_array().unwrap();
            assert_eq!(entries.len(), 18);
            assert!(page["payload"]["endCursor"]["seq"].as_u64().unwrap() >= 24);
            for pair in entries.windows(2) {
                assert_eq!(pair[0]["seqEnd"].as_u64().unwrap() + 1, pair[1]["seqStart"]);
            }
        });
    }
    let writer = {
        let timeline = timeline.clone();
        let barrier = barrier.clone();
        tokio::spawn(async move {
            barrier.wait().await;
            for seq in 25..=44 {
                for id in [AGENT, OTHER] {
                    let row = timeline.publish(id, event(seq)).await.unwrap();
                    assert_eq!(row["payload"]["seq"], seq);
                }
            }
        })
    };
    barrier.wait().await;
    timeout(Duration::from_secs(5), async {
        while let Some(read) = reads.join_next().await {
            read.unwrap();
        }
        writer.await.unwrap();
    })
    .await
    .expect("one slow reader must not block other reads or writers");
    assert_eq!(timeline.readers.available_permits(), 1);
    drop(slow);
    assert_eq!(timeline.readers.available_permits(), 2);
}

#[tokio::test]
async fn child_descriptor_errors_release_the_permit() {
    let (_home, timeline) = fixture().await;
    child_fixture(&timeline).await;
    for child in ["absent", "child", "absent", "child"] {
        let result = timeline
            .fetch_child(&json!({"parentAgentId":AGENT,"subagentId":child,"limit":18}))
            .await;
        if child == "absent" {
            assert_eq!(result.unwrap_err().code, "NOT_FOUND");
        } else {
            assert_eq!(result.unwrap()["rows"].as_array().unwrap().len(), 1);
        }
        assert_eq!(timeline.readers.available_permits(), 2);
    }
}
