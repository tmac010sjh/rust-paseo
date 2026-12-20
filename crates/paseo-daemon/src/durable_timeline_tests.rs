#[path = "provider_output_tests.rs"]
mod provider_output_tests;

use super::*;
use crate::dispatch::SessionDispatcher;
use std::time::Duration;
use tokio::time::timeout;

#[tokio::test]
async fn c2_zero_readers_skip_encoding_and_mixed_readers_share_the_final_wire() {
    let (_home, timeline) = fixture().await;
    let mut state = State::new(None);
    state.load(&timeline.storage, AGENT).await.unwrap();
    state
        .publish(&timeline.storage, AGENT, event("no readers"), None)
        .await
        .unwrap();
    assert_eq!(state.encoded_capsules, 0);
    let mut prepared_a = state.sender.subscribe();
    let mut prepared_b = state.sender.subscribe();
    let mut old = LiveTimeline {
        epoch: state.epoch.clone(),
        current: true,
        receiver: state.sender.subscribe(),
    };
    let wire = state
        .publish(&timeline.storage, AGENT, event("shared 🦀"), None)
        .await
        .unwrap();
    assert_eq!(state.encoded_capsules, 1);
    let a = prepared_a.recv().await.unwrap();
    let b = prepared_b.recv().await.unwrap();
    assert!(Arc::ptr_eq(&a, &b));
    assert_eq!(*old.recv().await.unwrap(), wire);
    assert!(wire["payload"].get("subscriptionId").is_none());
    let weak = Arc::downgrade(&a);
    drop((a, b, prepared_a, prepared_b, old));
    assert!(weak.upgrade().is_none());
    state
        .publish(&timeline.storage, AGENT, event("detached"), None)
        .await
        .unwrap();
    assert_eq!(state.encoded_capsules, 1);
}

const AGENT: &str = "00000000-0000-4000-8000-000000000999";
async fn fixture() -> (tempfile::TempDir, DurableTimeline) {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let response = dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":AGENT,"config":{"provider":"pi","cwd":cwd.path()}})).await;
    assert_eq!(response["type"], "agent.create.response", "{response}");
    let timeline = DurableTimeline::new(dispatcher.storage().clone(), dispatcher.manager().clone());
    (home, timeline)
}
fn event(text: &str) -> Value {
    json!({"type":"timeline","provider":"pi","item":{"type":"assistant_message","text":text}})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attention_edges_are_durable_and_abandoned_clear_cannot_be_overwritten_by_stale_finish() {
    use crate::agent_attention::Mutation;
    let (home, timeline) = fixture().await;
    let user = |turn: &str| json!({"type":"timeline","provider":"pi","turnId":turn,"item":{"type":"user_message","text":turn,"clientMessageId":turn}});
    let first = timeline
        .begin_run(AGENT, user("first"), "first".into())
        .await
        .unwrap();
    assert_eq!(
        timeline.storage.agents.get(AGENT).unwrap().extra["requiresAttention"],
        false
    );
    timeline
        .finish_run(
            AGENT,
            first,
            json!({"type":"turn_completed","provider":"pi"}),
        )
        .await
        .unwrap();
    let record = timeline.storage.agents.get(AGENT).unwrap();
    assert_eq!(record.extra["requiresAttention"], true);
    assert_eq!(record.extra["attentionReason"], "finished");
    assert!(record.extra["attentionTimestamp"].is_string());
    // Once accepted, a caller losing its response must not cancel the read.
    let (tx, rx) = oneshot::channel();
    timeline
        .cell(AGENT)
        .await
        .unwrap()
        .send(Command::Attention(Mutation::Clear, tx))
        .await
        .unwrap();
    drop(rx);
    timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert_eq!(
        timeline.storage.agents.get(AGENT).unwrap().extra["requiresAttention"],
        false
    );
    assert_eq!(
        timeline
            .finish_run(
                AGENT,
                first,
                json!({"type":"turn_completed","provider":"pi"})
            )
            .await
            .unwrap_err()
            .code,
        "STALE_RUN"
    );
    assert_eq!(
        timeline.storage.agents.get(AGENT).unwrap().extra["requiresAttention"],
        false
    );
    assert!(
        timeline
            .attention(AGENT, Mutation::MarkUnread)
            .await
            .unwrap()
    );
    let second = timeline
        .begin_run(AGENT, user("second"), "second".into())
        .await
        .unwrap();
    let before = timeline.storage.agents.get(AGENT).unwrap();
    assert_eq!(before.extra["requiresAttention"], false);
    assert!(
        timeline
            .attention(AGENT, Mutation::MarkUnread)
            .await
            .is_err()
    );
    assert_eq!(timeline.storage.agents.get(AGENT).unwrap(), before);
    timeline
        .finish_run(
            AGENT,
            second,
            json!({"type":"turn_failed","provider":"pi","error":"redacted"}),
        )
        .await
        .unwrap();
    let failed = timeline.storage.agents.get(AGENT).unwrap();
    assert_eq!(failed.last_status, "error");
    assert_eq!(failed.extra["attentionReason"], "error");
    assert_eq!(failed.extra["requiresAttention"], true);
    let reopened = Storage::open(home.path()).await.unwrap();
    assert_eq!(reopened.agents.get(AGENT).unwrap(), failed);
}

#[tokio::test]
async fn background_and_internal_turns_never_raise_user_attention() {
    for visibility in ["background", "internal"] {
        let (_home, timeline) = fixture().await;
        timeline
            .storage
            .agents
            .update(AGENT, move |record| {
                record.extra.insert(visibility.into(), json!(true));
                Ok(())
            })
            .await
            .unwrap();
        for outcome in ["turn_completed", "turn_failed"] {
            let user = json!({"type":"timeline","provider":"pi","item":{"type":"user_message","text":outcome,"clientMessageId":outcome}});
            let token = timeline
                .begin_run(AGENT, user, outcome.into())
                .await
                .unwrap();
            let mut event = json!({"type":outcome,"provider":"pi"});
            if outcome == "turn_failed" {
                event["error"] = json!("redacted");
            }
            timeline.finish_run(AGENT, token, event).await.unwrap();
            let record = timeline.storage.agents.get(AGENT).unwrap();
            assert_eq!(
                record.extra["requiresAttention"], false,
                "{visibility} {outcome}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn accepted_append_survives_dropped_response_and_commits_before_broadcast() {
    let (_home, timeline) = fixture().await;
    let mut live = timeline.subscribe(AGENT, None).await.unwrap();
    let sender = timeline.cell(AGENT).await.unwrap();
    let (tx, rx) = oneshot::channel();
    assert!(
        sender
            .try_send(Command::Publish(None, event("committed"), tx))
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
    // Persistence failure may be after the commit point; readers must recover
    // from disk rather than return a potentially stale cached head.
    assert!(timeline.request(AGENT, Command::Snapshot).await.is_err());
    assert!(
        timeout(Duration::from_millis(30), live.recv())
            .await
            .is_err()
    );
    tokio::fs::remove_dir(&path).await.unwrap();
    assert_eq!(
        timeline
            .request(AGENT, Command::Snapshot)
            .await
            .unwrap()
            .head,
        0
    );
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_run_fence_rejects_old_output_completion_and_resume_after_cancel() {
    let (_home, timeline) = fixture().await;
    let user = |turn: &str| json!({"type":"timeline","provider":"pi","turnId":turn,"item":{"type":"user_message","text":turn,"clientMessageId":turn}});
    let old = timeline
        .begin_run(AGENT, user("old"), "fingerprint-old".into())
        .await
        .unwrap();
    timeline
        .publish_run(AGENT, old, event("before cancel"))
        .await
        .unwrap();
    timeline.cancel_run(AGENT).await.unwrap();
    let new = timeline
        .begin_run(AGENT, user("new"), "fingerprint-new".into())
        .await
        .unwrap();
    assert_eq!(
        timeline
            .publish_run(AGENT, old, event("stale output"))
            .await
            .unwrap_err()
            .code,
        "STALE_RUN"
    );
    assert_eq!(
        timeline
            .finish_run(AGENT, old, json!({"type":"turn_completed","provider":"pi"}))
            .await
            .unwrap_err()
            .code,
        "STALE_RUN"
    );
    assert_eq!(
        timeline
            .resume_run(AGENT, old, json!({"native_id":"stale"}))
            .await
            .unwrap_err()
            .code,
        "STALE_RUN"
    );
    assert_eq!(
        timeline.manager.get(AGENT).await.unwrap().phase,
        AgentPhase::Running
    );
    timeline
        .publish_run(AGENT, new, event("new output"))
        .await
        .unwrap();
    timeline
        .finish_run(AGENT, new, json!({"type":"turn_completed","provider":"pi"}))
        .await
        .unwrap();
    let rows = timeline.storage.timelines.tail(AGENT, 10).await.unwrap();
    assert_eq!(rows.rows.len(), 4);
    assert_eq!(rows.rows.last().unwrap().seq, 4);
    assert_eq!(rows.rows.last().unwrap().entry.item["text"], "new output");
    assert_eq!(
        timeline.manager.get(AGENT).await.unwrap().phase,
        AgentPhase::Idle
    );
    assert!(
        !timeline
            .storage
            .agents
            .get(AGENT)
            .unwrap()
            .extra
            .contains_key("providerResume")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn receipt_survives_hot_window_eviction_and_restart_without_loading_all_history() {
    let (_home, timeline) = fixture().await;
    let user = json!({"type":"timeline","provider":"pi","turnId":"original","item":{"type":"user_message","text":"first","clientMessageId":"durable-message"}});
    let run = timeline
        .begin_run(AGENT, user, "same-input".into())
        .await
        .unwrap();
    timeline
        .finish_run(AGENT, run, json!({"type":"turn_completed","provider":"pi"}))
        .await
        .unwrap();
    // Exceed the byte budget with fewer than the row-count limit.
    for _ in 0..140 {
        timeline
            .publish(AGENT, event(&"x".repeat(8192)))
            .await
            .unwrap();
    }
    let snapshot = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert!(snapshot.rows.first().unwrap().seq > 1);
    assert!(snapshot.rows.len() <= HISTORY);
    assert!(snapshot.retained_bytes <= HISTORY_BYTES);
    assert_eq!(
        snapshot.retained_bytes,
        snapshot
            .rows
            .iter()
            .map(FrozenRow::encoded_len)
            .sum::<usize>()
    );
    assert!(snapshot.retained_capacity <= HISTORY * 2);
    assert!(snapshot.shadow_rows <= TAIL_SHADOW);
    assert!(snapshot.shadow_capacity <= TAIL_SHADOW * 2);
    assert!(
        timeline
            .receipt(AGENT, "durable-message", "same-input")
            .await
            .unwrap()
    );
    assert_eq!(
        timeline
            .receipt(AGENT, "durable-message", "changed-input")
            .await
            .unwrap_err()
            .code,
        "CONFLICT"
    );
    let restarted = DurableTimeline::new(timeline.storage.clone(), timeline.manager.clone());
    assert!(
        restarted
            .receipt(AGENT, "durable-message", "same-input")
            .await
            .unwrap()
    );
    assert!(
        !restarted
            .receipt(AGENT, "new-message", "new-input")
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn frozen_window_bounds_capacity_and_projected_tail_avoids_row_decode() {
    let (_home, timeline) = fixture().await;
    let mut content = String::new();
    for seq in 1..=600 {
        content.push_str(
            &serde_json::to_string(&json!({
                "seq": seq,
                "timestamp": "2026-12-09T00:00:00Z",
                "provider": "pi",
                "turnId": "one-turn",
                "item": {
                    "type": "assistant_message",
                    "messageId": format!("message-{seq}"),
                    "text": format!("part-{seq}")
                }
            }))
            .unwrap(),
        );
        content.push('\n');
    }
    let path = timeline
        .storage
        .home
        .path()
        .join("timelines")
        .join(format!("{AGENT}.jsonl"));
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, content).unwrap();

    let projected = timeline
        .fetch(
            &json!({"agentId":AGENT,"direction":"tail","limit":20}),
            json!({"provider":"pi"}),
        )
        .await
        .unwrap();
    let entries = projected["payload"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 20);
    assert_eq!(entries.first().unwrap()["seqStart"], 581);
    assert_eq!(entries.last().unwrap()["seqEnd"], 600);

    let snapshot = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert_eq!(snapshot.rows.len(), HISTORY);
    assert_eq!(snapshot.rows.first().unwrap().seq, 89);
    assert!(snapshot.retained_bytes <= HISTORY_BYTES);
    assert_eq!(
        snapshot.retained_bytes,
        snapshot
            .rows
            .iter()
            .map(FrozenRow::encoded_len)
            .sum::<usize>()
    );
    assert!(snapshot.retained_capacity <= HISTORY * 2);
    assert_eq!(snapshot.shadow_rows, TAIL_SHADOW);
    assert!(snapshot.shadow_capacity <= TAIL_SHADOW * 2);
    assert_eq!(snapshot.typed_tail.first().unwrap().seq, 580);
    assert_eq!(snapshot.typed_tail.last().unwrap().seq, 600);
    assert_eq!(
        snapshot.decoded_rows.load(Ordering::Relaxed),
        0,
        "the proven projected tail must use the typed shadow without thawing FrozenRows"
    );

    let canonical = timeline
        .fetch(
            &json!({"agentId":AGENT,"projection":"canonical","direction":"tail","limit":20}),
            json!({"provider":"pi"}),
        )
        .await
        .unwrap();
    assert_eq!(
        canonical["payload"]["entries"].as_array().unwrap().len(),
        20
    );
    assert_eq!(canonical["payload"]["entries"][0]["seqStart"], 581);
    let snapshot = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert_eq!(snapshot.decoded_rows.load(Ordering::Relaxed), HISTORY);
}

#[test]
fn cancelled_projected_reads_keep_their_capacity_until_blocking_work_exits() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (_home, timeline) = fixture().await;
        let timeline = Arc::new(timeline);
        timeline.publish(AGENT, event("committed")).await.unwrap();
        // Occupy this test runtime's only blocking thread so scans remain
        // queued deterministically. Dropping release also unblocks on panic.
        let (release, wait) = std::sync::mpsc::channel::<()>();
        let (started, ready) = oneshot::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            let _ = wait.recv();
        });
        ready.await.unwrap();
        let mut requests = Vec::new();
        for remaining in [1, 0] {
            let reader = timeline.clone();
            requests.push(tokio::spawn(async move {
                reader
                    .fetch(
                        &json!({"agentId":AGENT,"limit":1}),
                        json!({"provider":"pi"}),
                    )
                    .await
            }));
            timeout(Duration::from_secs(5), async {
                while timeline.readers.available_permits() != remaining {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
        for request in requests {
            request.abort();
            assert!(request.await.unwrap_err().is_cancelled());
        }
        assert_eq!(timeline.readers.available_permits(), 0);
        // A third reader waits for the bounded admission window instead of
        // failing immediately. Dropping that waiter must also leave the
        // already-running scans' permits untouched.
        let waiting_request = json!({"agentId":AGENT});
        let mut waiting = Box::pin(timeline.fetch(&waiting_request, json!({"provider":"pi"})));
        assert!(futures_util::poll!(waiting.as_mut()).is_pending());
        timeline.request(AGENT, Command::Snapshot).await.unwrap();
        assert!(futures_util::poll!(waiting.as_mut()).is_pending());
        drop(waiting);
        assert_eq!(timeline.readers.available_permits(), 0);
        // Even with both scans stuck and their callers gone, the per-agent
        // writer still serves snapshots and canonical hot reads on workers.
        let canonical = timeout(
            Duration::from_secs(5),
            timeline.fetch(
                &json!({"agentId":AGENT,"projection":"canonical","limit":1}),
                json!({"provider":"pi"}),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(canonical["payload"]["entries"][0]["seqStart"], 1);
        drop(release);
        blocker.await.unwrap();
        timeout(Duration::from_secs(5), async {
            while timeline.readers.available_permits() != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            timeline
                .publish(AGENT, event("after cancellation"))
                .await
                .unwrap()["payload"]["seq"],
            2
        );
        let page = timeline
            .fetch(
                &json!({"agentId":AGENT,"limit":0}),
                json!({"provider":"pi"}),
            )
            .await
            .unwrap();
        assert_eq!(page["payload"]["endCursor"]["seq"], 2);
    });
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

#[tokio::test]
async fn publish_run_accepts_large_tool_outputs_and_rejects_oversized_without_failing_turn() {
    let (_dir, timeline) = fixture().await;
    let prompt = json!({
        "type": "timeline",
        "provider": "pi",
        "item": {"type": "user_message", "text": "run large tool"}
    });
    let token = timeline
        .begin_run(AGENT, prompt, "fp-large-tool".into())
        .await
        .expect("begin run");

    let sixty_four_kb = "a".repeat(64 * 1024);
    let large_tool = json!({
        "type": "timeline",
        "provider": "pi",
        "item": {
            "type": "tool_call",
            "callId": "call-64k",
            "name": "read",
            "detail": {"type": "read", "filePath": "big.rs", "content": sixty_four_kb},
            "status": "completed",
            "error": null
        }
    });
    timeline
        .publish_run(AGENT, token, large_tool)
        .await
        .expect("64 KiB tool_call must commit cleanly");

    let huge_output = "中".repeat(900_000);
    let huge_tool = json!({
        "type": "timeline",
        "provider": "pi",
        "item": {
            "type": "tool_call",
            "callId": "call-huge",
            "name": "bash",
            "detail": {"type": "shell", "command": "cat huge", "output": huge_output, "exitCode": 0},
            "status": "completed",
            "error": null
        }
    });
    // bug-20261216-6fab6f: oversized provider tool outputs are safely UTF-8 truncated
    // within PROVIDER_EVENT_BYTES so large tool calls never abort the active turn.
    let rows_before = timeline
        .storage
        .timelines
        .tail(AGENT, 10)
        .await
        .expect("tail")
        .rows
        .len();
    let committed = timeline
        .publish_run(AGENT, token, huge_tool)
        .await
        .expect("oversized tool_call must be truncated within budget and committed");
    let committed_json = committed.to_string();
    assert!(
        committed_json.contains("[truncated by rust-paseo]"),
        "truncated output must include visible marker: {committed_json}"
    );
    let rows = timeline
        .storage
        .timelines
        .tail(AGENT, 10)
        .await
        .expect("tail")
        .rows;
    assert_eq!(rows.len(), rows_before + 1, "bounded truncated event must be stored");
    assert!(rows.len() >= 2);
    let mut page = Page::new("tail", None, 10, PAGE_BYTES);
    for row in &rows {
        page.push(row)
            .expect("large tool_call row must pass Page::push");
    }
    assert!(!page.entries().is_empty());
}
