#[path = "provider_output_tests.rs"]
mod provider_output_tests;

use super::*;
use crate::dispatch::SessionDispatcher;
use std::time::Duration;
use tokio::time::timeout;

#[cfg(target_os = "linux")]
#[path = "timeline_fd_tests.rs"]
mod fd_tests;

async fn begin_active_turn(timeline: &DurableTimeline) -> RunToken {
    let user = json!({
        "type":"timeline", "provider":"pi", "turnId":"active",
        "item":{"type":"user_message","text":"offline"}
    });
    timeline
        .begin_run(AGENT, user, "first".into())
        .await
        .unwrap()
}

#[tokio::test]
async fn failed_active_append_drops_invalidated_pins_before_reload() {
    let (home, timeline) = fixture().await;
    let token = begin_active_turn(&timeline).await;
    let snapshot = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    let view = Arc::downgrade(&snapshot.view);
    drop(snapshot);
    assert!(view.upgrade().is_some(), "active writer should stay warm");

    let path = home.path().join("timelines").join(format!("{AGENT}.jsonl"));
    let saved = path.with_extension("saved");
    std::fs::rename(&path, &saved).unwrap();
    std::fs::create_dir(&path).unwrap();
    let result = timeline.publish_run(AGENT, token, event("fail")).await;
    assert!(result.is_err());
    // No new command or successful disk read should be needed to release it.
    assert!(view.upgrade().is_none());
    std::fs::remove_dir(&path).unwrap();
    std::fs::rename(&saved, &path).unwrap();
    let next = timeline
        .publish_run(AGENT, token, event("retry"))
        .await
        .unwrap();
    assert_eq!(next["payload"]["seq"], 2);
    timeline.cancel_run(AGENT).await.unwrap();
}

#[tokio::test]
async fn failed_cancel_persistence_does_not_keep_a_writer_active() {
    let (home, timeline) = fixture().await;
    let _full = timeline
        .cache
        .budget
        .try_acquire_many(IDLE_WRITER_CACHE_SIZE as u32)
        .unwrap();
    begin_active_turn(&timeline).await;
    let active = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    let record = timeline.storage.agents.get(AGENT).unwrap();
    let path = home
        .path()
        .join("agents")
        .join(paseo_storage::AgentRecord::project_directory(&record.cwd))
        .join(format!("{AGENT}.json"));
    // Replace only the temporary registry target, after successful admission.
    std::fs::rename(&path, path.with_extension("saved")).unwrap();
    std::fs::create_dir(&path).unwrap();
    assert!(timeline.cancel_run(AGENT).await.is_err());
    let idle = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert!(!Arc::ptr_eq(&active.view, &idle.view));
    assert_eq!(active.head, idle.head);
}

#[tokio::test]
async fn full_idle_cache_evicts_writer_pins_but_preserves_reader_and_live_cursor() {
    let (_home, timeline) = fixture().await;
    let _full = timeline
        .cache
        .budget
        .try_acquire_many(IDLE_WRITER_CACHE_SIZE as u32)
        .unwrap();
    let mut live = timeline.subscribe(AGENT, None).await.unwrap();
    timeline.publish(AGENT, event("first")).await.unwrap();
    let old = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    let reloaded = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert!(!Arc::ptr_eq(&old.view, &reloaded.view));
    assert_eq!(live.epoch, reloaded.epoch);
    timeline.publish(AGENT, event("second")).await.unwrap();
    for seq in 1..=2 {
        let wire = timeout(Duration::from_secs(2), live.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(wire["payload"]["epoch"], live.epoch);
        assert_eq!(wire["payload"]["seq"], seq);
    }
    let mut seqs = Vec::new();
    old.manifest
        .scan(|row| {
            seqs.push(row.seq);
            Ok(())
        })
        .unwrap();
    assert_eq!(seqs, [1]);
}

#[tokio::test]
async fn c2_zero_readers_skip_encoding_and_mixed_readers_share_the_final_wire() {
    let (_home, timeline) = fixture().await;
    let mut state = State::new(None, None);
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

#[tokio::test]
async fn committed_projection_updates_reuse_unshared_projection_storage() {
    let (_home, timeline) = fixture().await;
    let mut state = State::new(None, None);
    state.load(&timeline.storage, AGENT).await.unwrap();
    state
        .publish(&timeline.storage, AGENT, event("first committed row"), None)
        .await
        .unwrap();

    let previous_view = Arc::clone(&state.view);
    assert_eq!(Arc::strong_count(&state.view), 2);
    drop(previous_view);

    let view_ptr = Arc::as_ptr(&state.view);
    state
        .publish(
            &timeline.storage,
            AGENT,
            event("second committed row"),
            None,
        )
        .await
        .unwrap();

    assert_eq!(Arc::as_ptr(&state.view), view_ptr);
    assert_eq!(state.view.head(), 2);
}

#[tokio::test]
async fn committed_projection_updates_preserve_an_overlapping_reader_snapshot() {
    let (_home, timeline) = fixture().await;
    let mut state = State::new(None, None);
    state.load(&timeline.storage, AGENT).await.unwrap();
    state
        .publish(&timeline.storage, AGENT, event("first committed row"), None)
        .await
        .unwrap();

    let reader_snapshot = state.view.clone();
    let previous_head = reader_snapshot.head();
    assert_eq!(Arc::strong_count(&state.view), 2);

    state
        .publish(
            &timeline.storage,
            AGENT,
            event("second committed row"),
            None,
        )
        .await
        .unwrap();

    assert_eq!(reader_snapshot.head(), previous_head);
    assert_eq!(state.view.head(), previous_head + 1);
    assert!(!Arc::ptr_eq(&reader_snapshot, &state.view));
}

pub(super) const AGENT: &str = "00000000-0000-4000-8000-000000000999";
pub(super) async fn fixture() -> (tempfile::TempDir, DurableTimeline) {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let response = dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":AGENT,"config":{"provider":"pi","cwd":cwd.path()}})).await;
    assert_eq!(response["type"], "agent.create.response", "{response}");
    let timeline = DurableTimeline::new(
        dispatcher.storage().snapshot(),
        dispatcher.manager().clone(),
    );
    (home, timeline)
}
pub(super) fn event(text: &str) -> Value {
    json!({"type":"timeline","provider":"pi","item":{"type":"assistant_message","text":text}})
}

fn open_timeline_fds(root: &std::path::Path) -> (usize, usize) {
    let directory = root.join("timelines");
    let mut files = 0;
    let mut locks = 0;
    for entry in std::fs::read_dir("/proc/self/fd").unwrap().flatten() {
        if let Ok(path) = std::fs::read_link(entry.path())
            && path.starts_with(&directory)
        {
            if path.extension().is_some_and(|ext| ext == "jsonl") {
                files += 1;
            } else if path.extension().is_some_and(|ext| ext == "lock") {
                locks += 1;
            }
        }
    }
    (files, locks)
}

async fn wait_for_timeline_fds(root: &std::path::Path, readers: usize) {
    timeout(Duration::from_secs(3), async {
        while open_timeline_fds(root) != (readers, 0) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "expected {readers} reader FDs and no locks, got {:?}",
            open_timeline_fds(root)
        )
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_timeline_writers_release_pinned_file_descriptors_and_reload_history() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let timeline = Arc::new(DurableTimeline::with_idle_unload(
        dispatcher.storage().snapshot(),
        dispatcher.manager().clone(),
        Duration::from_millis(100),
    ));
    let mut ids = Vec::new();
    for index in 0..24 {
        let id = Uuid::new_v4().to_string();
        let response = dispatcher
            .dispatch(json!({
                "type":"agent.create.request", "requestId":format!("fd-create-{index}"),
                "agentId":id, "config":{"provider":"pi", "cwd":cwd.path()}
            }))
            .await;
        assert_eq!(response["type"], "agent.create.response", "{response}");
        ids.push(id);
    }

    let ids = Arc::new(ids);
    let mut starts = tokio::task::JoinSet::new();
    for index in 0..ids.len() {
        let ids = ids.clone();
        let timeline = timeline.clone();
        starts.spawn(async move {
            timeline
                .publish(&ids[index], event("before idle"))
                .await
                .unwrap();
            timeline.request(&ids[index], Command::Snapshot).await
        });
    }
    // Retain immutable reader snapshots while the batch settles. A slow CI
    // machine may already idle-unload an earlier writer, but these readers must
    // still pin exactly one source FD per timeline until dropped.
    let mut snapshots = Vec::new();
    while let Some(result) = starts.join_next().await {
        snapshots.push(result.unwrap().unwrap());
    }
    // Group commit pins a separate write file and transaction lock. Wait
    // for those to close before counting the independent snapshot pins.
    wait_for_timeline_fds(home.path(), ids.len()).await;
    for snapshot in &snapshots {
        let mut seqs = Vec::new();
        snapshot
            .manifest
            .scan(|row| {
                seqs.push(row.seq);
                Ok(())
            })
            .unwrap();
        assert_eq!(seqs, [1]);
    }
    drop(snapshots);
    wait_for_timeline_fds(home.path(), 0).await;

    // A cache loaded only for reading has no TimelineWriter or last commit.
    // It still must age out without needing another command or a shutdown.
    let snapshot = timeline.request(&ids[0], Command::Snapshot).await.unwrap();
    assert_eq!(snapshot.head, 1);
    assert_eq!(open_timeline_fds(home.path()), (1, 0));
    drop(snapshot);
    wait_for_timeline_fds(home.path(), 0).await;

    timeline
        .publish(&ids[0], event("after reload"))
        .await
        .unwrap();
    let rows = timeline.storage.timelines.tail(&ids[0], 2).await.unwrap();
    assert_eq!(
        rows.rows.iter().map(|row| row.seq).collect::<Vec<_>>(),
        [1, 2]
    );
    assert_eq!(rows.rows[0].entry.item["text"], "before idle");
    assert_eq!(rows.rows[1].entry.item["text"], "after reload");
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
    let before_stale_failure = timeline.storage.agents.get(AGENT).unwrap();
    assert_eq!(
        timeline
            .finish_run(
                AGENT,
                old,
                json!({"type":"turn_failed","provider":"pi","error":"stale provider failure"}),
            )
            .await
            .unwrap_err()
            .code,
        "STALE_RUN"
    );
    assert_eq!(
        timeline.storage.agents.get(AGENT).unwrap(),
        before_stale_failure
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
    assert!(
        snapshot
            .rows
            .iter()
            .all(|frozen| frozen.row.read().unwrap().seq == frozen.seq)
    );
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
async fn typed_window_bounds_capacity_and_snapshots_share_rows_without_json_thawing() {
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
    let shared = snapshot.rows.last().unwrap().row.clone();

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
    assert!(Arc::ptr_eq(&shared, &snapshot.rows.last().unwrap().row));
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
        let capacity = timeline.readers.available_permits();
        assert_eq!(capacity, 2);
        for remaining in (0..capacity).rev() {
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
        // Even with all scans stuck and their callers gone, the per-agent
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
            while timeline.readers.available_permits() != capacity {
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
    assert_eq!(
        rows.len(),
        rows_before + 1,
        "bounded truncated event must be stored"
    );
    assert!(rows.len() >= 2);
    let mut page = Page::new("tail", None, 10, PAGE_BYTES);
    for row in &rows {
        page.push(row)
            .expect("large tool_call row must pass Page::push");
    }
    assert!(!page.entries().is_empty());
}

#[tokio::test]
async fn failed_turn_without_turn_id_persists_a_readable_diagnostic_row() {
    let (home, timeline) = fixture().await;
    let user = json!({"type":"timeline","provider":"pi","item":{"type":"user_message","text":"no turn id","clientMessageId":"no-turn-id"}});
    let token = timeline
        .begin_run(AGENT, user, "no-turn-id".into())
        .await
        .unwrap();
    timeline
        .finish_run(
            AGENT,
            token,
            json!({"type":"turn_failed","provider":"pi","error":"Provider process exited before completing the turn"}),
        )
        .await
        .unwrap();
    let tail = timeline.storage.timelines.tail(AGENT, 10).await.unwrap();
    let row = tail
        .rows
        .iter()
        .find(|row| row.entry.item["type"] == "error")
        .expect("diagnostic row persisted");
    assert!(
        row.entry.item["message"]
            .as_str()
            .unwrap()
            .contains("PROVIDER_EXITED")
    );
    assert!(!row.entry.extra.contains_key("turnId"));
    let reopened = Storage::open(home.path()).await.unwrap();
    let replay = reopened.timelines.tail(AGENT, 10).await.unwrap();
    assert_eq!(replay.rows.len(), tail.rows.len());
    assert!(
        replay
            .rows
            .iter()
            .any(|row| row.entry.item["type"] == "error")
    );
}

#[cfg(test)]
#[path = "wait_boundary_tests.rs"]
mod wait_boundary_tests;

#[path = "history_boundary_tests.rs"]
mod history_boundary_tests;

#[path = "failure_receipt_tests.rs"]
mod failure_receipt_tests;

#[path = "terminal_storage_tests.rs"]
mod terminal_storage_tests;

#[path = "admission_storage_tests.rs"]
mod admission_storage_tests;

#[path = "timeline_generation_tests.rs"]
mod timeline_generation_tests;

#[test]
fn retained_assistant_bytes_round_trip_without_compacting_receipts() {
    let mut state = State::new(None, None);
    let mut row = TimelineRow {
        seq: 1,
        entry: TimelineEntry {
            timestamp: now(),
            item: json!({"type":"assistant_message", "text":"甲\n🙂", "other":"extra"}),
            extra: BTreeMap::from([
                ("turnId".into(), json!("turn-1")),
                ("provider".into(), json!("pi")),
            ]),
        },
    };
    state.retain(row.clone()).unwrap();
    let first = state.rows[0].clone();
    let RetainedRow::Assistant(bytes) = first.row.as_ref() else {
        panic!("ordinary assistant output should keep the encoded row");
    };
    assert_eq!(bytes.len(), state.bytes);
    assert_eq!(bytes.as_ref(), serde_json::to_vec(&row).unwrap());
    assert_eq!(first.row.read().unwrap().as_ref(), &row);
    row.seq = 2;
    row.entry.item = json!({"type":"user_message","clientMessageId":"keep"});
    state.retain(row.clone()).unwrap();
    assert!(matches!(state.rows[1].row.as_ref(), RetainedRow::Full(_)));
    row.seq = 3;
    row.entry.item = json!({"type":"assistant_message","text":"rich","meta":{"n":1.0}});
    state.retain(row.clone()).unwrap();
    assert!(matches!(state.rows[2].row.as_ref(), RetainedRow::Full(_)));
    row.seq = 4;
    row.entry.item = json!({"type":"tool_call","name":"send"});
    row.entry
        .extra
        .insert("messageFingerprint".into(), json!("abc"));
    state.retain(row.clone()).unwrap();
    assert!(matches!(state.rows[3].row.as_ref(), RetainedRow::Full(_)));
    state.unload();
    assert_eq!(first.row.read().unwrap().seq, 1);
    assert!(RetainedRow::Assistant(Box::new([])).read().is_err());
}

#[test]
fn assistant_history_only_recycles_exclusive_evicted_rows() {
    let mut state = State::new(None, None);
    let message = |seq, text: &str| TimelineRow {
        seq,
        entry: TimelineEntry {
            timestamp: "2026-12-01T00:00:00.000Z".into(),
            item: json!({"type":"assistant_message","text":text}),
            extra: BTreeMap::new(),
        },
    };
    let buffer = |entry: &FrozenRow| match entry.row.as_ref() {
        RetainedRow::Assistant(bytes) => bytes.as_ptr(),
        RetainedRow::Full(_) => panic!("expected plain assistant"),
    };
    // All sequence numbers have the same encoded width.
    for seq in 1000..1000 + HISTORY as u64 {
        state.retain(message(seq, "abc")).unwrap();
    }
    let start = 1000 + HISTORY as u64;
    let owner = Arc::as_ptr(&state.rows[0].row);
    let bytes = buffer(&state.rows[0]);
    let pinned = state.rows[1].clone();
    state.retain(message(start, "xyz")).unwrap();
    let last = state.rows.back().unwrap();
    assert_eq!(Arc::as_ptr(&last.row), owner);
    assert_eq!(buffer(last), bytes);
    assert_eq!(last.row.read().unwrap().as_ref(), &message(start, "xyz"));
    state.retain(message(start + 1, "xyz")).unwrap();
    assert!(!Arc::ptr_eq(&state.rows.back().unwrap().row, &pinned.row));
    assert_eq!(pinned.row.read().unwrap().as_ref(), &message(1001, "abc"));
    for (i, text) in ["新消息".repeat(500), String::new()]
        .into_iter()
        .enumerate()
    {
        let row = message(start + 2 + i as u64, &text);
        state.retain(row.clone()).unwrap();
        let last = state.rows.back().unwrap();
        assert_eq!(last.encoded_len(), serde_json::to_vec(&row).unwrap().len());
        assert_eq!(last.row.read().unwrap().as_ref(), &row);
    }
    let mut receipt = message(start + 4, "xyz");
    receipt
        .entry
        .extra
        .insert("messageFingerprint".into(), json!("keep"));
    state.retain(receipt.clone()).unwrap();
    let last = state.rows.back().unwrap();
    assert!(matches!(last.row.as_ref(), RetainedRow::Full(_)));
    assert_eq!(last.row.read().unwrap().as_ref(), &receipt);
    assert_eq!(state.rows.len(), HISTORY);
    assert_eq!(state.rows[0].seq, 1005);
    assert_eq!(
        state.bytes,
        state.rows.iter().map(FrozenRow::encoded_len).sum::<usize>()
    );
}

#[tokio::test]
async fn ready_pi_text_commits_once_in_sequence_and_rejects_stale_runs() {
    let (home, timeline) = fixture().await;
    let token = begin_active_turn(&timeline).await;
    let mut live = timeline.subscribe(AGENT, None).await.unwrap();
    let before = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    let events = (0..RUN_TEXT_ROWS)
        .map(|n| {
            let mut row = event(&format!("part-{n}"));
            row["turnId"] = json!("active");
            row["item"]["messageId"] = json!(format!("m-{n}"));
            row
        })
        .collect::<Vec<_>>();
    for (key, value) in [
        ("turnId", json!("previous")),
        ("turnId", Value::Null),
        ("provider", json!("claude")),
        ("providerPromptText", json!("other")),
        ("turnMetrics", json!({})),
    ] {
        let mut bad = events.clone();
        bad[1][key] = value;
        assert!(
            timeline.publish_run_text(AGENT, token, bad).await.is_err(),
            "{key}"
        );
    }
    let mut bad = events.clone();
    bad[1]["item"]["text"] = json!("");
    assert!(timeline.publish_run_text(AGENT, token, bad).await.is_err());
    let mut bad = events.clone();
    bad[1]["item"]["type"] = json!("tool_call");
    assert!(timeline.publish_run_text(AGENT, token, bad).await.is_err());
    assert!(
        timeline
            .publish_run_text(AGENT, token, events[..1].to_vec())
            .await
            .is_err()
    );
    assert!(
        timeline
            .publish_run_text(AGENT, token, vec![event("x"); RUN_TEXT_ROWS + 1])
            .await
            .is_err()
    );
    let mut bad = events.clone();
    bad[1]["item"]["text"] = json!("x".repeat(EVENT_BYTES + 1));
    assert!(timeline.publish_run_text(AGENT, token, bad).await.is_err());
    timeline
        .publish_run_text(AGENT, token, events.clone())
        .await
        .unwrap();
    let after = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert_eq!(after.committed_batches, before.committed_batches + 1);
    assert_eq!(before.head, 1);
    let (_other_home, other) = fixture().await;
    let other_token = begin_active_turn(&other).await;
    for row in &events {
        other
            .publish_run(AGENT, other_token, row.clone())
            .await
            .unwrap();
    }
    let single = other.request(AGENT, Command::Snapshot).await.unwrap();
    let normalize = |mut rows: Vec<Value>| {
        for row in &mut rows {
            row.as_object_mut().unwrap().remove("timestamp");
        }
        rows
    };
    assert_eq!(
        normalize(after.view.rows().unwrap()),
        normalize(single.view.rows().unwrap())
    );
    for seq in 2..=1 + RUN_TEXT_ROWS {
        let wire = timeout(Duration::from_secs(2), live.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(wire["payload"]["seq"], seq);
    }
    let restored = timeline.storage.timelines.snapshot(AGENT).await.unwrap();
    assert_eq!(restored.replay("pi".into()).unwrap().head(), after.head);
    assert_eq!(after.head, 1 + RUN_TEXT_ROWS as u64);
    let path = home.path().join("timelines").join(format!("{AGENT}.jsonl"));
    let contents = std::fs::read_to_string(&path).unwrap();
    let rows: Vec<Value> = contents
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(rows.len(), 1 + RUN_TEXT_ROWS);
    for (n, row) in rows[1..].iter().enumerate() {
        assert_eq!(row["seq"], n + 2);
        assert_eq!(row["item"], events[n]["item"]);
        assert_eq!(row["turnId"], "active");
    }
    let saved = path.with_extension("saved");
    std::fs::rename(&path, &saved).unwrap();
    std::fs::create_dir(&path).unwrap();
    assert!(
        timeline
            .publish_run_text(AGENT, token, events.clone())
            .await
            .is_err()
    );
    std::fs::remove_dir(&path).unwrap();
    std::fs::rename(&saved, &path).unwrap();
    assert_eq!(
        timeline
            .request(AGENT, Command::Snapshot)
            .await
            .unwrap()
            .head,
        after.head
    );
    timeline.cancel_run(AGENT).await.unwrap();
    assert!(
        timeline
            .publish_run_text(AGENT, token, events)
            .await
            .is_err()
    );
    assert_eq!(std::fs::read_to_string(path).unwrap(), contents);
}
