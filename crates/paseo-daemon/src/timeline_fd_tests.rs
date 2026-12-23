//! Linux /proc regressions for durable timeline descriptor ownership.
use super::*;

fn open_timeline_fds(home: &std::path::Path, id: Option<&str>) -> usize {
    let timeline_dir = home.join("timelines");
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| std::fs::read_link(entry.path()).ok())
        .filter(|target| {
            let Some(name) = target.file_name().and_then(|name| name.to_str()) else {
                return false;
            };
            let name = name.strip_suffix(" (deleted)").unwrap_or(name);
            target.starts_with(&timeline_dir)
                && name
                    .strip_suffix(".jsonl")
                    .is_some_and(|stem| id.is_none_or(|id| id == stem))
        })
        .count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retired_writers_release_timeline_fds_and_failed_appends_leave_no_empty_file() {
    const SESSIONS: usize = 500;
    let (home, timeline) = fixture().await;
    let timestamp = now();
    timeline
        .publish(AGENT, event("still active"))
        .await
        .unwrap();
    let mut ids = Vec::with_capacity(SESSIONS);
    for _ in 0..SESSIONS {
        let id = Uuid::new_v4().to_string();
        timeline
            .storage
            .agents
            .upsert(paseo_storage::AgentRecord {
                id: id.clone(),
                provider: "pi".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                created_at: timestamp.clone(),
                updated_at: timestamp.clone(),
                workspace_id: None,
                archived_at: None,
                last_status: "idle".into(),
                labels: Default::default(),
                metadata: Default::default(),
                extra: Default::default(),
            })
            .await
            .unwrap();
        timeline.publish(&id, event("short-lived")).await.unwrap();
        timeline
            .publish(&id, event("same writer again"))
            .await
            .unwrap();
        // An idle writer may be evicted immediately if the budget is full.
        assert!(open_timeline_fds(home.path(), Some(&id)) <= 2);
        ids.push(id);
    }
    // Each idle writer costs three permits (writer, read prefix, txn lock).
    assert!(open_timeline_fds(home.path(), None) <= 2 * (IDLE_WRITER_CACHE_SIZE / 3 + 1));
    for id in ids {
        // Delete directly, without going through the archive/rollback helpers.
        let mut stopped = timeline
            .cells
            .read(&id, |slot| slot.unwrap().stopped.clone())
            .await;
        timeline.storage.agents.remove(&id).await.unwrap();
        timeout(Duration::from_secs(5), stopped.changed())
            .await
            .expect("deleted writer still held open")
            .unwrap_err();
    }
    assert_eq!(
        open_timeline_fds(home.path(), None),
        open_timeline_fds(home.path(), Some(AGENT))
    );
    timeline
        .publish(AGENT, event("still writable"))
        .await
        .unwrap();
    assert_eq!(timeline.cells.collect(|_| ()).await.len(), 1);
    timeline.retire(AGENT).await;
    assert_eq!(open_timeline_fds(home.path(), None), 0);

    let store = paseo_storage::TimelineStore::new(home.path().join("timelines"));
    for _ in 0..SESSIONS {
        let id = Uuid::new_v4().to_string();
        let failed = store
            .append_if_head(
                &id,
                paseo_storage::TimelineEntry {
                    timestamp: timestamp.clone(),
                    item: json!({"type":"assistant_message","text":"must not persist"}),
                    extra: Default::default(),
                },
                1,
            )
            .await;
        assert!(failed.is_err());
        assert!(
            !home
                .path()
                .join("timelines")
                .join(format!("{id}.jsonl"))
                .exists()
        );
    }
    assert_eq!(open_timeline_fds(home.path(), None), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dispatcher_archive_closes_its_timeline_writer() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let timeline = dispatcher.timeline_for_test();
    for _ in 0..500 {
        let id = Uuid::new_v4().to_string();
        let created = dispatcher
            .dispatch(json!({"type":"agent.create.request","requestId":id,"agentId":id,"config":{"provider":"pi","cwd":cwd.path()}}))
            .await;
        assert_eq!(created["type"], "agent.create.response", "{created}");
        timeline.publish(&id, event("archive me")).await.unwrap();
        assert_eq!(open_timeline_fds(home.path(), Some(&id)), 2);

        let archived = dispatcher
            .dispatch(json!({"type":"archive_agent_request","requestId":id,"agentId":id}))
            .await;
        assert_eq!(archived["type"], "agent_archived", "{archived}");
        assert_eq!(open_timeline_fds(home.path(), Some(&id)), 0);
        // Closing the live writer must not make archived history inaccessible.
        let canonical = json!({"agentId":id,"projection":"canonical"});
        let projected = json!({"agentId":id,"projection":"projected"});
        let (history, projection) = tokio::join!(
            timeline.fetch(&canonical, json!({})),
            timeline.fetch(&projected, json!({})),
        );
        assert_eq!(
            history.unwrap()["payload"]["entries"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        let cursor = projection.unwrap()["payload"]["endCursor"].clone();
        assert_eq!(cursor["seq"], 1);
        // No explicit retire here: both archived readers must be self-cleaning.
        timeout(Duration::from_secs(5), async {
            while timeline.cells.read(&id, |slot| slot.is_some()).await {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("archived history reader stayed cached");
        assert_eq!(open_timeline_fds(home.path(), None), 0);
        assert!(timeline.child_activity().await.unwrap().is_empty());
        let next = timeline
            .fetch(
                &json!({"agentId":id,"cursor":cursor,"direction":"after"}),
                json!({}),
            )
            .await
            .unwrap();
        assert_eq!(next["payload"]["reset"], false, "{next}");
        assert_eq!(next["payload"]["entries"], json!([]));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn five_hundred_failed_initial_creations_release_their_timeline_handles() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let config = crate::provider_runs::ProviderLaunchConfig {
        pi: home.path().join("nonexistent-provider"),
        ..Default::default()
    };
    let dispatcher = SessionDispatcher::open_with_providers(home.path(), config)
        .await
        .unwrap();
    for _ in 0..500 {
        let id = Uuid::new_v4().to_string();
        let response = dispatcher
            .dispatch(
                json!({"type":"agent.create.request","requestId":id,"agentId":id,
                "config":{"provider":"pi","cwd":cwd.path()},"initialPrompt":"offline failure"}),
            )
            .await;
        assert_eq!(response["type"], "rpc_error", "{response}");
        assert!(
            response["payload"]["error"]
                .as_str()
                .unwrap()
                .contains("spawn_failed"),
            "{response}"
        );
        assert!(dispatcher.storage().agents.get(&id).is_some(), "{response}");
        let path = home.path().join("timelines").join(format!("{id}.jsonl"));
        assert_ne!(
            std::fs::metadata(path).unwrap().len(),
            0,
            "the admitted prompt must survive failed launch"
        );
    }
    wait_for_timeline_fds(home.path(), 0).await;
}

#[tokio::test]
async fn real_emfile_distinguishes_local_storage_and_spawn_exhaustion() {
    const CHILD: &str = "RUST_PASEO_TIMELINE_EMFILE_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // Affect only this child, never the other tests or a running daemon.
        let child = tokio::process::Command::new("sh")
            .args(["-c", "ulimit -Sn 64 && exec \"$@\"", "sh"])
            .arg(std::env::current_exe().unwrap())
            .args(["--exact", "durable_timeline::tests::fd_tests::real_emfile_distinguishes_local_storage_and_spawn_exhaustion", "--nocapture"])
            .env(CHILD, "1")
            .kill_on_drop(true)
            .output();
        let output = timeout(Duration::from_secs(30), child)
            .await
            .unwrap()
            .unwrap();
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "{output:?}"
        );
        return;
    }

    let home = tempfile::tempdir().unwrap();
    let config = crate::provider_runs::ProviderLaunchConfig {
        pi: "/bin/true".into(),
        ..Default::default()
    };
    let dispatcher = SessionDispatcher::open_with_providers(home.path(), config)
        .await
        .unwrap();
    let timeline = dispatcher.timeline_for_test();
    let mut request = json!({"type":"agent.create.request","requestId":"emfile", "agentId":AGENT,
        "config":{"provider":"pi","cwd":home.path()}});
    let response = dispatcher.dispatch(request.clone()).await;
    assert_eq!(response["type"], "agent.create.response", "{response}");
    timeline.request(AGENT, Command::Snapshot).await.unwrap();
    let mut held = Vec::new();
    loop {
        assert!(held.len() < 64, "child limit not applied");
        match std::fs::File::open("/dev/null") {
            Ok(file) => held.push(file),
            Err(error) => {
                assert_eq!(error.raw_os_error(), Some(libc::EMFILE));
                break;
            }
        }
    }
    let error = timeline
        .publish(AGENT, event("no descriptors"))
        .await
        .unwrap_err();
    assert_eq!(error.code, "LOCAL_RESOURCE_EXHAUSTED");
    assert!(
        !home
            .path()
            .join("timelines")
            .join(format!("{AGENT}.jsonl"))
            .exists()
    );

    // Atomic agent record creation uses a temporary file before any prompt
    // is admitted. Its open error must keep the same errno as a timeline open.
    let rejected_id = Uuid::new_v4().to_string();
    request["requestId"] = json!("create-emfile");
    request["agentId"] = json!(rejected_id);
    request["initialPrompt"] = json!("offline");
    let rejected = dispatcher.dispatch(request.clone()).await;
    assert_eq!(
        rejected["payload"]["code"], "LOCAL_RESOURCE_EXHAUSTED",
        "{rejected}"
    );
    assert!(dispatcher.storage().agents.get(&rejected_id).is_none());
    assert!(
        !home
            .path()
            .join("timelines")
            .join(format!("{rejected_id}.jsonl"))
            .exists()
    );

    // The complementary real spawn path (including errno, correlation
    // and recovery) runs in startup_emfile_is_logged_and_a_later_launch_recovers.
    drop(held);
    assert_eq!(open_timeline_fds(home.path(), None), 0);
    timeline.publish(AGENT, event("recovered")).await.unwrap();
}

#[tokio::test]
async fn active_updates_keep_the_writer_but_archive_fences_new_readers() {
    let (_home, timeline) = fixture().await;
    let sender = timeline.cell(AGENT).await.unwrap();
    let update = |archived: bool| {
        timeline.storage.agents.update(AGENT, move |record| {
            record.updated_at = now();
            record.archived_at = archived.then(now);
            Ok(())
        })
    };
    update(false).await.unwrap();
    assert!(sender.same_channel(&timeline.cell(AGENT).await.unwrap()));
    let (tx, rx) = oneshot::channel();
    sender.try_send(Command::Snapshot(tx)).unwrap();
    update(true).await.unwrap();
    // The old sender is still held; no archive reader may join that generation.
    let reader = timeline.request(AGENT, Command::Snapshot);
    tokio::pin!(reader);
    assert!(
        timeout(Duration::from_millis(50), &mut reader)
            .await
            .is_err()
    );
    drop(sender);
    let active = rx.await.unwrap().unwrap();
    let archived = timeout(Duration::from_secs(5), reader)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(active.epoch, archived.epoch);
    update(false).await.unwrap();
    let reopened = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert_ne!(reopened.epoch, archived.epoch);
}

#[tokio::test]
async fn failed_append_head_check_does_not_create_timeline_file() {
    let home = tempfile::tempdir().unwrap();
    let store = paseo_storage::TimelineStore::new(home.path());
    let id = Uuid::new_v4().to_string();
    let failed = store
        .append_if_head(
            &id,
            paseo_storage::TimelineEntry {
                timestamp: now(),
                item: json!({"type":"assistant_message","text":"not committed"}),
                extra: Default::default(),
            },
            1,
        )
        .await;
    assert!(failed.is_err());
    assert!(!home.path().join(format!("{id}.jsonl")).exists());
    // The optimistic head check passes, but serialization exceeds MAX_ROW.
    let oversized = paseo_storage::TimelineEntry {
        timestamp: now(),
        item: json!({"text":"x".repeat(4 * 1024 * 1024)}),
        extra: Default::default(),
    };
    assert!(store.append_if_head(&id, oversized, 0).await.is_err());
    assert!(!home.path().join(format!("{id}.jsonl")).exists());
}

#[tokio::test]
async fn overlapping_prefixes_share_one_file_until_the_inode_changes() {
    let (home, timeline) = fixture().await;
    timeline.publish(AGENT, event("one")).await.unwrap();
    let first = timeline.storage.timelines.snapshot(AGENT).await.unwrap();
    timeline.publish(AGENT, event("two")).await.unwrap();
    let second = timeline.storage.timelines.snapshot(AGENT).await.unwrap();
    assert_eq!((first.head, second.head), (1, 2));
    // Exactly one read-only FD, independent of the group-commit write FD.
    timeline.retire(AGENT).await;
    assert_eq!(open_timeline_fds(home.path(), Some(AGENT)), 1);
    let path = home.path().join("timelines").join(format!("{AGENT}.jsonl"));
    let replacement = home.path().join("new-source");
    std::fs::write(&replacement, b"").unwrap();
    std::fs::rename(replacement, path).unwrap();
    let fresh = timeline.storage.timelines.snapshot(AGENT).await.unwrap();
    assert_eq!(
        fresh.head, 0,
        "a replaced path must not reuse the old inode"
    );
    assert_eq!(open_timeline_fds(home.path(), Some(AGENT)), 2);
    let mut seqs = Vec::new();
    first
        .scan(|row| {
            seqs.push(row.seq);
            Ok(())
        })
        .unwrap();
    assert_eq!(seqs, vec![1]);
    drop((first, second, fresh));
    timeline.retire(AGENT).await;
    assert_eq!(open_timeline_fds(home.path(), None), 0);
}
