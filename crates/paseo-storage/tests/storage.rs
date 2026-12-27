use std::{fs, io::Write, sync::Arc};

use base64::{Engine, engine::general_purpose::STANDARD};
use paseo_storage::{
    AgentRecord, AgentStorage, DaemonKeyPair, HomeStorage, JsonRegistry, Storage, TimelineEntry,
    TimelineStore, write_file_atomic, write_json_atomic,
};
use serde_json::{Value, json};
use tempfile::tempdir;

fn record(id: &str) -> AgentRecord {
    serde_json::from_value(json!({
        "id": id, "provider": "pi", "cwd": "/tmp/project", "workspaceId": "ws_1",
        "createdAt": "2026-12-08T00:00:00.000Z", "updatedAt": "2026-12-08T00:00:00.000Z",
        "config": {"model": "test", "thinkingOptionId": "max"},
        "persistence": {"provider": "pi", "sessionId": "temporary-session"},
        "owner": {"kind": "external"}, "customFutureField": {"preserved": true}
    }))
    .unwrap()
}

fn entry(item: Value) -> TimelineEntry {
    TimelineEntry {
        timestamp: "2026-12-08T00:00:00.000Z".into(),
        item,
        extra: Default::default(),
    }
}

#[tokio::test]
async fn explicit_home_missing_reads_do_not_create_files() {
    let dir = tempdir().unwrap();
    let home = dir.path().join("isolated-home");
    let store = Storage::open(&home).await.unwrap();
    assert!(!home.exists());
    assert!(store.home.read_config().await.unwrap().is_none());
    assert!(store.home.read_server_id().await.unwrap().is_none());
    assert!(store.home.read_daemon_keypair().await.unwrap().is_none());
    assert!(store.home.read_local_credential().await.unwrap().is_none());
    assert!(store.agents.list_all().is_empty());
    assert!(store.projects.list_all().is_empty());
    assert!(
        store
            .timelines
            .tail("missing", 5)
            .await
            .unwrap()
            .rows
            .is_empty()
    );
    assert!(!home.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn identity_and_config_roundtrip_are_private_and_stable() {
    let dir = tempdir().unwrap();
    let home = HomeStorage::new(dir.path());
    let config = json!({"version": 1, "daemon": {"listen": "127.0.0.1:0"}, "agents": {"providers": {"pi": {"custom": ["keep"]}}}});
    home.write_config(config.clone()).await.unwrap();
    assert_eq!(home.read_config().await.unwrap(), Some(config));
    let mut tasks = Vec::new();
    for _ in 0..24 {
        let home = home.clone();
        tasks.push(tokio::spawn(async move {
            home.get_or_create_server_id().await.unwrap()
        }));
    }
    let mut ids = Vec::new();
    for task in tasks {
        ids.push(task.await.unwrap());
    }
    assert!(ids.iter().all(|id| id == &ids[0]));
    assert!(ids[0].starts_with("srv_"));
    assert_eq!(ids[0].len(), 16);
    assert_eq!(
        fs::read_to_string(dir.path().join("server-id")).unwrap(),
        format!("{}\n", ids[0])
    );
    let token = home.rotate_local_credential().await.unwrap();
    assert_eq!(token.len(), 43);
    assert!(home.read_local_credential().await.unwrap().as_deref() == Some(token.as_str()));
    let pair = DaemonKeyPair {
        v: 2,
        public_key_b64: STANDARD.encode([7; 32]),
        secret_key_b64: STANDARD.encode([9; 32]),
        extra: Default::default(),
    };
    home.write_daemon_keypair(pair.clone()).await.unwrap();
    assert!(home.read_daemon_keypair().await.unwrap().unwrap() == pair);
    let reused = home
        .get_or_create_daemon_keypair(|| panic!("existing identity must be reused"))
        .await
        .unwrap();
    assert!(reused == pair);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for name in [
            "config.json",
            "server-id",
            "local-credential",
            "daemon-keypair.json",
        ] {
            assert_eq!(
                fs::metadata(dir.path().join(name))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
    }
    home.delete_local_credential().await.unwrap();
    home.delete_local_credential().await.unwrap();
    assert!(home.read_local_credential().await.unwrap().is_none());
}

#[tokio::test]
async fn bom_config_and_corrupt_identity_are_handled_without_silent_overwrite() {
    let dir = tempdir().unwrap();
    let home = HomeStorage::new(dir.path());
    fs::write(
        dir.path().join("config.json"),
        b"\xef\xbb\xbf{\"version\":1}",
    )
    .unwrap();
    assert_eq!(
        home.read_config().await.unwrap(),
        Some(json!({"version": 1}))
    );
    fs::write(dir.path().join("daemon-keypair.json"), b"broken").unwrap();
    assert!(
        home.get_or_create_daemon_keypair(|| panic!("do not replace corrupt keys"))
            .await
            .is_err()
    );
    assert_eq!(
        fs::read(dir.path().join("daemon-keypair.json")).unwrap(),
        b"broken"
    );
    fs::write(dir.path().join("local-credential"), b"invalid").unwrap();
    assert!(home.read_local_credential().await.unwrap().is_none());
    assert!(home.write_local_credential("invalid".into()).await.is_err());
    assert!(home.write_config(json!([])).await.is_err());
}

#[test]
fn atomic_replacement_never_exposes_partial_json_and_cleans_failed_temporary() {
    let dir = tempdir().unwrap();
    let path = Arc::new(dir.path().join("atomic.json"));
    write_json_atomic(&path, &json!({"generation": 0, "data": "x".repeat(10000)})).unwrap();
    let writer_path = path.clone();
    let writer = std::thread::spawn(move || {
        for generation in 1..40 {
            write_json_atomic(
                &writer_path,
                &json!({"generation": generation, "data": "x".repeat(10000)}),
            )
            .unwrap();
        }
    });
    for _ in 0..100 {
        let value: Value = serde_json::from_slice(&fs::read(&*path).unwrap()).unwrap();
        assert_eq!(value["data"].as_str().unwrap().len(), 10000);
    }
    writer.join().unwrap();
    let destination = dir.path().join("cannot-replace-directory");
    fs::create_dir(&destination).unwrap();
    assert!(write_file_atomic(&destination, b"data").is_err());
    assert!(
        fs::read_dir(dir.path()).unwrap().all(|e| !e
            .unwrap()
            .file_name()
            .to_string_lossy()
            .ends_with(".tmp"))
    );
}

#[tokio::test]
async fn legacy_and_nested_agents_load_once_deduplicate_and_move() {
    let dir = tempdir().unwrap();
    let agents = dir.path().join("agents");
    let old = record("legacy");
    let mut newer = old.clone();
    newer.updated_at = "2026-12-08T01:00:00.000Z".into();
    newer.extra.insert("title".into(), json!("new snapshot"));
    let mut tied = newer.clone();
    tied.extra.insert("title".into(), json!("earlier path"));
    write_json_atomic(&agents.join("legacy.json"), &old).unwrap();
    write_json_atomic(&agents.join("other/legacy.json"), &tied).unwrap();
    write_json_atomic(&agents.join("tmp-project/legacy.json"), &newer).unwrap();
    write_json_atomic(&agents.join("zzz/legacy.json"), &old).unwrap();
    write_file_atomic(&agents.join("tmp-project/corrupt.json"), b"not json").unwrap();
    let store = AgentStorage::open(&agents).await.unwrap();
    assert_eq!(store.load_issues().len(), 1);
    assert_eq!(store.list_all().len(), 1);
    assert_eq!(*store.get("legacy").unwrap(), newer);
    assert_eq!(store.list_by_workspaces(&["ws_1", "ws_1"], false).len(), 1);
    fs::rename(&agents, dir.path().join("hidden-agents")).unwrap();
    // Queries still work after the entire source directory disappears: no disk scan.
    for _ in 0..20 {
        assert_eq!(*store.get("legacy").unwrap(), newer);
        assert_eq!(store.list_all().len(), 1);
    }
    fs::rename(dir.path().join("hidden-agents"), &agents).unwrap();
    newer.cwd = "/tmp/other-project".into();
    store.upsert(newer.clone()).await.unwrap();
    for path in [
        "legacy.json",
        "other/legacy.json",
        "tmp-project/legacy.json",
        "zzz/legacy.json",
    ] {
        assert!(!agents.join(path).exists(), "stale duplicate: {path}");
    }
    assert_eq!(
        fs::read(agents.join("tmp-project/corrupt.json")).unwrap(),
        b"not json"
    );
    let persisted: AgentRecord =
        serde_json::from_slice(&fs::read(agents.join("tmp-other-project/legacy.json")).unwrap())
            .unwrap();
    assert_eq!(persisted, newer);
    store.remove("legacy").await.unwrap();
    assert!(store.get("legacy").is_none());
    assert!(
        AgentStorage::open(&agents)
            .await
            .unwrap()
            .list_all()
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agent_updates_serialize_without_lost_changes_and_failed_commit_keeps_cache() {
    let dir = tempdir().unwrap();
    let store = AgentStorage::open(dir.path().join("agents")).await.unwrap();
    store.upsert(record("a")).await.unwrap();
    let mut tasks = Vec::new();
    for _ in 0..40 {
        let store = store.clone();
        tasks.push(tokio::spawn(async move {
            store
                .update("a", |record| {
                    let count = record
                        .metadata
                        .get("count")
                        .and_then(Value::as_u64)
                        .unwrap_or(0);
                    record.metadata.insert("count".into(), json!(count + 1));
                    Ok(())
                })
                .await
                .unwrap();
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    assert_eq!(store.get("a").unwrap().metadata["count"], 40);
    let previous = store.get("a").unwrap();
    fs::write(dir.path().join("agents/blocked-dir"), b"not a directory").unwrap();
    assert!(
        store
            .update("a", |record| {
                record.cwd = "/blocked/dir".into();
                Ok(())
            })
            .await
            .is_err()
    );
    assert_eq!(store.get("a").unwrap(), previous);
    assert!(
        store
            .update("a", |record| {
                record.id = "other".into();
                Ok(())
            })
            .await
            .is_err()
    );
    assert!(store.get("other").is_none());
}

#[tokio::test]
async fn unsafe_agent_and_timeline_ids_cannot_escape_home() {
    let dir = tempdir().unwrap();
    let store = Storage::open(dir.path().join("home")).await.unwrap();
    for id in ["../escape", "x/y", "x\\y", ".", "..", "", "x\0y"] {
        assert!(store.agents.upsert(record(id)).await.is_err());
        assert!(store.timelines.append(id, entry(json!({}))).await.is_err());
        assert!(store.timelines.tail(id, 2).await.is_err());
    }
    assert!(!dir.path().join("home").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn array_registry_concurrent_writes_survive_reopen_and_reads_need_no_disk() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("projects/projects.json");
    let registry = JsonRegistry::open(&path, "projectId").await.unwrap();
    let mut tasks = Vec::new();
    for i in 0..24 {
        let registry = registry.clone();
        tasks.push(tokio::spawn(async move {
            registry.upsert(json!({"projectId": format!("p{i}"), "rootPath": "/tmp/demo", "futureField": {"keep": true}, "archivedAt": null})).await.unwrap();
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    assert_eq!(registry.list_active().len(), 24);
    registry
        .update("p0", |record| {
            record["archivedAt"] = json!("2026-12-08");
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(registry.list_active().len(), 23);
    assert!(registry.remove("p1").await.unwrap());
    assert!(!registry.remove("p1").await.unwrap());
    let reopened = JsonRegistry::open(&path, "projectId").await.unwrap();
    assert_eq!(reopened.list_all().len(), 23);
    assert_eq!(
        reopened.get("p0").unwrap()["futureField"],
        json!({"keep": true})
    );
    let bytes = fs::read(&path).unwrap();
    let persisted: Value = serde_json::from_slice(&bytes).unwrap();
    assert!(persisted.is_array());
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    assert!(reopened.upsert(json!({"projectId":"bad"})).await.is_err());
    assert!(reopened.get("bad").is_none());
    assert_eq!(registry.list_all().len(), 23);
    assert!(reopened.get("p0").is_some());
}

#[tokio::test]
async fn invalid_registry_is_reported_and_never_silently_erased() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("workspaces.json");
    for invalid in [
        json!({"not":"an array"}),
        json!([{"workspaceId":"a"}, {"workspaceId":"a"}]),
        json!([{"workspaceId":4}]),
    ] {
        write_json_atomic(&path, &invalid).unwrap();
        assert!(JsonRegistry::open(&path, "workspaceId").await.is_err());
        assert_eq!(
            serde_json::from_slice::<Value>(&fs::read(&path).unwrap()).unwrap(),
            invalid
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeline_concurrent_append_reopen_tail_and_crash_recovery() {
    let dir = tempdir().unwrap();
    let timeline = TimelineStore::new(dir.path());
    let mut tasks = Vec::new();
    for i in 0..40 {
        let timeline = timeline.clone();
        tasks.push(tokio::spawn(async move {
            timeline
                .append(
                    "agent",
                    entry(json!({"type": "assistant_message", "text": format!("中文🙂 {i}")})),
                )
                .await
                .unwrap()
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let reopened = TimelineStore::new(dir.path());
    let all = reopened.tail("agent", 100).await.unwrap();
    assert_eq!(
        all.rows.iter().map(|r| r.seq).collect::<Vec<_>>(),
        (1..=40).collect::<Vec<_>>()
    );
    assert_eq!(
        reopened
            .tail("agent", 3)
            .await
            .unwrap()
            .rows
            .iter()
            .map(|r| r.seq)
            .collect::<Vec<_>>(),
        vec![38, 39, 40]
    );
    let path = dir.path().join("agent.jsonl");
    let complete_len = fs::metadata(&path).unwrap().len();
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"{\"seq\":41,\"incomplete\":")
        .unwrap();
    let tail = reopened.tail("agent", 1).await.unwrap();
    assert_eq!(tail.rows[0].seq, 40);
    assert_eq!(tail.complete_len, complete_len);
    assert_eq!(
        reopened
            .append("agent", entry(json!("after crash")))
            .await
            .unwrap()
            .seq,
        41
    );
    assert_eq!(reopened.tail("agent", 100).await.unwrap().rows.len(), 41);
    assert!(reopened.tail("agent", 0).await.unwrap().rows.is_empty());
}

#[tokio::test]
async fn timeline_tail_reads_only_suffix_even_when_earlier_history_is_invalid() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("large.jsonl");
    let mut file = fs::File::create(&path).unwrap();
    // A 16 MiB history deliberately not parseable as JSON. Tail must not touch it.
    for _ in 0..2048 {
        file.write_all(&[b'x'; 8192]).unwrap();
    }
    file.write_all(b"\n").unwrap();
    let timeline = TimelineStore::new(dir.path());
    for seq in 1..=100 {
        let row = json!({"seq": seq, "timestamp": "test", "item": {"text": "end🙂"}});
        writeln!(file, "{row}").unwrap();
    }
    file.flush().unwrap();
    let page = timeline.tail("large", 10).await.unwrap();
    assert_eq!(page.rows.len(), 10);
    assert_eq!(page.rows[0].seq, 91);
    assert!(page.bytes_read <= 8192, "read {} bytes", page.bytes_read);
    assert!(fs::metadata(path).unwrap().len() > 16 * 1024 * 1024);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_admitted_write_still_commits_cache_and_other_reads_do_not_wait() {
    let dir = tempdir().unwrap();
    let store = AgentStorage::open(dir.path().join("agents")).await.unwrap();
    store.upsert(record("slow")).await.unwrap();
    store.upsert(record("other")).await.unwrap();
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, paused) = std::sync::mpsc::channel();
    let writing = store.clone();
    let task = tokio::spawn(async move {
        writing
            .update("slow", move |record| {
                let _ = entered.send(());
                paused.recv().unwrap(); // pause only the blocking disk worker
                record.metadata.insert("committed".into(), json!(true));
                Ok(())
            })
            .await
    });
    waiting.await.unwrap();
    assert!(store.get("other").is_some());
    assert_eq!(store.list_all().len(), 2);
    task.abort();
    // abort() only requests cancellation. Keep the disk worker paused until the caller exits.
    assert!(task.await.unwrap_err().is_cancelled());
    release.send(()).unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        store.update("slow", |record| {
            assert_eq!(record.metadata["committed"], true);
            Ok(())
        }),
    )
    .await
    .unwrap()
    .unwrap();
    let reopened = AgentStorage::open(dir.path().join("agents")).await.unwrap();
    assert_eq!(reopened.get("slow").unwrap(), store.get("slow").unwrap());
}

#[tokio::test]
async fn typed_extension_fields_cannot_create_duplicate_json_keys() {
    let dir = tempdir().unwrap();
    let store = Storage::open(dir.path()).await.unwrap();
    let mut agent = record("safe");
    agent.extra.insert("id".into(), json!("override"));
    assert!(store.agents.upsert(agent).await.is_err());
    let mut timeline = entry(json!({}));
    timeline.extra.insert("seq".into(), json!(100));
    assert!(store.timelines.append("safe", timeline).await.is_err());
    let mut pair = DaemonKeyPair {
        v: 2,
        public_key_b64: STANDARD.encode([7; 32]),
        secret_key_b64: STANDARD.encode([9; 32]),
        extra: Default::default(),
    };
    pair.extra.insert("v".into(), json!(3));
    assert!(store.home.write_daemon_keypair(pair).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_timeline_stores_serialize_append_sequences_with_file_locks() {
    let dir = tempdir().unwrap();
    let mut tasks = Vec::new();
    for i in 0..32 {
        let timeline = TimelineStore::new(dir.path());
        tasks.push(tokio::spawn(async move {
            timeline
                .append("shared", entry(json!({"index":i})))
                .await
                .unwrap()
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let rows = TimelineStore::new(dir.path())
        .tail("shared", 100)
        .await
        .unwrap()
        .rows;
    assert_eq!(
        rows.iter().map(|row| row.seq).collect::<Vec<_>>(),
        (1..=32).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn timeline_reverse_chunks_handle_large_unicode_rows_and_missing_newline() {
    let dir = tempdir().unwrap();
    let timeline = TimelineStore::new(dir.path());
    let big = entry(json!({"text": "中文🙂\n".repeat(6000)}));
    timeline.append("big", big.clone()).await.unwrap();
    timeline
        .append("big", entry(json!({"text": "tail"})))
        .await
        .unwrap();
    assert_eq!(timeline.tail("big", 2).await.unwrap().rows[0].entry, big);
    fs::write(dir.path().join("partial.jsonl"), b"{\"seq\":1}").unwrap();
    assert!(timeline.tail("partial", 5).await.unwrap().rows.is_empty());
    assert_eq!(
        timeline
            .append("partial", entry(json!({"fresh":true})))
            .await
            .unwrap()
            .seq,
        1
    );
}

#[path = "storage/agent_lifetime.rs"]
mod agent_lifetime;
