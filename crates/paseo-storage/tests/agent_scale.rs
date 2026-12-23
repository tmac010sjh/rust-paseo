use std::{fs, sync::Arc, time::Instant};

use paseo_storage::{AgentRecord, AgentStorage};
use serde_json::json;
use tempfile::tempdir;

#[tokio::test]
async fn ten_thousand_agents_load_once_and_serve_indexed_reads_after_disk_is_renamed() {
    const AGENTS: usize = 10_000;
    let home = tempdir().unwrap();
    let directory = home.path().join("agents");
    let records = directory.join("tmp-project");
    fs::create_dir_all(&records).unwrap();
    for n in 0..AGENTS {
        let id = format!("agent-{n:05}");
        let value = json!({
            "id": id,
            "provider": "pi",
            "cwd": "/tmp/project",
            "createdAt": "2026-12-22T00:00:00.000Z",
            "updatedAt": "2026-12-22T00:00:00.000Z",
            "metadata": {"ordinal": n}
        });
        fs::write(
            records.join(format!("{id}.json")),
            serde_json::to_vec(&value).unwrap(),
        )
        .unwrap();
    }

    let started = Instant::now();
    let storage = AgentStorage::open(&directory).await.unwrap();
    let open = started.elapsed();
    assert_eq!(storage.list_all().len(), AGENTS);
    let hidden = home.path().join("agents-hidden");
    fs::rename(&directory, &hidden).unwrap();

    let mut gets = Vec::with_capacity(AGENTS);
    for i in 0..AGENTS {
        // The stride is coprime to 10,000: visit each ID once in non-file order.
        let n = i * 7_919 % AGENTS;
        let id = format!("agent-{n:05}");
        let started = Instant::now();
        let record = storage.get(&id).unwrap();
        gets.push(started.elapsed());
        assert_eq!(record.metadata["ordinal"], n);
    }
    gets.sort_unstable();
    let get_p50 = gets[(AGENTS - 1) / 2];
    let get_p99 = gets[(AGENTS * 99).div_ceil(100) - 1];

    let started = Instant::now();
    let active = storage.list_active();
    let list_active = started.elapsed();
    assert_eq!(active.len(), AGENTS);
    assert_eq!(storage.list_by_workspaces(&[], false).len(), 0);
    eprintln!(
        "agent_scale agents={AGENTS} open={open:?} cache_get_p50={get_p50:?} \
         cache_get_p99={get_p99:?} list_active={list_active:?}"
    );

    // One committed update must not replace other entries or mutate old views.
    let before = storage.get("agent-05000").unwrap();
    let neighbor = storage.get("agent-05001").unwrap();
    fs::rename(&hidden, &directory).unwrap();
    let updated = storage
        .update("agent-05000", |record| {
            record.metadata.insert("checked".into(), json!(true));
            Ok(())
        })
        .await
        .unwrap()
        .unwrap();
    assert!(!before.metadata.contains_key("checked"));
    assert_eq!(updated.metadata["checked"], true);
    assert!(Arc::ptr_eq(&updated, &storage.get(&updated.id).unwrap()));
    assert!(Arc::ptr_eq(&neighbor, &storage.get(&neighbor.id).unwrap()));
    let bytes = fs::read(records.join("agent-05000.json")).unwrap();
    let saved: AgentRecord = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(saved.metadata, updated.metadata);
}
