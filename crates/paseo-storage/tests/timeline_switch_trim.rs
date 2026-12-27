//! A canceled provider switch changes the control generation but not the head.
use std::fs;

use paseo_storage::{ProviderSwitchInput, StorageError, TimelineEntry, TimelineRow, TimelineStore};
use serde_json::json;

const AGENT: &str = "switch-trim";

fn prompt(text: &str) -> TimelineEntry {
    TimelineEntry {
        timestamp: "2026-01-01T00:00:00.000Z".into(),
        item: json!({"type":"user_message", "messageId":text, "text":text}),
        extra: [("provider".into(), json!("pi"))].into(),
    }
}

#[tokio::test]
async fn pending_switch_blocks_trim_and_abandon_fences_the_cached_writer() {
    let home = tempfile::tempdir().unwrap();
    let hot = home.path().join(format!("{AGENT}.jsonl"));
    let control = hot.with_extension("control.json");
    let receipt = hot.with_extension("trim.json");
    let writer = TimelineStore::new(home.path()).writer(AGENT).unwrap();
    let expected = [(1, "cold"), (2, "hot"), (3, "retry")].map(|(seq, text)| TimelineRow {
        seq,
        entry: prompt(text),
    });
    let (initial, original) = writer
        .append_batch_if_version(vec![prompt("cold"), prompt("hot")], 0, 0)
        .await
        .unwrap();
    assert_eq!(initial, expected[..2]);
    let other = TimelineStore::new(home.path());
    let archive = other.compact_compressed_archive(AGENT, 1).await.unwrap();
    let cold_bytes = fs::read(&archive.archive_path).unwrap();
    let hot_bytes = fs::read(&hot).unwrap();
    let switch = ProviderSwitchInput {
        message_id: "switch".into(),
        from_provider: "pi".into(),
        from_model: None,
        from_persistence: None,
        to_provider: "codex".into(),
        to_config: json!({"provider":"codex", "cwd":home.path()}),
        target_persistence: None,
        context: json!({"includedItems":2, "truncated":false}),
    };
    other
        .begin_provider_switch(AGENT, "intent", switch)
        .await
        .unwrap();
    let pending = fs::read(&control).unwrap();
    assert!(matches!(
        other.trim_archive_prefix(AGENT, 1).await,
        Err(StorageError::Invalid(
            "timeline transaction pending before trim"
        ))
    ));
    assert_eq!(fs::read(&hot).unwrap(), hot_bytes);
    assert_eq!(fs::read(&control).unwrap(), pending);
    assert!(!receipt.try_exists().unwrap());

    other
        .abandon_provider_switch(AGENT, "intent")
        .await
        .unwrap();
    let settled = fs::read(&control).unwrap();
    other
        .abandon_provider_switch(AGENT, "intent")
        .await
        .unwrap();
    assert_eq!(fs::read(&control).unwrap(), settled);
    assert_eq!(
        other.trim_archive_prefix(AGENT, 1).await.unwrap(),
        archive.bytes
    );
    let trimmed = fs::read(&receipt).unwrap();
    // The head still matches, but a caller holding the pre-switch snapshot is stale.
    assert!(matches!(
        writer
            .append_batch_if_version(
                vec![prompt("stale")],
                original.head,
                original.control.generation
            )
            .await,
        Err(StorageError::Invalid("timeline head changed before append"))
    ));
    assert_eq!(
        fs::read(&hot).unwrap(),
        &hot_bytes[archive.bytes as usize..]
    );
    let current = other.control(AGENT).await.unwrap();
    assert_eq!(current.generation, 2);
    assert!(current.provider_switch.is_none());
    let (rows, committed) = writer
        .append_batch_if_version(vec![prompt("retry")], original.head, current.generation)
        .await
        .unwrap();
    assert_eq!(rows, expected[2..]);

    // The first acknowledgement pins the old inode, the second spans cold and hot.
    for (snapshot, count, generation) in [(&original, 2, 0), (&committed, 3, 2)] {
        assert_eq!(snapshot.head, count as u64);
        assert_eq!(snapshot.control.generation, generation);
        let mut scanned = Vec::new();
        snapshot
            .scan(|row| {
                scanned.push(row.clone());
                Ok(())
            })
            .unwrap();
        assert_eq!(scanned, expected[..count]);
    }

    let reopened = TimelineStore::new(home.path());
    assert_eq!(reopened.read_range(AGENT, 1, 10).await.unwrap(), expected);
    assert_eq!(reopened.tail(AGENT, 10).await.unwrap().rows, expected);
    assert_eq!(fs::read(&control).unwrap(), settled);
    assert_eq!(fs::read(&receipt).unwrap(), trimmed);
    assert_eq!(fs::read(&archive.archive_path).unwrap(), cold_bytes);
}
