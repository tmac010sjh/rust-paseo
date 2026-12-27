use super::*;
use paseo_storage::{StorageError, TimelineRow};

#[tokio::test]
async fn a_full_binding_table_rejects_an_extra_confirmation_without_losing_the_batch() {
    const LIMIT: u64 = 8192;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(format!("{AGENT}.jsonl"));
    let sidecar = path.with_extension("prompts.json");
    let mut source = Vec::new();
    for seq in 1..=LIMIT + 1 {
        let turn = if seq <= LIMIT { "batch" } else { "single" };
        let row = TimelineRow {
            seq,
            entry: entry(turn, &seq.to_string()),
        };
        serde_json::to_writer(&mut source, &row).unwrap();
        source.push(b'\n');
    }
    fs::write(&path, &source).unwrap();
    let store = TimelineStore::new(dir.path());
    assert!(
        store
            .confirm_submitted_prompt(AGENT, "batch", "native", LIMIT + 1)
            .await
            .unwrap()
    );
    let before = fs::read(&sidecar).unwrap();
    assert!(matches!(
        store
            .confirm_submitted_prompt(AGENT, "single", "another", LIMIT + 1)
            .await,
        Err(StorageError::Invalid(
            "prompt identity count exceeds budget"
        ))
    ));
    let snapshot = TimelineStore::new(dir.path())
        .snapshot(AGENT)
        .await
        .unwrap();
    assert_eq!(snapshot.head, LIMIT + 1);
    let mut seen = 0;
    snapshot
        .scan(|row| {
            seen += 1;
            assert_eq!(row.seq, seen);
            if seen <= LIMIT {
                assert_eq!(row.entry.extra["providerPromptBatchStartSeq"], 1);
                assert_eq!(row.entry.extra["providerMessageId"], "native");
            } else {
                assert!(!row.entry.extra.contains_key("providerPromptBatchStartSeq"));
                assert!(!row.entry.extra.contains_key("providerMessageId"));
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(seen, LIMIT + 1);
    assert_eq!(fs::read(&path).unwrap(), source);
    assert_eq!(fs::read(&sidecar).unwrap(), before);
}
