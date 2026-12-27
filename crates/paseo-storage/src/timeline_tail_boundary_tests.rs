use super::*;
use serde_json::json;

fn row(seq: u64) -> String {
    format!("{{\"seq\":{seq},\"timestamp\":\"t\",\"item\":null}}\n")
}

#[test]
fn reverse_reader_validates_both_sides_of_the_last_newline_without_repairing() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("a.jsonl");
    let read = |data: &str| {
        fs::write(&path, data).unwrap();
        let result = read_tail(&mut File::open(&path).unwrap(), 3);
        assert_eq!(fs::read_to_string(&path).unwrap(), data);
        result
    };
    let page = read(&(row(1) + "\n" + &row(3) + "unfinished")).unwrap();
    assert_eq!(page.rows.iter().map(|r| r.seq).collect::<Vec<_>>(), [1, 3]);
    assert_eq!(page.complete_len, (row(1).len() + 1 + row(3).len()) as u64);
    for (source, reason) in [
        (row(0), "timeline sequence starts at one"),
        ("bad\n".into(), "invalid timeline tail row"),
        ("x".repeat(MAX_ROW + 1), "timeline row exceeds 4 MiB"),
        ("x".repeat(MAX_ROW + 1) + "\n", "timeline row exceeds 4 MiB"),
    ] {
        assert!(matches!(read(&source),Err(StorageError::Invalid(s)) if s==reason));
    }
    assert_eq!(fs::read_dir(home.path()).unwrap().count(), 1);
}

#[tokio::test]
async fn sequence_overflow_never_partially_allocates_a_batch() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("a.jsonl");
    let store = TimelineStore::new(home.path());
    assert_eq!(store.index_stats("a").await.unwrap().indexed_rows, 0);
    assert!(store.read_range("a", 1, 0).await.unwrap().is_empty());
    assert!(matches!(
        store.read_range("a", 0, 1).await,
        Err(StorageError::Invalid("timeline range starts at one"))
    ));
    let writer = store.writer("a").unwrap();
    assert!(matches!(
        writer.append_batch_if_head(vec![], 0).await,
        Err(StorageError::Invalid("invalid timeline batch size"))
    ));
    assert_eq!(fs::read_dir(home.path()).unwrap().count(), 0);
    const MAX: u64 = 9_007_199_254_740_991;
    let before = row(MAX - 1);
    fs::write(&path, &before).unwrap();
    let entry = TimelineEntry {
        timestamp: "t".into(),
        item: json!(null),
        extra: BTreeMap::new(),
    };
    assert!(matches!(
        writer
            .append_batch_if_head(vec![entry.clone(); 2], MAX - 1)
            .await,
        Err(StorageError::Invalid("timeline sequence overflow"))
    ));
    assert_eq!(fs::read_to_string(&path).unwrap(), before);
    let last = store
        .append_if_head("a", entry.clone(), MAX - 1)
        .await
        .unwrap();
    assert_eq!(last.seq, MAX);
    let reopened = TimelineStore::new(home.path());
    assert!(matches!(
        reopened.append("a", entry).await,
        Err(StorageError::Invalid("timeline sequence overflow"))
    ));
    assert_eq!(fs::read_to_string(&path).unwrap(), before + &row(MAX));
    assert_eq!(reopened.tail("a", 1).await.unwrap().rows, [last]);
}
