//! A pinned cursor can exclude a later retirement only when it cannot change that page.
use super::*;
use paseo_storage::{StorageError, TimelineSnapshot};
use std::fs;

fn check_pages(snapshot: &TimelineSnapshot, head: u64) {
    let full = snapshot.replay("claude".into()).unwrap();
    assert_eq!((full.head(), snapshot.head), (head, head));
    let all = snapshot
        .replay_page("claude".into(), "after", Some(0), usize::MAX, false, 16384)
        .unwrap();
    assert_eq!(
        all.entries,
        full.select_raw("tail", None, 0, false, head, 16384)
            .unwrap()
            .entries
    );
    assert_eq!((all.start, all.end), (Some(1), Some(head)));
    assert!(!all.has_older && !all.has_newer);
    let expected = if head == 4 { vec![1, 4] } else { vec![1] };
    assert_eq!(
        all.entries
            .iter()
            .map(|e| e["seqStart"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(
        all.retirements,
        [json!({"seq":if head == 4 {3} else {5},"retireFromSeq":2})]
    );
    for cursor in [1, 4, head + 1] {
        let page = snapshot
            .replay_page("claude".into(), "before", Some(cursor), 8, false, 16384)
            .unwrap();
        let expected = full
            .select("before", Some(cursor), 8, false, head, 16384)
            .unwrap();
        assert_eq!(page.entries, expected.entries);
        assert_eq!(page.retirements, expected.retirements);
        assert_eq!(
            (page.start, page.end, page.has_older, page.has_newer),
            (
                expected.start,
                expected.end,
                expected.has_older,
                expected.has_newer
            )
        );
    }
    for cursor in (3..=head).step_by(2) {
        assert!(matches!(
            snapshot.replay_page("claude".into(), "before", Some(cursor), 8, false, 16384),
            Err(StorageError::Invalid(
                "timeline page requires post-cursor retirement replay"
            ))
        ));
    }
}

#[tokio::test]
async fn retirement_before_and_after_a_hot_row_preserves_frozen_and_reopened_pages() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    let store = TimelineStore::new(dir);
    store.append("a", prompt("retained")).await.unwrap();
    async fn retire(store: &TimelineStore, id: &str, seq: u64) {
        store.begin_rewind("a", id, id).await.unwrap();
        store
            .record_rewind_cut("a", id, TimelineRewindCut::AtTarget {})
            .await
            .unwrap();
        let fact = store.complete_rewind("a", id).await.unwrap().unwrap();
        assert_eq!(
            (fact.seq, fact.applied_after_seq, fact.retire_from_seq),
            (seq + 1, seq, seq)
        );
        assert!(store.complete_rewind("a", id).await.unwrap().is_none());
    }
    assert_eq!(store.append("a", prompt("first")).await.unwrap().seq, 2);
    retire(&store, "first", 2).await;
    assert_eq!(store.append("a", prompt("second")).await.unwrap().seq, 4);
    let frozen = store.snapshot("a").await.unwrap();
    retire(&store, "second", 4).await;
    let segment = store.compact_compressed_archive("a", 1).await.unwrap();
    store.trim_archive_prefix("a", 1).await.unwrap();
    let files = [
        dir.join("a.control.json"),
        dir.join("a.trim.json"),
        dir.join("a.jsonl"),
        segment.archive_path,
    ];
    let read = || files.each_ref().map(|p| fs::read(p).unwrap());
    let bytes = read();
    for _ in 0..2 {
        let reopened = TimelineStore::new(dir).snapshot("a").await.unwrap();
        check_pages(&reopened, 5);
        check_pages(&frozen, 4);
        assert_eq!(read(), bytes);
    }
}
