//! Explicit disk benchmark, not a CI wall-clock assertion. Run this test alone
//! so unrelated tests do not contribute to the process high-water mark.
use super::{Duration, Instant, ROWS, TimelineStore, entry, p99, vm_hwm_kib, write_source};
use std::os::unix::fs::MetadataExt;

const ID: &str = "agent";
const SECOND: u64 = ROWS - 41;
const FIRST: u64 = SECOND - 250_000;

fn distribution(label: &str, samples: &mut [Duration]) {
    assert_eq!(samples.len(), 200);
    let high = p99(samples); // sorts in place
    eprintln!(
        "advance_scale {label} n={} p50={:?} p99={high:?} max={:?} ge50ms={}",
        samples.len(),
        samples[(samples.len() - 1) / 2],
        samples.last().unwrap(),
        samples
            .iter()
            .filter(|&&d| d >= Duration::from_millis(50))
            .count(),
    );
}

async fn writers(store: &TimelineStore, mut head: u64) -> u64 {
    let mut short = Vec::new();
    let mut resident = Vec::new();
    let mut warm = Vec::new();
    for round in 0..4 {
        // Store::append_if_head would reuse an existing writer for this ID.
        // Drop the handle after each block so the short samples really reload.
        for keep in [round % 2 == 0, round % 2 != 0] {
            let writer = keep.then(|| store.writer(ID).unwrap());
            for i in 0..50 + usize::from(keep) {
                let expected = entry(&format!("row-{}", head + 1));
                let next = expected.clone();
                let row = if let Some(writer) = &writer {
                    let started = Instant::now();
                    let (mut rows, snapshot) =
                        writer.append_batch_if_head(vec![next], head).await.unwrap();
                    let elapsed = started.elapsed();
                    if i == 0 {
                        warm.push(elapsed);
                    } else {
                        resident.push(elapsed);
                    }
                    assert_eq!(snapshot.head, head + 1);
                    assert_eq!(rows.len(), 1);
                    rows.pop().unwrap()
                } else {
                    let started = Instant::now();
                    let row = store.append_if_head(ID, next, head).await.unwrap();
                    short.push(started.elapsed());
                    row
                };
                head += 1;
                assert_eq!(row.seq, head);
                assert_eq!(row.entry, expected);
            }
        }
    }
    eprintln!("advance_scale resident_first={warm:?}");
    distribution("short_append", &mut short);
    distribution("resident_append", &mut resident);
    head
}

async fn pages(store: &TimelineStore, boundary: u64, label: &str) {
    let mut samples = Vec::new();
    for probe in 0..200 {
        let start = boundary - probe % 63;
        let started = Instant::now();
        let rows = store.read_range(ID, start, 64).await.unwrap();
        samples.push(started.elapsed());
        assert_eq!(rows.len(), 64);
        for (row, seq) in rows.into_iter().zip(start..) {
            assert_eq!(row.seq, seq);
            assert_eq!(row.entry, entry(&format!("row-{seq}")));
        }
    }
    distribution(label, &mut samples);
}

pub(super) async fn measure() {
    let home = tempfile::tempdir().unwrap();
    let hot = home.path().join("agent.jsonl");
    let source = write_source(&hot);
    let publisher = TimelineStore::new(home.path());
    let base = publisher
        .compact_compressed_archive(ID, FIRST)
        .await
        .unwrap();
    assert_eq!(
        publisher.trim_archive_prefix(ID, FIRST).await.unwrap(),
        base.bytes
    );
    let original = base.archive_path.metadata().unwrap();
    let before = hot.metadata().unwrap().len();
    assert_eq!(before, source - base.bytes);
    let hwm_before = vm_hwm_kib();
    let started = Instant::now();
    let chain = publisher.advance_trimmed_archive(ID, SECOND).await.unwrap();
    let advance = started.elapsed();
    let hwm_after = vm_hwm_kib();
    assert_eq!(chain.segments.len(), 2);
    assert_eq!(chain.segments[0], base);
    assert_eq!(base.archive_path.metadata().unwrap().ino(), original.ino());
    let delta = &chain.segments[1];
    assert_eq!(
        (delta.first_seq, delta.last_seq, delta.rows),
        (FIRST + 1, SECOND, SECOND - FIRST)
    );
    let after = hot.metadata().unwrap().len();
    assert_eq!(after, before - delta.bytes);
    assert_eq!(source, chain.bytes + after);
    assert_eq!(chain.rows, SECOND);
    assert!(!hot.with_extension("trim.wal").exists());
    assert_eq!(std::fs::read_to_string(&hot).unwrap().lines().count(), 41);
    drop(publisher);
    eprintln!(
        "advance_scale rows={ROWS} source={source} old_cold={} delta_cold={} hot={before}->{after} advance={advance:?} vm_hwm_kib={hwm_before:?}->{hwm_after:?}",
        original.len(),
        delta.archive_path.metadata().unwrap().len(),
    );

    let store = TimelineStore::new(home.path());
    let next = entry(&format!("row-{}", ROWS + 1));
    let started = Instant::now();
    let first = store.append_if_head(ID, next, ROWS).await.unwrap();
    let first_append = started.elapsed();
    assert_eq!(first.seq, ROWS + 1);
    eprintln!("advance_scale first_append={first_append:?}");
    let head = writers(&store, first.seq).await;
    assert_eq!(head, ROWS + 405);
    pages(&store, FIRST, "cold_cold_64").await;
    pages(&store, SECOND, "cold_hot_64").await;
    let stats = store.index_stats(ID).await.unwrap();
    assert!(!stats.rebuilt);
    assert_eq!(stats.indexed_rows, head - SECOND);
    assert_eq!(stats.indexed_bytes, hot.metadata().unwrap().len());
    let reopened = TimelineStore::new(home.path());
    let snapshot = reopened.snapshot(ID).await.unwrap();
    let mut seen = 0;
    snapshot
        .scan(|row| {
            seen += 1;
            assert_eq!(row.seq, seen);
            assert_eq!(row.entry.item["text"], format!("row-{seen}"));
            Ok(())
        })
        .unwrap();
    assert_eq!((seen, snapshot.head), (head, head));
    eprintln!(
        "advance_scale verified={seen} indexed={} final_vm_hwm_kib={:?}",
        stats.indexed_rows,
        vm_hwm_kib()
    );
}
