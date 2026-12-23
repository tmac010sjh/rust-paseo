//! Million-row timeline index measurement (PRD §3.1.1). Ignored by default
//! because each case writes ~110 MiB (plus an archive for the cold case) to a temporary disk directory; run with
//! `cargo test -p paseo-storage --test timeline_scale -- --ignored --nocapture`.
use std::{
    fs::File,
    io::{BufWriter, Write},
    time::{Duration, Instant},
};

use paseo_storage::{TimelineEntry, TimelineRow, TimelineStore};
use serde_json::json;

#[path = "timeline_scale/advance.rs"]
mod advance;

const ROWS: u64 = 1_000_000;

fn entry(text: &str) -> TimelineEntry {
    serde_json::from_value(json!({
        "timestamp": "2026-12-22T00:00:00.000Z",
        "item": {"type": "assistant_message", "text": text}
    }))
    .unwrap()
}

fn vm_hwm_kib() -> Option<u64> {
    std::fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))?
        .trim()
        .trim_end_matches("kB")
        .trim()
        .parse()
        .ok()
}

fn p99(samples: &mut [Duration]) -> Duration {
    samples.sort_unstable();
    // nearest-rank
    let rank = (samples.len() * 99).div_ceil(100).max(1);
    samples[rank - 1]
}

fn write_source(path: &std::path::Path) -> u64 {
    let mut out = BufWriter::new(File::create(path).unwrap());
    for seq in 1..=ROWS {
        serde_json::to_writer(
            &mut out,
            &TimelineRow {
                seq,
                entry: entry(&format!("row-{seq}")),
            },
        )
        .unwrap();
        out.write_all(b"\n").unwrap();
    }
    out.flush().unwrap();
    out.get_ref().metadata().unwrap().len()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "writes ~110 MiB plus compressed output; run explicitly for PRD §3.1.1"]
async fn million_row_packed_archive_space_and_pages() {
    let home = tempfile::tempdir().unwrap();
    let hot = home.path().join("agent.jsonl");
    let source_bytes = write_source(&hot);
    let hwm_before = vm_hwm_kib();
    let publisher = TimelineStore::new(home.path());
    let started = Instant::now();
    let report = publisher
        .compact_compressed_archive("agent", ROWS)
        .await
        .unwrap();
    let publish = started.elapsed();
    assert_eq!(
        (report.version, report.rows, report.bytes),
        (4, ROWS, source_bytes)
    );
    let packed_bytes = std::fs::metadata(&report.archive_path).unwrap().len();
    let directory_bytes = ROWS.div_ceil(128) * 56 + 64;
    assert!(packed_bytes < source_bytes);
    assert_eq!(std::fs::metadata(&hot).unwrap().len(), source_bytes);
    eprintln!(
        "packed_scale rows={ROWS} source_bytes={source_bytes} packed_bytes={packed_bytes} directory_bytes={directory_bytes} publish={publish:?}"
    );

    // New Store, no hot source or cached overlap. Keep the same 200 query
    // offsets and 64-row tail as the ordinary archive benchmark below.
    std::fs::rename(&hot, home.path().join("original")).unwrap();
    let store = TimelineStore::new(home.path());
    let started = Instant::now();
    let last = store
        .read_archive_range("agent", ROWS - 63, 64)
        .await
        .unwrap();
    let first = started.elapsed();
    assert_eq!(last.len(), 64);
    assert_eq!(last[63].seq, ROWS);
    let mut cold = Vec::new();
    let mut tail = Vec::new();
    let mut frame_bytes = 0;
    for probe in 0..200u64 {
        let start = 1 + (probe * 7_919 * 613) % (ROWS - 64);
        let started = Instant::now();
        let rows = store.read_archive_range("agent", start, 64).await.unwrap();
        cold.push(started.elapsed());
        assert_eq!(rows.len(), 64);
        for (row, seq) in rows.into_iter().zip(start..) {
            assert_eq!(row.seq, seq);
            assert_eq!(row.entry, entry(&format!("row-{seq}")));
        }
        let started = Instant::now();
        let page = store.tail("agent", 64).await.unwrap();
        tail.push(started.elapsed());
        assert_eq!(page.rows, last);
        assert_eq!(page.complete_len, 0);
        assert!(page.bytes_read > 0 && page.bytes_read < packed_bytes - directory_bytes);
        frame_bytes = page.bytes_read;
    }
    assert!(!hot.exists());
    eprintln!(
        "packed_scale first_cold64={first:?} cold64_p99={:?} tail64_p99={:?} tail64_frame_bytes={frame_bytes} vm_hwm_kib_before={hwm_before:?} after={:?}",
        p99(&mut cold),
        p99(&mut tail),
        vm_hwm_kib()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "writes and trims ~110 MiB; run explicitly for PRD §3.1.1"]
async fn million_row_trimmed_reopen_append_and_pages() {
    const CUT: u64 = ROWS - 41;
    let home = tempfile::tempdir().unwrap();
    let hot = home.path().join("agent.jsonl");
    let source_bytes = write_source(&hot);
    let publisher = TimelineStore::new(home.path());
    let started = Instant::now();
    let report = publisher
        .compact_compressed_archive("agent", CUT)
        .await
        .unwrap();
    let publish = started.elapsed();
    assert_eq!(report.rows, CUT);
    let started = Instant::now();
    let removed = publisher.trim_archive_prefix("agent", CUT).await.unwrap();
    let trim = started.elapsed();
    let hot_bytes = hot.metadata().unwrap().len();
    assert_eq!(removed, report.bytes);
    assert_eq!(hot_bytes, source_bytes - removed);

    // index_stats verifies the archive independently, not via the Store's trim cache.
    let started = Instant::now();
    let stats = publisher.index_stats("agent").await.unwrap();
    let rebuild = started.elapsed();
    assert!(stats.rebuilt);
    assert_eq!(stats.indexed_rows, ROWS - CUT);
    assert_eq!(stats.indexed_bytes, hot_bytes);
    drop(publisher);
    eprintln!(
        "trimmed_scale rows={ROWS} cut={CUT} source_bytes={source_bytes} removed={removed} \
         hot_bytes={hot_bytes} publish={publish:?} trim={trim:?} index_stats={rebuild:?}"
    );

    let store = TimelineStore::new(home.path());
    let next = entry(&format!("row-{}", ROWS + 1));
    let started = Instant::now();
    let first = store.append("agent", next).await.unwrap();
    let first_append = started.elapsed();
    assert_eq!(first.seq, ROWS + 1);
    // With just 42 hot rows, both paths must return eight cold rows too.
    let tail = store.tail("agent", 50).await.unwrap();
    assert_eq!(tail.rows.len(), 50);
    assert_eq!(tail.rows.last(), Some(&first));
    assert_eq!(
        tail.rows,
        store.read_range("agent", first.seq - 49, 50).await.unwrap()
    );

    let mut appends = Vec::new();
    for seq in ROWS + 2..=ROWS + 101 {
        let next = entry(&format!("row-{seq}"));
        let started = Instant::now();
        let row = store.append("agent", next).await.unwrap();
        appends.push(started.elapsed());
        assert_eq!(row.seq, seq);
    }
    let stats = store.index_stats("agent").await.unwrap();
    assert!(!stats.rebuilt);
    assert_eq!(stats.indexed_rows, ROWS + 101 - CUT);
    assert_eq!(stats.indexed_bytes, hot.metadata().unwrap().len());

    let mut pages = Vec::new();
    for probe in 0..200u64 {
        let start = CUT - probe % 63; // 1..=63 cold rows, then the hot suffix.
        let started = Instant::now();
        let rows = store.read_range("agent", start, 64).await.unwrap();
        pages.push(started.elapsed());
        assert_eq!(rows.len(), 64);
        for (row, seq) in rows.into_iter().zip(start..) {
            assert_eq!(row.seq, seq);
            assert_eq!(row.entry, entry(&format!("row-{seq}")));
        }
    }
    eprintln!(
        "trimmed_scale first_append={first_append:?} append_samples=100 append_p99={:?} \
         page_samples=200 cross64_p99={:?} vm_hwm_kib={:?}",
        p99(&mut appends),
        p99(&mut pages),
        vm_hwm_kib()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "writes and trims ~110 MiB twice; run explicitly for PRD §3.1.1"]
async fn million_row_advance_reopen_writers_and_pages() {
    advance::measure().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "writes ~210 MiB; run explicitly for the PRD §3.1.1 cold-index measurement"]
async fn million_row_archive_index_vs_full_scan() {
    let home = tempfile::tempdir().unwrap();
    let hot = home.path().join("agent.jsonl");
    let source_bytes = write_source(&hot);
    let hwm_before = vm_hwm_kib();
    let publisher = TimelineStore::new(home.path());
    let started = Instant::now();
    let report = publisher.compact_archive("agent", ROWS).await.unwrap();
    let publish = started.elapsed();
    assert_eq!(
        (report.version, report.rows, report.bytes),
        (2, ROWS, source_bytes)
    );
    let hash = report.index_sha256.unwrap();
    let index = home.path().join(format!("agent.archive-{hash}.cidx"));
    let index_bytes = std::fs::metadata(&index).unwrap().len();
    assert_eq!(index_bytes, 72 + ROWS.div_ceil(128) * 48);

    let store = TimelineStore::new(home.path());
    let started = Instant::now();
    let last = store
        .read_archive_range("agent", ROWS - 63, 64)
        .await
        .unwrap();
    let first = started.elapsed();
    assert_eq!(last.len(), 64);
    assert_eq!(last[63].seq, ROWS);
    let mut cold = Vec::new();
    let mut merged = Vec::new();
    for probe in 0..200u64 {
        let start = 1 + (probe * 7_919 * 613) % (ROWS - 64);
        let started = Instant::now();
        let rows = store.read_archive_range("agent", start, 64).await.unwrap();
        cold.push(started.elapsed());
        assert_eq!(rows.len(), 64);
        assert!(rows.iter().zip(start..).all(|(row, seq)| row.seq == seq));
        let started = Instant::now();
        let overlap = store.read_range("agent", start, 64).await.unwrap();
        merged.push(started.elapsed());
        assert_eq!(rows, overlap);
    }
    let mut after_append = Vec::new();
    let writer = store.writer("agent").unwrap();
    for n in 0..100 {
        writer
            .append_batch_if_head(vec![entry("hot")], ROWS + n)
            .await
            .unwrap();
        let started = Instant::now();
        let page = store.read_range("agent", ROWS - 63, 64).await.unwrap();
        after_append.push(started.elapsed());
        assert_eq!(page, last);
    }
    drop(writer);
    // Move the disposable fixture aside: a successful tail must use cold data.
    std::fs::rename(&hot, home.path().join("original")).unwrap();
    let mut tail = Vec::new();
    // One million rows leaves exactly 64 records in the final batch.
    let indexed_bytes = last
        .iter()
        .map(|row| serde_json::to_vec(row).unwrap().len() as u64 + 1)
        .sum::<u64>();
    for _ in 0..200 {
        let started = Instant::now();
        let page = store.tail("agent", 64).await.unwrap();
        tail.push(started.elapsed());
        assert_eq!(page.rows, last);
        assert_eq!(page.complete_len, 0);
        assert_eq!(page.bytes_read, indexed_bytes);
    }
    let started = Instant::now();
    let hit = store.tail("agent", 64).await.unwrap();
    let indexed = started.elapsed();
    std::fs::rename(index, home.path().join("index-aside")).unwrap();
    let started = Instant::now();
    let fallback = store.tail("agent", 64).await.unwrap();
    let full = started.elapsed();
    assert_eq!(fallback.rows, hit.rows);
    assert_eq!(fallback.bytes_read, source_bytes);
    assert!(!hot.exists());
    eprintln!(
        "archive_scale rows={ROWS} source_bytes={source_bytes} index_bytes={index_bytes} \
         publish={publish:?} first_cold64={first:?} cold64_p99={:?} merged64_p99={:?} \
         after_append_read64_p99={:?} tail64_p99={:?} tail64_indexed={indexed:?} tail64_indexed_bytes={indexed_bytes} \
         tail64_full={full:?} tail64_full_bytes={} vm_hwm_kib_before={hwm_before:?} after={:?}",
        p99(&mut cold),
        p99(&mut merged),
        p99(&mut after_append),
        p99(&mut tail),
        fallback.bytes_read,
        vm_hwm_kib(),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "writes ~110 MiB; run explicitly for the PRD §3.1.1 measurement"]
async fn million_row_timeline_index_builds_once_then_serves_ranges_and_appends_incrementally() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("agent.jsonl");
    let source_bytes = write_source(&path);
    let hwm_before = vm_hwm_kib();
    let store = TimelineStore::new(home.path());

    let started = Instant::now();
    let built = store.index_stats("agent").await.unwrap();
    let build = started.elapsed();
    assert!(built.rebuilt);
    assert_eq!(built.indexed_rows, ROWS);
    assert_eq!(built.indexed_bytes, source_bytes);

    let started = Instant::now();
    let reused = store.index_stats("agent").await.unwrap();
    let reuse = started.elapsed();
    assert!(!reused.rebuilt && !reused.incremental);
    assert_eq!(reused.indexed_rows, ROWS);

    let mut range_samples = Vec::new();
    for probe in 0..200u64 {
        let start = 1 + (probe * 7_919 * 613) % (ROWS - 64);
        let started = Instant::now();
        let rows = store.read_range("agent", start, 64).await.unwrap();
        range_samples.push(started.elapsed());
        assert_eq!(rows.len(), 64);
        assert!(rows.iter().zip(start..).all(|(row, seq)| row.seq == seq));
    }
    let tail = store.read_range("agent", ROWS, 4).await.unwrap();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].seq, ROWS);

    let mut append_samples = Vec::new();
    for n in 0..100u64 {
        let started = Instant::now();
        let row = store
            .append("agent", entry(&format!("hot-{n}")))
            .await
            .unwrap();
        let stats = store.index_stats("agent").await.unwrap();
        append_samples.push(started.elapsed());
        assert_eq!(row.seq, ROWS + 1 + n);
        assert!(!stats.rebuilt, "hot append must not rebuild the index");
        assert_eq!(stats.indexed_rows, ROWS + 1 + n);
    }
    let last = store.read_range("agent", ROWS + 100, 1).await.unwrap();
    assert_eq!(last[0].seq, ROWS + 100);

    let range_p99 = p99(&mut range_samples);
    let append_p99 = p99(&mut append_samples);
    let sidecar = std::fs::metadata(path.with_extension("index"))
        .map(|meta| meta.len())
        .unwrap_or(0);
    let hwm_after = vm_hwm_kib();
    eprintln!(
        "timeline_scale rows={ROWS} source_bytes={source_bytes} sidecar_bytes={sidecar} \
         batches={} build={build:?} reuse={reuse:?} range64_p99={range_p99:?} \
         append+stats_p99={append_p99:?} vm_hwm_kib_before={hwm_before:?} after={hwm_after:?}",
        built.batches,
    );
}
