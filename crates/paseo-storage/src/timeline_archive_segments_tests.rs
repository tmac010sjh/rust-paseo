//! Publication fault injection lives only in the storage unit-test binary.
use crate::TimelineStore;
use std::{
    fs,
    io::{BufWriter, Write},
    path::Path,
    sync::atomic::Ordering,
    time::Instant,
};

#[path = "timeline_archive_advance_tests.rs"]
mod advance;

const HOME: &str = "RP5C_V3_CRASH_CHILD_HOME";
const PHASE: &str = "RP5C_V3_CRASH_PHASE";

#[path = "../tests/support/isolated_cleanup.rs"]
mod isolated_cleanup;
pub(super) use isolated_cleanup::run_cleanup_in_child;

pub(super) fn checkpoint(directory: &Path, phase: &str) {
    if std::env::var_os(HOME).as_deref() == Some(directory.as_os_str())
        && std::env::var(PHASE).as_deref() == Ok(phase)
    {
        // SAFETY: target only the child process publishing in this TempDir.
        unsafe { libc::raise(libc::SIGKILL) };
        panic!("SIGKILL returned");
    }
}

fn generate(home: &Path, rows: u64) {
    let mut output = BufWriter::new(fs::File::create(home.join("agent.jsonl")).unwrap());
    for seq in 1..=rows {
        writeln!(
            output,
            r#"{{"seq":{seq},"timestamp":"offline","item":null}}"#
        )
        .unwrap();
    }
    output.flush().unwrap();
}

#[tokio::test]
async fn trim_crash_commit_boundaries() {
    use std::{os::unix::process::ExitStatusExt, process::Command};
    if let Some(home) = std::env::var_os(HOME) {
        TimelineStore::new(home)
            .trim_archive_prefix("agent", 260)
            .await
            .unwrap();
        panic!("did not hit trim checkpoint");
    }
    for phase in ["trim-prepared", "trim-renamed"] {
        let home = tempfile::tempdir().unwrap();
        generate(home.path(), 300);
        let hot = home.path().join("agent.jsonl");
        let original = fs::read(&hot).unwrap();
        let report = TimelineStore::new(home.path())
            .compact_compressed_archive("agent", 260)
            .await
            .unwrap();
        let status = Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("timeline_archive::segments_tests::trim_crash_commit_boundaries")
            .env(HOME, home.path())
            .env(PHASE, phase)
            .status()
            .unwrap();
        assert_eq!(status.signal(), Some(libc::SIGKILL));
        let store = TimelineStore::new(home.path());
        let prepared = phase == "trim-prepared";
        let start = if prepared { 0 } else { report.bytes as usize };
        assert_eq!(fs::read(&hot).unwrap(), &original[start..]);
        assert_eq!(store.read_range("agent", 1, 400).await.unwrap().len(), 300);
        let row = store.tail("agent", 1).await.unwrap().rows.pop().unwrap();
        assert_eq!(
            store
                .append_if_head("agent", row.entry, 300)
                .await
                .unwrap()
                .seq,
            301
        );
        if prepared {
            assert_eq!(
                store.trim_archive_prefix("agent", 260).await.unwrap(),
                report.bytes
            );
        }
        let reopened = TimelineStore::new(home.path());
        assert_eq!(
            reopened.index_stats("agent").await.unwrap().indexed_rows,
            41
        );
        let mut seq = 0;
        reopened
            .snapshot("agent")
            .await
            .unwrap()
            .scan(|row| {
                seq += 1;
                assert_eq!(seq, row.seq);
                Ok(())
            })
            .unwrap();
        assert_eq!(seq, 301);
    }
}

#[tokio::test]
async fn archive_v3_crash_commit_boundaries() {
    crash_commit_boundaries(false, "archive_v3_crash_commit_boundaries").await;
}

#[tokio::test]
async fn archive_v4_crash_commit_boundaries() {
    crash_commit_boundaries(true, "archive_v4_crash_commit_boundaries").await;
}

async fn crash_commit_boundaries(compress: bool, name: &str) {
    use std::{os::unix::process::ExitStatusExt, process::Command};
    async fn publish(store: &TimelineStore, compress: bool) -> crate::Result<u64> {
        if compress {
            Ok(store.compact_compressed_archive("agent", 260).await?.rows)
        } else {
            Ok(store.extend_archive("agent", 260).await?.rows)
        }
    }
    if let Some(home) = std::env::var_os(HOME) {
        publish(&TimelineStore::new(home), compress).await.unwrap();
        panic!("did not hit publication checkpoint");
    }
    for phase in ["data", "synced", "after-rename"] {
        let home = tempfile::tempdir().unwrap();
        generate(home.path(), 300);
        let manifest = home.path().join("agent.archive.json");
        let hot = home.path().join("agent.jsonl");
        let original = fs::read(&hot).unwrap();
        let store = TimelineStore::new(home.path());
        store.compact_archive("agent", 130).await.unwrap();
        let old = fs::read(&manifest).unwrap();
        if phase == "after-rename" {
            let fault = manifest.with_extension("atomic-fault");
            fs::write(&fault, phase).unwrap();
            assert!(publish(&store, compress).await.is_err());
            fs::remove_file(fault).unwrap();
        } else {
            let status = Command::new(std::env::current_exe().unwrap())
                .arg("--exact")
                .arg(format!(
                    "{}::{name}",
                    module_path!().split_once("::").unwrap().1
                ))
                .env(HOME, home.path())
                .env(PHASE, phase)
                .status()
                .unwrap();
            assert_eq!(status.signal(), Some(libc::SIGKILL));
            assert_eq!(fs::read(&manifest).unwrap(), old);
            let files = fs::read_dir(home.path())
                .unwrap()
                .flatten()
                .filter(|file| {
                    file.file_name()
                        .to_string_lossy()
                        .starts_with("agent.archive-")
                })
                .count();
            assert_eq!(files, if compress || phase == "data" { 3 } else { 4 });
        }
        let reopened = TimelineStore::new(home.path());
        let rows = reopened.read_archive_range("agent", 1, 300).await.unwrap();
        assert_eq!(rows.len(), if phase == "after-rename" { 260 } else { 130 });
        assert_eq!(
            reopened.read_range("agent", 1, 300).await.unwrap().len(),
            300
        );
        eprintln!(
            "{name} checkpoint {phase}: reopened cold={} hot=300",
            rows.len()
        );
        assert_eq!(publish(&reopened, compress).await.unwrap(), 260);
        assert_eq!(fs::read(hot).unwrap(), original);
    }
}

#[tokio::test]
async fn archive_cleanup_sigkill_after_first_unlink_is_resumable() {
    use std::{os::unix::process::ExitStatusExt, process::Command, time::Duration};
    const TEST: &str =
        "timeline_archive::segments_tests::archive_cleanup_sigkill_after_first_unlink_is_resumable";
    let policy = crate::ArchiveTtlPolicy {
        ttl: Duration::ZERO,
        ..Default::default()
    };
    if let Some(home) = std::env::var_os(HOME) {
        let report = TimelineStore::new(home)
            .cleanup_archives(policy)
            .await
            .unwrap();
        panic!("did not hit unlink checkpoint: {report:?}");
    }
    if run_cleanup_in_child(TEST) {
        return;
    }
    let home = tempfile::tempdir().unwrap();
    generate(home.path(), 300);
    let store = TimelineStore::new(home.path());
    let old = store.compact_archive("agent", 130).await.unwrap();
    let index = old
        .archive_path
        .with_file_name(format!("agent.archive-{}.cidx", old.index_sha256.unwrap()));
    // A visible post-rename failure must not permit removing a rollback
    // generation until the new root is made durable by the cleanup transaction.
    let fault = home.path().join("agent.archive.atomic-fault");
    fs::write(&fault, "after-rename").unwrap();
    assert!(store.compact_archive("agent", 260).await.is_err());
    fs::remove_file(fault).unwrap();
    let manifest = home.path().join("agent.archive.json");
    let committed = fs::read(&manifest).unwrap();
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", TEST])
        .env(HOME, home.path())
        .env(PHASE, "after-unlink")
        .status()
        .unwrap();
    assert_eq!(status.signal(), Some(libc::SIGKILL));
    assert_ne!(old.archive_path.exists(), index.exists());
    let reopened = TimelineStore::new(home.path());
    assert_eq!(
        reopened
            .read_archive_range("agent", 1, 300)
            .await
            .unwrap()
            .len(),
        260
    );
    let remaining = reopened.cleanup_archives(policy).await.unwrap();
    assert_eq!(remaining.skipped_active, 0);
    assert_eq!(remaining.removed_segments + remaining.removed_indexes, 1);
    assert_eq!(remaining.errors, 0);
    assert!(!old.archive_path.exists() && !index.exists());
    assert_eq!(fs::read(manifest).unwrap(), committed);
    assert_eq!(
        reopened.read_range("agent", 1, 300).await.unwrap().len(),
        300
    );
    assert_eq!(
        reopened
            .cleanup_archives(policy)
            .await
            .unwrap()
            .unlinked_bytes,
        0
    );
}

#[tokio::test]
async fn archive_v3_equal_width_reseals() {
    let whole = equal_width_writes(false).await;
    let merged = equal_width_writes(true).await;
    assert_eq!(whole, [48_880, 488_800, 690_430]);
    assert_eq!(merged, [48_880, 354_380, 360_490]);
}

async fn equal_width_writes(merge: bool) -> Vec<u64> {
    let mut totals = Vec::new();
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    let manifest = home.path().join("agent.archive.json");
    let mut hot = fs::File::create(home.path().join("agent.jsonl")).unwrap();
    let mut delta = 0;
    let cost = || store.archives.cold_written.load(Ordering::Relaxed);
    for round in 1..=33 {
        let end = round * 130;
        for seq in end - 129..=end {
            writeln!(
                hot,
                r#"{{"seq":{seq:4},"timestamp":"offline","item":null}}"#
            )
            .unwrap();
        }
        hot.sync_all().unwrap();
        if round == 1 {
            delta = store.compact_archive("agent", end).await.unwrap().bytes;
        } else if !merge && round % 8 == 1 {
            let whole = store.compact_archive("agent", end).await.unwrap();
            assert_eq!(whole.bytes, delta * round);
        } else {
            let chain = store.extend_archive("agent", end).await.unwrap();
            assert!(chain.segments.len() <= 8);
            assert_eq!((chain.rows, chain.bytes), (end, delta * round));
            assert!(fs::metadata(&manifest).unwrap().len() <= 4096);
        }
        if matches!(round, 8 | 32 | 33) {
            let bytes = cost();
            eprintln!(
                "v3 merge={merge} round={round} delta={delta} cold_jsonl_written={bytes} ({}Δ)",
                bytes / delta
            );
            totals.push(bytes);
        }
    }
    let reopened = TimelineStore::new(home.path());
    let rows = reopened
        .read_archive_range("agent", 1, usize::MAX)
        .await
        .unwrap();
    assert!(rows.iter().map(|row| row.seq).eq(1..=33 * 130));
    totals
}

#[tokio::test]
async fn archive_v3_interior_merge_preserves_suffix_and_recovers_after_kill() {
    use std::{os::unix::process::ExitStatusExt, process::Command};
    if let Some(home) = std::env::var_os(HOME) {
        TimelineStore::new(home)
            .extend_archive("agent", 1180)
            .await
            .unwrap();
        panic!("missed merge checkpoint");
    }
    let home = tempfile::tempdir().unwrap();
    let mut data = Vec::new();
    let wide = "x".repeat(200);
    for seq in (1..=1040).chain(1051..=1180) {
        let padding = if (261..=650).contains(&seq) {
            ""
        } else {
            &wide
        };
        writeln!(
            data,
            r#"{{"seq":{seq},"timestamp":"offline","item":"{padding}"}}"#
        )
        .unwrap();
    }
    let hot = home.path().join("agent.jsonl");
    let prefix = data
        .split_inclusive(|b| *b == b'\n')
        .take(1040)
        .map(<[u8]>::len)
        .sum::<usize>();
    fs::write(&hot, &data[..prefix]).unwrap();
    let store = TimelineStore::new(home.path());
    store.compact_archive("agent", 130).await.unwrap();
    for i in 2..=8 {
        store.extend_archive("agent", i * 130).await.unwrap();
    }
    let root = home.path().join("agent.archive.json");
    let before = fs::read(&root).unwrap();
    let pinned = store.snapshot("agent").await.unwrap();
    // Only physical reads below use the synthetic sequence gap. The pinned
    // snapshot predates it and has a contiguous logical history.
    fs::OpenOptions::new()
        .append(true)
        .open(&hot)
        .unwrap()
        .write_all(&data[prefix..])
        .unwrap();
    let old = store.extend_archive("agent", 1050).await.unwrap();
    assert_eq!(old.segments.len(), 8);
    assert_eq!(fs::read(&root).unwrap(), before);
    assert_eq!(
        store.archives.cold_written.load(Ordering::Relaxed),
        old.bytes
    );
    // Kill after both the interior replacement and the independent delta have
    // been synced, while the old 8-slot root is still authoritative.
    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "timeline_archive::segments_tests::archive_v3_interior_merge_preserves_suffix_and_recovers_after_kill",
        ])
        .env(HOME, home.path())
        .env(PHASE, "synced")
        .status()
        .unwrap();
    assert_eq!(status.signal(), Some(libc::SIGKILL));
    assert_eq!(fs::read(&root).unwrap(), before);
    let reopened = TimelineStore::new(home.path());
    let get = || store.read_archive_range("agent", 1040, 2);
    assert_eq!(get().await.unwrap().len(), 1);
    let (read, write) = tokio::join!(get(), reopened.extend_archive("agent", 1180));
    let seen = read.unwrap().into_iter().map(|r| r.seq).collect::<Vec<_>>();
    assert!(seen == [1040] || seen == [1040, 1051]);
    let new = write.unwrap();
    assert_eq!(new.segments.len(), 7);
    assert_eq!(new.segments[..2], old.segments[..2]);
    assert_eq!(new.segments[2].rows, 390);
    assert_eq!(new.segments[3..6], old.segments[5..]);
    assert_eq!(new.segments[6].first_seq, 1051);
    assert_eq!(new.bytes, data.len() as u64);
    assert_eq!(
        reopened.archives.cold_written.load(Ordering::Relaxed),
        new.segments[2].bytes + new.segments[6].bytes
    );
    for previous in &old.segments[2..5] {
        fs::remove_file(&previous.archive_path).unwrap();
    }
    let mut replay = Vec::new();
    pinned
        .scan(|row| {
            replay.push(row.seq);
            Ok(())
        })
        .unwrap();
    assert!(replay.into_iter().eq(1..=1040));
    assert_eq!(get().await.unwrap()[1].seq, 1051);
    fs::remove_file(home.path().join("agent.jsonl")).unwrap();
    let rows = store.tail("agent", usize::MAX).await.unwrap().rows;
    assert!(rows.iter().map(|r| r.seq).eq((1..=1040).chain(1051..=1180)));
}

#[tokio::test]
#[ignore = "release-only multi-million row filesystem measurement"]
async fn archive_v3_million_window_io() {
    let home = tempfile::tempdir().unwrap();
    generate(home.path(), 2_000_000);
    let start = Instant::now();
    let writer = TimelineStore::new(home.path());
    // Overflow with a full chunk of fresh rows. Repacking all eight small
    // segments and the delta must directly produce two indexed final files.
    writer.compact_archive("agent", 130).await.unwrap();
    for i in 2..=8 {
        writer.extend_archive("agent", i * 130).await.unwrap();
    }
    let written = || writer.archives.cold_written.load(Ordering::Relaxed);
    let before = written();
    let cap = super::index::MAX_ROWS;
    let merged = writer.extend_archive("agent", cap + 1040).await.unwrap();
    assert_eq!(merged.segments.len(), 2);
    assert_eq!(
        (merged.segments[0].rows, merged.segments[1].rows),
        (cap, 1040)
    );
    assert!(merged.segments.iter().all(|s| s.index_sha256.is_some()));
    assert_eq!(written() - before, merged.bytes);
    let page = writer.read_archive_range("agent", cap, 2).await.unwrap();
    assert_eq!((page[0].seq, page[1].seq), (cap, cap + 1));
    writer.compact_archive("agent", 1_000_000).await.unwrap();
    let chain = writer.extend_archive("agent", 2_000_000).await.unwrap();
    assert_eq!(chain.segments.len(), 2);
    assert!(
        chain
            .segments
            .iter()
            .all(|s| s.rows == 1_000_000 && s.index_sha256.is_some())
    );
    let store = TimelineStore::new(home.path());
    let body = || store.archives.body_bytes.load(Ordering::Relaxed);
    let get = async |seq| {
        let rows = store.read_archive_range("agent", seq, 1).await.unwrap();
        assert_eq!(rows[0].seq, seq);
    };
    // Warm from real queries on a newly opened store, never a zero-limit page.
    get(1).await;
    get(2_000_000).await;
    let warm = body();
    assert!(warm >= 2 * 7813 * 48);
    let now = Instant::now();
    for _ in 0..100 {
        get(1).await;
        get(2_000_000).await;
    }
    let pages = now.elapsed();
    let additional = body() - warm;
    assert_eq!(additional, 0);
    for window in 1..=56 {
        get(1 + window * 128 * 128).await;
    }
    let evicted = body();
    get(1).await;
    let refill = body() - evicted;
    assert_eq!(refill, 6144);
    eprintln!(
        "v3 cold bytes={} warm_index_body={warm} 2x100_pages={pages:?} added_index_body={additional} refill={refill} elapsed={:?}",
        chain.bytes,
        start.elapsed()
    );

    // A single extension must split on physical rows even after a shrink.
    writer.compact_archive("agent", 1).await.unwrap();
    let split = writer.extend_archive("agent", 2_000_000).await.unwrap();
    assert_eq!(
        split.segments.iter().map(|s| s.rows).collect::<Vec<_>>(),
        [1, 1_048_576, 951_423]
    );
    let seam = store
        .read_archive_range("agent", 1_048_577, 2)
        .await
        .unwrap();
    assert_eq!((seam[0].seq, seam[1].seq), (1_048_577, 1_048_578));
}
