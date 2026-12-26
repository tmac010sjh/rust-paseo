//! Real process interruption: the child is always scoped to a fresh TempDir.
use super::{HOME, PHASE, generate};
use crate::{ArchiveCleanupReport, ArchiveTtlPolicy, TimelineStore, TimelineWriter};
use std::{
    fs,
    os::unix::{fs::PermissionsExt, process::ExitStatusExt},
    path::Path,
    process::Command,
    time::Duration,
};

const ID: &str = "agent";

fn kill_at(dir: &Path, phase: &str, recovering: bool) {
    let name = module_path!().split_once("::").unwrap().1;
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &format!("{name}::advance_crash_boundaries")])
        .env(HOME, dir)
        .env(PHASE, phase)
        .env(
            "RP5C_ADVANCE_MODE",
            if recovering { "redo" } else { "publish" },
        )
        .status()
        .unwrap();
    assert_eq!(status.signal(), Some(libc::SIGKILL), "{phase}");
}

async fn prepare(dir: &Path) -> (TimelineStore, TimelineWriter) {
    generate(dir, 300);
    let store = TimelineStore::new(dir);
    store.compact_archive(ID, 65).await.unwrap(); // reclaimable only outside WAL
    store.compact_compressed_archive(ID, 130).await.unwrap();
    store.trim_archive_prefix(ID, 130).await.unwrap();
    let writer = store.writer(ID).unwrap();
    writer
        .append_batch_if_head(vec![entry()], 300)
        .await
        .unwrap();
    (store, writer)
}

fn entry() -> crate::TimelineEntry {
    serde_json::from_str(r#"{"timestamp":"offline","item":null}"#).unwrap()
}

// A concurrent crash-test child can briefly inherit a locked descriptor
// before exec. A skipped sweep establishes neither WAL protection nor cleanup.
async fn sweep_when_idle(store: &TimelineStore, policy: ArchiveTtlPolicy) -> ArchiveCleanupReport {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let report = store.cleanup_archives(policy).await.unwrap();
            assert_eq!(report.errors, 0, "{report:?}");
            assert!(report.cycle_complete, "{report:?}");
            if report.skipped_active == 0 {
                return report;
            }
            assert_eq!(report.unlinked_bytes, 0, "{report:?}");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("archive cleanup remained busy")
}

#[tokio::test]
async fn advance_crash_boundaries() {
    if let Some(home) = std::env::var_os(HOME) {
        let store = TimelineStore::new(home);
        if std::env::var("RP5C_ADVANCE_MODE").as_deref() == Ok("redo") {
            store.read_archive_range(ID, 1, 300).await.unwrap();
        } else {
            store.advance_trimmed_archive(ID, 260).await.unwrap();
        }
        panic!("missed checkpoint");
    }
    if super::run_cleanup_in_child(
        "timeline_archive::segments_tests::advance::advance_crash_boundaries",
    ) {
        return;
    }
    let policy = ArchiveTtlPolicy {
        ttl: Duration::ZERO,
        ..Default::default()
    };
    for phase in [
        "advance-prepared",
        "advance-renamed",
        "advance-manifest",
        "advance-receipt",
    ] {
        let home = tempfile::tempdir().unwrap();
        let dir = home.path();
        let (store, writer) = prepare(dir).await;
        let wal = dir.join("agent.trim.wal");
        let root = dir.join("agent.archive.json");
        let receipt = dir.join("agent.trim.json");
        let hot = dir.join("agent.jsonl");
        let old = fs::read(&hot).unwrap();
        let receipts = || [fs::read(&root).unwrap(), fs::read(&receipt).unwrap()];
        let before = receipts();
        let pinned = store.snapshot(ID).await.unwrap();
        kill_at(dir, phase, false);
        assert_eq!(wal.metadata().unwrap().permissions().mode() & 0o777, 0o600);
        assert!(wal.metadata().unwrap().len() <= 16 * 1024);
        let prepared = phase == "advance-prepared";
        let offset: usize = old
            .split_inclusive(|b| *b == b'\n')
            .take(if prepared { 0 } else { 130 })
            .map(<[u8]>::len)
            .sum();
        assert_eq!(fs::read(&hot).unwrap(), &old[offset..]);
        let meta = receipts();
        assert_eq!(meta[0] == before[0], prepared || phase == "advance-renamed");
        assert_eq!(meta[1] == before[1], phase != "advance-receipt");
        let other = TimelineStore::new(dir);
        let sweep = sweep_when_idle(&other, policy).await;
        assert_eq!(sweep.unlinked_bytes, 0, "{phase}");
        assert!(wal.exists());
        if phase == "advance-renamed" {
            // A cold-only reader must redo, even if the old root is readable.
            // Kill that recovery after root replacement and repeat on reopen.
            kill_at(dir, "advance-manifest", true);
            assert!(wal.exists());
            assert_ne!(receipts()[0], before[0]);
            assert_eq!(receipts()[1], before[1]);
        }
        if phase == "advance-renamed" || phase == "advance-manifest" {
            assert_eq!(
                other.read_archive_range(ID, 1, 301).await.unwrap().len(),
                260
            );
            assert!(!wal.exists());
        }
        // In the prepared case every cached file stamp still matches.
        let (rows, current) = writer
            .append_batch_if_head(vec![entry()], 301)
            .await
            .unwrap();
        assert_eq!(rows[0].seq, 302);
        assert!(!wal.exists());
        assert!(
            !fs::read_dir(dir)
                .unwrap()
                .flatten()
                .any(|e| e.file_name().to_string_lossy().starts_with(".trim-"))
        );
        assert_eq!(receipts() == before, prepared);
        let seal = if prepared { 130 } else { 260 };
        assert_eq!(
            other.index_stats(ID).await.unwrap().indexed_rows,
            302 - seal
        );
        assert_eq!(
            other.read_archive_range(ID, 1, 302).await.unwrap().len() as u64,
            seal
        );
        assert_eq!(
            other.advance_trimmed_archive(ID, 260).await.unwrap().rows,
            260
        );
        let sweep = sweep_when_idle(&other, policy).await;
        assert_eq!(sweep.removed_segments, 1, "{phase} {sweep:?}");
        for snap in [pinned, current, other.snapshot(ID).await.unwrap()] {
            let mut count = 0;
            snap.scan(|row| {
                count += 1;
                assert_eq!(row.seq, count);
                assert!(row.entry.item.is_null());
                Ok(())
            })
            .unwrap();
            assert_eq!(count, snap.head);
        }
    }
}

#[tokio::test]
async fn advance_recovery_never_repairs_untrusted_evidence() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    let (store, writer) = prepare(dir).await;
    let wal = dir.join("agent.trim.wal");
    let root = dir.join("agent.archive.json");
    let receipt = dir.join("agent.trim.json");
    let hot = dir.join("agent.jsonl");
    let old = fs::read(&root).unwrap();
    let old_inode = fs::File::open(&hot).unwrap();
    kill_at(dir, "advance-manifest", false);
    let saved = fs::read(&wal).unwrap();
    let tx: serde_json::Value = serde_json::from_slice(&saved).unwrap();
    let next = serde_json::to_vec(&tx["transition"]["next"]).unwrap();
    let mut corrupt = tx.clone();
    corrupt["transition"]["generation"] = 177.into();
    let cold = dir.join(format!(
        "agent.archive-{}.zarc",
        serde_json::from_str::<serde_json::Value>(tx["transition"]["manifest"].as_str().unwrap())
            .unwrap()["segments"][1]["sha256"]
            .as_str()
            .unwrap()
    ));
    let files = [&wal, &root, &receipt, &hot, &cold];
    let contents = || files.map(|path| fs::read(path).unwrap());
    let reject = async || {
        let before = contents();
        assert!(store.read_archive_range(ID, 1, 2).await.is_err());
        assert!(
            writer
                .append_batch_if_head(vec![entry()], 301)
                .await
                .is_err()
        );
        assert!(store.snapshot(ID).await.is_err());
        assert!(store.index_stats(ID).await.is_err());
        assert_eq!(contents(), before);
    };
    for (file, damaged) in [
        (&wal, serde_json::to_vec(&corrupt).unwrap()),
        (&wal, vec![b' '; 16 * 1024 + 1]),
        (&root, b"{}".to_vec()),
        (&receipt, b"{}".to_vec()),
        (
            &hot,
            fs::read_to_string(&hot)
                .unwrap()
                .replace("offline", "changed")
                .into_bytes(),
        ),
        (&cold, b"bad frame".to_vec()),
    ] {
        let valid = fs::read(file).unwrap();
        fs::write(file, damaged).unwrap();
        reject().await;
        fs::write(file, valid).unwrap();
    }
    // Identical contents at an unrelated inode are not the committed suffix.
    let temp = dir.join("saved-hot");
    fs::rename(&hot, &temp).unwrap();
    fs::copy(&temp, &hot).unwrap();
    reject().await;
    fs::rename(&temp, &hot).unwrap();
    drop(old_inode);
    // The inverse publication order (old manifest, next receipt) is impossible.
    let new_root = fs::read(&root).unwrap();
    fs::write(&root, old).unwrap();
    fs::write(&receipt, next).unwrap();
    reject().await;
    fs::write(&root, new_root).unwrap();
    assert_eq!(fs::read(&wal).unwrap(), saved);
    assert_eq!(store.read_range(ID, 1, 302).await.unwrap().len(), 301);
    assert!(!wal.exists());
}
