//! Durable v4 archives. All destructive cases use private temporary directories.
use paseo_storage::{ArchiveTtlPolicy, TimelineArchiveBlocks, TimelineRow, TimelineStore};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    os::unix::fs::{FileExt, MetadataExt},
    path::{Path, PathBuf},
    time::Duration,
};

const ID: &str = "archive.v4";
fn source(count: u64, step: u64) -> String {
    (1..=count)
        .map(|n| {
            format!(
                "{{\"seq\":{},\"timestamp\":\"t\",\"item\":null}}\n",
                n * step
            )
        })
        .collect()
}
fn fixture(count: u64, step: u64) -> (tempfile::TempDir, TimelineStore, PathBuf) {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join(format!("{ID}.jsonl"));
    fs::write(&path, source(count, step)).unwrap();
    let store = TimelineStore::new(home.path());
    (home, store, path)
}
fn seqs(rows: Vec<TimelineRow>) -> Vec<u64> {
    rows.into_iter().map(|row| row.seq).collect()
}
fn sweep_policy() -> ArchiveTtlPolicy {
    ArchiveTtlPolicy {
        ttl: Duration::ZERO,
        ..Default::default()
    }
}
fn root(hot: &Path) -> Value {
    serde_json::from_slice(&fs::read(hot.with_extension("archive.json")).unwrap()).unwrap()
}
// Use the canonical wire order, not a stale root checksum, to exercise structural checks.
fn commit(hot: &Path, mut value: Value) {
    value.as_object_mut().unwrap().remove("root_sha256");
    let hash = Sha256::digest(serde_json::to_vec(&value).unwrap());
    value["root_sha256"] = json!(format!("{hash:x}"));
    fs::write(
        hot.with_extension("archive.json"),
        serde_json::to_vec(&value).unwrap(),
    )
    .unwrap();
}

#[tokio::test]
async fn packed_real_file_round_trip_gaps_page_io_and_no_clobber() {
    let (home, store, hot) = fixture(257, 2);
    assert!(store.compact_compressed_archive(ID, 1).await.is_err());
    assert!(!hot.with_extension("archive.json").exists());
    let plain = store.compact_archive(ID, 514).await.unwrap();
    let old_root = fs::read(hot.with_extension("archive.json")).unwrap();
    let report = store.compact_compressed_archive(ID, 514).await.unwrap();
    assert_eq!(
        (report.version, report.rows, report.bytes),
        (4, 257, plain.bytes)
    );
    assert!(report.index_sha256.is_none());
    let path = &report.archive_path;
    let meta = fs::metadata(path).unwrap();
    assert_eq!(meta.mode() & 0o777, 0o600);
    assert_eq!(path.extension().unwrap(), "zarc");
    assert!(meta.len() < report.bytes);
    let wire = root(&hot);
    assert_eq!(wire["version"], 4);
    assert_eq!(wire["segments"][0]["packed"], true);
    assert_eq!(wire["segments"][0]["bytes"], report.bytes);
    let stored = fs::read(path).unwrap();
    let directory = &stored[stored.len() - (3 * 56 + 64)..];
    assert_eq!(
        wire["segments"][0]["sha256"],
        format!("{:x}", Sha256::digest(directory))
    );
    assert_eq!(
        store.compact_compressed_archive(ID, 514).await.unwrap(),
        report
    );
    assert_eq!(meta.ino(), fs::metadata(path).unwrap().ino());
    let reopened = TimelineStore::new(home.path());
    let plain_copy = TimelineArchiveBlocks::encode(&plain).unwrap();
    for (start, limit) in [(513, 1), (255, 3), (1, 257), (257, 1), (515, 2)] {
        let expected = plain_copy.read_range(start, limit).unwrap();
        assert_eq!(
            reopened.read_archive_range(ID, start, limit).await.unwrap(),
            expected
        );
        assert_eq!(
            reopened.read_range(ID, start, limit).await.unwrap(),
            expected
        );
    }
    assert_eq!(fs::read_to_string(&hot).unwrap(), source(257, 2));
    fs::remove_file(&hot).unwrap();
    let tail = reopened.tail(ID, 1).await.unwrap();
    let end2 = u64::from_le_bytes(directory[72..80].try_into().unwrap());
    assert_eq!(tail.bytes_read, meta.len() - directory.len() as u64 - end2);
    assert_eq!(seqs(tail.rows), [514]);
    assert_eq!(
        seqs(reopened.tail(ID, 3).await.unwrap().rows),
        [510, 512, 514]
    );
    eprintln!(
        "published: {} JSONL bytes -> {} zarc bytes (incl. {} directory), last row {} frame bytes",
        report.bytes,
        meta.len(),
        directory.len(),
        tail.bytes_read
    );

    fs::write(&hot, source(257, 2)).unwrap();
    fs::write(hot.with_extension("archive.json"), &old_root).unwrap();
    fs::write(path, b"unknown").unwrap();
    assert!(store.compact_compressed_archive(ID, 514).await.is_err());
    assert_eq!(fs::read(path).unwrap(), b"unknown");
    assert_eq!(
        fs::read(hot.with_extension("archive.json")).unwrap(),
        old_root
    );
}

#[tokio::test]
async fn mixed_chain_uses_logical_offsets_and_replays_pinned_frames_after_ttl() {
    let (home, writer, hot) = fixture(450, 1);
    let base = writer.compact_compressed_archive(ID, 257).await.unwrap();
    let chain = writer.extend_archive(ID, 400).await.unwrap();
    assert_eq!(chain.version, 4);
    assert_eq!(chain.segments[0], base);
    assert_eq!(chain.segments[1].version, 2);
    assert_eq!(chain.bytes, source(400, 1).len() as u64);
    let store = TimelineStore::new(home.path());
    let pin = store.snapshot(ID).await.unwrap();
    for (start, limit) in [(255, 6), (397, 10), (1, 500)] {
        assert_eq!(
            seqs(store.read_range(ID, start, limit).await.unwrap()),
            (start..=450).take(limit).collect::<Vec<_>>()
        );
        assert_eq!(
            seqs(store.read_archive_range(ID, start, limit).await.unwrap()),
            (start..=400).take(limit).collect::<Vec<_>>()
        );
    }
    // Replace rather than truncate: the snapshot still owns the original hot FD.
    fs::rename(&hot, home.path().join("saved")).unwrap();
    fs::write(&hot, &source(450, 1).as_bytes()[chain.bytes as usize..]).unwrap();
    assert_eq!(
        seqs(store.tail(ID, 200).await.unwrap().rows),
        (251..=450).collect::<Vec<_>>()
    );
    assert_eq!(store.snapshot(ID).await.unwrap().head, 450);
    assert!(writer.compact_compressed_archive(ID, 450).await.is_err());
    fs::rename(home.path().join("saved"), &hot).unwrap();
    let new = writer.compact_compressed_archive(ID, 450).await.unwrap();
    let report = store.cleanup_archives(sweep_policy()).await.unwrap();
    assert_eq!(
        (
            report.removed_segments,
            report.removed_indexes,
            report.errors
        ),
        (2, 1, 0)
    );
    assert!(new.archive_path.exists());
    for old in &chain.segments {
        assert!(!old.archive_path.exists());
        fs::write(&old.archive_path, b"not the pinned inode").unwrap();
    }
    let scan = |snapshot: paseo_storage::TimelineSnapshot| {
        let mut seen = 0;
        snapshot
            .scan(|row| {
                seen += 1;
                assert_eq!(row.seq, seen);
                Ok(())
            })
            .unwrap();
        assert_eq!(seen, 450);
    };
    let other = pin.clone();
    let worker = std::thread::spawn(move || scan(other));
    scan(pin);
    worker.join().unwrap();
}

#[tokio::test]
async fn damaged_frame_is_local_to_a_page_but_blocks_full_verification_and_repair() {
    let (home, store, hot) = fixture(300, 1);
    let report = store.compact_compressed_archive(ID, 257).await.unwrap();
    let path = report.archive_path;
    let original = fs::read(&path).unwrap();
    let start = original.len() - (3 * 56 + 64);
    let second = u64::from_le_bytes(original[start + 16..start + 24].try_into().unwrap());
    let pin = store.snapshot(ID).await.unwrap();
    let packed = File::options().write(true).open(&path).unwrap();
    packed.write_all_at(b"!", second).unwrap();
    let reopened = TimelineStore::new(home.path());
    assert_eq!(
        seqs(reopened.read_archive_range(ID, 128, 1).await.unwrap()),
        [128]
    );
    assert!(reopened.read_archive_range(ID, 128, 2).await.is_err());
    assert_eq!(
        seqs(reopened.read_archive_range(ID, 257, 5).await.unwrap()),
        [257]
    );
    assert!(pin.scan(|_| Ok(())).is_err());
    let bad_hot = source(300, 1) + "{\"seq\":301";
    fs::write(&hot, &bad_hot).unwrap();
    let before = root(&hot);
    assert!(reopened.snapshot(ID).await.is_err());
    assert!(reopened.read_range(ID, 1, 1).await.is_err());
    assert!(reopened.compact_archive(ID, 300).await.is_err());
    assert_eq!(fs::read_to_string(&hot).unwrap(), bad_hot);
    assert_eq!(root(&hot), before);
    fs::remove_file(&hot).unwrap();
    assert_eq!(seqs(reopened.tail(ID, 1).await.unwrap().rows), [257]);
    assert!(reopened.tail(ID, 2).await.is_err());
    for offset in [start + 24, original.len() - 1] {
        let mut changed = original.clone();
        changed[offset] ^= 1;
        fs::write(&path, changed).unwrap();
        assert!(reopened.read_archive_range(ID, 257, 1).await.is_err());
        assert!(pin.scan(|_| Ok(())).is_err());
    }
    fs::write(&path, &original[..original.len() - 1]).unwrap();
    assert!(reopened.tail(ID, 1).await.is_err());
}

#[tokio::test]
async fn root_format_is_bound_and_mixed_legacy_jsonl_never_authorizes_deletion() {
    let (_home, store, hot) = fixture(40, 1);
    let orphan = store.compact_archive(ID, 10).await.unwrap();
    let base = store.compact_compressed_archive(ID, 20).await.unwrap();
    let chain = store.extend_archive(ID, 30).await.unwrap();
    let cold = &chain.segments[1].archive_path;
    fs::rename(cold, cold.with_extension("jsonl")).unwrap();
    let mut wire = root(&hot);
    wire["segments"][1].as_object_mut().unwrap().remove("cold");
    commit(&hot, wire.clone());
    assert_eq!(
        seqs(store.read_archive_range(ID, 19, 4).await.unwrap()),
        [19, 20, 21, 22]
    );
    assert_eq!(
        store
            .cleanup_archives(sweep_policy())
            .await
            .unwrap()
            .removed_segments,
        0
    );
    assert!(orphan.archive_path.exists());
    for (field, value) in [
        ("bytes", json!(base.bytes - 1)),
        ("rows", json!(19)),
        ("index_sha256", json!("0".repeat(64))),
    ] {
        let mut changed = wire.clone();
        changed["segments"][0][field] = value;
        commit(&hot, changed);
        assert!(store.read_archive_range(ID, 28, 1).await.is_err());
    }
    let mut changed = wire.clone();
    changed["version"] = json!(3);
    commit(&hot, changed);
    assert!(store.read_archive_range(ID, 1, 1).await.is_err());
    let mut changed = wire.clone();
    let segment = changed["segments"][0].as_object_mut().unwrap();
    segment.remove("packed");
    segment.insert("cold".into(), json!(true));
    segment.insert("packed".into(), json!(true));
    commit(&hot, changed);
    assert!(store.read_archive_range(ID, 1, 1).await.is_err());
    fs::write(
        hot.with_extension("archive.json"),
        serde_json::to_vec(&base).unwrap(),
    )
    .unwrap();
    assert!(store.read_archive_range(ID, 1, 1).await.is_err());
    commit(&hot, wire);
    assert_eq!(store.extend_archive(ID, 40).await.unwrap().rows, 40);
}
