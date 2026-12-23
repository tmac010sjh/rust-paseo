use super::*;
use paseo_storage::ArchiveTtlPolicy;
use std::time::Duration;

fn immediate() -> ArchiveTtlPolicy {
    ArchiveTtlPolicy {
        ttl: Duration::ZERO,
        ..Default::default()
    }
}

fn check_snapshot(snapshot: &TimelineSnapshot) {
    let mut seq = 0;
    snapshot
        .scan(|row| {
            seq += 1;
            assert_eq!(row.seq, seq);
            assert_eq!(row.entry, entry(seq));
            Ok(())
        })
        .unwrap();
    assert_eq!(seq, snapshot.head);
}

#[tokio::test]
async fn advance_mixed_seam_preserves_raw_bytes_and_reloads_writer() {
    let (home, hot, store) = fixture(300);
    let original = fs::read_to_string(&hot).unwrap().replace('\n', "  \r\n");
    fs::write(&hot, &original).unwrap();
    let manifest = hot.with_extension("archive.json");
    let receipt = hot.with_extension("trim.json");
    let other = TimelineStore::new(home.path());
    let full = store.snapshot(ID).await.unwrap();
    store.compact_compressed_archive(ID, 60).await.unwrap();
    let base = store.extend_archive(ID, 190).await.unwrap();
    assert!(store.advance_trimmed_archive(ID, 220).await.is_err());
    store.trim_archive_prefix(ID, 190).await.unwrap();
    let v1 = fs::read(&receipt).unwrap();
    let writer = other.writer(ID).unwrap();
    let (_, first) = writer
        .append_batch_if_head(vec![entry(301)], 300)
        .await
        .unwrap();
    let prior = fs::read(&hot).unwrap();
    let chain = store.advance_trimmed_archive(ID, 280).await.unwrap();
    assert_eq!(chain.segments[..2], base.segments);
    assert_eq!(chain.segments[2].version, 4);
    assert_eq!(
        (chain.rows, chain.last_seq, chain.sealed_high_seq),
        (280, 280, 280)
    );
    let bytes: usize = original.split_inclusive('\n').take(280).map(str::len).sum();
    assert_eq!(chain.bytes, bytes as u64);
    assert_eq!(
        fs::read(&hot).unwrap(),
        &prior[bytes - base.bytes as usize..]
    );
    let stamps = || [&hot, &manifest, &receipt].map(|p| p.metadata().unwrap().ino());
    let committed = stamps();
    assert_eq!(store.advance_trimmed_archive(ID, 280).await.unwrap(), chain);
    for seq in [0, 190, 279, 301, 302] {
        assert!(store.advance_trimmed_archive(ID, seq).await.is_err());
    }
    assert_eq!(stamps(), committed);
    assert!(!hot.with_extension("trim.wal").exists());
    let page = other.read_range(ID, 185, 200).await.unwrap();
    assert!(page.iter().map(|r| r.seq).eq(185..=301));
    assert_eq!(other.tail(ID, 117).await.unwrap().rows, page);
    assert_eq!(other.index_stats(ID).await.unwrap().indexed_rows, 21);
    let (_, second) = writer
        .append_batch_if_version(vec![entry(302)], 301, 0)
        .await
        .unwrap();
    let v2 = fs::read(&receipt).unwrap();
    assert_ne!(v1, v2);
    fs::write(&receipt, v1).unwrap();
    let saved = fs::read(&hot).unwrap();
    assert!(
        writer
            .append_batch_if_head(vec![entry(303)], 302)
            .await
            .is_err()
    );
    assert!(store.advance_trimmed_archive(ID, 290).await.is_err());
    assert_eq!(fs::read(&hot).unwrap(), saved);
    fs::write(receipt, v2).unwrap();
    other.advance_trimmed_archive(ID, 301).await.unwrap();
    assert_eq!(store.index_stats(ID).await.unwrap().indexed_rows, 1);
    for snapshot in [full, first, second, store.snapshot(ID).await.unwrap()] {
        check_snapshot(&snapshot);
    }
}

#[tokio::test]
async fn advance_rejects_dirty_tail_pending_rewind_and_nonphysical_cut() {
    let (home, hot, store) = fixture(4);
    store.compact_archive(ID, 2).await.unwrap();
    store.trim_archive_prefix(ID, 2).await.unwrap();
    store.begin_rewind(ID, "first", "m4").await.unwrap();
    assert!(store.advance_trimmed_archive(ID, 3).await.is_err());
    store
        .record_rewind_cut(ID, "first", TimelineRewindCut::AtTarget {})
        .await
        .unwrap();
    store.complete_rewind(ID, "first").await.unwrap().unwrap();
    store.append(ID, entry(6)).await.unwrap();
    store.append(ID, entry(7)).await.unwrap();
    let before = store.snapshot(ID).await.unwrap();
    let clean = fs::read_to_string(&hot).unwrap();
    let root = fs::read(hot.with_extension("archive.json")).unwrap();
    assert!(store.advance_trimmed_archive(ID, 5).await.is_err());
    for bad in [
        format!("{clean}{{"),
        format!("{clean}broken\n"),
        clean.replace("m4", "m0"),
        clean.replace("\"seq\":7", "\"seq\":8"),
    ] {
        assert_ne!(clean, bad);
        fs::write(&hot, &bad).unwrap();
        for through in [2, 4, 6] {
            assert!(store.advance_trimmed_archive(ID, through).await.is_err());
        }
        assert_eq!(fs::read_to_string(&hot).unwrap(), bad);
        assert_eq!(fs::read(hot.with_extension("archive.json")).unwrap(), root);
        assert!(!hot.with_extension("trim.wal").exists());
        assert!(quarantines(home.path()).is_empty());
    }
    fs::write(&hot, clean).unwrap();
    let advanced = store.advance_trimmed_archive(ID, 6).await.unwrap();
    assert_eq!((advanced.rows, advanced.last_seq), (5, 6));
    let after = TimelineStore::new(home.path()).snapshot(ID).await.unwrap();
    assert_eq!(before.control, after.control);
    assert_eq!(scanned(&after), [1, 2, 3, 4, 6, 7]);
    assert_eq!(
        before.replay("claude".into()).unwrap().rows().unwrap(),
        after.replay("claude".into()).unwrap().rows().unwrap()
    );
}

#[tokio::test]
async fn advance_merges_interior_then_suffix_without_invalidating_pinned_views() {
    let (home, hot, store) = fixture(250);
    let original = fs::read(&hot).unwrap();
    store.compact_archive(ID, 132).await.unwrap();
    store.trim_archive_prefix(ID, 132).await.unwrap();
    let mut old = store.advance_trimmed_archive(ID, 133).await.unwrap();
    for through in [134, 160, 175, 190, 205, 220] {
        old = store.advance_trimmed_archive(ID, through).await.unwrap();
    }
    assert_eq!(old.segments.len(), 8);
    let first = store.snapshot(ID).await.unwrap();
    let merged = store.advance_trimmed_archive(ID, 221).await.unwrap();
    assert_eq!(merged.segments.len(), 8);
    assert_eq!(merged.segments[0], old.segments[0]);
    assert_eq!(merged.segments[1].rows, 2);
    assert_eq!(merged.segments[2..7], old.segments[3..8]);
    let second = store.snapshot(ID).await.unwrap();
    let end = store.advance_trimmed_archive(ID, 236).await.unwrap();
    assert_eq!(end.segments[..7], merged.segments[..7]);
    assert_eq!((end.segments[7].first_seq, end.segments[7].rows), (221, 16));
    assert_eq!(fs::read(&hot).unwrap(), &original[end.bytes as usize..]);
    let other = TimelineStore::new(home.path());
    let report = other.cleanup_archives(immediate()).await.unwrap();
    assert_eq!((report.errors, report.removed_segments), (0, 3));
    for old in [&old.segments[1], &old.segments[2], &merged.segments[7]] {
        assert!(!old.archive_path.exists());
    }
    for snapshot in [first, second, other.snapshot(ID).await.unwrap()] {
        check_snapshot(&snapshot);
    }
    assert!(
        other
            .read_range(ID, 129, 200)
            .await
            .unwrap()
            .iter()
            .map(|r| r.seq)
            .eq(129..=250)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn advance_serializes_independent_writers_readers_and_cleanup() {
    let (home, _, store) = fixture(48);
    store.compact_archive(ID, 4).await.unwrap();
    store.trim_archive_prefix(ID, 4).await.unwrap();
    let a = TimelineStore::new(home.path());
    let b = TimelineStore::new(home.path());
    let c = TimelineStore::new(home.path());
    let d = TimelineStore::new(home.path());
    let writer = a.writer(ID).unwrap();
    tokio::join!(
        async {
            for through in (8..=44).step_by(4) {
                let root = store.advance_trimmed_archive(ID, through).await.unwrap();
                assert_eq!(root.last_seq, through);
            }
        },
        async {
            for seq in 49..=60 {
                let (_, snapshot) = writer
                    .append_batch_if_head(vec![entry(seq)], seq - 1)
                    .await
                    .unwrap();
                check_snapshot(&snapshot);
            }
        },
        async {
            for _ in 0..12 {
                let page = b.read_range(ID, 2, 47).await.unwrap();
                assert!(page.iter().map(|r| r.seq).eq(2..=48));
                check_snapshot(&b.snapshot(ID).await.unwrap());
            }
        },
        async {
            for _ in 0..12 {
                let cold = c.read_archive_range(ID, 1, 50).await.unwrap();
                assert!(cold.len() >= 4 && cold.len() <= 44 && cold.len() % 4 == 0);
                assert!(cold.iter().map(|r| r.seq).eq(1..=cold.len() as u64));
            }
        },
        async {
            for _ in 0..12 {
                assert_eq!(d.cleanup_archives(immediate()).await.unwrap().errors, 0);
            }
        },
    );
    let last = store.snapshot(ID).await.unwrap();
    assert_eq!(last.head, 60);
    check_snapshot(&last);
    assert_eq!(store.index_stats(ID).await.unwrap().indexed_rows, 16);
}
