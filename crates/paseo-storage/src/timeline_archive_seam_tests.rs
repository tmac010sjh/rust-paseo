use super::*;
use std::fs;

fn row(n: u64) -> String {
    format!("{{\"seq\":{n},\"timestamp\":\"t\",\"item\":null}}\n")
}
fn invalid<T>(result: Result<T>, reason: &str) {
    match result {
        Err(StorageError::Invalid(s)) => assert_eq!(s, reason),
        _ => panic!("expected {reason}"),
    }
}

#[test]
fn detached_reads_validate_past_the_page_but_leave_an_unterminated_tail() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    let path = dir.join("a.jsonl");
    let prefix = row(2) + &row(3) + &row(4);
    let read = |suffix: &str| {
        let source = format!("{prefix}{suffix}");
        fs::write(&path, &source).unwrap();
        let mut rows = vec![];
        let result = read_suffix(File::open(&path).unwrap(), 1, 3, 1, &mut rows);
        assert_eq!(fs::read_to_string(&path).unwrap(), source);
        assert_eq!(rows.iter().map(|r| r.seq).collect::<Vec<_>>(), [3]);
        result
    };
    read("{\"seq\":5").unwrap();
    invalid(read("bad\n"), "invalid detached timeline row");
    for n in [4, MAX_SEQ + 1] {
        invalid(read(&row(n)), "invalid detached timeline sequence");
    }
    invalid(
        read(&"x".repeat(crate::timeline::MAX_ROW + 2)),
        "oversized detached timeline row",
    );
    let scan = |text: &str| {
        scan_prefix(dir, "a", &mut text.as_bytes(), MAX_SEQ, u64::MAX, |_, _| {
            Ok(())
        })
    };
    invalid(
        scan("torn"),
        "invalid timeline archive line length or terminator",
    );
    invalid(scan("{}\n"), "invalid timeline archive row");
    for n in [0, MAX_SEQ + 1] {
        invalid(scan(&row(n)), "timeline archive sequence");
    }
    invalid(
        open_regular_nofollow(dir),
        "timeline archive is not a regular file",
    );
}

#[tokio::test]
async fn previous_seal_requires_an_exact_frontier_even_after_shorter_publication() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    let path = dir.join("a.jsonl");
    let source = row(1) + &row(2) + &row(3) + &row(4);
    fs::write(&path, &source).unwrap();
    let store = TimelineStore::new(dir);
    invalid(
        store.compact_archive("a", 0).await,
        "archive sequence starts at one",
    );
    invalid(
        store.extend_archive("a", 1).await,
        "archive extension requires a nonempty base",
    );
    store.compact_archive("a", 3).await.unwrap();
    store.compact_archive("a", 2).await.unwrap();
    let root = manifest_for(&path).unwrap().unwrap();
    assert_eq!((root.last_seq, root.sealed_high_seq), (2, 3));
    let manifest = fs::read(path.with_extension("archive.json")).unwrap();
    let prefix = row(1) + &row(2);
    for (input, reason) in [
        (row(1), "truncated timeline archive overlap"),
        (row(1) + &row(3), "timeline archive overlap mismatch"),
        (row(MAX_SEQ + 1), "timeline archive overlap mismatch"),
        (prefix.clone(), "timeline below prior seal"),
        (prefix.clone() + "{}\n", "invalid history below prior seal"),
        (prefix.clone() + &row(2), "missing prior timeline seal"),
        (prefix + &row(4), "missing prior timeline seal"),
        (row(4), "missing archive prefix before append"),
    ] {
        fs::write(&path, &input).unwrap();
        invalid(append_floor(&path, &root), reason);
        assert_eq!(fs::read_to_string(&path).unwrap(), input);
        assert_eq!(
            fs::read(path.with_extension("archive.json")).unwrap(),
            manifest
        );
    }
    invalid(
        store.compact_archive("a", 4).await,
        "archive extension requires full history",
    );
    fs::write(&path, &source).unwrap();
    assert_eq!(append_floor(&path, &root).unwrap(), 3);
    store.compact_archive("a", 3).await.unwrap();
    let full = manifest_for(&path).unwrap().unwrap();
    for bytes in [
        "x".repeat(source.len()),
        source.replacen("\"seq\":1", "\"seq\":2", 1),
    ] {
        fs::write(&path, &bytes).unwrap();
        invalid(
            append_floor(&path, &full),
            "timeline archive prefix missing before append",
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), bytes);
    }
    fs::write(&path, &source).unwrap();
    assert_eq!(store.read_range("a", 1, 4).await.unwrap().len(), 4);
}

#[tokio::test]
async fn short_hot_pages_cannot_forge_a_complete_sparse_archive_overlap() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.jsonl");
    let store = TimelineStore::new(dir.path());
    let text = |seqs: &[u64]| seqs.iter().copied().map(row).collect::<String>();
    let original = text(&[2, 4, 6, 7]);
    fs::write(&path, &original).unwrap();
    let report = store.compact_archive("a", 6).await.unwrap();
    assert_eq!((report.rows, report.first_seq, report.last_seq), (3, 2, 6));
    let manifest = fs::read(path.with_extension("archive.json")).unwrap();
    let cold = fs::read(&report.archive_path).unwrap();
    let frontier = "invalid timeline tail frontier";
    let overlap = "incomplete timeline tail overlap";
    let cases: &[(&[u64], &str)] = &[
        (&[], frontier),
        (&[2, 4], frontier),
        (&[2, 4, MAX_SEQ + 1], frontier),
        (&[2, 6, 6], frontier),
        (&[2, 7, 6], frontier),
        (&[2, 4, 7], overlap), // did not reach the seal
        (&[6], overlap),       // too few source bytes
        (&[1, 4, 6], overlap), // starts before the sealed prefix
        (&[2, 3, 4, 6], overlap),
        (&[3, 4, 6], overlap), // short page must reach the first row
        (&[2, 6, 7], overlap), // a missing middle row despite matching ends
    ];
    for &(seqs, reason) in cases {
        let changed = text(seqs);
        fs::write(&path, &changed).unwrap();
        invalid(store.tail("a", 8).await, reason);
        assert_eq!(fs::read(&path).unwrap(), changed.as_bytes());
        assert_eq!(
            fs::read(path.with_extension("archive.json")).unwrap(),
            manifest
        );
        assert_eq!(fs::read(&report.archive_path).unwrap(), cold);
    }
    fs::write(&path, &original).unwrap();
    let reopened = TimelineStore::new(dir.path());
    for (limit, expected) in [(2, &[6, 7][..]), (8, &[2, 4, 6, 7][..])] {
        let page = reopened.tail("a", limit).await.unwrap();
        assert_eq!(
            page.rows.iter().map(|r| r.seq).collect::<Vec<_>>(),
            expected
        );
        assert_eq!(page.complete_len, original.len() as u64);
    }
}

#[tokio::test]
async fn cold_queries_create_import_locks_only_for_published_archives() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.jsonl");
    let lock = path.with_extension("txn.lock");
    let source = row(1) + &row(2);
    fs::write(&path, &source).unwrap();
    let store = TimelineStore::new(dir.path());
    assert!(
        store
            .read_archive_range("a", 1, 2)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(!lock.exists());
    let report = store.compact_archive("a", 2).await.unwrap();
    drop(store);
    fs::remove_file(&lock).unwrap();
    fs::remove_file(&path).unwrap();
    let imported = TimelineStore::new(dir.path());
    invalid(
        imported.read_archive_range("a", 0, 1).await,
        "timeline range starts at one",
    );
    assert!(
        imported
            .read_archive_range("a", 1, 0)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(!lock.exists());
    let rows = imported.read_archive_range("a", 1, 2).await.unwrap();
    assert_eq!(rows.iter().map(|r| r.seq).collect::<Vec<_>>(), [1, 2]);
    assert!(lock.is_file());
    assert_eq!(imported.tail("a", 4).await.unwrap().rows, rows);
    assert!(!path.exists());
    assert_eq!(fs::read(report.archive_path).unwrap(), source.as_bytes());
}

#[tokio::test]
async fn concurrent_metadata_change_invalidates_both_formats_even_when_bytes_match() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    let store = TimelineStore::new(dir);
    for packed in [false, true] {
        let id = if packed { "packed" } else { "plain" };
        let hot = dir.join(format!("{id}.jsonl"));
        fs::write(&hot, row(1) + &row(2) + &row(3)).unwrap();
        let report = if packed {
            store.compact_compressed_archive(id, 2).await.unwrap()
        } else {
            store.compact_archive(id, 2).await.unwrap()
        };
        let cold = File::open(&report.archive_path).unwrap();
        let original = fs::read(&report.archive_path).unwrap();
        let mut ids = vec![];
        let result = verify(&report, &cold, |record, _| {
            ids.push(record.seq);
            if record.seq == 1 {
                cold.set_modified(std::time::UNIX_EPOCH)?;
            }
            Ok(())
        });
        invalid(
            result,
            if packed {
                "invalid compressed timeline block"
            } else {
                "timeline archive digest or bounds mismatch"
            },
        );
        assert_eq!(ids, [1, 2]);
        assert_eq!(fs::read(&report.archive_path).unwrap(), original);
        assert_eq!(
            TimelineStore::new(dir)
                .read_archive_range(id, 1, 3)
                .await
                .unwrap()
                .iter()
                .map(|r| r.seq)
                .collect::<Vec<_>>(),
            [1, 2]
        );
    }
}

#[tokio::test]
async fn empty_archive_without_hot_history_cannot_witness_a_previous_seal() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    let hot = dir.join("a.jsonl");
    fs::write(&hot, row(2)).unwrap();
    let store = TimelineStore::new(dir);
    let empty = store.compact_archive("a", 1).await.unwrap();
    assert_eq!(empty.rows, 0);
    let root = TimelineArchiveChain::new(vec![empty.clone()], 0).unwrap();
    assert_eq!(
        verify_overlap(&root, None, |_| panic!("unexpected row"))
            .unwrap()
            .bytes,
        0
    );
    let previous = TimelineArchiveChain::new(vec![empty], 2).unwrap();
    invalid(
        verify_overlap(&previous, None, |_| panic!("unexpected row")),
        "missing history below prior seal",
    );
    let source = File::open(&hot).unwrap();
    assert_eq!(
        verify_overlap(&previous, Some(&source), |_| panic!("unexpected row"))
            .unwrap()
            .bytes,
        0
    );
    assert_eq!(fs::read_to_string(&hot).unwrap(), row(2));
}

#[tokio::test]
async fn lock_free_archive_lookup_rejects_a_pending_unreadable_journal() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    let hot = dir.join("a.jsonl");
    fs::write(&hot, row(1)).unwrap();
    let journal = hot.with_extension("trim.wal");
    fs::write(&journal, b"{").unwrap();
    let store = TimelineStore::new(dir);
    assert!(matches!(
        store.read_archive_range("a", 1, 1).await,
        Err(StorageError::Invalid(_))
    ));
    assert_eq!(fs::read(&journal).unwrap(), b"{");
    assert_eq!(fs::read_to_string(&hot).unwrap(), row(1));
    for error in [
        trim::pending(&hot.join("bad")).unwrap_err(),
        open_optional_regular(&hot.join("bad")).unwrap_err(),
        TimelineStore::new(&hot)
            .cleanup_archives(Default::default())
            .await
            .unwrap_err(),
    ] {
        assert!(
            matches!(error, StorageError::Io(e) if e.kind()==std::io::ErrorKind::NotADirectory)
        );
    }
}
