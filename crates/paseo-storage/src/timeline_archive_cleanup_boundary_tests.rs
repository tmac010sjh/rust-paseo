use super::*;

fn eligible() -> ArchiveTtlPolicy {
    ArchiveTtlPolicy {
        ttl: Duration::ZERO,
        ..Default::default()
    }
}

#[tokio::test]
async fn invalid_names_and_foreign_files_cannot_authorize_new_locks() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    let absent = TimelineStore::new(dir.join("missing"));
    let empty = absent.cleanup_archives(eligible()).await.unwrap();
    assert!(empty.cycle_complete);
    assert_eq!(
        (empty.scanned, empty.errors, empty.unlinked_bytes),
        (0, 0, 0)
    );
    let digest = "a".repeat(64);
    let names = [
        "unknown.cold".to_owned(),
        format!(".archive-{digest}.cidx"),
        "a.archive-invalid.zarc".into(),
        format!("a.archive-{digest}.jsonl"),
        format!("no-root.archive-{digest}.cold"),
        format!("a.archive-{digest}.cold"),
    ];
    for name in &names {
        fs::write(dir.join(name), b"keep").unwrap();
    }
    let alias = dir.join("alias");
    fs::hard_link(dir.join(names.last().unwrap()), &alias).unwrap();
    let store = TimelineStore::new(dir);
    let report = store.cleanup_archives(eligible()).await.unwrap();
    assert!(report.cycle_complete);
    assert_eq!(
        (report.scanned, report.errors, report.unlinked_bytes),
        (names.len() + 1, 0, 0)
    );
    assert_eq!(fs::read_dir(dir).unwrap().count(), names.len() + 1);
    for name in &names {
        assert_eq!(fs::read(dir.join(name)).unwrap(), b"keep");
    }
    let mut report = ArchiveCleanupReport::default();
    for path in [dir, &alias] {
        assert!(try_lock(path, None, &mut report).unwrap().is_none());
    }
    let invalid = alias.join("nested");
    assert!(
        matches!(try_lock(&invalid,None,&mut report),Err(StorageError::Io(e)) if e.kind()==ErrorKind::NotADirectory)
    );
    assert_eq!(report.skipped_active, 0);
}

#[tokio::test]
async fn obsolete_spans_cannot_extend_beyond_the_live_chain_or_use_aliased_proof() {
    if super::super::segments_tests::run_cleanup_in_child(
        "timeline_archive::cleanup::boundary_tests::obsolete_spans_cannot_extend_beyond_the_live_chain_or_use_aliased_proof",
    ) {
        return;
    }
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    let store = TimelineStore::new(dir);
    let lines = |first: u64, last: u64| -> String {
        (first..=last)
            .map(|seq| format!("{{\"seq\":{seq},\"timestamp\":\"offline\",\"item\":null}}\n"))
            .collect()
    };
    let hot = dir.join("a.jsonl");
    fs::write(&hot, lines(1, 6)).unwrap();
    let obsolete = store.compact_archive("a", 1).await.unwrap();
    let live = store.compact_archive("a", 3).await.unwrap();
    let alias = dir.join("mutable");
    fs::hard_link(&live.archive_path, &alias).unwrap();
    let protected = store.cleanup_archives(eligible()).await.unwrap();
    assert_eq!(
        (
            protected.unlinked_bytes,
            protected.skipped_active,
            protected.errors
        ),
        (0, 0, 0)
    );
    assert_eq!(
        fs::read_to_string(&obsolete.archive_path).unwrap(),
        lines(1, 1)
    );
    fs::remove_file(alias).unwrap();
    let foreign = [String::new(), lines(1, 6), lines(4, 5)];
    let address = |bytes: &str| dir.join(format!("a.archive-{:x}.cold", Sha256::digest(bytes)));
    for data in &foreign {
        fs::write(address(data), data).unwrap();
    }
    let sweep = store.cleanup_archives(eligible()).await.unwrap();
    assert_eq!(
        (sweep.removed_segments, sweep.unlinked_bytes, sweep.errors),
        (1, obsolete.bytes, 0)
    );
    assert!(!obsolete.archive_path.exists());
    for data in &foreign {
        assert_eq!(fs::read_to_string(address(data)).unwrap(), *data);
    }
    assert_eq!(fs::read_to_string(&live.archive_path).unwrap(), lines(1, 3));
    assert_eq!(fs::read_to_string(&hot).unwrap(), lines(1, 6));
    assert_eq!(
        store
            .cleanup_archives(eligible())
            .await
            .unwrap()
            .unlinked_bytes,
        0
    );
}

#[tokio::test]
async fn correctly_named_segments_outside_the_live_extent_are_never_obsolete() {
    let home = tempfile::tempdir().unwrap();
    let directory = home.path();
    let store = TimelineStore::new(directory);
    let hot = directory.join("a.jsonl");
    let line = |seq| format!("{{\"seq\":{seq},\"timestamp\":\"t\",\"item\":null}}\n");
    let raw = line(1) + &line(2) + &line(3) + &line(4);
    fs::write(&hot, &raw).unwrap();
    let live = store.compact_archive("a", 2).await.unwrap();
    let root = TimelineArchiveChain::new(vec![live.clone()], 0).unwrap();
    let foreign = tempfile::tempdir().unwrap();
    let external = TimelineStore::new(foreign.path());
    for (packed, rows) in [(true, raw.clone()), (true, line(4)), (false, line(4))] {
        fs::write(foreign.path().join("a.jsonl"), &rows).unwrap();
        // Each candidate comes from an independently published generation.
        let published = if packed {
            external.compact_compressed_archive("a", 4).await.unwrap()
        } else {
            external.compact_archive("a", 4).await.unwrap()
        };
        let path = directory.join(published.archive_path.file_name().unwrap());
        fs::copy(&published.archive_path, &path).unwrap();
        let bytes = fs::read(&path).unwrap();
        let entry = fs::read_dir(directory)
            .unwrap()
            .map(|e| e.unwrap())
            .find(|e| e.path() == path)
            .unwrap();
        let (id, candidate) = candidate(
            entry,
            Duration::ZERO,
            SystemTime::now() + Duration::from_secs(60),
        )
        .unwrap()
        .unwrap();
        assert_eq!(id, "a");
        let file = File::open(&path).unwrap();
        assert!(
            candidate_span(directory, &id, &root, candidate, &file)
                .unwrap()
                .is_none()
        );
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert_eq!(fs::read_to_string(&hot).unwrap(), raw);
        assert_eq!(
            fs::read_to_string(&live.archive_path).unwrap(),
            line(1) + &line(2)
        );
        fs::remove_file(foreign.path().join("a.archive.json")).unwrap();
    }
}
