use super::*;
use std::fs;

#[tokio::test]
async fn rehashed_cold_offsets_must_still_be_monotone_and_fit_the_sealed_source() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    let store = crate::TimelineStore::new(dir);
    let rows: String = (1..=130)
        .map(|i| format!("{{\"seq\":{i},\"timestamp\":\"t\",\"item\":null}}\n"))
        .collect();
    let hot_path = dir.join("a.jsonl");
    fs::write(&hot_path, &rows).unwrap();
    let report = store.compact_archive("a", 130).await.unwrap();
    let cold = File::open(&report.archive_path).unwrap();
    let hot = File::open(&hot_path).unwrap();
    let original = path(&report, report.index_sha256.as_ref().unwrap());
    let bytes = fs::read(&original).unwrap();
    assert_eq!(bytes.len(), HEADER + 2 * RECORD);
    let cache = ArchiveCache::default();
    assert!(cache.load(&report, &cold).is_some());
    let orphan =
        |p: &std::path::Path, hash: &str| valid_orphan(&File::open(p).unwrap(), hash).unwrap();
    assert!(orphan(&original, report.index_sha256.as_ref().unwrap()));
    assert!(!orphan(&original, &"0".repeat(64)));
    let check = |bad: Vec<u8>, also_invalid_orphan: bool| {
        let hash = format!("{:x}", Sha256::digest(&bad));
        let candidate = path(&report, &hash);
        assert_ne!(candidate, original);
        fs::write(&candidate, &bad).unwrap();
        let mut changed = report.clone();
        changed.index_sha256 = Some(hash.clone());
        assert!(cache.load(&changed, &cold).is_none());
        if also_invalid_orphan {
            assert!(!orphan(&candidate, &hash));
        }
        assert_eq!(fs::read(candidate).unwrap(), bad);
    };
    check(bytes[..bytes.len() - 1].to_vec(), true);
    let mut trailing = bytes.clone();
    trailing.push(0);
    check(trailing, true);
    for (offset, value, orphan_invalid) in [
        (0, 0, true),
        (8, 0, false),
        (HEADER, 127, true),
        (HEADER, 131, false),
        (HEADER, 1 << 53, true),
        (HEADER + 8, 127, true),
        (HEADER + 8, report.bytes + 1, false),
        (HEADER + RECORD, 129, false),
        (HEADER + RECORD + 8, 1, true),
        (HEADER + RECORD + 8, report.bytes - 1, false),
    ] {
        let mut bad = bytes.clone();
        bad[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
        check(bad, orphan_invalid);
    }
    for count in [BATCH, MAX_ROWS + 1] {
        let mut changed = report.clone();
        changed.rows = count;
        assert!(cache.load(&changed, &cold).is_none());
    }
    let mut changed = report.clone();
    changed.bytes += 1;
    assert!(cache.load(&changed, &cold).is_none());
    let republish = || {
        let mut builder = Builder::default();
        for (i, line) in rows.as_bytes().split_inclusive(|b| *b == b'\n').enumerate() {
            builder.push(i as u64 + 1, line);
        }
        let mut next = report.clone();
        builder.publish(dir, &mut next, &cold, &hot)?;
        assert_eq!(next, report);
        Ok::<_, StorageError>(())
    };
    republish().unwrap();
    let mut bad = bytes.clone();
    bad[HEADER + 16] ^= 1;
    let prior = tag(&original.metadata().unwrap());
    fs::write(&original, &bad).unwrap();
    // Equal-length writes can share one filesystem timestamp tick. Exercise
    // invalidation with an explicit version change, and independently verify
    // that a fresh reader rejects these bytes regardless of metadata.
    assert!(ArchiveCache::default().load(&report, &cold).is_none());
    File::open(&original)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();
    assert_ne!(tag(&original.metadata().unwrap()), prior);
    assert!(cache.load(&report, &cold).is_none());
    assert!(matches!(
        republish(),
        Err(StorageError::Invalid("timeline archive index collision"))
    ));
    assert_eq!(fs::read(&original).unwrap(), bad);
    fs::write(&original, &bytes).unwrap();
    assert!(cache.load(&report, &cold).is_some());
    assert_eq!(fs::read(&report.archive_path).unwrap(), rows.as_bytes());
    assert_eq!(fs::read(&hot_path).unwrap(), rows.as_bytes());
    let page = store.read_archive_range("a", 128, 4).await.unwrap();
    assert_eq!(
        page.iter().map(|r| r.seq).collect::<Vec<_>>(),
        [128, 129, 130]
    );
}

#[tokio::test]
async fn cold_window_refill_rejects_torn_or_changed_records_and_rolls_back_partial_pages() {
    let dir = tempfile::tempdir().unwrap();
    let hot = dir.path().join("a.jsonl");
    let fence = WINDOW as u64 * BATCH;
    let line = |seq| format!("{{\"seq\":{seq},\"timestamp\":\"t\",\"item\":null}}\n");
    let source: String = (1..=fence).chain(fence + 3..=fence + 4).map(line).collect();
    fs::write(&hot, &source).unwrap();
    let store = crate::TimelineStore::new(dir.path());
    let report = store.compact_archive("a", fence + 4).await.unwrap();
    assert_eq!(report.rows, fence + 2);
    let cold = File::open(&report.archive_path).unwrap();
    let sidecar = path(&report, report.index_sha256.as_ref().unwrap());
    let manifest = hot.with_extension("archive.json");
    let published = fs::read(&manifest).unwrap();
    let bytes = fs::read(&sidecar).unwrap();
    let last = HEADER + WINDOW * RECORD;
    assert_eq!(bytes.len(), last + RECORD);
    let expected = [fence, fence + 3, fence + 4];
    let seqs = |rows: &[TimelineRow]| rows.iter().map(|r| r.seq).collect::<Vec<_>>();
    assert_eq!(
        seqs(&store.read_archive_range("a", fence, 3).await.unwrap()),
        expected
    );
    assert_eq!(
        seqs(&store.read_archive_range("a", fence + 1, 2).await.unwrap()),
        expected[1..]
    );
    let cache = ArchiveCache::default();
    let chain = super::super::manifest_for(&hot).unwrap().unwrap();
    let tail = cache
        .page(
            &chain,
            None,
            Query::Tail {
                skip: fence,
                limit: 2,
            },
        )
        .unwrap();
    assert_eq!(seqs(&tail.rows), expected[1..]);
    assert_eq!(
        tail.bytes,
        (line(fence + 3).len() + line(fence + 4).len()) as u64
    );

    for fault in ["truncated", "changed", "retimestamped"] {
        let cache = ArchiveCache::default();
        let (index, file) = cache.load(&report, &cold).unwrap();
        assert_eq!(index.directory.len(), 2);
        let mut modified = bytes.clone();
        match fault {
            "truncated" => {
                modified.pop();
                fs::write(&sidecar, &modified).unwrap();
            }
            "changed" => {
                modified[last + 16] ^= 1;
                fs::write(&sidecar, &modified).unwrap();
            }
            _ => file.set_modified(std::time::UNIX_EPOCH).unwrap(),
        }
        let result = cache.window(&report, &file, &index, 1);
        if fault == "truncated" {
            assert!(
                matches!(result, Err(StorageError::Io(e)) if e.kind()==std::io::ErrorKind::UnexpectedEof)
            );
        } else {
            assert!(matches!(
                result,
                Err(StorageError::Invalid(
                    "invalid timeline archive index window"
                ))
            ));
        }
        assert_eq!(fs::read(&sidecar).unwrap(), modified);
        assert!(cache.slot("a").windows.is_empty());
        fs::write(&sidecar, &bytes).unwrap();
    }

    // Each index is monotone and content-addressed. It fails only after
    // selecting part (or even all) of the requested page from disk.
    let start = fence - BATCH;
    let all = (start..=fence)
        .chain(fence + 3..=fence + 4)
        .collect::<Vec<_>>();
    let query = Query::Range {
        start,
        limit: all.len(),
    };
    for fault in ["short-offset", "wrong-sequence", "wrong-second-digest"] {
        let mut damaged = bytes.clone();
        let first = last - RECORD;
        let selected = match fault {
            "short-offset" => {
                let offset = u64::from_le_bytes(bytes[first + 8..first + 16].try_into().unwrap());
                damaged[first + 8..first + 16].copy_from_slice(&(offset - 1).to_le_bytes());
                BATCH as usize
            }
            "wrong-sequence" => {
                damaged[first..first + 8].copy_from_slice(&(fence + 1).to_le_bytes());
                BATCH as usize + 1
            }
            _ => {
                damaged[last + 16] ^= 1;
                all.len()
            }
        };
        let hash = format!("{:x}", Sha256::digest(&damaged));
        let wrong = path(&report, &hash);
        fs::write(&wrong, &damaged).unwrap();
        let mut stale = chain.clone();
        stale.segments[0].index_sha256 = Some(hash);
        let cache = ArchiveCache::default();
        let (table, file) = cache.load(&stale.segments[0], &cold).unwrap();
        let mut partial = Page::default();
        assert!(matches!(
            table.select(
                &cache,
                &stale.segments[0],
                &cold,
                &file,
                query,
                &mut partial
            ),
            Err(StorageError::Invalid("invalid timeline archive batch"))
        ));
        assert_eq!(seqs(&partial.rows), all[..selected]);
        let page = cache.page(&stale, None, query).unwrap();
        assert_eq!(seqs(&page.rows), all);
        assert_eq!(page.bytes, partial.bytes + report.bytes);
        assert!(cache.slot("a").windows.is_empty());
        assert_eq!(fs::read(wrong).unwrap(), damaged);
    }
    assert_eq!(fs::read(&sidecar).unwrap(), bytes);
    assert_eq!(fs::read(manifest).unwrap(), published);
    assert_eq!(fs::read(hot).unwrap(), source.as_bytes());
    assert_eq!(fs::read(report.archive_path).unwrap(), source.as_bytes());
}

#[tokio::test]
async fn invalid_first_or_repeated_sequence_cannot_finish_an_indexed_page() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    let hot = dir.join("a.jsonl");
    let rows: String = (1..=130)
        .map(|seq| format!("{{\"seq\":{seq},\"timestamp\":\"t\",\"item\":null}}\n"))
        .collect();
    fs::write(&hot, &rows).unwrap();
    let store = crate::TimelineStore::new(dir);
    let report = store.compact_archive("a", 130).await.unwrap();
    let cold = File::open(&report.archive_path).unwrap();
    let cache = ArchiveCache::default();
    let (index, table) = cache.load(&report, &cold).unwrap();
    for (seq, replacement, accepted) in [(1, 2, 0), (2, 1, 1)] {
        let damaged = rows.replacen(
            &format!("\"seq\":{seq}"),
            &format!("\"seq\":{replacement}"),
            1,
        );
        let copy = dir.join("damaged");
        fs::write(&copy, damaged).unwrap();
        let mut page = Page::default();
        let result = index.select(
            &cache,
            &report,
            &File::open(copy).unwrap(),
            &table,
            Query::Range { start: 1, limit: 1 },
            &mut page,
        );
        assert!(matches!(
            result,
            Err(StorageError::Invalid("invalid timeline archive batch"))
        ));
        assert_eq!(page.rows.len(), accepted);
    }
    assert_eq!(fs::read_to_string(&report.archive_path).unwrap(), rows);
    assert_eq!(store.read_archive_range("a", 1, 1).await.unwrap()[0].seq, 1);
}

#[tokio::test]
async fn stale_packed_directory_is_not_cached_and_a_fresh_lookup_succeeds() {
    let home = tempfile::tempdir().unwrap();
    let hot = home.path().join("a.jsonl");
    fs::write(&hot, b"{\"seq\":1,\"timestamp\":\"t\",\"item\":null}\n").unwrap();
    let store = crate::TimelineStore::new(home.path());
    let report = store.compact_compressed_archive("a", 1).await.unwrap();
    let cold = File::open(&report.archive_path).unwrap();
    let prior = stamp(&cold).unwrap();
    cold.set_modified(std::time::UNIX_EPOCH).unwrap();
    let cache = ArchiveCache::default();
    assert!(matches!(
        cache.packed_directory(0, &report, &cold, prior),
        Err(StorageError::Invalid(
            "packed directory changed during lookup"
        ))
    ));
    assert!(cache.slot("a").packed.is_none());
    let first = cache
        .packed_directory(0, &report, &cold, stamp(&cold).unwrap())
        .unwrap();
    let repeat = cache
        .packed_directory(0, &report, &cold, stamp(&cold).unwrap())
        .unwrap();
    assert!(Arc::ptr_eq(&first, &repeat));
    assert_eq!((first.first_seq, first.rows), (1, 1));
}

#[tokio::test]
async fn builder_stops_at_the_exact_record_budget_without_publishing_a_partial_table() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    let source = dir.join("a.jsonl");
    let mut builder = Builder::default();
    let mut bytes = Vec::new();
    // Use short input for the bounded streaming checksum. No million-row disk fixture.
    for seq in 1..=MAX_ROWS {
        builder.push(seq, b"x\n");
    }
    assert_eq!(builder.records.len(), MAX_BATCHES * RECORD);
    builder.push(MAX_ROWS + 1, b"y\n");
    assert_eq!((builder.rows, builder.end), (MAX_ROWS, MAX_ROWS * 2));
    for seq in 1..=BATCH + 1 {
        writeln!(bytes, "{{\"seq\":{seq},\"timestamp\":\"t\",\"item\":null}}").unwrap();
    }
    fs::write(&source, &bytes).unwrap();
    let store = crate::TimelineStore::new(dir);
    let mut report = store.compact_archive("a", BATCH + 1).await.unwrap();
    let table = path(&report, report.index_sha256.as_ref().unwrap());
    let saved = fs::read(&table).unwrap();
    let original = report.clone();
    let cold = File::open(&report.archive_path).unwrap();
    let hot = File::open(&source).unwrap();
    builder.publish(dir, &mut report, &cold, &hot).unwrap();
    assert_eq!(report, original);
    assert_eq!(fs::read(table).unwrap(), saved);
    assert_eq!(fs::read(source).unwrap(), bytes);
}

#[tokio::test]
async fn colliding_cache_shards_cannot_transfer_trim_proofs_or_advance_a_detached_overlap() {
    let dir = tempfile::tempdir().unwrap();
    let store = crate::TimelineStore::new(dir.path());
    let cache = &store.archives;
    // Use this cache's randomized hasher. SHARDS+1 keys guarantee a pair.
    let mut slots = std::collections::BTreeMap::new();
    let (one, two) = (0..=SHARDS)
        .find_map(|i| {
            let id = format!("agent-{i}");
            let slot = cache.hasher.hash_one(id.as_str()) as usize % SHARDS;
            slots.insert(slot, id.clone()).map(|other| (other, id))
        })
        .unwrap();
    let path = |id: &str| dir.path().join(format!("{id}.jsonl"));
    let entry = |id: &str| {
        serde_json::from_value::<crate::TimelineEntry>(serde_json::json!({
            "timestamp":"offline","item":{"type":"user_message","text":id}
        }))
        .unwrap()
    };
    for id in [&one, &two] {
        for n in 1..=2 {
            assert_eq!(store.append(id, entry(id)).await.unwrap().seq, n);
        }
        store.compact_archive(id, 1).await.unwrap();
        store.trim_archive_prefix(id, 1).await.unwrap();
    }
    let hot = File::open(path(&one)).unwrap();
    let (chain, cut) = super::super::trim::layout(&path(&one)).unwrap();
    let chain = chain.unwrap();
    let cut = cut.unwrap();
    let archive = cache.trimmed(&path(&one), &chain, &cut, &hot).unwrap();
    // pin_trimmed read the hot prefix. Start the independent overlap check at byte zero.
    let hot = File::open(path(&one)).unwrap();
    let cold = cache
        .page(&chain, Some(&hot), Query::Range { start: 1, limit: 2 })
        .unwrap();
    assert!(cold.detached);
    assert_eq!(cold.rows.len(), 1);
    assert_eq!(cold.rows[0].entry.item["text"], one);
    let baseline = stamp(&hot).unwrap();
    assert_eq!(store.append(&one, entry(&one)).await.unwrap().seq, 3);
    let updated = stamp(&hot).unwrap();
    assert_ne!(baseline, updated);
    {
        let shard = cache.slot(&one);
        assert_eq!(shard.hot.as_ref().unwrap().version, baseline);
        assert_eq!(shard.trimmed.as_ref().unwrap().version, updated);
    }
    // A separate store writes agent two. Its before/after notification must not
    // refresh either cached proof that still belongs to agent one.
    let before = fs::metadata(path(&two)).unwrap();
    let other = crate::TimelineStore::new(dir.path());
    assert_eq!(other.append(&two, entry(&two)).await.unwrap().seq, 3);
    cache.note_append(&path(&two), &before, &fs::metadata(path(&two)).unwrap());
    {
        let shard = cache.slot(&two);
        assert_eq!(shard.hot.as_ref().unwrap().version, baseline);
        assert_eq!(shard.trimmed.as_ref().unwrap().version, updated);
    }
    for id in [&two, &one, &two] {
        let rows = store.read_range(id, 1, 4).await.unwrap();
        assert_eq!(rows.len(), 3);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(row.seq, i as u64 + 1);
            assert_eq!(&row.entry.item["text"], id);
        }
        let shard = cache.slot(id);
        let proof = shard.trimmed.as_ref().unwrap();
        assert_eq!(&proof.id, id);
        assert!(!Arc::ptr_eq(&proof.archive, &archive));
    }
    assert!(archive.sources_unchanged());
}
