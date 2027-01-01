use super::*;

fn line(seq: u64) -> String {
    format!("{{\"seq\":{seq},\"timestamp\":\"t\",\"item\":null}}\n")
}

#[test]
fn damaged_sidecar_rebuilds_without_touching_history() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.jsonl");
    let history: String = (1..=130).map(line).collect();
    fs::write(&path, &history).unwrap();
    let source = File::open(&path).unwrap();
    let sidecar = index_path(&path);
    let (index, initial) = ensure(&path, &source).unwrap();
    assert_eq!((initial.indexed_rows, initial.batches), (130, 2));
    let intact = fs::read(&sidecar).unwrap();
    let check = || {
        let (after, stats) = ensure(&path, &source).unwrap();
        assert_eq!(stats, initial);
        assert!(stats.rebuilt);
        assert_eq!(fs::read(&sidecar).unwrap(), intact);
        assert_eq!(fs::read(&path).unwrap(), history.as_bytes());
        assert_eq!(
            read_range(&source, &after, 128, 4)
                .unwrap()
                .iter()
                .map(|r| r.seq)
                .collect::<Vec<_>>(),
            [128, 129, 130]
        );
        assert!(!ensure(&path, &source).unwrap().1.rebuilt);
    };
    for offset in [0, 8, HEADER_BYTES - 8, HEADER_BYTES - 1, HEADER_BYTES + 2] {
        let mut bad = intact.clone();
        bad[offset] ^= 1;
        fs::write(&sidecar, bad).unwrap();
        check();
    }
    File::create(&sidecar)
        .unwrap()
        .set_len(MAX_INDEX_BYTES + 1)
        .unwrap();
    check();
    let mutations: [fn(&mut [IndexBatch]); 10] = [
        |b| b[1].start_offset += 1,
        |b| b[1].end_offset += 1,
        |b| b[0].rows = 0,
        |b| b[1].rows = BATCH_ROWS + 1,
        |b| b[0].end_offset = 0,
        |b| b[1].first_seq = 128,
        |b| b[0].first_seq = 0,
        |b| b[1].first_seq = 131,
        |b| b[1].last_seq = 1 << 53,
        |b| b[1].end_offset -= 1,
    ];
    for change in mutations {
        let mut bad = index.clone();
        change(&mut bad.batches);
        fs::write(&sidecar, encode_index(&bad)).unwrap();
        check();
    }
    // A plausible but incorrect record must not suppress a matching row.
    let mut stale = index.clone();
    stale.batches[1].first_seq = 130;
    fs::write(&sidecar, encode_index(&stale)).unwrap();
    let (loaded, stats) = ensure(&path, &source).unwrap();
    assert!(!stats.rebuilt);
    assert_eq!(read_range(&source, &loaded, 129, 1).unwrap()[0].seq, 129);
    assert!(read_range(&source, &loaded, 129, 0).unwrap().is_empty());
}

#[test]
fn validate_offsets_order_and_append_preconditions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.jsonl");
    let good = line(1) + &line(2);
    fs::write(&path, &good).unwrap();
    let source = File::open(&path).unwrap();
    let (index, _) = ensure(&path, &source).unwrap();
    let batch = &index.batches[0];
    assert!(validate_batch(&source, batch, None).unwrap());
    assert!(!validate_batch(&source, batch, Some(1)).unwrap());
    let mutations: [fn(&mut IndexBatch); 8] = [
        |b| b.rows = 0,
        |b| b.rows = BATCH_ROWS + 1,
        |b| b.start_offset = b.end_offset,
        |b| b.end_offset += 1,
        |b| b.end_offset -= 1,
        |b| b.rows += 1,
        |b| b.first_seq += 1,
        |b| b.last_seq += 1,
    ];
    for change in mutations {
        let mut bad = batch.clone();
        change(&mut bad);
        assert!(!validate_batch(&source, &bad, None).unwrap(), "{bad:?}");
    }
    let len = index.indexed_len();
    let append = |i: &TimelineIndex, n| {
        let mut candidate = i.clone();
        update_known_append(&path, &source, &mut candidate, n)?;
        Ok::<_, StorageError>(candidate)
    };
    assert_eq!(append(&index, len).unwrap().rows(), 2);
    let before = fs::read(index_path(&path)).unwrap();
    let rejected = |i: &TimelineIndex, n| {
        assert!(matches!(
            append(i, n),
            Err(StorageError::Invalid(
                "timeline index no longer matches known append source"
            ))
        ));
        assert_eq!(fs::read(index_path(&path)).unwrap(), before);
    };
    let mut wrong = index.clone();
    wrong.ino ^= 1;
    rejected(&wrong, len);
    rejected(&index, len - 1);
    let mut short = index.clone();
    short.batches.clear();
    rejected(&short, len);
    fs::write(&path, line(1)).unwrap();
    rejected(&index, len);
    fs::write(&path, line(1) + &line(1)).unwrap();
    assert!(!validate_batch(&source, batch, None).unwrap());
    assert!(matches!(
        scan_batches(&source, 0),
        Err(StorageError::Invalid(
            "timeline index sequence is not increasing"
        ))
    ));
    for n in [0, 1 << 53] {
        fs::write(&path, line(n)).unwrap();
        assert!(matches!(
            scan_batches(&source, 0),
            Err(StorageError::Invalid("timeline index has invalid sequence"))
        ));
    }
    for partial in [good.trim_end().to_owned(), "x".repeat(MAX_ROW + 1) + "\n"] {
        fs::write(&path, partial).unwrap();
        assert!(matches!(
            scan_batches(&source, 0),
            Err(StorageError::Invalid(
                "timeline index source has partial row"
            ))
        ));
    }
    assert_eq!(fs::read(index_path(&path)).unwrap(), before);
}

#[tokio::test]
async fn archived_prefix_cannot_hide_a_hot_row_in_a_stale_preceding_batch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.jsonl");
    let source: String = (1..=130).map(line).collect();
    fs::write(&path, &source).unwrap();
    let store = crate::TimelineStore::new(dir.path());
    store.compact_archive("a", 127).await.unwrap();
    let manifest = fs::read(path.with_extension("archive.json")).unwrap();
    let mut index = rebuild(&path, &File::open(&path).unwrap()).unwrap();
    assert_eq!(index.batches[0].last_seq, 128);
    assert_eq!(index.batches[1].first_seq, 129);
    // Keep the current source stamp and byte offsets. Only the preceding
    // record incorrectly reports a gap, with a valid record checksum.
    index.batches[0].last_seq = 127;
    index.batches[0].rows = 127;
    let stale = encode_index(&index);
    fs::write(index_path(&path), &stale).unwrap();
    for _ in 0..2 {
        let reopened = crate::TimelineStore::new(dir.path());
        let mut scan = Vec::new();
        reopened
            .snapshot("a")
            .await
            .unwrap()
            .scan(|row| {
                scan.push(row.clone());
                Ok(())
            })
            .unwrap();
        assert_eq!(
            scan.iter().map(|r| r.seq).collect::<Vec<_>>(),
            (1..=130).collect::<Vec<_>>()
        );
        assert_eq!(
            reopened.read_range("a", 127, 3).await.unwrap(),
            scan[126..129]
        );
        assert_eq!(
            reopened.read_range("a", 128, 1).await.unwrap(),
            scan[127..128]
        );
        assert_eq!(reopened.read_range("a", 1, 131).await.unwrap(), scan);
        assert_eq!(fs::read(index_path(&path)).unwrap(), stale);
        assert_eq!(fs::read(&path).unwrap(), source.as_bytes());
        assert_eq!(
            fs::read(path.with_extension("archive.json")).unwrap(),
            manifest
        );
    }
}

#[test]
fn real_gaps_before_between_and_after_batches_do_not_consume_the_page_limit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.jsonl");
    let source: String = (2..=129).chain(132..=133).map(line).collect();
    fs::write(&path, &source).unwrap();
    let file = File::open(&path).unwrap();
    let index = rebuild(&path, &file).unwrap();
    let page = |start| {
        read_range(&file, &index, start, 2)
            .unwrap()
            .into_iter()
            .map(|r| r.seq)
            .collect::<Vec<_>>()
    };
    assert_eq!(page(1), [2, 3]);
    assert_eq!(page(129), [129, 132]);
    for start in 130..=132 {
        assert_eq!(page(start), [132, 133]);
    }
    assert!(page(134).is_empty());
    assert_eq!(fs::read(&path).unwrap(), source.as_bytes());
}

#[test]
fn dirty_full_batch_needs_only_the_incomplete_index_record_removed() {
    let dir = tempfile::tempdir().unwrap();
    let hot = dir.path().join("a.jsonl");
    let raw: String = (1..=u64::from(BATCH_ROWS)).map(line).collect();
    fs::write(&hot, &raw).unwrap();
    let file = File::open(&hot).unwrap();
    let side = index_path(&hot);
    let (before, stats) = ensure(&hot, &file).unwrap();
    assert!(stats.rebuilt);
    let original = fs::read(&side).unwrap();
    OpenOptions::new()
        .append(true)
        .open(&side)
        .unwrap()
        .write_all(&[1, 2, 3])
        .unwrap();
    let (after, stats) = ensure(&hot, &file).unwrap();
    assert!(!stats.rebuilt);
    assert_eq!(after.indexed_len(), before.indexed_len());
    assert_eq!(fs::read(&side).unwrap(), original);
    assert_eq!(
        read_range(&file, &after, u64::from(BATCH_ROWS), 2).unwrap()[0].seq,
        u64::from(BATCH_ROWS)
    );
    fs::remove_file(&side).unwrap();
    std::os::unix::fs::symlink(&side, &side).unwrap();
    assert!(
        matches!(ensure(&hot,&file),Err(StorageError::Io(e)) if e.raw_os_error()==Some(libc::ELOOP))
    );
    assert!(side.is_symlink());
    assert_eq!(fs::read_to_string(&hot).unwrap(), raw);
}

#[cfg(target_os = "linux")]
#[test]
fn fifo_cannot_act_as_a_regular_index_or_timeline() {
    use std::{ffi::CString, os::unix::ffi::OsStrExt};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.jsonl");
    let name = CString::new(path.as_os_str().as_bytes()).unwrap();
    // Both opens request read/write, which never waits for another endpoint on Linux.
    assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
    assert!(matches!(
        private_index(&path),
        Err(StorageError::Invalid(
            "timeline index is not a regular file"
        ))
    ));
    assert!(matches!(
        crate::timeline::recover_history(&path),
        Err(StorageError::Invalid(
            "timeline history is not a regular file"
        ))
    ));
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn short_headers_rebuild_but_an_inaccessible_sidecar_must_not_be_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.jsonl");
    let original = line(1) + &line(2);
    fs::write(&path, &original).unwrap();
    let file = File::open(&path).unwrap();
    let side = index_path(&path);
    let (_, expected) = ensure(&path, &file).unwrap();
    let full = fs::read(&side).unwrap();
    for n in [0, MAGIC.len(), HEADER_BYTES - 1] {
        fs::write(&side, &full[..n]).unwrap();
        let (restored, stats) = ensure(&path, &file).unwrap();
        assert_eq!(stats, expected);
        assert!(stats.rebuilt);
        assert_eq!(read_range(&file, &restored, 2, 1).unwrap()[0].seq, 2);
        assert_eq!(fs::read(&side).unwrap(), full);
    }
    let saved = dir.path().join("saved");
    fs::rename(&side, &saved).unwrap();
    std::os::unix::fs::symlink(&side, &side).unwrap();
    assert!(
        matches!(ensure(&path,&file),Err(StorageError::Io(e)) if e.raw_os_error()==Some(libc::ELOOP))
    );
    assert_eq!(fs::read_link(&side).unwrap(), side);
    fs::rename(&saved, &side).unwrap();
    assert!(!ensure(&path, &file).unwrap().1.rebuilt);
    assert_eq!(fs::read_to_string(&path).unwrap(), original);
}
