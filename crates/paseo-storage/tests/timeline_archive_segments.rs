//! v3 generation boundaries, sealed frontier and fixed-FD replay. All fixtures
//! are on real, private temporary filesystems, never the running daemon.
use paseo_storage::{TimelineEntry, TimelineRewindCut, TimelineRow, TimelineStore};
use serde_json::{Value, json};
use std::{fs, io::Write, path::Path};

const ID: &str = "archive.segments";
fn entry(n: u64) -> TimelineEntry {
    let turn = if n == 131 { 130 } else { n };
    serde_json::from_value(json!({"timestamp":"offline", "provider":"claude", "turnId":format!("t{turn}"),
        "item":{"type":"user_message", "text":format!("row-{n}"),"messageId":format!("m{n}"),"clientMessageId":format!("m{n}")}})).unwrap()
}
fn fixture() -> (
    tempfile::TempDir,
    TimelineStore,
    std::path::PathBuf,
    Vec<u8>,
) {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join(format!("{ID}.jsonl"));
    let mut data = Vec::new();
    for seq in 1..=300 {
        let row = TimelineRow {
            seq,
            entry: entry(seq),
        };
        serde_json::to_writer(&mut data, &row).unwrap();
        data.push(b'\n');
    }
    fs::write(&path, &data).unwrap();
    let store = TimelineStore::new(home.path());
    (home, store, path, data)
}
fn seqs(rows: Vec<TimelineRow>) -> Vec<u64> {
    rows.into_iter().map(|row| row.seq).collect()
}
fn evidence(dir: &Path) -> std::collections::BTreeMap<std::ffi::OsString, Vec<u8>> {
    fs::read_dir(dir)
        .unwrap()
        .map(|file| {
            let file = file.unwrap();
            (file.file_name(), fs::read(file.path()).unwrap())
        })
        .collect()
}

#[tokio::test]
async fn archive_v3_ordered_root_rejects_removed_middle_before_repair() {
    let (home, store, path, _) = fixture();
    assert!(store.extend_archive(ID, 130).await.is_err());
    let base = store.compact_archive(ID, 130).await.unwrap();
    let next = store.extend_archive(ID, 260).await.unwrap();
    assert_eq!(next.segments[0], base);
    let chain = store.extend_archive(ID, 290).await.unwrap();
    assert_eq!(
        (chain.version, chain.rows, chain.sealed_high_seq),
        (3, 290, 290)
    );
    assert_eq!(store.extend_archive(ID, 290).await.unwrap(), chain);
    let manifest = path.with_extension("archive.json");
    let root = fs::read(&manifest).unwrap();
    assert!(root.len() <= 4096);
    let value: Value = serde_json::from_slice(&root).unwrap();
    assert_eq!(value["segments"].as_array().unwrap().len(), 3);
    assert_eq!(seqs(store.read_range(ID, 1, 1).await.unwrap()), [1]);
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"{\"seq\":301")
        .unwrap();
    for mutation in 0..5 {
        let mut bad = value.clone();
        match mutation {
            0 => {
                bad["segments"].as_array_mut().unwrap().remove(1);
            }
            1 => bad["segments"].as_array_mut().unwrap().swap(0, 1),
            2 => bad["agent_id"] = json!("other"),
            3 => bad["sealed_high_seq"] = json!(300),
            _ => bad["segments"][2]["sha256"] = json!("../foreign"),
        }
        fs::write(&manifest, serde_json::to_vec(&bad).unwrap()).unwrap();
        let before = evidence(home.path());
        assert!(store.read_archive_range(ID, 1, 1).await.is_err());
        assert!(store.read_range(ID, 1, 1).await.is_err());
        assert!(store.extend_archive(ID, 300).await.is_err());
        assert!(store.append(ID, entry(301)).await.is_err());
        assert_eq!(evidence(home.path()), before);
    }
    fs::write(&manifest, root).unwrap();
    // A full page in A cannot hide damage in later descriptors or hot overlap.
    let last = &chain.segments[2].archive_path;
    let bytes = fs::read(last).unwrap();
    let mut bad = bytes.clone();
    bad[25] ^= 1;
    fs::write(last, bad).unwrap();
    assert!(store.read_archive_range(ID, 1, 1).await.is_err());
    fs::write(last, bytes).unwrap();
    fs::remove_file(&chain.segments[1].archive_path).unwrap();
    let before = evidence(home.path());
    assert!(store.read_range(ID, 1, 1).await.is_err());
    assert!(store.snapshot(ID).await.is_err());
    assert!(store.compact_archive(ID, 300).await.is_err());
    assert_eq!(evidence(home.path()), before);
}

#[tokio::test]
async fn archive_v3_ranges_tail_snapshots_three_hot_shapes_and_overlap() {
    let (_home, store, path, all) = fixture();
    let base = store.compact_archive(ID, 130).await.unwrap();
    let chain = store.extend_archive(ID, 260).await.unwrap();
    assert_eq!(seqs(store.read_range(ID, 1, 1).await.unwrap()), [1]);
    let mut changed = all.clone();
    let n = changed.windows(7).position(|w| w == b"row-259").unwrap();
    changed[n] = b'X';
    fs::write(&path, changed).unwrap();
    assert!(store.read_range(ID, 1, 1).await.is_err());
    // A suffix after A, but overlapping B, is never an independent suffix.
    fs::write(&path, &all[base.bytes as usize..]).unwrap();
    assert!(store.read_range(ID, 1, 1).await.is_err());
    assert!(store.snapshot(ID).await.is_err());
    for (source, head) in [
        (Some(&all[..]), 300),
        (Some(&all[chain.bytes as usize..]), 300),
        (None, 260),
    ] {
        if let Some(bytes) = source {
            fs::write(&path, bytes).unwrap();
        } else {
            fs::remove_file(&path).unwrap();
        }
        let snapshot = store.snapshot(ID).await.unwrap();
        assert_eq!(snapshot.complete_len, source.map_or(0, |b| b.len() as u64));
        assert_eq!(snapshot.replay("claude".into()).unwrap().head(), head);
        for (start, limit) in [(128, 5), (129, 150), (258, 20), (261, 50), (1, usize::MAX)] {
            let want = (start..=head).take(limit).collect::<Vec<_>>();
            assert_eq!(
                seqs(store.read_range(ID, start, limit).await.unwrap()),
                want
            );
            let archive = (start..=260).take(limit).collect::<Vec<_>>();
            assert_eq!(
                seqs(store.read_archive_range(ID, start, limit).await.unwrap()),
                archive
            );
        }
        for limit in [1, 41, 131, 175, usize::MAX] {
            let page = store.tail(ID, limit).await.unwrap();
            assert_eq!(page.complete_len, snapshot.complete_len);
            assert_eq!(
                seqs(page.rows),
                (head.saturating_sub(limit as u64) + 1..=head).collect::<Vec<_>>()
            );
        }
    }
}

#[tokio::test]
async fn archive_v3_independent_index_fallback_counts_reads_and_pinned_b_rehashes() {
    let (_home, store, hot, _) = fixture();
    let a = store.compact_archive(ID, 130).await.unwrap();
    let chain = store.extend_archive(ID, 260).await.unwrap();
    let b = &chain.segments[1];
    let a_index = a
        .archive_path
        .with_file_name(format!("{ID}.archive-{}.cidx", a.index_sha256.unwrap()));
    let b_index = b.archive_path.with_file_name(format!(
        "{ID}.archive-{}.cidx",
        b.index_sha256.as_ref().unwrap()
    ));
    let b_source = fs::read(&b.archive_path).unwrap();
    let last_batch = b_source
        .split_inclusive(|b| *b == b'\n')
        .skip(128)
        .map(<[u8]>::len)
        .sum::<usize>() as u64;
    fs::remove_file(hot).unwrap();
    let pinned = store.snapshot(ID).await.unwrap();
    let tail = store.tail(ID, 1).await.unwrap();
    assert_eq!(tail.bytes_read, last_batch);
    assert_eq!(seqs(tail.rows), [260]);
    // A isn't selected, but without its index the generation still needs proof.
    fs::remove_file(a_index).unwrap();
    assert_eq!(
        store.tail(ID, 1).await.unwrap().bytes_read,
        a.bytes + last_batch
    );
    fs::write(&b_index, b"broken").unwrap();
    let fallback = store.tail(ID, 131).await.unwrap();
    assert_eq!(fallback.bytes_read, chain.bytes);
    assert_eq!(seqs(fallback.rows), (130..=260).collect::<Vec<_>>());
    assert_eq!(fs::read(&b_index).unwrap(), b"broken");
    let mut modified = b_source;
    let byte = modified.windows(7).position(|w| w == b"row-259").unwrap();
    modified[byte] = b'X';
    fs::write(&b.archive_path, modified).unwrap();
    assert!(pinned.scan(|_| Ok(())).is_err());
    assert!(store.read_archive_range(ID, 1, 1).await.is_err());
}

#[tokio::test]
async fn archive_v3_rewind_hole_spans_segments() {
    rewind_hole(false).await;
}

#[tokio::test]
async fn archive_v4_rewind_hole_spans_segments() {
    rewind_hole(true).await;
}

async fn rewind_hole(packed: bool) {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    store.append(ID, entry(1)).await.unwrap();
    if packed {
        store.compact_compressed_archive(ID, 1).await.unwrap();
    } else {
        store.compact_archive(ID, 1).await.unwrap();
    }
    store.begin_rewind(ID, "cut", "m1").await.unwrap();
    store
        .record_rewind_cut(ID, "cut", TimelineRewindCut::AtTarget {})
        .await
        .unwrap();
    let event = store.complete_rewind(ID, "cut").await.unwrap().unwrap();
    assert_eq!((event.seq, event.applied_after_seq), (2, 1));
    for n in 3..=5 {
        assert_eq!(store.append(ID, entry(n)).await.unwrap().seq, n);
    }
    let chain = store.extend_archive(ID, 4).await.unwrap();
    assert_eq!((chain.rows, chain.segments[1].first_seq), (3, 3));
    assert_eq!(seqs(store.read_range(ID, 2, 3).await.unwrap()), [3, 4, 5]);
    assert_eq!(
        store
            .snapshot(ID)
            .await
            .unwrap()
            .replay("claude".into())
            .unwrap()
            .head(),
        5
    );
    fs::remove_file(home.path().join(format!("{ID}.jsonl"))).unwrap();
    assert_eq!(seqs(store.tail(ID, 3).await.unwrap().rows), [1, 3, 4]);
    assert_eq!(
        store
            .snapshot(ID)
            .await
            .unwrap()
            .replay("claude".into())
            .unwrap()
            .head(),
        4
    );
}

#[tokio::test]
async fn archive_v3_pinned_clones_cross_prompt_batch_after_swap_and_unlink() {
    let (_home, store, path, all) = fixture();
    assert!(
        store
            .confirm_submitted_prompt(ID, "t130", "native", 300)
            .await
            .unwrap()
    );
    store.compact_archive(ID, 130).await.unwrap();
    let chain = store.extend_archive(ID, 260).await.unwrap();
    let first = store.snapshot(ID).await.unwrap();
    let second = first.clone();
    let publisher = TimelineStore::new(path.parent().unwrap());
    publisher.compact_archive(ID, 300).await.unwrap();
    for segment in chain.segments {
        fs::remove_file(segment.archive_path).unwrap();
    }
    let replacement = path.with_extension("replacement");
    fs::write(&replacement, &all[..500]).unwrap();
    fs::rename(replacement, &path).unwrap();
    let readers = [first, second].map(|snapshot| {
        std::thread::spawn(move || {
            let mut seen = Vec::new();
            snapshot
                .scan(|row| {
                    if matches!(row.seq, 130 | 131) {
                        assert_eq!(row.entry.extra["providerPromptBatchStartSeq"], 130);
                        assert_eq!(row.entry.extra["providerMessageId"], "native");
                    }
                    seen.push(row.seq);
                    Ok(())
                })
                .unwrap();
            assert_eq!(seen, (1..=300).collect::<Vec<_>>());
            snapshot.replay("claude".into()).unwrap().head()
        })
    });
    for reader in readers {
        assert_eq!(reader.join().unwrap(), 300);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn archive_v3_pressure_with_independent_appends_and_readers() {
    let (home, publisher, hot, original) = fixture();
    let reader = TimelineStore::new(home.path());
    let writer = TimelineStore::new(home.path()).writer(ID).unwrap();
    publisher.compact_archive(ID, 15).await.unwrap();
    let expected = (1..=320)
        .map(|seq| TimelineRow {
            seq,
            entry: entry(seq),
        })
        .collect::<Vec<_>>();
    let publish = async {
        for round in 2..=20 {
            let chain = publisher.extend_archive(ID, round * 15).await.unwrap();
            assert_eq!(chain.rows, round * 15);
            assert!(chain.segments.len() <= 8);
        }
    };
    let append = async {
        for n in 301..=320 {
            writer
                .append_batch_if_head(vec![entry(n)], n - 1)
                .await
                .unwrap();
        }
    };
    let read = async {
        for _ in 0..20 {
            let cold = reader.read_archive_range(ID, 1, 320).await.unwrap();
            assert!((15..=300).contains(&cold.len()) && cold.len() % 15 == 0);
            assert_eq!(cold, expected[..cold.len()]);
            let mixed = reader.read_range(ID, 1, 320).await.unwrap();
            assert!((300..=320).contains(&mixed.len()));
            assert_eq!(mixed, expected[..mixed.len()]);
        }
    };
    tokio::join!(publish, append, read);
    assert!(fs::read(hot).unwrap().starts_with(&original));
    let reopened = TimelineStore::new(home.path());
    assert_eq!(
        reopened.read_archive_range(ID, 1, 320).await.unwrap(),
        expected[..300]
    );
    assert_eq!(reopened.read_range(ID, 1, 320).await.unwrap(), expected);
}

#[tokio::test]
async fn archive_v3_shorter_seal_keeps_physical_debt_before_any_repair() {
    shorter_seal(false).await;
}

#[tokio::test]
async fn archive_v4_shorter_seal_keeps_physical_debt_before_any_repair() {
    shorter_seal(true).await;
}

async fn shorter_seal(packed: bool) {
    let (home, store, path, all) = fixture();
    store.compact_archive(ID, 260).await.unwrap();
    let reduced = if packed {
        store.compact_compressed_archive(ID, 130).await.unwrap()
    } else {
        store.compact_archive(ID, 130).await.unwrap()
    };
    assert_eq!(reduced.last_seq, 130);
    let root: Value =
        serde_json::from_slice(&fs::read(path.with_extension("archive.json")).unwrap()).unwrap();
    assert_eq!(root["sealed_high_seq"], 260);
    assert_eq!(
        seqs(store.read_archive_range(ID, 129, 10).await.unwrap()),
        [129, 130]
    );
    let cut: Vec<u8> = all
        .split_inclusive(|b| *b == b'\n')
        .take(200)
        .flatten()
        .copied()
        .collect();
    let writer = store.writer(ID).unwrap();
    for damage in [
        &b""[..],
        b"{\"seq\":201",
        b"bad\n",
        b"{\"seq\":261,\"timestamp\":\"skip\",\"item\":null}\n",
    ] {
        fs::write(&path, [cut.as_slice(), damage].concat()).unwrap();
        let before = evidence(home.path());
        assert!(store.append(ID, entry(201)).await.is_err());
        assert!(store.append_if_head(ID, entry(201), 200).await.is_err());
        assert!(
            writer
                .append_batch_if_head(vec![entry(201)], 200)
                .await
                .is_err()
        );
        assert!(store.snapshot(ID).await.is_err());
        assert!(store.index_stats(ID).await.is_err());
        assert!(store.read_range(ID, 131, 1).await.is_err());
        assert!(store.control(ID).await.is_err());
        assert!(store.compact_archive(ID, 100).await.is_err());
        assert!(store.compact_compressed_archive(ID, 100).await.is_err());
        assert!(store.extend_archive(ID, 200).await.is_err());
        assert_eq!(evidence(home.path()), before);
    }
    fs::write(&path, all).unwrap();
    assert_eq!(
        store.append_if_head(ID, entry(301), 300).await.unwrap().seq,
        301
    );
}
