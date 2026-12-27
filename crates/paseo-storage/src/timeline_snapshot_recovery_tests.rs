use super::*;
use serde_json::json;
use std::fs;

fn retirement(seq: u64, after: u64) -> TimelineRetirement {
    TimelineRetirement {
        seq,
        applied_after_seq: after,
        retire_from_seq: 1,
        intent_id: "rewind".into(),
    }
}
fn reject<T>(result: Result<T>, expected: &str) {
    match result {
        Err(StorageError::Invalid(reason)) => assert_eq!(reason, expected),
        _ => panic!("expected {expected}"),
    }
}
fn line(seq: u64) -> String {
    format!(
        "{}\n",
        json!({"seq":seq,"timestamp":"t","item":{"type":"user_message","text":"x"}})
    )
}

#[test]
fn scans_require_the_pinned_head_and_every_retirement_witness() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("a.jsonl");
    let open = |text: &str| {
        fs::write(&path, text).unwrap();
        build_snapshot(
            &path,
            TimelineControl::default(),
            Some(File::open(&path).unwrap()),
            None,
        )
        .unwrap()
    };
    for (seq, after) in [(3, 1), (2, 0)] {
        for suffix in [String::new(), line(4)] {
            let mut view = open(&(line(1) + &suffix));
            view.control.retirements.push(retirement(seq, after));
            reject(
                view.scan(|_| Ok(())),
                "retirement does not witness source gap",
            );
        }
    }
    let mut view = open(&(line(1) + &line(3)));
    reject(view.scan(|_| Ok(())), "unwitnessed timeline source gap");
    view.control.retirements.push(retirement(2, 1));
    let projection = view.replay("pi".into()).unwrap();
    assert_eq!((projection.head(), projection.retirement_count()), (3, 1));
    reject(
        view.replay_page("pi".into(), "before", Some(2), 1, false, 4096),
        "timeline page requires post-cursor retirement replay",
    );
    view.head = 4;
    reject(view.scan(|_| Ok(())), "snapshot identity or head mismatch");
    let mut view = open(&line(1));
    view.head = 2;
    view.control.retirements.push(retirement(2, 1));
    reject(
        view.replay_page("pi".into(), "before", Some(2), 1, false, 4096),
        "timeline page requires post-cursor retirement replay",
    );
    view.complete_len -= 1;
    reject(view.scan(|_| Ok(())), "invalid snapshot source record");
    let mut view = open(&line(1));
    let mut invalid = line(1).into_bytes();
    invalid[0] = b'!';
    fs::write(&path, &invalid).unwrap();
    reject(view.scan(|_| Ok(())), "invalid snapshot source row");
    assert_eq!(fs::read(&path).unwrap(), invalid);
    view.file = None;
    reject(view.scan(|_| Ok(())), "retirement source frontier missing");
    let mut forged: serde_json::Value = serde_json::from_str(&line(1)).unwrap();
    forged["providerPromptBatchStartSeq"] = json!(1);
    reject(
        open(&format!("{forged}\n")).scan(|_| Ok(())),
        "batch identity must come from sidecar",
    );
}

#[test]
fn missing_source_cannot_hide_orphan_identity_sidecars() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("a.jsonl");
    for kind in ["bindings", "overlays"] {
        let mut view = build_snapshot(&path, TimelineControl::default(), None, None).unwrap();
        let ids = Arc::make_mut(&mut view.identities);
        if kind == "bindings" {
            ids.bindings=serde_json::from_value(json!({"2":{"turnId":"t","sourceFingerprint":"0".repeat(64),"providerMessageId":"p"}})).unwrap();
        } else {
            ids.overlays.insert(
                2,
                crate::timeline_identities::Overlay {
                    source_fingerprint: "0".repeat(64),
                    original_message_id: "old".into(),
                    provider_message_id: "new".into(),
                },
            );
        }
        reject(view.scan(|_| Ok(())), "retirement source frontier missing");
        fs::write(&path, line(1)).unwrap();
        view.file = Some(Arc::new(File::open(&path).unwrap()));
        view.head = 1;
        view.complete_len = line(1).len() as u64;
        reject(view.scan(|_| Ok(())), "snapshot identity or head mismatch");
    }
}

#[tokio::test]
async fn archived_snapshot_cannot_validate_a_switch_or_rewind_beyond_its_frontier() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("a.jsonl");
    fs::write(&path, line(1)).unwrap();
    TimelineStore::new(home.path())
        .compact_archive("a", 1)
        .await
        .unwrap();
    let (archive, _) = crate::timeline_archive::pin(&path).unwrap().unwrap();
    let archive = Arc::new(archive);
    let load = |control| build_snapshot(&path, control, None, Some(archive.clone()));
    let mut control = TimelineControl {
        active_segment_start_seq: 2,
        ..Default::default()
    };
    reject(
        load(control.clone()),
        "timeline control beyond archived history",
    );
    control.active_segment_start_seq = 0;
    control.rewind = Some(crate::TimelineRewindIntent {
        id: "r".into(),
        message_id: "m".into(),
        target_seq: 2,
        cut: None,
    });
    reject(load(control), "timeline control beyond archived history");
    let control = TimelineControl {
        retirements: vec![retirement(3, 2)],
        ..Default::default()
    };
    reject(load(control), "retirement source frontier missing");
    assert_eq!(load(TimelineControl::default()).unwrap().head, 1);
}

#[tokio::test]
async fn pinned_readers_check_both_lengths_and_restart_at_the_same_cold_hot_seam() {
    let home = tempfile::tempdir().unwrap();
    let hot = home.path().join("a.jsonl");
    let manifest = hot.with_extension("archive.json");
    let original = line(1) + &line(2);
    fs::write(&hot, &original).unwrap();
    let store = TimelineStore::new(home.path());
    let cold = store.compact_archive("a", 1).await.unwrap().archive_path;
    let committed = fs::read(&manifest).unwrap();
    let snapshot = store.snapshot("a").await.unwrap();
    let archive = snapshot.archive.as_ref().unwrap();
    let mut reader = cold_reader(&archive.segments);
    assert_eq!(reader.read(&mut []).unwrap(), 0);
    let mut text = String::new();
    reader.read_to_string(&mut text).unwrap();
    assert_eq!(text, line(1));
    let check_error = |view: &TimelineSnapshot, kind, reason: &str| {
        let err = view.scan(|_| Ok(())).unwrap_err();
        assert!(
            matches!(&err, StorageError::Io(e) if e.kind() == kind && e.to_string() == reason),
            "{err}"
        );
    };
    let mut invalid = snapshot.clone();
    invalid.complete_len = archive.hot_offset - 1;
    check_error(
        &invalid,
        io::ErrorKind::InvalidData,
        "invalid timeline snapshot boundary",
    );
    for path in [&hot, &cold] {
        let saved = fs::read(path).unwrap();
        let short = &saved[..saved.len() - 1];
        fs::write(path, short).unwrap();
        check_error(
            &snapshot,
            io::ErrorKind::UnexpectedEof,
            "snapshot source prefix disappeared",
        );
        assert_eq!(fs::read(path).unwrap(), short);
        fs::write(path, &saved).unwrap();
        assert_eq!(snapshot.replay("pi".into()).unwrap().head(), 2);
    }
    // Even when the committed prefix still hashes correctly, a longer immutable
    // segment must fail. An ordinary append to the hot file is allowed.
    for path in [&cold, &hot] {
        fs::write(path, fs::read_to_string(path).unwrap() + &line(3)).unwrap();
    }
    check_error(
        &snapshot,
        io::ErrorKind::InvalidData,
        "pinned timeline archive changed",
    );
    assert_eq!(fs::read_to_string(&cold).unwrap(), line(1) + &line(3));
    fs::write(&cold, line(1)).unwrap();
    for _ in 0..2 {
        assert_eq!(snapshot.replay("pi".into()).unwrap().head(), 2);
        let reopened = TimelineStore::new(home.path()).snapshot("a").await.unwrap();
        assert_eq!(reopened.replay("pi".into()).unwrap().head(), 3);
        assert_eq!(fs::read(&manifest).unwrap(), committed);
        assert_eq!(
            fs::read_to_string(&hot).unwrap(),
            format!("{original}{}", line(3))
        );
    }
}

#[test]
fn pruning_idle_readers_keeps_live_locks_and_distinguishes_replaced_inodes() {
    let dir = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(dir.path());
    let read = |agent: &str| {
        let guard = store.locks.get(agent);
        let _locked = guard.try_lock().unwrap();
        let path = dir.path().join(format!("{agent}.jsonl"));
        let file = File::open(&path).unwrap();
        let mut view = build_snapshot(&path, TimelineControl::default(), Some(file), None).unwrap();
        view.share_hot(&store.readers).unwrap();
        view
    };
    let path = dir.path().join("live.jsonl");
    fs::write(&path, line(1)).unwrap();
    let lock = store.locks.get("live");
    let first = read("live");
    // Keep inode numbers distinct without holding thousands of descriptors.
    // More than 32 shards times 64 weak entries forces at least one pruning.
    const CAPACITY: usize = 32 * 64;
    for n in 0..CAPACITY {
        let agent = format!("short-{n}");
        fs::write(dir.path().join(format!("{agent}.jsonl")), []).unwrap();
        assert_eq!(read(&agent).head, 0);
    }
    let retained = store.readers.values();
    assert!(retained.len() <= CAPACITY);
    assert_eq!(retained.iter().filter(|f| f.upgrade().is_some()).count(), 1);
    assert!(Arc::ptr_eq(&lock, &store.locks.get("live")));
    let same = read("live");
    assert!(Arc::ptr_eq(
        first.file.as_ref().unwrap(),
        same.file.as_ref().unwrap()
    ));
    let replacement = dir.path().join("replacement");
    fs::write(&replacement, line(1) + &line(2)).unwrap();
    fs::rename(replacement, &path).unwrap();
    let fresh = read("live");
    assert!(!Arc::ptr_eq(
        first.file.as_ref().unwrap(),
        fresh.file.as_ref().unwrap()
    ));
    assert_eq!(first.replay("pi".into()).unwrap().head(), 1);
    assert_eq!(fresh.replay("pi".into()).unwrap().head(), 2);
    drop((first, same, fresh));
    assert!(store.readers.values().iter().all(|f| f.upgrade().is_none()));
}

#[test]
fn empty_snapshot_stays_empty_and_unreadable_history_is_not_absent() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("agent.jsonl");
    let empty = snapshot_locked(&path, TimelineControl::default()).unwrap();
    assert_eq!(empty.head, 0);
    empty
        .scan(|_| panic!("empty snapshot produced a row"))
        .unwrap();
    assert_eq!(empty.replay("pi".into()).unwrap().size(), 0);
    assert_eq!(fs::read_dir(home.path()).unwrap().count(), 0);
    std::os::unix::fs::symlink(&path, &path).unwrap();
    assert!(
        matches!(snapshot_locked(&path,TimelineControl::default()),Err(StorageError::Io(e)) if e.raw_os_error()==Some(libc::ELOOP))
    );
    assert_eq!(fs::read_link(&path).unwrap(), path);
    fs::remove_file(&path).unwrap();
    fs::write(&path, line(1)).unwrap();
    let view = snapshot_locked(&path, TimelineControl::default()).unwrap();
    assert_eq!(view.head, 1);
    assert_eq!(view.replay("pi".into()).unwrap().size(), 1);
    assert_eq!(empty.replay("pi".into()).unwrap().size(), 0);
    assert_eq!(fs::read_to_string(&path).unwrap(), line(1));
}
