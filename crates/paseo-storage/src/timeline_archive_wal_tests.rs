//! Reuse the same publication checkpoint as the crash tests. Each failed
//! reopen must leave the evidence intact for a later, valid recovery.
use super::*;
use std::{os::unix::process::ExitStatusExt, process::Command};

#[tokio::test]
async fn prepared_transition_rejects_mixed_receipts_and_foreign_temporaries() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    let path = dir.join("agent.jsonl");
    let store = TimelineStore::new(dir);
    let source: String = (1..=262)
        .map(|seq| format!("{{\"seq\":{seq},\"timestamp\":\"offline\",\"item\":null}}\n"))
        .collect();
    fs::write(&path, source).unwrap();
    store.compact_compressed_archive("agent", 2).await.unwrap();
    store.trim_archive_prefix("agent", 2).await.unwrap();
    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "timeline_archive::segments_tests::advance::advance_crash_boundaries",
        ])
        .env("RP5C_V3_CRASH_CHILD_HOME", dir)
        .env("RP5C_V3_CRASH_PHASE", "advance-prepared")
        .env("RP5C_ADVANCE_MODE", "publish")
        .status()
        .unwrap();
    assert_eq!(status.signal(), Some(libc::SIGKILL));
    let wal = path.with_extension("trim.wal");
    let valid = fs::read(&wal).unwrap();
    let load = || serde_json::from_slice::<Journal>(&valid).unwrap();
    let temp = dir.join(load().transition.temporary);
    let read = || {
        [
            &path,
            &temp,
            &path.with_extension("archive.json"),
            &path.with_extension("trim.json"),
        ]
        .map(|p| fs::read(p).unwrap())
    };
    let reject_as = |bytes: &[u8], expected: &str| {
        fs::write(&wal, bytes).unwrap();
        let before = read();
        let error = recover(&path).unwrap_err();
        assert!(
            matches!(error, StorageError::Invalid(reason) if reason == expected),
            "expected {expected}, got {error:?}"
        );
        assert_eq!(fs::read(&wal).unwrap(), bytes);
        assert_eq!(read(), before);
    };
    let reject = |bytes: &[u8]| reject_as(bytes, "invalid timeline trim transition");
    reject(&vec![0; MAX_WAL as usize + 1]);
    let mut stale = load();
    stale.checksum[0] ^= 1;
    reject(&serde_json::to_vec(&stale).unwrap());
    let changes: [fn(&mut Transition); 9] = [
        |t| t.version += 1,
        |t| t.next.cut.version = 1,
        |t| t.next.cut.before[0] ^= 1,
        |t| t.next.cut.root = t.previous.cut.root,
        |t| t.next.cut.root[0] ^= 1,
        |t| t.previous.cut.retained += 1,
        |t| t.generation += 1,
        |t| t.history[0] ^= 1,
        |t| t.temporary = "agent.jsonl".into(),
    ];
    for change in changes {
        let mut j = load();
        change(&mut j.transition);
        for r in [&mut j.transition.previous, &mut j.transition.next] {
            r.token = super::super::commitment(&r.cut).unwrap();
        }
        j.checksum = j.transition.checksum().unwrap();
        reject(&serde_json::to_vec(&j).unwrap());
    }
    // Flipping an inode bit can turn the temporary into the current hot
    // file on filesystems that assign adjacent inode numbers. A self-swap
    // fails receipt validation; a distinct foreign file must reach rollback.
    let foreign = tempfile::tempfile_in(dir).unwrap();
    let foreign_id = identity(&foreign.metadata().unwrap());
    let hot_id = identity(&path.metadata().unwrap());
    for (after, expected) in [
        (hot_id, "invalid timeline trim receipt or source"),
        (foreign_id, "invalid timeline trim transition"),
    ] {
        let mut j = load();
        let next = &mut j.transition.next;
        assert_eq!(next.cut.before, hot_id);
        assert_ne!(next.cut.after, after);
        next.cut.after = after;
        next.token = super::super::commitment(&next.cut).unwrap();
        j.checksum = j.transition.checksum().unwrap();
        reject_as(&serde_json::to_vec(&j).unwrap(), expected);
    }
    let receipt = path.with_extension("trim.json");
    let old = fs::read(&receipt).unwrap();
    fs::write(
        &receipt,
        serde_json::to_vec(&load().transition.next).unwrap(),
    )
    .unwrap();
    reject(&valid);
    fs::write(&receipt, old).unwrap();
    let alias = dir.join("linked");
    fs::hard_link(&temp, &alias).unwrap();
    reject(&valid);
    assert_eq!(fs::read(&alias).unwrap(), fs::read(&temp).unwrap());
    fs::remove_file(&alias).unwrap();
    // A normal I/O error can remove the temporary before recovery runs.
    fs::remove_file(&temp).unwrap();
    for _ in 0..2 {
        let reopened = TimelineStore::new(dir);
        assert_eq!(
            reopened
                .read_archive_range("agent", 1, 300)
                .await
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            reopened
                .read_range("agent", 1, 300)
                .await
                .unwrap()
                .into_iter()
                .map(|r| r.seq)
                .collect::<Vec<_>>(),
            (1..=262).collect::<Vec<_>>()
        );
        assert!(!wal.try_exists().unwrap());
    }
    assert_eq!(
        store
            .advance_trimmed_archive("agent", 260)
            .await
            .unwrap()
            .rows,
        260
    );
}

#[tokio::test]
async fn advance_preflight_rejects_unsafe_seals_and_never_repairs_a_torn_append() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.jsonl");
    let store = TimelineStore::new(dir.path());
    let source: String = (1..=5)
        .map(|seq| format!("{{\"seq\":{seq},\"timestamp\":\"t\",\"item\":null}}\n"))
        .collect();
    fs::write(&path, source).unwrap();
    store.compact_archive("a", 2).await.unwrap();
    store.trim_archive_prefix("a", 2).await.unwrap();
    let (root, cut) = layout(&path).unwrap();
    let root = root.unwrap();
    let cut = cut.unwrap();
    let hot = File::open(&path).unwrap();
    let evidence = || {
        ["jsonl", "archive.json", "trim.json"]
            .map(|suffix| fs::read(path.with_extension(suffix)).unwrap())
    };
    let original = evidence();
    let reject = |root: &Chain| {
        assert!(matches!(
            snapshot(&path, &hot, root, &cut),
            Err(StorageError::Invalid("invalid timeline trim transition"))
        ));
        assert_eq!(evidence(), original);
    };
    let mut other = root.clone();
    other.rows = 0;
    reject(&other);
    other = root.clone();
    other.sealed_high_seq += 1;
    reject(&other);
    other = root.clone();
    other.segments[0].archive_path.set_extension("jsonl");
    reject(&other);
    other = root.clone();
    other.segments[0].bytes += 1;
    reject(&other);
    // Below the seal, exactly all remaining rows, and beyond the last row.
    for through in [1, 5, 6] {
        assert!(matches!(
            store.advance_trimmed_archive("a", through).await,
            Err(StorageError::Invalid("invalid timeline trim transition"))
        ));
        assert_eq!(evidence(), original);
        assert!(!pending(&path).unwrap());
    }
    let mut torn = original[0].clone();
    torn.extend_from_slice(br#"{"seq":6,"#);
    fs::write(&path, &torn).unwrap();
    let damaged = evidence();
    assert!(matches!(
        store.advance_trimmed_archive("a", 3).await,
        Err(StorageError::Invalid("invalid timeline trim transition"))
    ));
    assert_eq!(evidence(), damaged);
    assert!(!pending(&path).unwrap());
    fs::write(&path, &original[0]).unwrap();
    let first = store.advance_trimmed_archive("a", 3).await.unwrap();
    assert_eq!(first.last_seq, 3);
    let committed = evidence();
    assert_eq!(store.advance_trimmed_archive("a", 3).await.unwrap(), first);
    assert_eq!(evidence(), committed);
    assert!(!pending(&path).unwrap());
    assert_eq!(
        TimelineStore::new(dir.path())
            .read_range("a", 1, 9)
            .await
            .unwrap()
            .iter()
            .map(|r| r.seq)
            .collect::<Vec<_>>(),
        [1, 2, 3, 4, 5]
    );
}

#[test]
fn inaccessible_wal_parent_cannot_be_treated_as_no_pending_transaction() {
    let home = tempfile::tempdir().unwrap();
    let directory = home.path().join("history");
    let path = directory.join("agent.jsonl");
    fs::write(&directory, b"retain").unwrap();
    assert!(
        matches!(pending(&path),Err(StorageError::Io(e)) if e.kind()==std::io::ErrorKind::NotADirectory)
    );
    assert_eq!(fs::read(&directory).unwrap(), b"retain");
    fs::rename(&directory, home.path().join("backup")).unwrap();
    fs::create_dir(&directory).unwrap();
    assert!(!pending(&path).unwrap());
    fs::write(path.with_extension("trim.wal"), b"incomplete").unwrap();
    assert!(pending(&path).unwrap());
    assert!(matches!(
        recover(&path),
        Err(StorageError::Invalid("invalid timeline trim transition"))
    ));
    assert_eq!(
        fs::read(path.with_extension("trim.wal")).unwrap(),
        b"incomplete"
    );
}
