use super::*;

fn sample(dir: &Path) -> Report {
    Report {
        version: VERSION,
        agent_id: "a".into(),
        first_seq: 2,
        last_seq: 3,
        rows: 2,
        bytes: 80,
        archive_path: dir.join(format!("a.archive-{}.jsonl", "b".repeat(64))),
        index_sha256: None,
    }
}

fn invalid<T>(result: Result<T>) {
    assert!(matches!(
        result,
        Err(StorageError::Invalid("invalid timeline archive manifest"))
    ));
}

#[test]
fn segment_bounds_format_and_sealed_maximum_must_agree() {
    let home = tempfile::tempdir().unwrap();
    let report = sample(home.path());
    let chain = |r| TimelineArchiveChain::new(vec![r], 0);
    invalid(TimelineArchiveChain::new(vec![], 0));
    invalid(TimelineArchiveChain::new(vec![report.clone()], MAX_SEQ + 1));
    let cases: [fn(&mut Report); 12] = [
        |r| r.first_seq = 0,
        |r| r.first_seq = 4,
        |r| r.last_seq = MAX_SEQ + 1,
        |r| r.rows = 3,
        |r| r.bytes = 1,
        |r| r.index_sha256 = Some("b".repeat(64)),
        |r| r.version = INDEXED_VERSION,
        |r| r.version = PACKED_VERSION,
        |r| r.version = 99,
        |r| {
            r.version = INDEXED_VERSION;
            r.index_sha256 = Some("A".repeat(64))
        },
        |r| {
            r.version = INDEXED_VERSION;
            r.index_sha256 = Some("x".repeat(64))
        },
        |r| {
            r.version = PACKED_VERSION;
            r.archive_path.set_extension("zarc");
            r.index_sha256 = Some("b".repeat(64))
        },
    ];
    for change in cases {
        let mut r = report.clone();
        change(&mut r);
        invalid(chain(r));
    }
    let mut empty = report.clone();
    empty.rows = 0;
    invalid(chain(empty.clone()));
    empty.first_seq = 0;
    invalid(chain(empty.clone()));
    empty.last_seq = 0;
    invalid(chain(empty.clone()));
    empty.bytes = 0;
    assert_eq!(chain(empty.clone()).unwrap().rows, 0);
    invalid(TimelineArchiveChain::new(
        vec![empty.clone(), report.clone()],
        0,
    ));
    empty.version = PACKED_VERSION;
    empty.archive_path.set_extension("zarc");
    invalid(chain(empty));
    let mut tail = report.clone();
    tail.first_seq = 5;
    tail.last_seq = 7;
    tail.bytes = u64::MAX;
    invalid(TimelineArchiveChain::new(vec![report, tail], 0));
}

#[test]
fn disk_manifest_is_bound_to_exact_path_agent_and_root_even_after_rehash() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    let path = dir.join("a.archive.json");
    let check = |bytes: &[u8]| {
        std::fs::write(&path, bytes).unwrap();
        invalid(load_manifest(dir, "a"));
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    };
    check(&vec![b' '; MAX_MANIFEST + 1]);
    let report = sample(dir);
    for r in [
        sample(&dir.join("other")),
        Report {
            version: CHAIN_VERSION,
            ..report.clone()
        },
        Report {
            agent_id: "b".into(),
            archive_path: dir.join(format!("b.archive-{}.jsonl", "c".repeat(64))),
            ..report.clone()
        },
    ] {
        check(&serde_json::to_vec(&r).unwrap());
    }
    let mut packed = report.clone();
    packed.version = PACKED_VERSION;
    packed.archive_path.set_extension("zarc");
    let chain = TimelineArchiveChain::new(vec![packed], 5).unwrap();
    let bytes = chain.encode().unwrap();
    let mutations: [fn(&mut Root); 9] = [
        |r| r.version = 99,
        |r| r.agent_id = "other".into(),
        |r| r.segments.clear(),
        |r| r.segments[0].sha256 = "bad".into(),
        |r| r.segments[0].cold = true,
        |r| r.sealed_high_seq = 2,
        |r| r.version = CHAIN_VERSION,
        |r| r.segments[0].packed = false,
        |r| r.segments[0].rows = 5,
    ];
    for change in mutations {
        let mut root: Root = serde_json::from_slice(&bytes).unwrap();
        change(&mut root);
        root.root_sha256.clear();
        root.root_sha256 = root.commitment().unwrap();
        check(&serde_json::to_vec(&root).unwrap());
    }
    let mut stale: Root = serde_json::from_slice(&bytes).unwrap();
    stale.sealed_high_seq += 1;
    check(&serde_json::to_vec(&stale).unwrap());
    std::fs::write(&path, &bytes).unwrap();
    assert_eq!(load_manifest(dir, "a").unwrap(), Some(chain));
}

#[test]
fn manifest_size_includes_escaping_and_the_final_newline() {
    let dir = tempfile::tempdir().unwrap();
    let mut report = sample(dir.path());
    let initial = TimelineArchiveChain::new(vec![report.clone()], 0)
        .unwrap()
        .encode()
        .unwrap();
    report
        .agent_id
        .push_str(&"a".repeat(MAX_MANIFEST - initial.len()));
    let at_limit = TimelineArchiveChain::new(vec![report.clone()], 0)
        .unwrap()
        .encode()
        .unwrap();
    assert_eq!(at_limit.len(), MAX_MANIFEST);
    assert_eq!(at_limit.last(), Some(&b'\n'));
    report.agent_id.pop();
    report.agent_id.push('"');
    invalid(TimelineArchiveChain::new(vec![report], 0).unwrap().encode());
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}
