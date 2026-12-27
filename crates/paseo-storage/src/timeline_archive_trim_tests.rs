use super::*;

#[test]
fn receipt_only_allows_pre_rename_identity_for_first_cut() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.jsonl");
    let receipt = path.with_extension("trim.json");
    let suffix = b"retained\n";
    fs::write(&path, suffix).unwrap();
    let hot = File::open(&path).unwrap();
    let id = identity(&hot.metadata().unwrap());
    let other = tempfile::tempfile_in(dir.path()).unwrap();
    let old = identity(&other.metadata().unwrap());
    let mut cut = Cut {
        version: 1,
        before: old,
        after: id,
        root: [0; 32],
        retained: suffix.len() as u64,
        digest: Sha256::digest(suffix).into(),
    };
    let write = |cut: &Cut| {
        let bytes =
            serde_json::to_vec(&serde_json::json!({"cut":cut,"token":commitment(cut).unwrap()}))
                .unwrap();
        fs::write(&receipt, bytes).unwrap();
    };
    let reject = || {
        let before = fs::read(&receipt).unwrap();
        assert!(matches!(
            active(&path),
            Err(StorageError::Invalid(
                "invalid timeline trim receipt or source"
            ))
        ));
        assert_eq!(fs::read(&receipt).unwrap(), before);
    };
    fs::write(&receipt, vec![0; MAX_RECEIPT as usize + 1]).unwrap();
    reject();
    write(&cut);
    let valid = active(&path).unwrap().unwrap();
    assert!(!valid.covers_offset(cut.retained - 1));
    assert!(valid.covers_offset(cut.retained));
    assert!(valid.verify(&path, &other).is_err());
    valid.verify(&path, &hot).unwrap();
    fs::write(&path, b"short").unwrap();
    reject();
    assert!(valid.verify(&path, &hot).is_err());
    fs::write(&path, suffix).unwrap();
    std::mem::swap(&mut cut.before, &mut cut.after);
    write(&cut);
    assert!(active(&path).unwrap().is_none());
    cut.version = 2;
    write(&cut);
    reject();
    cut.after = id;
    write(&cut);
    reject();
    cut.before = old;
    cut.version = 3;
    write(&cut);
    reject();
    cut.version = 2;
    cut.retained = 0;
    write(&cut);
    reject();
    cut.retained = suffix.len() as u64;
    write(&cut);
    active(&path).unwrap().unwrap().verify(&path, &hot).unwrap();
    fs::rename(&path, dir.path().join("copy")).unwrap();
    std::os::unix::fs::symlink("copy", &path).unwrap();
    reject();
    assert_eq!(fs::read(&path).unwrap(), suffix);
}

#[tokio::test]
async fn preparation_rejects_stale_lengths_and_metadata_without_publishing() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    let hot = dir.join("a.jsonl");
    let row = |seq| format!("{{\"seq\":{seq},\"timestamp\":\"t\",\"item\":null}}\n");
    let original = row(1) + &row(2);
    fs::write(&hot, &original).unwrap();
    let store = TimelineStore::new(dir);
    store.compact_archive("a", 1).await.unwrap();
    let (root, receipt) = layout(&hot).unwrap();
    let root = root.unwrap();
    assert!(receipt.is_none());
    let file = File::open(&hot).unwrap();
    let frozen = file.metadata().unwrap();
    let manifest = fs::read(hot.with_extension("archive.json")).unwrap();
    assert!(matches!(
        trim(&hot, 0),
        Err(StorageError::Invalid(
            "timeline archive is not eligible for trimming"
        ))
    ));
    let prepare = |skip| prepare_suffix(dir, &file, &frozen, &root, skip, 1);
    assert!(matches!(
        prepare(frozen.len()),
        Err(StorageError::Invalid(
            "invalid timeline trim receipt or source"
        ))
    ));
    for raw in [original.clone() + &row(3), original.clone()] {
        fs::write(&hot, &raw).unwrap();
        file.set_modified(std::time::UNIX_EPOCH).unwrap();
        assert!(matches!(
            prepare(root.bytes),
            Err(StorageError::Invalid(
                "invalid timeline trim receipt or source"
            ))
        ));
        assert_eq!(fs::read_to_string(&hot).unwrap(), raw);
        assert!(!hot.with_extension("trim.json").exists());
        assert!(!fs::read_dir(dir).unwrap().any(|e| {
            e.unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".trim-")
        }));
    }
    let detached = row(2) + &row(3);
    fs::write(&hot, &detached).unwrap();
    assert!(matches!(
        trim(&hot, 1),
        Err(StorageError::Invalid(
            "invalid timeline trim receipt or source"
        ))
    ));
    assert_eq!(fs::read_to_string(&hot).unwrap(), detached);
    fs::write(&hot, original).unwrap();
    assert_eq!(trim(&hot, 1).unwrap(), root.bytes);
    let proof = hot.with_extension("trim.json");
    let valid = fs::read(&proof).unwrap();
    let mut receipt = read_receipt(&hot).unwrap().unwrap();
    receipt.token.push('0');
    let tampered = serde_json::to_vec(&receipt).unwrap();
    fs::write(&proof, &tampered).unwrap();
    assert!(matches!(
        active(&hot),
        Err(StorageError::Invalid(
            "invalid timeline trim receipt or source"
        ))
    ));
    assert_eq!(fs::read(&proof).unwrap(), tampered);
    fs::write(&proof, &valid).unwrap();
    let witness = Witness::capture(&hot, &root).unwrap();
    assert!(witness.unchanged());
    let held = dir.join("held");
    fs::rename(&proof, &held).unwrap();
    fs::create_dir(&proof).unwrap();
    assert!(!witness.unchanged());
    fs::remove_dir(&proof).unwrap();
    fs::rename(held, &proof).unwrap();
    assert_eq!(fs::read_to_string(&hot).unwrap(), row(2));
    assert_eq!(
        fs::read(hot.with_extension("archive.json")).unwrap(),
        manifest
    );
    assert_eq!(TimelineStore::new(dir).snapshot("a").await.unwrap().head, 2);
}
