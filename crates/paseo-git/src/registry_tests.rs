use super::*;
use std::{fs, time::Duration};

#[test]
fn an_old_branch_worker_cannot_seal_its_replacement() {
    let home = tempfile::tempdir().unwrap();
    let cache = Cache::new(1);
    let key = Key {
        cwd: home.path().into(),
        operation: Operation::BranchRefs { all_remotes: false },
    };
    let admit = || {
        cache
            .admit(key.clone(), Some(home.path().metadata().unwrap().into()))
            .unwrap()
    };
    let Lookup::Start(old, _, _) = admit() else {
        panic!("initial flight missing")
    };
    cache.invalidate(std::slice::from_ref(&key.cwd));
    let Lookup::Start(new, _, _) = admit() else {
        panic!("replacement missing")
    };
    cache.seal_branch_read(&key, &old);
    let Lookup::Wait(reader) = admit() else {
        panic!("lost current flight")
    };
    assert!(reader.same_channel(&new.subscribe()));
    cache.seal_branch_read(&key, &new);
    assert_eq!(cache.len(), 0);
}

fn main_tree(root: &Path) -> Worktree {
    Worktree {
        path: root.to_owned(),
        head: Some("a".repeat(40)),
        branch: Some("refs/heads/main".into()),
        detached: false,
        bare: false,
        locked: None,
        prunable: None,
    }
}

#[test]
fn ambiguous_admin_files_cannot_prove_a_cached_registration_is_current() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let common = root.join(".git");
    let refs = common.join("refs/heads");
    fs::create_dir_all(&refs).unwrap();
    let head = common.join("HEAD");
    let main = main_tree(root);
    let oid = main.head.as_ref().unwrap();
    fs::write(&head, "ref: refs/heads/main\n").unwrap();
    fs::write(refs.join("main"), format!("{oid}\n")).unwrap();
    let check = || WorktreeCheck::check_files(std::slice::from_ref(&main));
    assert_eq!(check(), Some(()));
    let wt = common.join("worktrees");
    fs::write(&wt, b"obstruction").unwrap();
    assert_eq!(check(), None);
    fs::remove_file(&wt).unwrap();
    fs::create_dir(&wt).unwrap();
    fs::write(wt.join("foreign"), b"unregistered").unwrap();
    assert_eq!(check(), None);
    fs::remove_file(wt.join("foreign")).unwrap();
    let mut sibling = main_tree(&root.join("linked"));
    assert_eq!(
        WorktreeCheck::check_files(&[main.clone(), sibling.clone()]),
        None
    );
    assert_eq!(
        WorktreeCheck::check_files(&[main.clone(), sibling.clone(), sibling.clone()]),
        None
    );
    let admin = wt.join("linked");
    fs::create_dir(&admin).unwrap();
    let marker = sibling.path.join(".git");
    fs::write(admin.join("gitdir"), format!("{}\n", marker.display())).unwrap();
    assert_eq!(
        WorktreeCheck::check_files(&[main.clone(), sibling.clone()]),
        None
    );
    fs::create_dir(&sibling.path).unwrap();
    fs::write(&marker, format!("gitdir: {}\n", admin.display())).unwrap();
    fs::write(admin.join("HEAD"), format!("{oid}\n")).unwrap();
    sibling.detached = true;
    sibling.branch = None;
    assert_eq!(
        WorktreeCheck::check_files(&[main.clone(), sibling.clone()]),
        Some(())
    );
    sibling.prunable = Some("missing".into());
    assert_eq!(WorktreeCheck::check_files(&[main.clone(), sibling]), None);
    for target in ["refs/heads/../main", "refs/tags/main"] {
        let mut invalid = main.clone();
        invalid.branch = Some(target.into());
        fs::write(&head, format!("ref: {target}\n")).unwrap();
        assert_eq!(WorktreeCheck::check_files(&[invalid]), None);
    }
    for bytes in [b"no-newline".to_vec(), vec![b'x'; 4097]] {
        fs::write(&head, bytes).unwrap();
        assert_eq!(
            admin_line(&head).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
    assert_eq!(
        admin_line(&common).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    fs::write(&head, "ref: refs/heads/main\n").unwrap();
    fs::remove_file(refs.join("main")).unwrap();
    fs::create_dir(refs.join("main")).unwrap();
    assert_eq!(check(), None);
    fs::remove_dir(refs.join("main")).unwrap();
    let packed = common.join("packed-refs");
    for (body, result) in [
        (format!("{oid} refs/heads/main\n^{oid}\n"), Some(())),
        (format!("{oid} refs/heads/z\n{oid} refs/heads/main\n"), None),
        (format!("{} refs/heads/main\n", "0".repeat(40)), None),
        (
            format!("{oid} refs/heads/main\n{oid} refs/heads/main\n"),
            None,
        ),
    ] {
        fs::write(&packed, body).unwrap();
        assert_eq!(
            check_packed_heads(
                &common,
                HashMap::from([(b"refs/heads/main".as_slice(), oid.as_bytes())])
            ),
            result
        );
    }
}

#[tokio::test]
async fn oversized_bare_or_expired_registry_always_requires_a_reload() {
    let temp = tempfile::tempdir().unwrap();
    let cache = Cache::new(1);
    let main = main_tree(temp.path());
    let mut bare = main.clone();
    bare.bare = true;
    let check = |trees| WorktreeCheck {
        trees: Arc::new(trees),
        expires: Instant::now() + Duration::from_secs(60),
    };
    for trees in [vec![bare], vec![main.clone(); 258]] {
        assert!(check(trees).validate(&cache).await.is_none());
        assert!(cache.shards[0].scan.lock().unwrap().is_none());
    }
    let common = main.path.join(".git");
    fs::create_dir(&common).unwrap();
    fs::write(
        common.join("HEAD"),
        format!("{}\n", main.head.as_ref().unwrap()),
    )
    .unwrap();
    let mut detached = main;
    detached.detached = true;
    detached.branch = None;
    assert!(
        check(vec![detached.clone()])
            .validate(&cache)
            .await
            .is_some()
    );
    let mut expired = check(vec![detached]);
    expired.expires = Instant::now();
    assert!(expired.validate(&cache).await.is_none());
}

#[tokio::test]
async fn linked_scans_join_only_an_unfinished_identical_snapshot() {
    let root = tempfile::tempdir().unwrap();
    let cache = Cache::new(1);
    let slot = &cache.shards[0].scan;
    let original = Arc::new(vec![
        main_tree(root.path()),
        main_tree(&root.path().join("link")),
    ]);
    let candidate = || WorktreeCheck {
        trees: Arc::new(original.as_ref().clone()),
        expires: Instant::now() + Duration::from_secs(60),
    };
    let start = |trees: &Arc<Vec<Worktree>>| {
        let (sender, result) = watch::channel(false);
        *slot.lock().unwrap() = Some(RegistryScan {
            trees: Arc::downgrade(trees),
            result,
        });
        sender
    };
    for publish in [true, false] {
        let tx = start(&original);
        let request = candidate();
        let expected = request.trees.clone();
        let expiry = request.expires;
        let mut pending = std::pin::pin!(request.validate(&cache));
        std::future::poll_fn(|cx| {
            assert!(pending.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        assert_eq!(tx.receiver_count(), 2);
        if publish {
            tx.send(true).unwrap();
            let finished = pending.await.expect("valid registry scan");
            assert_eq!(finished.expires, expiry);
            let Value::Worktrees(rows) = finished.result.unwrap() else {
                panic!("missing registry")
            };
            assert!(Arc::ptr_eq(&rows, &expected));
        } else {
            drop(tx);
            assert!(pending.await.is_none(), "cancelled scan must force reload");
        }
    }
    // No .git files exist. A fresh scan must fail even if another root has
    // reported success. A different still-running snapshot must not be joined.
    let tx = start(&original);
    let mut different = candidate();
    Arc::make_mut(&mut different.trees)[1].locked = Some("maintenance".into());
    let outcome = tokio::time::timeout(Duration::from_secs(5), different.validate(&cache))
        .await
        .unwrap();
    assert!(outcome.is_none());
    assert_eq!(tx.receiver_count(), 1);
    tx.send(true).unwrap();
    assert!(candidate().validate(&cache).await.is_none());
    assert_eq!(tx.receiver_count(), 0);

    let lost = start(&candidate().trees);
    assert!(candidate().validate(&cache).await.is_none());
    assert_eq!(lost.receiver_count(), 0);
}
