#![cfg(target_os = "linux")]

use paseo_daemon::lifecycle::pid::{PidLock, PidLockInfo, process_identity, read_pid_lock};
use std::{
    fs, io,
    os::unix::fs::{MetadataExt, symlink},
    sync::{Arc, Barrier},
};

#[test]
fn pid_exclusive_private_and_restartable() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("isolated-home");
    let mut guard = PidLock::acquire(&home, None).unwrap();
    assert_eq!(read_pid_lock(&home).unwrap().unwrap(), *guard.info());
    assert!(guard.info().owner_running().unwrap());
    assert_eq!(fs::metadata(&home).unwrap().mode() & 0o777, 0o700);
    for name in ["paseo.pid", "paseo.pid.lock"] {
        assert_eq!(fs::metadata(home.join(name)).unwrap().mode() & 0o777, 0o600);
    }
    assert!(
        matches!(PidLock::acquire(&home, None), Err(e) if e.kind() == io::ErrorKind::AlreadyExists)
    );
    let inode = fs::metadata(home.join("paseo.pid.lock")).unwrap().ino();
    guard.release().unwrap();
    assert!(read_pid_lock(&home).unwrap().is_none());
    let replacement = PidLock::acquire(&home, None).unwrap();
    guard.release().unwrap();
    drop(guard);
    assert_eq!(read_pid_lock(&home).unwrap().unwrap(), *replacement.info());
    drop(replacement);
    assert!(read_pid_lock(&home).unwrap().is_none());
    assert_eq!(
        fs::metadata(home.join("paseo.pid.lock")).unwrap().ino(),
        inode
    );
    drop(PidLock::acquire(&home, None).unwrap());
}

#[test]
fn pid_ready_publication_is_private_atomic_and_releases_the_new_inode() {
    let home = tempfile::tempdir().unwrap();
    let mut guard = PidLock::acquire(home.path(), None).unwrap();
    let original = guard.info().clone();
    let inode = fs::metadata(home.path().join("paseo.pid")).unwrap().ino();
    guard
        .publish_ready("127.0.0.1:12345".parse().unwrap(), "fixture-server".into())
        .unwrap();
    let info = read_pid_lock(home.path()).unwrap().unwrap();
    assert_eq!(info.listen.as_deref(), Some("127.0.0.1:12345"));
    assert!(info.unix_socket.is_none());
    assert!(
        serde_json::to_value(&info)
            .unwrap()
            .get("unixSocket")
            .is_none()
    );
    assert_eq!(info.server_id.as_deref(), Some("fixture-server"));
    assert_eq!(info.pid, original.pid);
    assert_eq!(info.started_at, original.started_at);
    assert_eq!(info.process_start_ticks, original.process_start_ticks);
    let metadata = fs::metadata(home.path().join("paseo.pid")).unwrap();
    assert_ne!(metadata.ino(), inode);
    assert_eq!(metadata.mode() & 0o777, 0o600);
    assert_eq!(info, *guard.info());
    guard.release().unwrap();
    assert!(read_pid_lock(home.path()).unwrap().is_none());
    assert!(
        guard
            .publish_ready("127.0.0.1:12345".parse().unwrap(), "fixture-server".into())
            .is_err()
    );
}

#[test]
fn pid_ready_publication_rejects_replaced_modified_and_invalid_metadata() {
    for replace_inode in [false, true] {
        let home = tempfile::tempdir().unwrap();
        let mut guard = PidLock::acquire(home.path(), None).unwrap();
        let path = home.path().join("paseo.pid");
        if replace_inode {
            fs::remove_file(&path).unwrap();
        }
        fs::write(&path, b"replacement").unwrap();
        assert!(
            guard
                .publish_ready("127.0.0.1:12345".parse().unwrap(), "fixture-server".into())
                .is_err()
        );
        drop(guard);
        assert_eq!(fs::read(&path).unwrap(), b"replacement");
    }
    let home = tempfile::tempdir().unwrap();
    let mut guard = PidLock::acquire(home.path(), None).unwrap();
    let bytes = fs::read(home.path().join("paseo.pid")).unwrap();
    assert!(
        guard
            .publish_ready("127.0.0.1:12345".parse().unwrap(), "x".repeat(16 * 1024))
            .is_err()
    );
    assert_eq!(fs::read(home.path().join("paseo.pid")).unwrap(), bytes);
    assert!(
        guard
            .publish_ready_with_unix_socket(
                "127.0.0.1:12345".parse().unwrap(),
                "fixture-server".into(),
                Some("relative.sock".into()),
            )
            .is_err()
    );
    assert_eq!(fs::read(home.path().join("paseo.pid")).unwrap(), bytes);
    for (address, id) in [
        ("0.0.0.0:12345", "id"),
        ("127.0.0.1:0", "id"),
        ("127.0.0.1:12345", ""),
    ] {
        assert!(
            guard
                .publish_ready(address.parse().unwrap(), id.into())
                .is_err()
        );
        assert_eq!(fs::read(home.path().join("paseo.pid")).unwrap(), bytes);
    }
}

#[test]
fn pid_parallel_acquirers_have_one_winner() {
    let home = tempfile::tempdir().unwrap();
    let barrier = Arc::new(Barrier::new(8));
    let winners: usize = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let barrier = &barrier;
                let home = home.path();
                scope.spawn(move || {
                    barrier.wait();
                    let result = PidLock::acquire(home, None);
                    barrier.wait(); // Keep winner alive until every contender has tried.
                    usize::from(result.is_ok())
                })
            })
            .collect();
        threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .sum()
    });
    assert_eq!(winners, 1);
}

fn abandoned_info() -> PidLockInfo {
    let home = tempfile::tempdir().unwrap();
    let guard = PidLock::acquire(home.path(), None).unwrap();
    let mut info = guard.info().clone();
    info.boot_id = Some("old-boot-fixture".into());
    info
}

#[test]
fn pid_reclaims_old_boot_and_reused_pid_without_signalling() {
    for boot_mismatch in [true, false] {
        let home = tempfile::tempdir().unwrap();
        let mut info = abandoned_info();
        if !boot_mismatch {
            info.boot_id = Some(process_identity(std::process::id()).unwrap().boot_id);
            info.process_start_ticks = Some("0".into());
        }
        assert!(!info.owner_running().unwrap());
        fs::write(
            home.path().join("paseo.pid"),
            serde_json::to_vec(&info).unwrap(),
        )
        .unwrap();
        drop(PidLock::acquire(home.path(), None).unwrap());
        assert!(read_pid_lock(home.path()).unwrap().is_none());
    }
}

#[test]
fn pid_refuses_live_node_style_lock_without_rust_extensions() {
    let home = tempfile::tempdir().unwrap();
    let mut info = abandoned_info();
    info.boot_id = None;
    info.process_start_ticks = None;
    info.heartbeat = Some(true);
    assert!(info.owner_running().unwrap());
    let bytes = serde_json::to_vec(&info).unwrap();
    fs::write(home.path().join("paseo.pid"), &bytes).unwrap();
    assert!(
        matches!(PidLock::acquire(home.path(), None), Err(e) if e.kind() == io::ErrorKind::AlreadyExists)
    );
    assert_eq!(fs::read(home.path().join("paseo.pid")).unwrap(), bytes);
}

#[test]
fn pid_release_preserves_replacement_and_modified_content() {
    for replace_inode in [true, false] {
        let home = tempfile::tempdir().unwrap();
        let guard = PidLock::acquire(home.path(), None).unwrap();
        let mut info = guard.info().clone();
        info.started_at = "replacement-instance".into();
        let path = home.path().join("paseo.pid");
        if replace_inode {
            fs::remove_file(&path).unwrap();
        }
        let bytes = serde_json::to_vec(&info).unwrap();
        fs::write(&path, &bytes).unwrap();
        drop(guard);
        assert_eq!(fs::read(path).unwrap(), bytes);
    }
}

#[test]
fn pid_malformed_empty_oversized_and_missing_fields_fail_closed() {
    let home = tempfile::tempdir().unwrap();
    let valid = serde_json::to_value(abandoned_info()).unwrap();
    let mut missing_listen = valid.clone();
    missing_listen.as_object_mut().unwrap().remove("listen");
    let mut heartbeat_false = valid;
    heartbeat_false["heartbeat"] = false.into();
    let cases = [
        vec![],
        b"not json".to_vec(),
        vec![b'x'; 16 * 1024 + 1],
        serde_json::to_vec(&missing_listen).unwrap(),
        serde_json::to_vec(&heartbeat_false).unwrap(),
    ];
    for bytes in cases {
        fs::write(home.path().join("paseo.pid"), &bytes).unwrap();
        assert!(
            matches!(PidLock::acquire(home.path(), None), Err(e) if e.kind() == io::ErrorKind::InvalidData)
        );
        assert_eq!(fs::read(home.path().join("paseo.pid")).unwrap(), bytes);
    }
}

#[test]
fn pid_rejects_symlinks_without_changing_target() {
    for name in ["paseo.pid", "paseo.pid.lock"] {
        let home = tempfile::tempdir().unwrap();
        let outside = tempfile::NamedTempFile::new().unwrap();
        fs::write(outside.path(), "sentinel").unwrap();
        symlink(outside.path(), home.path().join(name)).unwrap();
        assert!(PidLock::acquire(home.path(), None).is_err());
        assert_eq!(fs::read_to_string(outside.path()).unwrap(), "sentinel");
    }
    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("target");
    fs::create_dir(&target).unwrap();
    symlink(&target, root.path().join("link")).unwrap();
    assert!(PidLock::acquire(&root.path().join("link"), None).is_err());
    assert!(!target.join("paseo.pid.lock").exists());
}
