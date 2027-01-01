use super::*;

#[test]
fn readiness_failure_does_not_publish_partial_endpoints_or_unlink_a_replacement() {
    let home = tempfile::tempdir().unwrap();
    let mut lock = PidLock::acquire(home.path(), None).unwrap();
    let path = home.path().join("paseo.pid");
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap();
    let mut zero = address;
    zero.set_port(0);
    let mut outside = address;
    outside.set_ip(std::net::Ipv4Addr::UNSPECIFIED.into());
    let initial = fs::read(&path).unwrap();
    let big = "s".repeat(MAX_LOCK_BYTES as usize);
    for (addr, server, unix, reason) in [
        (
            address,
            "local",
            Some(PathBuf::from("relative")),
            "ready Unix socket path must be absolute",
        ),
        (zero, "local", None, "invalid ready PID metadata"),
        (outside, "local", None, "invalid ready PID metadata"),
        (address, "", None, "invalid ready PID metadata"),
        (
            address,
            big.as_str(),
            None,
            "ready PID metadata exceeds size limit",
        ),
    ] {
        let err = lock
            .publish_ready_with_unix_socket(addr, server.into(), unix)
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(err.to_string(), reason);
        assert_eq!(fs::read(&path).unwrap(), initial);
    }
    lock.publish_ready(address, "local".into()).unwrap();
    let published = read_pid_lock(home.path()).unwrap().unwrap();
    assert_eq!(published.listen, Some(address.to_string()));
    assert!(published.owner_running().unwrap());
    let mut changed = published.clone();
    changed.server_id = Some("new-owner".into());
    for replacement in [false, true] {
        if replacement {
            fs::rename(&path, home.path().join("previous")).unwrap();
        }
        fs::write(&path, serde_json::to_vec(&changed).unwrap()).unwrap();
        let e = lock.publish_ready(address, "local".into()).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(e.to_string(), "daemon lock changed before readiness");
        assert_eq!(lock.info(), &published);
    }
    lock.release().unwrap();
    lock.release().unwrap();
    assert_eq!(
        lock.publish_ready(address, "local".into())
            .unwrap_err()
            .to_string(),
        "invalid ready PID metadata"
    );
    assert_eq!(read_pid_lock(home.path()).unwrap(), Some(changed));
    // The lock only publishes an address. Prove the caller still owns a
    // working listener while it is reserved, before another test can reuse it.
    assert_eq!(socket.local_addr().unwrap(), address);
    let client =
        std::net::TcpStream::connect_timeout(&address, std::time::Duration::from_secs(2)).unwrap();
    socket.set_nonblocking(true).unwrap();
    let (accepted, peer) = socket.accept().unwrap();
    assert_eq!(peer, client.local_addr().unwrap());
    assert_eq!(accepted.local_addr().unwrap(), address);
}

#[test]
fn invalid_pid_metadata_is_distinct_from_well_formed_stale_ownership() {
    let home = tempfile::tempdir().unwrap();
    let mut lock = PidLock::acquire(home.path(), None).unwrap();
    let info = lock.info().clone();
    for bad in [
        PidLockInfo {
            pid: 0,
            ..info.clone()
        },
        PidLockInfo {
            pid: u32::MAX,
            ..info.clone()
        },
        PidLockInfo {
            heartbeat: Some(false),
            ..info.clone()
        },
    ] {
        assert_eq!(
            bad.owner_running().unwrap_err().to_string(),
            "invalid PID lock fields"
        );
    }
    let mut stale = info.clone();
    stale.process_start_ticks = Some("invalid".into());
    assert_eq!(
        stale.owner_running().unwrap_err().to_string(),
        "invalid process start ticks"
    );
    for stale in [
        PidLockInfo {
            uid: info.uid ^ 1,
            ..info.clone()
        },
        PidLockInfo {
            boot_id: Some("previous".into()),
            ..info.clone()
        },
        PidLockInfo {
            process_start_ticks: Some(u64::MAX.to_string()),
            ..info.clone()
        },
    ] {
        assert!(!stale.owner_running().unwrap());
    }
    assert_eq!(read_pid_lock(home.path()).unwrap(), Some(info));
    fs::remove_file(home.path().join("paseo.pid")).unwrap();
    lock.release().unwrap();
    let mut next = PidLock::acquire(home.path(), None).unwrap();
    next.release().unwrap();
    assert_eq!(read_pid_lock(home.path()).unwrap(), None);
}

#[test]
fn invalid_pid_and_replaced_lock_path_do_not_claim_or_remove_the_replacement() {
    for pid in [0, u32::MAX] {
        let error = process_identity(pid).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(error.to_string(), "invalid process identity PID");
    }
    let home = tempfile::tempdir().unwrap();
    let lock = PidLock::acquire(home.path(), None).unwrap();
    let path = home.path().join("paseo.pid");
    let original = File::open(&path).unwrap();
    fs::rename(&path, home.path().join("saved")).unwrap();
    fs::create_dir(&path).unwrap();
    assert!(!same_inode(&original, &path).unwrap());
    assert!(read_pid_lock(home.path()).is_err());
    drop(lock);
    assert!(path.is_dir());
    let plain = home.path().join("file");
    fs::write(&plain, b"unchanged").unwrap();
    assert_eq!(
        same_inode(&original, &plain.join("child"))
            .unwrap_err()
            .kind(),
        io::ErrorKind::NotADirectory
    );
    assert_eq!(fs::read(plain).unwrap(), b"unchanged");
}
