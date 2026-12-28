use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn queue_overflow_does_not_wrap_or_release_an_existing_reservation() {
    let queued = AtomicUsize::new(7);
    assert!(!reserve_queue_bytes(&queued, 11, 10));
    assert_eq!(queued.load(Ordering::Acquire), 7);
    assert!(!reserve_queue_bytes(&queued, usize::MAX, usize::MAX));
    assert_eq!(queued.load(Ordering::Acquire), 7);
    assert!(reserve_queue_bytes(&queued, 3, 10));
    assert_eq!(queued.load(Ordering::Acquire), 10);
}

#[tokio::test]
async fn rejected_limits_never_bind_and_unix_cleanup_observes_path_ownership() {
    let root = tempfile::tempdir().unwrap();
    let parent = root.path().join("sock");
    std::fs::create_dir(&parent).unwrap();
    let socket = parent.join("local");
    let credential = LocalCredential::from_token(&"A".repeat(43)).unwrap();
    let config = LocalTransportConfig {
        unix_socket: Some(socket.clone()),
        ..Default::default()
    };
    for invalid in [
        LocalTransportConfig {
            message_bytes: NonZeroUsize::new(16 * 1024 * 1024 + 1).unwrap(),
            ..config.clone()
        },
        LocalTransportConfig {
            handshake_timeout: Duration::ZERO,
            ..config.clone()
        },
        LocalTransportConfig {
            write_timeout: Duration::ZERO,
            ..config.clone()
        },
    ] {
        let Err(error) = LocalServer::bind(invalid, credential.clone()).await else {
            panic!("invalid transport admitted")
        };
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(error.to_string(), "invalid local transport limits");
        assert!(!socket.exists());
    }
    for replace_parent in [false, true] {
        let mut server = LocalServer::bind(config.clone(), credential.clone())
            .await
            .unwrap();
        let address = server.local_addr();
        std::fs::remove_file(&socket).unwrap();
        if replace_parent {
            std::fs::remove_dir(&parent).unwrap();
            std::fs::write(&parent, "replacement").unwrap();
            let err = server.shutdown().await.unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::NotADirectory);
            assert_eq!(std::fs::read_to_string(&parent).unwrap(), "replacement");
        } else {
            server.inject_accept_fault(io::Error::from_raw_os_error(libc::EBADF));
            let err = timeout(Duration::from_secs(5), server.wait_supervisor())
                .await
                .unwrap()
                .unwrap_err();
            assert_eq!(err.raw_os_error(), Some(libc::EBADF));
            assert!(server.accept().await.is_none());
            server.shutdown().await.unwrap();
        }
        drop(
            TcpListener::bind(address)
                .await
                .expect("TCP listener leaked"),
        );
    }
}
