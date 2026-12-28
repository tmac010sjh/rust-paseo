use super::*;
use std::{fs, io, net::TcpListener};

#[tokio::test]
async fn invalid_foreground_configuration_fails_before_storage_or_listeners() {
    let home = tempfile::tempdir().unwrap();
    for case in 0..4 {
        let mut cfg = config(home.path());
        match case {
            0 => cfg.home = "relative".into(),
            1 => cfg.listen = "192.0.2.1:0".parse().unwrap(),
            2 => cfg.mcp_listen = Some("192.0.2.1:0".parse().unwrap()),
            _ => cfg.unix_socket = Some("relative.sock".into()),
        }
        let error = run_foreground_with_ready(cfg, ShutdownCoordinator::default(), |_| {
            panic!("published invalid config")
        })
        .await
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(error.to_string(), "invalid daemon home or listener");
        assert!(fs::read_dir(home.path()).unwrap().next().is_none());
    }
}

#[tokio::test]
async fn failed_mcp_bind_cleanup_start_or_ready_callback_drains_listeners_and_logs_once() {
    for stage in [
        "mcp_listener_bind",
        "creation_cleanup_start",
        "readiness_publish",
    ] {
        let home = tempfile::tempdir().unwrap();
        let socket = home.path().join("daemon.sock");
        let mut cfg = config(home.path());
        cfg.unix_socket = Some(socket.clone());
        let held = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let mcp = held.local_addr().unwrap();
        cfg.mcp_listen = Some(mcp);
        let held = (stage == "mcp_listener_bind").then_some(held);
        if stage == "creation_cleanup_start" {
            cfg.creations.interval = Duration::ZERO;
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        let error = timeout(
            Duration::from_secs(20),
            run_foreground_with_ready(cfg, ShutdownCoordinator::default(), move |info| {
                tx.send(info.listen.clone().unwrap()).unwrap();
                Err(io::Error::new(io::ErrorKind::BrokenPipe, "ready sink gone"))
            }),
        )
        .await
        .unwrap()
        .unwrap_err();
        let kind = match stage {
            "mcp_listener_bind" => io::ErrorKind::AddrInUse,
            "creation_cleanup_start" => io::ErrorKind::InvalidInput,
            _ => io::ErrorKind::BrokenPipe,
        };
        assert_eq!(error.kind(), kind, "{stage}");
        if stage == "readiness_publish" {
            let address = rx.await.unwrap();
            drop(TcpListener::bind(address).unwrap());
        } else {
            assert!(rx.await.is_err());
        }
        drop(held);
        drop(TcpListener::bind(mcp).unwrap());
        assert!(!socket.exists());
        assert!(read_pid_lock(home.path()).unwrap().is_none());
        drop(PidLock::acquire(home.path(), None).unwrap());
        let logs = fs::read_to_string(home.path().join("daemon.log")).unwrap();
        assert_eq!(logs.matches("\"event\":\"shutdown_failed\"").count(), 1);
        assert!(logs.contains(&format!("\"failure_stage\":\"{stage}\"")));
        assert!(!logs.contains("\"event\":\"stopped\""));
        assert!(!logs.contains("ready sink gone"));
    }
}
