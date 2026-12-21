#![cfg(target_os = "linux")]

use std::time::Duration;

use paseo_daemon::{
    lifecycle::{
        pid::{PidLock, read_pid_lock},
        service::{ForegroundConfig, run_foreground, run_foreground_with_ready},
        shutdown::{ShutdownCoordinator, ShutdownReason},
    },
    provider_runs::ProviderLaunchConfig,
};
use tokio::time::timeout;

fn config(home: &std::path::Path) -> ForegroundConfig {
    ForegroundConfig {
        home: home.to_owned(),
        listen: "127.0.0.1:0".parse().unwrap(),
        unix_socket: None,
        providers: ProviderLaunchConfig::default(),
        creations: Default::default(),
    }
}

#[tokio::test]
async fn ready_atomically_advertises_only_the_bound_unix_socket() {
    let home = tempfile::tempdir().unwrap();
    let socket = home.path().join("published.sock");
    let mut config = config(home.path());
    config.unix_socket = Some(socket.clone());
    let stopping = ShutdownCoordinator::default();
    let shutdown = stopping.clone();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(run_foreground_with_ready(config, shutdown, move |info| {
        tx.send(info.clone())
            .map_err(|_| std::io::Error::other("ready receiver dropped"))
    }));
    let info = timeout(Duration::from_secs(5), rx).await.unwrap().unwrap();
    assert_eq!(info.unix_socket.as_ref(), Some(&socket));
    let address: std::net::SocketAddr = info.listen.as_ref().unwrap().parse().unwrap();
    assert!(address.ip().is_loopback());
    assert_ne!(address.port(), 0);
    assert_ne!(address.port(), 6767);
    assert_eq!(read_pid_lock(home.path()).unwrap().as_ref(), Some(&info));
    let bytes = std::fs::read(home.path().join("paseo.pid")).unwrap();
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["unixSocket"], socket.to_str().unwrap());
    tokio::net::UnixStream::connect(&socket).await.unwrap();
    stopping.request(ShutdownReason::Sigterm);
    timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!socket.exists());
    assert!(read_pid_lock(home.path()).unwrap().is_none());
}

#[tokio::test]
async fn early_shutdown_is_retained_and_does_not_initialize_storage_or_publish_ready() {
    let home = tempfile::tempdir().unwrap();
    let stopping = ShutdownCoordinator::default();
    assert!(stopping.request(ShutdownReason::Sigterm));
    assert!(!stopping.request(ShutdownReason::Sigint));
    timeout(
        Duration::from_secs(5),
        run_foreground(config(home.path()), stopping),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(read_pid_lock(home.path()).unwrap().is_none());
    assert!(!home.path().join("agents").exists());
    assert!(!home.path().join("local-credential").exists());
    let rows = std::fs::read_to_string(home.path().join("daemon.log")).unwrap();
    let events: Vec<_> = rows
        .lines()
        .map(|line| {
            serde_json::from_str::<serde_json::Value>(line).unwrap()["event"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(events, ["started", "shutdown_requested", "stopped"]);
    drop(PidLock::acquire(home.path(), None).unwrap());
}

#[tokio::test]
async fn session_server_shutdown_failure_is_logged_with_its_stage() {
    use std::os::unix::fs::PermissionsExt;

    let home = tempfile::tempdir().unwrap();
    let socket_dir = home.path().join("socket-dir");
    std::fs::create_dir(&socket_dir).unwrap();
    let socket = socket_dir.join("daemon.sock");
    let mut config = config(home.path());
    config.unix_socket = Some(socket);
    let stopping = ShutdownCoordinator::default();
    let request_shutdown = stopping.clone();
    let ready_socket_dir = socket_dir.clone();
    let result = timeout(
        Duration::from_secs(10),
        run_foreground_with_ready(config, stopping, move |_| {
            std::fs::set_permissions(&ready_socket_dir, std::fs::Permissions::from_mode(0o500))?;
            request_shutdown.request(ShutdownReason::Sigterm);
            Ok(())
        }),
    )
    .await;
    std::fs::set_permissions(&socket_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    let result = result.unwrap();
    assert_eq!(
        result.unwrap_err().kind(),
        std::io::ErrorKind::PermissionDenied
    );
    let rows = std::fs::read_to_string(home.path().join("daemon.log")).unwrap();
    assert!(rows.contains("\"event\":\"shutdown_failed\""));
    assert!(rows.contains("\"failure_stage\":\"session_server_shutdown\""));
    assert!(rows.contains(&format!("\"failure_os_error\":{}", libc::EACCES)));
    assert!(!rows.contains("\"event\":\"stopped\""));
}

#[tokio::test]
async fn cleanup_initialization_failure_joins_server_and_removes_unix_socket_before_pid_release() {
    let home = tempfile::tempdir().unwrap();
    let socket = home.path().join("daemon.sock");
    let mut config = config(home.path());
    config.unix_socket = Some(socket.clone());
    config.creations.interval = Duration::ZERO;
    let error = timeout(
        Duration::from_secs(5),
        run_foreground(config, ShutdownCoordinator::default()),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert!(read_pid_lock(home.path()).unwrap().is_none());
    assert!(!socket.exists());
    let rows = std::fs::read_to_string(home.path().join("daemon.log")).unwrap();
    assert!(rows.contains("startup_failed") && rows.contains("shutdown_failed"));
    assert!(rows.contains("\"failure_stage\":\"creation_cleanup_start\""));
    assert!(!rows.contains("\"event\":\"stopped\""));
    // Both listener inode and ownership must be reusable on return, with no
    // detached cleanup capable of unlinking a replacement's Unix socket.
    let _replacement = tokio::net::UnixListener::bind(&socket).unwrap();
    drop(PidLock::acquire(home.path(), None).unwrap());
    tokio::task::yield_now().await;
    assert!(socket.exists());
}
