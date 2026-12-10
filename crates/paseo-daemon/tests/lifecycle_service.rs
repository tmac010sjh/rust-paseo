#![cfg(target_os = "linux")]

use std::time::Duration;

use paseo_daemon::{
    lifecycle::{
        pid::{PidLock, read_pid_lock},
        service::{ForegroundConfig, run_foreground},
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
    assert!(!rows.contains("\"event\":\"stopped\""));
    // Both listener inode and ownership must be reusable on return, with no
    // detached cleanup capable of unlinking a replacement's Unix socket.
    let _replacement = tokio::net::UnixListener::bind(&socket).unwrap();
    drop(PidLock::acquire(home.path(), None).unwrap());
    tokio::task::yield_now().await;
    assert!(socket.exists());
}
