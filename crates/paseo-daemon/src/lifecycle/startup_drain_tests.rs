//! Stop after the early check or invalidate readiness publication. The
//! listener and cleanup worker must finish before ownership is released.
use super::*;
use crate::lifecycle::shutdown::ShutdownReason;
use futures_util::FutureExt;
use std::{fs, time::Duration};

#[tokio::test]
async fn shutdown_and_lost_pid_during_startup_never_publish_ready() {
    for stop in [true, false] {
        let home = tempfile::tempdir().unwrap();
        let socket = home.path().join("startup.sock");
        let path = home.path().join("paseo.pid");
        let pid = Arc::new(Mutex::new(PidLock::acquire(home.path(), None).unwrap()));
        let metrics = Arc::new(RuntimeMetrics::default());
        metrics.advance(Phase::Recovering);
        let logs = LogWorker::start(
            home.path(),
            "test".into(),
            Default::default(),
            metrics.clone(),
        )
        .await
        .unwrap();
        let log = logs.handle();
        let shutdown = ShutdownCoordinator::default();
        let config = ForegroundConfig {
            home: home.path().into(),
            unix_socket: Some(socket.clone()),
            listen: "127.0.0.1:0".parse().unwrap(),
            mcp_listen: Some("127.0.0.1:0".parse().unwrap()),
            providers: ProviderLaunchConfig::default(),
            creations: Default::default(),
        };
        let (ready, mut signal) = tokio::sync::oneshot::channel();
        let mut serving =
            std::pin::pin!(serve(config, &shutdown, &metrics, &log, &pid, move |_| {
                let _ = ready.send(());
                Ok(())
            }));
        // First poll reaches the asynchronous dispatcher open on this
        // single-thread runtime, after the initial shutdown check.
        assert!(serving.as_mut().now_or_never().is_none());
        if stop {
            assert!(shutdown.request(ShutdownReason::Rpc));
            assert!(!shutdown.request(ShutdownReason::Internal));
        } else {
            fs::rename(&path, home.path().join("prior")).unwrap();
            fs::write(&path, b"replacement").unwrap();
        }
        let result = tokio::time::timeout(Duration::from_secs(15), serving)
            .await
            .unwrap();
        if stop {
            assert!(result.is_ok());
        } else {
            let error = result.err().expect("published with lost PID");
            assert_eq!(error.stage, "server_identity_publish");
            assert_eq!(error.error.kind(), io::ErrorKind::AlreadyExists);
        }
        assert!(matches!(
            signal.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        ));
        assert!(!socket.exists());
        let _rebound = std::os::unix::net::UnixListener::bind(&socket).unwrap();
        assert_eq!(metrics.health_response().0, 503);
        assert!(pid.lock().unwrap().info().listen.is_none());
        logs.shutdown().await.unwrap();
        release_pid(pid.clone()).await.unwrap();
        if !stop {
            assert_eq!(fs::read(&path).unwrap(), b"replacement");
            fs::remove_file(&path).unwrap();
        }
        assert!(!path.exists());
        PidLock::acquire(home.path(), None)
            .unwrap()
            .release()
            .unwrap();
    }
}
