#![cfg(target_os = "linux")]
use paseo_providers::{
    AgentProvider, PiProvider, PiTurn, ProviderEvent, ProviderLimits, SessionConfig, TurnStatus,
};
use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, time::Duration};
use tokio::time::{sleep, timeout};

async fn trigger_emfile_and_check_bounded_recovery(provider: &PiProvider, config: &SessionConfig) {
    struct RestoreLimit(libc::rlimit);
    impl Drop for RestoreLimit {
        fn drop(&mut self) {
            unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &self.0) };
        }
    }

    let mut original = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    assert_eq!(
        unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut original) },
        0
    );
    let restore = RestoreLimit(original);
    let before = open_fd_count();
    let constrained = original.rlim_cur.min((before + 8) as libc::rlim_t);
    let lowered = libc::rlimit {
        rlim_cur: constrained,
        rlim_max: original.rlim_max,
    };
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &lowered) }, 0);

    let mut held = Vec::new();
    loop {
        match fs::File::open("/dev/null") {
            Ok(file) => held.push(file),
            Err(error) => {
                assert_eq!(error.raw_os_error(), Some(libc::EMFILE));
                break;
            }
        }
    }
    // Leave enough space for a partial pipe setup but not all three pipes.
    assert!(held.len() >= 3);
    held.truncate(held.len() - 3);
    let error = provider
        .open_session(config.clone())
        .await
        .err()
        .expect("provider spawn must fail at the exhausted descriptor limit");
    assert!(
        error.to_string().contains("Some(24)")
            && error
                .to_string()
                .contains(&format!("fd_exhaustion nofile_soft={constrained} ")),
        "EMFILE should be diagnosable through startup evidence: {error}"
    );

    // Restore all resources first: only the shared cooldown can reject these.
    drop(held);
    drop(restore);
    assert_eq!(open_fd_count(), before, "partial pipe setup leaked FDs");
    for _ in 0..32 {
        let error = provider
            .open_session(config.clone())
            .await
            .err()
            .expect("follow-up spawn should be rejected during EMFILE cooldown");
        assert!(
            error.to_string().contains("Some(24)") && error.to_string().contains("fd_exhaustion"),
            "{error}"
        );
    }
    assert_eq!(open_fd_count(), before);
    sleep(Duration::from_millis(1_050)).await;
    let mut session = provider
        .open_session(config.clone())
        .await
        .expect("provider spawn should recover after cooldown and descriptor release");
    session.close().await.unwrap();
}

fn open_fd_count() -> usize {
    fs::read_dir("/proc/self/fd").unwrap().count()
}

async fn assert_terminal(turn: &mut PiTurn, expected: TurnStatus) {
    timeout(Duration::from_secs(3), async {
        while let Some(event) = turn.recv().await {
            if let ProviderEvent::TurnEnd { status } = event {
                assert_eq!(status, expected);
                return;
            }
        }
        panic!("no terminal event");
    })
    .await
    .unwrap();
}

// Child exit and reader task destructors may finish just after close().
async fn assert_released(baseline: usize, path: &str) {
    timeout(Duration::from_secs(2), async {
        while open_fd_count() > baseline {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{path} left FDs open: {baseline} -> {}", open_fd_count()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_provider_success_failure_and_cancel_release_child_pipes_and_fds() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    fs::create_dir(&home).unwrap();
    let executable = root.path().join("fake-pi");
    fs::write(&executable, include_bytes!("fixtures/fake_pi.py")).unwrap();
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();

    let mut config = SessionConfig::new(root.path().to_path_buf(), home, "");
    config.env.insert(
        "FAKE_FIXTURE".into(),
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/stream.jsonl")
            .to_string_lossy()
            .into_owned(),
    );
    let provider = PiProvider::new(
        executable,
        config.clone(),
        ProviderLimits {
            request_timeout: Duration::from_secs(3),
            shutdown_grace: Duration::from_millis(50),
            ..ProviderLimits::default()
        },
    )
    .unwrap();

    // Exercise actual EMFILE (RLIMIT is restored by an RAII guard) before the
    // repeated ordinary lifecycle pressure below.
    config.env.insert("FAKE_PI_CASE".into(), "multi".into());
    trigger_emfile_and_check_bounded_recovery(&provider, &config).await;

    // Let the test runtime initialize its background descriptors before taking
    // the baseline; this integration test runs in its own test process.
    sleep(Duration::from_millis(50)).await;
    let baseline = open_fd_count();
    for _ in 0..12 {
        config.env.insert("FAKE_PI_CASE".into(), "multi".into());
        let mut session = provider.open_session(config.clone()).await.unwrap();
        assert!(open_fd_count() >= baseline + 3);
        let mut turn = session.send("offline").await.unwrap();
        assert_terminal(&mut turn, TurnStatus::Completed).await;
        session.close().await.unwrap();
        assert_released(baseline, "successful turn").await;

        // Failed handshake must join its stderr/stdout readers and child.
        config
            .env
            .insert("FAKE_PI_CASE".into(), "bad_handshake".into());
        assert!(provider.open_session(config.clone()).await.is_err());
        assert_released(baseline, "failed handshake").await;

        // An explicit provider process exit must not retain child pipes either.
        config.env.insert("FAKE_PI_CASE".into(), "crash".into());
        let mut session = provider.open_session(config.clone()).await.unwrap();
        let mut turn = session.send("crash").await.unwrap();
        assert_terminal(&mut turn, TurnStatus::Failed).await;
        session.close().await.unwrap();
        drop(turn);
        assert_released(baseline, "provider exit").await;

        // Cooperative cancellation followed by shutdown must release the pipes.
        config.env.insert("FAKE_PI_CASE".into(), "multi".into());
        let mut session = provider.open_session(config.clone()).await.unwrap();
        let mut turn = session.send("hang").await.unwrap();
        timeout(Duration::from_secs(2), turn.wait_started())
            .await
            .unwrap()
            .unwrap();
        session.interrupt().await.unwrap();
        assert_terminal(&mut turn, TurnStatus::Canceled).await;
        session.close().await.unwrap();
        drop(turn);
        assert_released(baseline, "active turn cancellation").await;
    }
}
