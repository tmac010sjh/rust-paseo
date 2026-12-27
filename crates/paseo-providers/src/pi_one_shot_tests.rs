use super::*;
use std::time::Duration;

#[tokio::test]
async fn event_receiver_and_watch_closure_both_stop_event_forwarding() {
    let (trigger, mut cancel) = watch::channel(false);
    let (tx, mut rx) = mpsc::channel(1);
    let event = ProviderEvent::Error {
        message: "offline".into(),
    };
    drop(trigger);
    assert!(!emit(&tx, &mut cancel, vec![event.clone()]).await);
    assert!(matches!(
        rx.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    let (_trigger, mut cancel) = watch::channel(false);
    drop(rx);
    assert!(!emit(&tx, &mut cancel, vec![event]).await);
}

#[tokio::test]
async fn one_shot_drain_keeps_complete_frames_and_the_original_exit_code() {
    let home = tempfile::tempdir().unwrap();
    for (frame, limit, expected) in [
        ("{}\n", 3, Ok(Some(json!({})))),
        ("{}\n", 2, Err(ProviderError::FrameTooLarge)),
        ("{}", 2, Ok(Some(json!({})))),
        ("{", 2, Err(ProviderError::InvalidFrame)),
        (" \t", 2, Ok(None)),
    ] {
        let launch = PiLaunch {
            executable: "/bin/sh".into(),
            args: ["-c", r#"printf '%s' "$1"; exit 17"#, "offline", frame]
                .map(std::ffi::OsString::from)
                .into(),
            cwd: home.path().into(),
            env: [(
                "HOME".to_string(),
                home.path().to_string_lossy().into_owned(),
            )]
            .into(),
            supervisor: None,
        };
        let mut process = PiProcess::spawn(
            &launch,
            &ProviderLimits {
                max_frame_bytes: limit,
                ..Default::default()
            },
        )
        .unwrap();
        let pid = process.pid().unwrap();
        // Wait for a real exit without consuming stdout, then read the pipe.
        timeout(Duration::from_secs(5), async {
            loop {
                match process.before_shutdown(ProviderError::Timeout) {
                    ProviderError::Timeout => tokio::time::sleep(Duration::from_millis(5)).await,
                    ProviderError::EarlyExit(Some(17)) => break,
                    other => panic!("unexpected exit: {other:?}"),
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(process.pid(), Err(ProviderError::EarlyExit(Some(17))));
        assert_eq!(process.next().await, expected);
        if expected.is_ok() {
            assert_eq!(process.next().await.unwrap(), None);
        }
        assert_eq!(
            process.shutdown(true, Duration::from_secs(1)).await,
            Some(17)
        );
        #[cfg(target_os = "linux")]
        assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
    }
}

#[tokio::test]
async fn cancellation_unblocks_a_handshake_failure_behind_a_full_event_queue() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = SessionConfig::new(dir.path(), dir.path(), "must not reach peer");
    config.mode = PiMode::Rpc;
    let limits = ProviderLimits {
        request_timeout: Duration::from_millis(250),
        shutdown_grace: Duration::from_secs(4),
        ..Default::default()
    };
    let launch = PiLaunch {
        executable: "/bin/sh".into(),
        args: [
            "-c",
            r#"
            IFS= read -r request || exit 1
            echo "$request" > request
            echo '{"type":"response","id":"initial-state","success":false,"error":"offline"}'
            IFS= read -r command || exit 2
            echo "$command" > command
            exit 19
        "#,
        ]
        .map(std::ffi::OsString::from)
        .into(),
        cwd: dir.path().into(),
        env: [("HOME".into(), dir.path().to_string_lossy().into_owned())].into(),
        supervisor: None,
    };
    let process = PiProcess::spawn(&launch, &limits).unwrap();
    let pid = process.pid().unwrap();
    let (trigger, cancel) = watch::channel(false);
    let (info, _state) = watch::channel(RuntimeInfo::default());
    let (tx, mut rx) = mpsc::channel(1);
    let queued = ProviderEvent::Text {
        text: "already queued".into(),
        content_index: 0,
    };
    tx.try_send(queued.clone()).unwrap();
    // Keep polling past the RPC deadline. Both a rejection and a timeout
    // must wait for space in the FIFO without getting as far as a prompt.
    let deadline = limits.request_timeout * 2;
    let run = drive(process, config, limits, tx, cancel, info);
    tokio::pin!(run);
    assert!(timeout(deadline, &mut run).await.is_err());
    trigger.send_replace(true);
    let exit = timeout(Duration::from_secs(8), run).await.unwrap().unwrap();
    assert_eq!(
        exit,
        SessionExit {
            status: TurnStatus::Canceled,
            exit_code: Some(19)
        }
    );
    assert_eq!(rx.recv().await, Some(queued));
    assert_eq!(rx.recv().await, None);
    let wire = |name: &str| {
        serde_json::from_slice::<serde_json::Value>(&std::fs::read(dir.path().join(name)).unwrap())
            .unwrap()
    };
    assert_eq!(
        wire("request"),
        json!({"type":"get_state","id":"initial-state"})
    );
    assert_eq!(wire("command"), json!({"type":"abort","id":"cancel"}));
    #[cfg(target_os = "linux")]
    assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
}
