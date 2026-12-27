use super::*;
use paseo_providers::{
    ProcessSupervisor,
    startup::{StartupCategory, StartupStage},
};

fn supervised() -> Peer {
    let mut peer = Peer::new(ProviderKind::Codex, "closed-input");
    peer.spec.supervisor = Some(ProcessSupervisor {
        executable: "/usr/bin/python3".into(),
        args: vec![
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/codex_launcher.py"
            )
            .into(),
            "one argument".into(),
        ],
    });
    peer.spec.binary = "/usr/bin/python3".into();
    peer.spec.args = vec![
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/codex_compact.py"
        )
        .into(),
    ];
    peer.spec.handshake_timeout = Duration::from_secs(10);
    peer
}

fn check_launch(peer: &Peer) -> u32 {
    let receipt: Value =
        serde_json::from_slice(&fs::read(peer.file("launch.json")).unwrap()).unwrap();
    assert_eq!(
        receipt["args"],
        json!([
            "one argument",
            "--",
            peer.spec.binary,
            peer.spec.args[0],
            "app-server"
        ])
    );
    let pid = u32::try_from(receipt["pid"].as_u64().unwrap()).unwrap();
    #[cfg(target_os = "linux")]
    assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
    pid
}

#[tokio::test]
async fn failed_supervised_exec_preserves_errno_without_disclosing_the_executable() {
    let mut peer = supervised();
    peer.spec.binary = peer.file("missing offline executable");
    let mut session = peer.spawn().await;
    let Some(Event::SessionFailed { message }) =
        timeout(Duration::from_secs(15), session.events.recv())
            .await
            .unwrap()
    else {
        panic!("expected failure before readiness")
    };
    let report = session.close().await.unwrap();
    assert!(report.processes_reaped);
    assert_eq!(report.pending_count, 0);
    assert_eq!(report.error.as_deref(), Some(message.as_str()));
    let failure = report.startup_failure.unwrap();
    assert_eq!(failure.stage, StartupStage::Spawn);
    assert_eq!(failure.category, StartupCategory::SpawnFailed);
    assert_eq!(
        failure.cause,
        format!("NotFound (os error Some({}))", libc::ENOENT)
    );
    assert!(failure.stderr.is_empty());
    assert!(!message.contains("missing offline executable"));
    assert!(session.latest_persistence().is_none());
    assert!(session.events.recv().await.is_none());
    check_launch(&peer);
    assert!(!peer.file("wire.jsonl").exists());
}

#[tokio::test]
async fn closed_native_input_fails_history_and_reaps_launcher_after_second_term() {
    let peer = supervised();
    let mut session = peer.spawn().await;
    let handle = ready(&mut session).await;
    assert_eq!(handle.native_id, "thread");
    assert_eq!(
        timeout(Duration::from_secs(10), session.read_prompt_history())
            .await
            .unwrap(),
        Err(PromptHistoryFailure::Unavailable)
    );
    let error = format!(
        "protocol: stdin: {}",
        std::io::Error::from_raw_os_error(libc::EPIPE)
    );
    assert_eq!(
        next(&mut session).await,
        Event::SessionFailed {
            message: error.clone()
        }
    );
    let report = session.close().await.unwrap();
    assert!(report.processes_reaped);
    assert_eq!(report.code, Some(21));
    assert_eq!(report.error, Some(error));
    assert_eq!(report.pending_count, 0);
    let failure = report.startup_failure.unwrap();
    assert_eq!(failure.stage, StartupStage::FirstTurn);
    assert_eq!(failure.category, StartupCategory::Protocol);
    assert_eq!(failure.exit_code, Some(21));
    assert!(session.events.recv().await.is_none());
    assert_eq!(session.latest_persistence(), Some(handle));
    assert_eq!(
        check_launch(&peer).to_string(),
        fs::read_to_string(peer.file("pid")).unwrap()
    );
    assert_eq!(
        fs::read_to_string(peer.file("signals")).unwrap(),
        "TERM\nTERM\n"
    );
    let methods: Vec<_> = fs::read_to_string(peer.file("wire.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap()["method"].clone())
        .collect();
    assert_eq!(methods, ["initialize", "initialized", "thread/start"]);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn inherited_writers_bound_the_drain_without_overwriting_a_native_exit() {
    for inherited in [false, true] {
        let (peer, mut session) = open("exit-history").await;
        let pid = fs::read_to_string(peer.file("pid"))
            .unwrap()
            .parse::<u32>()
            .unwrap();
        let process = std::path::PathBuf::from(format!("/proc/{pid}"));
        // Like a descendant keeping both pipes open. Hold these through close
        // so the actor cannot rely on EOF from either descriptor to finish.
        let held = inherited.then(|| {
            [1, 2].map(|fd| {
                fs::OpenOptions::new()
                    .write(true)
                    .open(process.join(format!("fd/{fd}")))
                    .unwrap()
            })
        });
        let expected = if inherited {
            "process stdout drain deadline exceeded"
        } else {
            "protocol: provider process exited with code 29"
        };
        assert_eq!(
            timeout(Duration::from_secs(10), session.read_prompt_history())
                .await
                .unwrap(),
            Err(PromptHistoryFailure::Unavailable)
        );
        assert_eq!(
            next(&mut session).await,
            Event::SessionFailed {
                message: expected.into()
            }
        );
        let exit = timeout(Duration::from_secs(5), session.close())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(exit.code, Some(29));
        assert_eq!(exit.error.as_deref(), Some(expected));
        assert!(exit.processes_reaped);
        assert_eq!(exit.pending_count, 0);
        let cause = exit.startup_failure.unwrap();
        assert_eq!(cause.stage, StartupStage::FirstTurn);
        assert_eq!(cause.category, StartupCategory::Exited);
        assert_eq!(cause.exit_code, Some(29));
        assert!(cause.stderr.is_empty());
        assert!(!process.try_exists().unwrap());
        assert!(session.events.recv().await.is_none());
        drop(held);
        let methods: Vec<_> = fs::read_to_string(peer.file("wire.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap()["method"].clone())
            .collect();
        assert_eq!(
            methods,
            ["initialize", "initialized", "thread/start", "thread/read"]
        );
    }
}
