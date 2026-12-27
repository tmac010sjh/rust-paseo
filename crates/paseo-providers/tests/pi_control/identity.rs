use super::*;
use paseo_providers::{
    PiSession, PiTurn,
    startup::{StartupCategory, StartupStage},
};
use serde_json::json;
use std::path::Path;

async fn open(root: &Path) -> PiSession {
    let mut config = SessionConfig::new(root, root, "one use only");
    config.session_file = Some(root.join("offline.jsonl"));
    config.model = Some("fixture/model".into());
    config.env.insert("FIXTURE_TAG".into(), "launch".into());
    PiProvider::new(
        concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/pi_identity.py"),
        config.clone(),
        ProviderLimits {
            shutdown_grace: Duration::from_secs(2),
            ..Default::default()
        },
    )
    .unwrap()
    .open_session(config)
    .await
    .unwrap()
}

async fn failed(turn: &mut PiTurn, error: &ProviderError) {
    assert_eq!(
        turn.recv().await,
        Some(ProviderEvent::Error {
            message: error.to_string()
        })
    );
    assert_eq!(
        turn.recv().await,
        Some(ProviderEvent::TurnEnd {
            status: TurnStatus::Failed
        })
    );
    assert_eq!(turn.recv().await, None);
    assert!(turn.prompt_identity().borrow().is_none());
}

#[tokio::test]
async fn invalid_identity_fails_an_admitted_turn_and_reaps_the_peer_without_replay() {
    for case in ["empty", "too-long"] {
        let dir = tempfile::tempdir().unwrap();
        timeout(Duration::from_secs(20), async {
            let mut session = open(dir.path()).await;
            let mut turn = session.send(case).await.unwrap();
            turn.wait_started().await.unwrap();
            failed(
                &mut turn,
                &ProviderError::Protocol("Invalid Pi prompt identity".into()),
            )
            .await;
            let exit = session.close().await.unwrap();
            assert_eq!(exit.status, TurnStatus::Failed);
            let evidence = session.startup_failure(&ProviderError::Timeout);
            assert_eq!(evidence.category, StartupCategory::Protocol);
            assert_eq!(evidence.stage, StartupStage::FirstTurn);
            assert_eq!(evidence.exit_code, exit.exit_code);
            assert!(matches!(
                session.send("retry").await,
                Err(ProviderError::TaskStopped)
            ));
            assert_eq!(
                fs::read_to_string(dir.path().join("commands")).unwrap(),
                "get_state open-state\nprompt rpc-1\n"
            );
            #[cfg(target_os = "linux")]
            assert!(!Path::new(&format!("/proc/{}", session.pid())).exists());
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn rejected_clear_keeps_the_first_identity_and_only_close_sends_abort() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    timeout(Duration::from_secs(20), async {
        let mut session = open(root).await;
        assert!(matches!(session.describe_persistence(), Err(ProviderError::Config(msg)) if msg == "Pi has no session identity"));
        session.inspect().await.unwrap();
        let handle = session.describe_persistence().unwrap();
        assert_eq!(serde_json::to_value(&handle).unwrap(), json!({
            "provider":"pi", "sessionId":"local", "nativeHandle":root.join("offline.jsonl"),
            "metadata":{"model":"fixture/model", "thinkingOptionId":"medium", "cwd":root}
        }));
        let resume = SessionConfig::from_resume(&handle, root.join("fresh")).unwrap();
        assert!(resume.prompt.is_empty() && resume.env.is_empty());
        assert_eq!(resume.home, root.join("fresh"));
        assert_eq!(resume.cwd, root);
        assert_eq!(resume.session_file, Some(root.join("offline.jsonl")));
        assert_eq!(resume.model.as_deref(), Some("fixture/model"));
        assert_eq!(resume.thinking.as_deref(), Some("medium"));
        let mut rejected = session.send("reject").await.unwrap();
        let declined = ProviderError::Rpc("declined".into());
        assert_eq!(rejected.wait_started().await, Err(declined.clone()));
        failed(&mut rejected, &declined).await;
        let mut active = session.send("limit").await.unwrap();
        active.wait_started().await.unwrap();
        assert_eq!(session.interrupt().await, Err(ProviderError::Rpc("queue locked".into())));
        session.steer("resume").await.unwrap();
        assert_eq!(active.recv().await, Some(ProviderEvent::TurnEnd {status:TurnStatus::Completed}));
        assert_eq!(active.recv().await, None);
        assert_eq!(*active.prompt_identity().borrow(), Some("🌐".repeat(256)));
        let commands = root.join("commands");
        let expected = "get_state open-state\nget_state rpc-1\nprompt rpc-2\nprompt rpc-3\nclear_queue rpc-4\nsteer rpc-5\n";
        assert_eq!(fs::read_to_string(&commands).unwrap(), expected);
        for _ in 0..2 {
            let exit = session.close().await.unwrap();
            assert_eq!(exit.status, TurnStatus::Canceled);
            assert_eq!(exit.exit_code, Some(0));
        }
        assert_eq!(fs::read_to_string(commands).unwrap(), format!("{expected}abort cancel\n"));
        let evidence = session.startup_failure(&ProviderError::Timeout);
        assert_eq!(evidence.category, StartupCategory::Timeout);
        assert_eq!(evidence.exit_code, Some(0));
        #[cfg(target_os = "linux")]
        assert!(!Path::new(&format!("/proc/{}", session.pid())).exists());
    }).await.unwrap();
}

#[test]
fn resume_requires_a_pi_handle_and_independent_absolute_paths() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let valid = json!({"provider":"pi", "sessionId":"local", "nativeHandle":root.join("offline.jsonl"), "metadata":{"cwd":root}});
    for (field, value, rejection) in [
        ("/provider", "claude", "resume handle is not for Pi"),
        (
            "/nativeHandle",
            "",
            "Pi resume requires a native session file",
        ),
        ("/nativeHandle", "f", "Pi resume paths must be absolute"),
        ("/metadata/cwd", "d", "Pi resume paths must be absolute"),
        ("/metadata", "", "Pi resume requires an explicit cwd"),
    ] {
        let mut input = valid.clone();
        *input.pointer_mut(field).unwrap() = if field == "/metadata" {
            json!({})
        } else {
            json!(value)
        };
        let handle = serde_json::from_value(input).unwrap();
        assert!(
            matches!(SessionConfig::from_resume(&handle, root), Err(ProviderError::Config(msg)) if msg == rejection)
        );
    }
    assert_eq!(fs::read_dir(root).unwrap().count(), 0);
}
