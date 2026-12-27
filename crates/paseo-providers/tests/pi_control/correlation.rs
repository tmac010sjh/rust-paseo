use paseo_providers::{
    AgentProvider, PiProvider, ProviderError, ProviderEvent, SessionConfig, TurnStatus,
};
use std::{fs, time::Duration};
use tokio::time::timeout;

fn provider(config: &SessionConfig) -> PiProvider {
    PiProvider::new(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/pi_correlation.py"
        ),
        config.clone(),
        Default::default(),
    )
    .unwrap()
}

#[tokio::test]
async fn unrelated_responses_cannot_mask_a_rejected_prompt_or_replace_runtime_state() {
    let dir = tempfile::tempdir().unwrap();
    let config = SessionConfig::new(dir.path(), dir.path(), "reject");
    let mut stream = provider(&config).start_session(config).await.unwrap();
    timeout(Duration::from_secs(10), async {
        assert_eq!(
            stream.recv().await,
            Some(ProviderEvent::Error {
                message: "Pi prompt rejected".into()
            })
        );
        assert_eq!(
            stream.recv().await,
            Some(ProviderEvent::TurnEnd {
                status: TurnStatus::Failed
            })
        );
        assert_eq!(stream.recv().await, None);
        assert_eq!(
            stream.runtime_info().thinking_option_id.as_deref(),
            Some("high")
        );
        assert_eq!(stream.wait().await.unwrap().status, TurnStatus::Failed);
        assert_eq!(stream.close().await.unwrap().status, TurnStatus::Failed);
        assert_eq!(
            fs::read_to_string(dir.path().join("received")).unwrap(),
            "get_state initial-state\nprompt prompt\n"
        );
        #[cfg(target_os = "linux")]
        assert!(!std::path::Path::new(&format!("/proc/{}", stream.pid())).exists());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn late_negative_ack_stays_with_its_original_turn_and_rewind_waits_for_matching_notify() {
    let dir = tempfile::tempdir().unwrap();
    let config = SessionConfig::new(dir.path(), dir.path(), "");
    let mut session = provider(&config).open_session(config).await.unwrap();
    timeout(Duration::from_secs(10), async {
        let pid = session.pid();
        let completed = Some(ProviderEvent::TurnEnd {
            status: TurnStatus::Completed,
        });
        let mut first = session.send("early").await.unwrap();
        assert_eq!(first.recv().await, completed);
        assert_eq!(first.recv().await, None);
        let mut next = session.send("next").await.unwrap();
        assert_ne!(first.id(), next.id());
        assert_eq!(
            first.wait_started().await,
            Err(ProviderError::Rpc("Pi command rejected".into()))
        );
        assert_eq!(
            next.wait_started().await,
            Err(ProviderError::Rpc("Pi prompt started no turn".into()))
        );
        assert_eq!(next.recv().await, completed);
        assert_eq!(next.recv().await, None);
        assert!(next.prompt_identity().borrow().is_none());
        assert_eq!(
            session
                .control()
                .rewind_conversation("entry")
                .await
                .unwrap(),
            serde_json::json!({"kind":"at_target"})
        );
        assert_eq!(
            fs::read_to_string(dir.path().join("received")).unwrap(),
            "get_state open-state\nprompt rpc-1\nprompt rpc-2\nprompt rpc-3\n"
        );
        assert_eq!(session.close().await.unwrap().status, TurnStatus::Canceled);
        #[cfg(target_os = "linux")]
        assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
    })
    .await
    .unwrap();
}
