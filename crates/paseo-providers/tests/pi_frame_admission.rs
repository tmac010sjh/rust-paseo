//! A local frame rejection must not poison a persistent Pi transport.
use std::{fs, os::unix::fs::PermissionsExt, time::Duration};

use paseo_providers::{
    AgentProvider, PiProvider, PiTurn, ProviderError, ProviderEvent, ProviderLimits, SessionConfig,
    TurnStatus,
};
use serde_json::{Value, json};

async fn assert_stream(mut turn: PiTurn, expected: &str, status: TurnStatus) {
    // The offline peer sends no responseId and one delta at index zero.
    assert_eq!(
        turn.recv().await,
        Some(ProviderEvent::Text {
            content_index: 0,
            text: expected.into(),
        })
    );
    assert_eq!(turn.recv().await, Some(ProviderEvent::TurnEnd { status }));
    assert_eq!(turn.recv().await, None);
}

#[tokio::test]
async fn oversized_prompt_rewind_and_steer_do_not_consume_a_turn_or_replace_the_child() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path();
    let peer = root.join("offline-pi");
    fs::write(&peer, include_bytes!("fixtures/fake_pi.py")).unwrap();
    fs::set_permissions(&peer, fs::Permissions::from_mode(0o700)).unwrap();
    let mut config = SessionConfig::new(root, root, "");
    config.env.insert("FAKE_PI_CASE".into(), "multi".into());
    for (key, file) in [
        ("FAKE_SPAWN_LOG", "spawns"),
        ("FAKE_PROMPT_LOG", "prompts"),
        ("FAKE_ABORT_LOG", "aborts"),
    ] {
        config
            .env
            .insert(key.into(), root.join(file).to_str().unwrap().into());
    }
    let limits = ProviderLimits {
        max_frame_bytes: 512,
        ..ProviderLimits::default()
    };
    let provider = PiProvider::new(peer, config.clone(), limits).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut session = provider.open_session(config).await.unwrap();
        let pid = session.pid();
        // Raw strings fit; JSON escaping and the rewind command's base64 do not.
        let escaped = "\"".repeat(300);
        assert_eq!(
            session.send(&escaped).await.err(),
            Some(ProviderError::FrameTooLarge)
        );
        assert_eq!(
            session.control().rewind_conversation("x".repeat(400)).await,
            Err(ProviderError::FrameTooLarge)
        );

        let mut active = session.send("hang").await.unwrap();
        active.wait_started().await.unwrap();
        assert_eq!(
            session.steer(escaped).await,
            Err(ProviderError::FrameTooLarge)
        );
        assert!(!root.join("aborts").try_exists().unwrap());
        session.interrupt().await.unwrap();
        assert_stream(active, "hang", TurnStatus::Canceled).await;

        let mut next = session.send("after").await.unwrap();
        next.wait_started().await.unwrap();
        assert_stream(next, "after", TurnStatus::Completed).await;

        let records = |file: &str| {
            fs::read_to_string(root.join(file))
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<Value>(line).unwrap())
                .collect::<Vec<_>>()
        };
        // Closing the child can send a separate shutdown abort.
        let aborts = records("aborts");
        assert_eq!(aborts.len(), 1);
        assert_eq!(aborts[0]["type"], "abort");
        assert!(aborts[0]["id"].as_str().is_some_and(|id| !id.is_empty()));

        let exit = session.close().await.unwrap();
        assert_eq!(exit.status, TurnStatus::Canceled);
        assert_eq!(session.close().await.unwrap(), exit);
        #[cfg(target_os = "linux")]
        assert!(
            !std::path::Path::new(&format!("/proc/{pid}"))
                .try_exists()
                .unwrap()
        );
        assert_eq!(records("spawns"), [json!({"pid": pid})]);
        assert_eq!(records("prompts"), [json!("hang"), json!("after")]);
    })
    .await
    .expect("Pi did not finish the cancel/reuse/close cycle");
}
