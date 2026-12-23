use super::{EOF_CASES, Tail, compare, install_writer};
use paseo_providers::{
    AgentProvider, PiMode, PiProvider, ProviderError, ProviderEvent as Event, ProviderLimits,
    SessionConfig, TurnStatus,
};
use std::fs;
use tempfile::TempDir;

const PROMPTS: [&str; 2] = ["第一轮 🌏\u{2028}\n\"café\"", "第二轮 🦀\r\n\\尾"];

fn peer(plan: &str, tail: Tail) -> (TempDir, PiProvider, SessionConfig) {
    let home = tempfile::tempdir().unwrap();
    let fake = home.path().join("fake_pi.py");
    fs::write(&fake, include_bytes!("../fixtures/fake_pi.py")).unwrap();
    let fixture = home.path().join("stream.jsonl");
    fs::write(&fixture, include_bytes!("../fixtures/stream.jsonl")).unwrap();
    let mut config = SessionConfig::new(home.path(), home.path(), PROMPTS[0]);
    config.env.insert("FAKE_PI_CASE".into(), "stream".into());
    config
        .env
        .insert("FAKE_FIXTURE".into(), fixture.to_str().unwrap().into());
    let writer = install_writer(home.path(), &fake, &mut config.env, plan, tail);
    let provider = PiProvider::new(writer, config.clone(), ProviderLimits::default()).unwrap();
    (home, provider, config)
}

fn check(events: &[Event], prompt: &str, tail: Tail) -> TurnStatus {
    let mut text = String::new();
    let mut errors = vec![];
    let mut terminals = vec![];
    for event in events {
        match event {
            Event::Text { text: delta, .. } => text.push_str(delta),
            Event::Error { message } => errors.push(message.as_str()),
            Event::TurnEnd { status } => terminals.push(*status),
            _ => {}
        }
    }
    assert_eq!(text, format!("Hello {prompt}Done."), "{events:?}");
    assert!(
        matches!(events, [
        Event::MessageStart { .. }, Event::Thinking { .. },
        Event::Text { .. }, Event::Text { .. },
        Event::ToolCall { call_id, .. }, Event::ToolUpdate { .. },
        Event::ToolResult { is_error: false, .. },
        Event::MessageStart { .. }, Event::Text { .. }, ..
    ] if call_id == "call-1"),
        "{events:?}"
    );
    let expected = if tail == Tail::Truncated {
        assert_eq!(errors, [ProviderError::InvalidFrame.to_string()]);
        TurnStatus::Failed
    } else {
        assert!(errors.is_empty(), "{errors:?}");
        TurnStatus::Completed
    };
    assert_eq!(terminals, [expected]);
    assert_eq!(events.last(), Some(&Event::TurnEnd { status: expected }));
    expected
}

#[tokio::test]
async fn rpc_keeps_the_next_turn_isolated() {
    compare("Pi persistent RPC", |plan| async move {
        let (_home, provider, config) = peer(plan, Tail::Live);
        let mut session = provider.open_session(config).await.unwrap();
        let mut previous_id = None;
        let mut turns = vec![];
        for prompt in PROMPTS {
            let mut turn = session.send(prompt).await.unwrap();
            assert_ne!(previous_id.as_deref(), Some(turn.id()));
            previous_id = Some(turn.id().to_owned());
            let mut events = vec![];
            while let Some(event) = turn.recv().await {
                events.push(event);
            }
            check(&events, prompt, Tail::Live);
            turns.push(events);
        }
        let exit = session.close().await.unwrap();
        assert_eq!(exit.status, TurnStatus::Canceled); // explicit close, not a broken pipe
        assert!(exit.exit_code.is_some());
        turns
    })
    .await;
}

#[tokio::test]
async fn json_and_rpc_parse_complete_eof_but_reject_truncation() {
    for mode in [PiMode::Json, PiMode::Rpc] {
        for tail in EOF_CASES {
            compare(&format!("Pi {mode:?} {tail:?}"), |plan| async move {
                let (_home, provider, mut config) = peer(plan, tail);
                config.mode = mode;
                let mut session = provider.start_session(config).await.unwrap();
                let mut events = vec![];
                while let Some(event) = session.recv().await {
                    events.push(event);
                }
                let status = check(&events, PROMPTS[0], tail);
                let exit = session.wait().await.unwrap();
                assert_eq!(exit.status, status);
                // A delimited agent_settled can trigger shutdown before the peer exits.
                if tail != Tail::Lf {
                    assert_eq!(exit.exit_code, Some(0));
                }
                events
            })
            .await;
        }
    }
}
