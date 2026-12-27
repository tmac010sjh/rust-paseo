mod support;

use paseo_providers::{SessionHandle, contract::*};
use serde_json::{Value, json};
use std::{fs, time::Duration};
use support::{Peer, next, ready};
use tokio::time::timeout;

async fn send(session: &SessionHandle, id: &str, text: &str) {
    session
        .send(Command::Send {
            turn_id: id.into(),
            text: text.into(),
        })
        .await
        .unwrap();
}
async fn admitted(session: &SessionHandle, id: &str) {
    timeout(Duration::from_secs(5), session.wait_turn_started(id))
        .await
        .unwrap()
        .unwrap();
}
fn finished(id: &str, outcome: TurnOutcome) -> Event {
    Event::TurnFinished {
        turn_id: id.into(),
        outcome,
    }
}
async fn open(scenario: &str) -> (Peer, SessionHandle) {
    let mut peer = Peer::new(ProviderKind::Codex, scenario);
    peer.spec.binary = "/usr/bin/python3".into();
    peer.spec.args = vec![
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/codex_compact.py"
        )
        .into(),
    ];
    let mut session = peer.spawn().await;
    ready(&mut session).await;
    (peer, session)
}
async fn close(peer: &Peer, mut session: SessionHandle, error: Option<&str>) -> Vec<Value> {
    let pid = fs::read_to_string(peer.file("pid"))
        .unwrap()
        .parse::<u32>()
        .unwrap();
    let report = session.close().await.unwrap();
    assert!(report.processes_reaped, "{report:?}");
    assert_eq!(report.error.as_deref(), error);
    assert_eq!(report.pending_count, 0);
    assert!(session.events.recv().await.is_none());
    #[cfg(target_os = "linux")]
    assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
    fs::read_to_string(peer.file("wire.jsonl"))
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

#[tokio::test]
async fn rejected_steer_keeps_turn_and_compact_replays_only_current_buffer() {
    let (peer, mut session) = open("success").await;
    send(&session, "one", "hello").await;
    admitted(&session, "one").await;
    session
        .send(Command::Steer {
            text: "change".into(),
        })
        .await
        .unwrap();
    assert_eq!(
        next(&mut session).await,
        finished("one", TurnOutcome::Completed)
    );
    send(&session, "two", " /compact ").await;
    admitted(&session, "two").await;
    for text in ["before", "after"] {
        assert_eq!(
            next(&mut session).await,
            Event::TextDelta {
                turn_id: "two".into(),
                message_id: None,
                text: text.into()
            }
        );
    }
    assert_eq!(
        next(&mut session).await,
        finished("two", TurnOutcome::Completed)
    );
    let wire = close(&peer, session, None).await;
    assert_eq!(
        wire.iter()
            .map(|r| r["method"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "initialize",
            "initialized",
            "thread/start",
            "turn/start",
            "turn/steer",
            "thread/compact/start"
        ]
    );
    assert_eq!(
        wire[4]["params"],
        json!({"threadId":"thread","expectedTurnId":"old","input":[{"type":"text","text":"change","text_elements":[]}]})
    );
    assert_eq!(wire[5]["params"], json!({"threadId":"thread"}));
}

#[tokio::test]
async fn compact_error_is_preserved_through_terminal_events_and_exit() {
    let (peer, mut session) = open("reject").await;
    send(&session, "one", "/compact").await;
    let message = "Codex thread/compact/start RPC error -9: cannot compact";
    assert!(matches!(
        timeout(Duration::from_secs(5), session.wait_turn_started("one"))
            .await
            .unwrap(),
        Err(ProviderError::TurnRejected(
            paseo_providers::startup::StartupCategory::Protocol
        ))
    ));
    assert_eq!(
        next(&mut session).await,
        finished(
            "one",
            TurnOutcome::Failed {
                message: message.into()
            }
        )
    );
    assert_eq!(
        next(&mut session).await,
        Event::SessionFailed {
            message: message.into()
        }
    );
    assert!(matches!(
        timeout(Duration::from_secs(5), session.wait_turn_started("other"))
            .await
            .unwrap(),
        Err(ProviderError::Closed)
    ));
    let wire = close(&peer, session, Some(message)).await;
    assert_eq!(wire.len(), 4);
    assert_eq!(wire[3]["method"], "thread/compact/start");
}

#[tokio::test]
async fn native_controls_are_local_when_invalid_and_unavailable_after_shutdown() {
    let (peer, mut session) = open("success").await;
    for id in ["", &"x".repeat(1025)] {
        assert_eq!(
            session.rewind_conversation(id).await,
            Err(RewindFailure::NotApplied)
        );
    }
    for cmd in [
        Command::ReadPromptHistory { request_id: 7 },
        Command::RewindConversation {
            request_id: 8,
            message_id: "id".into(),
        },
    ] {
        assert!(
            matches!(session.send(cmd).await, Err(ProviderError::Protocol(e)) if e=="Use the typed native control")
        );
    }
    let handle = session.latest_persistence().unwrap();
    assert_eq!(handle.native_id, "thread");
    assert!(session.submitted_prompt_id("missing").is_none());
    session.send(Command::Close).await.unwrap();
    let report = session.close().await.unwrap();
    assert!(report.processes_reaped && report.error.is_none());
    assert_eq!(report.pending_count, 0);
    assert!(matches!(
        session.send(Command::Interrupt).await,
        Err(ProviderError::Closed)
    ));
    assert!(matches!(
        session.wait_turn_started("missing").await,
        Err(ProviderError::Closed)
    ));
    assert!(matches!(session.close().await, Err(ProviderError::Closed)));
    assert_eq!(
        session.read_prompt_history().await,
        Err(PromptHistoryFailure::Unavailable)
    );
    assert_eq!(
        session.rewind_conversation("id").await,
        Err(RewindFailure::NotApplied)
    );
    assert_eq!(
        fs::read_to_string(peer.file("wire.jsonl"))
            .unwrap()
            .lines()
            .count(),
        3
    );
}

#[path = "codex_compact/in_flight.rs"]
mod in_flight;

#[path = "codex_compact/server_requests.rs"]
mod server_requests;

#[path = "codex_compact/supervisor.rs"]
mod supervisor;

#[path = "codex_compact/turn_errors.rs"]
mod turn_errors;
