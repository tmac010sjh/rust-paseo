//! Drive the real actors through a disconnect while callers still await replies.
use super::{PiPeer, pi_outcome, pi_turn};
use paseo_providers::{
    AgentProvider, ProviderError, ProviderEvent, SessionExit, TurnStatus,
    startup::{StartupCategory, StartupStage},
};
use serde_json::json;
use std::time::Duration;
use tokio::time::timeout;

fn assert_reaped(pid: u32) {
    // Signal zero also detects a zombie whose status has not been collected.
    assert_eq!(
        unsafe { libc::kill(pid as i32, 0) },
        -1,
        "peer {pid} survived"
    );
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::ESRCH)
    );
}

#[tokio::test]
async fn pi_exit_before_prompt_ack_fails_admission_and_the_turn() {
    timeout(Duration::from_secs(10), pi_exit("before_ack"))
        .await
        .unwrap();
}

#[tokio::test]
async fn pi_split_frame_and_exit_during_interrupt_require_native_settlement() {
    for phase in ["before_abort_ack", "after_abort_ack", "settled"] {
        timeout(Duration::from_secs(10), pi_exit(phase))
            .await
            .unwrap_or_else(|_| panic!("{phase} stalled"));
    }
}

async fn pi_exit(phase: &str) {
    let peer = PiPeer::new("multi_exit");
    let provider = peer.provider();
    let mut session = provider.open_session(peer.config.clone()).await.unwrap();
    let pid = session.pid();
    let mut turn = session.send(phase).await.unwrap();
    let disconnected = ProviderError::EarlyExit(Some(31));
    if phase == "before_ack" {
        assert_eq!(turn.wait_started().await, Err(disconnected.clone()));
    } else {
        turn.wait_started().await.unwrap();
        // Queue inspect first. Its outstanding reply observes the disconnect
        // even if the turn has already settled before the caller drains it.
        let (inspect, interrupt) = tokio::join!(biased; session.inspect(), session.interrupt());
        assert_eq!(inspect.unwrap_err(), disconnected);
        if phase == "before_abort_ack" {
            assert_eq!(interrupt, Err(disconnected.clone()));
        } else {
            interrupt.unwrap();
        }
        assert_eq!(
            turn.recv().await,
            Some(ProviderEvent::Text {
                content_index: 0,
                text: "tail 🌏".into(),
            })
        );
    }

    let events = pi_turn(&mut turn).await;
    if phase == "settled" {
        pi_outcome(&events, TurnStatus::Canceled, None);
        assert_eq!(events.len(), 1, "unexpected tail after settlement");
    } else {
        pi_outcome(&events, TurnStatus::Failed, Some(&disconnected.to_string()));
        assert_eq!(events.len(), 2, "unexpected tail on disconnect");
    }
    assert_eq!(
        session.close().await.unwrap(),
        SessionExit {
            status: TurnStatus::Failed,
            exit_code: Some(31),
        }
    );
    assert_reaped(pid);
    let failure = session.startup_failure(&ProviderError::TaskStopped);
    assert_eq!(failure.stage, StartupStage::FirstTurn);
    assert_eq!(failure.category, StartupCategory::Exited);
    assert_eq!(failure.exit_code, Some(31));
    if phase != "before_ack" {
        assert_eq!(
            failure.stderr,
            "provider error [redacted] connection refused"
        );
    }
    assert!(matches!(
        session.send("stale").await,
        Err(ProviderError::TaskStopped)
    ));
    assert_eq!(peer.records("spawns.jsonl"), [json!({"pid": pid})]);

    let mut fresh = provider.open_session(peer.config.clone()).await.unwrap();
    let mut retry = fresh.send("recover").await.unwrap();
    retry.wait_started().await.unwrap();
    pi_outcome(&pi_turn(&mut retry).await, TurnStatus::Completed, None);
    fresh.close().await.unwrap();
    assert_reaped(fresh.pid());
    assert_eq!(peer.records("spawns.jsonl").len(), 2);
    assert_eq!(
        peer.records("prompts.jsonl"),
        [json!(phase), json!("recover")]
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn codex_crash_during_retry_and_interrupt_reaps_the_stderr_holder() {
    use super::{
        native_turn, records,
        support::{Peer, next, ready},
    };
    use paseo_providers::{CodecError, CodecEvent, Command, ProviderKind, TurnOutcome};

    let mut peer = Peer::new(ProviderKind::Codex, "retry_crash");
    peer.spec.shutdown_timeout = Duration::from_secs(3);
    let mut session = peer.spawn().await;
    ready(&mut session).await;
    let command = Command::Send {
        turn_id: "first".into(),
        text: "original".into(),
    };
    session.send(command.clone()).await.unwrap();
    assert!(
        matches!(next(&mut session).await, CodecEvent::TextDelta { turn_id, .. } if turn_id == "first")
    );
    assert!(matches!(next(&mut session).await,
        CodecEvent::ThinkingDelta { turn_id, text, .. } if turn_id == "first" && text.contains("503")));
    // The peer dies only after reading the interrupt, before acknowledging it.
    session.interrupt().unwrap();
    let CodecEvent::SessionFailed { message } = next(&mut session).await else {
        panic!("expected one session failure");
    };
    assert!(matches!(next(&mut session).await,
        CodecEvent::TurnFinished { turn_id, outcome: TurnOutcome::Failed { message } }
        if turn_id == "first" && message.contains("137")));
    assert!(
        timeout(Duration::from_secs(5), session.events.recv())
            .await
            .unwrap()
            .is_none()
    );
    let report = session.close().await.unwrap();
    assert_eq!(report.error, Some(message));
    assert_eq!(report.code, Some(128 + libc::SIGKILL));
    assert_eq!(report.pending_count, 0);
    assert!(report.processes_reaped);
    for file in ["pid", "descendant"] {
        assert_reaped(
            std::fs::read_to_string(peer.file(file))
                .unwrap()
                .parse()
                .unwrap(),
        );
    }
    let failure = report.startup_failure.unwrap();
    assert_eq!(failure.stage, StartupStage::FirstTurn);
    assert_eq!(failure.category, StartupCategory::Killed);
    assert_eq!(failure.exit_code, report.code);
    assert!(matches!(
        session.send(command).await,
        Err(CodecError::Closed)
    ));

    peer.spec
        .env
        .insert("MOCK_SCENARIO".into(), "http_503_success".into());
    let mut fresh = peer.spawn().await;
    ready(&mut fresh).await;
    assert_eq!(
        native_turn(&mut fresh, ProviderKind::Codex, "recover").await,
        TurnOutcome::Completed
    );
    assert!(fresh.close().await.unwrap().processes_reaped);
    let wire = records(peer.file("wire.jsonl"));
    let prompts: Vec<_> = wire
        .iter()
        .filter(|frame| frame["method"] == "turn/start")
        .map(|frame| frame["params"]["input"][0]["text"].as_str().unwrap())
        .collect();
    assert_eq!(prompts, ["original", "offline recover"]);
}
