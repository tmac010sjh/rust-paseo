#[path = "support/mod.rs"]
mod support;
use paseo_providers::{SessionHandle, contract::*};
use serde_json::Value;
use std::{fs, time::Duration};
use support::*;
use tokio::time::{Instant, timeout};

fn peer(scenario: &str) -> Peer {
    let mut peer = Peer::new(ProviderKind::Codex, scenario);
    fs::write(&peer.spec.binary, include_str!("fixtures/rewind_codex.py")).unwrap();
    peer.spec.model = Some("test-model".into());
    peer.spec.request_timeout = Duration::from_secs(3);
    peer
}
fn wire(peer: &Peer) -> Vec<Value> {
    fs::read_to_string(peer.file("wire.jsonl"))
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect()
}
async fn continue_turn(session: &mut SessionHandle) {
    session
        .send(Command::Send {
            turn_id: "after".into(),
            text: "offline".into(),
        })
        .await
        .unwrap();
    match next(session).await {
        ProviderEvent::TurnFinished { outcome, turn_id } => {
            assert_eq!(outcome, TurnOutcome::Completed);
            assert_eq!(turn_id, "after");
        }
        other => panic!("unexpected event {other:?}"),
    }
}

#[tokio::test]
async fn native_fork_cut_and_subsequent_turn_use_new_handle_without_touching_source() {
    for scenario in ["legacy", "modern", "paginated", "duplicate", "wrong_id"] {
        let peer = peer(scenario);
        let mut session = peer.spawn().await;
        ready(&mut session).await;
        let result = session.rewind_conversation("m3").await.unwrap();
        assert_eq!(
            result.cut,
            ConversationRewindCut::After {
                retained_message_id: Some("m1".into())
            }
        );
        assert_eq!(result.persistence.native_id, "forked");
        assert_eq!(session.latest_persistence().unwrap(), result.persistence);
        continue_turn(&mut session).await;
        session.close().await.unwrap();
        let wire = wire(&peer);
        assert_eq!(
            wire.iter().filter(|v| v["method"] == "thread/fork").count(),
            1
        );
        let rollback: Vec<_> = wire
            .iter()
            .filter(|v| v["method"] == "thread/rollback")
            .collect();
        assert_eq!(
            rollback.len(),
            usize::from(!matches!(scenario, "modern" | "paginated"))
        );
        assert!(rollback.iter().all(|v| v["params"]["threadId"] == "forked"));
        let fork = wire.iter().find(|v| v["method"] == "thread/fork").unwrap();
        assert_eq!(
            fork["params"]["beforeTurnId"].as_str(),
            if rollback.is_empty() {
                Some("t2")
            } else {
                None
            }
        );
    }
}

#[tokio::test]
async fn known_failures_preserve_source_and_do_not_repeat_native_side_effects() {
    for scenario in [
        "metadata_error",
        "history_error",
        "fork_error",
        "rollback_error",
        "malformed_history",
        "malformed_fork",
        "mismatch_cwd",
        "malformed_rollback",
    ] {
        let peer = peer(scenario);
        let mut session = peer.spawn().await;
        ready(&mut session).await;
        assert_eq!(
            session.rewind_conversation("m3").await,
            Err(RewindFailure::NotApplied),
            "{scenario}"
        );
        assert_eq!(session.latest_persistence().unwrap().native_id, "source");
        continue_turn(&mut session).await;
        session.close().await.unwrap();
        let wire = wire(&peer);
        assert!(wire.iter().filter(|v| v["method"] == "thread/fork").count() <= 1);
        assert!(
            wire.iter()
                .filter(|v| v["method"] == "thread/rollback")
                .all(|v| v["params"]["threadId"] == "forked")
        );
    }
}

#[tokio::test]
async fn missing_target_and_bounded_history_reject_before_fork() {
    for scenario in ["legacy", "prompt_budget", "row_budget", "index_budget"] {
        let peer = peer(scenario);
        let mut session = peer.spawn().await;
        ready(&mut session).await;
        assert_eq!(
            session.rewind_conversation("absent").await,
            Err(RewindFailure::NotApplied),
            "{scenario}"
        );
        assert_eq!(session.latest_persistence().unwrap().native_id, "source");
        session.close().await.unwrap();
        assert!(!wire(&peer).iter().any(|v| v["method"] == "thread/fork"));
    }
}
async fn stalled(peer: &Peer) {
    timeout(Duration::from_secs(3), async {
        while !peer.file("fork-stalled").exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}
fn assert_gone(peer: &Peer) {
    let pid: i32 = fs::read_to_string(peer.file("pid"))
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(
        unsafe { libc::kill(pid, 0) },
        -1,
        "rewind process was not reaped"
    );
}

#[tokio::test]
async fn timed_out_native_transaction_reports_unknown_and_reaps_the_process() {
    let mut peer = peer("stall");
    peer.spec.request_timeout = Duration::from_millis(150);
    let mut session = peer.spawn().await;
    ready(&mut session).await;
    let start = Instant::now();
    assert_eq!(
        session.rewind_conversation("m3").await,
        Err(RewindFailure::Unknown)
    );
    assert!(start.elapsed() < Duration::from_secs(2));
    let report = session.close().await.unwrap();
    assert!(report.error.unwrap().contains("native rewind"));
    assert_gone(&peer);
}

#[tokio::test]
async fn cancelling_rewind_caller_reaps_process_and_rejects_another_rewind() {
    let peer = peer("stall");
    let mut session = peer.spawn().await;
    ready(&mut session).await;
    {
        let operation = session.rewind_conversation("m3");
        tokio::pin!(operation);
        tokio::select! { biased; _ = &mut operation => panic!("unexpected completion"), _ = stalled(&peer) => {} }
        assert_eq!(
            session.rewind_conversation("m2").await,
            Err(RewindFailure::NotApplied)
        );
    }
    let report = timeout(Duration::from_secs(3), session.close())
        .await
        .unwrap()
        .unwrap();
    assert!(report.error.is_none() || report.error.unwrap().contains("cancelled"));
    assert_gone(&peer);
    assert_eq!(
        wire(&peer)
            .iter()
            .filter(|v| v["method"] == "thread/fork")
            .count(),
        1
    );
}

#[tokio::test]
async fn native_control_finishes_while_initial_event_fifo_is_not_consumed() {
    let mut peer = peer("legacy");
    peer.spec.queue_capacity = 1;
    let mut session = peer.spawn().await;
    timeout(Duration::from_secs(3), async {
        while session.latest_persistence().is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let result = timeout(Duration::from_secs(3), session.rewind_conversation("m3"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.persistence.native_id, "forked");
    assert_eq!(
        next(&mut session).await,
        ProviderEvent::PersistenceUpdated(ResumeHandle {
            provider: ProviderKind::Codex,
            native_id: "source".into(),
            cwd: peer.spec.cwd.clone()
        })
    );
    assert_eq!(next(&mut session).await, ProviderEvent::Ready);
    session.close().await.unwrap();
}
