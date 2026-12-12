#[path = "support/mod.rs"]
mod support;
use paseo_providers::{SessionHandle, contract::*};
use serde_json::{Value, json};
use std::{fs, time::Duration};
use support::*;
use tokio::time::{Instant, timeout};

fn peer(scenario: &str) -> Peer {
    let mut peer = Peer::new(ProviderKind::Codex, scenario);
    fs::write(&peer.spec.binary, include_str!("fixtures/history_codex.py")).unwrap();
    peer.spec.model = Some("test-model".into());
    peer.spec.request_timeout = Duration::from_secs(3);
    peer
}
fn wire(peer: &Peer) -> Vec<Value> {
    fs::read_to_string(peer.file("wire.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}
fn expected() -> NativePromptHistory {
    let prompts: Vec<_> = [("m1", "t1"), ("m2", "t2"), ("m3", "t2"), ("m4", "t3")]
        .into_iter()
        .map(|(id, turn)| NativePrompt {
            message_id: id.into(),
            turn_id: Some(turn.into()),
        })
        .collect();
    NativePromptHistory {
        replay_prompt_ids: prompts.iter().map(|p| p.message_id.clone()).collect(),
        prompts,
    }
}
fn fork_expected() -> NativePromptHistory {
    NativePromptHistory {
        prompts: expected().prompts[..1].to_vec(),
        replay_prompt_ids: vec!["m1".into()],
    }
}
async fn checkpoint(peer: &Peer, name: &str) {
    timeout(Duration::from_secs(3), async {
        while !peer.file(name).exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}
fn gone(peer: &Peer) {
    let pid = fs::read_to_string(peer.file("pid"))
        .unwrap()
        .parse::<i32>()
        .unwrap();
    assert_eq!(
        unsafe { libc::kill(pid, 0) },
        -1,
        "history process not reaped"
    );
}
async fn continue_turn(session: &mut SessionHandle) {
    session
        .send(Command::Send {
            turn_id: "after".into(),
            text: "offline".into(),
        })
        .await
        .unwrap();
    assert!(matches!(
        next(session).await,
        ProviderEvent::TurnFinished {
            outcome: TurnOutcome::Completed,
            ..
        }
    ));
}

#[tokio::test]
async fn complete_native_index_is_read_only_and_uses_current_or_resumed_fork() {
    for scenario in ["legacy", "paginated"] {
        let mut peer = peer(scenario);
        let mut session = peer.spawn().await;
        let source = ready(&mut session).await;
        assert_eq!(session.read_prompt_history().await.unwrap(), expected());
        assert_eq!(session.latest_persistence(), Some(source.clone()));
        assert!(
            wire(&peer)
                .iter()
                .all(|v| v["method"] != "thread/fork" && v["method"] != "thread/rollback")
        );
        // Rewind then read the actual fork, not the previous cached source index.
        let fork = session.rewind_conversation("m3").await.unwrap();
        assert_eq!(
            session.read_prompt_history().await.unwrap(),
            fork_expected()
        );
        assert_eq!(session.latest_persistence(), Some(fork.persistence.clone()));
        continue_turn(&mut session).await;
        session.close().await.unwrap();
        gone(&peer);
        peer.spec.resume = Some(fork.persistence);
        let mut resumed = peer.spawn().await;
        assert_eq!(ready(&mut resumed).await.native_id, "forked");
        assert_eq!(
            resumed.read_prompt_history().await.unwrap(),
            fork_expected()
        );
        continue_turn(&mut resumed).await;
        resumed.close().await.unwrap();
        gone(&peer);
        assert!(
            wire(&peer)
                .iter()
                .filter(|v| v["method"] == "thread/rollback")
                .all(|v| v["params"]["threadId"] != "source")
        );
    }
}

#[tokio::test]
async fn bad_or_incomplete_history_never_publishes_a_partial_index() {
    for scenario in [
        "metadata_error",
        "page_error",
        "repeat_cursor",
        "page_budget",
        "malformed_page",
    ] {
        let peer = peer(scenario);
        let mut session = peer.spawn().await;
        let handle = ready(&mut session).await;
        let error = session.read_prompt_history().await.unwrap_err();
        assert_eq!(error, PromptHistoryFailure::Unavailable, "{scenario}");
        assert!(!error.to_string().contains("private"));
        assert_eq!(session.latest_persistence(), Some(handle));
        continue_turn(&mut session).await;
        session.close().await.unwrap();
        let wire = wire(&peer);
        assert!(
            !wire
                .iter()
                .any(|v| v["method"] == "thread/fork" || v["method"] == "thread/rollback")
        );
        assert!(
            wire.iter()
                .filter(|v| v["method"] == "thread/items/list")
                .count()
                <= 256
        );
    }
}

#[tokio::test]
async fn history_and_rewind_serialize_and_prompt_waits_for_the_read() {
    let peer = peer("controlled_read");
    let mut session = peer.spawn().await;
    ready(&mut session).await;
    {
        let operation = session.read_prompt_history();
        tokio::pin!(operation);
        tokio::select! { biased; _ = &mut operation => panic!("unexpected early history"), _ = checkpoint(&peer, "history-stalled") => {} }
        assert_eq!(
            session.read_prompt_history().await,
            Err(PromptHistoryFailure::Busy)
        );
        assert_eq!(
            session.rewind_conversation("m3").await,
            Err(RewindFailure::NotApplied)
        );
        session
            .send(Command::Send {
                turn_id: "queued".into(),
                text: "offline".into(),
            })
            .await
            .unwrap();
        assert!(!peer.file("turn-started").exists());
        fs::write(peer.file("release-history"), b"release").unwrap();
        assert_eq!(operation.await.unwrap(), expected());
    }
    assert!(matches!(
        next(&mut session).await,
        ProviderEvent::TurnFinished {
            outcome: TurnOutcome::Completed,
            ..
        }
    ));
    session.close().await.unwrap();
    let wire = wire(&peer);
    let kinds: Vec<_> = wire.iter().filter_map(|v| v["method"].as_str()).collect();
    assert_eq!(
        kinds,
        [
            "initialize",
            "initialized",
            "thread/start",
            "thread/read",
            "thread/read",
            "turn/start"
        ]
    );
}

#[tokio::test]
async fn active_turn_rejects_history_before_any_history_rpc() {
    let peer = peer("active_turn");
    let mut session = peer.spawn().await;
    ready(&mut session).await;
    session
        .send(Command::Send {
            turn_id: "running".into(),
            text: "offline".into(),
        })
        .await
        .unwrap();
    timeout(Duration::from_secs(3), session.wait_turn_started("running"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        session.read_prompt_history().await,
        Err(PromptHistoryFailure::Busy)
    );
    assert_eq!(
        session.rewind_conversation("m3").await,
        Err(RewindFailure::NotApplied)
    );
    session.interrupt().unwrap();
    assert!(matches!(
        next(&mut session).await,
        ProviderEvent::TurnFinished {
            outcome: TurnOutcome::Interrupted,
            ..
        }
    ));
    session.close().await.unwrap();
    assert!(!wire(&peer).iter().any(|v| v["method"] == "thread/read"));
}

#[tokio::test]
async fn read_only_control_finishes_even_when_initial_event_fifo_is_full() {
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
    assert_eq!(
        timeout(Duration::from_secs(3), session.read_prompt_history())
            .await
            .unwrap()
            .unwrap(),
        expected()
    );
    assert!(matches!(
        next(&mut session).await,
        ProviderEvent::PersistenceUpdated(_)
    ));
    assert_eq!(next(&mut session).await, ProviderEvent::Ready);
    session.close().await.unwrap();
}

#[tokio::test]
async fn cancelled_or_expired_read_reclaims_process_and_cannot_yield_recovery_evidence() {
    for cancel in [false, true] {
        let mut peer = peer("stall_read");
        peer.spec.request_timeout = Duration::from_millis(150);
        let mut session = peer.spawn().await;
        ready(&mut session).await;
        let start = Instant::now();
        if cancel {
            let operation = session.read_prompt_history();
            tokio::pin!(operation);
            tokio::select! { biased; _ = &mut operation => panic!("early history"), _ = checkpoint(&peer,"history-stalled") => {} }
        } else {
            assert_eq!(
                session.read_prompt_history().await,
                Err(PromptHistoryFailure::Unavailable)
            );
        }
        let report = timeout(Duration::from_secs(3), session.close())
            .await
            .unwrap()
            .unwrap();
        assert!(report.error.is_none() || report.error.as_ref().is_some_and(|e| e.contains("native prompt history") || e.contains("cancelled")));
        assert!(start.elapsed() < Duration::from_secs(3));
        gone(&peer);
        assert_eq!(session.latest_persistence().unwrap().native_id, "source");
        assert!(session.read_prompt_history().await.is_err());
    }
}

#[tokio::test]
async fn overlarge_response_closes_only_the_native_process_without_partial_history() {
    let mut peer = peer("frame_budget");
    peer.spec.max_frame_bytes = 4096;
    let mut session = peer.spawn().await;
    ready(&mut session).await;
    assert_eq!(
        session.read_prompt_history().await,
        Err(PromptHistoryFailure::Unavailable)
    );
    assert_eq!(session.latest_persistence().unwrap().native_id, "source");
    let report = session.close().await.unwrap();
    assert!(report.error.unwrap().contains("frame exceeds limit"));
    gone(&peer);
    assert!(
        !wire(&peer)
            .iter()
            .any(|v| v["method"] == json!("thread/fork"))
    );
}
