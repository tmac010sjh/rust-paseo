use super::support::{Peer, next, ready};
use paseo_providers::{SessionHandle, contract::*};
use serde_json::{Value, json};
use std::{fs, time::Duration};
use tokio::time::timeout;

async fn submit(session: &SessionHandle, id: &str) {
    session
        .send(Command::Send {
            turn_id: id.into(),
            text: id.into(),
        })
        .await
        .unwrap();
}

async fn close_and_check(peer: &Peer, session: &mut SessionHandle) {
    let report = timeout(Duration::from_secs(3), session.close())
        .await
        .unwrap()
        .unwrap();
    assert!(
        report.processes_reaped && report.error.is_none(),
        "{report:?}"
    );
    assert_eq!(report.pending_count, 0);
    let pid = fs::read_to_string(peer.file("pid"))
        .unwrap()
        .parse::<i32>()
        .unwrap();
    assert_eq!(unsafe { libc::kill(pid, 0) }, -1);
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::ESRCH)
    );
    assert!(matches!(session.close().await, Err(ProviderError::Closed)));
}

fn first_delta(id: &str) -> ProviderEvent {
    ProviderEvent::TextDelta {
        turn_id: id.into(),
        message_id: Some("message-1".into()),
        text: "Hello 🌏\u{2028}\n".into(),
    }
}

#[tokio::test]
async fn late_success_and_cancelled_permission_do_not_end_the_next_turn() {
    let peer = Peer::new(ProviderKind::Claude, "cancel_and_reuse");
    let mut session = peer.spawn().await;
    let handle = ready(&mut session).await;
    submit(&session, "stop").await;
    assert_eq!(next(&mut session).await, first_delta("stop"));
    session.interrupt().unwrap();
    assert_eq!(
        next(&mut session).await,
        ProviderEvent::TurnFinished {
            turn_id: "stop".into(),
            outcome: TurnOutcome::Interrupted,
        }
    );

    submit(&session, "ask").await;
    assert_eq!(
        next(&mut session).await,
        ProviderEvent::PermissionRequest {
            request_id: "approval".into(),
            turn_id: Some("ask".into()),
            tool_name: "Bash".into(),
            input: json!({"command":"pwd"}),
        }
    );
    let rejected = session
        .send(Command::SteerQuestion {
            text: "unused".into(),
        })
        .await;
    assert!(
        matches!(rejected, Err(ProviderError::Protocol(s)) if s == "Steer not supported by this provider")
    );
    session
        .send(Command::ReplyPermission {
            request_id: "approval".into(),
            decision: PermissionDecision::Cancel,
        })
        .await
        .unwrap();
    assert_eq!(
        next(&mut session).await,
        ProviderEvent::TurnFinished {
            turn_id: "ask".into(),
            outcome: TurnOutcome::Failed {
                message: "Claude result: \"error_during_execution\"".into()
            },
        }
    );

    submit(&session, "last").await;
    assert_eq!(
        next(&mut session).await,
        ProviderEvent::TextDelta {
            turn_id: "last".into(),
            message_id: None,
            text: "reused".into(),
        }
    );
    assert_eq!(
        next(&mut session).await,
        ProviderEvent::TurnFinished {
            turn_id: "last".into(),
            outcome: TurnOutcome::Completed,
        }
    );
    assert_eq!(session.latest_persistence(), Some(handle));
    close_and_check(&peer, &mut session).await;
    assert_eq!(session.events.recv().await, None);

    let wire = fs::read_to_string(peer.file("wire.jsonl")).unwrap();
    let frames: Vec<Value> = wire
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(frames.len(), 6);
    assert_eq!(frames[0]["request"]["subtype"], "initialize");
    assert_eq!(frames[2]["request"]["subtype"], "interrupt");
    assert_eq!(
        frames[4],
        json!({
            "type": "control_response",
            "response": {"request_id":"approval","subtype":"success",
                "response":{"behavior":"deny","message":"Interrupted","interrupt":true,"toolUseID":"tool-2"}}
        })
    );
    for (i, text) in [(1, "stop"), (3, "ask"), (5, "last")] {
        assert_eq!(frames[i]["message"]["content"], text);
        assert_eq!(frames[i]["session_id"], "claude-native");
    }
}

#[tokio::test]
async fn closing_full_receiver_releases_tail_sender_after_reaping() {
    let mut peer = Peer::new(ProviderKind::Claude, "turn_stall");
    peer.spec.queue_capacity = 1;
    peer.spec.shutdown_timeout = Duration::from_secs(15);
    let mut session = peer.spawn().await;
    ready(&mut session).await;
    submit(&session, "stalled").await;
    timeout(Duration::from_secs(5), async {
        while session.events.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("first delta never filled the queue");
    close_and_check(&peer, &mut session).await;

    // The interrupted terminal event cannot fit behind the unread delta.
    assert_eq!(session.events.sender_strong_count(), 1);
    session.events.close();
    timeout(Duration::from_secs(2), async {
        while session.events.sender_strong_count() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("tail sender still blocked after receiver closed");
    assert_eq!(next(&mut session).await, first_delta("stalled"));
    assert_eq!(session.events.recv().await, None);
}
