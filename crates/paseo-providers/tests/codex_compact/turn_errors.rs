//! Distinguish admission, turn and answer failures on the app-server wire.
use super::*;
use paseo_providers::startup::StartupCategory;

#[tokio::test]
async fn start_rpc_rejection_preserves_the_cause_through_shutdown() {
    let (peer, mut session) = open("reject-start").await;
    send(&session, "one", "first").await;
    assert!(matches!(
        timeout(Duration::from_secs(5), session.wait_turn_started("one"))
            .await
            .unwrap(),
        Err(ProviderError::TurnRejected(StartupCategory::RateLimit))
    ));
    let message = "Codex turn/start RPC error 429: offline quota";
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
    let wire = close(&peer, session, Some(message)).await;
    assert_eq!(wire.len(), 4);
    assert_eq!(wire[3]["method"], "turn/start");
    assert_eq!(wire[3]["params"]["input"][0]["text"], "first");
}

#[tokio::test]
async fn failed_completion_keeps_admission_and_does_not_poison_the_next_turn() {
    let (peer, mut session) = open("failed-turn").await;
    send(&session, "one", "first").await;
    assert_eq!(
        next(&mut session).await,
        finished(
            "one",
            TurnOutcome::Failed {
                message: "offline failure".into()
            }
        )
    );
    // Admission remains successful even when observed after the failure.
    admitted(&session, "one").await;
    send(&session, "two", "retry").await;
    admitted(&session, "two").await;
    assert_eq!(
        next(&mut session).await,
        finished("two", TurnOutcome::Completed)
    );
    let wire = close(&peer, session, None).await;
    assert_eq!(wire.len(), 5);
    for (request, text) in wire[3..].iter().zip(["first", "retry"]) {
        assert_eq!(request["method"], "turn/start");
        assert_eq!(request["params"]["threadId"], "thread");
        assert_eq!(request["params"]["input"][0]["text"], text);
    }
    assert_ne!(wire[3]["id"], wire[4]["id"]);
}

#[tokio::test]
async fn explicit_answer_rejection_only_fails_the_answer_waiter() {
    let (peer, mut session) = open("reject-answer").await;
    send(&session, "one", "first").await;
    admitted(&session, "one").await;
    let answer = session.send(Command::SteerQuestion {
        text: "answer".into(),
    });
    assert!(matches!(
        timeout(Duration::from_secs(5), answer).await.unwrap(),
        Err(ProviderError::Protocol(message))
            if message == "The active Codex turn did not accept the answer. Retry sending your answer."
    ));
    assert_eq!(
        next(&mut session).await,
        finished("one", TurnOutcome::Completed)
    );
    let wire = close(&peer, session, None).await;
    assert_eq!(wire.len(), 5);
    assert_eq!(wire[3]["method"], "turn/start");
    assert_eq!(wire[4]["method"], "turn/steer");
    assert_eq!(wire[4]["params"]["expectedTurnId"], "old");
    assert_eq!(wire[4]["params"]["input"][0]["text"], "answer");
}
