//! Synchronize on peer receipt so cancellation never depends on scheduler timing.
use super::*;

async fn received(peer: &Peer) {
    timeout(Duration::from_secs(5), async {
        while !peer.file("received").exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("peer never received the RPC");
}

#[tokio::test]
async fn dropping_in_flight_history_or_rewind_invalidates_the_session() {
    for rewind in [true, false] {
        let (peer, mut session) = open("hold").await;
        {
            let pending = async {
                if rewind {
                    panic!(
                        "unexpected rewind completion: {:?}",
                        session.rewind_conversation("m").await
                    );
                } else {
                    panic!(
                        "unexpected history completion: {:?}",
                        session.read_prompt_history().await
                    );
                }
            };
            tokio::pin!(pending);
            tokio::select! {
                _ = &mut pending => unreachable!(),
                () = received(&peer) => {}
            }
            assert_eq!(
                session.read_prompt_history().await,
                Err(PromptHistoryFailure::Busy)
            );
            assert_eq!(
                session.rewind_conversation("other").await,
                Err(RewindFailure::NotApplied)
            );
        }
        let message = "protocol: Native control caller cancelled";
        assert_eq!(
            next(&mut session).await,
            Event::SessionFailed {
                message: message.into()
            }
        );
        let wire = close(&peer, session, Some(message)).await;
        assert_eq!(wire.len(), 4);
        assert_eq!(wire[3]["method"], "thread/read");
        assert_eq!(
            wire[3]["params"],
            json!({"threadId":"thread","includeTurns":false})
        );
    }
}

#[tokio::test]
async fn only_one_question_answer_can_be_in_flight() {
    let (peer, mut session) = open("hold").await;
    let answer = |text: &str| Command::SteerQuestion { text: text.into() };
    assert!(
        matches!(session.send(answer("early")).await,Err(ProviderError::Protocol(s)) if s=="The active Codex turn changed. Retry sending your answer.")
    );
    send(&session, "turn", "start").await;
    admitted(&session, "turn").await;
    let second = async {
        received(&peer).await;
        assert!(matches!(
            session.send(answer("second")).await,
            Err(ProviderError::Backpressure("question answer"))
        ));
        fs::write(peer.file("answer"), []).unwrap();
    };
    let (first, ()) = tokio::join!(session.send(answer("first")), second);
    first.unwrap();
    assert_eq!(
        next(&mut session).await,
        finished("turn", TurnOutcome::Completed)
    );
    let wire = close(&peer, session, None).await;
    assert_eq!(wire.len(), 5);
    assert_eq!(wire[4]["method"], "turn/steer");
    assert_eq!(wire[4]["params"]["expectedTurnId"], "old");
    assert_eq!(wire[4]["params"]["input"][0]["text"], "first");
}

#[tokio::test]
async fn active_and_finished_ids_are_rejected_before_a_second_start() {
    for completed in [false, true] {
        let (peer, mut session) = open("success").await;
        send(&session, "t", "first").await;
        admitted(&session, "t").await;
        if completed {
            session
                .send(Command::Steer {
                    text: "continue".into(),
                })
                .await
                .unwrap();
            assert_eq!(
                next(&mut session).await,
                finished("t", TurnOutcome::Completed)
            );
        }
        send(&session, "t", "duplicate").await;
        let message = "protocol: duplicate turn ID";
        assert_eq!(
            next(&mut session).await,
            Event::SessionFailed {
                message: message.into()
            }
        );
        if !completed {
            assert!(
                matches!(next(&mut session).await,Event::TurnFinished{turn_id,outcome:TurnOutcome::Failed{message}} if turn_id=="t" && message.starts_with("Codex app-server exited ("))
            );
        }
        let wire = close(&peer, session, Some(message)).await;
        assert_eq!(wire.len(), if completed { 5 } else { 4 });
        assert_eq!(
            wire.iter()
                .filter(|row| row["method"] == "turn/start")
                .count(),
            1
        );
    }
}

// On a current-thread runtime the actor cannot observe the queued request until
// this task yields. Both the queue and the close notification are then ready.
#[tokio::test(flavor = "current_thread")]
async fn shutdown_distinguishes_queued_native_controls_from_dispatched_ones() {
    for dispatched in [false, true] {
        for rewind in [false, true] {
            let (peer, session) = open("hold").await;
            timeout(Duration::from_secs(10), async {
                let pending = async {
                    if rewind {
                        let failure = if dispatched {
                            RewindFailure::Unknown
                        } else {
                            RewindFailure::NotApplied
                        };
                        assert_eq!(session.rewind_conversation("m").await, Err(failure));
                    } else {
                        let failure = if dispatched {
                            PromptHistoryFailure::Unavailable
                        } else {
                            PromptHistoryFailure::Busy
                        };
                        assert_eq!(session.read_prompt_history().await, Err(failure));
                    }
                };
                tokio::pin!(pending);
                tokio::select! {
                    biased;
                    _ = &mut pending => panic!("native command finished before close"),
                    () = std::future::ready(()) => {}
                }
                if dispatched {
                    received(&peer).await;
                } else {
                    assert_eq!(
                        session.read_prompt_history().await,
                        Err(PromptHistoryFailure::Busy)
                    );
                    assert_eq!(
                        session.rewind_conversation("other").await,
                        Err(RewindFailure::NotApplied)
                    );
                }
                session.send(Command::Close).await.unwrap();
                pending.await;
            })
            .await
            .unwrap();
            let wire = close(&peer, session, None).await;
            assert_eq!(wire.len(), if dispatched { 4 } else { 3 });
            if dispatched {
                assert_eq!(wire[3]["method"], "thread/read");
            }
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn canceled_queued_answer_never_consumes_the_active_question_slot() {
    let (peer, mut session) = open("hold").await;
    send(&session, "t", "start").await;
    admitted(&session, "t").await;
    let answer = |text: &str| Command::SteerQuestion { text: text.into() };
    // Poll through enqueue once, then drop the waiter before yielding to the actor.
    tokio::select! {
        biased;
        result = session.send(answer("withdrawn")) => panic!("unexpected response: {result:?}"),
        () = std::future::ready(()) => {}
    }
    let release = async {
        received(&peer).await;
        fs::write(peer.file("answer"), []).unwrap();
    };
    let (result, ()) = tokio::join!(session.send(answer("selected")), release);
    result.unwrap();
    assert_eq!(
        next(&mut session).await,
        finished("t", TurnOutcome::Completed)
    );
    let wire = close(&peer, session, None).await;
    assert_eq!(wire.len(), 5);
    assert_eq!(wire[4]["method"], "turn/steer");
    assert_eq!(wire[4]["params"]["input"][0]["text"], "selected");
}
