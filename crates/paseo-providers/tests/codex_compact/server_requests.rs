//! Correlate events with the actual JSON-RPC replies, including ID types.
use super::*;

async fn form(session: &mut SessionHandle, native_turn: Value) -> String {
    let Event::InteractiveRequest { turn_id, request } = next(session).await else {
        panic!("expected an MCP approval");
    };
    assert_eq!(turn_id, "one");
    assert_eq!(request["name"], "CodexMcpElicitation");
    assert_eq!(request["metadata"]["threadId"], "thread");
    assert_eq!(request["metadata"].get("turnId"), Some(&native_turn));
    request["id"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn only_the_matching_thread_and_typed_id_can_resolve_a_buffered_form() {
    let (peer, mut session) = open("forms").await;
    send(&session, "one", "start").await;
    admitted(&session, "one").await;
    let number = form(&mut session, Value::Null).await;
    let string = form(&mut session, json!("")).await;
    assert_ne!(number, string);
    assert_eq!(
        next(&mut session).await,
        Event::PermissionCancelled {
            request_id: number.clone()
        }
    );

    let allow = |request_id: String| Command::ReplyPermission {
        request_id,
        decision: PermissionDecision::Allow {
            updated_input: None,
        },
    };
    assert!(
        matches!(session.send(allow(number)).await, Err(ProviderError::Protocol(s)) if s == "unknown Codex approval request")
    );
    session.send(allow(string.clone())).await.unwrap();
    assert_eq!(
        next(&mut session).await,
        finished("one", TurnOutcome::Completed)
    );
    assert!(
        matches!(session.send(allow(string)).await, Err(ProviderError::Protocol(s)) if s == "unknown Codex approval request")
    );
    let wire = close(&peer, session, None).await;
    assert_eq!(wire[3]["method"], "turn/start");
    let cancel =
        |id: i64| json!({"id":id,"result":{"action":"cancel","content":null,"_meta":null}});
    assert_eq!(
        &wire[4..],
        &[
            cancel(8),
            cancel(9),
            cancel(-7),
            json!({"id":"-7","result":{"action":"accept","content":{},"_meta":null}}),
        ]
    );
}

#[tokio::test]
async fn terminal_before_answer_rejects_the_waiter_and_late_success_is_inert() {
    let (peer, mut session) = open("late-answer").await;
    send(&session, "one", "start").await;
    admitted(&session, "one").await;
    let reply = session.send(Command::SteerQuestion {
        text: "answer".into(),
    });
    assert!(
        matches!(timeout(Duration::from_secs(5), reply).await.unwrap(),
        Err(ProviderError::Protocol(s)) if s == "The active Codex turn did not accept the answer. Retry sending your answer.")
    );
    assert_eq!(
        next(&mut session).await,
        finished("one", TurnOutcome::Completed)
    );
    // The same peer responds only after writing the delayed steer reply.
    send(&session, "two", "/compact").await;
    admitted(&session, "two").await;
    for delta in ["before", "after"] {
        assert_eq!(
            next(&mut session).await,
            Event::TextDelta {
                turn_id: "two".into(),
                message_id: None,
                text: delta.into()
            }
        );
    }
    assert_eq!(
        next(&mut session).await,
        finished("two", TurnOutcome::Completed)
    );
    let wire = close(&peer, session, None).await;
    assert_eq!(wire.len(), 6);
    assert_eq!(wire[4]["method"], "turn/steer");
    assert_eq!(wire[4]["params"]["expectedTurnId"], "old");
    assert_eq!(wire[4]["params"]["input"][0]["text"], "answer");
    assert_eq!(wire[5]["method"], "thread/compact/start");
}
