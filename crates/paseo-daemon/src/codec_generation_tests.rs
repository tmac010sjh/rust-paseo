//! Exercise the event boundary with a real offline session. The substitute
//! event channel lets us deliver old and current turns in a fixed order.
use super::*;
use CodecEvent::*;

fn request(turn: Option<&str>, input: Value) -> CodecEvent {
    PermissionRequest {
        request_id: "approve".into(),
        turn_id: turn.map(str::to_owned),
        tool_name: "read".into(),
        input,
    }
}

#[tokio::test]
async fn old_turn_permission_must_not_preempt_the_active_turn() {
    replay(vec![request(Some("old"), json!({"arg":"old"}))]).await;
}

#[tokio::test]
async fn old_turn_events_and_empty_deltas_do_not_enter_current_history() {
    let mut stale = vec![
        Ready,
        ProviderSubagent {
            turn_id: "old".into(),
            event: json!({}),
        },
        ToolCall {
            turn_id: "old".into(),
            tool_id: "t".into(),
            name: "other".into(),
            input: Value::Null,
        },
        ToolResult {
            turn_id: "old".into(),
            tool_id: "t".into(),
            result: json!("old"),
            is_error: true,
        },
        PermissionDenied {
            turn_id: "old".into(),
            action: "old".into(),
            display_name: None,
        },
        InteractiveRequest {
            turn_id: "old".into(),
            request: json!({}),
        },
        TurnFinished {
            turn_id: "old".into(),
            outcome: TurnOutcome::Completed,
        },
    ];
    for (turn, text) in [("old", "stale"), ("current", "")] {
        stale.push(TextDelta {
            turn_id: turn.into(),
            message_id: None,
            text: text.into(),
        });
        stale.push(ThinkingDelta {
            turn_id: turn.into(),
            message_id: None,
            text: text.into(),
        });
    }
    replay(stale).await;
}

async fn replay(prefix: Vec<CodecEvent>) {
    let f = Fixture::with_limit(1, "").await;
    let timeline = f.runs.inner.timeline.clone();
    let token=timeline.begin_run(&f.agent,json!({"type":"timeline","provider":"claude","turnId":"current","item":{"type":"user_message","text":"offline"}}),"one".into()).await.unwrap();
    let mut handle = f.prepare("claude").await.unwrap().handle;
    let (send, rx) = mpsc::channel(32);
    let _peer_events = std::mem::replace(&mut handle.events, rx);
    let mut provider = RunningProvider::Codec(handle);
    let run = Run {
        runs: f.runs.clone(),
        timeline: timeline.clone(),
        agent_id: f.agent.clone(),
        provider_name: "claude".into(),
        turn_id: "current".into(),
        token,
        stopped: watch::channel(false).1,
        pending_permissions: Default::default(),
        metrics: None,
        _permit: f.runs.acquire_process().await.unwrap(),
    };
    for e in prefix {
        send.try_send(e).unwrap();
    }
    let expected = [
        (
            TextDelta {
                turn_id: "current".into(),
                message_id: None,
                text: "answer".into(),
            },
            json!({"type":"timeline","provider":"claude","turnId":"current","item":{"type":"assistant_message","text":"answer"}}),
        ),
        (
            ThinkingDelta {
                turn_id: "current".into(),
                message_id: None,
                text: "plan".into(),
            },
            json!({"type":"timeline","provider":"claude","turnId":"current","item":{"type":"reasoning","text":"plan"}}),
        ),
        (
            ToolResult {
                turn_id: "current".into(),
                tool_id: "t".into(),
                result: json!("missing"),
                is_error: true,
            },
            json!({"type":"timeline","provider":"claude","turnId":"current","item":{"type":"tool_call","callId":"t","name":"tool","status":"failed","detail":{"type":"unknown","input":null,"output":"missing"},"error":{"message":"missing"}}}),
        ),
        (
            PermissionDenied {
                turn_id: "current".into(),
                action: "read".into(),
                display_name: Some("File".into()),
            },
            json!({"type":"timeline","provider":"claude","turnId":"current","item":{"type":"error","message":"Permission denied for File"}}),
        ),
        (
            request(None, Value::Null),
            json!({"type":"permission_requested","provider":"claude","request":{"kind":"tool","id":"approve","provider":"claude","name":"read"}}),
        ),
        (
            request(Some("current"), json!(123)),
            json!({"type":"permission_requested","provider":"claude","request":{"kind":"tool","id":"approve","provider":"claude","name":"read","input":{"value":123}}}),
        ),
        (
            PermissionCancelled {
                request_id: "approve".into(),
            },
            json!({"type":"permission_resolved","provider":"claude","requestId":"approve","resolution":{"behavior":"deny","interrupt":true}}),
        ),
        (
            TurnFinished {
                turn_id: "current".into(),
                outcome: TurnOutcome::Interrupted,
            },
            json!({"type":"turn_canceled","provider":"claude","turnId":"current","reason":"aborted"}),
        ),
    ];
    for (event, _) in &expected {
        send.try_send(event.clone()).unwrap();
    }
    drop(send);
    let mut got = vec![];
    while let Some(e) = next_event(&mut provider, &run).await.unwrap() {
        got.push(e);
    }
    if let RunningProvider::Codec(mut h) = provider {
        h.close().await.unwrap();
    }
    drop(run);
    timeline.cancel_run(&f.agent).await.unwrap();
    assert_eq!(f.runs.inner.processes.available_permits(), 1);
    assert_eq!(
        f.dispatcher
            .storage()
            .timelines
            .tail(&f.agent, 10)
            .await
            .unwrap()
            .rows
            .len(),
        1
    );
    f.runs.shutdown().await;
    f.reaped().await;
    f.dispatcher.shutdown().await;
    assert_eq!(got, expected.map(|(_, v)| v));
}

#[path = "permission_driver_tests.rs"]
mod permission_driver_tests;
