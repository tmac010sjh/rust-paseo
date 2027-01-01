use super::{
    EOF_CASES, Tail, compare, install_writer,
    support::{Peer, ready},
};
use paseo_providers::{
    CodecError, CodecEvent as Event, Command, PermissionDecision, ProviderKind, SessionHandle,
    TurnOutcome,
};

async fn turn(
    session: &mut SessionHandle,
    kind: ProviderKind,
    ordinal: u32,
    tail: Tail,
) -> Vec<Event> {
    let id = format!("turn-{ordinal}");
    session
        .send(Command::Send {
            turn_id: id.clone(),
            text: format!("第{ordinal}轮"),
        })
        .await
        .unwrap();
    let tool = if kind == ProviderKind::Antigravity {
        format!("agy-step-{}", ordinal * 4 + 2)
    } else {
        format!("tool-{ordinal}")
    };
    let mut events = vec![];
    let mut text = String::new();
    let mut thinking = String::new();
    let (mut tools, mut results, mut approvals, mut ends, mut failures) = (0, 0, 0, 0, 0);
    while let Some(event) = session.events.recv().await {
        let owner = match &event {
            Event::TextDelta {
                turn_id,
                text: delta,
                ..
            } => {
                text.push_str(delta);
                turn_id
            }
            Event::ThinkingDelta {
                turn_id,
                text: delta,
                ..
            } => {
                thinking.push_str(delta);
                turn_id
            }
            Event::ToolCall {
                turn_id, tool_id, ..
            } => {
                assert_eq!(tool_id, &tool);
                tools += 1;
                turn_id
            }
            Event::ToolResult {
                turn_id,
                tool_id,
                is_error: false,
                ..
            } => {
                assert_eq!(tool_id, &tool);
                results += 1;
                turn_id
            }
            Event::ProviderSubagent { turn_id, .. } if kind == ProviderKind::Claude => turn_id,
            Event::PermissionRequest {
                request_id,
                turn_id: Some(turn_id),
                ..
            } => {
                approvals += 1;
                session
                    .send(Command::ReplyPermission {
                        request_id: request_id.clone(),
                        decision: PermissionDecision::Allow {
                            updated_input: (kind == ProviderKind::Claude)
                                .then(|| serde_json::json!({"command":"echo allowed"})),
                        },
                    })
                    .await
                    .unwrap();
                turn_id
            }
            Event::TurnFinished { turn_id, outcome } => {
                ends += 1;
                match tail {
                    Tail::Live | Tail::Lf => assert_eq!(*outcome, TurnOutcome::Completed),
                    Tail::Bare | Tail::Truncated => {
                        assert!(matches!(outcome, TurnOutcome::Failed { .. }))
                    }
                }
                turn_id
            }
            Event::SessionFailed { .. } if tail != Tail::Live => {
                failures += 1;
                events.push(event);
                continue;
            }
            _ => panic!("unexpected event: {event:?}"),
        };
        assert_eq!(owner, &id, "misrouted event: {event:?}");
        events.push(event);
        if ends == 1 && tail == Tail::Live {
            break;
        }
    }
    assert_eq!(
        text,
        format!("第{ordinal}轮 🌏\u{2028}\n done"),
        "{events:?}"
    );
    assert_eq!(thinking, "reason");
    assert_eq!((tools, ends), (1, 1));
    assert_eq!(failures, usize::from(tail != Tail::Live));
    assert_eq!(
        (results, approvals),
        if kind == ProviderKind::Antigravity {
            (1, 0)
        } else {
            (0, 1)
        }
    );
    events
}

async fn run(kind: ProviderKind, tail: Tail, plan: &str) -> Vec<Event> {
    let mut peer = Peer::new(
        kind,
        if kind == ProviderKind::Antigravity {
            "thinking"
        } else {
            "snapshot"
        },
    );
    peer.spec.binary = install_writer(
        peer.home.path(),
        &peer.spec.binary,
        &mut peer.spec.env,
        plan,
        tail,
    );
    let mut session = peer.spawn().await;
    let handle = ready(&mut session).await;
    assert_eq!(handle.provider, kind);
    assert_eq!(handle.cwd, peer.home.path());
    assert_eq!(
        handle.native_id,
        match kind {
            ProviderKind::Claude => "claude-native",
            ProviderKind::Codex => "codex-native",
            ProviderKind::Antigravity => "agy-native",
            ProviderKind::OpenCode => unreachable!("separate ACP fixture"),
        }
    );
    let mut events = turn(&mut session, kind, 1, tail).await;
    if tail == Tail::Live {
        events.extend(turn(&mut session, kind, 2, tail).await);
    } else {
        assert!(matches!(
            session
                .send(Command::Send {
                    turn_id: "after-eof".into(),
                    text: "must not run".into()
                })
                .await,
            Err(CodecError::Closed)
        ));
    }
    let report = session.close().await.unwrap();
    assert_eq!(report.pending_count, 0, "{report:?}");
    assert!(
        session.events.recv().await.is_none(),
        "extra events after close"
    );
    if tail == Tail::Live {
        assert!(report.error.is_none(), "{report:?}");
    } else {
        assert_eq!(report.code, Some(0), "{report:?}");
        let error = report.error.expect("unsolicited EOF must fail the session");
        assert!(
            error.contains(if tail == Tail::Lf {
                "stdout closed unexpectedly"
            } else {
                "partial frame at EOF"
            }),
            "{error}"
        );
        assert!(events.contains(&Event::SessionFailed { message: error }));
    }
    events
}

async fn matrix(kind: ProviderKind) {
    for tail in [Tail::Live].into_iter().chain(EOF_CASES) {
        compare(&format!("{kind:?} {tail:?}"), |plan| run(kind, tail, plan)).await;
    }
}

#[tokio::test]
async fn claude_stream_json() {
    matrix(ProviderKind::Claude).await;
}

#[tokio::test]
async fn codex_app_server() {
    matrix(ProviderKind::Codex).await;
}

#[tokio::test]
async fn antigravity_stream_json() {
    matrix(ProviderKind::Antigravity).await;
}
