use super::*;
use serde_json::json;

fn state() -> (Actions, SessionSpec) {
    let mut spec = SessionSpec::new(ProviderKind::Claude, "offline", "/offline");
    spec.queue_capacity = 1;
    spec.max_frame_bytes = 4;
    (
        Actions {
            question_steer: None,
            outbox: VecDeque::new(),
            startup_handles: vec![],
            writes: VecDeque::new(),
            active: HashSet::new(),
            finished: VecDeque::new(),
            ready: false,
            failure: None,
            close: false,
            turn_started: watch::channel(NativeAdmission::default()).0,
            native: None,
            history_task: None,
        },
        spec,
    )
}
fn protocol(result: Result<()>, reason: &str) {
    assert!(matches!(result,Err(ProviderError::Protocol(s)) if s==reason));
}

#[test]
fn actor_checks_all_queue_bounds_before_publishing() {
    let (mut a, s) = state();
    let persist = || {
        Action::Emit(ProviderEvent::PersistenceUpdated(ResumeHandle {
            provider: s.provider,
            cwd: s.cwd.clone(),
            native_id: "id".into(),
        }))
    };
    a.apply(vec![persist()], &s).unwrap();
    assert!(a.outbox.is_empty() && a.turn_started.borrow().persistence.is_none());
    assert!(matches!(
        a.apply(vec![persist()], &s),
        Err(ProviderError::Backpressure("handshake persistence"))
    ));
    assert!(matches!(
        a.apply((0..20).map(|_| Action::Close).collect(), &s),
        Err(ProviderError::Backpressure("codec actions"))
    ));
    assert!(!a.close);
    a.apply(
        vec![
            Action::Emit(ProviderEvent::Ready),
            Action::Emit(ProviderEvent::Ready),
        ],
        &s,
    )
    .unwrap();
    assert!(
        matches!(a.outbox.pop_front(),Some(ProviderEvent::PersistenceUpdated(h)) if h.native_id=="id")
    );
    assert_eq!(a.outbox.pop_front(), Some(ProviderEvent::Ready));
    assert!(a.outbox.is_empty());
    protocol(
        a.apply(vec![Action::WriteJson(json!("123"))], &s),
        "stdin frame exceeds limit",
    );
    a.apply(
        vec![Action::WriteJson(json!("12")), Action::WriteJson(json!(0))],
        &s,
    )
    .unwrap();
    assert!(matches!(
        a.apply(vec![Action::WriteJson(json!(1))], &s),
        Err(ProviderError::Backpressure("stdin"))
    ));
    assert_eq!(
        a.writes.into_iter().collect::<Vec<_>>(),
        [b"\"12\"\n".to_vec(), b"0\n".to_vec()]
    );
}

#[test]
fn admission_and_terminal_cache_are_scoped_to_the_command() {
    let (mut a, s) = state();
    let start = || Action::TurnStarted {
        turn_id: "a".into(),
    };
    let prompt = |id: &str| Action::PromptSubmitted {
        turn_id: "a".into(),
        message_id: id.into(),
    };
    protocol(
        a.apply(vec![start()], &s),
        "turn admission without an active command",
    );
    let reason = "Invalid submitted prompt identity";
    protocol(a.apply(vec![prompt("id")], &s), reason);
    a.active.insert("a".into());
    for id in ["", &"a".repeat(1025)] {
        protocol(a.apply(vec![prompt(id)], &s), reason);
    }
    assert!(a.turn_started.borrow().prompt.is_none());
    a.apply(vec![start(), prompt("id")], &s).unwrap();
    let fail = |id: &str| ProviderEvent::TurnFinished {
        turn_id: id.into(),
        outcome: TurnOutcome::Failed {
            message: "failed".into(),
        },
    };
    a.apply(vec![Action::Emit(fail("a")), Action::Emit(fail("a"))], &s)
        .unwrap();
    assert!(matches!(&a.turn_started.borrow().turn,Some(TurnAdmission::Started(id)) if id=="a"));
    assert!(a.active.is_empty());
    assert_eq!(a.outbox.len(), 1);
    for i in 0..256 {
        a.emit(fail(&i.to_string()));
    }
    assert_eq!(a.finished.len(), 256);
    assert_eq!(a.finished.front().unwrap(), "0");
    for msg in ["first", "second"] {
        a.emit(ProviderEvent::SessionFailed {
            message: msg.into(),
        });
    }
    assert_eq!(a.failure.as_deref(), Some("first"));
    assert_eq!(a.outbox.len(), 258);
}

#[tokio::test]
async fn stale_native_completions_cannot_consume_another_request() {
    let (mut a, mut s) = state();
    let read = |request_id| Action::ReadClaudePromptHistory {
        request_id,
        session_id: "id".into(),
    };
    let history = |request_id| Action::PromptHistoryComplete {
        request_id,
        result: Err(PromptHistoryFailure::Unsupported),
    };
    let rewind = |request_id| Action::RewindComplete {
        request_id,
        result: Err(RewindFailure::NotApplied),
    };
    let reason = "Unexpected Claude file effect";
    protocol(a.apply(vec![read(1)], &s), reason);
    a.apply(
        vec![
            history(1),
            rewind(1),
            Action::QuestionSteered { accepted: true },
        ],
        &s,
    )
    .unwrap();
    let (reply, rx) = oneshot::channel();
    a.native = Some(
        NativeRequest::Rewind {
            message_id: "m".into(),
            reply,
        }
        .prepare(1, Instant::now())
        .0,
    );
    protocol(a.apply(vec![read(1)], &s), reason);
    a.apply(vec![history(1), rewind(2), rewind(1)], &s).unwrap();
    assert!(matches!(rx.await.unwrap(), Err(RewindFailure::NotApplied)));
    let (reply, rx) = oneshot::channel();
    a.native = Some(
        NativeRequest::PromptHistory { reply }
            .prepare(2, Instant::now())
            .0,
    );
    protocol(a.apply(vec![read(1)], &s), reason);
    s.provider = ProviderKind::Codex;
    protocol(a.apply(vec![read(2)], &s), reason);
    assert!(a.history_task.is_none());
    a.apply(vec![rewind(2), history(1), history(2)], &s)
        .unwrap();
    assert_eq!(rx.await.unwrap(), Err(PromptHistoryFailure::Unsupported));
    assert!(a.native.is_none());
    for accepted in [true, false] {
        let (reply, rx) = oneshot::channel();
        a.question_steer = Some(reply);
        a.apply(vec![Action::QuestionSteered { accepted }], &s)
            .unwrap();
        let result = rx.await.unwrap();
        if accepted {
            result.unwrap();
        } else {
            protocol(
                result,
                "The active Codex turn did not accept the answer. Retry sending your answer.",
            );
        }
    }
}

#[tokio::test]
async fn native_reader_counts_raw_bytes_before_stripping_cr_and_stops_on_lost_consumer() {
    let dir = tempfile::tempdir().unwrap();
    for (body, limit, closed) in [
        ("\n\r\n猫\r\n{}\n", 4, false),
        ("猫\r\n", 3, false),
        ("{}\ntr", 2, false),
        ("{}\n", 2, true),
    ] {
        let mut child = ProcessCommand::new("/usr/bin/printf")
            .args(["%s", body])
            .current_dir(dir.path())
            .env_clear()
            .env("HOME", dir.path())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let (tx, mut rx) = mpsc::channel(4);
        if closed {
            rx.close();
        }
        let stdout = child.stdout.take().unwrap();
        timeout(Duration::from_secs(5), read_frames(stdout, tx, limit))
            .await
            .unwrap();
        assert!(child.wait().await.unwrap().success());
        match (closed, limit) {
            (true, _) => {}
            (false, 4) => {
                assert!(matches!(rx.recv().await,Some(Input::Frame(v)) if v=="猫".as_bytes()));
                assert!(matches!(rx.recv().await,Some(Input::Frame(v)) if v==b"{}"));
                assert!(matches!(rx.recv().await, Some(Input::Eof)));
            }
            (false, 3) => assert!(
                matches!(rx.recv().await,Some(Input::Error(s)) if s=="stdout frame exceeds limit")
            ),
            (false, 2) => {
                assert!(matches!(rx.recv().await,Some(Input::Frame(v)) if v==b"{}"));
                assert!(
                    matches!(rx.recv().await,Some(Input::Error(s)) if s=="partial frame at EOF")
                );
            }
            _ => unreachable!(),
        }
        assert!(rx.recv().await.is_none());
    }
}
