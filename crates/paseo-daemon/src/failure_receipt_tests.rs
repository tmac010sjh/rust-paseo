//! The live terminal, settled wait and next process must tell the same story.
use super::*;
use crate::failure_diagnostics::{FailureDiagnostic, METADATA_KEY};

#[test]
fn provider_headlines_preserve_actionable_categories_without_copying_partial_output() {
    let cases: &[(&str, &str, &[&str])] = &[
        (
            "PROVIDER_RATE_LIMITED",
            "Provider rate limited (HTTP 429): ",
            &[
                "Rate Limit",
                "rate_limit",
                "too many requests",
                "ed API error (429): retry later",
            ],
        ),
        (
            "PROVIDER_PERMISSION_DENIED",
            "Provider denied the request (HTTP 403): ",
            &[
                "permission_error",
                "non_agent_workload_not_allowed",
                "xc API error (403): unavailable",
            ],
        ),
        (
            "PROVIDER_QUOTA_EXHAUSTED",
            "Provider quota or balance exhausted: ",
            &["insufficient_quota", "insufficient balance"],
        ),
        (
            "PROVIDER_TIMEOUT",
            "Provider request timed out: ",
            &["timed out", "timeout", "deadline exceeded"],
        ),
        (
            "PROVIDER_REQUEST_ABORTED",
            "Provider aborted the request: ",
            &["aborted"],
        ),
    ];
    for (code, prefix, headlines) in cases {
        for text in *headlines {
            let failure = FailureDiagnostic::from_terminal(
                AGENT,
                "pi",
                Some("turn"),
                &json!({"error":format!("{text} (stopReason=error) 429 partial-text")}),
            );
            assert_eq!(failure.summary(), format!("[{code}] {prefix}{text}"));
            assert_eq!(failure.exit_code, None);
            assert!(failure.recovery.is_none());
        }
    }
    for (raw, expected) in [
        ("  \t\n", "Provider reported a failed turn"),
        ("Pi exited ", "Provider turn failed: Pi exited"),
        (
            "bad startup",
            "Provider could not start or initialize the session",
        ),
        (
            "app-server exited",
            "Provider process exited before completing the turn",
        ),
        (
            "process exited",
            "Provider process exited before completing the turn",
        ),
        (
            "invalid Pi stream",
            "Provider emitted an invalid or unsupported protocol frame",
        ),
        (
            "invalid Pi prompt identity",
            "Provider emitted an invalid or unsupported protocol frame",
        ),
        ("stdout: unavailable", "Provider process I/O failed"),
        ("stdin: unavailable", "Provider process I/O failed"),
        ("I/O failure", "Provider process I/O failed"),
        (
            "stopped before completing",
            "Provider stream closed before completing the turn",
        ),
        (
            "stdout closed",
            "Provider stream closed before completing the turn",
        ),
    ] {
        let failure = FailureDiagnostic::from_terminal(AGENT, "pi", None, &json!({"error":raw}));
        assert_eq!(failure.message, expected);
        assert!(failure.summary().ends_with(expected));
        assert!(failure.exit_code.is_none());
    }
}

#[tokio::test]
async fn failed_turn_is_reported_once_even_after_late_cancel_and_reopening() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let created = d
        .dispatch(
            json!({"type":"agent.create.request","requestId":"create","agentId":AGENT,
        "config":{"provider":"pi","cwd":home.path()}}),
        )
        .await;
    assert_eq!(created["payload"]["agent"]["id"], AGENT);
    let timeline = d.timeline_for_test();
    let wait = json!({"type":"wait_for_finish_request","requestId":"wait","agentId":AGENT});
    let mut last = None;
    for (id, headline, code, message) in [
        (
            "lost",
            "event could not be committed",
            "PROVIDER_EVENT_COMMIT_FAILED",
            "Provider event could not be committed",
        ),
        (
            "full",
            "permission queue overflow",
            "PROVIDER_PERMISSION_OVERFLOW",
            "Provider pending permission queue exceeded its limit",
        ),
        (
            "io",
            "stdin: stream unavailable",
            "PROVIDER_IO_ERROR",
            "Provider process I/O failed",
        ),
        (
            "aborted",
            "aborted by peer",
            "PROVIDER_REQUEST_ABORTED",
            "Provider aborted the request: aborted by peer",
        ),
    ] {
        let user = json!({"type":"timeline","provider":"pi","turnId":id,"item":{"type":"user_message","text":id,"clientMessageId":id}});
        let token = timeline
            .begin_run(AGENT, user, format!("fp-{id}"))
            .await
            .unwrap();
        let running = d.manager().get(AGENT).await.unwrap();
        let mut live = timeline.subscribe(AGENT, None).await.unwrap();
        let failure = json!({"type":"turn_failed","provider":"pi","turnId":id,"error":format!("{headline} (stopReason=error) omitted-partial-text")});
        timeline
            .finish_run(AGENT, token, failure.clone())
            .await
            .unwrap();
        let summary = format!("[{code}] {message}");
        let record = d.storage().agents.get(AGENT).unwrap();
        let diagnostic = &record.metadata[METADATA_KEY];
        assert_eq!(diagnostic["turnId"], id);
        assert_eq!(diagnostic["code"], code);
        assert_eq!(diagnostic["message"], message);
        assert_eq!(record.extra["lastError"], summary);
        assert_eq!(record.last_status, "error");
        let error_row = timeout(Duration::from_secs(5), live.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            error_row["payload"]["event"]["item"],
            json!({"type":"error","message":summary})
        );
        let terminal = timeout(Duration::from_secs(5), live.recv())
            .await
            .unwrap()
            .unwrap();
        let event = &terminal["payload"]["event"];
        assert_eq!(event["type"], "turn_failed");
        assert_eq!(event["turnId"], id);
        assert_eq!(event["code"], code);
        assert_eq!(event["error"], summary);
        assert_eq!(
            serde_json::from_str::<Value>(event["diagnostic"].as_str().unwrap()).unwrap(),
            *diagnostic
        );
        let settled = d.manager().get(AGENT).await.unwrap();
        assert_eq!(settled.revision, running.revision + 1);
        assert_eq!(
            timeline
                .finish_run(AGENT, token, failure)
                .await
                .unwrap_err()
                .code,
            "STALE_RUN"
        );
        timeline.cancel_run(AGENT).await.unwrap();
        assert_eq!(d.manager().get(AGENT).await.unwrap(), settled);
        assert!(matches!(
            live.receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
        let answer = d.dispatch(wait.clone()).await;
        assert_eq!(answer["type"], "wait_for_finish_response");
        let p = &answer["payload"];
        assert_eq!(p["requestId"], "wait");
        assert_eq!(p["status"], "error");
        assert_eq!(p["error"], summary);
        assert_eq!(p["final"]["lastError"], summary);
        assert!(!answer.to_string().contains("omitted-partial-text"));
        last = Some((diagnostic.clone(), summary));
    }
    drop(timeline);
    d.shutdown().await;
    drop(d);
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let (diagnostic, summary) = last.unwrap();
    assert_eq!(
        d.storage().agents.get(AGENT).unwrap().metadata[METADATA_KEY],
        diagnostic
    );
    assert_eq!(d.dispatch(wait).await["payload"]["error"], summary);
    let rows = d.storage().timelines.tail(AGENT, 20).await.unwrap().rows;
    assert_eq!(rows.len(), 8);
    for pair in rows.as_chunks::<2>().0 {
        assert_eq!(pair[0].entry.item["type"], "user_message");
        assert_eq!(pair[1].entry.item["type"], "error");
        assert!(
            !pair[1]
                .entry
                .item
                .to_string()
                .contains("omitted-partial-text")
        );
    }
    d.shutdown().await;
}
