use super::*;

#[tokio::test]
async fn no_wait_send_reports_a_handshake_failure_while_cleanup_is_pending() {
    use crate::{
        session_context::SessionContext,
        transport::{SessionFrame, SessionOutput},
    };
    use futures_util::poll;

    let f = Fixture::new("hang").await;
    let agent = warm_codex::codex(&f).await;
    let (out, mut rx) = SessionOutput::channel(2);
    let session = SessionContext::new(out, false);
    let request = json!({
        "type":"send_agent_message_request", "agentId":agent.id, "requestId":"send",
        "messageId":"once", "text":"offline", "sendAckTimeoutMs":20_000
    });
    let mut send = Box::pin(f.dispatcher.dispatch_session(request, &session));
    timeout(Duration::from_secs(5), async {
        while f.logs("descendant").await.is_empty() {
            assert!(poll!(&mut send).is_pending());
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    // Poll both deadlines together. The handshake has timed out, but the
    // provider process and its stubborn descendant still need to be joined.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(21)).await;
    assert!(poll!(&mut send).is_pending());
    tokio::time::resume();
    let SessionFrame::Json(response) = rx.try_recv().unwrap() else {
        panic!("missing handshake rejection");
    };
    session.shutdown();
    assert!(
        timeout(Duration::from_secs(10), send)
            .await
            .unwrap()
            .is_none()
    );
    f.dispatcher.shutdown().await;
    f.reaped().await;
    assert_eq!(rx.len(), 0);
    assert!(f.logs("prompt").await.is_empty());
    assert_eq!(response["payload"]["accepted"], false);
    assert!(response["payload"].get("startupPending").is_none());
    assert!(
        response["payload"]["error"]
            .as_str()
            .unwrap()
            .contains("Provider startup failed")
    );
}

#[tokio::test]
async fn cancellation_after_native_handshake_fences_both_provider_kinds_before_prompt() {
    timeout(Duration::from_secs(30), async {
        for provider in ["pi", "codex"] {
            let f = Fixture::with_limit(1, "").await;
            let id = &uuid::Uuid::new_v4().to_string();
            let response = f
                .dispatcher
                .dispatch(json!({"type":"agent.create.request","requestId":"new",
                "agentId":id,"config":{"provider":provider,"cwd":f._cwd.path()}}))
                .await;
            assert_eq!(response["payload"]["agent"]["id"], *id);
            let timeline = &f.runs.inner.timeline;
            let mut record = f
                .dispatcher
                .storage()
                .agents
                .get(id)
                .unwrap()
                .as_ref()
                .clone();
            record.extra.insert(
                "env".into(),
                json!({"HOME":f._cwd.path(),"PI_CODING_AGENT_DIR":f._cwd.path(),"LANG":"C"}),
            );
            let user = json!({"type":"timeline","provider":provider,"turnId":"old",
                "item":{"type":"user_message","text":"queued","clientMessageId":"msg"}});
            let token = timeline.begin_run(id, user, "fp".into()).await.unwrap();
            let mut live = timeline.subscribe(id, None).await.unwrap();
            let startup = f.runs.inner.startup_processes.available_permits();
            let permit = f.runs.acquire_process().await.unwrap();
            let prepared = f.runs.prepare(&record, None).await.unwrap();
            assert_eq!(f.logs("spawn").await.len(), 1);
            timeline
                .cancel_if_turn(id, Some("old".into()))
                .await
                .unwrap();
            let canceled = live.recv().await.unwrap();
            let event = &canceled["payload"]["event"];
            assert_eq!(event["provider"], provider);
            assert_eq!(event["type"], "turn_canceled");
            assert_eq!(event["turnId"], "old");
            assert_eq!(event["reason"], "aborted");
            let snapshot = f.dispatcher.manager().get(id).await.unwrap();
            assert_eq!(snapshot.phase, AgentPhase::Idle);
            let settled = f.dispatcher.storage().agents.get(id).unwrap();
            let Err(error) = f
                .runs
                .send_prepared(&record, prepared, "must not launch", "old", token, None)
                .await
            else {
                panic!("canceled native target accepted a prompt");
            };
            assert_eq!(
                (error.code, error.message.as_ref()),
                ("STALE_RUN", "Provider run is no longer current")
            );
            drop(permit);
            timeline.cancel_run(id).await.unwrap();
            timeline.retire(id).await;
            assert!(matches!(
                live.recv().await,
                Err(tokio::sync::broadcast::error::RecvError::Closed)
            ));
            assert_eq!(f.dispatcher.manager().get(id).await.unwrap(), snapshot);
            assert_eq!(f.dispatcher.storage().agents.get(id).unwrap(), settled);
            assert!(!settled.extra.contains_key("providerResume"));
            f.reaped().await;
            assert!(f.logs("prompt").await.is_empty());
            assert_eq!(f.runs.inner.startup_processes.available_permits(), startup);
            assert_eq!(f.runs.inner.processes.available_permits(), 1);
            assert_eq!(f.runs.admission_snapshot()["inflight"], 0);
            assert_eq!(f.runs.admission_snapshot()["queued"], 0);
            f.runs.shutdown().await;
            f.dispatcher.shutdown().await;
        }
    })
    .await
    .expect("native cancellation did not drain");
}

#[tokio::test]
async fn invalid_batches_and_archived_records_fail_before_admission_or_disk_receipt() {
    let f = Fixture::with_limit(1, "").await;
    let id = &f.agent;
    let mut first = turn("codex", "one", "switch");
    let mut second = turn("codex", "two", "ordinary");
    second.provider_switch = None;
    let batch = [first.clone(), second.clone()];
    let initial = f.runs.admission_snapshot();
    let before = f.dispatcher.storage().agents.get(id).unwrap();
    let err = f.runs.start_batch_locked(id, &batch).await.unwrap_err();
    assert_eq!(
        (err.code, err.message.as_ref()),
        ("INTERNAL_ERROR", "Invalid provider switch batch")
    );
    first.session_mode = Some("unknown".into());
    let err = f.runs.start_batch_locked(id, &[first]).await.unwrap_err();
    assert_eq!(
        (err.code, err.message.as_ref()),
        (
            "UNSUPPORTED_REQUEST",
            "Queued session modes are not integrated yet"
        )
    );
    let mut invalid = before.as_ref().clone();
    invalid.provider = "pi".into();
    invalid.extra.insert(
        "providerFreshSessionId".into(),
        json!("reserved-for-claude"),
    );
    let Err(err) = f.runs.prepare(&invalid, None).await else {
        panic!("invalid fresh session launched")
    };
    assert_eq!(
        (err.code, err.message.as_ref()),
        ("INTERNAL_ERROR", "Invalid fresh provider state")
    );
    f.assert_source_unchanged(&before).await;
    let response = f
        .dispatcher
        .dispatch(json!({"type":"archive_agent_request","requestId":"archive","agentId":id}))
        .await;
    assert_eq!(response["type"], "agent_archived");
    let archived = f.dispatcher.storage().agents.get(id).unwrap();
    let err = f.runs.start_batch_locked(id, &[second]).await.unwrap_err();
    assert_eq!(
        (err.code, err.message.as_ref()),
        ("CONFLICT", "Agent is archived")
    );
    f.assert_source_unchanged(&archived).await;
    assert_eq!(f.runs.admission_snapshot(), initial);
    assert!(f.logs("spawn").await.is_empty());
    f.runs.shutdown().await;
    f.dispatcher.shutdown().await;
}

#[test]
fn provider_executable_must_be_a_regular_executable_file() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("bin");
    std::fs::create_dir(&dir).unwrap();
    let path = root.path().to_str();
    assert!(!check_executable(Path::new("bin"), path));
    let binary = root.path().join("peer");
    std::fs::write(&binary, b"#!/bin/sh\nexit 0\n").unwrap();
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(!check_executable(&binary, path));
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert!(check_executable(Path::new("peer"), path));
}
