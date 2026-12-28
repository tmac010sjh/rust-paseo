//! A terminal is an unsequenced lifecycle notification. Only a successful
//! append can consume a timeline sequence or expose an error row.
use super::*;
use std::fs;
use tokio::sync::broadcast::error::TryRecvError;

#[tokio::test]
async fn failed_diagnostic_append_returns_an_error_but_still_notifies_waiters_once() {
    let (home, timeline) = fixture().await;
    let token = begin_active_turn(&timeline).await;
    let running = timeline.manager.get(AGENT).await.unwrap();
    let mut live = timeline.subscribe(AGENT, None).await.unwrap();
    let path = home.path().join("timelines").join(format!("{AGENT}.jsonl"));
    let saved = path.with_extension("saved");
    fs::rename(&path, &saved).unwrap();
    fs::create_dir(&path).unwrap();
    let failure = json!({"type":"turn_failed","provider":"pi","turnId":"active","error":"timeout (stopReason=error) hidden"});
    let error = timeline
        .finish_run(AGENT, token, failure.clone())
        .await
        .unwrap_err();
    assert_eq!(
        (error.code, error.message.as_ref()),
        ("INTERNAL_ERROR", "Timeline persistence failed")
    );
    let idle = timeline.manager.get(AGENT).await.unwrap();
    assert_eq!(idle.phase, AgentPhase::Idle);
    assert_eq!(idle.revision, running.revision + 1);
    let record = timeline.storage.agents.get(AGENT).unwrap();
    assert_eq!(record.last_status, "error");
    let summary = "[PROVIDER_TIMEOUT] Provider request timed out: timeout";
    assert_eq!(record.extra["lastError"], summary);
    let terminal = live
        .receiver
        .try_recv()
        .expect("missing terminal after diagnostic append failure")
        .legacy();
    assert_eq!(terminal["type"], "agent_stream");
    assert!(terminal["payload"].get("seq").is_none());
    let event = &terminal["payload"]["event"];
    assert_eq!(event["type"], "turn_failed");
    assert_eq!(event["turnId"], "active");
    assert_eq!(event["error"], summary);
    assert!(!event.to_string().contains("hidden"));
    fs::remove_dir(&path).unwrap();
    fs::rename(saved, &path).unwrap();
    assert_eq!(
        timeline
            .finish_run(AGENT, token, failure)
            .await
            .unwrap_err()
            .code,
        "STALE_RUN"
    );
    timeline.cancel_run(AGENT).await.unwrap();
    assert_eq!(timeline.manager.get(AGENT).await.unwrap(), idle);
    assert_eq!(timeline.storage.agents.get(AGENT).unwrap(), record);
    assert!(matches!(live.receiver.try_recv(), Err(TryRecvError::Empty)));
    let next = timeline
        .publish(AGENT, super::event("retry"))
        .await
        .unwrap();
    assert_eq!(next["payload"]["seq"], 2);
    assert_eq!(*live.recv().await.unwrap(), next);
    let rows = timeline
        .storage
        .timelines
        .tail(AGENT, 5)
        .await
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1].entry.item["text"], "retry");
    timeline.retire(AGENT).await;
}

#[tokio::test]
async fn cancel_fences_the_generation_even_when_the_invalidated_timeline_cannot_reload() {
    let (home, timeline) = fixture().await;
    let token = begin_active_turn(&timeline).await;
    let running = timeline.manager.get(AGENT).await.unwrap();
    let mut live = timeline.subscribe(AGENT, None).await.unwrap();
    let path = home.path().join("timelines").join(format!("{AGENT}.jsonl"));
    let saved = path.with_extension("saved");
    fs::rename(&path, &saved).unwrap();
    fs::create_dir(&path).unwrap();
    let err = timeline
        .publish_run(AGENT, token, event("uncommitted"))
        .await
        .unwrap_err();
    assert_eq!(err.message, "Timeline persistence failed");
    assert!(matches!(live.receiver.try_recv(), Err(TryRecvError::Empty)));
    timeline
        .cancel_if_turn(AGENT, Some("older".into()))
        .await
        .unwrap();
    assert_eq!(timeline.manager.get(AGENT).await.unwrap(), running);
    timeline
        .cancel_if_turn(AGENT, Some("active".into()))
        .await
        .unwrap();
    let idle = timeline.manager.get(AGENT).await.unwrap();
    assert_eq!(idle.phase, AgentPhase::Idle);
    assert_eq!(idle.revision, running.revision + 1);
    assert_eq!(
        timeline.storage.agents.get(AGENT).unwrap().last_status,
        "idle"
    );
    let canceled = timeout(Duration::from_secs(5), live.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        canceled["payload"]["event"],
        json!({"type":"turn_canceled","turnId":"active","provider":"pi","reason":"aborted"})
    );
    assert!(canceled["payload"].get("seq").is_none());
    fs::remove_dir(&path).unwrap();
    fs::rename(saved, &path).unwrap();
    timeline.cancel_run(AGENT).await.unwrap();
    assert_eq!(
        timeline
            .publish_run(AGENT, token, event("late"))
            .await
            .unwrap_err()
            .code,
        "STALE_RUN"
    );
    assert_eq!(timeline.manager.get(AGENT).await.unwrap(), idle);
    assert!(matches!(live.receiver.try_recv(), Err(TryRecvError::Empty)));
    let snapshot = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert_eq!(snapshot.head, 1);
    assert_eq!(snapshot.rows.len(), 1);
    timeline.retire(AGENT).await;
}
