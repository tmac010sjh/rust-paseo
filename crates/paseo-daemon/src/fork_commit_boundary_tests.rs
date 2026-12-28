use super::*;

#[tokio::test]
async fn stale_generation_drops_the_uncommitted_file_and_keeps_the_pending_intent() {
    let f = Fixture::new().await;
    let source = fs::read(f.file(SOURCE)).unwrap();
    let (prepared, cut) = f.prepare(SOURCE, &uuid(5)).await;
    let target = prepared.persistence().native_id.clone();
    let mut command = f.command("c", prepared, cut).await;
    let RewindCommand::CommitClaude {
        expected_generation,
        ..
    } = &mut command
    else {
        unreachable!()
    };
    *expected_generation += 1;
    let timeline = f.timeline();
    let pending = timeline.storage.timelines.control(AGENT).await.unwrap();
    let error = timeline
        .request(AGENT, |tx| Command::Rewind(command, tx))
        .await
        .unwrap_err();
    assert_eq!(error.code, "INVALID_REQUEST");
    assert_eq!(error.message, "Invalid persisted resource");
    assert_eq!(
        timeline.storage.timelines.control(AGENT).await.unwrap(),
        pending
    );
    assert!(!f.file(&target).exists());
    assert_eq!(fs::read(f.file(SOURCE)).unwrap(), source);
    assert_eq!(
        timeline.storage.agents.get(AGENT).unwrap().extra["providerResume"]["native_id"],
        SOURCE
    );
    assert!(!f.home.path().join("provider-home/pid").exists());
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn obsolete_completion_and_busy_manager_cannot_consume_a_durable_redo() {
    let f = Fixture::new().await;
    let target = f.raw_commit("c").await;
    let timeline = DurableTimeline::new(
        f.dispatcher.storage().snapshot(),
        f.dispatcher.manager().clone(),
    );
    let pending = timeline.storage.timelines.control(AGENT).await.unwrap();
    assert!(pending.claude_rewind_redo.is_some());
    let result = timeline
        .request(AGENT, |tx| {
            Command::Rewind(RewindCommand::Complete("obsolete".into()), tx)
        })
        .await
        .unwrap();
    assert_eq!(result, Value::Null);
    let token = f.dispatcher.manager().begin_run(AGENT).await.unwrap();
    let error = timeline.reconcile_claude_rewind(AGENT).await.unwrap_err();
    assert_eq!(error.code, "CONFLICT");
    assert_eq!(error.message, "Agent is already running");
    assert_eq!(
        timeline.storage.timelines.control(AGENT).await.unwrap(),
        pending
    );
    assert_eq!(
        timeline.storage.agents.get(AGENT).unwrap().extra["providerResume"]["native_id"],
        SOURCE
    );
    assert!(f.file(&target).exists());
    f.dispatcher
        .manager()
        .finish_run(AGENT, token)
        .await
        .unwrap();
    for _ in 0..2 {
        timeline.reconcile_claude_rewind(AGENT).await.unwrap();
    }
    let done = timeline.storage.timelines.control(AGENT).await.unwrap();
    assert!(done.claude_rewind_redo.is_none());
    assert_eq!(done.retirements.len(), 1);
    assert_eq!(
        timeline.storage.agents.get(AGENT).unwrap().extra["providerResume"]["native_id"],
        target
    );
    f.dispatcher.shutdown().await;
}
