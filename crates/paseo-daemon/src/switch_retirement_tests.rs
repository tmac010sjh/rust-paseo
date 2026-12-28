use super::*;
use futures_util::FutureExt;

#[tokio::test]
async fn retired_attempt_cannot_consume_a_new_intent_or_publish_its_marker() {
    let (home, cwd, _) = seed().await;
    let (d, timeline) = writer(home.path()).await;
    let mut live = timeline.subscribe(AGENT, None).await.unwrap();
    let begin = || SwitchCommand::Begin(Box::new(input(cwd.path())));
    let old = switch(&timeline, begin()).await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    switch(&timeline, SwitchCommand::Abandon(old.clone()))
        .await
        .unwrap();
    let current = switch(&timeline, begin()).await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(current, old);
    let commit = |intent_id| SwitchCommand::Commit {
        intent_id,
        event: marker_event(),
        target_persistence: None,
    };
    assert_eq!(switch(&timeline, commit(old)).await.unwrap(), Value::Null);
    assert!(live.recv().now_or_never().is_none());
    let saved = timeline
        .storage
        .timelines
        .control(AGENT)
        .await
        .unwrap()
        .provider_switch
        .unwrap();
    assert_eq!(saved.id, current);
    assert!(saved.marker_seq.is_none());
    let answer = switch(&timeline, commit(current.clone())).await.unwrap();
    assert_eq!(answer["payload"]["seq"], 2);
    assert_eq!(*live.recv().await.unwrap(), answer);
    timeline.reconcile_provider_switch(AGENT).await.unwrap();
    assert_eq!(
        switch(&timeline, commit(current)).await.unwrap(),
        Value::Null
    );
    assert!(live.recv().now_or_never().is_none());
    assert_eq!(
        timeline
            .storage
            .timelines
            .snapshot(AGENT)
            .await
            .unwrap()
            .head,
        2
    );
    assert_eq!(d.manager().get(AGENT).await.unwrap().provider, "codex");
    timeline.retire(AGENT).await;
    d.shutdown().await;
}

#[tokio::test]
async fn archived_source_rejects_switch_and_leaves_no_intent_or_live_writer() {
    let (home, cwd, _) = seed().await;
    let (d, timeline) = writer(home.path()).await;
    timeline
        .storage
        .agents
        .update(AGENT, |r| {
            r.archived_at = Some(now());
            Ok(())
        })
        .await
        .unwrap()
        .unwrap();
    let error = switch(&timeline, SwitchCommand::Begin(Box::new(input(cwd.path()))))
        .await
        .unwrap_err();
    assert_eq!(
        (error.code, error.message.as_ref()),
        ("CONFLICT", "Agent is archived")
    );
    timeline.retire(AGENT).await;
    assert!(
        timeline
            .storage
            .timelines
            .control(AGENT)
            .await
            .unwrap()
            .provider_switch
            .is_none()
    );
    assert_eq!(
        timeline
            .storage
            .timelines
            .snapshot(AGENT)
            .await
            .unwrap()
            .head,
        1
    );
    assert_eq!(timeline.storage.agents.get(AGENT).unwrap().provider, "pi");
    d.shutdown().await;
}
