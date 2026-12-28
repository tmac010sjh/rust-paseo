use super::*;

#[tokio::test]
async fn changed_source_and_invalid_markers_leave_no_new_history_or_identity() {
    let (home, cwd, _) = seed().await;
    let (dispatcher, timeline) = writer(home.path()).await;
    let before = timeline.storage.agents.get(AGENT).unwrap();
    for field in ["provider", "cwd"] {
        let mut changed = input(cwd.path());
        if field == "provider" {
            changed.from_provider = "claude".into();
        } else {
            changed.to_config["cwd"] = json!(home.path());
        }
        let err = switch(&timeline, SwitchCommand::Begin(Box::new(changed)))
            .await
            .unwrap_err();
        assert_eq!(
            (err.code, err.message.as_ref()),
            ("CONFLICT", "Provider switch source changed")
        );
    }
    let mut live = timeline.subscribe(AGENT, None).await.unwrap();
    let intent = switch(&timeline, SwitchCommand::Begin(Box::new(input(cwd.path()))))
        .await
        .unwrap();
    let id = intent["id"].as_str().unwrap();
    assert!(
        switch(&timeline, SwitchCommand::EmptySegment)
            .await
            .unwrap()
            .is_null()
    );
    for event in [
        json!({"type":"turn_completed","provider":"pi"}),
        json!({"type":"timeline","provider":"pi","item":{"type":"assistant_message","text":"not a switch"}}),
    ] {
        let err = switch(
            &timeline,
            SwitchCommand::Commit {
                intent_id: id.into(),
                event,
                target_persistence: None,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(
            (err.code, err.message.as_ref()),
            ("INVALID_REQUEST", "Expected provider switch marker")
        );
        let control = timeline.storage.timelines.control(AGENT).await.unwrap();
        assert_eq!(
            control.provider_switch.unwrap().phase,
            ProviderSwitchPhase::Preparing
        );
    }
    assert_eq!(timeline.storage.agents.get(AGENT).unwrap(), before);
    assert_eq!(
        timeline
            .storage
            .timelines
            .tail(AGENT, 10)
            .await
            .unwrap()
            .rows
            .len(),
        1
    );
    switch(&timeline, SwitchCommand::Abandon(id.into()))
        .await
        .unwrap();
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
    timeline.retire(AGENT).await;
    assert!(matches!(
        live.recv().await,
        Err(broadcast::error::RecvError::Closed)
    ));
    dispatcher.shutdown().await;
}

#[tokio::test]
async fn committed_switch_repair_waits_for_idle_and_the_original_working_directory() {
    let (home, cwd, _) = seed().await;
    let (dispatcher, timeline) = writer(home.path()).await;
    let mut live = timeline.subscribe(AGENT, None).await.unwrap();
    let intent = switch(&timeline, SwitchCommand::Begin(Box::new(input(cwd.path()))))
        .await
        .unwrap();
    let commit = SwitchCommand::Commit {
        intent_id: intent["id"].as_str().unwrap().into(),
        event: marker_event(),
        target_persistence: None,
    };
    let wire = switch(&timeline, commit).await.unwrap();
    assert_eq!(*live.recv().await.unwrap(), wire);
    let token = dispatcher.manager().begin_run(AGENT).await.unwrap();
    for command in [SwitchCommand::Recover, SwitchCommand::EmptySegment] {
        let err = switch(&timeline, command).await.unwrap_err();
        assert_eq!(
            (err.code, err.message.as_ref()),
            ("CONFLICT", "Agent is already running")
        );
        dispatcher
            .manager()
            .validate_run(AGENT, token)
            .await
            .unwrap();
    }
    dispatcher.manager().finish_run(AGENT, token).await.unwrap();
    for path in [home.path(), cwd.path()] {
        let new_cwd = path.to_string_lossy().into_owned();
        timeline
            .storage
            .agents
            .update(AGENT, move |record| {
                record.cwd = new_cwd;
                Ok(())
            })
            .await
            .unwrap();
        let result = switch(&timeline, SwitchCommand::Recover).await;
        if path == home.path() {
            let err = result.unwrap_err();
            assert_eq!(
                (err.code, err.message.as_ref()),
                ("INTERNAL_ERROR", "Invalid provider switch recovery config")
            );
            assert_eq!(timeline.storage.agents.get(AGENT).unwrap().provider, "pi");
            assert_eq!(
                timeline
                    .storage
                    .timelines
                    .control(AGENT)
                    .await
                    .unwrap()
                    .provider_switch
                    .unwrap()
                    .phase,
                ProviderSwitchPhase::MarkerCommitted
            );
        } else {
            result.unwrap();
            assert_eq!(
                timeline.storage.agents.get(AGENT).unwrap().provider,
                "codex"
            );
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
        }
    }
    assert_eq!(
        timeline
            .storage
            .timelines
            .tail(AGENT, 10)
            .await
            .unwrap()
            .rows
            .len(),
        2
    );
    timeline.retire(AGENT).await;
    assert!(matches!(
        live.recv().await,
        Err(broadcast::error::RecvError::Closed)
    ));
    dispatcher.shutdown().await;
}
