use super::*;

#[tokio::test]
async fn empty_and_oversized_native_ids_preserve_the_committed_marker_for_repair() {
    for native in [String::new(), "x".repeat(1025)] {
        let (home, cwd, _) = seed().await;
        let (d, timeline) = writer(home.path()).await;
        let mut source = input(cwd.path());
        source.target_persistence = Some(json!({"provider":"codex","native_id":native}));
        let intent = timeline.begin_provider_switch(AGENT, source).await.unwrap();
        switch(
            &timeline,
            SwitchCommand::Commit {
                intent_id: intent.id.clone(),
                event: marker_event(),
                target_persistence: None,
            },
        )
        .await
        .unwrap();
        let original = timeline.storage.agents.get(AGENT).unwrap();
        for _ in 0..2 {
            let err = timeline.reconcile_provider_switch(AGENT).await.unwrap_err();
            assert_eq!(
                (err.code, err.message.as_ref()),
                ("INTERNAL_ERROR", "Invalid provider switch persistence")
            );
            assert_eq!(timeline.storage.agents.get(AGENT).unwrap(), original);
        }
        timeline.retire(AGENT).await;
        d.shutdown().await;
        let disk = Storage::open(home.path()).await.unwrap();
        let pending = disk
            .timelines
            .control(AGENT)
            .await
            .unwrap()
            .provider_switch
            .unwrap();
        assert_eq!(pending.id, intent.id);
        assert_eq!(pending.phase, ProviderSwitchPhase::MarkerCommitted);
        assert_eq!(pending.marker_seq, Some(2));
        assert_eq!(disk.timelines.snapshot(AGENT).await.unwrap().head, 2);
        assert_eq!(disk.agents.get(AGENT).unwrap().provider, "pi");
    }
}
