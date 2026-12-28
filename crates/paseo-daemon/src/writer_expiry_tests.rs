use super::*;

#[tokio::test(start_paused = true)]
async fn active_turn_cache_expires_without_canceling_turn_or_extending_on_reads() {
    let (_home, timeline) = fixture().await;
    let storage = &timeline.storage;
    let mut state = State::new(None, None);
    state.load(storage, AGENT).await.unwrap();
    let cache = WriterCache {
        budget: Arc::new(Semaphore::new(3)),
        max_age: Duration::from_secs(2),
    };
    let (sender, mut commands) = mpsc::channel(1);
    state.turn_id = Some("live".into());
    for queued in [false, true] {
        let wire = state
            .publish(storage, AGENT, event("before"), None)
            .await
            .unwrap();
        assert!(state.writer.is_some());
        let (tx, _) = oneshot::channel();
        let request = Command::Snapshot(tx);
        if queued {
            tokio::time::advance(cache.max_age).await;
            sender.try_send(request).ok().unwrap();
        } else {
            let sender = sender.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(3)).await;
                sender.send(request).await.ok().unwrap();
            });
        }
        assert!(matches!(
            state.next_command(&mut commands, &cache, None).await,
            Some(Command::Snapshot(_))
        ));
        assert!(!state.loaded);
        assert!(state.writer.is_none() && state.manifest.is_none());
        assert_eq!(state.bytes, 0);
        assert_eq!(state.turn_id.as_deref(), Some("live"));
        assert_eq!(cache.budget.available_permits(), 3);
        state.load(storage, AGENT).await.unwrap();
        assert_eq!(wire["payload"]["seq"], state.head);
    }
    assert_eq!(state.head, 2);
    assert_eq!(
        state
            .publish(storage, AGENT, event("after"), None)
            .await
            .unwrap()["payload"]["seq"],
        3
    );
    assert_eq!(
        storage.timelines.tail(AGENT, 10).await.unwrap().rows.len(),
        3
    );
}

#[tokio::test]
async fn internal_permissions_reach_only_the_local_stream_without_a_history_write() {
    let (_home, timeline) = fixture().await;
    let storage = &timeline.storage;
    let mut state = State::new(None, None);
    state.load(storage, AGENT).await.unwrap();
    let mut live = state.sender.subscribe();
    let event = json!({"type":"permission_resolved","provider":"pi","requestId":"approval","resolution":{"behavior":"deny","interrupt":true}});
    let (updates, mut global) = broadcast::channel(4);
    for visibility in [None, Some(true), Some(false)] {
        if let Some(internal) = visibility {
            state.permission_updates = Some(updates.clone());
            storage
                .agents
                .update(AGENT, move |record| {
                    record.extra.insert("internal".into(), json!(internal));
                    Ok(())
                })
                .await
                .unwrap();
        }
        let wire = state
            .publish(storage, AGENT, event.clone(), None)
            .await
            .unwrap();
        assert_eq!(wire["payload"]["event"], event);
        assert!(live.try_recv().is_ok());
        if visibility == Some(false) {
            let msg = global.try_recv().unwrap();
            assert_eq!(msg["type"], "agent_permission_resolved");
            assert_eq!(msg["payload"]["requestId"], "approval");
            assert_eq!(msg["payload"]["resolution"], event["resolution"]);
        }
        assert!(matches!(
            global.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
        assert_eq!(state.head, 0);
    }
    assert!(
        storage
            .timelines
            .tail(AGENT, 10)
            .await
            .unwrap()
            .rows
            .is_empty()
    );
}
