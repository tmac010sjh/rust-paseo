use super::*;
use std::num::NonZeroUsize;

fn agent() -> NewAgent {
    NewAgent {
        id: "local".into(),
        provider: "pi".into(),
        cwd: "/tmp".into(),
        workspace_id: None,
        title: None,
    }
}

#[tokio::test]
async fn rejected_mutations_do_not_replace_the_cell_or_advance_its_revision() {
    let manager = AgentManager::default();
    let mut notices = manager.subscribe_phases();
    for bad in [
        NewAgent {
            id: String::new(),
            ..agent()
        },
        NewAgent {
            provider: String::new(),
            ..agent()
        },
        NewAgent {
            cwd: String::new(),
            ..agent()
        },
    ] {
        assert_eq!(manager.create(bad).await, Err(ManagerError::InvalidAgent));
    }
    assert!(manager.list(true).await.is_empty());
    assert!(!notices.has_changed().unwrap());
    let initial = manager.create(agent()).await.unwrap();
    assert!(notices.has_changed().unwrap());
    notices.borrow_and_update();
    let id = initial.id.as_str();
    assert_eq!(
        manager
            .create(NewAgent {
                provider: "codex".into(),
                ..agent()
            })
            .await,
        Err(ManagerError::AlreadyExists)
    );
    assert_eq!(manager.cancel(id).await.unwrap(), initial);
    assert_eq!(manager.unarchive(id).await.unwrap(), initial);
    manager.restore_provider(id, "pi").await.unwrap();
    assert_eq!(manager.get(id).await.unwrap(), initial);
    assert!(!notices.has_changed().unwrap());

    let run = manager.begin_run(id).await.unwrap();
    notices.borrow_and_update();
    let running = manager.get(id).await.unwrap();
    assert_eq!(manager.begin_run(id).await, Err(ManagerError::Busy));
    assert_eq!(
        manager.restore_provider(id, "codex").await,
        Err(ManagerError::Busy)
    );
    assert_eq!(manager.get(id).await.unwrap(), running);
    manager.validate_run(id, run).await.unwrap();
    assert!(!notices.has_changed().unwrap());
    let archived = manager.archive(id).await.unwrap();
    assert!(archived.archived);
    assert_eq!(archived.revision, running.revision + 1);
    assert_eq!(manager.archive(id).await.unwrap(), archived);
    assert_eq!(manager.begin_run(id).await, Err(ManagerError::Archived));
    assert_eq!(
        manager.finish_run(id, run).await,
        Err(ManagerError::Archived)
    );
    assert_eq!(
        manager
            .append(id, Some(run), Value::Null)
            .await
            .unwrap_err(),
        ManagerError::Archived
    );
    assert!(manager.timeline(id, None).await.unwrap().entries.is_empty());
    assert!(manager.list(false).await.is_empty());
    assert_eq!(manager.list(true).await, [archived]);
    manager.unarchive(id).await.unwrap();
    manager.restore_provider(id, "codex").await.unwrap();
    let next = manager.begin_run(id).await.unwrap();
    assert_eq!(
        manager.finish_run(id, run).await,
        Err(ManagerError::StaleRun)
    );
    manager.finish_run(id, next).await.unwrap();
    let settled = manager.get(id).await.unwrap();
    assert_eq!(settled.provider, "codex");
    assert_eq!(settled.phase, AgentPhase::Idle);
    assert_eq!(settled.revision, 6);
}

#[tokio::test]
async fn exhausted_generation_cannot_reactivate_or_replace_provider() {
    let manager = AgentManager::default();
    let idle = manager.create(agent()).await.unwrap();
    let id = idle.id.as_str();
    manager.cell(id).await.unwrap().lock().await.generation = u64::MAX;
    let changes = manager.subscribe_phases();
    assert_eq!(
        manager.begin_run(id).await,
        Err(ManagerError::GenerationExhausted)
    );
    assert_eq!(
        manager.restore_provider(id, "codex").await,
        Err(ManagerError::GenerationExhausted)
    );
    assert_eq!(manager.get(id).await.unwrap(), idle);
    assert!(!changes.has_changed().unwrap());
    let archived = manager.archive(id).await.unwrap();
    assert_eq!(
        manager.unarchive(id).await,
        Err(ManagerError::GenerationExhausted)
    );
    assert_eq!(manager.get(id).await.unwrap(), archived);
    assert_eq!(manager.begin_run(id).await, Err(ManagerError::Archived));
}

#[tokio::test]
async fn rejected_event_does_not_evict_history_or_publish_a_phantom_sequence() {
    for (event, history) in [(4, 8), (8, 4)] {
        let mut timeline = Timeline::new(TimelineLimits {
            event_bytes: NonZeroUsize::new(event).unwrap(),
            history_bytes: NonZeroUsize::new(history).unwrap(),
            ..TimelineLimits::default()
        });
        let prior = timeline.append(Value::Null, 4).unwrap();
        let mut live = timeline.subscribe(None);
        // The manager normally rejects this value during serialization. Check
        // both byte limits at the retention boundary independently as well.
        assert_eq!(
            timeline.append(Value::Bool(false), 5).unwrap_err(),
            TimelineError::EventTooLarge
        );
        let page = timeline.page(None);
        assert_eq!(page.cursor, live.snapshot.cursor);
        assert_eq!(page.entries.len(), 1);
        assert!(Arc::ptr_eq(&page.entries[0], &prior));
        let accepted = timeline.append(Value::Bool(true), 4).unwrap();
        assert_eq!(accepted.seq, 2);
        assert!(Arc::ptr_eq(&live.recv().await.unwrap(), &accepted));
        let page = timeline.page(Some(&page.cursor));
        assert!(!page.gap && !page.reset);
        assert_eq!(page.entries.len(), 1);
        assert!(Arc::ptr_eq(&page.entries[0], &accepted));
        drop(timeline);
        assert_eq!(
            live.recv().await.unwrap_err(),
            crate::timeline::SubscriptionError::Closed
        );
    }
}
