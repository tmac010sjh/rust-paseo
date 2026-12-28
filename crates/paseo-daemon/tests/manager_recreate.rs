//! A reused agent ID must not reconnect a previous run or timeline.
use paseo_daemon::{
    manager::{AgentManager, AgentPhase, ManagerError, NewAgent},
    timeline::SubscriptionError,
};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::time::timeout;

#[tokio::test]
async fn recreated_agent_fences_old_callbacks_and_resets_an_equal_sequence_cursor() {
    let home = tempfile::tempdir().unwrap();
    let agent = NewAgent {
        id: "reused".into(),
        provider: "fixture".into(),
        cwd: home.path().to_str().unwrap().into(),
        workspace_id: None,
        title: None,
    };
    let id = agent.id.as_str();
    let manager = AgentManager::default();

    timeout(Duration::from_secs(5), async {
        manager.create(agent.clone()).await.unwrap();
        let old = manager.begin_run(id).await.unwrap();
        manager.append(id, Some(old), json!("old")).await.unwrap();
        let mut previous = manager.subscribe(id, None).await.unwrap();
        let cursor = previous.snapshot.cursor.clone();
        assert_eq!(cursor.seq, 1);
        assert_eq!(previous.snapshot.entries.len(), 1);
        assert_eq!(previous.snapshot.entries[0].payload, json!("old"));
        let old_row = Arc::downgrade(&previous.snapshot.entries[0]);
        manager.remove(id).await;
        assert_eq!(manager.get(id).await, Err(ManagerError::NotFound));

        // Both tokens are for the first run of the same external ID.
        manager.create(agent.clone()).await.unwrap();
        let current = manager.begin_run(id).await.unwrap();
        manager
            .append(id, Some(current), json!("new"))
            .await
            .unwrap();
        let running = manager.get(id).await.unwrap();
        assert_eq!(running.phase, AgentPhase::Running);
        assert_eq!(manager.validate_run(id, current).await, Ok(()));
        assert_eq!(
            manager.validate_run(id, old).await,
            Err(ManagerError::StaleRun)
        );
        assert_eq!(
            manager
                .append(id, Some(old), json!("late"))
                .await
                .unwrap_err(),
            ManagerError::StaleRun
        );
        assert_eq!(
            manager.finish_run(id, old).await,
            Err(ManagerError::StaleRun)
        );
        assert_eq!(manager.get(id).await.unwrap(), running);
        assert_eq!(
            previous.recv().await.unwrap_err(),
            SubscriptionError::Closed
        );
        drop(previous);
        assert!(old_row.upgrade().is_none(), "old history still retained");

        // The head is equal, not ahead: only the epoch distinguishes the histories.
        let mut live = manager.subscribe(id, Some(&cursor)).await.unwrap();
        let page = &live.snapshot;
        assert!(page.reset && !page.gap);
        assert_ne!(page.cursor.epoch, cursor.epoch);
        assert_eq!(page.cursor.seq, cursor.seq);
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].seq, 1);
        assert_eq!(page.entries[0].payload, json!("new"));
        manager
            .append(id, Some(current), json!("live"))
            .await
            .unwrap();
        let row = live.recv().await.unwrap();
        assert_eq!(row.seq, 2);
        assert_eq!(row.payload, json!("live"));

        manager.finish_run(id, current).await.unwrap();
        let settled = manager.get(id).await.unwrap();
        assert_eq!(settled.phase, AgentPhase::Idle);
        assert_eq!(settled.revision, running.revision + 2); // one append, one finish
        assert_eq!(
            manager.finish_run(id, current).await,
            Err(ManagerError::StaleRun)
        );
        assert_eq!(manager.cancel_if_running(id).await.unwrap(), None);
        assert_eq!(manager.get(id).await.unwrap(), settled);
        manager.remove(id).await;
        assert_eq!(live.recv().await.unwrap_err(), SubscriptionError::Closed);
    })
    .await
    .expect("agent recreation or subscription drain stalled");
}
