use paseo_daemon::{
    manager::{AgentManager, AgentPhase, ManagerError, NewAgent},
    timeline::{SubscriptionError, TimelineCursor, TimelineError, TimelineLimits},
};
use serde_json::json;
use std::{num::NonZeroUsize, sync::Arc, time::Duration};
use tokio::{sync::Barrier, task::JoinSet, time::timeout};

fn agent(id: &str) -> NewAgent {
    NewAgent {
        id: id.into(),
        provider: "fixture".into(),
        cwd: "/isolated/fixture".into(),
        workspace_id: None,
        title: None,
    }
}

fn n(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_duplicate_create_has_one_winner() {
    let manager = Arc::new(AgentManager::default());
    let barrier = Arc::new(Barrier::new(32));
    let mut tasks = JoinSet::new();
    for _ in 0..32 {
        let (manager, barrier) = (manager.clone(), barrier.clone());
        tasks.spawn(async move {
            barrier.wait().await;
            manager.create(agent("same")).await
        });
    }
    let mut winners = 0;
    while let Some(result) = timeout(Duration::from_secs(5), tasks.join_next())
        .await
        .unwrap()
    {
        match result.unwrap() {
            Ok(_) => winners += 1,
            Err(error) => assert_eq!(error, ManagerError::AlreadyExists),
        }
    }
    assert_eq!(winners, 1);
    assert_eq!(manager.list(false).await.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_publishers_have_contiguous_sequences_and_identical_fanout() {
    let limits = TimelineLimits {
        history_entries: n(512),
        broadcast_entries: n(512),
        ..Default::default()
    };
    let manager = Arc::new(AgentManager::new(16, limits));
    manager.create(agent("a")).await.unwrap();
    let mut first = manager.subscribe("a", None).await.unwrap();
    let mut second = manager.subscribe("a", None).await.unwrap();
    let mut tasks = JoinSet::new();
    for writer in 0..8 {
        let manager = manager.clone();
        tasks.spawn(async move {
            for row in 0..32 {
                manager
                    .append("a", None, json!({"writer":writer,"row":row}))
                    .await
                    .unwrap();
            }
        });
    }
    timeout(Duration::from_secs(5), async {
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
        for sequence in 1..=256 {
            let (a, b) = tokio::join!(first.recv(), second.recv());
            let (a, b) = (a.unwrap(), b.unwrap());
            assert_eq!(a.seq, sequence);
            assert!(Arc::ptr_eq(&a, &b));
        }
    })
    .await
    .unwrap();
    assert_eq!(
        manager.timeline("a", None).await.unwrap().entries.len(),
        256
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_and_live_subscription_have_no_gap_or_overlap_during_publish() {
    let manager = Arc::new(AgentManager::new(
        8,
        TimelineLimits {
            broadcast_entries: n(512),
            ..Default::default()
        },
    ));
    manager.create(agent("a")).await.unwrap();
    manager.append("a", None, json!("initial")).await.unwrap();
    let barrier = Arc::new(Barrier::new(2));
    let writer = {
        let (manager, barrier) = (manager.clone(), barrier.clone());
        tokio::spawn(async move {
            barrier.wait().await;
            for row in 2..=256 {
                manager.append("a", None, json!(row)).await.unwrap();
                tokio::task::yield_now().await;
            }
        })
    };
    barrier.wait().await;
    timeout(Duration::from_secs(5), async {
        for _ in 0..32 {
            let mut sub = manager.subscribe("a", None).await.unwrap();
            let mut seen: Vec<_> = sub.snapshot.entries.iter().map(|e| e.seq).collect();
            while seen.len() < 256 {
                seen.push(sub.recv().await.unwrap().seq);
            }
            assert_eq!(seen, (1..=256).collect::<Vec<_>>());
        }
        writer.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_and_cross_agent_tokens_cannot_mutate_a_new_run() {
    let manager = AgentManager::default();
    manager.create(agent("a")).await.unwrap();
    manager.create(agent("b")).await.unwrap();
    let old = manager.begin_run("a").await.unwrap();
    assert_eq!(manager.begin_run("a").await, Err(ManagerError::Busy));
    manager.cancel("a").await.unwrap();
    assert_eq!(
        manager.finish_run("a", old).await,
        Err(ManagerError::StaleRun)
    );
    let current = manager.begin_run("a").await.unwrap();
    let other = manager.begin_run("b").await.unwrap();
    assert_eq!(
        manager
            .append("a", Some(old), json!("late"))
            .await
            .unwrap_err(),
        ManagerError::StaleRun
    );
    assert_eq!(
        manager.finish_run("a", other).await,
        Err(ManagerError::StaleRun)
    );
    assert_eq!(manager.get("a").await.unwrap().phase, AgentPhase::Running);
    manager
        .append("a", Some(current), json!("current"))
        .await
        .unwrap();
    let archived = manager.archive("a").await.unwrap();
    assert_eq!(manager.archive("a").await.unwrap(), archived);
    assert_eq!(manager.begin_run("a").await, Err(ManagerError::Archived));
    assert_eq!(
        manager.finish_run("a", current).await,
        Err(ManagerError::Archived)
    );
    assert_eq!(
        manager
            .append("a", Some(current), json!("late"))
            .await
            .unwrap_err(),
        ManagerError::Archived
    );
    assert_eq!(manager.list(false).await.len(), 1);
    assert_eq!(manager.list(true).await.len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_subscriber_does_not_block_fast_subscriber_and_must_replay() {
    let manager = AgentManager::new(
        4,
        TimelineLimits {
            broadcast_entries: n(2),
            ..Default::default()
        },
    );
    manager.create(agent("a")).await.unwrap();
    let mut slow = manager.subscribe("a", None).await.unwrap();
    let cursor = slow.snapshot.cursor.clone();
    let mut fast = manager.subscribe("a", None).await.unwrap();
    timeout(Duration::from_secs(5), async {
        for seq in 1..=16 {
            manager.append("a", None, json!(seq)).await.unwrap();
            assert_eq!(fast.recv().await.unwrap().seq, seq);
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        slow.recv().await,
        Err(SubscriptionError::Lagged { .. })
    ));
    assert_eq!(slow.recv().await.unwrap_err(), SubscriptionError::Closed);
    let replay = manager.subscribe("a", Some(&cursor)).await.unwrap();
    assert!(!replay.snapshot.gap && !replay.snapshot.reset);
    assert_eq!(
        replay
            .snapshot
            .entries
            .iter()
            .map(|e| e.seq)
            .collect::<Vec<_>>(),
        (1..=16).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn replay_is_bounded_by_count_and_bytes_with_explicit_gap_and_reset() {
    let manager = AgentManager::new(
        1,
        TimelineLimits {
            history_entries: n(3),
            history_bytes: n(12),
            event_bytes: n(8),
            broadcast_entries: n(2),
        },
    );
    manager.create(agent("a")).await.unwrap();
    let empty_cursor = manager.timeline("a", None).await.unwrap().cursor;
    // Each encoded JSON string is six UTF-8 bytes including quotes.
    for _ in 0..4 {
        manager.append("a", None, json!("éé")).await.unwrap();
    }
    let page = manager.timeline("a", Some(&empty_cursor)).await.unwrap();
    assert!(page.gap && !page.reset);
    assert_eq!(
        page.entries.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![3, 4]
    );
    let after_second = TimelineCursor {
        seq: 2,
        ..empty_cursor.clone()
    };
    assert!(
        !manager
            .timeline("a", Some(&after_second))
            .await
            .unwrap()
            .gap
    );
    let head = page.cursor.clone();
    assert!(
        manager
            .timeline("a", Some(&head))
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    for cursor in [
        TimelineCursor {
            epoch: "old-epoch".into(),
            seq: 4,
        },
        TimelineCursor { seq: 5, ..head },
    ] {
        let reset = manager.timeline("a", Some(&cursor)).await.unwrap();
        assert!(reset.reset && !reset.gap);
        assert_eq!(reset.entries.len(), 2);
    }
    assert_eq!(
        manager
            .append("a", None, json!("too large"))
            .await
            .unwrap_err(),
        ManagerError::Timeline(TimelineError::EventTooLarge)
    );
    assert_eq!(manager.timeline("a", None).await.unwrap().cursor.seq, 4);

    let count_limited = AgentManager::new(
        1,
        TimelineLimits {
            history_entries: n(2),
            ..Default::default()
        },
    );
    count_limited.create(agent("a")).await.unwrap();
    for row in 1..=5 {
        count_limited.append("a", None, json!(row)).await.unwrap();
    }
    assert_eq!(
        count_limited
            .timeline("a", None)
            .await
            .unwrap()
            .entries
            .iter()
            .map(|e| e.seq)
            .collect::<Vec<_>>(),
        vec![4, 5]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_agents_progress_while_another_has_an_unread_subscription() {
    let manager = Arc::new(AgentManager::new(1, TimelineLimits::default()));
    for id in ["busy", "other"] {
        manager.create(agent(id)).await.unwrap();
    }
    let _unread = manager.subscribe("busy", None).await.unwrap();
    let writer = {
        let manager = manager.clone();
        tokio::spawn(async move {
            for row in 0..2048 {
                manager.append("busy", None, json!(row)).await.unwrap();
            }
        })
    };
    timeout(Duration::from_secs(5), async {
        for row in 0..128 {
            manager.append("other", None, json!(row)).await.unwrap();
            assert_eq!(manager.get("other").await.unwrap().phase, AgentPhase::Idle);
        }
        writer.await.unwrap();
    })
    .await
    .unwrap();
    assert_eq!(
        manager.timeline("other", None).await.unwrap().cursor.seq,
        128
    );
}
