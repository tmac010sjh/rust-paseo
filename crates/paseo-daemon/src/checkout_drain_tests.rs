//! Stop and replace demand while a real checkout discovery is queued for Git.
use super::*;
use futures_util::FutureExt;

#[derive(Clone, Copy, Debug)]
enum Retirement {
    Shutdown,
    LastReader,
    Reconnect,
    Archive,
}

#[tokio::test]
async fn retiring_a_blocked_discovery_cannot_publish_or_reuse_its_slot_early() {
    for reason in [
        Retirement::Shutdown,
        Retirement::LastReader,
        Retirement::Reconnect,
        Retirement::Archive,
    ] {
        timeout(Duration::from_secs(20), retire(reason))
            .await
            .unwrap_or_else(|_| panic!("discovery did not drain after {reason:?}"));
    }
}

async fn retire(reason: Retirement) {
    let (_home, registry, repo) = setup().await;
    let cwd = repo.to_str().unwrap();
    let execution = GitExecution::new(service(None).await);
    let mut permits = Vec::new();
    while let Some(permit) = execution.permit().now_or_never() {
        permits.push(permit);
    }
    assert!(!permits.is_empty());
    let pipeline = CheckoutPipeline::new(execution.clone(), registry.clone());
    let mut changes = pipeline.subscribe();
    let mut observer = Some(pipeline.observe());
    let reserved = pipeline
        .0
        .jobs
        .clone()
        .try_acquire_many_owned(TARGET_LIMIT as u32)
        .unwrap();
    pipeline.reconcile();
    assert!(pipeline.0.state.lock().unwrap().discovering.is_empty());
    drop(reserved);
    pipeline.reconcile();
    let id = pipeline.0.state.lock().unwrap().discovering[cwd];
    assert_ne!(id, 0);
    pipeline.reconcile();
    assert_eq!(pipeline.0.state.lock().unwrap().discovering[cwd], id);
    match reason {
        Retirement::Shutdown => pipeline.shutdown(),
        Retirement::LastReader => drop(observer.take()),
        Retirement::Reconnect => {
            drop(observer.take());
            observer = Some(pipeline.observe());
        }
        Retirement::Archive => {
            registry.remove("a").await.unwrap();
            pipeline.reconcile();
            assert_eq!(pipeline.0.state.lock().unwrap().discovering[cwd], 0);
        }
    }
    pipeline.reconcile();
    assert_eq!(pipeline.0.jobs.available_permits(), TARGET_LIMIT - 1);
    assert!(pipeline.latest(cwd).is_none());
    assert_eq!(execution.service().metrics().git_commands, 0);
    drop(permits);
    if matches!(reason, Retirement::Reconnect) {
        changes.recv().await.unwrap();
        assert_eq!(pipeline.latest(cwd).unwrap()["currentBranch"], "main");
        assert_ne!(pipeline.0.state.lock().unwrap().roots[cwd].id, id);
        // Invalidation advances the epoch synchronously, before the worker runs.
        execution.invalidate_diffs(std::slice::from_ref(&repo));
        assert!(pipeline.latest(cwd).is_none());
        pipeline.visit_latest(|_, _| panic!("obsolete fact in the initial replay"));
    } else {
        until(|| pipeline.0.jobs.available_permits() == TARGET_LIMIT).await;
        assert!(pipeline.0.state.lock().unwrap().discovering.is_empty());
        assert!(pipeline.0.state.lock().unwrap().roots.is_empty());
        assert!(matches!(
            changes.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
        if !matches!(reason, Retirement::Archive) {
            assert_eq!(registry.get("a").unwrap()["branch"], "old");
        }
    }
    pipeline.shutdown();
    until(|| pipeline.0.jobs.available_permits() == TARGET_LIMIT).await;
    assert!(pipeline.latest(cwd).is_none());
    let weak = Arc::downgrade(&pipeline.0);
    drop(pipeline);
    until(|| weak.upgrade().is_none()).await;
    // An observer is a weak lease and must be harmless after service teardown.
    drop(observer);
    execution.invalidate_diffs(&[repo]);
    execution.shutdown().await;
    assert!(matches!(
        changes.recv().await,
        Err(broadcast::error::RecvError::Closed)
    ));
}
