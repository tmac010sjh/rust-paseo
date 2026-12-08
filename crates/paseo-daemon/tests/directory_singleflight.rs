use paseo_daemon::{
    directory::{Directory, DirectoryError, ProjectSnapshot, WorkspaceSnapshot},
    singleflight::RefreshCache,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{Barrier, Notify},
    task::JoinSet,
    time::timeout,
};

fn project() -> ProjectSnapshot {
    ProjectSnapshot {
        id: "p".into(),
        root: "/isolated/project".into(),
        title: "Project".into(),
    }
}
fn workspace() -> WorkspaceSnapshot {
    WorkspaceSnapshot {
        id: "w".into(),
        project_id: "p".into(),
        cwd: "/isolated/workspace".into(),
        title: "Workspace".into(),
        archived: false,
    }
}

#[tokio::test]
async fn project_workspace_crud_is_isolated_and_archive_is_idempotent() {
    let directory = Directory::default();
    assert_eq!(
        directory.create_workspace(workspace()).await,
        Err(DirectoryError::ProjectNotFound)
    );
    directory.add_project(project()).await.unwrap();
    assert_eq!(
        directory.add_project(project()).await,
        Err(DirectoryError::AlreadyExists)
    );
    directory.create_workspace(workspace()).await.unwrap();
    assert_eq!(
        directory.create_workspace(workspace()).await,
        Err(DirectoryError::AlreadyExists)
    );
    assert_eq!(
        directory.remove_project("p").await,
        Err(DirectoryError::ProjectNotEmpty)
    );
    let archived = directory.archive_workspace("p", "w").await.unwrap();
    assert!(archived.archived);
    assert_eq!(
        directory.archive_workspace("p", "w").await.unwrap(),
        archived
    );
    assert!(directory.workspaces("p", false).await.unwrap().is_empty());
    assert_eq!(
        directory.workspaces("p", true).await.unwrap(),
        vec![archived]
    );
    assert_eq!(directory.remove_project("p").await.unwrap(), project());
    assert!(directory.projects().await.is_empty());
    assert_eq!(
        directory.workspaces("p", true).await,
        Err(DirectoryError::ProjectNotFound)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_project_cannot_race_workspace_creation_into_an_orphan() {
    timeout(Duration::from_secs(5), async {
        for _ in 0..64 {
            let directory = Arc::new(Directory::new(1));
            directory.add_project(project()).await.unwrap();
            let barrier = Arc::new(Barrier::new(2));
            let creator = {
                let (directory, barrier) = (directory.clone(), barrier.clone());
                tokio::spawn(async move {
                    barrier.wait().await;
                    directory.create_workspace(workspace()).await
                })
            };
            barrier.wait().await;
            let removed = directory.remove_project("p").await;
            let created = creator.await.unwrap();
            match (removed, created) {
                (Ok(_), Err(DirectoryError::ProjectNotFound)) => {
                    assert!(directory.projects().await.is_empty())
                }
                (Err(DirectoryError::ProjectNotEmpty), Ok(())) => {
                    assert_eq!(directory.workspaces("p", false).await.unwrap().len(), 1)
                }
                result => panic!("non-atomic directory transaction: {result:?}"),
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn singleflight_deduplicates_concurrent_refresh_and_shares_success() {
    let cache = Arc::new(RefreshCache::new(8, Duration::from_secs(60)));
    let counter = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(32));
    let mut tasks = JoinSet::new();
    for _ in 0..32 {
        let (cache, counter, barrier) = (cache.clone(), counter.clone(), barrier.clone());
        tasks.spawn(async move {
            barrier.wait().await;
            cache
                .get_or_try_init("pi", || async {
                    counter.fetch_add(1, Ordering::SeqCst);
                    tokio::task::yield_now().await;
                    Ok::<_, ()>("catalogue")
                })
                .await
                .unwrap()
        });
    }
    let mut values = Vec::new();
    timeout(Duration::from_secs(5), async {
        while let Some(result) = tasks.join_next().await {
            values.push(result.unwrap());
        }
    })
    .await
    .unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 1);
    assert!(values.iter().all(|value| Arc::ptr_eq(value, &values[0])));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_singleflight_leader_is_retryable_and_other_keys_are_independent() {
    let cache = Arc::new(RefreshCache::new(1, Duration::from_secs(60)));
    let entered = Arc::new(Notify::new());
    let leader = {
        let (cache, entered) = (cache.clone(), entered.clone());
        tokio::spawn(async move {
            cache
                .get_or_try_init("pi", || async {
                    entered.notify_one();
                    std::future::pending::<Result<usize, ()>>().await
                })
                .await
        })
    };
    timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    assert_eq!(
        *timeout(
            Duration::from_secs(5),
            cache.get_or_try_init("codex", || async { Ok::<_, ()>(7) })
        )
        .await
        .unwrap()
        .unwrap(),
        7
    );
    // A waiter already waiting for the original leader must take over on cancellation.
    let waiter = {
        let cache = cache.clone();
        tokio::spawn(async move {
            cache
                .get_or_try_init("pi", || async { Ok::<_, ()>(9) })
                .await
        })
    };
    leader.abort();
    assert!(leader.await.unwrap_err().is_cancelled());
    assert_eq!(
        *timeout(Duration::from_secs(5), waiter)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        9
    );
}

#[tokio::test]
async fn failed_refresh_is_not_cached_and_success_expires() {
    let cache = RefreshCache::new(1, Duration::from_millis(5));
    assert_eq!(
        cache
            .get_or_try_init("pi", || async { Err::<usize, _>("offline") })
            .await,
        Err("offline")
    );
    assert_eq!(
        *cache
            .get_or_try_init("pi", || async { Ok::<_, ()>(1) })
            .await
            .unwrap(),
        1
    );
    tokio::time::sleep(Duration::from_millis(15)).await;
    assert_eq!(
        *cache
            .get_or_try_init("pi", || async { Ok::<_, ()>(2) })
            .await
            .unwrap(),
        2
    );
}
