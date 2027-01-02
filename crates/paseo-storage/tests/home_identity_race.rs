//! Each contender opens its own HomeStorage on the same initially empty home.
use std::{
    fs::File,
    io::ErrorKind,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use fs2::FileExt;
use paseo_storage::HomeStorage;
use tokio::{sync::Barrier, task::JoinSet};

#[path = "home_identity_race/fixture.rs"]
mod fixture;
use fixture::{KEYPAIR, SERVER_ID, Worker, pair, race_processes};

async fn race_instances<T, F>(path: &Path, create: impl Fn(HomeStorage, u8) -> F) -> Vec<T>
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    const COUNT: u8 = 12;
    let start = Arc::new(Barrier::new(COUNT.into()));
    let mut tasks = JoinSet::new();
    for slot in 1..=COUNT {
        let request = create(HomeStorage::new(path), slot);
        let start = start.clone();
        tasks.spawn(async move {
            start.wait().await;
            request.await
        });
    }
    tasks.join_all().await
}

#[tokio::test]
async fn independent_instances_return_the_persisted_server_id() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("new-home");
    let ids = race_instances(&path, |home, _| async move {
        home.get_or_create_server_id().await.unwrap()
    })
    .await;
    let disk = HomeStorage::new(path)
        .read_server_id()
        .await
        .unwrap()
        .unwrap();
    assert!(ids.iter().all(|id| id == &disk));
}

#[tokio::test]
async fn independent_instances_return_the_persisted_keypair() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("new-home");
    let calls = Arc::new(AtomicUsize::new(0));
    let pairs = race_instances(&path, |home, slot| {
        let calls = calls.clone();
        async move {
            home.get_or_create_daemon_keypair(move || {
                calls.fetch_add(1, Ordering::Relaxed);
                Ok(pair(slot))
            })
            .await
            .unwrap()
        }
    })
    .await;
    let disk = HomeStorage::new(path)
        .read_daemon_keypair()
        .await
        .unwrap()
        .unwrap();
    assert!(pairs.iter().all(|p| p == &disk));
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

#[test]
fn processes_return_the_persisted_server_id() {
    let dir = tempfile::tempdir().unwrap();
    race_processes(dir.path(), SERVER_ID, 6);
}

#[test]
fn processes_return_the_persisted_keypair() {
    let dir = tempfile::tempdir().unwrap();
    race_processes(dir.path(), KEYPAIR, 6);
}

#[tokio::test]
async fn killed_generator_releases_the_lock_for_a_fresh_process() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut owner = Worker::ready(path, fixture::HOLD_GENERATOR, 0);
    owner.release();
    owner.expect("generating");

    let probe = File::options()
        .read(true)
        .write(true)
        .open(path.join("daemon-keypair.lock"))
        .unwrap();
    assert_eq!(
        FileExt::try_lock_exclusive(&probe).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    owner.kill_and_reap();
    assert!(!path.join("daemon-keypair.json").try_exists().unwrap());

    race_processes(path, KEYPAIR, 1);
    let reopened = HomeStorage::new(path);
    let persisted = reopened.read_daemon_keypair().await.unwrap().unwrap();
    assert!(persisted == pair(1));
    let reused = reopened
        .get_or_create_daemon_keypair(|| panic!("committed identity must be reused"))
        .await
        .unwrap();
    assert!(reused == persisted);
}
