use std::{fs, time::Duration};

use paseo_storage::{BranchPatchResult, JsonRegistry, RegistryCommit, StorageError};
use serde_json::json;
use tokio::{
    sync::{broadcast::error::TryRecvError, mpsc, oneshot},
    time::timeout,
};

#[path = "commit_subscription_lag/support.rs"]
mod support;
use support::{
    assert_empty, assert_index, assert_persisted, assert_remove, assert_upserts, patch, row, seeded,
};

const COMMITS: u64 = 300;
const RETAINED: u64 = 256;
const STEP_TIMEOUT: Duration = Duration::from_secs(15);

async fn write_step(writer: &JsonRegistry, sequence: u64) {
    let branch = format!("r{sequence}");
    match sequence % 3 {
        1 => assert!(writer.remove("b").await.unwrap()),
        2 => writer.upsert(row("b", &branch)).await.unwrap(),
        _ => {
            let updated = writer
                .update("b", move |record| {
                    record["branch"] = json!(branch);
                    Ok(())
                })
                .await
                .unwrap();
            assert!(updated.is_some());
        }
    }
}

fn assert_step(commit: RegistryCommit, sequence: u64) {
    if sequence % 3 == 1 {
        assert_remove(commit, sequence, "b");
    } else {
        assert_upserts(commit, sequence, &[row("b", &format!("r{sequence}"))]);
    }
}

#[tokio::test]
async fn only_the_slow_subscriber_lags_and_it_can_drain_the_exact_suffix() {
    let (_home, path, registry) = seeded().await;
    let writer = registry.clone();
    let mut fast = registry.subscribe_commits();
    let mut slow = writer.subscribe_commits();
    let (ack, mut received) = mpsc::channel(1);

    // The next write cannot start until the fast reader has checked the entire commit.
    let consume = async {
        for sequence in 1..=COMMITS {
            assert_step(fast.recv().await.unwrap(), sequence);
            ack.send(sequence).await.unwrap();
        }
    };
    let publish = async {
        for sequence in 1..=COMMITS {
            timeout(STEP_TIMEOUT, async {
                write_step(&writer, sequence).await;
                assert_eq!(registry.commit_sequence(), sequence);
                assert_eq!(received.recv().await, Some(sequence));
            })
            .await
            .unwrap_or_else(|_| panic!("write or acknowledgement stalled at commit {sequence}"));
        }
    };
    tokio::join!(consume, publish);
    assert_empty(&mut fast);

    let skipped = COMMITS - RETAINED;
    assert_eq!(slow.try_recv().unwrap_err(), TryRecvError::Lagged(skipped));
    let mut fresh = registry.subscribe_commits();
    assert_empty(&mut fresh);
    assert_persisted(&registry, &path, &[row("a", "main"), row("b", "r300")]).await;
    for sequence in skipped + 1..=COMMITS {
        assert_step(slow.try_recv().unwrap(), sequence);
    }
    assert_empty(&mut slow);

    write_step(&writer, COMMITS + 1).await;
    assert_eq!(writer.commit_sequence(), COMMITS + 1);
    for events in [&mut fast, &mut slow, &mut fresh] {
        assert_step(events.try_recv().unwrap(), COMMITS + 1);
        assert_empty(events);
    }
    assert_persisted(&registry, &path, &[row("a", "main")]).await;
}

#[tokio::test]
async fn resubscription_starts_at_the_next_file_commit_and_reopen_starts_a_new_stream() {
    let (_home, path, registry) = seeded().await;
    let writer = registry.clone();
    let old = registry.subscribe_commits();
    writer.upsert(row("a", "unread")).await.unwrap();
    drop(old);
    writer.upsert(row("b", "unobserved")).await.unwrap();
    assert_eq!(registry.commit_sequence(), 2);
    assert_persisted(
        &registry,
        &path,
        &[row("a", "unread"), row("b", "unobserved")],
    )
    .await;

    let mut fresh = writer.subscribe_commits();
    assert_empty(&mut fresh);
    let patches = vec![
        patch(&registry, "b", "beta"),
        patch(&registry, "a", "alpha"),
    ];
    assert_eq!(
        registry.patch_branches(patches).await.unwrap(),
        [BranchPatchResult::Updated, BranchPatchResult::Updated]
    );
    assert_eq!(writer.commit_sequence(), 3);
    assert_upserts(
        fresh.try_recv().unwrap(),
        3,
        &[row("b", "beta"), row("a", "alpha")],
    );
    assert_empty(&mut fresh);
    assert_persisted(&writer, &path, &[row("a", "alpha"), row("b", "beta")]).await;

    assert!(writer.remove("a").await.unwrap());
    assert_remove(fresh.try_recv().unwrap(), 4, "a");
    assert_empty(&mut fresh);
    assert_eq!(registry.commit_sequence(), 4);
    assert!(registry.get("a").is_none());
    let reopened = assert_persisted(&registry, &path, &[row("b", "beta")]).await;
    drop(writer);
    assert_empty(&mut fresh);
    drop(registry);
    assert_eq!(fresh.try_recv().unwrap_err(), TryRecvError::Closed);

    let mut restarted = reopened.subscribe_commits();
    reopened.upsert(row("a", "back")).await.unwrap();
    assert_upserts(restarted.try_recv().unwrap(), 1, &[row("a", "back")]);
    assert_empty(&mut restarted);
    assert_eq!(reopened.commit_sequence(), 1);
    assert_persisted(&reopened, &path, &[row("a", "back"), row("b", "beta")]).await;
}

#[tokio::test]
async fn rejected_draft_releases_the_queued_patch_without_invalidating_its_record() {
    let (_home, path, registry) = seeded().await;
    let peer = registry.clone();
    let mut events = registry.subscribe_commits();
    let pending = patch(&peer, "a", "accepted");
    let (drafted, ready) = oneshot::channel();
    let (release, resume) = std::sync::mpsc::channel();

    let edit = registry.update("a", move |record| {
        record["future"] = json!("discarded");
        drafted.send(()).unwrap();
        resume
            .recv_timeout(STEP_TIMEOUT)
            .expect("draft not released");
        Err(StorageError::Invalid("draft rejected"))
    });
    let queued = peer.patch_branches(vec![pending]);
    let observe = async {
        ready.await.unwrap();
        let during = peer.subscribe_commits();
        assert_index(&peer, &[row("a", "main"), row("b", "main")]);
        assert_eq!(peer.commit_sequence(), 0);
        assert_empty(&mut events);
        release.send(()).unwrap();
        during
    };
    // Poll the editor first and enqueue the patch before the observer can release the edit.
    let (rejected, applied, mut during) = timeout(STEP_TIMEOUT, async {
        tokio::join!(biased; edit, queued, observe)
    })
    .await
    .expect("queued write stalled after rejection");
    assert!(matches!(
        rejected,
        Err(StorageError::Invalid("draft rejected"))
    ));
    assert_eq!(applied.unwrap(), [BranchPatchResult::Updated]);
    assert_eq!(registry.commit_sequence(), 1);
    for subscriber in [&mut events, &mut during] {
        assert_upserts(subscriber.try_recv().unwrap(), 1, &[row("a", "accepted")]);
        assert_empty(subscriber);
    }
    assert_persisted(&registry, &path, &[row("a", "accepted"), row("b", "main")]).await;
}

#[tokio::test]
async fn noops_rejections_and_failed_replace_leave_no_gap_or_phantom_change() {
    let (_home, path, registry) = seeded().await;
    let writer = registry.clone();
    let stale = patch(&registry, "a", "stale");
    let mut events = registry.subscribe_commits();
    writer.upsert(row("a", "before")).await.unwrap();
    assert_upserts(events.try_recv().unwrap(), 1, &[row("a", "before")]);
    let before = [row("a", "before"), row("b", "main")];
    let bytes = fs::read(&path).unwrap();
    let mut fresh = writer.subscribe_commits();

    assert!(!writer.remove("missing").await.unwrap());
    assert!(
        writer
            .update("missing", |_| unreachable!())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        writer
            .patch_branches(vec![stale, patch(&registry, "b", "main")])
            .await
            .unwrap(),
        [BranchPatchResult::Conflict, BranchPatchResult::Unchanged]
    );
    let invalid = writer
        .update("a", |record| {
            record["workspaceId"] = json!("other");
            Ok(())
        })
        .await;
    assert!(matches!(invalid, Err(StorageError::Invalid(_))));
    assert_eq!(fs::read(&path).unwrap(), bytes);
    assert_index(&registry, &before);
    assert_eq!(registry.commit_sequence(), 1);
    assert_empty(&mut events);
    assert_empty(&mut fresh);

    // Preserve the actual file while forcing the atomic rename to fail.
    let saved = path.with_extension("saved");
    fs::rename(&path, &saved).unwrap();
    fs::create_dir(&path).unwrap();
    let update = |record: &mut serde_json::Value| {
        record["branch"] = json!("after");
        Ok(())
    };
    assert!(matches!(
        writer.update("a", update).await,
        Err(StorageError::Io(_))
    ));
    assert_index(&registry, &before);
    assert_eq!(registry.commit_sequence(), 1);
    assert_empty(&mut events);
    assert_empty(&mut fresh);
    fs::remove_dir(&path).unwrap();
    fs::rename(&saved, &path).unwrap();
    assert_eq!(fs::read(&path).unwrap(), bytes);
    assert_persisted(&registry, &path, &before).await;

    let updated = timeout(STEP_TIMEOUT, writer.update("a", update))
        .await
        .expect("retry stalled after failed replace")
        .unwrap()
        .unwrap();
    assert_eq!(*updated, row("a", "after"));
    assert_eq!(registry.commit_sequence(), 2);
    for subscriber in [&mut events, &mut fresh] {
        assert_upserts(subscriber.try_recv().unwrap(), 2, &[row("a", "after")]);
        assert_empty(subscriber);
    }
    assert_persisted(&registry, &path, &[row("a", "after"), row("b", "main")]).await;
}
