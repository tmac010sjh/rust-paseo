//! Cancellation at the two sides of a single JsonRegistry's write queue.
use std::{fs, sync::Arc};

use paseo_storage::{BranchPatch, BranchPatchResult, RegistryChange, StorageError};
use serde_json::{Value, json};
use tokio::sync::oneshot;

#[path = "registry_cancel_commit/fixture.rs"]
mod fixture;
use fixture::{Fixture, pause_point, queued, within, workspace};

fn patch(record: Arc<Value>, branch: &str) -> BranchPatch {
    BranchPatch {
        cwd: record["cwd"].as_str().unwrap().into(),
        expected_record: record,
        branch: json!(branch),
        fence: None,
    }
}

#[tokio::test]
async fn cancelled_admitted_update_commits_once_before_the_next_writer() {
    let mut fixture = Fixture::open().await;
    let writer = fixture.registry.clone();
    let old = writer.get("a").unwrap();
    let bytes = fs::read(&fixture.file).unwrap();
    let (caller, release) = fixture.pause_update().await;

    // Park a live waiter before aborting. Its progress must depend on the queue
    // waking it, without the test first awaiting the preceding commit.
    let mut prior = writer.subscribe_commits();
    let (parked, waiting) = oneshot::channel();
    let (entered, finish, pause) = pause_point();
    let next = tokio::spawn(async move {
        let update = queued(writer.update("a", move |row| {
            let first = prior.try_recv().expect("writer entered before publication");
            assert_eq!(first.sequence, 1);
            assert_eq!(*row, workspace("a", "admitted"));
            pause();
            row["name"] = json!("next");
            Ok(())
        }))
        .await;
        parked.send(()).unwrap();
        update.await.unwrap().unwrap()
    });
    within(waiting).await.unwrap();
    caller.abort();
    assert!(within(caller).await.unwrap_err().is_cancelled());

    // Keep the timeout driver free even if a read starts waiting for the writer.
    let reader = fixture.registry.clone();
    within(tokio::task::spawn_blocking(move || {
        assert!(Arc::ptr_eq(&reader.get("a").unwrap(), &old));
        assert_eq!(*old, workspace("a", "old"));
        assert_eq!(*reader.get("b").unwrap(), workspace("b", "old"));
        assert_eq!(reader.list_all().len(), 2);
        assert_eq!(reader.list_active().len(), 2);
    }))
    .await
    .unwrap();
    assert_eq!(fs::read(&fixture.file).unwrap(), bytes);
    fixture.assert_quiet(0);

    release.send(()).unwrap();
    within(entered).await.unwrap();
    let mut expected = workspace("a", "admitted");
    fixture.expect_upsert(1, &expected).await;
    fixture
        .assert_persisted(&[expected.clone(), workspace("b", "old")])
        .await;

    finish.send(()).unwrap();
    expected["name"] = json!("next");
    assert_eq!(*within(next).await.unwrap(), expected);
    fixture.expect_upsert(2, &expected).await;
    fixture
        .assert_persisted(&[expected, workspace("b", "old")])
        .await;
}

#[tokio::test]
async fn dropped_queued_writes_leave_no_changes_or_sequence_gaps() {
    let mut fixture = Fixture::open().await;
    let writer = fixture.registry.clone();
    let (caller, release) = fixture.pause_update().await;
    let (ran, mut witness) = oneshot::channel();
    let update = queued(writer.update("b", move |row| {
        let _ = ran.send(());
        row["branch"] = json!("cancelled");
        Ok(())
    }))
    .await;
    let insert = queued(writer.upsert(workspace("c", "cancelled"))).await;
    let remove = queued(writer.remove("a")).await;
    let batch =
        queued(writer.patch_branches(vec![patch(writer.get("b").unwrap(), "cancelled")])).await;
    let survivor = queued(writer.remove("b")).await;
    drop((update, insert, remove, batch));
    assert!(matches!(
        witness.try_recv(),
        Err(oneshot::error::TryRecvError::Closed)
    ));
    fixture.assert_quiet(0);

    release.send(()).unwrap();
    let admitted = workspace("a", "admitted");
    assert_eq!(*within(caller).await.unwrap(), admitted);
    fixture.expect_upsert(1, &admitted).await;
    fixture
        .assert_persisted(&[admitted.clone(), workspace("b", "old")])
        .await;

    assert!(within(survivor).await.unwrap());
    let event = within(fixture.events.recv()).await.unwrap();
    assert_eq!(event.sequence, 2);
    assert!(matches!(event.changes.as_slice(), [RegistryChange::Remove(id)] if id == "b"));
    fixture.assert_quiet(2);
    fixture.assert_persisted(&[admitted]).await;
}

#[tokio::test]
async fn missing_and_rejected_updates_do_not_publish_or_consume_a_sequence() {
    let mut fixture = Fixture::open().await;
    let writer = fixture.registry.clone();
    let old = writer.get("a").unwrap();
    let bytes = fs::read(&fixture.file).unwrap();

    let missing = within(writer.update("missing", |_| panic!("missing row edited"))).await;
    assert!(missing.unwrap().is_none());
    assert!(!within(writer.remove("missing")).await.unwrap());
    let rejected = within(writer.update("a", |row| {
        row["branch"] = json!("rejected");
        Err(StorageError::Invalid("rejected edit"))
    }))
    .await;
    assert!(matches!(
        rejected,
        Err(StorageError::Invalid("rejected edit"))
    ));
    let renamed = within(writer.update("a", |row| {
        row["workspaceId"] = json!("changed");
        Ok(())
    }))
    .await;
    assert!(matches!(renamed, Err(StorageError::Invalid(_))));
    assert!(writer.get("changed").is_none());
    assert!(Arc::ptr_eq(&old, &writer.get("a").unwrap()));
    assert_eq!(fs::read(&fixture.file).unwrap(), bytes);
    fixture.assert_quiet(0);

    // A sparse legacy row must round-trip without adding optional fields.
    let inserted = json!({"workspaceId": "c", "extension": {"keep": [1, null]}});
    within(writer.upsert(inserted.clone())).await.unwrap();
    fixture.expect_upsert(1, &inserted).await;
    fixture
        .assert_persisted(&[workspace("a", "old"), workspace("b", "old"), inserted])
        .await;
}

#[tokio::test]
async fn failed_replacement_after_cancellation_keeps_the_index_and_allows_retry() {
    let mut fixture = Fixture::open().await;
    let writer = fixture.registry.clone();
    // An error must preserve an existing sequence, even when it is nonzero.
    let base = workspace("b", "base");
    within(writer.upsert(base.clone())).await.unwrap();
    fixture.expect_upsert(1, &base).await;
    let (caller, release) = fixture.pause_update().await;

    let edit = |row: &mut Value| {
        row["branch"] = json!("retry");
        Ok(())
    };
    let next = queued(writer.update("b", edit)).await;
    fixture
        .expect_replace_failure(async {
            caller.abort();
            assert!(caller.await.unwrap_err().is_cancelled());
            release.send(()).unwrap();
            // The successor returns an observable I/O error after the detached write.
            next.await
        })
        .await;
    fixture
        .assert_persisted(&[workspace("a", "old"), base])
        .await;

    let retried = workspace("b", "retry");
    assert_eq!(
        *within(writer.update("b", edit)).await.unwrap().unwrap(),
        retried
    );
    fixture.expect_upsert(2, &retried).await;
    fixture
        .assert_persisted(&[workspace("a", "old"), retried])
        .await;
}

#[tokio::test]
async fn failed_insert_remove_and_batch_keep_both_original_rows_eligible_for_retry() {
    let mut fixture = Fixture::open().await;
    let writer = fixture.registry.clone();
    let a = writer.get("a").unwrap();
    let b = writer.get("b").unwrap();
    let patches = || vec![patch(a.clone(), "new-a"), patch(b.clone(), "new-b")];

    fixture
        .expect_replace_failure(writer.upsert(workspace("c", "new")))
        .await;
    fixture.expect_replace_failure(writer.remove("a")).await;
    fixture
        .expect_replace_failure(writer.patch_branches(patches()))
        .await;

    // Retry with the original Arc identities. Both rows belong to one file commit.
    let results = within(writer.patch_branches(patches())).await.unwrap();
    assert_eq!(
        results,
        [BranchPatchResult::Updated, BranchPatchResult::Updated]
    );
    let expected = [workspace("a", "new-a"), workspace("b", "new-b")];
    fixture.expect_upserts(1, &expected).await;
    fixture.assert_persisted(&expected).await;
}
