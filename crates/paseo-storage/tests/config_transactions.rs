use paseo_storage::{HomeStorage, StorageError};
use serde_json::json;

#[tokio::test]
async fn config_read_modify_write_preserves_concurrent_updates_and_unknown_fields() {
    let temporary = tempfile::tempdir().unwrap();
    let home = HomeStorage::new(temporary.path());
    home.write_config(json!({"providers":{"future":{"enabled":true}},"daemon":{"auth":{"mode":"nodeCompatible"}}})).await.unwrap();
    let mut updates = tokio::task::JoinSet::new();
    for i in 0..32 {
        let home = home.clone();
        updates.spawn(async move {
            home.update_config(move |config| {
                config["daemon"][format!("field{i}")] = json!(i);
                Ok(())
            })
            .await
            .unwrap();
        });
    }
    while let Some(update) = updates.join_next().await {
        update.unwrap();
    }
    let config = home.read_config().await.unwrap().unwrap();
    assert_eq!(config["providers"]["future"]["enabled"], true);
    assert_eq!(config["daemon"]["auth"]["mode"], "nodeCompatible");
    for i in 0..32 {
        assert_eq!(config["daemon"][format!("field{i}")], i);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_config_transaction_keeps_lease_until_commit_and_next_update_sees_it() {
    let temporary = tempfile::tempdir().unwrap();
    let home = HomeStorage::new(temporary.path());
    home.write_config(json!({})).await.unwrap();
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let writer = home.clone();
    let caller = tokio::spawn(async move {
        writer
            .update_config(move |config| {
                let _ = entered.send(());
                blocked.recv().unwrap();
                config["first"] = json!(true);
                Ok(())
            })
            .await
    });
    waiting.await.unwrap();
    caller.abort();
    let next = home.clone();
    let successor = tokio::spawn(async move {
        next.update_config(|config| {
            if config["first"] != true {
                return Err(StorageError::Invalid(
                    "cancelled transaction lost its config lease",
                ));
            }
            config["second"] = json!(true);
            Ok(())
        })
        .await
    });
    release.send(()).unwrap();
    successor.await.unwrap().unwrap();
    assert_eq!(
        home.read_config().await.unwrap().unwrap(),
        json!({"first":true,"second":true})
    );
}

#[tokio::test]
async fn rejected_or_invalid_config_transaction_preserves_exact_persisted_document() {
    let temporary = tempfile::tempdir().unwrap();
    let home = HomeStorage::new(temporary.path());
    home.write_config(json!({"daemon":{"future":"keep"}}))
        .await
        .unwrap();
    let before = std::fs::read(temporary.path().join("config.json")).unwrap();
    assert!(
        home.update_config(|config| {
            config["daemon"]["future"] = json!("changed");
            Err(StorageError::Invalid("rejected test transaction"))
        })
        .await
        .is_err()
    );
    assert_eq!(
        std::fs::read(temporary.path().join("config.json")).unwrap(),
        before
    );
    assert!(
        home.update_config(|config| {
            *config = json!(null);
            Ok(())
        })
        .await
        .is_err()
    );
    assert_eq!(
        std::fs::read(temporary.path().join("config.json")).unwrap(),
        before
    );
}
