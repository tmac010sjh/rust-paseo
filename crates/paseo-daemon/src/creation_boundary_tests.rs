use super::*;
use paseo_storage::CreationStore;
use tokio::sync::mpsc::error::TryRecvError;

fn observe(key: &str) -> Value {
    json!({"type":"creation.subscribe.request", "requestId":"watch", "kind":"agent", "idempotencyKey":key})
}

async fn settled(ctx: &SessionContext, receivers: usize) {
    timeout(Duration::from_secs(5), async {
        while ctx.stopping.receiver_count() != receivers {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("creation observation still running");
}

#[tokio::test]
async fn pending_receipt_publishes_one_terminal_update_then_replay_reads_the_saved_result() {
    for (owned, phase) in [(true, "failed"), (false, "completed")] {
        let home = tempfile::tempdir().unwrap();
        let store = CreationStore::new(home.path());
        let (out, mut rx) = SessionOutput::channel(4);
        let ctx = SessionContext::with_ownership(out, false, owned);
        let baseline = ctx.stopping.receiver_count();
        let request = observe("create");
        ctx.subscribe_creation(store.clone(), &request)
            .await
            .unwrap();
        let response = recv(&mut rx).await;
        let id = response["payload"].get("subscriptionId").cloned();
        assert_eq!(id.is_some(), owned);
        let mut payload = json!({"requestId":"watch", "snapshot":null,"error":null});
        if let Some(id) = &id {
            assert!(id.as_str().unwrap().starts_with("creation_"));
            payload["subscriptionId"] = id.clone();
        } else {
            ctx.subscribe_creation(store.clone(), &request)
                .await
                .unwrap();
            assert_eq!(recv(&mut rx).await, response);
        }
        assert_eq!(
            response,
            json!({"type":"creation.subscribe.response","payload":payload})
        );
        settled(&ctx, baseline + 1).await;
        let lease = store
            .begin("agent", "create", "fp".into(), json!({"agentId":"local"}))
            .await
            .unwrap();
        let mut receipt = lease.read().await.unwrap();
        for revision in 0..=1 {
            if revision == 1 {
                receipt.snapshot["phase"] = json!(phase);
                receipt.snapshot["revision"] = json!(revision);
                if phase == "failed" {
                    receipt.snapshot["error"] = json!("creation stopped");
                }
                lease.save(receipt.clone()).await.unwrap();
            }
            let mut expected = receipt.snapshot.clone();
            if let Some(id) = &id {
                expected["subscriptionId"] = id.clone();
            }
            assert_eq!(
                recv(&mut rx).await,
                json!({"type":"agent.create.update", "payload":expected})
            );
        }
        drop(lease);
        settled(&ctx, baseline).await;
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
        let reopened = CreationStore::new(home.path());
        ctx.subscribe_creation(reopened, &request).await.unwrap();
        let answer = recv(&mut rx).await;
        assert_eq!(answer["payload"]["snapshot"], receipt.snapshot);
        assert_eq!(answer["payload"]["requestId"], "watch");
        assert_eq!(answer["payload"]["error"], Value::Null);
        assert!(ctx.creation_tasks.lock().unwrap().is_empty());
        assert_eq!(ctx.stopping.receiver_count(), baseline);
        assert!(!*ctx.stopping.borrow());
        ctx.shutdown();
    }
}

#[tokio::test]
async fn creation_capacity_rejects_only_new_observers_and_reuses_the_released_slot() {
    let home = tempfile::tempdir().unwrap();
    let store = CreationStore::new(home.path());
    let (out, mut rx) = SessionOutput::channel(1);
    let ctx = SessionContext::with_ownership(out, false, true);
    let baseline = ctx.stopping.receiver_count();
    let mut ids = std::collections::BTreeSet::new();
    for _ in 0..32 {
        ctx.subscribe_creation(store.clone(), &observe("active"))
            .await
            .unwrap();
        let id = recv(&mut rx).await["payload"]["subscriptionId"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(ids.insert(id));
    }
    let conflict = |e: DispatchError| {
        assert_eq!(
            (e.code, e.message.as_ref()),
            ("CONFLICT", "Too many creation observations")
        )
    };
    conflict(
        ctx.subscribe_creation(store.clone(), &observe("excess"))
            .await
            .unwrap_err(),
    );
    assert_eq!(ctx.stopping.receiver_count(), baseline + 32);
    let mut once = observe("once");
    once["subscribe"] = json!(false);
    ctx.subscribe_creation(store.clone(), &once).await.unwrap();
    assert_eq!(
        recv(&mut rx).await,
        json!({"type":"creation.subscribe.response","payload":{"requestId":"watch","snapshot":null,"error":null}})
    );
    let id = ids.first().unwrap();
    assert!(ctx.release(&release(id)).unwrap());
    assert_eq!(
        recv(&mut rx).await,
        json!({"type":"subscription.release.response","payload":{"requestId":"release","subscriptionId":id}})
    );
    assert!(!ctx.release(&release(id)).unwrap());
    settled(&ctx, baseline + 31).await;
    ctx.subscribe_creation(store.clone(), &observe("retry"))
        .await
        .unwrap();
    assert!(
        ids.insert(
            recv(&mut rx).await["payload"]["subscriptionId"]
                .as_str()
                .unwrap()
                .to_owned()
        )
    );
    ctx.shutdown();
    settled(&ctx, baseline).await;
    conflict(ctx.subscribe_creation(store, &once).await.unwrap_err());
    assert!(ctx.creation_tasks.lock().unwrap().is_empty());
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
}

#[tokio::test]
async fn unreadable_receipt_or_full_output_stops_the_observer() {
    for failure in ["storage", "update", "release"] {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().join("receipts");
        std::fs::create_dir(&path).unwrap();
        let store = CreationStore::new(&path);
        let (out, mut rx) = SessionOutput::channel(1);
        let ctx = SessionContext::with_ownership(out, false, true);
        let mut stop = ctx.stopping.subscribe();
        let baseline = ctx.stopping.receiver_count();
        let request = observe("pending");
        ctx.subscribe_creation(store.clone(), &request)
            .await
            .unwrap();
        let response = recv(&mut rx).await;
        let id = response["payload"]["subscriptionId"].as_str().unwrap();
        let conflict = |err: DispatchError| {
            assert_eq!(
                (err.code, err.message.as_ref()),
                ("CONFLICT", "Session output queue is full")
            )
        };
        if failure == "storage" {
            std::fs::rename(&path, home.path().join("saved")).unwrap();
            std::fs::write(&path, b"not a directory").unwrap();
        } else {
            ctx.outbound.try_send(json!({"type":"occupied"})).unwrap();
            conflict(
                ctx.subscribe_creation(store.clone(), &request)
                    .await
                    .unwrap_err(),
            );
            assert_eq!(ctx.creation_tasks.lock().unwrap().len(), 1);
            assert!(!*stop.borrow());
            if failure == "release" {
                conflict(ctx.release(&release(id)).unwrap_err());
                assert!(!ctx.release(&release(id)).unwrap());
            } else {
                drop(
                    store
                        .begin("agent", "pending", "fp".into(), json!({}))
                        .await
                        .unwrap(),
                );
            }
        }
        timeout(Duration::from_secs(5), stop.changed())
            .await
            .unwrap()
            .unwrap();
        assert!(*stop.borrow());
        settled(&ctx, baseline).await;
        if failure != "storage" {
            assert_eq!(recv(&mut rx).await, json!({"type":"occupied"}));
        }
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
        ctx.shutdown();
        assert!(ctx.creation_tasks.lock().unwrap().is_empty());
    }
}
#[tokio::test]
async fn legacy_creation_replaces_an_existing_key_at_capacity_then_drains_on_stop() {
    let home = tempfile::tempdir().unwrap();
    let store = CreationStore::new(home.path());
    let (out, mut rx) = SessionOutput::channel(1);
    let ctx = SessionContext::new(out, false);
    let initial = ctx.stopping.receiver_count();
    for i in (0..32).chain([0]) {
        let req = observe(&format!("key-{i}"));
        ctx.subscribe_creation(store.clone(), &req).await.unwrap();
        assert_eq!(
            recv(&mut rx).await,
            json!({"type":"creation.subscribe.response",
            "payload":{"requestId":"watch","snapshot":null,"error":null}})
        );
    }
    let err = ctx
        .subscribe_creation(store.clone(), &observe("overflow"))
        .await
        .unwrap_err();
    assert_eq!(
        (err.code, err.message.as_ref()),
        ("CONFLICT", "Too many creation observations")
    );
    settled(&ctx, initial + 32).await;
    ctx.stopping.send_replace(true);
    settled(&ctx, initial).await;
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
    ctx.shutdown();
    assert!(ctx.creation_tasks.lock().unwrap().is_empty());
}
