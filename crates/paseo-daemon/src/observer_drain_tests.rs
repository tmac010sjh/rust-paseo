use super::*;

#[tokio::test]
async fn retired_creation_observers_finish_silently_when_a_receipt_arrives() {
    for disconnect in [false, true] {
        let home = tempfile::tempdir().unwrap();
        let store = paseo_storage::CreationStore::new(home.path());
        let (out, mut rx) = SessionOutput::channel(2);
        let mut context = SessionContext::with_ownership(out.clone(), false, true);
        let request = json!({"kind":"agent","idempotencyKey":"pending","requestId":"observe"});
        context
            .subscribe_creation(store.clone(), &request)
            .await
            .unwrap();
        let ack = recv(&mut rx).await;
        assert_eq!(ack["payload"]["snapshot"], Value::Null);
        let id = ack["payload"]["subscriptionId"].as_str().unwrap();
        let mut tasks = context.creation_tasks.lock().unwrap().remove(id).unwrap();
        // Retire the registry while allowing the last read to complete.
        if disconnect {
            Arc::get_mut(&mut context).unwrap().creation_tasks = Arc::default();
        }
        let lease = store
            .begin("agent", "pending", "fp".into(), json!({}))
            .await
            .unwrap();
        let mut record = lease.read().await.unwrap();
        record.snapshot["phase"] = json!("completed");
        lease.save(record).await.unwrap();
        drop(lease);
        timeout(Duration::from_secs(5), tasks.pop().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert!(tasks.is_empty());
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        assert!(!*context.stopping.borrow());
        context.shutdown();
        let next = SessionContext::with_ownership(out, false, true);
        next.subscribe_creation(store, &request).await.unwrap();
        let done = recv(&mut rx).await;
        assert_eq!(done["payload"]["snapshot"]["phase"], "completed");
        assert_ne!(done["payload"]["subscriptionId"], id);
        assert!(next.creation_tasks.lock().unwrap().is_empty());
        next.shutdown();
    }
}

#[tokio::test]
async fn retired_timeline_worker_cannot_send_a_replacement_or_stop_a_new_session() {
    let home = tempfile::tempdir().unwrap();
    let d = crate::dispatch::SessionDispatcher::open(home.path())
        .await
        .unwrap();
    let created = d.dispatch(json!({"type":"agent.create.request","requestId":"create","config":{"provider":"pi","cwd":home.path()}})).await;
    let id = created["payload"]["agent"]["id"].as_str().unwrap();
    let timeline = DurableTimeline::new(d.storage().snapshot(), d.manager().clone());
    let req = json!({"requestId":"observe","agentIds":[id]});
    let event = json!({"type":"timeline","provider":"pi","item":{"type":"assistant_message","text":"late"}});
    for reason in ["stop", "writer-exit", "late-event"] {
        let (out, mut rx) = SessionOutput::channel(2);
        let mut context = SessionContext::with_ownership(out.clone(), false, true);
        context.subscribe(&timeline, &req).await.unwrap();
        let ack = recv(&mut rx).await;
        let key = ack["payload"]["subscriptionId"].as_str().unwrap();
        // Keep only the in-flight reader, as if its abort had yet to run.
        let group = context.tasks.lock().unwrap().remove(key).unwrap();
        if reason == "stop" {
            context.stopping.send_replace(true);
        } else {
            Arc::get_mut(&mut context).unwrap().tasks = Arc::default();
            if reason == "writer-exit" {
                timeline.retire(id).await;
            } else {
                timeline.publish(id, event.clone()).await.unwrap();
            }
        }
        for task in group {
            timeout(Duration::from_secs(5), task)
                .await
                .unwrap()
                .unwrap();
        }
        assert_eq!(*context.stopping.borrow(), reason == "stop");
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        context.shutdown();
    }
    timeline.retire(id).await;
    d.shutdown().await;
}
