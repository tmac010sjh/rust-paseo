use super::*;

#[tokio::test]
async fn late_rename_cannot_escape_a_retired_collection_or_cross_cwd_boundaries() {
    let (_home, service, storage, terminal) = fixture().await;
    let other = tempfile::tempdir().unwrap();
    for reason in ["release", "close", "disconnect"] {
        let (output, mut rx) = SessionOutput::channel(3);
        let stop = watch::channel(false).0;
        let collection = TerminalCollections::new(output.clone(), stop.clone());
        let scoped = json!({"cwd":other.path(),"requestId":"scoped"});
        collection
            .subscribe(service.clone(), storage.clone(), &scoped)
            .await
            .unwrap();
        assert_eq!(
            json(rx.recv().await.unwrap())["payload"]["terminals"],
            json!([])
        );
        collection.unsubscribe(&scoped).await;
        collection
            .subscribe(
                service.clone(),
                storage.clone(),
                &json!({"requestId":"all"}),
            )
            .await
            .unwrap();
        assert_eq!(
            json(rx.recv().await.unwrap())["payload"]["terminals"][0]["id"],
            terminal
        );
        // Keep the refresh alive beyond slot removal so its publication
        // fence must work even if cancellation has not been observed.
        let (_, reg) = collection
            .state
            .lock()
            .unwrap()
            .queries
            .pop_first()
            .unwrap();
        if reason == "close" {
            collection.shutdown();
        }
        let keep = (reason != "disconnect").then_some(collection);
        service
            .rename(&json!({"terminalId":terminal,"title":reason}))
            .await
            .unwrap();
        timeout(Duration::from_secs(5), reg.task)
            .await
            .unwrap()
            .unwrap();
        assert!(!*stop.borrow());
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        drop(keep);
        drop(output);
        assert!(rx.recv().await.is_none());
    }
    service.shutdown().await;
    let record = service.get(&terminal).await.unwrap();
    assert!(record.session.exit_status().is_some());
    assert_eq!(service.list().await.len(), 1);
    drop(record);
    assert!(service.kill(&terminal).await);
    assert!(!service.kill(&terminal).await);
    assert!(service.list().await.is_empty());
}
