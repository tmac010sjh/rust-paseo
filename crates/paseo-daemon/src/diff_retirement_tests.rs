use super::*;

#[tokio::test]
async fn stale_git_refresh_drops_its_output_after_release_close_or_disconnect() {
    let repo = repo().await;
    let execution = GitExecution::new(service().await);
    let req = request(repo.path());
    for reason in ["release", "close", "disconnect"] {
        let (output, mut rx) = SessionOutput::channel(2);
        let stop = watch::channel(false).0;
        let subscriptions = DiffSubscriptions::new(output.clone(), stop.clone());
        subscriptions
            .subscribe(execution.clone(), &req)
            .await
            .unwrap();
        assert_eq!(receive(&mut rx).await["payload"]["subscriptionId"], "slot");
        // Keep the worker joinable across registry retirement, modelling a
        // refresh already executing when abort is requested on another core.
        let registration = subscriptions
            .state
            .lock()
            .unwrap()
            .slots
            .remove(&Some("slot".into()))
            .unwrap();
        if reason == "close" {
            subscriptions.shutdown();
        }
        let keep = (reason != "disconnect").then_some(subscriptions);
        tokio::fs::write(repo.path().join("changed"), reason)
            .await
            .unwrap();
        timeout(WAIT, registration.task).await.unwrap().unwrap();
        idle(&execution).await;
        assert!(!*stop.borrow());
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        drop(keep);
        drop(output);
        assert!(rx.recv().await.is_none());
    }
}
