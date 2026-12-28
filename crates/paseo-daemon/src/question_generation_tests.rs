use super::*;
use futures_util::FutureExt;

#[tokio::test]
async fn queued_question_write_cannot_follow_a_thread_change_or_recreate_a_removed_agent() {
    let f = Fixture::new("").await;
    set_thread(&f, "first").await;
    let id = &f.agent;
    let runs = f.dispatcher.provider_runs();
    let mut events = runs.inner.timeline.permission_events();
    let (ready, entered) = oneshot::channel();
    let (release, proceed) = std::sync::mpsc::channel();
    let agents = f.dispatcher.storage().agents.clone();
    let key = id.clone();
    let writer = tokio::spawn(async move {
        agents
            .update(&key, move |record| {
                ready.send(()).unwrap();
                proceed.recv_timeout(Duration::from_secs(5)).unwrap();
                record.extra.get_mut("providerResume").unwrap()["native_id"] = json!("second");
                Ok(())
            })
            .await
            .unwrap()
            .unwrap()
    });
    entered.await.unwrap();
    let mut save = std::pin::pin!(runs.remember_async_question(id, question(1)));
    assert!(save.as_mut().now_or_never().is_none());
    release.send(()).unwrap();
    let updated = writer.await.unwrap();
    let error = save.await.unwrap_err();
    assert_eq!(
        (error.code, error.message.as_ref()),
        ("CONFLICT", "Resource ID is already claimed")
    );
    assert_eq!(f.dispatcher.storage().agents.get(id).unwrap(), updated);
    assert!(runs.pending_permissions(id).await.is_empty());
    assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
    f.dispatcher.storage().agents.remove(id).await.unwrap();
    assert!(runs.pending_permissions(id).await.is_empty());
    assert_eq!(
        runs.remember_async_question(id, question(2))
            .await
            .unwrap_err()
            .code,
        "NOT_FOUND"
    );
    assert!(f.dispatcher.storage().agents.get(id).is_none());
    assert!(f.logs("spawn").await.is_empty());
    f.dispatcher.shutdown().await;
}
