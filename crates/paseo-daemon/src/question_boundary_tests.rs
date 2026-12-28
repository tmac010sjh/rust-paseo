use super::*;
use tokio::sync::broadcast::error::TryRecvError;

fn question(n: usize) -> Value {
    json!({"id": format!("permission-{n}"),"name":"request_user_input_async",
        "kind":"question","provider":"codex","metadata":{},
        "input":{"questions":[{"id":"which","header":"Choose","question":"Where?","options":[]}]}})
}

async fn set_thread(f: &Fixture, thread: &'static str) {
    f.dispatcher
        .storage()
        .agents
        .update(&f.agent, move |record| {
            record.provider = "codex".into();
            record.extra.insert(
                "providerResume".into(),
                json!({"native_id":thread,"provider":"codex"}),
            );
            Ok(())
        })
        .await
        .unwrap()
        .unwrap();
    f.dispatcher
        .manager()
        .restore_provider(&f.agent, "codex")
        .await
        .unwrap();
}

#[tokio::test]
async fn stale_questions_do_not_consume_the_new_threads_capacity_or_reappear_on_reopen() {
    let f = Fixture::new("").await;
    let runs = f.dispatcher.provider_runs();
    let id = &f.agent;
    let before = runs.admission_snapshot();
    let unavailable = runs
        .remember_async_question(id, question(1))
        .await
        .unwrap_err();
    assert_eq!(
        (unavailable.code, unavailable.message.as_ref()),
        ("CONFLICT", "Codex thread is unavailable")
    );
    assert!(runs.pending_permissions(id).await.is_empty());
    set_thread(&f, "first").await;
    for index in 0..MAX_PENDING_PERMISSIONS {
        let saved = runs
            .remember_async_question(id, question(index))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(saved["metadata"]["threadId"], "first");
    }
    let full = runs.pending_permissions(id).await;
    assert_eq!(full.len(), MAX_PENDING_PERMISSIONS);
    assert_eq!(
        runs.remember_async_question(id, question(0)).await.unwrap(),
        None
    );
    let excess = runs
        .remember_async_question(id, question(MAX_PENDING_PERMISSIONS))
        .await
        .unwrap_err();
    assert_eq!(
        (excess.code, excess.message.as_ref()),
        ("CONFLICT", "Too many pending Codex questions")
    );
    assert_eq!(runs.pending_permissions(id).await, full);
    set_thread(&f, "second").await;
    assert!(runs.pending_permissions(id).await.is_empty());
    let current = runs
        .remember_async_question(id, question(0))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current["metadata"]["threadId"], "second");
    assert_eq!(runs.admission_snapshot(), before);
    f.dispatcher.shutdown().await;
    let saved = Storage::open(f.home.path())
        .await
        .unwrap()
        .agents
        .get(id)
        .unwrap();
    assert_eq!(
        saved.extra["codexAsyncQuestions"],
        json!({"permission-0":current})
    );
    assert!(!f.home.path().join("peer.jsonl").exists());
}

#[tokio::test]
async fn invalid_answer_keeps_the_question_pending_and_repeated_cancel_publishes_once() {
    let f = Fixture::new("").await;
    set_thread(&f, "offline").await;
    let runs = f.dispatcher.provider_runs();
    let id = &f.agent;
    let original = f.dispatcher.manager().get(id).await.unwrap();
    let mut changes = f.dispatcher.timeline_for_test().permission_events();
    let q = runs
        .remember_async_question(id, question(7))
        .await
        .unwrap()
        .unwrap();
    let key = "permission-7";
    for answer in [
        json!({}),
        json!({"answers":{"which":"   "}}),
        json!({"answers":{"Choose":5}}),
    ] {
        let error = runs
            .reply_permission(id, key, json!({"behavior":"allow","updatedInput":answer}))
            .await
            .unwrap_err();
        assert_eq!(
            (error.code, error.message.as_ref()),
            ("INVALID_REQUEST", "Missing question answer")
        );
        assert_eq!(
            runs.pending_permissions(id).await.as_slice(),
            std::slice::from_ref(&q)
        );
        assert!(matches!(changes.try_recv(), Err(TryRecvError::Empty)));
    }
    runs.cancel(id).await.unwrap();
    runs.cancel(id).await.unwrap();
    assert!(runs.pending_permissions(id).await.is_empty());
    assert_eq!(
        *changes.try_recv().unwrap(),
        json!({"type":"agent_permission_resolved","payload":{"agentId":id,"requestId":key,"resolution":{"behavior":"deny","interrupt":true}}})
    );
    let late = runs
        .reply_permission(id, key, json!({"behavior":"deny"}))
        .await
        .unwrap_err();
    assert_eq!(
        (late.code, late.message.as_ref()),
        ("NOT_FOUND", "No active run waiting for permission")
    );
    assert!(matches!(changes.try_recv(), Err(TryRecvError::Empty)));
    assert_eq!(f.dispatcher.manager().get(id).await.unwrap(), original);
    assert!(!f.home.path().join("peer.jsonl").exists());
    assert!(runs.queue().list(id).await.unwrap().is_empty());
    f.dispatcher.shutdown().await;
    let storage = Storage::open(f.home.path()).await.unwrap();
    assert!(
        !storage
            .agents
            .get(id)
            .unwrap()
            .extra
            .contains_key("codexAsyncQuestions")
    );
    let rows = storage.timelines.tail(id, 5).await.unwrap().rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].entry.item["callId"], "7");
    assert_eq!(rows[0].entry.item["detail"]["text"], "Where?\n\nDismissed");
}

#[path = "question_generation_tests.rs"]
mod question_generation_tests;
