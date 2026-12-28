use super::*;

#[tokio::test]
async fn child_commit_reloads_advanced_parent_even_without_a_push_sink() {
    let (_home, timeline, token) = fixture().await;
    let mut state = State::new(None, None);
    state.load(&timeline.storage, PARENT).await.unwrap();
    let before = state.head;
    timeline
        .publish_run(
            PARENT,
            token,
            json!({"type":"timeline","provider":"claude","turnId":"turn",
        "item":{"type":"assistant_message","text":"advanced"}}),
        )
        .await
        .unwrap();
    assert!(
        state
            .publish_child(&timeline.storage, PARENT, "claude", declare("child"))
            .await
            .unwrap()
    );
    assert_eq!(state.head, before + 1);
    assert_eq!(state.view.head(), state.head);
    assert_eq!(state.running_children["child"]["status"], "running");
    assert_eq!(
        timeline
            .storage
            .timelines
            .snapshot(PARENT)
            .await
            .unwrap()
            .head,
        state.head
    );
    assert_eq!(
        timeline
            .storage
            .timelines
            .tail(PARENT, 1)
            .await
            .unwrap()
            .rows[0]
            .entry
            .item["text"],
        "advanced"
    );
    timeline.cancel_run(PARENT).await.unwrap();
    timeline.retire(PARENT).await;
}

#[tokio::test]
async fn oversized_child_key_is_rejected_without_a_push_and_valid_retry_keeps_parent_turn() {
    let (_home, timeline, token) = fixture().await;
    let mut events = timeline.child_events();
    let mut bad = declare("child");
    bad["x".repeat(CHILD_EVENT_BYTES + 1)] = Value::Null;
    let error = timeline
        .publish_child(PARENT, token, "claude", bad)
        .await
        .unwrap_err();
    assert_eq!(
        (error.code, error.message.as_ref()),
        (
            "INVALID_REQUEST",
            "Provider child event exceeds maximum size"
        )
    );
    assert!(matches!(
        events.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    assert!(timeline.child_activity().await.unwrap().is_empty());
    assert!(
        timeline
            .publish_child(PARENT, token, "claude", declare("child"))
            .await
            .unwrap()
    );
    assert_eq!(
        events.try_recv().unwrap()["payload"]["subagent"]["id"],
        "child"
    );
    assert!(matches!(
        events.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    timeline.cancel_run(PARENT).await.unwrap();
    assert!(timeline.child_activity().await.unwrap().is_empty());
    timeline.retire(PARENT).await;
}
