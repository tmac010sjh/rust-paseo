use super::*;

#[tokio::test]
async fn conflict_and_full_ack_leave_no_new_observer_and_reconnect_rebuilds_the_snapshot() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let (output, mut rx) = SessionOutput::channel(1);
    let old = SessionContext::new(output, false);
    let subscribe = |kind: &str, id: &str| json!({"type":kind,"requestId":id,"subscribe":{"subscriptionId":id}});
    let agents = subscribe("fetch_agents_request", "watch");
    let workspaces = subscribe("fetch_workspaces_request", "watch");
    old.subscribe_directory(d.clone(), &agents).await.unwrap();
    let err = old
        .subscribe_directory(d.clone(), &workspaces)
        .await
        .unwrap_err();
    assert_eq!(
        (err.code, err.message.as_ref()),
        ("CONFLICT", "Subscription ID already in use")
    );
    assert!(!*old.stopping.borrow());
    let err = old
        .subscribe_directory(d.clone(), &subscribe("fetch_workspaces_request", "other"))
        .await
        .unwrap_err();
    assert_eq!(
        (err.code, err.message.as_ref()),
        ("CONFLICT", "Session output queue is full")
    );
    assert!(*old.stopping.borrow());
    assert_eq!(old.directories.lock().unwrap().len(), 1);
    let ack = json(rx.recv().await.unwrap());
    assert_eq!(ack["type"], "fetch_agents_response");
    assert_eq!(ack["payload"]["subscriptionId"], "watch");
    old.shutdown();
    assert!(old.directories.lock().unwrap().is_empty());
    let err = old
        .subscribe_directory(d.clone(), &agents)
        .await
        .unwrap_err();
    assert_eq!(err.message.as_ref(), "Directory subscription unavailable");
    let cwd = tempfile::tempdir().unwrap();
    let created=d.dispatch(json!({"type":"workspace.create.request","requestId":"make","source":{"kind":"directory","path":cwd.path()}})).await;
    assert_eq!(created["type"], "workspace.create.response");
    let (new_output, mut fresh) = SessionOutput::channel(2);
    let new = SessionContext::new(new_output, false);
    new.subscribe_directory(d.clone(), &workspaces)
        .await
        .unwrap();
    let snapshot = json(fresh.recv().await.unwrap());
    assert_eq!(snapshot["payload"]["subscriptionId"], "watch");
    assert_eq!(
        snapshot["payload"]["entries"][0]["id"],
        created["payload"]["workspace"]["id"]
    );
    assert!(rx.try_recv().is_err());
    new.shutdown();
    assert!(new.directories.lock().unwrap().is_empty());
    d.shutdown().await;
}

#[test]
fn sparse_legacy_responses_keep_null_lists_and_advance_the_source_cursor() {
    let (output, _rx) = SessionOutput::channel(1);
    let context = SessionContext::new(output, false);
    let mut cursor = json!({"seq":7});
    context.normalize_timeline_cursor(&mut cursor);
    assert_eq!(cursor, json!({"seq":7}));
    let mut page = json!({"type":"fetch_agent_timeline_response","payload":{"epoch":"e","retirementCount":2,"entries":null,"retirements":[{}]}});
    context.filter_timeline_page(&mut page);
    assert_eq!(
        page["payload"],
        json!({"epoch":"e.r2","retirementCount":2,"entries":null})
    );
    let mut sparse = json!({"type":"fetch_workspaces_response","payload":{"error":"unavailable","entries":null}});
    let expected = sparse.clone();
    context.filter_workspace_status(&mut sparse);
    assert_eq!(sparse, expected);
    context.projected_subagent_timeline.set(true).unwrap();
    let mut child = json!({"type":"agent.provider_subagents.timeline.get.response","payload":{"window":{"maxSeq":4},"rows":null}});
    let expected = child.clone();
    context.filter_timeline_page(&mut child);
    assert_eq!(child, expected);
    child["payload"]["rows"] = json!([{"item":{"type":"notification"}},{"item":{"type":"plugin"}},{"item":{"type":"provider_switch"}},{"item":{"type":"assistant_message"}}]);
    context.filter_timeline_page(&mut child);
    assert_eq!(
        child["payload"]["rows"],
        json!([{"item":{"type":"assistant_message"}}])
    );
    assert_eq!(child["payload"]["window"]["maxSeq"], 4);
    context.shutdown();
}
