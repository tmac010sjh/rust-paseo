use super::*;

#[tokio::test]
async fn import_validation_reports_business_errors_without_allocating_an_agent() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    for (provider, handle, cwd, error) in [
        (
            " ",
            "missing",
            ".",
            "Import requires providerId and providerHandleId",
        ),
        ("unknown", "opaque", ".", "Unsupported provider"),
        ("pi", "bad\0handle", ".", "Invalid provider session handle"),
        (
            "pi",
            &"x".repeat(1025),
            ".",
            "Invalid provider session handle",
        ),
        (
            "pi",
            "good",
            "  ",
            "Import requires cwd from the selected provider session",
        ),
    ] {
        let response=d.dispatch(json!({"type":"import_agent_request","providerId":provider,"providerHandleId":handle,"cwd":cwd,"requestId":"import"})).await;
        assert_eq!(
            response,
            json!({"type":"status","payload":{"status":"agent_create_failed","requestId":"import","error":error}})
        );
    }
    for (provider, error) in [
        ("unknown", "Unsupported provider"),
        ("pi", "Resuming an unknown session requires overrides.cwd"),
    ] {
        let result=d.dispatch(json!({"type":"resume_agent_request","requestId":"resume","handle":{"provider":provider,"sessionId":"unknown"}})).await;
        assert_eq!(
            result,
            json!({"type":"rpc_error","payload":{"requestType":"resume_agent_request","requestId":"resume","code":"INVALID_REQUEST","error":error}})
        );
    }
    assert!(d.storage().agents.list_all().is_empty());
    assert!(d.manager().list(true).await.is_empty());
    d.shutdown().await;
}

#[tokio::test]
async fn opencode_resume_validates_overrides_before_creating_or_updating_a_session() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let resume = |mut overrides: Value| {
        overrides["cwd"] = json!(cwd.path());
        json!({
            "type":"resume_agent_request", "requestId":"resume",
            "handle":{"provider":"opencode","sessionId":"native-one"},
            "overrides":overrides
        })
    };
    let invalid = [
        resume(json!({"modeId":"bypassPermissions","model":"local/other"})),
        resume(json!({"modeId":123,"model":"local/other"})),
        resume(json!({"modeId":"build","model":"unqualified"})),
        resume(json!({"modeId":"build","model":"local/other","thinkingOptionId":"high"})),
    ];
    for request in &invalid {
        let error = d.dispatch(request.clone()).await;
        assert_eq!(error["payload"]["code"], "INVALID_REQUEST");
    }
    assert!(d.storage().agents.list_all().is_empty());
    let created = d
        .dispatch(resume(json!({"modeId":"plan","model":"local/owner/model"})))
        .await;
    assert_eq!(created["payload"]["status"], "agent_resumed");
    let agent = &created["payload"]["agent"];
    assert_eq!(agent["currentModeId"], "plan");
    assert_eq!(agent["model"], "local/owner/model");
    assert_eq!(agent["persistence"]["sessionId"], "native-one");
    let id = created["payload"]["agentId"].as_str().unwrap();
    let before = d.storage().agents.get(id).unwrap();
    for request in invalid {
        let error = d.dispatch(request).await;
        assert_eq!(error["payload"]["code"], "INVALID_REQUEST");
        let after = d.storage().agents.get(id).unwrap();
        assert_eq!(after.extra, before.extra);
        assert_eq!(after.updated_at, before.updated_at);
    }
    assert_eq!(d.storage().agents.list_all().len(), 1);
    d.shutdown().await;
}

#[tokio::test]
async fn resume_uses_the_native_identity_and_archived_mutations_are_atomic() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let handle = json!({"provider":"claude","sessionId":"native-one"});
    let resumed=d.dispatch(json!({"type":"resume_agent_request","requestId":"create","handle":handle,"overrides":{"cwd":cwd.path(),"title":"first","model":"sample","thinkingOptionId":"low"}})).await;
    assert_eq!(resumed["payload"]["status"], "agent_resumed");
    let id = resumed["payload"]["agentId"].as_str().unwrap();
    let agent = &resumed["payload"]["agent"];
    assert_eq!(agent["persistence"]["sessionId"], "native-one");
    assert_eq!(agent["title"], "first");
    assert_eq!(agent["model"], "sample");
    assert_eq!(agent["thinkingOptionId"], "low");
    let archived = d
        .dispatch(json!({"type":"archive_agent_request","agentId":id,"requestId":"archive"}))
        .await;
    assert_eq!(archived["type"], "agent_archived");
    let prior = d.storage().agents.get(id).unwrap();
    let before = d.agent_snapshot(&prior).await.unwrap();
    assert_eq!(before["status"], "closed");
    let requests = [
        json!({"type":"update_agent_request","name":"new"}),
        json!({"type":"set_agent_model_request","modelId":null}),
        json!({"type":"set_agent_thinking_request","thinkingOptionId":null}),
        json!({"type":"set_agent_mode_request","modeId":"default"}),
    ];
    for mut request in requests.clone() {
        request["agentId"] = json!(id);
        request["requestId"] = json!("archived");
        let actual = d.dispatch(request.clone()).await;
        assert_eq!(
            actual,
            json!({"type":"rpc_error","payload":{"requestType":request["type"],"requestId":"archived","code":"CONFLICT","error":"Agent is archived"}})
        );
        assert_eq!(
            d.agent_snapshot(&d.storage().agents.get(id).unwrap())
                .await
                .unwrap(),
            before
        );
    }
    let sync = d
        .dispatch(
            json!({"type":"agent.queue.sync.request","requestId":"sync","args":{"agentId":id}}),
        )
        .await;
    assert_eq!(
        sync,
        json!({"type":"agent.queue.sync.response","payload":{"requestId":"sync","error":"Agent is archived or internal"}})
    );
    let again=d.dispatch(json!({"type":"resume_agent_request","requestId":"resume","handle":{"provider":"claude","sessionId":"external","nativeHandle":"native-one"},"overrides":{"title":null}})).await;
    assert_eq!(again["payload"]["agentId"], id);
    assert!(again["payload"]["agent"]["title"].is_null());
    assert_eq!(again["payload"]["agent"]["status"], "idle");
    for mut request in requests.into_iter().take(3) {
        request["agentId"] = json!(id);
        request["requestId"] = json!("active");
        let accepted = d.dispatch(request).await;
        assert_eq!(
            accepted["payload"],
            json!({"agentId":id,"requestId":"active","accepted":true,"error":null})
        );
    }
    d.shutdown().await;
    drop(d);
    let reopened = SessionDispatcher::open(home.path()).await.unwrap();
    assert_eq!(reopened.manager().list(false).await.len(), 1);
    let record = reopened.storage().agents.get(id).unwrap();
    assert_eq!(record.extra["title"], "new");
    assert!(!record.extra.contains_key("model"));
    assert!(!record.extra.contains_key("thinkingOptionId"));
    assert_eq!(
        reopened.persistence_handle(&record)["sessionId"],
        "native-one"
    );
    reopened.shutdown().await;
}

#[tokio::test]
async fn imported_pi_handle_rejects_duplicate_and_mismatched_archive_directory() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let import = |handle: &str, cwd: &Path| json!({"type":"import_agent_request","requestId":"import","providerId":"pi","providerHandleId":handle,"cwd":cwd});
    let created = d.dispatch(import("offline", cwd.path())).await;
    assert_eq!(created["payload"]["status"], "agent_resumed");
    let id = created["payload"]["agentId"].as_str().unwrap();
    assert_eq!(
        created["payload"]["agent"]["persistence"],
        json!({"provider":"pi","sessionId":"offline","nativeHandle":"offline"})
    );
    for handle in [id, "offline"] {
        let duplicate = d.dispatch(import(handle, cwd.path())).await;
        assert_eq!(
            duplicate["payload"],
            json!({"requestId":"import","status":"agent_create_failed","error":format!("Provider session is already imported: {handle}")})
        );
    }
    d.archive_agent(id).await.unwrap();
    let archived = d.manager.get(id).await.unwrap();
    let wrong = d.dispatch(import("offline", other.path())).await;
    assert_eq!(
        wrong["payload"],
        json!({"requestId":"import","status":"agent_create_failed","error":"Provider session cwd does not match import cwd: offline"})
    );
    assert_eq!(d.manager.get(id).await.unwrap(), archived);
    assert!(d.storage().agents.get(id).unwrap().archived_at.is_some());
    assert_eq!(
        d.dispatch(import("offline", cwd.path())).await["payload"]["agentId"],
        id
    );
    assert_eq!(d.manager.list(true).await.len(), 1);
    assert!(!d.manager.get(id).await.unwrap().archived);
    let persistence = d.persistence_handle(&d.storage().agents.get(id).unwrap());
    let resumed = d
        .dispatch(json!({
            "type":"resume_agent_request",
            "requestId":"resume-imported-pi",
            "handle":persistence,
        }))
        .await;
    assert_eq!(resumed["payload"]["agentId"], id);
    assert_eq!(d.manager.list(true).await.len(), 1);
    d.archive_agent(id).await.unwrap();
    d.shutdown().await;
    drop(d);
    let reopened = SessionDispatcher::open(home.path()).await.unwrap();
    let resumed = reopened
        .dispatch(json!({
            "type":"resume_agent_request",
            "requestId":"resume-imported-pi-after-restart",
            "handle":persistence,
        }))
        .await;
    assert_eq!(resumed["payload"]["agentId"], id);
    assert!(
        reopened
            .storage()
            .agents
            .get(id)
            .unwrap()
            .archived_at
            .is_none()
    );
    assert_eq!(reopened.manager.list(true).await.len(), 1);
    reopened.shutdown().await;
}
