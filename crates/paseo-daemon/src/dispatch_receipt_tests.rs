use super::*;

#[tokio::test]
async fn core_config_and_read_requests_return_only_the_supported_public_fields() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let cwd = home.path();
    for (kind, args, response, expected) in [
        (
            "get_daemon_config_request",
            json!({}),
            "get_daemon_config_response",
            json!({"config":{
                "relay":{"enabled":false,"requireProtectedSecurity":true},
                "mcp":{"enabled":false,"injectIntoAgents":false},
                "tools":{"enabled":false,"groups":{
                    "orchestration":true,"schedules":true,"changeRequests":true,"browser":false
                }},
                "hostnames":[], "cors":{"allowedOrigins":[]}, "trustedProxies":["loopback"],
                "git":{"maxProcessesPerSecond":64,"maxProcessConcurrency":8},
                "app":{"baseUrl":"https://app.paseo.sh"}, "usage":{"enabled":true},
                "browserTools":{"enabled":false},"providers":{},"metadataGeneration":{"providers":[]},
                "autoArchiveAfterMerge":false,"enableTerminalAgentHooks":false,"appendSystemPrompt":"",
                "idleRuntimeCleanup":true,"resumeOnStartup":false,"resumePrompt":"Resume working.",
                "skills":{},"pluginsEnabled":false,"plugins":{},"envOverrides":{},
                "features":{
                    "dictation":{"enabled":true,"stt":{"provider":"local"}},
                    "voiceMode":{"enabled":false,"stt":{"provider":"local"},"tts":{"provider":"local"}}
                }
            }}),
        ),
        (
            "read_project_config_request",
            json!({"repoRoot":cwd}),
            "read_project_config_response",
            json!({"repoRoot":cwd,"ok":true,"config":null,"revision":null}),
        ),
        (
            "project_icon_request",
            json!({"cwd":cwd}),
            "project_icon_response",
            json!({"cwd":cwd,"icon":null,"error":null}),
        ),
        (
            "checkout_pr_status_request",
            json!({"cwd":cwd}),
            "checkout_pr_status_response",
            json!({"cwd":cwd,"status":null,"githubFeaturesEnabled":false,"forge":"github","error":null}),
        ),
        (
            "list_commands_request",
            json!({"agentId":"missing"}),
            "list_commands_response",
            json!({"agentId":"missing","commands":[],"error":null}),
        ),
        (
            "schedule/list",
            json!({}),
            "schedule/list/response",
            json!({"schedules":[],"error":null}),
        ),
    ] {
        let mut request = args;
        request["type"] = json!(kind);
        request["requestId"] = json!(kind);
        let mut payload = expected;
        payload["requestId"] = json!(kind);
        assert_eq!(
            d.dispatch(request).await,
            json!({"type":response,"payload":payload}),
            "{kind}"
        );
    }
    assert!(d.storage().agents.list_all().is_empty());
    assert!(d.storage().projects.list_active().is_empty());
    d.shutdown().await;
}

#[tokio::test]
async fn closing_items_replays_the_original_archive_without_a_second_state_change() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let create = d
        .dispatch(json!({"type":"agent.create.request","requestId":"new",
        "config":{"provider":"codex","cwd":cwd.path()}}))
        .await;
    let id = create["payload"]["agent"]["id"].as_str().unwrap();
    let before = d.manager.get(id).await.unwrap();
    assert_eq!(
        d.dispatch(json!({"type":"close_items_request","requestId":"empty"}))
            .await,
        json!({"type":"close_items_response","payload":{"requestId":"empty","agents":[],"terminals":[]}})
    );
    assert_eq!(
        d.dispatch(json!({"type":"close_items_request","requestId":"bad","agentIds":[id,42]}))
            .await,
        json!({"type":"rpc_error","payload":{"requestId":"bad","requestType":"close_items_request",
            "code":"INVALID_REQUEST","error":"Invalid session request"}})
    );
    assert_eq!(d.manager.get(id).await.unwrap(), before);
    assert!(d.storage().agents.get(id).unwrap().archived_at.is_none());
    let close = |rid: &str| json!({"type":"close_items_request","requestId":rid,"agentIds":[id],"terminalIds":["absent"]});
    let first = d.dispatch(close("one")).await;
    let archived = d.manager.get(id).await.unwrap();
    assert!(archived.archived);
    let timestamp = d
        .storage()
        .agents
        .get(id)
        .unwrap()
        .archived_at
        .clone()
        .unwrap();
    for (rid, response) in [("one", first), ("two", d.dispatch(close("two")).await)] {
        assert_eq!(
            response,
            json!({"type":"close_items_response","payload":{"requestId":rid,
            "agents":[{"agentId":id,"archivedAt":timestamp}],"terminals":[{"terminalId":"absent","success":false}]}})
        );
    }
    assert_eq!(d.manager.get(id).await.unwrap(), archived);
    d.shutdown().await;
    drop(d);
    let reopened = SessionDispatcher::open(home.path()).await.unwrap();
    assert!(reopened.manager.list(false).await.is_empty());
    assert_eq!(
        reopened
            .storage()
            .agents
            .get(id)
            .unwrap()
            .archived_at
            .as_deref(),
        Some(timestamp.as_str())
    );
    reopened.shutdown().await;
}

#[tokio::test]
async fn legacy_closed_record_recovers_its_native_handle_once_across_providers() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let create = d
        .dispatch(json!({"type":"agent.create.request","requestId":"new",
        "config":{"provider":"codex","cwd":cwd.path()}}))
        .await;
    let id = create["payload"]["agent"]["id"].as_str().unwrap();
    d.archive_agent(id).await.unwrap();
    d.storage()
        .agents
        .update(id, |r| {
            r.last_status = "closed".into();
            r.extra.remove("providerResume");
            Ok(())
        })
        .await
        .unwrap();
    let resume = |provider: &str, session: &str| {
        json!({"type":"resume_agent_request","requestId":"resume",
        "handle":{"provider":provider,"sessionId":session,"nativeHandle":"native"},
        "overrides":{"cwd":cwd.path(),"title":null}})
    };
    let other = d.dispatch(resume("pi", "native")).await;
    assert_eq!(other["payload"]["status"], "agent_resumed");
    assert_ne!(other["payload"]["agentId"], id);
    assert_eq!(d.storage().agents.get(id).unwrap().last_status, "closed");
    for session in [id, "native"] {
        let resumed = d.dispatch(resume("codex", session)).await;
        assert_eq!(resumed["payload"]["status"], "agent_resumed");
        assert_eq!(resumed["payload"]["requestId"], "resume");
        assert_eq!(resumed["payload"]["agentId"], id);
        assert_eq!(resumed["payload"]["agent"]["status"], "idle");
        assert_eq!(
            resumed["payload"]["agent"]["persistence"],
            json!({"provider":"codex","sessionId":"native","nativeHandle":"native"})
        );
    }
    assert_eq!(d.manager.list(false).await.len(), 2);
    d.shutdown().await;
    drop(d);
    let reopened = SessionDispatcher::open(home.path()).await.unwrap();
    let mut record = reopened.storage().agents.get(id).unwrap().as_ref().clone();
    assert_eq!(record.last_status, "idle");
    assert!(record.archived_at.is_none());
    assert_eq!(record.extra["providerResume"]["native_id"], "native");
    for invalid in [json!({}), json!({"native_id":""})] {
        record.extra.insert("providerResume".into(), invalid);
        record.extra.insert("importedHandleId".into(), json!(""));
        assert!(reopened.persistence_handle(&record).is_null());
    }
    reopened.shutdown().await;
}
