use paseo_daemon::dispatch::SessionDispatcher;
use paseo_protocol::DaemonSessionMessage;
use paseo_storage::{AgentRecord, Storage};
use serde_json::{Value, json};

async fn call(dispatcher: &SessionDispatcher, request: Value) -> Value {
    let response = dispatcher.dispatch(request).await;
    assert_ne!(response["type"], "rpc_error", "{response}");
    serde_json::from_value::<DaemonSessionMessage>(response.clone()).unwrap();
    response["payload"].clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workspace_lookup_archives_and_archived_agent_filters_survive_reopen() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    assert!(
        call(
            &dispatcher,
            json!({"type":"fetch_workspace_request","requestId":"missing","workspaceId":"missing"})
        )
        .await["workspace"]
            .is_null()
    );
    assert_eq!(
        call(
            &dispatcher,
            json!({"type":"fetch_workspace_request","requestId":"empty","workspaceId":"  "})
        )
        .await["error"],
        "workspaceId is required"
    );
    let workspace = call(&dispatcher, json!({"type":"workspace.create.request","requestId":"create","source":{"kind":"directory","path":cwd.path()},"title":"Archive Fixture"})).await["workspace"].clone();
    let fetched = call(
        &dispatcher,
        json!({"type":"fetch_workspace_request","requestId":"get","workspaceId":workspace["id"]}),
    )
    .await;
    assert_eq!(fetched["workspace"]["id"], workspace["id"]);
    for n in 1..=3 {
        call(
            &dispatcher,
            json!({"type":"agent.create.request","requestId":format!("create-{n}"),
            "agentId":format!("00000000-0000-4000-8000-{n:012}"),"workspaceId":workspace["id"],
            "config":{"provider":"pi","cwd":cwd.path(),"title":format!("needle-{n}")},
            "labels":if n==3 {json!({"paseo.parent-agent-id":"parent"})} else {json!({})}}),
        )
        .await;
    }
    call(&dispatcher, json!({"type":"archive_agent_request","requestId":"archive","agentId":"00000000-0000-4000-8000-000000000002"})).await;
    let archived = call(&dispatcher, json!({"type":"fetch_agents_request","requestId":"archived","filter":{"archivedOnly":true,"workspaceId":workspace["id"]}})).await;
    assert_eq!(archived["entries"].as_array().unwrap().len(), 1);
    assert_eq!(
        archived["entries"][0]["agent"]["id"],
        "00000000-0000-4000-8000-000000000002"
    );
    let page = call(&dispatcher, json!({"type":"fetch_agents_request","requestId":"page","filter":{"excludeSubagents":true,"includeArchived":true},"sort":[{"key":"archived_at","direction":"desc"}],"page":{"limit":1}})).await;
    assert_eq!(
        page["entries"][0]["agent"]["id"],
        "00000000-0000-4000-8000-000000000002"
    );
    assert_eq!(page["pageInfo"]["totalCount"], 2);
    let absent = call(&dispatcher, json!({"type":"fetch_agents_request","requestId":"absent","filter":{"workspaceId":"no-such-workspace","includeArchived":true}})).await;
    assert_eq!(absent["entries"], json!([]));
    call(&dispatcher, json!({"type":"archive_workspace_request","requestId":"archive-ws","workspaceId":workspace["id"]})).await;
    let archived = call(&dispatcher, json!({"type":"workspace.archive.list.request","requestId":"archives","limit":1,"query":"Archive Fixture"})).await;
    assert_eq!(archived["workspaces"][0]["workspaceId"], workspace["id"]);
    assert_eq!(archived["hasMore"], false);
    dispatcher.shutdown().await;
    let reopened = SessionDispatcher::open(home.path()).await.unwrap();
    let after = call(&reopened, json!({"type":"workspace.archive.list.request","requestId":"after","limit":1,"workspaceId":workspace["id"]})).await;
    assert_eq!(after["workspaces"], archived["workspaces"]);
    assert!(call(&reopened, json!({"type":"fetch_workspace_request","requestId":"gone","workspaceId":workspace["id"]})).await["workspace"].is_null());

    reopened.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_workspace_filters_match_released_node_and_keep_unimplemented_features_disabled() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/discovery-oracle.json"
    ))
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let date = "2026-01-01T00:00:00.000Z";
    dispatcher.storage().projects.upsert(json!({"projectId":"p-1","projectKey":"/tmp/fixture","rootPath":"/tmp/fixture","kind":"non_git","displayName":"Fixture project","customName":null,"createdAt":date,"updatedAt":date,"archivedAt":null})).await.unwrap();
    for case in fixture["workspaceFilters"].as_array().unwrap() {
        let input = &case["input"];
        dispatcher.storage().workspaces.upsert(json!({"workspaceId":"workspace-full-id","projectId":"p-1","cwd":"/tmp/fixture/one","kind":"directory","displayName":"Alpha","title":null,"branch":"feature/search","labels":["urgent"],"metadata":{"note":"metadata-value"},"createdAt":date,"updatedAt":date,"archivedAt":null,"background":input["background"]})).await.unwrap();
        let response = call(&dispatcher, json!({"type":"fetch_workspaces_request","requestId":"discovery","filter":input["filter"]})).await;
        let expected = usize::from(case["output"]["matched"] == true);
        assert_eq!(
            response["entries"].as_array().unwrap().len(),
            expected,
            "{case}: {response}"
        );
        assert_eq!(response["pageInfo"]["totalCount"], expected, "{case}");
        if expected == 1 {
            assert_eq!(response["entries"][0]["branch"], "feature/search");
            assert_eq!(
                response["entries"][0]["project"]["checkout"],
                json!({"cwd":"/tmp/fixture/one","isGit":false,"currentBranch":null,
                    "remoteUrl":null,"worktreeRoot":null,"isPaseoOwnedWorktree":false,"mainRepoRoot":null}),
                "{case}"
            );
        }
    }
    let features = dispatcher.initial_state();
    assert_ne!(features["payload"]["features"]["discoveryQuery"], true);
    assert_ne!(
        features["payload"]["features"]["timelineRewindOperations"],
        true
    );
    dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_workspace_ranking_activity_status_and_node_cursor_pages_match() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/discovery-oracle.json"
    ))
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    let storage = Storage::open(home.path()).await.unwrap();
    for project in fixture["workspaceProjects"].as_array().unwrap() {
        let mut project = project.clone();
        project["kind"] = json!("non_git");
        project["customName"] = Value::Null;
        storage.projects.upsert(project).await.unwrap();
    }
    for workspace in fixture["workspaces"].as_array().unwrap() {
        storage.workspaces.upsert(workspace.clone()).await.unwrap();
    }
    for (id, ws, attention) in [
        ("activity-a", "w-a", false),
        ("activity-b", "w-b", false),
        ("activity-d", "w-d", true),
    ] {
        let mut agent = json!({"id":id,"provider":"claude","cwd":"/tmp/fixture","workspaceId":ws,"lastStatus":"idle","createdAt":"2026-01-01T00:00:00.000Z","updatedAt":"2026-01-02T00:00:00.000Z","labels":{},"requiresAttention":attention});
        if let Some(time) = fixture["promptTimes"].get(ws) {
            agent["lastUserMessageAt"] = time.clone();
        }
        storage
            .agents
            .upsert(serde_json::from_value(agent).unwrap())
            .await
            .unwrap();
    }
    drop(storage);
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    dispatcher.manager().begin_run("activity-b").await.unwrap();
    for case in fixture["workspaceCases"].as_array().unwrap() {
        let mut previous = Value::Null;
        for expected in case["pages"].as_array().unwrap() {
            let mut request = json!({"type":"fetch_workspaces_request","requestId":"workspace-page","filter":case["filter"],"page":{"limit":2}});
            if let Some(sort) = case.get("sort") {
                request["sort"] = sort.clone();
            }
            if !previous.is_null() {
                request["page"]["cursor"] = previous.clone();
            }
            let response = call(&dispatcher, request).await;
            assert_eq!(
                json!(
                    response["entries"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|e| e["id"].clone())
                        .collect::<Vec<_>>()
                ),
                expected["ids"],
                "{case}: {response}"
            );
            assert_eq!(
                response["pageInfo"]["totalCount"], expected["totalCount"],
                "{case}"
            );
            assert_eq!(
                response["pageInfo"]["hasMore"], expected["hasMore"],
                "{case}"
            );
            assert_eq!(response["pageInfo"]["prevCursor"], previous, "{case}");
            previous = expected["nextCursor"].clone();
        }
    }
    for (workspace, status, prompt) in [
        ("w-a", "done", fixture["promptTimes"]["w-a"].clone()),
        ("w-b", "running", Value::Null),
        ("w-d", "attention", fixture["promptTimes"]["w-d"].clone()),
    ] {
        let response = call(
            &dispatcher,
            json!({"type":"fetch_workspace_request","requestId":"get","workspaceId":workspace}),
        )
        .await;
        assert_eq!(response["workspace"]["status"], status);
        assert_eq!(response["workspace"]["lastUserMessageAt"], prompt);
    }
    dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn released_agent_discovery_membership_sort_and_node_cursor_pages_survive_reopen() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/discovery-oracle.json"
    ))
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    let storage = Storage::open(home.path()).await.unwrap();
    let date = "2026-01-01T00:00:00.000Z";
    for (id, name, ws_id, cwd, branch) in [
        (
            "project-key",
            "Fixture project",
            "workspace-full-id",
            "/tmp/fixture/one",
            "feature/search",
        ),
        (
            "other-key",
            "Other",
            "other-workspace",
            "/tmp/fixture/other",
            "main",
        ),
    ] {
        storage.projects.upsert(json!({"projectId":id,"rootPath":cwd,"kind":"git","displayName":name,"createdAt":date,"updatedAt":date,"archivedAt":null})).await.unwrap();
        storage.workspaces.upsert(json!({"workspaceId":ws_id,"projectId":id,"cwd":cwd,"kind":"worktree","displayName":if ws_id == "workspace-full-id" {"Alpha"} else {"Other"},"title":null,"branch":branch,"createdAt":date,"updatedAt":date,"archivedAt":null})).await.unwrap();
    }
    for agent in fixture["agents"].as_array().unwrap() {
        let mut stored = agent.clone();
        stored["lastStatus"] = stored["status"].clone();
        stored.as_object_mut().unwrap().shift_remove("status");
        let record: AgentRecord = serde_json::from_value(stored).unwrap();
        storage.agents.upsert(record).await.unwrap();
    }
    drop(storage);
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    dispatcher.manager().begin_run("b").await.unwrap();
    for case in fixture["queryCases"]
        .as_array()
        .unwrap()
        .iter()
        .chain(fixture["agentSortCases"].as_array().unwrap())
    {
        let input = &case["input"];
        let mut filter = input.clone();
        for key in ["order", "limit"] {
            filter.as_object_mut().unwrap().shift_remove(key);
        }
        let mut cursor = Value::Null;
        for expected in case["pages"].as_array().unwrap() {
            let mut request = json!({"type":"fetch_agents_request","requestId":"discovery","filter":filter,"page":{"limit":input["limit"].as_u64().unwrap_or(if case.get("sort").is_some() {2} else {3})}});
            if !cursor.is_null() {
                request["page"]["cursor"] = cursor.clone();
            }
            if let Some(order) = input.get("order") {
                request["order"] = order.clone();
            }
            if let Some(sort) = case.get("sort") {
                request["sort"] = sort.clone();
            }
            let response = dispatcher.dispatch(request).await;
            assert_ne!(response["type"], "rpc_error", "{case}: {response}");
            serde_json::from_value::<DaemonSessionMessage>(response.clone()).unwrap();
            let response = response["payload"].clone();
            let ids: Vec<_> = response["entries"]
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| entry["agent"]["id"].clone())
                .collect();
            assert_eq!(json!(ids), expected["ids"], "{case}: {response}");
            assert_eq!(
                response["pageInfo"]["totalCount"], expected["totalCount"],
                "{case}"
            );
            assert_eq!(
                response["pageInfo"]["hasMore"], expected["hasMore"],
                "{case}"
            );
            cursor = expected["nextCursor"].clone();
        }
    }
    dispatcher
        .storage()
        .projects
        .update("project-key", |project| {
            project["projectKey"] = json!("durable-project-key");
            project["customName"] = json!("Custom project name");
            Ok(())
        })
        .await
        .unwrap();
    dispatcher
        .storage()
        .workspaces
        .update("workspace-full-id", |ws| {
            ws["title"] = json!("Renamed workspace");
            Ok(())
        })
        .await
        .unwrap();
    for filter in [
        json!({"projectKeys":["project-key"]}),
        json!({"query":"Custom project name"}),
        json!({"query":"Renamed workspace"}),
    ] {
        let result = call(
            &dispatcher,
            json!({"type":"fetch_agents_request","requestId":"placement","filter":filter}),
        )
        .await;
        assert!(
            !result["entries"].as_array().unwrap().is_empty(),
            "{filter}"
        );
        assert!(
            result["entries"]
                .as_array()
                .unwrap()
                .iter()
                .all(|entry| entry["agent"]["workspaceId"] == "workspace-full-id")
        );
    }
    let path_key = call(&dispatcher, json!({"type":"fetch_agents_request","requestId":"not-a-placement-key","filter":{"projectKeys":["durable-project-key"]}})).await;
    assert!(path_key["entries"].as_array().unwrap().is_empty());
    // Runtime model / explicit null thinking and background workspaces must
    // affect the public directory using the same persisted state after reopen.
    dispatcher
        .storage()
        .agents
        .update("h", |record| {
            record
                .extra
                .insert("thinkingOptionId".into(), json!("high"));
            record.extra.get_mut("runtimeInfo").unwrap()["thinkingOptionId"] = Value::Null;
            Ok(())
        })
        .await
        .unwrap();
    let thinking = call(&dispatcher,json!({"type":"fetch_agents_request","requestId":"thinking","filter":{"thinkingOptionId":"high"}})).await;
    assert!(thinking["entries"].as_array().unwrap().is_empty());
    dispatcher
        .storage()
        .workspaces
        .update("workspace-full-id", |ws| {
            ws["background"] = json!(true);
            Ok(())
        })
        .await
        .unwrap();
    let hidden = call(&dispatcher,json!({"type":"fetch_agents_request","requestId":"hidden","filter":{"workspaceId":"workspace-full-id","query":"Beta"}})).await;
    assert!(hidden["entries"].as_array().unwrap().is_empty());
    dispatcher.shutdown().await;
}

#[tokio::test]
async fn recovery_is_scoped_to_archived_id_and_rechecks_the_original_path() {
    let home = tempfile::tempdir().unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().join("first");
    std::fs::create_dir(&cwd).unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let create = |title: &str| json!({"type":"workspace.create.request","requestId":title,"title":title,"source":{"kind":"directory","path":cwd}});
    let first = call(&d, create("One")).await["workspace"].clone();
    let second = call(&d, create("Two")).await["workspace"].clone();
    assert_ne!(first["id"], second["id"]);
    let inspect = |id: &Value| json!({"type":"workspace.recovery.inspect.request","requestId":"inspect","workspaceId":id});
    let restore = json!({"type":"workspace.recovery.restore.request","requestId":"restore","workspaceId":first["id"]});
    let archive =
        json!({"type":"archive_workspace_request","requestId":"archive","workspaceId":first["id"]});
    assert_eq!(
        call(&d, inspect(&json!("missing"))).await["state"]["reason"],
        "workspace_not_found"
    );
    assert_eq!(call(&d, restore.clone()).await["accepted"], false);
    call(&d, archive.clone()).await;
    assert_eq!(
        call(&d, inspect(&first["id"])).await["state"]["action"],
        "unarchive"
    );
    assert_eq!(
        call(&d, inspect(&second["id"])).await["state"]["reason"],
        "workspace_not_archived"
    );
    assert_eq!(call(&d, restore.clone()).await["accepted"], true);
    assert_eq!(call(&d, restore.clone()).await["accepted"], false);
    call(&d, archive).await;
    std::fs::rename(&cwd, tmp.path().join("moved")).unwrap();
    assert_eq!(call(&d, restore.clone()).await["accepted"], false);
    std::os::unix::fs::symlink(tmp.path().join("moved"), &cwd).unwrap();
    assert_eq!(call(&d, restore).await["accepted"], false);
    assert_eq!(d.storage().workspaces.list_active().len(), 1);
    assert_eq!(
        d.storage().workspaces.list_active()[0]["workspaceId"],
        second["id"]
    );
    d.shutdown().await;
}
