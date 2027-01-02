use super::*;
use crate::{session_context::SessionContext, transport::SessionOutput};

#[tokio::test]
async fn agent_history_sdk_empty_search_bad_cursor_and_retry_share_a_session() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let (out, mut rx) = SessionOutput::channel(4);
    let ctx = SessionContext::new(out, false);
    // The SDK switches from a normal page to history on the same connection.
    // Only the normal page has a count, and neither call opens a subscription.
    let agents = json!({"type":"fetch_agents_request","requestId":"agents-max",
        "order":"attention","filter":{"includeArchived":true},"page":{"limit":200}});
    assert_eq!(
        d.dispatch_session(agents, &ctx).await.unwrap(),
        json!({"type":"fetch_agents_response","payload":{"requestId":"agents-max",
            "entries":[],"pageInfo":{"nextCursor":null,"prevCursor":null,"hasMore":false,"totalCount":0}}})
    );

    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));

    let search = json!({"type":"fetch_agent_history_request","search":"笔记 二",
        "sort":[{"key":"created_at","direction":"desc"}],"page":{"limit":200}});
    let mut bad = search.clone();
    bad["page"]["cursor"] = json!("!");
    for (id, mut request) in [
        (
            "history-empty",
            json!({"type":"fetch_agent_history_request"}),
        ),
        ("history-search-max", search.clone()),
        ("history-bad-cursor", bad),
        ("history-retry", search),
    ] {
        request["requestId"] = json!(id);
        let response = d.dispatch_session(request, &ctx).await.unwrap();
        let expected = if id == "history-bad-cursor" {
            json!({"type":"rpc_error","payload":{"requestId":id,
                "requestType":"fetch_agent_history_request","code":"invalid_cursor",
                "error":"Invalid fetch_agents cursor"}})
        } else {
            json!({"type":"fetch_agent_history_response","payload":{"requestId":id,
                "entries":[],"pageInfo":{"nextCursor":null,"prevCursor":null,"hasMore":false}}})
        };
        assert_eq!(response, expected, "{id}");
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
    }
    assert_eq!(
        d.initial_state()["payload"]["features"]["agentHistorySearch"],
        true
    );
    ctx.shutdown();
    d.shutdown().await;
}

#[tokio::test]
async fn agent_history_search_includes_archived_titles_by_default() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let ws = d.ensure_workspace_for_cwd(cwd.path()).await.unwrap();
    let created = d
        .dispatch(json!({
            "type":"agent.create.request","requestId":"create","workspaceId":ws["id"],
            "config":{"provider":"pi","cwd":cwd.path(),"title":"第二份笔记"}
        }))
        .await;
    assert_eq!(created["type"], "agent.create.response");
    let id = created["payload"]["agent"]["id"].as_str().unwrap();
    d.archive_agent(id).await.unwrap();

    let mut request = json!({"type":"fetch_agent_history_request","requestId":"search",
        "search":"笔记 二","filter":{"workspaceId":ws["id"]}});
    let response = d.dispatch(request.clone()).await;
    assert_eq!(response["type"], "fetch_agent_history_response");
    assert_eq!(response["payload"]["entries"][0]["agent"]["id"], id);
    request["search"] = json!("笔记 三");
    assert_eq!(
        d.dispatch(request.clone()).await["payload"]["entries"],
        json!([])
    );
    request["search"] = json!("笔记 二");
    request["filter"]["includeArchived"] = json!(false);
    assert_eq!(d.dispatch(request).await["payload"]["entries"], json!([]));
    d.shutdown().await;
}

#[tokio::test]
async fn agent_history_search_ignores_workspace_names_when_scoped() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let ws = d.ensure_workspace_for_cwd(cwd.path()).await.unwrap();
    let renamed = d
        .dispatch(
            json!({"type":"workspace.title.set.request","requestId":"rename",
            "workspaceId":ws["id"],"title":"第二份笔记"}),
        )
        .await;
    assert_eq!(renamed["payload"]["accepted"], true);
    let created = d
        .dispatch(
            json!({"type":"agent.create.request","requestId":"create","workspaceId":ws["id"],
            "config":{"provider":"pi","cwd":cwd.path(),"title":"Draft"}}),
        )
        .await;
    assert_eq!(created["type"], "agent.create.response");

    let mut request = history_max_page_request("global");
    let response = d.dispatch(request.clone()).await;
    assert_eq!(response["type"], "fetch_agent_history_response");
    let payload = &response["payload"];
    assert_eq!(payload["entries"].as_array().unwrap().len(), 1);
    assert_eq!(
        payload["entries"][0]["agent"]["id"],
        created["payload"]["agent"]["id"].as_str().unwrap()
    );
    assert!(payload.get("subscriptionId").is_none());
    assert_eq!(
        payload["pageInfo"],
        json!({"nextCursor":null,"prevCursor":null,"hasMore":false})
    );

    request["requestId"] = json!("scoped");
    request["filter"] = json!({"workspaceId":ws["id"]});
    assert_eq!(d.dispatch(request).await["payload"]["entries"], json!([]));
    d.shutdown().await;
}

fn history_max_page_request(request_id: &str) -> Value {
    json!({"type":"fetch_agent_history_request","requestId":request_id,
        "search":"笔记 二","sort":[{"key":"created_at","direction":"desc"}],"page":{"limit":200}})
}

fn history_matches(count: usize) -> Vec<crate::discovery_page::Candidate> {
    (1..=count)
        .rev()
        .map(|n| {
            let created = if n == count {
                "2026-01-02T00:00:00Z"
            } else {
                "2026-01-01T00:00:00Z"
            };
            crate::discovery_page::Candidate {
                entry: json!({"agent":{"id":format!("note-{n:03}"),"createdAt":created}}),
                class: None,
                recency: 0,
            }
        })
        .collect()
}

#[test]
fn agent_history_max_page_has_no_next_cursor_when_all_matches_fit() {
    let request = history_max_page_request("first");
    for count in [199, 200] {
        let response =
            SessionDispatcher::directory_page(&request, history_matches(count), vec![]).unwrap();
        assert_eq!(response["type"], "fetch_agent_history_response");
        let payload = &response["payload"];
        assert_eq!(payload["requestId"], request["requestId"]);
        assert_eq!(payload["entries"].as_array().unwrap().len(), count);
        assert!(payload.get("subscriptionId").is_none());
        assert_eq!(
            payload["pageInfo"],
            json!({"nextCursor":null,"prevCursor":null,"hasMore":false}),
            "{count} matches"
        );
    }
}

#[test]
fn agent_history_max_page_resumes_between_equal_creation_times() {
    // One newer match pushes the last of 200 tied matches onto the next page.
    let mut request = history_max_page_request("first");
    let first = SessionDispatcher::directory_page(&request, history_matches(201), vec![]).unwrap();
    let payload = &first["payload"];
    let entries = payload["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 200);
    assert_eq!(entries[0]["agent"]["id"], "note-201");
    for (n, entry) in entries.iter().enumerate().skip(1) {
        assert_eq!(entry["agent"]["id"], format!("note-{n:03}"));
    }
    assert!(payload.get("subscriptionId").is_none());
    let cursor = payload["pageInfo"]["nextCursor"].as_str().unwrap();
    assert_eq!(
        payload["pageInfo"],
        json!({"nextCursor":cursor,"prevCursor":null,"hasMore":true})
    );

    request["requestId"] = json!("next");
    request["page"]["cursor"] = json!(cursor);
    let next = SessionDispatcher::directory_page(&request, history_matches(201), vec![]).unwrap();
    assert_eq!(
        next,
        json!({"type":"fetch_agent_history_response","payload":{"requestId":"next",
            "entries":[{"agent":{"id":"note-200","createdAt":"2026-01-01T00:00:00Z"}}],
            "pageInfo":{"nextCursor":null,"prevCursor":cursor,"hasMore":false}}})
    );

    // If the last match disappears, the same cursor must not replay the first page.
    let mut remaining = history_matches(201);
    remaining.retain(|row| row.entry["agent"]["id"] != "note-200");
    let empty = SessionDispatcher::directory_page(&request, remaining, vec![]).unwrap();
    assert_eq!(
        empty,
        json!({"type":"fetch_agent_history_response","payload":{"requestId":"next",
            "entries":[],"pageInfo":{"nextCursor":null,"prevCursor":cursor,"hasMore":false}}})
    );
}

#[test]
fn agent_history_max_page_resumes_after_the_cursor_agent_is_removed() {
    let request = history_max_page_request("first");
    let first = SessionDispatcher::directory_page(&request, history_matches(400), vec![]).unwrap();
    let cursor = first["payload"]["pageInfo"]["nextCursor"].as_str().unwrap();
    // The newer note-400 comes first, followed by note-001 through note-199.
    let anchor = &first["payload"]["entries"][199]["agent"]["id"];
    assert_eq!(anchor, "note-199");
    let mut remaining = history_matches(400);
    remaining.retain(|row| &row.entry["agent"]["id"] != anchor);

    let mut next = history_max_page_request("next");
    next["page"]["cursor"] = json!(cursor);
    let response = SessionDispatcher::directory_page(&next, remaining, vec![]).unwrap();
    assert_eq!(response["type"], "fetch_agent_history_response");
    let payload = &response["payload"];
    assert_eq!(payload["requestId"], "next");
    let entries = payload["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 200);
    for (n, entry) in (200..400).zip(entries) {
        assert_eq!(entry["agent"]["id"], format!("note-{n:03}"));
    }
    assert!(payload.get("subscriptionId").is_none());
    assert_eq!(
        payload["pageInfo"],
        json!({"nextCursor":null,"prevCursor":cursor,"hasMore":false})
    );
}

#[tokio::test]
async fn agent_history_search_cursor_checks_sort_and_recovers_on_the_same_session() {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let ws = d.ensure_workspace_for_cwd(cwd.path()).await.unwrap();
    for title in ["Beta Note", "Draft", "Alpha Note"] {
        let created = d
            .dispatch(json!({
                "type":"agent.create.request","requestId":title,"workspaceId":ws["id"],
                "config":{"provider":"pi","cwd":cwd.path(),"title":title}
            }))
            .await;
        assert_eq!(created["type"], "agent.create.response");
    }
    let (out, _rx) = SessionOutput::channel(4);
    let ctx = SessionContext::new(out, false);
    let mut request = json!({"type":"fetch_agent_history_request","requestId":"first",
        "search":" NoTe ","filter":{"workspaceId":ws["id"]},
        "sort":[{"key":"title","direction":"asc"}],"page":{"limit":1}});
    let first = d.dispatch_session(request.clone(), &ctx).await.unwrap();
    let payload = &first["payload"];
    assert_eq!(payload["entries"][0]["agent"]["title"], "Alpha Note");
    assert_eq!(payload["pageInfo"]["hasMore"], true);
    let next = payload["pageInfo"]["nextCursor"].as_str().unwrap();
    let mut cursor: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(next).unwrap()).unwrap();
    assert_eq!(cursor["values"]["title"], "alpha note");
    cursor["sort"][0]["extra"] = json!(true);
    let token = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&cursor).unwrap());
    request["page"]["cursor"] = json!(token);
    request["requestId"] = json!("changed");
    request["sort"][0]["direction"] = json!("desc");
    assert_eq!(
        d.dispatch_session(request.clone(), &ctx).await.unwrap(),
        json!({"type":"rpc_error","payload":{"requestId":"changed",
            "requestType":"fetch_agent_history_request","code":"invalid_cursor",
            "error":"fetch_agents cursor does not match current sort"}})
    );

    request["requestId"] = json!("retry");
    request["sort"][0]["direction"] = json!("asc");
    let last = d.dispatch_session(request, &ctx).await.unwrap();
    assert_eq!(last["type"], "fetch_agent_history_response");
    assert_eq!(last["payload"]["requestId"], "retry");
    assert_eq!(last["payload"]["entries"][0]["agent"]["title"], "Beta Note");
    assert_eq!(
        last["payload"]["pageInfo"],
        json!({"nextCursor":null,"prevCursor":token,"hasMore":false})
    );
    ctx.shutdown();
    d.shutdown().await;
}

#[tokio::test]
async fn live_catalog_validation_stops_at_disconnect_without_retaining_a_receiver() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let (out, mut rx) = SessionOutput::channel(4);
    let ctx = SessionContext::new(out, false);
    let before = ctx.stopping.receiver_count();
    let request = json!({"type":"list_provider_models_request","provider":"pi","cwd":"relative","requestId":"lookup"});
    let response = d.dispatch_session(request.clone(), &ctx).await.unwrap();
    assert_eq!(
        response,
        json!({"type":"rpc_error","payload":{"code":"INVALID_REQUEST","error":"Catalog cwd must be an absolute directory",
        "requestType":"list_provider_models_request","requestId":"lookup"}})
    );
    assert_eq!(ctx.stopping.receiver_count(), before);
    ctx.shutdown();
    let after = ctx.stopping.receiver_count();
    assert_eq!(d.dispatch_session(request, &ctx).await, None);
    assert_eq!(ctx.stopping.receiver_count(), after);
    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    d.shutdown().await;
}

#[tokio::test]
async fn importing_a_closed_native_session_validates_workspace_before_reusing_identity() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let ws = d.ensure_workspace_for_cwd(cwd.path()).await.unwrap();
    let import = |path: &Path, provider: &str| {
        json!({"type":"import_agent_request","requestId":"import",
        "providerId":provider,"providerHandleId":"external","cwd":path,"workspaceId":ws["id"]})
    };
    assert_eq!(
        d.dispatch(import(other.path(), "pi")).await,
        json!({"type":"status","payload":{"requestId":"import","status":"agent_create_failed",
            "error":"Import directory does not match workspace"}})
    );
    assert!(d.manager.list(true).await.is_empty());
    assert!(d.storage().agents.list_all().is_empty());
    let first = d.dispatch(import(cwd.path(), "claude")).await;
    let second = d.dispatch(import(cwd.path(), "pi")).await;
    let id = second["payload"]["agentId"].as_str().unwrap();
    assert_eq!(first["payload"]["status"], "agent_resumed");
    assert_ne!(first["payload"]["agentId"], id);
    d.archive_agent(id).await.unwrap();
    d.storage()
        .agents
        .update(id, |r| {
            r.last_status = "closed".into();
            Ok(())
        })
        .await
        .unwrap();
    let mut request = import(cwd.path(), "pi");
    request["labels"] = json!({"source":"restored"});
    let resumed = d.dispatch(request).await;
    assert_eq!(resumed["payload"]["status"], "agent_resumed");
    assert_eq!(resumed["payload"]["agentId"], id);
    assert_eq!(resumed["payload"]["agent"]["status"], "idle");
    let record = d.storage().agents.get(id).unwrap();
    assert_eq!(record.workspace_id.as_deref(), ws["id"].as_str());
    assert_eq!(record.labels["source"], "restored");
    assert_eq!(d.manager.list(false).await.len(), 2);
    d.shutdown().await;
}

#[tokio::test]
async fn active_directory_omits_orphans_and_reconciles_live_rows_after_restart() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let workspace = d.ensure_workspace_for_cwd(cwd.path()).await.unwrap();
    let created = d
        .dispatch(
            json!({"type":"agent.create.request","requestId":"agent","workspaceId":workspace["id"],
        "config":{"provider":"pi","cwd":cwd.path()}}),
        )
        .await;
    let id = created["payload"]["agent"]["id"].as_str().unwrap();
    let record = d.storage().agents.get(id).unwrap();
    let ws_id = record.workspace_id.as_deref().unwrap();
    let ws = d.storage().workspaces.get(ws_id).unwrap();
    let project_id = ws["projectId"].as_str().unwrap();
    let project = d.storage().projects.get(project_id).unwrap();
    let active = json!({"scope":"active"});
    assert_eq!(d.agent_rows(&active).await.unwrap().len(), 1);
    let mut hidden = ws.as_ref().clone();
    hidden["internal"] = json!(true);
    hidden["background"] = json!(true);
    d.storage().workspaces.upsert(hidden).await.unwrap();
    assert!(
        d.workspace_rows(&json!({"includeBackground":true}))
            .await
            .unwrap()
            .0
            .is_empty()
    );
    assert_eq!(
        d.workspace_rows(&json!({"includeBackground":true,"filter":{"includeInternal":true}}))
            .await
            .unwrap()
            .0
            .len(),
        1
    );
    assert!(d.agent_rows(&active).await.unwrap().is_empty());
    for query in [
        json!({"includeBackground":true}),
        json!({"filter":{"includeBackground":true}}),
    ] {
        assert_eq!(d.agent_rows(&query).await.unwrap().len(), 1);
    }
    let mut archived = ws.as_ref().clone();
    archived["archivedAt"] = json!(now());
    d.storage().workspaces.upsert(archived).await.unwrap();
    assert!(d.agent_rows(&active).await.unwrap().is_empty());
    d.storage()
        .workspaces
        .upsert(ws.as_ref().clone())
        .await
        .unwrap();
    let mut archived = project.as_ref().clone();
    archived["archivedAt"] = json!(now());
    d.storage().projects.upsert(archived).await.unwrap();
    assert!(d.agent_rows(&active).await.unwrap().is_empty());
    d.storage().projects.remove(project_id).await.unwrap();
    assert!(d.agent_rows(&active).await.unwrap().is_empty());
    d.storage()
        .projects
        .upsert(project.as_ref().clone())
        .await
        .unwrap();
    d.storage().workspaces.remove(ws_id).await.unwrap();
    assert!(d.agent_rows(&active).await.unwrap().is_empty());
    d.storage()
        .workspaces
        .upsert(ws.as_ref().clone())
        .await
        .unwrap();
    d.manager.remove(id).await;
    assert!(d.agent_rows(&active).await.unwrap().is_empty());
    assert_eq!(d.workspace_rows(&json!({})).await.unwrap().0.len(), 1);
    assert_eq!(d.storage().agents.get(id).unwrap(), record);
    d.shutdown().await;
    drop(d);
    let reopened = SessionDispatcher::open(home.path()).await.unwrap();
    let page = reopened
        .dispatch(json!({"type":"fetch_agents_request","scope":"active","requestId":"fresh"}))
        .await;
    assert_eq!(page["payload"]["pageInfo"]["totalCount"], 1);
    assert_eq!(page["payload"]["entries"][0]["agent"]["id"], id);
    reopened.shutdown().await;
}

#[tokio::test]
async fn removing_an_empty_project_leaves_unrelated_workspaces_and_agents_intact() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let empty = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let workspace = d.ensure_workspace_for_cwd(cwd.path()).await.unwrap();
    let created = d
        .dispatch(
            json!({"type":"agent.create.request","requestId":"agent","workspaceId":workspace["id"],"internal":true,
        "config":{"provider":"pi","cwd":cwd.path()}}),
        )
        .await;
    let id = created["payload"]["agent"]["id"].as_str().unwrap();
    let before = d.manager.get(id).await.unwrap();
    let ws = d.storage().workspaces.list_active();
    assert!(!ws.is_empty());
    assert_eq!(d.pending_permissions().await, json!({"permissions":[]}));
    let project = d
        .dispatch(json!({"type":"project.add.request","requestId":"add","cwd":empty.path()}))
        .await;
    let pid = project["payload"]["project"]["projectId"].as_str().unwrap();
    let remove = json!({"type":"project.remove.request","requestId":"remove","projectId":pid});
    let reply = d.dispatch(remove).await;
    assert_eq!(
        reply,
        json!({"type":"project.remove.response","payload":{"requestId":"remove","projectId":pid,
        "accepted":true,"removedWorkspaceIds":[],"error":null}})
    );
    assert!(d.storage().projects.get(pid).is_none());
    assert_eq!(d.manager.get(id).await.unwrap(), before);
    assert_eq!(d.storage().workspaces.list_active(), ws);
    d.shutdown().await;
}
