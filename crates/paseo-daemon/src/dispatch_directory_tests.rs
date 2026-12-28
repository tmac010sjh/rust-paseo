use super::*;
use crate::{session_context::SessionContext, transport::SessionOutput};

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
