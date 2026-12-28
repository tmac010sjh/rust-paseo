use super::*;
use crate::agent_attention::Mutation;

async fn titles(d: &SessionDispatcher, filter: Value, active: bool) -> Vec<String> {
    let mut request = json!({"type":"fetch_agents_request","requestId":"agents","filter":filter,
        "sort":[{"key":"title","direction":"asc"}]});
    if active {
        request["scope"] = json!("active");
    }
    let response = d.dispatch(request).await;
    assert_eq!(response["type"], "fetch_agents_response");
    let payload = &response["payload"];
    assert_eq!(payload["requestId"], "agents");
    let rows = payload["entries"].as_array().unwrap();
    assert_eq!(payload["pageInfo"]["totalCount"], rows.len());
    assert_eq!(payload["pageInfo"]["hasMore"], false);
    rows.iter()
        .map(|entry| entry["agent"]["title"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn directory_filters_are_applied_before_counts_and_hidden_agents_stay_hidden_after_restart() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let created = d
        .dispatch(
            json!({"type":"workspace.create.request","requestId":"workspace",
        "source":{"kind":"directory","path":cwd.path()}}),
        )
        .await;
    let ws = &created["payload"]["workspace"];
    let workspace = ws["id"].as_str().unwrap();
    let project = ws["projectId"].as_str().unwrap();
    let mut ids = BTreeMap::new();
    for title in ["root", "child", "hidden", "old", "background"] {
        let mut request = json!({"type":"agent.create.request","requestId":title,"workspaceId":workspace,
            "config":{"provider":"pi","cwd":cwd.path(),"title":title},"labels":{"name":title}});
        match title {
            "root" => request["config"]["thinkingOptionId"] = json!("high"),
            "child" => request["callerAgentId"] = json!(ids["root"]),
            "hidden" => request["internal"] = json!(true),
            "background" => request["background"] = json!(true),
            _ => (),
        }
        let response = d.dispatch(request).await;
        assert_eq!(response["type"], "agent.create.response");
        ids.insert(
            title,
            response["payload"]["agent"]["id"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
    }
    let archived = d
        .dispatch(
            json!({"type":"archive_agent_request","requestId":"archive","agentId":ids["old"]}),
        )
        .await;
    assert_eq!(archived["type"], "agent_archived");
    assert!(
        d.timeline
            .attention(&ids["root"], Mutation::MarkUnread)
            .await
            .unwrap()
    );
    for (filter, expected) in [
        (json!({"archivedOnly":true}), vec!["old"]),
        (
            json!({"includeArchived":true,"includeInternal":true,"includeBackground":true}),
            vec!["background", "child", "old", "root"],
        ),
        (json!({"excludeSubagents":true}), vec!["root"]),
        (
            json!({"workspaceId":format!(" {workspace} "),"cwd":cwd.path(),"projectKeys":[project]}),
            vec!["child", "root"],
        ),
        (json!({"labels":{"name":"child"}}), vec!["child"]),
        (json!({"statuses":["running"]}), vec![]),
        (
            json!({"statuses":["idle"],"requiresAttention":true}),
            vec!["root"],
        ),
        (json!({"requiresAttention":false}), vec!["child"]),
        (json!({"thinkingOptionId":" high "}), vec!["root"]),
        (json!({"thinkingOptionId":null}), vec!["child"]),
        (json!({"query":"no-such-title-04137"}), vec![]),
        (json!({"cwd":home.path()}), vec![]),
        (json!({"workspaceId":"foreign"}), vec![]),
        (json!({"projectKeys":[" ","foreign"]}), vec![]),
        (
            json!({"projectKeys":[" "],"statuses":[]}),
            vec!["child", "root"],
        ),
    ] {
        assert_eq!(
            titles(&d, filter.clone(), false).await,
            expected,
            "filter {filter}"
        );
    }
    let all = json!({"includeArchived":true,"includeInternal":true,"includeBackground":true});
    assert_eq!(
        titles(&d, all.clone(), true).await,
        ["background", "child", "root"]
    );
    d.shutdown().await;
    drop(d);
    let reopened = SessionDispatcher::open(home.path()).await.unwrap();
    assert_eq!(
        titles(&reopened, all, true).await,
        ["background", "child", "root"]
    );
    assert_eq!(
        titles(&reopened, json!({"requiresAttention":true}), false).await,
        ["root"]
    );
    reopened.shutdown().await;
}
