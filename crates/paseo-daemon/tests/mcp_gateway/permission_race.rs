//! Race real provider acknowledgments, not just the MCP response envelopes.
use super::*;

async fn wait_for_both(client: &mut Client) -> Vec<Value> {
    timeout(Duration::from_secs(10), async {
        loop {
            let list = client.ok("list_pending_permissions", json!({})).await;
            let pending = list["permissions"].as_array().unwrap();
            if pending.len() == 2 {
                return pending.clone();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("both offline processes should request permission")
}

async fn completed_activity(client: &mut Client, agent: &Value) -> String {
    let args = json!({"agentId":agent});
    timeout(Duration::from_secs(10), async {
        loop {
            if client.ok("get_agent_status", args.clone()).await["status"] == "idle" {
                let activity = client.ok("get_agent_activity", args.clone()).await;
                let text = activity["content"].as_str().unwrap();
                if text.contains("perm-allow:") || text.contains("perm-deny:") {
                    return text.to_owned();
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("permission result missing from the agent timeline")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn competing_decisions_are_delivered_once_and_scoped_to_the_agent() {
    let f = Fixture::start().await;
    let (mut a, mut b) = tokio::join!(f.connect(), f.connect());
    let args =
        json!({"provider":"claude","workspaceId":f.workspace,"initialPrompt":"perm-request"});
    let (left, right) = tokio::join!(
        a.ok("create_agent", args.clone()),
        b.ok("create_agent", args)
    );
    let (first, second) = (&left["agentId"], &right["agentId"]);
    assert_ne!(first, second);
    let pending = wait_for_both(&mut a).await;
    // Each subprocess starts numbering requests at 1. Both TCP connections
    // also reuse JSON-RPC ID 1, independent of the permission request ID.
    let request_id = pending[0]["request"]["id"].as_str().unwrap();
    assert_eq!(pending[1]["request"]["id"], request_id);
    assert!(pending.iter().any(|p| p["agentId"] == *first));
    assert!(pending.iter().any(|p| p["agentId"] == *second));
    let decide = |id: &Value, response: Value| json!({"agentId":id,"requestId":request_id,"response":response});
    let allow = decide(
        first,
        json!({"behavior":"allow","updatedInput":{"command":"first"}}),
    );
    let deny = decide(first, json!({"behavior":"deny","message":"declined"}));
    let (yes, no) = tokio::join!(
        a.call("respond_to_permission", allow),
        b.call("respond_to_permission", deny)
    );
    let (winner, loser, expected, rejected) = if yes["result"]["isError"] == false {
        (yes, no, "perm-allow:first", "perm-deny:declined")
    } else {
        (no, yes, "perm-deny:declined", "perm-allow:first")
    };
    assert_eq!(
        winner["result"]["structuredContent"],
        json!({"success":true})
    );
    assert_eq!(loser["result"]["isError"], true);
    assert!(matches!(
        loser["result"]["structuredContent"]["error"]["code"].as_str(),
        Some("NOT_FOUND" | "CONFLICT")
    ));

    let remaining = b.ok("list_pending_permissions", json!({})).await;
    assert_eq!(remaining["permissions"].as_array().unwrap().len(), 1);
    assert_eq!(remaining["permissions"][0]["agentId"], *second);
    let other = decide(
        second,
        json!({"behavior":"allow","updatedInput":{"command":"second"}}),
    );
    b.ok("respond_to_permission", other).await;
    let (one, two) = tokio::join!(
        completed_activity(&mut a, first),
        completed_activity(&mut b, second)
    );
    assert!(
        one.contains(expected) && !one.contains(rejected) && !one.contains("perm-allow:second")
    );
    assert!(
        two.contains("perm-allow:second") && !two.contains(expected) && !two.contains(rejected)
    );

    let log = tokio::fs::read_to_string(f._home.path().join("peer.jsonl"))
        .await
        .unwrap();
    let decisions: Vec<_> = log
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|event| event["kind"] == "permission_reply")
        .collect();
    assert_eq!(decisions.len(), 2);
    assert!(decisions.iter().any(|event| event["text"] == expected));
    assert!(
        decisions
            .iter()
            .any(|event| event["text"] == "perm-allow:second")
    );
    f.stop().await;
}
