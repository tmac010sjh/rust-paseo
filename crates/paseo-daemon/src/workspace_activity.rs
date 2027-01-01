//! Core workspace activity aggregation for discovery. Ownership is workspaceId,
//! never cwd; same-workspace descendants only contribute busy work.
use std::collections::{HashMap, HashSet};

use serde_json::{Value, json};

use crate::{discovery_page::timestamp, sharded::ShardedIndex};

/// Internal input for aggregation only. Resolving provider session files and
/// constructing mode menus, metadata and capabilities belongs to agent discovery.
pub(super) fn snapshot(
    record: &paseo_storage::AgentRecord,
    status: &str,
    pending: Vec<Value>,
) -> Value {
    let mut snapshot = json!({
        "id": record.id,
        "workspaceId": record.workspace_id,
        "updatedAt": record.updated_at,
        "archivedAt": record.archived_at,
        "status": status,
        "labels": {"paseo.parent-agent-id": record.labels.get("paseo.parent-agent-id")},
    });
    snapshot["pendingPermissions"] = Value::Array(pending);
    for key in [
        "lastUserMessageAt",
        "requiresAttention",
        "attentionReason",
        "attentionTimestamp",
        "backgroundWork",
        "waitingOn",
    ] {
        if let Some(value) = record.extra.get(key) {
            snapshot[key] = value.clone();
        }
    }
    snapshot
}

pub(crate) fn waiting_on(agent: &Value) -> u64 {
    agent["waitingOn"]
        .as_u64()
        .or_else(|| agent["backgroundWork"]["runningCount"].as_u64())
        .or_else(|| agent["backgroundWork"]["count"].as_u64())
        .unwrap_or(0)
}
pub(crate) fn priority(bucket: &str) -> u8 {
    match bucket {
        "needs_input" => 0,
        "failed" => 1,
        "running" => 2,
        "waiting" => 3,
        "attention" => 4,
        _ => 5,
    }
}
fn bucket(agent: &Value) -> &'static str {
    if agent["pendingPermissions"]
        .as_array()
        .is_some_and(|p| !p.is_empty())
        || agent["attentionReason"] == "permission"
    {
        "needs_input"
    } else if agent["requiresAttention"] == true && agent["attentionReason"] == "error" {
        "failed"
    } else if agent["status"] == "running" {
        "running"
    } else if waiting_on(agent) > 0 {
        "waiting"
    } else if agent["requiresAttention"] == true {
        "attention"
    } else {
        "done"
    }
}
pub(crate) fn root<'a>(agent: &'a Value, by_id: &HashMap<&str, &'a Value>) -> Option<&'a Value> {
    let mut current = agent;
    let mut seen = HashSet::from([agent["id"].as_str()?]);
    loop {
        let parent_id = current["labels"]["paseo.parent-agent-id"]
            .as_str()
            .map(crate::discovery_query::trim)
            .filter(|s| !s.is_empty());
        let Some(parent_id) = parent_id else {
            return Some(current);
        };
        if !seen.insert(parent_id) {
            return None;
        }
        let Some(parent) = by_id
            .get(parent_id)
            .filter(|p| p["workspaceId"] == current["workspaceId"])
        else {
            return Some(current);
        };
        current = parent;
    }
}

pub(crate) struct BucketHistory {
    bucket: &'static str,
    entered_at: String,
}
pub(crate) type History = ShardedIndex<String, BucketHistory>;

pub(crate) struct WorkspaceActivity {
    agents: HashMap<String, Vec<Value>>,
    buckets: HashMap<String, &'static str>,
    prompts: HashMap<String, String>,
    child_activity_at: HashMap<String, String>,
}
impl WorkspaceActivity {
    pub(crate) fn new(agents: Vec<Value>) -> Self {
        let mut prompts = HashMap::<String, String>::new();
        for agent in &agents {
            if agent["internal"] == true || agent["background"] == true {
                continue;
            }
            if let (Some(id), Some(at)) = (
                agent["workspaceId"].as_str(),
                agent["lastUserMessageAt"].as_str(),
            ) {
                let last = prompts.entry(id.to_owned()).or_default();
                if at > last.as_str() {
                    *last = at.to_owned();
                }
            }
        }
        let active: Vec<_> = agents
            .into_iter()
            .filter(|a| {
                a["internal"] != true && a["background"] != true && a["archivedAt"].is_null()
            })
            .collect();
        let by_id: HashMap<_, _> = active
            .iter()
            .filter_map(|a| Some((a["id"].as_str()?, a)))
            .collect();
        let mut buckets = HashMap::<String, &'static str>::new();
        for agent in &active {
            let Some(root) = root(agent, &by_id) else {
                continue;
            };
            let is_root = root["id"] == agent["id"];
            if !is_root && agent["status"] != "running" && waiting_on(agent) == 0 {
                continue;
            }
            let value = if is_root {
                bucket(agent)
            } else if agent["status"] == "running" {
                "running"
            } else {
                "waiting"
            };
            if let Some(id) = root["workspaceId"].as_str() {
                let winning = buckets.entry(id.to_owned()).or_insert("done");
                if priority(value) < priority(winning) {
                    *winning = value;
                }
            }
        }
        let mut agents = HashMap::<String, Vec<Value>>::new();
        for agent in active {
            if let Some(id) = agent["workspaceId"].as_str() {
                agents.entry(id.to_owned()).or_default().push(agent);
            }
        }
        Self {
            agents,
            buckets,
            prompts,
            child_activity_at: HashMap::new(),
        }
    }
    pub(crate) fn apply_children(&mut self, children: Vec<Value>) {
        let by_id: HashMap<_, _> = self
            .agents
            .values()
            .flatten()
            .filter_map(|agent| Some((agent["id"].as_str()?, agent)))
            .collect();
        for child in children {
            if child["status"] != "running" {
                continue;
            }
            let Some(parent) = child["parentAgentId"].as_str().and_then(|id| by_id.get(id)) else {
                continue;
            };
            let Some(root) = root(parent, &by_id) else {
                continue;
            };
            let Some(workspace) = root["workspaceId"].as_str() else {
                continue;
            };
            let winning = self.buckets.entry(workspace.into()).or_insert("done");
            if priority("running") < priority(winning) {
                *winning = "running";
            }
            if let Some(time) = child["updatedAt"].as_str() {
                let last = self.child_activity_at.entry(workspace.into()).or_default();
                if time > last.as_str() {
                    *last = time.into();
                }
            }
        }
    }
    pub(crate) fn recency(&self, ws: &Value) -> i64 {
        timestamp(&ws["createdAt"])
            .max(timestamp(&ws["updatedAt"]))
            .max(
                self.prompts
                    .get(ws["workspaceId"].as_str().unwrap_or(""))
                    .map_or(0, |s| timestamp(&json!(s))),
            )
    }
    pub(crate) async fn apply(
        &self,
        ws: &Value,
        descriptor: &mut Value,
        history: &History,
        now: &str,
    ) {
        let id = ws["workspaceId"]
            .as_str()
            .expect("stored workspace id")
            .to_owned();
        let winning = self.buckets.get(&id).copied().unwrap_or("done");
        let agents = self.agents.get(&id).map(Vec::as_slice).unwrap_or(&[]);
        let newest = agents
            .iter()
            .filter(|agent| bucket(agent) == winning)
            .filter_map(|agent| {
                agent["attentionTimestamp"]
                    .as_str()
                    .or_else(|| agent["updatedAt"].as_str())
            })
            .filter(|at| !at.is_empty())
            .max();
        let newest = newest
            .into_iter()
            .chain(
                self.child_activity_at
                    .get(&id)
                    .map(String::as_str)
                    .filter(|_| winning == "running"),
            )
            .max();
        let entered = history
            .write(&id, |entries| {
                let entry = entries.entry(id.clone()).or_insert_with(|| BucketHistory {
                    bucket: winning,
                    entered_at: if agents.is_empty() {
                        ws["createdAt"].as_str().unwrap_or(now)
                    } else {
                        newest.unwrap_or(now)
                    }
                    .to_owned(),
                });
                if entry.bucket != winning {
                    entry.bucket = winning;
                    entry.entered_at = now.to_owned();
                }
                entry.entered_at.clone()
            })
            .await;
        descriptor["status"] = json!(winning);
        descriptor["statusEnteredAt"] = json!(entered);
        descriptor["lastUserMessageAt"] = json!(self.prompts.get(&id));
        descriptor["activityAt"] = Value::Null;
        descriptor["waitingOn"] = json!(agents.iter().map(waiting_on).sum::<u64>());
        descriptor["heartbeatCount"] = json!(
            agents
                .iter()
                .map(|a| a["backgroundWork"]["heartbeatCount"].as_u64().unwrap_or(0))
                .sum::<u64>()
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn released_child_activity_40_vectors_match_without_changing_waiting_count() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/rp-3h-v021/child-events-oracle.json"
        ))
        .unwrap();
        let cases = fixture["activity"].as_array().unwrap();
        assert_eq!(cases.len(), 40);
        for case in cases {
            let mut aggregate = WorkspaceActivity::new(vec![case["agent"].clone()]);
            let before = aggregate
                .buckets
                .get("workspace")
                .copied()
                .unwrap_or("done");
            if case["live"] == true {
                aggregate.apply_children(vec![json!({"parentAgentId":case["agent"]["id"],"status":case["status"],"updatedAt":"2026-01-01T00:00:00.000Z"})]);
            }
            assert_eq!(
                json!(
                    aggregate
                        .buckets
                        .get("workspace")
                        .copied()
                        .unwrap_or("done")
                ),
                case["expected"]["status"],
                "{case}"
            );
            let mut descriptor = json!({});
            aggregate
                .apply(
                    &json!({"workspaceId":"workspace","createdAt":"2025-01-01T00:00:00.000Z"}),
                    &mut descriptor,
                    &History::new(4),
                    "2026-02-01T00:00:00.000Z",
                )
                .await;
            let expected_waiting = if case["mode"] == "waiting" { 2 } else { 0 };
            assert_eq!(descriptor["waitingOn"], expected_waiting, "{case}");
            if before == "done" && case["expected"]["status"] == "running" {
                assert_eq!(descriptor["statusEnteredAt"], "2026-01-01T00:00:00.000Z");
            }
        }
    }
    #[tokio::test]
    async fn activity_inputs_match_full_agent_discovery() {
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let dispatcher = crate::dispatch::SessionDispatcher::open(home.path())
            .await
            .unwrap();
        let workspace = dispatcher.dispatch(json!({"type":"workspace.create.request","requestId":"workspace","source":{"kind":"directory","path":cwd.path()}})).await;
        let ws = &workspace["payload"]["workspace"]["id"];
        let created = dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","workspaceId":ws,"config":{"provider":"pi","cwd":cwd.path()}})).await;
        let id = created["payload"]["agent"]["id"].as_str().unwrap();
        let mut record = (*dispatcher.storage().agents.get(id).unwrap()).clone();
        record
            .labels
            .insert("paseo.parent-agent-id".into(), "parent".into());
        record
            .metadata
            .insert("payload".into(), json!("large".repeat(8192)));
        for (key, value) in [
            ("lastUserMessageAt", json!("2026-03-02T00:00:00Z")),
            ("attentionTimestamp", json!("2026-03-01T00:00:00Z")),
            ("requiresAttention", json!(true)),
            ("attentionReason", json!("error")),
            ("backgroundWork", json!({"count":7, "heartbeatCount":8})),
            ("waitingOn", json!(3)),
        ] {
            record.extra.insert(key.into(), value);
        }
        for archived in [false, true] {
            record.archived_at = archived.then(|| "2026-03-03T00:00:00Z".into());
            let mut full = dispatcher.agent_snapshot(&record).await.unwrap();
            let pending = vec![json!({"id":"permission"})];
            full["pendingPermissions"] = json!(pending);
            let lean = snapshot(&record, full["status"].as_str().unwrap(), pending);
            for key in ["metadata", "persistence", "availableModes", "capabilities"] {
                assert!(lean.get(key).is_none());
            }
            assert_eq!(lean["labels"], full["labels"]);
            let mut descriptors = Vec::new();
            for input in [lean, full] {
                let activity = WorkspaceActivity::new(vec![input]);
                let mut descriptor = json!({});
                activity
                    .apply(
                        &json!({"workspaceId":ws}),
                        &mut descriptor,
                        &History::new(16),
                        "now",
                    )
                    .await;
                descriptors.push(descriptor);
            }
            assert_eq!(descriptors[0], descriptors[1]);
            assert_eq!(
                descriptors[0]["lastUserMessageAt"],
                record.extra["lastUserMessageAt"]
            );
            assert_eq!(
                descriptors[0]["status"],
                if archived { "done" } else { "needs_input" }
            );
        }
    }

    #[tokio::test]
    async fn waiting_status_is_mapped_only_after_paging_for_legacy_connections() {
        use crate::{
            dispatch::SessionDispatcher, session_context::SessionContext, transport::SessionOutput,
        };
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
        let workspace = dispatcher.dispatch(json!({"type":"workspace.create.request","requestId":"workspace","source":{"kind":"directory","path":cwd.path()}})).await;
        let created = dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","workspaceId":workspace["payload"]["workspace"]["id"],"config":{"provider":"claude","cwd":cwd.path()}})).await;
        let agent_id = created["payload"]["agent"]["id"].as_str().unwrap();
        let workspace_id = created["payload"]["agent"]["workspaceId"].as_str().unwrap();
        dispatcher
            .storage()
            .agents
            .update(agent_id, |agent| {
                agent.extra.insert("waitingOn".into(), json!(2));
                Ok(())
            })
            .await
            .unwrap();
        let request = json!({"type":"fetch_workspaces_request","requestId":"page","sort":[{"key":"status_priority","direction":"asc"}]});
        let modern = dispatcher.dispatch(request.clone()).await;
        assert_eq!(modern["payload"]["entries"][0]["status"], "waiting");
        assert_eq!(modern["payload"]["entries"][0]["waitingOn"], 2);
        for supports in [false, true] {
            let (output, _receiver) = SessionOutput::channel(8);
            let context = SessionContext::with_ownership(output, false, true);
            context.workspace_waiting_status.set(supports).unwrap();
            let response = dispatcher
                .dispatch_session(request.clone(), &context)
                .await
                .unwrap();
            assert_eq!(
                response["payload"]["entries"][0]["status"],
                if supports { "waiting" } else { "running" }
            );
            let mut page = modern["payload"]["pageInfo"].clone();
            if !supports {
                assert_eq!(
                    page.as_object_mut().unwrap().remove("totalCount"),
                    Some(json!(1))
                );
            }
            assert_eq!(response["payload"]["pageInfo"], page);
            let detail = dispatcher.dispatch_session(json!({"type":"fetch_workspace_request","requestId":"get","workspaceId":workspace_id}), &context).await.unwrap();
            assert_eq!(
                detail["payload"]["workspace"]["status"],
                if supports { "waiting" } else { "running" }
            );
            assert_eq!(
                detail["payload"]["workspace"]["statusEnteredAt"],
                modern["payload"]["entries"][0]["statusEnteredAt"]
            );
        }
        dispatcher.shutdown().await;
    }

    #[tokio::test]
    async fn released_node_workspace_aggregation_and_bucket_history_match() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/rp-3h-v021/workspace-activity-oracle.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let history = History::new(16);
            for step in case["steps"].as_array().unwrap() {
                let activity =
                    WorkspaceActivity::new(serde_json::from_value(step["agents"].clone()).unwrap());
                let mut descriptors = Vec::new();
                for ws in fixture["workspaces"].as_array().unwrap() {
                    let mut descriptor = json!({"id":ws["workspaceId"]});
                    activity
                        .apply(ws, &mut descriptor, &history, step["now"].as_str().unwrap())
                        .await;
                    descriptors.push(descriptor);
                }
                assert_eq!(json!(descriptors), step["descriptors"], "{case}");
            }
        }
    }
}
