use crate::discovery_page::*;
use crate::discovery_query::{agent_match_class, workspace_record_match};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Value, json};

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/discovery-oracle.json"
    ))
    .unwrap()
}
fn decoded(token: &Value) -> Value {
    token
        .as_str()
        .map(|token| serde_json::from_slice(&URL_SAFE_NO_PAD.decode(token).unwrap()).unwrap())
        .unwrap_or(Value::Null)
}
fn expected_ids(case: &Value) -> Vec<&str> {
    case["pages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|page| page["ids"].as_array().unwrap())
        .map(|id| id.as_str().unwrap())
        .collect()
}
fn agents(fixture: &Value, case: &Value) -> Vec<Candidate> {
    // Upstream owns membership in these vectors; this test independently verifies
    // order, value cursors and page boundaries for that exact eligible set.
    let ids = expected_ids(case);
    fixture["agents"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|agent| ids.contains(&agent["id"].as_str().unwrap()))
        .map(|agent| {
            let project = &fixture["projects"][agent["workspaceId"].as_str().unwrap()];
            Candidate {
                entry: json!({"agent":agent,"project":project}),
                class: agent_match_class(
                    case["input"]["query"].as_str().unwrap_or(""),
                    agent,
                    project,
                    &Value::Null,
                ),
                recency: agent_recency(agent),
            }
        })
        .collect()
}
fn compare_pages(
    mut candidates: impl FnMut() -> Vec<Candidate>,
    case: &Value,
    mut request: Value,
    family: Family,
) {
    let mut previous = Value::Null;
    for expected in case["pages"].as_array().unwrap() {
        request["page"]["cursor"] = previous.clone();
        // The dispatcher omits null optional input, as do public clients.
        if previous.is_null() {
            request["page"]
                .as_object_mut()
                .unwrap()
                .shift_remove("cursor");
        }
        let (entries, info) = page(candidates(), &request, family).unwrap();
        let ids: Vec<_> = entries
            .iter()
            .map(|entry| match family {
                Family::Agent => entry["agent"]["id"].clone(),
                Family::Workspace => entry["id"].clone(),
            })
            .collect();
        assert_eq!(json!(ids), expected["ids"], "{case}");
        assert_eq!(info["hasMore"], expected["hasMore"], "{case}");
        assert_eq!(info["totalCount"], expected["totalCount"], "{case}");
        assert_eq!(info["prevCursor"], previous, "{case}");
        assert_eq!(
            decoded(&info["nextCursor"]),
            decoded(&expected["nextCursor"]),
            "{case}"
        );
        // Continue with the *Node* token: interoperability must not rely on our
        // serializer's property order or a live previous-page identity.
        previous = expected["nextCursor"].clone();
    }
}
#[test]
fn released_node_agent_default_query_attention_and_explicit_sort_pages_match() {
    let fixture = fixture();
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
        let mut request = json!({"filter":filter,"page":{"limit":input["limit"].as_u64().unwrap_or(if case.get("sort").is_some() {2} else {3})}});
        for (key, source) in [("order", input), ("sort", case)] {
            if let Some(value) = source.get(key) {
                request[key] = value.clone();
            }
        }
        compare_pages(|| agents(&fixture, case), case, request, Family::Agent);
    }
}
#[test]
fn released_node_workspace_discovery_and_explicit_sort_pages_match() {
    let fixture = fixture();
    for case in fixture["workspaceCases"].as_array().unwrap() {
        let candidates = || {
            let ids = expected_ids(case);
            fixture["workspaces"].as_array().unwrap().iter().filter(|ws| ids.contains(&ws["workspaceId"].as_str().unwrap())).map(|ws| {
                let project = fixture["workspaceProjects"].as_array().unwrap().iter().find(|project| project["projectId"] == ws["projectId"]).unwrap();
                let (_,class) = workspace_record_match(ws,project,&case["filter"]);
                let id = ws["workspaceId"].as_str().unwrap();
                Candidate { entry: json!({"id":id,"name":ws["displayName"],"projectId":ws["projectId"],"status":match id { "w-b" => "running", "w-d" => "attention", _ => "done" }}), class,
                    recency: timestamp(&ws["createdAt"]).max(timestamp(&ws["updatedAt"])).max(timestamp(&fixture["promptTimes"][id])) }
            }).collect()
        };
        let mut request = json!({"filter":case["filter"],"page":{"limit":2}});
        if let Some(sort) = case.get("sort") {
            request["sort"] = sort.clone();
        }
        compare_pages(candidates, case, request, Family::Workspace);
    }
}
#[test]
fn node_cursor_errors_and_deleted_row_continuation_match() {
    let fixture = fixture();
    for case in fixture["cursorErrors"].as_array().unwrap() {
        let request = json!({"filter":case["input"],"order":case["input"]["order"],"page":{"cursor":case["cursor"]}});
        let error = page(Vec::new(), &request, Family::Agent).unwrap_err();
        assert_eq!(error.code, "invalid_cursor");
        assert_eq!(error.message, case["error"].as_str().unwrap());
    }
    let case = &fixture["queryCases"][0];
    let cursor = &case["pages"][0]["nextCursor"];
    let gone = case["pages"][0]["ids"].as_array().unwrap().last().unwrap();
    let remaining = agents(&fixture, case)
        .into_iter()
        .filter(|candidate| candidate.entry["agent"]["id"] != *gone)
        .collect();
    let (entries, info) = page(
        remaining,
        &json!({"page":{"limit":3,"cursor":cursor}}),
        Family::Agent,
    )
    .unwrap();
    assert_eq!(
        json!(
            entries
                .iter()
                .map(|entry| entry["agent"]["id"].clone())
                .collect::<Vec<_>>()
        ),
        case["pages"][1]["ids"]
    );
    assert_eq!(
        info["totalCount"].as_u64().unwrap(),
        expected_ids(case).len() as u64 - 1
    );
    let changed_sort = json!({"sort":[{"key":"title","direction":"asc"}],"page":{"cursor":cursor}});
    let error = page(Vec::new(), &changed_sort, Family::Agent).unwrap_err();
    assert_eq!(
        error.message,
        "fetch_agents cursor does not match current sort"
    );
}
#[path = "discovery_limits_tests.rs"]
mod discovery_limits_tests;
