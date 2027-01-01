use super::*;

fn token(cursor: &Value) -> String {
    URL_SAFE_NO_PAD.encode(serde_json::to_vec(cursor).unwrap())
}

#[test]
fn malformed_cursors_fail_before_paging_and_cannot_be_reused_for_another_query() {
    let cases = [
        (
            Family::Agent,
            json!({}),
            json!({"id":"a","values":{"updated_at":5},"sort":[{"key":"updated_at","direction":"desc"}]}),
        ),
        (
            Family::Agent,
            json!({"filter":{"query":"hello"}}),
            json!({"id":"a","mode":"agent_query","query":"hello","recencyMs":5,"matchClassRank":1}),
        ),
        (
            Family::Agent,
            json!({"order":"attention"}),
            json!({"id":"a","mode":"agent_attention","requiresAttention":true,"statusRank":1,"recencyMs":5}),
        ),
        (
            Family::Workspace,
            json!({}),
            json!({"id":"a","mode":"workspace_discovery","hasQuery":false,"recencyMs":5,"matchClassRank":null}),
        ),
    ];
    for (family, mut request, valid) in cases {
        let expected = match family {
            Family::Agent => "Invalid fetch_agents cursor",
            Family::Workspace => "Invalid fetch_workspaces cursor",
        };
        let mut variants = Vec::new();
        for key in valid.as_object().unwrap().keys() {
            let mut missing = valid.clone();
            missing.as_object_mut().unwrap().remove(key);
            variants.push(missing);
        }
        if valid.get("sort").is_some() {
            for (key, value) in [("key", "activity_at"), ("direction", "sideways")] {
                let mut bad = valid.clone();
                bad["sort"][0][key] = json!(value);
                variants.push(bad);
            }
        }
        for cursor in variants {
            request["page"]["cursor"] = json!(token(&cursor));
            let err = page(vec![], &request, family).unwrap_err();
            assert_eq!(
                (err.code, err.message.as_ref()),
                ("invalid_cursor", expected)
            );
        }
        request["page"]["cursor"] = json!(token(&valid));
        let (rows, meta) = page(vec![], &request, family).unwrap();
        assert!(rows.is_empty());
        assert_eq!(
            meta,
            json!({"totalCount":0,"hasMore":false,"prevCursor":token(&valid),"nextCursor":null})
        );
        let message = match valid["mode"].as_str() {
            Some("agent_attention") => continue,
            Some("workspace_discovery") => {
                request["filter"]["query"] = json!("x");
                "fetch_workspaces cursor does not match current sort"
            }
            Some("agent_query") => {
                request["filter"]["query"] = json!("x");
                "fetch_agents cursor does not match current query"
            }
            _ => {
                request["sort"] = json!([{"key":"title","direction":"asc"}]);
                "fetch_agents cursor does not match current sort"
            }
        };
        let err = page(vec![], &request, family).unwrap_err();
        assert_eq!(
            (err.code, err.message.as_ref()),
            ("invalid_cursor", message)
        );
    }
}

#[test]
fn agent_history_with_a_query_pages_by_updated_at_even_when_match_ranks_differ() {
    let mut request = json!({"type":"fetch_agent_history_request",
        "filter":{"query":"note"},"page":{"limit":1}});
    let candidates = || {
        [
            ("note", "1970-01-01T00:00:01Z", MatchClass::Word),
            ("keynote", "1970-01-01T00:00:02Z", MatchClass::InsideWord),
        ]
        .map(|(id, updated_at, class)| Candidate {
            entry: json!({"agent":{"id":id,"updatedAt":updated_at}}),
            class: Some(class),
            recency: 0,
        })
    };
    let (first, info) = page(candidates().into(), &request, Family::Agent).unwrap();
    assert_eq!(first[0]["agent"]["id"], "keynote");
    let cursor = info["nextCursor"].as_str().unwrap();
    let decoded: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(cursor).unwrap()).unwrap();
    assert_eq!(
        decoded,
        json!({"id":"keynote","sort":[{"key":"updated_at","direction":"desc"}],
            "values":{"updated_at":2000}})
    );
    request["page"]["cursor"] = json!(cursor);
    let (second, last) = page(candidates().into(), &request, Family::Agent).unwrap();
    assert_eq!(second[0]["agent"]["id"], "note");
    assert_eq!(
        last,
        json!({"nextCursor":null,"prevCursor":cursor,"hasMore":false})
    );
}

#[test]
fn agent_history_cursor_requires_all_sort_keys_in_order_even_on_an_empty_page() {
    let title = json!({"key":"title","direction":"asc"});
    let created = json!({"key":"created_at","direction":"desc"});
    let cursor = token(&json!({"id":"a","sort":[title,created],
        "values":{"title":"note","created_at":2000}}));
    let mut request = json!({"type":"fetch_agent_history_request",
        "search":"note","page":{"cursor":cursor,"limit":200}});
    for sort in [json!([title]), json!([created, title])] {
        request["sort"] = sort;
        let err = page(vec![], &request, Family::Agent).unwrap_err();
        assert_eq!(err.code, "invalid_cursor");
        assert_eq!(
            err.message,
            "fetch_agents cursor does not match current sort"
        );
    }
    request["sort"] = json!([title, created]);
    let (rows, info) = page(vec![], &request, Family::Agent).unwrap();
    assert!(rows.is_empty());
    assert_eq!(
        info,
        json!({"nextCursor":null,"prevCursor":cursor,"hasMore":false})
    );
}

#[test]
fn agent_priority_keeps_pending_requests_first_and_the_next_page_survives_deletion() {
    let mut request =
        json!({"sort":[{"key":"status_priority","direction":"asc"}],"page":{"limit":3}});
    let candidates = || {
        [
            json!({"id":"idle","status":"idle"}),
            json!({"id":"waiting","waitingOn":1}),
            json!({"id":"init","status":"initializing"}),
            json!({"id":"permission","attentionReason":"permission"}),
            json!({"id":"error","requiresAttention":true,"attentionReason":"error"}),
            json!({"id":"ask","pendingPermissions":[{}]}),
        ]
        .map(|agent| Candidate {
            entry: json!({"agent":agent}),
            recency: 0,
            class: None,
        })
    };
    let (first, meta) = page(candidates().into(), &request, Family::Agent).unwrap();
    let ids = |rows: Vec<Value>| {
        rows.into_iter()
            .map(|r| r["agent"]["id"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(first), ["ask", "permission", "error"]);
    assert_eq!(meta["totalCount"], 6);
    assert_eq!(meta["hasMore"], true);
    request["page"]["cursor"] = meta["nextCursor"].clone();
    let rest = candidates()
        .into_iter()
        .filter(|row| row.entry["agent"]["id"] != "error")
        .collect();
    let (second, last) = page(rest, &request, Family::Agent).unwrap();
    assert_eq!(ids(second), ["waiting", "init", "idle"]);
    assert_eq!(last["totalCount"], 5);
    assert_eq!(last["nextCursor"], Value::Null);
    assert_eq!(last["prevCursor"], meta["nextCursor"]);
}

#[test]
fn workspace_activity_orders_missing_timestamps_in_both_directions() {
    for (direction, times, expected) in [("asc", [7, 0], ["0", "7"]), ("desc", [0, 7], ["7", "0"])]
    {
        let request = json!({"sort":[{"key":"activity_at","direction":direction}]});
        let candidates = times.map(|recency| Candidate {
            entry: json!({"id":recency.to_string()}),
            recency,
            class: None,
        });
        let (rows, meta) = page(candidates.into(), &request, Family::Workspace).unwrap();
        assert_eq!(rows, expected.map(|id| json!({"id":id})));
        assert_eq!(meta["hasMore"], false);
    }
}
