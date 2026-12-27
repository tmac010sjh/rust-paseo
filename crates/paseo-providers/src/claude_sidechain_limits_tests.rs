use super::*;

fn frame(id: &str, blocks: Value) -> Value {
    json!({"type":"assistant","parent_tool_use_id":id,"message":{"content":blocks}})
}
fn reject(children: &mut Children, frame: &Value) {
    let before = serde_json::to_value(&*children).unwrap();
    assert!(
        matches!(children.observe(frame,usize::MAX),Err(ProviderError::Protocol(s)) if s=="Claude child sidechain state exceeds limit")
    );
    assert_eq!(serde_json::to_value(children).unwrap(), before);
}

#[test]
fn oversized_frame_or_overflow_does_not_poison_an_existing_chain() {
    let long = "x".repeat(ENTRIES + 1);
    let mut children = Children::default();
    let tool = |id: &str, name: &str| json!({"type":"tool_use","id":id,"name":name});
    reject(&mut children, &frame(&long, json!([])));
    reject(&mut children, &frame("c", json!([tool(&long, "Read")])));
    reject(&mut children, &frame("c", json!([tool("k", &long)])));
    reject(
        &mut children,
        &json!({"type":"assistant","message":{"content":[tool(&long,"Read")]}}),
    );
    reject(
        &mut children,
        &json!({"type":"assistant","parent_tool_use_id":"c","message":{"id":long,"content":[{"type":"text","text":"large id"}]}}),
    );
    let at_limit: Vec<_> = (0..ENTRIES).map(|n| tool(&n.to_string(), "Read")).collect();
    children
        .observe(&frame("c", json!(at_limit)), usize::MAX)
        .unwrap();
    let extra = frame("c", json!([tool("extra", "Read")]));
    reject(&mut children, &extra);
    let result = frame(
        "c",
        json!([{"type":"tool_result","tool_use_id":"0","content":"done"}]),
    );
    // Without a task announcement each update also refreshes the parent card.
    let check = |events: Vec<Value>, call: &str, status: &str| {
        assert_eq!(events.len(), 2);
        assert_eq!(events[0]["type"], "upsert");
        assert_eq!(events[0]["id"], "c");
        assert_eq!(events[1]["type"], "timeline");
        assert_eq!(events[1]["item"]["callId"], call);
        assert_eq!(events[1]["item"]["status"], status);
    };
    check(
        children.observe(&result, usize::MAX).unwrap(),
        "0",
        "completed",
    );
    assert!(children.observe(&result, usize::MAX).unwrap().is_empty());
    check(
        children.observe(&extra, usize::MAX).unwrap(),
        "extra",
        "running",
    );
    assert_eq!(children.chains["c"].running.len(), ENTRIES);
}

#[test]
fn child_indexes_have_independent_caps() {
    for field in ["aliases", "owners", "inputs", "chains", "completed"] {
        let mut children = Children::default();
        let chain = children.chains.entry("c".into()).or_default();
        for n in 0..=ENTRIES {
            let key = n.to_string();
            match field {
                "aliases" => {
                    children.aliases.insert(key, "x".into());
                }
                "owners" => {
                    children.owners.insert(key, "x".into());
                }
                "inputs" => {
                    children.inputs.insert(key, Value::Null);
                }
                "completed" => {
                    chain.completed.insert(key);
                }
                _ => {}
            }
        }
        if field == "chains" {
            for n in 0..ENTRIES {
                children.chains.insert(n.to_string(), Chain::default());
            }
        }
        reject(&mut children, &frame("c", json!([])));
    }
}

#[test]
fn streamed_candidates_keep_nonempty_inputs_and_ignore_incomplete_handbacks() {
    for input in [json!([1]), json!({"path":"x"})] {
        let frame = json!({"type":"stream_event","event":{"type":"content_block_start","index":3,"content_block":{"type":"tool_use","name":"Read","input":input}}});
        let calls = candidates(&frame);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "stream:Read:3");
        assert_eq!(calls[0].1.input, input);
    }
    assert!(candidates(&json!({"type":"tool_progress"})).is_empty());
    let mut children = Children::default();
    let ignored = frame(
        "c",
        json!([{"type":"tool_use","name":"SubagentHandback"},{"type":"tool_use","name":" "}]),
    );
    let events = children.observe(&ignored, 8192).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["type"], "upsert");
    assert!(children.chains["c"].running.is_empty());
    assert!(children.chains["c"].completed.is_empty());
}
