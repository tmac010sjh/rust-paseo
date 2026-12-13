//! Released Search/Fetch child card events and rejection recovery, compat PRD §66.
use paseo_providers::{ClaudeCodec, contract::*};
use serde_json::{Value, json};

fn ready(limit: usize) -> ClaudeCodec {
    let mut codec = ClaudeCodec::new();
    let mut spec = SessionSpec::new(
        ProviderKind::Claude,
        "/unlaunched-offline-peer",
        std::env::temp_dir(),
    );
    spec.max_frame_bytes = limit;
    let initial = codec.start(&spec).unwrap();
    let Action::WriteJson(init) = &initial[0] else {
        panic!("initialize")
    };
    codec.on_frame(json!({"type":"control_response","response":{"subtype":"success","request_id":init["request_id"]}})).unwrap();
    codec
        .on_command(Command::Send {
            turn_id: "turn".into(),
            text: "offline".into(),
        })
        .unwrap();
    codec
}
fn events(actions: Vec<Action>) -> Vec<Value> {
    actions
        .into_iter()
        .filter_map(|action| match action {
            Action::Emit(ProviderEvent::ProviderSubagent { turn_id, event }) => {
                assert_eq!(turn_id, "turn");
                Some(event)
            }
            Action::Emit(
                ProviderEvent::TextDelta { .. }
                | ProviderEvent::ThinkingDelta { .. }
                | ProviderEvent::ToolCall { .. }
                | ProviderEvent::ToolResult { .. },
            ) => panic!("child card leaked into parent"),
            _ => None,
        })
        .collect()
}
fn start() -> Value {
    json!({"type":"system","subtype":"task_started","task_id":"task","tool_use_id":"child","task_type":"local_agent","subagent_type":"Explore"})
}
fn result(output: Value) -> Value {
    json!({"type":"user","parent_tool_use_id":"child","message":{"content":[{"type":"tool_result","tool_use_id":"call","content":output}]}})
}
fn call(name: &str, input: Value) -> Value {
    json!({"type":"assistant","parent_tool_use_id":"child","message":{"id":"child-message","content":[{"type":"tool_use","id":"call","name":name,"input":input}]}})
}

#[test]
fn released_search_fetch_events_match_without_parent_content_or_network() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/child-search-oracle.json"
    ))
    .unwrap();
    assert_eq!(fixture["cases"].as_array().unwrap().len(), 169);
    let (mut steps, mut rejections) = (0, 0);
    for case in fixture["cases"].as_array().unwrap() {
        let mut codec = ready(4 * 1024 * 1024);
        for step in case["steps"].as_array().unwrap() {
            let actual = codec.on_frame(step["frame"].clone());
            if step["rejected"] == true {
                assert!(
                    matches!(actual, Err(ProviderError::Protocol(_))),
                    "{} / {}",
                    case["name"],
                    step["frame"]
                );
                rejections += 1;
            } else {
                assert_eq!(
                    json!(events(actual.unwrap())),
                    step["events"],
                    "{} / {}",
                    case["name"],
                    step["frame"]
                );
            }
            steps += 1;
        }
    }
    assert_eq!((steps, rejections), (872, 10));
}

#[test]
fn rejected_fetch_output_and_running_input_keep_same_id_retryable() {
    let mut codec = ready(4096);
    codec.on_frame(start()).unwrap();
    let input = json!({"url":"https://offline.invalid/input","prompt":"fixture"});
    let mut huge = input.clone();
    huge["extra"] = json!("x".repeat(4096));
    assert!(codec.on_frame(call("WebFetch", huge)).is_err());
    let output = json!({"url":"https://offline.invalid/output","bytes":12,"code":200,"codeText":"OK","result":"fixture result","durationMs":1.5});
    assert!(events(codec.on_frame(result(output.clone())).unwrap()).is_empty());
    let running = events(codec.on_frame(call("WebFetch", input)).unwrap());
    assert_eq!(running[0]["item"]["detail"]["type"], "fetch");
    let mut huge = output.clone();
    huge["result"] = json!("x".repeat(4096));
    assert!(codec.on_frame(result(huge)).is_err());
    let completed = events(codec.on_frame(result(output.clone())).unwrap());
    assert_eq!(completed[0]["item"]["status"], "completed");
    assert_eq!(
        completed[0]["item"]["detail"],
        json!({"type":"fetch","url":"https://offline.invalid/input","prompt":"fixture","bytes":12,"code":200,"codeText":"OK","result":"fixture result","durationMs":1.5})
    );
    assert!(events(codec.on_frame(result(output)).unwrap()).is_empty());
}

#[test]
fn rejected_web_search_output_does_not_consume_completion_or_dedup() {
    let mut codec = ready(4096);
    codec.on_frame(start()).unwrap();
    codec
        .on_frame(call("WebSearch", json!({"query":"fixture"})))
        .unwrap();
    let output = json!({"query":"output query","results":[{"tool_use_id":"fixture","content":[{"title":"Fixture","url":"https://offline.invalid/result"}]}],"durationSeconds":0.25});
    let mut missing = output.clone();
    missing["truncated"] = json!(false);
    assert!(codec.on_frame(result(missing)).is_err());
    let mut huge = output.clone();
    huge["results"][0]["content"][0]["title"] = json!("x".repeat(4096));
    assert!(codec.on_frame(result(huge)).is_err());
    let completed = events(codec.on_frame(result(output.clone())).unwrap());
    assert_eq!(completed[0]["item"]["status"], "completed");
    assert_eq!(
        completed[0]["item"]["detail"]["webResults"][0]["title"],
        "Fixture"
    );
    assert!(events(codec.on_frame(result(output)).unwrap()).is_empty());
    assert!(
        events(
            codec
                .on_frame(call("WebSearch", json!({"query":"ignored"})))
                .unwrap()
        )
        .is_empty()
    );
}

#[test]
fn rejected_mixed_result_batch_commits_neither_search_completion() {
    let mut codec = ready(8192);
    codec.on_frame(start()).unwrap();
    let mut calls = call("WebSearch", json!({"query":"fixture"}));
    let mut other = calls["message"]["content"][0].clone();
    other["id"] = json!("other");
    calls["message"]["content"]
        .as_array_mut()
        .unwrap()
        .push(other);
    codec.on_frame(calls).unwrap();
    let output = json!({"query":"output","results":["fixture annotation"],"durationSeconds":0});
    let mut batch = result(output.clone());
    let mut bad = batch["message"]["content"][0].clone();
    bad["tool_use_id"] = json!("other");
    bad["content"]["truncated"] = json!(false);
    batch["message"]["content"]
        .as_array_mut()
        .unwrap()
        .push(bad);
    assert!(codec.on_frame(batch.clone()).is_err());
    batch["message"]["content"][1]["content"] = output;
    let completed = events(codec.on_frame(batch.clone()).unwrap());
    assert_eq!(completed.len(), 2);
    assert_eq!(completed[0]["item"]["callId"], "call");
    assert_eq!(completed[1]["item"]["callId"], "other");
    assert!(completed.iter().all(|e| e["item"]["status"] == "completed"));
    assert!(events(codec.on_frame(batch).unwrap()).is_empty());
}
