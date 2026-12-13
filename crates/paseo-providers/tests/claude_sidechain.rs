//! Released pure child-track vectors plus transactional budget checks, compat PRD §64.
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
fn child_events(actions: Vec<Action>, child_frame: bool) -> Vec<Value> {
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
            ) if child_frame => panic!("child leaked to parent"),
            _ => None,
        })
        .collect()
}
fn start(tool: &str) -> Value {
    json!({"type":"system","subtype":"task_started","task_id":"task","tool_use_id":tool,"task_type":"local_agent","subagent_type":"Explore"})
}
fn assistant(content: Value) -> Value {
    json!({"type":"assistant","parent_tool_use_id":"child","message":{"id":"child-message","content":content}})
}
fn tool(id: &str, input: Value) -> Value {
    json!({"type":"tool_use","id":id,"name":"Read","input":input})
}
fn result(id: &str) -> Value {
    json!({"type":"user","parent_tool_use_id":"child","message":{"content":[{"type":"tool_result","tool_use_id":id,"content":"offline"}]}})
}

#[test]
fn released_sidechain_child_track_matches_and_never_becomes_parent_content() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/child-sidechain-oracle.json"
    ))
    .unwrap();
    assert_eq!(fixture["cases"].as_array().unwrap().len(), 58);
    let mut count = 0;
    for case in fixture["cases"].as_array().unwrap() {
        let mut codec = ready(4 * 1024 * 1024);
        for step in case["steps"].as_array().unwrap() {
            let frame = &step["frame"];
            let actual = child_events(
                codec.on_frame(frame.clone()).unwrap(),
                frame["parent_tool_use_id"].is_string(),
            );
            assert_eq!(
                json!(actual),
                step["events"],
                "{} / {}",
                case["name"],
                frame
            );
            count += 1;
        }
    }
    assert_eq!(count, 194);
}
#[test]
fn child_write_preserves_detail_through_completion() {
    let mut codec = ready(4096);
    codec.on_frame(start("child")).unwrap();
    let frame = assistant(json!([{"type":"tool_use","id":"write-1","name":"Write",
        "input":{"file_path":"/offline/new.txt","content":"hello\n"}}]));
    let mut completed = result("write-1");
    completed["message"]["content"][0]["content"] = json!("File created successfully");
    for (frame, status) in [(frame, "running"), (completed, "completed")] {
        let events = child_events(codec.on_frame(frame).unwrap(), true);
        assert_eq!(
            events,
            vec![json!({"type":"timeline","id":"child","item":{
                "type":"tool_call","callId":"write-1","name":"Write",
                "detail":{"type":"write","filePath":"/offline/new.txt","content":"hello\n"},
                "status":status,"error":null
            }})]
        );
    }
}
#[test]
fn child_edit_diff_split_and_oversize_rejection_keep_lifecycle_retryable() {
    let mut codec = ready(128 * 1024);
    codec.on_frame(start("child")).unwrap();
    let edit = |id: &str, patch: String| {
        assistant(json!([{
            "type":"tool_use","id":id,"name":"Edit",
            "input":{"file_path":"/offline/edit.txt","old_string":"old","new_string":"new","patch":patch}
        }]))
    };
    let split = format!("{}😀", "x".repeat(11999));
    assert!(codec.on_frame(edit("edit", split.clone())).is_err());
    assert!(child_events(codec.on_frame(result("edit")).unwrap(), true).is_empty());
    let events = child_events(
        codec.on_frame(edit("edit", "@@ valid".into())).unwrap(),
        true,
    );
    assert_eq!(events[0]["item"]["detail"]["unifiedDiff"], "@@ valid");
    let mut completion = result("edit");
    completion["message"]["content"][0]["content"] = json!({"patch":split});
    assert!(codec.on_frame(completion.clone()).is_err());
    completion["message"]["content"][0]["content"] = json!({"patch":"@@ result"});
    let events = child_events(codec.on_frame(completion).unwrap(), true);
    assert_eq!(events[0]["item"]["detail"]["unifiedDiff"], "@@ valid");
    assert_eq!(events[0]["item"]["status"], "completed");

    let mut small = ready(4096);
    small.on_frame(start("child")).unwrap();
    assert!(small.on_frame(edit("retry", "x".repeat(4096))).is_err());
    let events = child_events(
        small.on_frame(edit("retry", "@@ small".into())).unwrap(),
        true,
    );
    assert_eq!(events[0]["item"]["detail"]["unifiedDiff"], "@@ small");
}
#[test]
fn rejected_parent_input_cache_does_not_consume_parent_tool_identity() {
    let mut codec = ready(2048);
    let frame = |extra: String| json!({"type":"assistant","message":{"id":"parent","content":[{"type":"tool_use","id":"child","name":"Task","input":{"name":"Named","extra":extra}}]}});
    assert!(codec.on_frame(frame("x".repeat(2048))).is_err());
    let actions = codec.on_frame(frame(String::new())).unwrap();
    assert!(actions.iter().any(
        |a| matches!(a, Action::Emit(ProviderEvent::ToolCall {tool_id,..}) if tool_id=="child")
    ));
    let events = child_events(codec.on_frame(start("child")).unwrap(), false);
    assert_eq!(events[0]["title"], "Named");
}
#[test]
fn rejected_unicode_summary_and_message_identity_remain_retryable() {
    let mut codec = ready(4 * 1024 * 1024);
    let input_frame = |name: String| json!({"type":"assistant","message":{"id":"parent","content":[{"type":"tool_use","id":"child","name":"Task","input":{"name":name}}]}});
    codec
        .on_frame(input_frame(format!("{}😀", "x".repeat(159))))
        .unwrap();
    assert!(
        codec
            .on_frame(assistant(json!([{ "type":"text","text":"child"}])))
            .is_err()
    );
    codec.on_frame(input_frame("valid".into())).unwrap();
    let mut oversized = assistant(json!([{ "type":"text","text":"child"}]));
    oversized["message"]["id"] = json!("x".repeat(1025));
    assert!(codec.on_frame(oversized).is_err());
    let events = child_events(
        codec
            .on_frame(assistant(json!([{ "type":"text","text":"child"}])))
            .unwrap(),
        true,
    );
    assert_eq!(events[0]["title"], "valid");
    assert_eq!(events[1]["item"]["text"], "child");
}
#[test]
fn rejected_sidechain_does_not_poison_call_dedup_or_result_ownership() {
    let mut codec = ready(4096);
    codec.on_frame(start("child")).unwrap();
    let oversized = assistant(json!([tool(
        "read",
        json!({"file_path":"/offline","extra":"x".repeat(4096)})
    )]));
    assert!(codec.on_frame(oversized).is_err());
    assert!(child_events(codec.on_frame(result("read")).unwrap(), true).is_empty());
    let small = assistant(json!([tool("read", json!({"file_path":"/offline"}))]));
    let actions = child_events(codec.on_frame(small).unwrap(), true);
    assert_eq!(actions.len(), 1);
    assert_eq!(actions[0]["item"]["detail"]["filePath"], "/offline");
    assert_eq!(
        child_events(codec.on_frame(result("read")).unwrap(), true)[0]["item"]["status"],
        "completed"
    );
}
#[test]
fn rejected_text_batch_and_alias_do_not_consume_state() {
    let mut codec = ready(2048);
    codec.on_frame(start("child")).unwrap();
    let huge = assistant(
        json!([tool("read",json!({"file_path":"/offline"})),{"type":"text","text":"x".repeat(2048)}]),
    );
    assert!(codec.on_frame(huge).is_err());
    assert!(child_events(codec.on_frame(result("read")).unwrap(), true).is_empty());
    assert!(codec.on_frame(start(&"a".repeat(1025))).is_err());
    let mut unknown = assistant(json!([{"type":"text","text":"filtered"}]));
    unknown["parent_tool_use_id"] = json!("a".repeat(1025));
    assert!(child_events(codec.on_frame(unknown).unwrap(), true).is_empty());
    codec.on_frame(start("alias")).unwrap();
    let mut valid = assistant(json!([{"type":"text","text":"valid"}]));
    valid["parent_tool_use_id"] = json!("alias");
    let events = child_events(codec.on_frame(valid).unwrap(), true);
    assert_eq!(events[0]["id"], "child");
    assert_eq!(events[0]["item"]["text"], "valid");
}
#[test]
fn completed_call_capacity_remains_bounded_and_rejected_identity_is_retryable() {
    let mut codec = ready(4 * 1024 * 1024);
    codec.on_frame(start("child")).unwrap();
    // Separate frames avoid conflating the byte budget with the completed-key cardinality budget.
    for n in 0..1024 {
        let id = format!("call-{n}");
        // Result-supplied names do not grow the input/owner caches.
        let mut frame = result(&id);
        frame["message"]["content"][0]["tool_name"] = json!("offline-tool");
        codec.on_frame(frame).unwrap();
    }
    let mut overflow = result("overflow");
    overflow["message"]["content"][0]["tool_name"] = json!("offline-tool");
    assert!(codec.on_frame(overflow.clone()).is_err());
    codec.on_frame(json!({"type":"system","subtype":"task_notification","task_id":"task","status":"completed"})).unwrap();
    codec.on_frame(start("alias")).unwrap();
    assert_eq!(
        child_events(codec.on_frame(overflow).unwrap(), true)[0]["item"]["callId"],
        "overflow"
    );
}
