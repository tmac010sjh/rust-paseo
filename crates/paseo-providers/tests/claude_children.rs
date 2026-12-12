//! Exact released task lifecycle vectors without launching a provider.
use paseo_providers::{ClaudeCodec, contract::*};
use serde_json::{Value, json};

fn ready() -> ClaudeCodec {
    let mut codec = ClaudeCodec::new();
    let spec = SessionSpec::new(
        ProviderKind::Claude,
        "/unlaunched-offline-peer",
        std::env::temp_dir(),
    );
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
fn child_events(actions: Vec<Action>) -> Vec<Value> {
    actions
        .into_iter()
        .filter_map(|action| match action {
            Action::Emit(ProviderEvent::ProviderSubagent { turn_id, event }) => {
                assert_eq!(turn_id, "turn");
                Some(event)
            }
            Action::Emit(ProviderEvent::TextDelta { .. } | ProviderEvent::ThinkingDelta { .. }) => {
                panic!("child leaked to parent")
            }
            _ => None,
        })
        .collect()
}
#[test]
fn released_native_task_lifecycle_events_match_and_never_become_parent_text() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/child-live-oracle.json"
    ))
    .unwrap();
    assert_eq!(fixture["cases"].as_array().unwrap().len(), 16);
    let mut count = 0;
    for case in fixture["cases"].as_array().unwrap() {
        let mut codec = ready();
        for step in case["steps"].as_array().unwrap() {
            let actual = child_events(codec.on_frame(step["frame"].clone()).unwrap());
            assert_eq!(
                json!(actual),
                step["events"],
                "{} / {}",
                case["name"],
                step["frame"]
            );
            count += 1;
        }
    }
    assert_eq!(count, 87);
}
#[test]
fn task_progress_subtitle_is_deduplicated_and_overflow_is_transactional() {
    let mut codec = ready();
    let start = |title: &str| json!({"type":"system","subtype":"task_started","task_id":"t","tool_use_id":"child","task_type":"local_agent","subagent_type":title});
    let progress = |tokens| json!({"type":"system","subtype":"task_progress","task_id":"t","usage":{"total_tokens":tokens}});
    codec.on_frame(start("Explore")).unwrap();
    assert_eq!(
        child_events(codec.on_frame(progress(1000)).unwrap()),
        vec![json!({"type":"upsert","id":"child","subtitle":"Explore · 1k tokens"})]
    );
    assert!(child_events(codec.on_frame(progress(1000)).unwrap()).is_empty());
    // The rendered subtitle is bounded too; a rejected update cannot poison deduplication.
    let mut codec = ready();
    let title = "x".repeat(1012);
    codec.on_frame(start(&title)).unwrap();
    assert!(codec.on_frame(progress(1000)).is_err());
    let terminal = json!({"type":"system","subtype":"task_notification","task_id":"t","status":"completed","usage":{"total_tokens":1000}});
    assert!(codec.on_frame(terminal).is_err());
    // The rejected terminal frame must not claim status either.
    assert!(child_events(codec.on_frame(json!({"type":"system","subtype":"task_updated","task_id":"t","patch":{"status":"running"}})).unwrap()).is_empty());
    assert!(child_events(codec.on_frame(progress(0)).unwrap()).is_empty());
    assert_eq!(
        child_events(codec.on_frame(progress(1)).unwrap()),
        vec![json!({"type":"upsert","id":"child","subtitle":format!("{title} · 1 tokens")})]
    );
}
#[test]
fn task_state_and_ids_are_bounded_and_rejected_frame_does_not_claim_identity() {
    let mut codec = ready();
    let frame = |task: Value, tool: Value| json!({"type":"system","subtype":"task_started","task_id":task,"tool_use_id":tool,"task_type":"local_agent"});
    assert!(
        codec
            .on_frame(frame(json!("a".repeat(1025)), json!("valid")))
            .is_err()
    );
    assert!(
        codec
            .on_frame(frame(json!("valid"), json!("a".repeat(1025))))
            .is_err()
    );
    for n in 0..1024 {
        codec
            .on_frame(frame(json!(n.to_string()), json!(format!("child-{n}"))))
            .unwrap();
    }
    assert!(
        codec
            .on_frame(frame(json!("overflow"), json!("overflow")))
            .is_err()
    );
    assert!(child_events(codec.on_frame(json!({"type":"system","subtype":"task_notification","task_id":"overflow","status":"completed"})).unwrap()).is_empty());
    // Unknown and filtered tasks cannot materialize status-only descriptors.
    let mut shell = frame(json!("shell"), json!("shell"));
    shell["task_type"] = json!("local_bash");
    assert!(child_events(codec.on_frame(shell).unwrap()).is_empty());
}
