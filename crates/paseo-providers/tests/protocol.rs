use paseo_providers::{
    PiEventTranslator, PiProtocolAdapter, ProviderEvent, RuntimeInfo, TurnStatus,
};
use serde_json::{Value, json};

fn fixture(name: &str) -> Value {
    serde_json::from_str(
        &std::fs::read_to_string(format!(
            "{}/tests/fixtures/{name}",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn complete_tool_details_and_errors_match_node_oracle() {
    let input = fixture("protocol_vectors.json");
    let expected = fixture("protocol_snapshot.json");
    for (i, (tool, expected)) in input["tools"]
        .as_array()
        .unwrap()
        .iter()
        .zip(expected["tools"].as_array().unwrap())
        .enumerate()
    {
        let mut adapter = PiProtocolAdapter::default();
        let start = adapter
            .translate(ProviderEvent::ToolCall {
                call_id: format!("c{i}"),
                name: tool["name"].as_str().unwrap().into(),
                arguments: tool["args"].clone(),
            })
            .unwrap()
            .unwrap();
        assert_eq!(
            start,
            serde_json::from_value::<paseo_protocol::AgentStreamEvent>(expected["start"].clone())
                .unwrap(),
            "tool {i} start"
        );
        let end = adapter
            .translate_all(ProviderEvent::ToolResult {
                call_id: format!("c{i}"),
                name: tool["name"].as_str().unwrap().into(),
                result: tool["result"].clone(),
                is_error: tool["isError"] == true,
            })
            .await
            .unwrap();
        assert_eq!(
            end[0],
            serde_json::from_value::<paseo_protocol::AgentStreamEvent>(expected["end"].clone())
                .unwrap(),
            "tool {i} end"
        );
        assert_eq!(
            end.len() - 1,
            expected["imageCount"].as_u64().unwrap() as usize
        );
        assert!(!serde_json::to_string(&end).unwrap().contains("aGVsbG8="));
    }
    for (message, expected) in input["errors"]
        .as_array()
        .unwrap()
        .iter()
        .zip(expected["errors"].as_array().unwrap())
    {
        let mut adapter = PiProtocolAdapter::default();
        adapter.set_turn_id("oracle-turn".into());
        let mut translator = PiEventTranslator::default();
        let mut out = vec![];
        for event in translator.translate(&json!({"type":"agent_end", "messages":[message]})) {
            out.extend(adapter.translate(event).unwrap());
        }
        assert_eq!(out.len(), 1);
        assert_eq!(serde_json::to_value(&out[0]).unwrap(), *expected);
    }
}

#[tokio::test]
async fn image_attachments_are_private_atomic_hashed_and_never_inlined() {
    use std::os::unix::fs::{MetadataExt, symlink};
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("with spaces/paseo-attachments");
    let mut adapter = PiProtocolAdapter::new(dir.clone());
    let event = ProviderEvent::ToolResult {
        call_id: "image".into(),
        name: "read".into(),
        result: json!({"content":[{"type":"image", "mimeType":"image/webp", "data":"aGVsbG8="}]}),
        is_error: false,
    };
    let events = adapter.translate_all(event.clone()).await.unwrap();
    assert_eq!(events.len(), 2);
    let file = dir.join("2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824.webp");
    assert_eq!(std::fs::read(&file).unwrap(), b"hello");
    assert_eq!(std::fs::metadata(&dir).unwrap().mode() & 0o777, 0o700);
    assert_eq!(std::fs::metadata(&file).unwrap().mode() & 0o777, 0o600);
    let text = serde_json::to_value(&events[1]).unwrap()["item"]["text"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(text.starts_with("\n\n![Image](file:///"));
    assert!(text.contains("with%20spaces/paseo-attachments/"));
    assert_eq!(adapter.translate_all(event.clone()).await.unwrap(), events);
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
    std::fs::remove_file(&file).unwrap();
    symlink(temp.path().join("should-not-write"), &file).unwrap();
    let refused = adapter.translate_all(event).await.unwrap();
    assert!(
        serde_json::to_value(&refused[1]).unwrap()["item"]["text"]
            .as_str()
            .unwrap()
            .contains("omitted")
    );
    assert!(!temp.path().join("should-not-write").exists());
}

#[test]
fn partial_tool_output_and_terminal_clear_state() {
    let mut adapter = PiProtocolAdapter::default();
    adapter
        .translate(ProviderEvent::ToolCall {
            call_id: "c".into(),
            name: "bash".into(),
            arguments: json!({"command":"ls"}),
        })
        .unwrap();
    let partial = adapter
        .translate(ProviderEvent::ToolUpdate {
            call_id: "c".into(),
            result: json!({"output":"one"}),
        })
        .unwrap()
        .unwrap();
    let partial = serde_json::to_value(partial).unwrap();
    assert_eq!(partial["item"]["status"], "running");
    assert_eq!(partial["item"]["detail"]["output"], "one");
    adapter
        .translate(ProviderEvent::Error {
            message: "stale".into(),
        })
        .unwrap();
    adapter
        .translate(ProviderEvent::TurnEnd {
            status: TurnStatus::Canceled,
        })
        .unwrap();
    let failure = adapter
        .translate(ProviderEvent::TurnEnd {
            status: TurnStatus::Failed,
        })
        .unwrap()
        .unwrap();
    assert_ne!(serde_json::to_value(failure).unwrap()["error"], "stale");
    assert!(
        adapter
            .translate(ProviderEvent::ToolUpdate {
                call_id: "c".into(),
                result: json!("late")
            })
            .unwrap()
            .is_none()
    );
}

#[test]
fn dispatched_timeline_payloads_pass_the_complete_wire_schema() {
    let mut adapter = PiProtocolAdapter::default();
    adapter.set_turn_id("turn-你好".into());
    let mut inputs = vec![
        ProviderEvent::Text {
            content_index: 0,
            text: "quoted \"text\"\n\u{2028}\u{2029}你好".into(),
        },
        ProviderEvent::Thinking {
            content_index: 1,
            text: "reasoning".into(),
        },
    ];
    // The failed-tool union accepts every non-null JSON shape; null has the
    // documented non-null fallback. The full wire decoder remains the arbiter.
    for (i, error) in [
        json!(true),
        json!(3.5),
        json!("oops"),
        json!([null, "x"]),
        json!({"nested":{"code":1}}),
        Value::Null,
    ]
    .into_iter()
    .enumerate()
    {
        inputs.push(ProviderEvent::ToolCall {
            call_id: format!("c{i}"),
            name: "extension".into(),
            arguments: json!({}),
        });
        inputs.push(ProviderEvent::ToolResult {
            call_id: format!("c{i}"),
            name: "extension".into(),
            result: error,
            is_error: true,
        });
    }
    for input in inputs {
        let event = adapter.translate(input).unwrap().unwrap();
        let wire = serde_json::to_value(&event).unwrap();
        assert_eq!(wire["turnId"], "turn-你好");
        assert_eq!(
            serde_json::from_value::<paseo_protocol::AgentStreamEvent>(wire).unwrap(),
            event,
        );
    }
}

#[test]
fn inspect_serializes_to_official_snapshot_schema() {
    let info = RuntimeInfo::from_state(
        &json!({"model":{"provider":"xc", "id":"gpt-6.1-sol"}, "thinkingLevel":"max", "sessionId":"fixture"}),
    );
    assert_eq!(
        serde_json::to_value(info.as_protocol().unwrap()).unwrap(),
        json!({"provider":"pi", "model":"xc/gpt-6.1-sol", "thinkingOptionId":"max", "sessionId":"fixture", "modeId":null})
    );
    RuntimeInfo::default().as_protocol().unwrap();
}

#[test]
fn explicit_pi_message_boundaries_survive_translation_and_anonymous_messages_clear_identity() {
    let mut translator = PiEventTranslator::default();
    let mut protocol = PiProtocolAdapter::default();
    let mut output = Vec::new();
    for id in [Some("first"), Some("second"), None] {
        let mut message = json!({"role":"assistant", "content":[]});
        if let Some(id) = id {
            message["responseId"] = json!(id);
        }
        for frame in [
            json!({"type":"message_start", "message":message}),
            json!({"type":"message_update", "assistantMessageEvent":{"type":"text_delta", "delta":"piece", "contentIndex":0}}),
        ] {
            for event in translator.translate(&frame) {
                if let Some(event) = protocol.translate(event).unwrap() {
                    output.push(serde_json::to_value(event).unwrap());
                }
            }
        }
    }
    assert_eq!(
        output.len(),
        3,
        "identity metadata must not create timeline rows"
    );
    assert_eq!(output[0]["item"]["messageId"], "first");
    assert_eq!(output[1]["item"]["messageId"], "second");
    assert!(output[2]["item"].get("messageId").is_none());
    assert!(output.iter().all(|event| event["item"]["text"] == "piece"));
}
