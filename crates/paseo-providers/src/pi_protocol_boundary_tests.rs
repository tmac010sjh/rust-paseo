use super::*;
use serde_json::json;

#[test]
fn empty_fragments_do_not_reset_the_current_message_identity() {
    let mut adapter = PiProtocolAdapter::default();
    adapter.set_turn_id("t".into());
    for event in [
        ProviderEvent::MessageStart {
            message_id: Some("m".into()),
        },
        ProviderEvent::Text {
            content_index: 0,
            text: String::new(),
        },
        ProviderEvent::Thinking {
            content_index: 1,
            text: String::new(),
        },
    ] {
        assert!(adapter.translate(event).unwrap().is_none());
    }
    let text = adapter
        .translate(ProviderEvent::Text {
            content_index: 2,
            text: "after".into(),
        })
        .unwrap()
        .unwrap();
    let wire = serde_json::to_value(text).unwrap();
    assert_eq!(wire["item"]["messageId"], "m");
    assert_eq!(wire["item"]["text"], "after");
    assert_eq!(wire["turnId"], "t");
}

#[test]
fn invalid_builtin_arguments_do_not_publish_a_partial_tool_detail() {
    for (name, input) in [
        ("grep", json!({"pattern":"x","literal":1})),
        ("grep", json!({"pattern":"x","path":false})),
        ("ls", json!({"limit":"5"})),
        ("edit", json!({"path":"f","edits":[{"oldText":"a"}]})),
        ("edit", json!({"path":"f","edits":[{"newText":"b"}]})),
        ("edit", json!({"path":"f","oldString":"","newString":"y"})),
    ] {
        let detail = serde_json::to_value(tool_detail(name, &input, &json!("output"))).unwrap();
        assert_eq!(
            detail,
            json!({"type":"unknown","input":input,"output":"output"})
        );
    }
    let search = json!({"pattern":"x","literal":true,"ignoreCase":null,"path":"p","context":null});
    assert!(matches!(
        tool_detail("grep", &search, &Value::Null),
        ToolDetail::Search(_)
    ));
    let edit =
        json!({"path":"p","oldString":"old","newString":"new","edits":[{"oldText":"broken"}]});
    let item = serde_json::to_value(tool_detail("edit", &edit, &Value::Null)).unwrap();
    assert_eq!(item["oldString"], "old");
    assert_eq!(item["newString"], "new");
    assert_eq!(
        result_text(&json!({"output":"","stdout":"not selected","content":[{"type":"image"}]})),
        None
    );
    assert_eq!(
        result_text(&json!({"output":null,"stdout":"chosen"})).as_deref(),
        Some("chosen")
    );
}
