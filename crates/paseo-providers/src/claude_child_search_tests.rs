use super::*;

#[test]
fn malformed_search_and_fetch_shapes_never_create_success_cards() {
    for entry in [
        json!(false),
        json!({}),
        json!({"tool_use_id":"id","content":[null]}),
    ] {
        let output = json!({"query":"x","durationSeconds":1,"results":[entry]});
        assert_eq!(
            search("WebSearch", &json!({"query":"x"}), &output).unwrap(),
            None
        );
    }
    let mut fields = json!({});
    search_fields(&mut fields, &json!({"results":[{},"text"]})).unwrap();
    assert_eq!(fields, json!({"annotations":["text"]}));
    assert!(fetch(&json!({"url":false}), &Value::Null).is_none());
    for text in ["0x", "0b", "0o"] {
        assert!(!positive_string(text));
    }
}
