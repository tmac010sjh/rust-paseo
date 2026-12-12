use paseo_storage::{PROJECTED_TIMELINE_PAGE_BYTES, TimelineRow, timeline_reduce::Projection};
use serde_json::{Value, json};

fn view(item: Value) -> Projection {
    let row: TimelineRow = serde_json::from_value(
        json!({"seq":1,"timestamp":"offline","provider":"pi","turnId":"t","item":item}),
    )
    .unwrap();
    let mut view = Projection::new("pi".into());
    view.append(&row).unwrap();
    view
}
fn served(view: &Projection, budget: usize) -> Value {
    view.select("tail", None, 1, false, 1, budget)
        .unwrap()
        .entries
        .remove(0)
}

#[test]
fn official_ascii_body_is_clipped_before_exact_byte_admission_without_mutating_history() {
    let view =
        view(json!({"type":"assistant_message","messageId":"stable","text":"x".repeat(300000)}));
    let frozen = view.clone();
    let entry = served(&view, PROJECTED_TIMELINE_PAGE_BYTES);
    let text = entry["item"]["text"].as_str().unwrap();
    assert_eq!(text.len(), 245678); // 245676 UTF-16 units; ellipsis uses three UTF-8 bytes.
    assert_eq!(text.encode_utf16().count(), 245676);
    assert_eq!(&text[245656..], "…[truncated 53.1 KB]");
    assert_eq!(serde_json::to_vec(&entry["item"]).unwrap().len(), 245737);
    let bytes = serde_json::to_vec(&entry).unwrap().len();
    assert_eq!(served(&view, bytes), entry);
    assert!(view.select("tail", None, 1, false, 1, bytes - 1).is_err());
    assert_eq!(
        frozen.rows().unwrap()[0]["item"]["text"]
            .as_str()
            .unwrap()
            .len(),
        300000
    );
}

#[test]
fn official_multibyte_and_json_escaping_are_charged_as_served_wire_bytes() {
    for (text, expected_bytes) in [
        ("中🦀".repeat(100000), 573279),
        ("\"".repeat(300000), 491393),
    ] {
        let view = view(json!({"type":"assistant_message","messageId":"stable","text":text}));
        let entry = served(&view, PROJECTED_TIMELINE_PAGE_BYTES);
        assert_eq!(
            entry["item"]["text"]
                .as_str()
                .unwrap()
                .encode_utf16()
                .count(),
            245676
        );
        assert_eq!(
            serde_json::to_vec(&entry["item"]).unwrap().len(),
            expected_bytes
        );
        let bytes = serde_json::to_vec(&entry).unwrap().len();
        assert!(view.select("tail", None, 1, false, 1, bytes - 1).is_err());
        assert_eq!(served(&view, bytes), entry);
    }
}

#[test]
fn official_tool_budget_cuts_nested_text_and_drops_partial_data_urls() {
    let view = view(
        json!({"type":"tool_call","callId":"stable","name":"shell","status":"completed","error":null,
        "detail":{"type":"unknown","input":{"text":"x".repeat(300000)},"output":format!("data:{}", "x".repeat(70000))}}),
    );
    let entry = served(&view, PROJECTED_TIMELINE_PAGE_BYTES);
    let detail = &entry["item"]["detail"];
    assert_eq!(
        detail["input"]["text"]
            .as_str()
            .unwrap()
            .encode_utf16()
            .count(),
        30622
    );
    assert!(
        detail["input"]["text"]
            .as_str()
            .unwrap()
            .ends_with("…[truncated 263.1 KB]")
    );
    assert_eq!(detail["output"], "…[truncated 68.4 KB]");
    assert_eq!(serde_json::to_vec(&entry["item"]).unwrap().len(), 30793);
    assert_eq!(
        view.rows().unwrap()[0]["item"]["detail"]["input"]["text"]
            .as_str()
            .unwrap()
            .len(),
        300000
    );
}
