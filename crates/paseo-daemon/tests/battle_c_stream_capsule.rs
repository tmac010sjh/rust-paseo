//! C2 differential target. Reference uses the original clone/assign/envelope path.
use paseo_daemon::stream_capsule::{StreamCapsule, SubscriptionId};
use serde_json::{Value, json};
use std::sync::Arc;

#[path = "support/capsule_slow_socket.rs"]
mod stopped_socket;

#[path = "timeline_dispatch.rs"]
mod real_local;
#[path = "relay_bridge_e2ee.rs"]
mod real_relay;

fn reference(wire: &Value, id: &str) -> Value {
    let mut event = wire.clone();
    event["payload"]["subscriptionId"] = json!(id);
    json!({"type":"session", "message":event})
}
fn wire(event: Value) -> Value {
    json!({"type":"agent_stream","payload":{
        "agentId":"00000000-0000-4000-8000-000000000123",
        "timestamp":"2026-01-01T00:00:00.000Z", "event":event
    }})
}

#[test]
fn structured_slot_ignores_nested_keys_fake_tokens_and_unicode() {
    for text in [
        "",
        "null",
        "\"subscriptionId\":null",
        "中🦀\u{2028}\u{2029}é",
        "\u{0}\n\r\t\\\"",
    ] {
        let wire = wire(json!({"type":"timeline","provider":"pi","item":{
            "type":"plugin","id":"nested","kind":"c2","version":1,
            "data":{"subscriptionId":null,"payload":{"subscriptionId":null},"text":text,
                "list":[null,{"subscriptionId":"null"}]}
        }}));
        let capsule = StreamCapsule::from_wire(&wire);
        for id in ["", "sub_abc", "x\"\\\u{0}\n🦀", "null"] {
            let id_encoded = SubscriptionId::new(id);
            let output = capsule.render(&id_encoded, usize::MAX).unwrap();
            let expected = reference(&wire, id);
            assert_eq!(serde_json::from_str::<Value>(&output).unwrap(), expected);
            assert_eq!(capsule.encoded_len(&id_encoded), Some(output.len()));
            assert!(capsule.render(&id_encoded, output.len() - 1).is_none());
            assert_eq!(capsule.render(&id_encoded, output.len()).unwrap(), output);
        }
        assert_eq!(*capsule.legacy(), wire);
        assert!(capsule.legacy()["payload"].get("subscriptionId").is_none());
    }
}

#[test]
fn every_legal_stream_branch_matches_the_old_expression_and_protocol() {
    let events = [
        json!({"type":"thread_started","provider":"pi","sessionId":"session"}),
        json!({"type":"turn_started","provider":"pi","turnId":"turn"}),
        json!({"type":"turn_completed","provider":"pi","turnId":"turn"}),
        json!({"type":"turn_failed","provider":"pi","error":"中🦀\nnull"}),
        json!({"type":"turn_canceled","provider":"pi","reason":"cancel"}),
        json!({"type":"timeline","provider":"pi","item":{"type":"assistant_message","text":"text"}}),
        json!({"type":"permission_requested","provider":"pi","request":{"id":"permission","provider":"pi","name":"exec","kind":"tool","input":{"subscriptionId":null}}}),
        json!({"type":"permission_resolved","provider":"pi","requestId":"permission","resolution":{"behavior":"allow"}}),
        json!({"type":"attention_required","provider":"pi","reason":"finished","timestamp":"2026-01-01T00:00:00.000Z","shouldNotify":false}),
    ];
    for event in events {
        let _: paseo_protocol::AgentStreamEvent = serde_json::from_value(event.clone()).unwrap();
        let wire = wire(event);
        let capsule = StreamCapsule::from_wire(&wire);
        let output = capsule
            .render(&SubscriptionId::new("sub_🦀"), usize::MAX)
            .unwrap();
        let value: Value = serde_json::from_str(&output).unwrap();
        assert_eq!(value, reference(&wire, "sub_🦀"));
        paseo_protocol::decode_daemon(output.as_bytes()).unwrap();
    }
}

#[test]
fn five_readers_share_one_page_and_legacy_consumers_never_pin_a_dom_in_it() {
    let wire = wire(json!({"type":"turn_started","provider":"pi"}));
    let page = Arc::new(StreamCapsule::from_wire(&wire));
    let weak = Arc::downgrade(&page);
    let readers: Vec<_> = (0..5).map(|_| page.clone()).collect();
    assert_eq!(Arc::strong_count(&page), 6);
    for reader in &readers {
        assert!(Arc::ptr_eq(reader, &page));
    }
    let old_a = page.legacy();
    let old_b = page.legacy();
    assert!(!Arc::ptr_eq(&old_a, &old_b));
    assert_eq!(*old_a, wire);
    drop((readers, page));
    assert!(weak.upgrade().is_none());
    assert_eq!(*old_b, wire);
}
