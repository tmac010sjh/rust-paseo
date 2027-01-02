use super::{client_hello, round_trip_client};
use paseo_protocol::host_operator::{
    MessageOrigin, channel_hello, channel_permission, routed_producer, server_id,
};
use serde_json::{Value, json};

#[test]
fn producer_and_message_identifiers_have_the_same_byte_boundary() {
    let limit = "é".repeat(256);
    let hello = json!({"routed": true, "producer": {"serverId": limit, "sourceId": limit}});
    let send = json!({"sourceAgentId": limit, "sourceAgentServerId": limit});
    assert_eq!(server_id(&hello["producer"]), Some(limit.as_str()));
    assert_eq!(routed_producer(&hello), Some(limit.as_str()));
    assert_eq!(
        MessageOrigin::parse(&send),
        Ok(MessageOrigin::Agent {
            id: &limit,
            server: Some(&limit)
        })
    );

    for (producer_key, source_key) in [
        ("sourceId", "sourceAgentId"),
        ("serverId", "sourceAgentServerId"),
    ] {
        for bad in [
            json!(format!("{limit}x")),
            json!("\u{feff}sender"),
            json!("sender\u{2003}"),
            json!("sen\u{85}der"),
            json!(""),
            json!(false),
            Value::Null,
        ] {
            let mut input = hello.clone();
            input["producer"][producer_key] = bad.clone();
            assert_eq!(routed_producer(&input), None, "{producer_key}={bad}");
            let mut message = send.clone();
            message[source_key] = bad.clone();
            assert!(
                MessageOrigin::parse(&message).is_err(),
                "{source_key}={bad}"
            );
        }
    }
}

#[test]
fn attribution_requires_explicit_routing_and_complete_identifiers() {
    let mut hello = json!({"producer": {"serverId": "host", "sourceId": "owner"}});
    assert_eq!(routed_producer(&hello), None);
    for flag in [json!(false), json!("true"), json!(1), Value::Null] {
        hello["routed"] = flag;
        assert_eq!(routed_producer(&hello), None);
    }
    hello["routed"] = json!(true);
    for incomplete in [json!({"serverId": "host"}), json!({"sourceId": "owner"})] {
        hello["producer"] = incomplete;
        assert_eq!(routed_producer(&hello), None);
    }
    assert!(MessageOrigin::parse(&json!({"sourceAgentServerId": "host"})).is_err());
}

const PROVENANCE: &str = "agentMessageProvenance";
const BATCHING: &str = "agentMessageBatching";
const ACTIVE: &str = "agentActiveTurnBehaviors";
const QUEUE: &str = "nonAgentMessageQueue";
const FEATURE_KEYS: [&str; 4] = [PROVENANCE, BATCHING, ACTIVE, QUEUE];

// Each row lists results for omission, queue, steer and interrupt, in order.
const BEHAVIORS: [Option<&str>; 4] = [None, Some("queue"), Some("steer"), Some("interrupt")];
type Outcomes = [Result<Option<&'static str>, &'static str>; 4];
const PASS: Outcomes = [
    Ok(None),
    Ok(Some("queue")),
    Ok(Some("steer")),
    Ok(Some("interrupt")),
];
const PERSON_NO_QUEUE: Outcomes = [
    Ok(None),
    Err(QUEUE),
    Ok(Some("steer")),
    Ok(Some("interrupt")),
];
const LEGACY_AGENT: Outcomes = [Ok(None), Ok(None), Err(ACTIVE), Ok(Some("interrupt"))];
const NO_ORIGIN: Outcomes = [Err(PROVENANCE); 4];
const NO_BATCH: Outcomes = [Err(BATCHING); 4];

// Enabled features, unqualified agent, qualified agent.
const AGENT_PROFILES: &[(&[&str], Outcomes, Outcomes)] = &[
    (&[], NO_ORIGIN, NO_ORIGIN),
    (&[ACTIVE], NO_ORIGIN, NO_ORIGIN),
    (&[BATCHING], NO_ORIGIN, NO_ORIGIN),
    (&[BATCHING, ACTIVE], NO_ORIGIN, NO_ORIGIN),
    (&[PROVENANCE], LEGACY_AGENT, NO_BATCH),
    (&[PROVENANCE, ACTIVE], PASS, NO_BATCH),
    (&[PROVENANCE, BATCHING], LEGACY_AGENT, LEGACY_AGENT),
    (&[PROVENANCE, BATCHING, ACTIVE], PASS, PASS),
];

fn check_destination_features(origin: MessageOrigin<'_>, column: usize, requested: Option<&str>) {
    for &(enabled, agent, qualified) in AGENT_PROFILES {
        for (queue, person) in [(false, PERSON_NO_QUEUE), (true, PASS)] {
            let outcomes = match origin {
                MessageOrigin::Person => person,
                MessageOrigin::Agent { server: None, .. } => agent,
                MessageOrigin::Agent {
                    server: Some(_), ..
                } => qualified,
            };
            let check = |features: &Value| {
                let actual = origin.negotiate(features, requested);
                // Compare the first named feature without pinning the diagnostic prose.
                let outcome = actual.map_err(|reason| {
                    reason
                        .split(|c: char| !c.is_ascii_alphanumeric())
                        .find(|word| FEATURE_KEYS.contains(word))
                        .unwrap_or(reason)
                });
                assert_eq!(
                    outcome, outcomes[column],
                    "{origin:?} / {requested:?} / {features}: {actual:?}"
                );
            };
            for off in [
                None,
                Some(json!(false)),
                Some(Value::Null),
                Some(json!("true")),
                Some(json!(1)),
            ] {
                let mut features = json!({"connectedHosts": true});
                for key in FEATURE_KEYS {
                    if enabled.contains(&key) || (key == QUEUE && queue) {
                        features[key] = json!(true);
                    } else if let Some(value) = &off {
                        features[key] = value.clone();
                    }
                }
                // The virtual destination omits the physical link's multiplexing flag.
                check(&features);
                features["hostMultiplexing"] = json!(true);
                check(&features);
            }
        }
    }
}

#[test]
fn round_tripped_sends_negotiate_against_destination_features() {
    let mut client = client_hello();
    client["sessionPermissions"] = json!(["workspace.manage", "workspace.write"]);
    let first = channel_hello(&client, "first", Some("manager-a")).unwrap();
    let second = channel_hello(&first, "second", Some("manager-b")).unwrap();
    let producer = routed_producer(&second).unwrap();
    for (source, expected) in [
        (json!({}), MessageOrigin::Person),
        (
            json!({"sourceAgentId": "sender"}),
            MessageOrigin::Agent {
                id: "sender",
                server: None,
            },
        ),
        (
            json!({"sourceAgentId": "sender", "sourceAgentServerId": producer}),
            MessageOrigin::Agent {
                id: "sender",
                server: Some("manager-b"),
            },
        ),
    ] {
        for (column, requested) in BEHAVIORS.into_iter().enumerate() {
            let mut send = json!({
                "type": "send_agent_message_request", "requestId": "send",
                "agentId": "recipient", "text": "hello"
            });
            send.as_object_mut()
                .unwrap()
                .extend(source.as_object().unwrap().clone());
            if let Some(behavior) = requested {
                send["activeTurnBehavior"] = json!(behavior);
            }
            let frame = json!({"type": "session", "message": send});
            let wire = round_trip_client(&frame);
            let message = &wire["message"];
            let required = channel_permission(message).unwrap();
            assert_eq!(second["sessionPermissions"], json!([required]));
            let origin = MessageOrigin::parse(message).unwrap();
            assert_eq!(origin, expected);
            check_destination_features(origin, column, message["activeTurnBehavior"].as_str());
        }
    }
}
