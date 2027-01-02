//! Public host-channel contracts, exercised without a daemon or transport.

#[path = "route_contract_matrix/negotiation.rs"]
mod negotiation;

use paseo_protocol::host_operator::{
    ChannelCall, channel_hello, channel_permission, routed_producer,
};
use paseo_protocol::{decode_client, encode_client};
use serde_json::{Value, json};

const HOPS: [(&str, Option<&str>); 3] = [
    ("channel-a", Some("manager-a")),
    ("channel-b", Some("manager-b")),
    ("channel-c", None),
];

fn client_hello() -> Value {
    json!({
        "type": "hello", "clientType": "cli", "protocolVersion": 1, "clientId": "original",
        "auth": "<redacted>", "hostLink": true, "routed": false,
        "producer": {"serverId": "original-host", "sourceId": "original-source"},
        "capabilities": {
            "frame_codecs": ["deflate-raw"], "binary_chunking_v1": true,
            "selective_agent_timeline": false, "agent_active_turn_behaviors": true,
            "agentActiveTurnBehaviors": true, "owned_subscriptions": true
        }
    })
}

fn round_trip_client(frame: &Value) -> Value {
    let decoded = decode_client(&serde_json::to_vec(frame).unwrap()).unwrap();
    let wire: Value = serde_json::from_slice(&encode_client(&decoded).unwrap()).unwrap();
    assert_eq!(&wire, frame);
    wire
}

#[test]
fn minimal_hello_preserves_missing_vs_empty_permissions_on_the_wire() {
    for (permissions, expected) in [
        (
            None,
            json!(["daemon.read", "workspace.read", "workspace.write"]),
        ),
        (Some(json!([])), json!([])),
        (
            Some(json!(["tunnel.manage", "automation.manage", "hub.execute"])),
            json!([]),
        ),
    ] {
        let mut client = json!({
            "type": "hello", "protocolVersion": 1, "clientId": "legacy", "clientType": "cli"
        });
        if let Some(grants) = permissions {
            client["sessionPermissions"] = grants;
        }
        let mut hello = round_trip_client(&client);
        for (id, manager) in HOPS {
            let forwarded = channel_hello(&hello, id, manager).unwrap();
            hello = round_trip_client(&forwarded);
            assert_eq!(hello["sessionPermissions"], expected, "{client} / {id}");
            assert_eq!(
                hello["capabilities"],
                json!({"selective_agent_timeline": true}),
                "{client} / {id}"
            );
        }
    }
}

#[test]
fn each_hop_rebuilds_identity_and_only_preserves_explicit_opt_in() {
    for client in ["mobile", "browser", "cli", "mcp", "hub"] {
        for opt_in in [
            None,
            Some(json!(false)),
            Some(json!("true")),
            Some(json!(true)),
        ] {
            let mut hello = client_hello();
            hello["clientType"] = json!(client);
            hello["clientId"] = json!("é".repeat(256));
            let caps = hello["capabilities"].as_object_mut().unwrap();
            caps.remove("agent_active_turn_behaviors");
            if let Some(value) = &opt_in {
                caps.insert("agent_active_turn_behaviors".into(), value.clone());
            }

            for (id, manager) in HOPS {
                hello = channel_hello(&hello, id, manager).unwrap();
                let mut expected = json!({
                    "type": "hello", "protocolVersion": 1, "clientType": client,
                    "clientId": id, "routed": true,
                    "sessionPermissions": ["daemon.read", "workspace.read", "workspace.write"],
                    "capabilities": {"selective_agent_timeline": true}
                });
                if opt_in == Some(Value::Bool(true)) {
                    expected["capabilities"]["agent_active_turn_behaviors"] = json!(true);
                }
                if let Some(host) = manager {
                    expected["producer"] = json!({"serverId": host, "sourceId": "owner"});
                }
                assert_eq!(hello, expected, "{client} / {opt_in:?} / {id}");
                assert_eq!(routed_producer(&hello), manager, "{id}");
            }
        }
    }
}

#[test]
fn permission_subsets_are_canonical_and_stable_across_hops() {
    const D: &str = "daemon.read";
    const R: &str = "workspace.read";
    const W: &str = "workspace.write";
    for (requested, expected) in [
        (json!([]), json!([])),
        (json!(["daemon.manage", "unknown"]), json!([])),
        (
            json!([" daemon.read", "workspace.read ", "Workspace.write"]),
            json!([]),
        ),
        (json!([D, D]), json!([D])),
        (json!(["access.manage", R]), json!([R])),
        (json!([W, "unknown", W]), json!([W])),
        (json!([R, D]), json!([D, R])),
        (json!([W, D, W]), json!([D, W])),
        (json!([W, R]), json!([R, W])),
        (json!([W, R, D, R, "unknown"]), json!([D, R, W])),
    ] {
        let mut hello = client_hello();
        hello["sessionPermissions"] = requested.clone();
        for (id, manager) in HOPS {
            hello = channel_hello(&hello, id, manager).unwrap();
            assert_eq!(hello["sessionPermissions"], expected, "{requested} / {id}");
        }
    }
}

#[test]
fn forwarding_a_reduced_hello_keeps_only_the_remaining_grants() {
    let mut hello = channel_hello(&client_hello(), "start", None).unwrap();
    for ((id, manager), (drop, expected)) in HOPS.into_iter().zip([
        ("workspace.write", json!(["daemon.read", "workspace.read"])),
        ("daemon.read", json!(["workspace.read"])),
        ("workspace.read", json!([])),
    ]) {
        // The caller narrows the previous output before forwarding it.
        hello["sessionPermissions"]
            .as_array_mut()
            .unwrap()
            .retain(|p| p != drop);
        hello = channel_hello(&hello, id, manager).unwrap();
        assert_eq!(hello["sessionPermissions"], expected, "{id}");
    }
}

#[test]
fn malformed_inbound_fields_do_not_fall_back_to_defaults() {
    for (key, value) in [
        ("type", json!("session")),
        ("protocolVersion", json!("1")),
        ("protocolVersion", json!(2)),
        ("clientType", json!("other")),
        ("clientId", json!("")),
        ("clientId", json!(42)),
        ("clientId", json!(format!("{}x", "é".repeat(256)))),
        ("sessionPermissions", Value::Null),
        ("sessionPermissions", json!("workspace.read")),
        ("sessionPermissions", json!(["workspace.write", null])),
        ("sessionPermissions", json!([true, "daemon.read"])),
    ] {
        let mut input = client_hello();
        input[key] = value;
        assert!(
            channel_hello(&input, "channel", Some("manager")).is_err(),
            "{key}: {}",
            input[key]
        );
    }
}

#[test]
fn permission_and_call_parsing_agree_on_the_single_response_profile() {
    for (kind, need) in [
        ("hosts.list.request", Some("daemon.read")),
        ("fetch_agent_request", Some("workspace.read")),
        ("fetch_agent_timeline_request", Some("workspace.read")),
        ("wait_for_finish_request", Some("workspace.read")),
        ("send_agent_message_request", Some("workspace.write")),
        ("hosts.add.request", None),
        ("hosts.link.ack.request", None),
        ("hosts.route.frame.request", None),
        ("agent.timeline.set_subscription.request", None),
        ("subscribe_terminal_request", None),
        ("unknown.request", None),
    ] {
        let mut request = json!({"type": kind, "requestId": "call", "agentId": "target"});
        if kind == "send_agent_message_request" {
            request["text"] = json!("hello");
        }
        assert_eq!(channel_permission(&request), need, "{kind}");
        assert_eq!(
            ChannelCall::parse(&request).is_ok(),
            need.is_some(),
            "{kind}"
        );
    }
    for (observe, need) in [(false, Some("daemon.read")), (true, None)] {
        let list = json!({"type": "hosts.list.request", "requestId": "list", "observe": observe});
        assert_eq!(channel_permission(&list), need, "observe={observe}");
        assert_eq!(
            ChannelCall::parse(&list).is_ok(),
            need.is_some(),
            "observe={observe}"
        );
    }
}
