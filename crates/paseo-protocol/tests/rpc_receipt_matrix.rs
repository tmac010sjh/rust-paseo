//! Public host RPC contracts, after requestId lookup on one virtual socket.
use paseo_protocol::host_operator::{ChannelCall, channel_hello, channel_permission};
use serde_json::{Value, json};

#[path = "rpc_receipt_matrix/receipts.rs"]
mod receipts;

const HOST: &str = "destination";
const A: &str = "aabbccdd-1111-4000-8000-000000000001";
const B: &str = "aabbccdd-1111-4000-8000-000000000002";

fn check_reply(request: &Value, kind: &str, payload: &Value, expected: bool) {
    let (id, call) = ChannelCall::parse(request).unwrap();
    assert_eq!(request["requestId"], id);
    // Construct a candidate for this pending call. Only the type and body vary.
    assert!(payload.get("requestId").is_none());
    let mut reply = json!({"type":kind, "payload":payload});
    reply["payload"]["requestId"] = json!(id);
    assert_eq!(call.matches(&reply, HOST), expected, "{request} -> {reply}");
}

fn operations() -> [(Value, &'static str, &'static str); 5] {
    [
        (
            json!({"type":"hosts.list.request","requestId":"list"}),
            "daemon.read",
            "hosts.list.response",
        ),
        (
            json!({"type":"fetch_agent_request","requestId":"fetch","agentId":A}),
            "workspace.read",
            "fetch_agent_response",
        ),
        (
            json!({"type":"fetch_agent_timeline_request","requestId":"timeline","agentId":A}),
            "workspace.read",
            "fetch_agent_timeline_response",
        ),
        (
            json!({"type":"wait_for_finish_request","requestId":"wait","agentId":A}),
            "workspace.read",
            "wait_for_finish_response",
        ),
        (
            json!({"type":"send_agent_message_request","requestId":"send","agentId":A}),
            "workspace.write",
            "send_agent_message_response",
        ),
    ]
}

#[test]
fn omitted_permissions_cover_the_profile_but_explicit_limits_never_expand() {
    let mut client = json!({
        "type":"hello", "protocolVersion":1, "clientType":"cli", "clientId":"client"
    });
    let default = channel_hello(&client, "route", None).unwrap();
    let ceiling = default["sessionPermissions"].as_array().unwrap();
    assert_eq!(ceiling.len(), 3);
    for (request, permission, _) in operations() {
        assert_eq!(channel_permission(&request), Some(permission));
        assert!(ceiling.iter().any(|p| p == permission), "{permission}");
    }

    for (requested, expected) in [
        (json!([]), json!([])),
        (json!(["daemon.manage"]), json!([])),
        (
            json!(["workspace.read", "workspace.read"]),
            json!(["workspace.read"]),
        ),
        (json!(["workspace.write"]), json!(["workspace.write"])),
    ] {
        client["sessionPermissions"] = requested;
        let routed = channel_hello(&client, "route", Some("manager")).unwrap();
        assert_eq!(routed["sessionPermissions"], expected);
        let destination = channel_hello(&routed, "destination", None).unwrap();
        assert_eq!(destination["sessionPermissions"], expected);
    }
    for invalid in [
        Value::Null,
        json!("workspace.read"),
        json!(["workspace.read", false]),
    ] {
        client["sessionPermissions"] = invalid;
        assert!(channel_hello(&client, "route", None).is_err());
    }
}

#[test]
fn response_and_rpc_error_types_are_exclusive_to_each_operation() {
    let operations = operations();
    // Satisfy every operation's identity checks, so a wrong type alone must fail.
    let body = json!({
        "directory":{"self":{"serverId":HOST}},
        "agentId":A, "agent":{"id":A}, "final":{"id":A}, "accepted":true
    });
    for (i, (request, _, response)) in operations.iter().enumerate() {
        for (j, (other, _, kind)) in operations.iter().enumerate() {
            check_reply(request, kind, &body, i == j);
            let error = json!({"requestType":other["type"],"error":"offline"});
            check_reply(request, "rpc_error", &error, i == j);
        }
        for error in [
            json!({"error":"offline"}),
            json!({"error":"offline","requestType":null}),
            json!({"error":"offline","requestType":false}),
            json!({"error":"offline","requestType":response}),
        ] {
            check_reply(request, "rpc_error", &error, false);
        }
        check_reply(request, "agent_update", &body, false);
    }
}

#[test]
fn only_one_shot_directory_calls_can_match_the_destination() {
    let list = json!({"type":"hosts.list.request","requestId":"list","observe":false});
    assert_eq!(channel_permission(&list), Some("daemon.read"));
    for (body, expected) in [
        (json!({"directory":{"self":{"serverId":HOST}}}), true),
        (
            json!({"directory":{"self":{"serverId":"manager"}},"serverId":HOST}),
            false,
        ),
        (json!({"directory":{"self":{"serverId":null}}}), false),
        (json!({"directory":{"self":{}}}), false),
        (json!({}), false),
    ] {
        check_reply(&list, "hosts.list.response", &body, expected);
    }
    for request in [
        json!({"type":"hosts.list.request","requestId":"watch","observe":true}),
        json!({"type":"hosts.route.open.request","requestId":"open","agentId":A}),
        json!({"type":"subscribe_terminal_request","requestId":"sub","agentId":A}),
        json!({"type":"unknown_request","requestId":"unknown","agentId":A}),
    ] {
        assert_eq!(channel_permission(&request), None, "{request}");
        assert!(ChannelCall::parse(&request).is_err(), "{request}");
    }
}

#[test]
fn request_keys_are_bounded_in_bytes_and_only_fetch_trims_the_query() {
    let limit = "é".repeat(256);
    for (base, _, _) in operations() {
        let fields: &[&str] = match base["type"].as_str().unwrap() {
            "hosts.list.request" => &["requestId"],
            "send_agent_message_request" => &["requestId", "agentId", "messageId"],
            _ => &["requestId", "agentId"],
        };
        for &field in fields {
            let mut request = base.clone();
            request.as_object_mut().unwrap().remove(field);
            assert_eq!(
                ChannelCall::parse(&request).is_ok(),
                field == "messageId",
                "{request}"
            );
            for invalid in [
                Value::Null,
                json!(1),
                json!(""),
                json!(" "),
                json!("a\nb"),
                json!(format!("{limit}x")),
            ] {
                request[field] = invalid;
                assert!(ChannelCall::parse(&request).is_err(), "{request}");
            }
            request[field] = json!(limit);
            let (id, _) = ChannelCall::parse(&request).unwrap();
            assert_eq!(request["requestId"], id);
            for padded in [format!(" {A} "), format!("\u{feff} {limit} ")] {
                request[field] = json!(padded);
                assert_eq!(
                    ChannelCall::parse(&request).is_ok(),
                    base["type"] == "fetch_agent_request" && field == "agentId",
                    "{field} in {request}"
                );
            }
        }
    }
}
