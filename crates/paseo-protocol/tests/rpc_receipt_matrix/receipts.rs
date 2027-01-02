use super::{A, B, HOST, check_reply};
use paseo_protocol::host_operator::{ChannelCall, send_receipt_matches, wait_receipt_matches};
use serde_json::{Value, json};

#[test]
fn send_receipts_distinguish_recipient_message_and_absent_echo() {
    // Each row gives the expected matches in this column order.
    let sends = [
        ("a-1", A, Some("one")),
        ("a-2", A, Some("two")),
        ("b-1", B, Some("one")),
        ("a-auto", A, None),
    ];
    for (body, expected) in [
        (
            json!({"agentId":A,"accepted":true,"messageId":"one"}),
            [true, false, false, true],
        ),
        (
            json!({"agentId":A,"accepted":false,"messageId":"two"}),
            [false, true, false, true],
        ),
        (
            json!({"agentId":B,"accepted":true,"messageId":"one"}),
            [false, false, true, false],
        ),
        (
            json!({"agentId":A,"accepted":true,"deliveryStatus":"queued"}),
            [true, true, false, true],
        ),
        (
            json!({"agentId":A,"accepted":true,"deliveryStatus":"queued","messageId":"queue-id"}),
            [false, false, false, true],
        ),
        (
            json!({"agentId":A,"accepted":true,"messageId":"ONE"}),
            [false, false, false, true],
        ),
        (
            json!({"agentId":A,"accepted":false}),
            [true, true, false, true],
        ),
        (
            json!({"agentId":A,"accepted":true,"messageId":null}),
            [false; 4],
        ),
        (
            json!({"agentId":A,"accepted":false,"error":"rejected","messageId":null}),
            [false; 4],
        ),
        (
            json!({"agentId":A,"accepted":true,"messageId":" \t"}),
            [false; 4],
        ),
        (
            json!({"agentId":A,"accepted":true,"messageId":1}),
            [false; 4],
        ),
        (json!({"agentId":A}), [false; 4]),
        (json!({"agentId":A,"accepted":null}), [false; 4]),
        (json!({"agentId":A,"accepted":"true"}), [false; 4]),
        (json!({"accepted":true}), [false; 4]),
        (json!({"agentId":null,"accepted":true}), [false; 4]),
    ] {
        assert_eq!(sends.len(), expected.len());
        for ((id, agent, message), valid) in sends.into_iter().zip(expected) {
            let mut request =
                json!({"type":"send_agent_message_request","requestId":id,"agentId":agent});
            if let Some(message) = message {
                request["messageId"] = json!(message);
            }
            assert_eq!(
                send_receipt_matches(&body, agent, message),
                valid,
                "{id}: {body}"
            );
            check_reply(&request, "send_agent_message_response", &body, valid);
        }
    }
}

#[test]
fn outstanding_sends_keep_their_keys_across_a_parse_error_and_reordered_replies() {
    let mut request = json!({
        "type":"send_agent_message_request","agentId":A,"requestId":"first","messageId":"one"
    });
    let (id, first) = ChannelCall::parse(&request).unwrap();
    assert_eq!(id, "first");
    request["requestId"] = json!("second");
    request["messageId"] = json!("two");
    let (id, second) = ChannelCall::parse(&request).unwrap();
    assert_eq!(id, "second");
    request["requestId"] = json!("invalid");
    request["messageId"] = Value::Null;
    assert!(ChannelCall::parse(&request).is_err());

    // Each reply is already paired with its own call on the same virtual socket.
    let rejected = json!({"type":"send_agent_message_response","payload":{
        "requestId":"second","agentId":A,"messageId":"two","accepted":false,"error":"rejected"
    }});
    assert!(second.matches(&rejected, HOST));
    let mut queued = json!({"type":"send_agent_message_response","payload":{
        "requestId":"first","agentId":A,"messageId":"one","accepted":true,"deliveryStatus":"queued"
    }});
    assert!(first.matches(&queued, HOST));
    // A lost message key would also accept the other send's echo.
    queued["payload"]["messageId"] = json!("two");
    assert!(!first.matches(&queued, HOST));
}

fn agent_request(kind: &str, agent: &str) -> Value {
    json!({"type":kind,"requestId":format!("{kind}/{agent}"),"agentId":agent})
}

#[test]
fn snapshot_presence_and_identity_follow_the_requested_agent() {
    for (snapshot, expected) in [
        (None, [false, false]),
        (Some(Value::Null), [true, true]),
        (Some(json!({"id":A,"title":B})), [true, false]),
        (Some(json!({"id":B,"title":A})), [false, true]),
        (Some(json!({"id":"aabbccdd"})), [false, false]),
        (Some(json!({"id":null})), [false, false]),
        (Some(json!({})), [false, false]),
        (Some(json!(false)), [false, false]),
    ] {
        for (agent, valid) in [A, B].into_iter().zip(expected) {
            let fetch = agent_request("fetch_agent_request", agent);
            let wait = agent_request("wait_for_finish_request", agent);
            let timeline = agent_request("fetch_agent_timeline_request", agent);
            let mut fetched = json!({});
            let mut waited = json!({});
            if let Some(value) = &snapshot {
                fetched["agent"] = value.clone();
                waited["final"] = value.clone();
            }
            check_reply(&fetch, "fetch_agent_response", &fetched, valid);
            assert_eq!(
                wait_receipt_matches(&waited, agent),
                valid,
                "{agent}: {waited}"
            );
            check_reply(&wait, "wait_for_finish_response", &waited, valid);

            // A timeline needs both the outer agentId and the nullable snapshot.
            check_reply(&timeline, "fetch_agent_timeline_response", &fetched, false);
            for (outer, same) in [
                (json!(A), agent == A),
                (json!(B), agent == B),
                (Value::Null, false),
            ] {
                fetched["agentId"] = outer;
                check_reply(
                    &timeline,
                    "fetch_agent_timeline_response",
                    &fetched,
                    same && valid,
                );
            }
        }
    }
}

#[test]
fn only_fetch_can_use_a_resolved_snapshot_for_a_short_query() {
    for query in ["aabbccdd", "review"] {
        let fetch = agent_request("fetch_agent_request", query);
        let timeline = agent_request("fetch_agent_timeline_request", query);
        let wait = agent_request("wait_for_finish_request", query);
        let send = agent_request("send_agent_message_request", query);
        let snapshot = json!({"id":A,"title":"review"});
        let mut body = json!({"agent":snapshot,"agentId":query});
        check_reply(&fetch, "fetch_agent_response", &body, true);
        body["error"] = Value::Null;
        check_reply(&fetch, "fetch_agent_response", &body, true);
        check_reply(&timeline, "fetch_agent_timeline_response", &body, false);
        body["error"] = json!("ambiguous");
        check_reply(&fetch, "fetch_agent_response", &body, false);

        let waited = json!({"final":snapshot});
        let sent = json!({"agentId":A,"accepted":true});
        assert!(!wait_receipt_matches(&waited, query));
        assert!(!send_receipt_matches(&sent, query, None));
        check_reply(&wait, "wait_for_finish_response", &waited, false);
        check_reply(&send, "send_agent_message_response", &sent, false);
    }
}
