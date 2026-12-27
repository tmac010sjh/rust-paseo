use crate::{
    Directory, Error, Event, Gap,
    directory::Watch,
    wire::{Request, reply},
};
use serde_json::{Value, json};

#[test]
fn remote_errors_expose_only_safe_codes_and_preserve_finish_results() {
    assert!(matches!(
        Request::new(json!({"type":"ping"})),
        Err(Error::InvalidRequest)
    ));
    let longest = "A_9-.".repeat(16);
    for (kind, payload, code) in [
        (
            "send_agent_message_response",
            json!({"accepted":false,"error":null}),
            "request_failed",
        ),
        (
            "checkout_status_response",
            json!({"error":{"code":"NOT_GIT_REPO","message":"detail"}}),
            "NOT_GIT_REPO",
        ),
        ("rpc_error", json!({"code":""}), "request_failed"),
        (
            "rpc_error",
            json!({"code":"x".repeat(81)}),
            "request_failed",
        ),
        (
            "rpc_error",
            json!({"code":"invalid code"}),
            "request_failed",
        ),
        (
            "rpc_error",
            json!({"code":"A_9-.".repeat(16)}),
            longest.as_str(),
        ),
    ] {
        assert_eq!(
            reply(json!({"type":kind,"payload":payload}), kind),
            Err(Error::Remote {
                code: code.to_owned()
            })
        );
    }
    let kind = "wait_for_finish_response";
    let payload = json!({"status":"error","requestId":"done","error":"result","lastMessage":null,"final":null});
    assert_eq!(
        reply(json!({"type":kind,"payload":payload}), kind),
        Ok(payload)
    );
}

#[test]
fn rejected_pages_cannot_advance_or_replace_the_directory_cursor() {
    let caps = json!({"ownedSubscriptions":true,"directorySync":true});
    let mut watch = Watch::new(Directory::Workspaces);
    let update = |id: &str| json!({"type":"workspace_update","payload":{"subscriptionId":id,"generation":"g","seq":6}});
    let mut events = Vec::new();
    watch.route(update("a"), |e| events.push(e));
    let mut page = json!({"subscriptionId":"a","pageInfo":{"hasMore":false},"sync":{"mode":"snapshot","generation":"g","headSeq":5}});
    watch.bind(&caps, page.clone()).unwrap();
    for (mode, has_more, seq) in [
        ("snapshot", true, 6),
        ("other", false, 6),
        ("changes", false, 4),
    ] {
        let mut invalid = page.clone();
        invalid["subscriptionId"] = json!("b");
        invalid["sync"]["mode"] = json!(mode);
        invalid["sync"]["headSeq"] = json!(seq);
        invalid["pageInfo"]["hasMore"] = json!(has_more);
        assert!(matches!(watch.bind(&caps, invalid), Err(Error::Protocol)));
        let wire: Value = serde_json::from_str(&watch.request(&caps).unwrap().frame).unwrap();
        assert_eq!(
            wire["message"]["sync"],
            json!({"generation":"g","afterSeq":5})
        );
    }
    watch.route(update("b"), |e| events.push(e));
    watch.route(json!({"type":"status"}), |e| events.push(e));
    watch.route(update("a"), |e| events.push(e));
    assert!(
        matches!(&events[..],[Event::Message(a),Event::Message(b),Event::Message(other),Event::Update(p)] if **a==update("a") && **b==update("b") && other["type"]=="status" && p["seq"]==6)
    );
    page.as_object_mut().unwrap().remove("sync");
    assert!(matches!(
        &watch.bind(&caps, page).unwrap()[..],
        [Event::Gap(Gap::NoDirectorySync), Event::Snapshot(_)]
    ));
}
