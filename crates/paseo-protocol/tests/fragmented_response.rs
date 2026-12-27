use paseo_protocol::{
    DaemonSessionMessage, FetchWorkspaceResponsePayload, decode_daemon, encode_daemon,
    frame_transport::{Decoder, Frame, FrameOptions, Inbound},
};
use serde_json::{Value, json};

fn response(id: &str, error: Option<&str>) -> Value {
    json!({"type":"session","message":{"type":"fetch_workspace_response",
        "payload":{"requestId":id,"workspace":null,"error":error}}})
}

#[test]
fn nullable_workspace_fields_are_required_in_payload_and_envelope() {
    let valid = response("id", None);
    let payload = &valid["message"]["payload"];
    let parsed: FetchWorkspaceResponsePayload = serde_json::from_value(payload.clone()).unwrap();
    assert_eq!(serde_json::to_value(parsed).unwrap(), *payload);
    for (field, wrong) in [
        ("requestId", Value::Null),
        ("workspace", json!(false)),
        ("error", json!({"code":"unknown"})),
    ] {
        for replacement in [None, Some(wrong)] {
            let mut frame = valid.clone();
            let payload = &mut frame["message"]["payload"];
            if let Some(value) = replacement {
                payload[field] = value;
            } else {
                payload.as_object_mut().unwrap().remove(field).unwrap();
            }
            let err = serde_json::from_value::<FetchWorkspaceResponsePayload>(payload.clone())
                .unwrap_err();
            assert!(err.to_string().contains(&format!("$.{field}:")), "{err}");
            let err = decode_daemon(frame.to_string().as_bytes()).unwrap_err();
            assert!(
                err.to_string().contains(&format!("payload.{field}:")),
                "{err}"
            );
        }
    }
}

#[test]
fn deferred_inflation_preserves_each_reply_across_following_fragments() {
    let opts = FrameOptions {
        chunking: true,
        deflate_raw: true,
    };
    let mut decoder = Decoder::new(opts, 4096);
    let detail = "工作区🦀".repeat(128);
    let mut complete = Vec::new();
    for (id, error) in [
        ("old", Some(detail.as_str())),
        ("empty", Some("")),
        ("new", None),
    ] {
        let expected = response(id, error);
        let mut fragments = opts
            .encode(Frame::Text(expected.to_string()), 9, 4096)
            .unwrap()
            .peekable();
        let mut count = 0;
        while let Some(part) = fragments.next() {
            count += 1;
            let result = decoder.receive(part).unwrap();
            assert_eq!(
                result.is_some(),
                fragments.peek().is_none(),
                "{id} fragment {count}"
            );
            if let Some(message) = result {
                assert_eq!(matches!(message, Inbound::Compressed(_)), id == "old");
                complete.push((id, error, message));
            }
        }
        assert!(count > 1);
    }
    // The worker decoding the first response finishes last.
    assert_eq!(complete.len(), 3);
    for (id, error, message) in complete.into_iter().rev() {
        let Frame::Text(text) = message.decode().unwrap() else {
            panic!("expected text for {id}")
        };
        let parsed = decode_daemon(text.as_bytes()).unwrap();
        let Some(DaemonSessionMessage::FetchWorkspaceResponse(reply)) = parsed.as_session() else {
            panic!("wrong response type for {id}");
        };
        assert_eq!(reply.payload.request_id, id);
        assert!(reply.payload.workspace.as_ref().is_none());
        assert_eq!(reply.payload.error.as_ref().map(String::as_str), error);
        let bytes = encode_daemon(&parsed).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap(),
            response(id, error)
        );
        let again = decode_daemon(&bytes).unwrap();
        assert_eq!(again, parsed);
        assert_eq!(encode_daemon(&again).unwrap(), bytes);
    }
}
