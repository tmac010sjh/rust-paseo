use paseo_protocol::{
    Nullable, Optional, WSPingType, WSPongType, decode_client, decode_daemon, encode_client,
    encode_daemon, federation::*, file,
};
use serde_json::{Value, json};

#[test]
fn absence_is_not_a_json_value_and_null_is_not_a_default() {
    let missing = Optional::<Nullable<bool>>::Missing;
    assert!(
        serde_json::to_value(&missing)
            .unwrap_err()
            .to_string()
            .contains("must be skipped")
    );
    assert_eq!(missing.into_option(), None);
    for (wire, want) in [
        (Value::Null, None),
        (json!(false), Some(false)),
        (json!(true), Some(true)),
    ] {
        let field: Optional<Nullable<bool>> = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(&field).unwrap(), wire);
        let value = field.into_option().expect("present even when null");
        assert_eq!(value.as_ref().copied(), want);
        assert_eq!(value, want.map(Nullable::from).unwrap_or(Nullable::Null));
    }
    for wrong in [json!(0), json!("false"), json!([]), json!({})] {
        assert!(serde_json::from_value::<Optional<Nullable<bool>>>(wrong).is_err());
    }
}

#[test]
fn heartbeat_is_not_a_session_rpc() {
    let ping = br#"{"type":"ping"}"#;
    let pong = br#"{"type":"pong"}"#;
    assert_eq!(WSPingType::Ping.as_str(), "ping");
    assert_eq!(WSPongType::Pong.as_str(), "pong");
    let client = decode_client(ping).unwrap();
    let daemon = decode_daemon(pong).unwrap();
    assert!(client.as_session().is_none() && daemon.as_session().is_none());
    assert_eq!(encode_client(&client).unwrap(), ping);
    assert_eq!(encode_daemon(&daemon).unwrap(), pong);
    assert!(decode_daemon(ping).is_err() && decode_client(pong).is_err());
}

#[test]
fn file_begin_requires_an_object_and_counts_serialized_bytes() {
    for body in [
        r#" ["text/plain",0,"utf-8","now"]"#,
        r#"{"mime":"","size":0,"encoding":"utf-8","modifiedAt":"now"}"#,
    ] {
        let mut bytes = vec![0x10, 1, b'r'];
        bytes.extend_from_slice(&(body.len() as u16).to_be_bytes());
        bytes.extend_from_slice(body.as_bytes());
        assert!(file::FileTransferFrame::decode(&bytes).is_none());
    }
    let mut meta: file::FileBeginMetadata = serde_json::from_value(json!({
        "mime":"text/plain", "size":0, "encoding":"utf-8", "modifiedAt":"now", "fileName":"中"
    }))
    .unwrap();
    let remaining = usize::from(u16::MAX) - serde_json::to_vec(&meta).unwrap().len();
    let frame = |meta| file::FileTransferFrame {
        request_id: "r",
        body: file::FileTransfer::Begin(meta),
    };
    meta.file_name = (String::from("中") + &"x".repeat(remaining)).into();
    let exact = frame(meta.clone());
    let bytes = exact.encode().unwrap();
    assert_eq!(&bytes[..5], &[0x10, 1, b'r', 255, 255]);
    assert_eq!(file::FileTransferFrame::decode(&bytes), Some(exact));
    meta.file_name = (String::from("中") + &"x".repeat(remaining + 1)).into();
    assert_eq!(frame(meta).encode(), Err("file metadata too long"));
    let wire = br#"{"type":"session","message":{
        "type":"rpc_error","payload":{"requestId":"r","error":"gone"}
    }}"#;
    let error = file::decode_daemon(wire).unwrap();
    assert_eq!(error.request_id(), Some("r"));
    assert_eq!(error.subscription_id(), None);
}

#[test]
fn discovery_fields_enforce_distinct_byte_limits_and_alphabets() {
    let node = FederationNode {
        node_id: "A:_9".repeat(32),
        display_name: "🦀".repeat(32),
        role: NodeRole::Other,
        labels: ["a.0-".repeat(16)].into(),
        endpoint: None,
        protocol_version: "0.21".into(),
        discovered_at_ms: 0,
        expires_at_ms: 1,
    };
    assert_eq!(node.validate(), Ok(()));
    for (field, invalid) in [
        (
            "node_id",
            [String::new(), "a".repeat(129), "node/name".into()],
        ),
        ("label", [String::new(), "a".repeat(65), "A".into()]),
        (
            "display_name",
            [
                String::new(),
                node.display_name.clone() + "!",
                "a\nb".into(),
            ],
        ),
    ] {
        for value in invalid {
            let mut bad = node.clone();
            match field {
                "node_id" => bad.node_id = value,
                "label" => bad.labels = [value].into(),
                _ => bad.display_name = value,
            }
            assert_eq!(bad.validate(), Err(FederationError::InvalidField(field)));
        }
    }
}

#[test]
fn read_claims_require_distinct_nodes_and_a_half_open_window() {
    use FederationError::*;
    let mut claims = FederationCredentialClaims {
        credential_id: "id".into(),
        issuer_node_id: "host".into(),
        subject_node_id: "reader".into(),
        audience_node_id: "host".into(),
        grants: [ReadGrant::AgentRead].into(),
        not_before_ms: 10,
        expires_at_ms: 12,
    };
    for (now, expected) in [
        (9, Err(InvalidCredentialWindow)),
        (10, Ok(())),
        (11, Ok(())),
        (12, Err(ExpiredCredential)),
    ] {
        assert_eq!(claims.validate(now), expected);
    }
    claims.expires_at_ms = 10;
    assert_eq!(claims.validate(10), Err(InvalidCredentialWindow));
    claims.expires_at_ms = 12;
    claims.subject_node_id = claims.audience_node_id.clone();
    assert_eq!(claims.validate(10), Err(InvalidCredentialDirection));
    for (error, description) in [
        (InvalidExpiry, "invalid federation node expiry"),
        (
            InvalidCredentialWindow,
            "invalid federation credential window",
        ),
        (
            DuplicateNode("node".into()),
            "duplicate federation node snapshot",
        ),
        (
            ObservationInFuture("node".into()),
            "federation observation is in the future",
        ),
        (
            RecordNodeMismatch {
                record_id: "record".into(),
                expected_node_id: "node".into(),
            },
            "federation record node does not match snapshot",
        ),
    ] {
        assert_eq!(error.to_string(), description);
    }
}

#[test]
fn generated_host_patch_limits_count_utf16_units_and_keep_boolean_types() {
    let envelope = |patch: Value| {
        json!({"type":"session","message":{
            "type":"hosts.update.request","registrationId":"h","requestId":"r","patch":patch
        }})
    };
    let limit = "🦀".repeat(128);
    let metadata = json!({(limit.clone()): "🦀".repeat(2048)});
    let expected = envelope(json!({"label":limit,"metadata":metadata,"enabled":false}));
    let parsed = decode_client(expected.to_string().as_bytes()).unwrap();
    let encoded = encode_client(&parsed).unwrap();
    assert_eq!(serde_json::from_slice::<Value>(&encoded).unwrap(), expected);
    assert_eq!(decode_client(&encoded).unwrap(), parsed);
    for (field, bad) in [
        ("label", json!(limit.clone() + "x")),
        ("label", json!(false)),
        ("metadata", json!({(limit+"x"):"v"})),
        ("metadata", json!({"k":"🦀".repeat(2048)+"x"})),
        ("metadata", json!({"k":1})),
        ("enabled", Value::Null),
        ("enabled", json!("false")),
        ("connection", json!("")),
    ] {
        let frame = envelope(json!({(field):bad}));
        let err = decode_client(frame.to_string().as_bytes()).unwrap_err();
        assert!(err.to_string().contains(&format!("patch.{field}")), "{err}");
    }
}
