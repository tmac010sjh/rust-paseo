//! Exercise the public crate from a consumer's perspective, including values
//! assembled by a daemon/CLI rather than only values decoded from fixtures.
use paseo_protocol::*;
use serde_json::{Value, json};

#[test]
fn cli_can_construct_a_typed_hello_and_project_request() {
    let hello = ClientMessage::Hello(Box::new(Hello {
        r#type: HelloType::Hello,
        session_permissions: Optional::Missing,
        routed: Optional::Missing,
        host_link: Optional::Missing,
        client_info: Optional::Missing,
        producer: Optional::Missing,
        client_id: "isolated-test-cli".into(),
        client_type: WSClientType::Cli,
        protocol_version: 1,
        auth: HelloAuth::LocalCredential(Box::new(HelloAuthLocalCredential {
            kind: HelloAuthLocalCredentialKind::LocalCredential,
            token: "test-only-local-credential".into(),
        }))
        .into(),
        app_version: Optional::Missing,
        capabilities: Optional::Missing,
    }));
    let encoded = encode_client(&hello).unwrap();
    assert_eq!(decode_client(&encoded).unwrap(), hello);
    assert_eq!(
        serde_json::from_slice::<Value>(&encoded).unwrap(),
        json!({
            "type": "hello",
            "clientId": "isolated-test-cli",
            "clientType": "cli",
            "protocolVersion": 1,
            "auth": {"kind": "localCredential", "token": "test-only-local-credential"}
        })
    );

    let request = ClientMessage::session(ClientSessionMessage::ProjectListRequest(Box::new(
        ProjectListRequest {
            r#type: ProjectListRequestType::ProjectListRequest,
            request_id: "request-1".into(),
            sync: Optional::Missing,
        },
    )));
    let encoded = encode_client(&request).unwrap();
    assert_eq!(decode_client(&encoded).unwrap(), request);
    assert_eq!(
        serde_json::from_slice::<Value>(&encoded).unwrap(),
        json!({"type":"session", "message":{"type":"project.list.request", "requestId":"request-1"}})
    );
}

#[test]
fn daemon_can_construct_a_response_with_omitted_and_null_fields() {
    let response = DaemonMessage::session(DaemonSessionMessage::ListTerminalsResponse(Box::new(
        ListTerminalsResponse {
            r#type: ListTerminalsResponseType::ListTerminalsResponse,
            payload: ListTerminalsResponsePayload {
                cwd: Optional::Missing,
                request_id: "request-2".into(),
                terminals: vec![TerminalInfo {
                    id: "terminal-1".into(),
                    name: "shell".into(),
                    created_at: Nullable::Null.into(),
                    is_script: Optional::Missing,
                    cwd: "/tmp/schema-only".to_owned().into(),
                    workspace_id: Optional::Missing,
                    title: Optional::Missing,
                    activity: Nullable::Null.into(),
                }],
            },
        },
    )));
    let encoded = encode_daemon(&response).unwrap();
    assert_eq!(decode_daemon(&encoded).unwrap(), response);
    assert_eq!(
        serde_json::from_slice::<Value>(&encoded).unwrap(),
        json!({
            "type":"session", "message": {
                "type":"list_terminals_response", "payload": {
                    "requestId":"request-2", "terminals":[{
                        "id":"terminal-1", "name":"shell", "cwd":"/tmp/schema-only",
                        "createdAt":null, "activity":null
                    }]
                }
            }
        })
    );
}

#[test]
fn terminal_input_preserves_control_characters_and_multilingual_text() {
    let text = "printf '你好 😀 e\u{0301}'\r\n\u{001b}[A\u{0000}";
    let input = ClientMessage::session(ClientSessionMessage::TerminalInput(Box::new(
        TerminalInput {
            r#type: TerminalInputType::TerminalInput,
            terminal_id: "terminal-1".into(),
            message: TerminalInputMessage::Input(Box::new(TerminalInputMessageInput {
                r#type: TerminalInputMessageInputType::Input,
                data: text.into(),
            })),
        },
    )));
    let encoded = encode_client(&input).unwrap();
    let decoded = decode_client(&encoded).unwrap();
    let Some(ClientSessionMessage::TerminalInput(terminal)) = decoded.as_session() else {
        panic!("expected terminal_input");
    };
    let TerminalInputMessage::Input(input) = &terminal.message else {
        panic!("expected terminal input data");
    };
    assert_eq!(input.data, text);
    assert_eq!(
        serde_json::from_slice::<Value>(&encoded).unwrap()["message"]["message"]["data"],
        text
    );
}

#[test]
fn byte_codecs_require_exactly_one_complete_json_frame() {
    let invalid_frames: &[&[u8]] = &[
        b"",
        b" \r\n\t ",
        b"null",
        b"[]",
        b"true",
        b"{}",
        br#"{"type":null}"#,
        br#"{"type":1}"#,
        br#"{"type":"unrecognized"}"#,
        br#"{"type":"session"}"#,
        br#"{"type":"session","message":null}"#,
        br#"{"type":"session","message":[]}"#,
        br#"{"type":"session","message":{"type":"future.rpc"}}"#,
        b"{\"type\":\"ping\"",
        b"{\"type\":\"pong\"",
        br#"{"type":"ping"} {"type":"ping"}"#,
        br#"{"type":"pong"} {"type":"pong"}"#,
        b"{\"type\":\"hello\",\"clientId\":\"\xff\",\"clientType\":\"cli\",\"protocolVersion\":1}",
    ];
    for (index, frame) in invalid_frames.iter().enumerate() {
        assert!(
            decode_client(frame).is_err(),
            "client accepted invalid frame {index}"
        );
        assert!(
            decode_daemon(frame).is_err(),
            "daemon accepted invalid frame {index}"
        );
    }
    assert!(decode_client(b" \r\n {\"type\":\"ping\"} \t ").is_ok());
    assert!(decode_daemon(b" \r\n {\"type\":\"pong\"} \t ").is_ok());
}

#[test]
fn frame_directions_and_handshake_rejections_remain_distinct() {
    let hello = br#"{"type":"hello","clientId":"cli","clientType":"cli","protocolVersion":1}"#;
    let rejected = DaemonMessage::HelloRejected(Box::new(HelloRejected {
        r#type: HelloRejectedType::HelloRejected,
        reason: "password_required".into(),
        accepts: vec!["password".into()].into(),
        message: Optional::Missing,
    }));
    let encoded = encode_daemon(&rejected).unwrap();
    assert_eq!(decode_daemon(&encoded).unwrap(), rejected);
    assert!(decode_client(&encoded).is_err());
    assert!(decode_daemon(hello).is_err());
    assert!(decode_client(br#"{"type":"pong"}"#).is_err());
    assert!(decode_daemon(br#"{"type":"ping"}"#).is_err());

    // The tunnel negotiation has its own exported union, outside DaemonMessage.
    let tunnel = br#"{"type":"tunnel_error","code":"test_error","message":"test only"}"#;
    assert!(serde_json::from_slice::<TunnelHandshakeResponse>(tunnel).is_ok());
    assert!(decode_daemon(tunnel).is_err());
}
