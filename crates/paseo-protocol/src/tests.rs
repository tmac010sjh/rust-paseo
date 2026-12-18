use super::*;
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
struct Golden {
    manifest: Value,
    fixtures: Vec<Positive>,
    negatives: Vec<Negative>,
}
#[derive(Deserialize)]
struct Positive {
    schema: String,
    case: String,
    input: Value,
    expected: Value,
}
#[derive(Deserialize)]
struct Negative {
    schema: String,
    case: String,
    input: Value,
}
fn golden() -> Golden {
    serde_json::from_str(include_str!("../tests/fixtures/golden.json")).unwrap()
}

// JSON has one number domain: serde's 1.0 and JSON.stringify's 1 are equivalent.
fn canonical_numbers(value: Value) -> Value {
    match value {
        Value::Number(ref number) => {
            let value = number.as_f64().unwrap();
            if value.fract() == 0.0 && value.abs() <= 9_007_199_254_740_991.0 {
                json!(value as i64)
            } else {
                value.into()
            }
        }
        Value::Array(values) => Value::Array(values.into_iter().map(canonical_numbers).collect()),
        Value::Object(values) => Value::Object(
            values
                .into_iter()
                .map(|(k, v)| (k, canonical_numbers(v)))
                .collect(),
        ),
        value => value,
    }
}

#[test]
fn original_zod_golden_values_round_trip() {
    let oracle = golden();
    assert_eq!(oracle.manifest["baseline"], PROTOCOL_BASELINE_VERSION);
    assert_eq!(oracle.manifest["oracle_zod_version"], ORACLE_ZOD_VERSION);
    assert_eq!(
        oracle.manifest["string_length_unit"],
        ORACLE_STRING_LENGTH_UNIT
    );
    assert_eq!(oracle.manifest["positive_fixtures"], oracle.fixtures.len());
    let mut failures = Vec::new();
    for fixture in oracle.fixtures {
        let before = schema::normalization_count();
        let result = generated::fixture_round_trip(&fixture.schema, fixture.input);
        assert!(
            schema::normalization_count() - before <= 1,
            "{}/{} normalized nested wire types again",
            fixture.schema,
            fixture.case,
        );
        match result {
            Ok(actual) => {
                if canonical_numbers(actual) != canonical_numbers(fixture.expected) {
                    failures.push(format!(
                        "{}/{}: different canonical output",
                        fixture.schema, fixture.case
                    ));
                }
            }
            Err(error) => failures.push(format!("{}/{}: {error}", fixture.schema, fixture.case)),
        }
    }
    assert!(
        failures.is_empty(),
        "{} golden mismatches:\n{}",
        failures.len(),
        failures
            .iter()
            .take(20)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}

#[test]
fn nested_wire_types_normalize_once_and_standalone_decoding_still_validates() {
    let item = json!({
        "type":"tool_call", "callId":"c", "name":"extension", "status":"failed",
        "detail":{"type":"unknown", "input":{"__proto__":"strip", "nested":{"__proto__":"opaque"}}, "output":[true, null]},
        "error":{"__proto__":"strip", "code":"failure"},
        "agentMessage":{"event":"message", "sender":{"id":"sender"}, "text":"hello"},
    });
    let event = json!({"type":"timeline", "provider":"pi", "item":item});
    let frame = json!({"type":"session", "message":{"type":"agent_stream", "payload":{
        "agentId":"a", "timestamp":"2026-01-02T03:04:05Z", "seq":1.0, "event":event,
    }}});
    let before = schema::normalization_count();
    let decoded = decode_daemon(&serde_json::to_vec(&frame).unwrap()).unwrap();
    assert_eq!(schema::normalization_count() - before, 1);
    let normalized = serde_json::to_value(decoded).unwrap();
    let nested = &normalized["message"]["payload"]["event"]["item"];
    assert_eq!(normalized["message"]["payload"]["seq"], 1);
    assert_eq!(nested["error"], json!({"code":"failure"}));
    assert_eq!(
        nested["detail"]["input"],
        json!({"nested":{"__proto__":"opaque"}})
    );

    let before = schema::normalization_count();
    let standalone: AgentTimelineItem = serde_json::from_value(item.clone()).unwrap();
    assert_eq!(schema::normalization_count() - before, 1);
    assert_eq!(serde_json::to_value(standalone).unwrap(), *nested);

    // Successful/failed enclosing parses must never disable a later standalone
    // check. Test both entry points on separate threads as well as this thread.
    let mut invalid = item;
    invalid["callId"] = Value::Null;
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let invalid = &invalid;
            scope.spawn(move || {
                assert!(serde_json::from_value::<AgentTimelineItem>(invalid.clone()).is_err());
                assert!(
                    serde_json::from_value::<AgentTimelineItemVariant4Failed>(invalid.clone())
                        .is_err()
                );
            });
        }
    });
    assert!(serde_json::from_value::<AgentTimelineItem>(invalid).is_err());
}

#[test]
fn normalized_untagged_unions_keep_opaque_fallbacks_for_unsafe_integers() {
    for speaker_id in [
        json!(9_007_199_254_740_992_i64),
        json!(-9_007_199_254_740_992_i64),
    ] {
        let value = json!({"provider":"local", "speakerId":speaker_id, "future":true});
        let before = schema::normalization_count();
        let parsed: MutableDaemonConfigPatchFeaturesVoiceModeTts =
            serde_json::from_value(value.clone()).unwrap();
        assert_eq!(schema::normalization_count() - before, 1);
        assert!(matches!(
            parsed,
            MutableDaemonConfigPatchFeaturesVoiceModeTts::Variant3(_)
        ));
        assert_eq!(serde_json::to_value(parsed).unwrap(), value);
    }
    let typed: MutableDaemonConfigPatchFeaturesVoiceModeTts = serde_json::from_value(json!({
        "provider":"local", "speakerId":9_007_199_254_740_991_i64,
    }))
    .unwrap();
    assert!(matches!(
        typed,
        MutableDaemonConfigPatchFeaturesVoiceModeTts::Variant1(_)
    ));
}

#[test]
fn legacy_v018_envelopes_decode_except_documented_upstream_string_tightening() {
    let legacy: Golden =
        serde_json::from_str(include_str!("../tests/fixtures/legacy-v018.json")).unwrap();
    assert_eq!(legacy.manifest["baseline"], PROTOCOL_LEGACY_VERSION);
    let mut failures = Vec::new();
    for fixture in legacy.fixtures {
        let result = match fixture.schema.as_str() {
            "ClientMessage" => serde_json::from_value::<ClientMessage>(fixture.input).map(|_| ()),
            "DaemonMessage" => serde_json::from_value::<DaemonMessage>(fixture.input).map(|_| ()),
            "ClientSessionMessage" => {
                serde_json::from_value::<ClientSessionMessage>(fixture.input).map(|_| ())
            }
            "DaemonSessionMessage" => {
                serde_json::from_value::<DaemonSessionMessage>(fixture.input).map(|_| ())
            }
            _ => continue,
        };
        if let Err(error) = result {
            failures.push(format!("{}/{}: {error}", fixture.schema, fixture.case));
        }
    }
    // Zod changed string units from code points (0.18) to UTF-16 (0.21).
    // These two synthetic host-label boundaries are rejected by the real new
    // oracle too; record the upstream tightening instead of silently weakening
    // the current wire validator. Runtime version adaptation remains separate.
    assert_eq!(
        failures.len(),
        2,
        "unexpected legacy incompatibilities: {failures:?}"
    );
    assert!(failures[0].starts_with("ClientSessionMessage/unicode-label-129:"));
    assert!(failures[1].starts_with("ClientSessionMessage/unicode-label-256:"));
}

#[test]
fn original_zod_negative_values_are_rejected() {
    let oracle = golden();
    assert_eq!(oracle.manifest["negative_fixtures"], oracle.negatives.len());
    let mut failures = Vec::new();
    for fixture in oracle.negatives {
        if generated::fixture_round_trip(&fixture.schema, fixture.input).is_ok() {
            failures.push(format!("{}/{}", fixture.schema, fixture.case));
        }
    }
    assert!(
        failures.is_empty(),
        "accepted {} invalid fixtures:\n{}",
        failures.len(),
        failures
            .iter()
            .take(20)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}

#[test]
fn core_message_manifest_and_checked_byte_codecs_cover_every_tag() {
    let oracle = golden();
    assert_eq!(
        json!(ClientSessionMessage::WIRE_TYPES),
        oracle.manifest["client_session_types"]
    );
    assert_eq!(
        json!(DaemonSessionMessage::WIRE_TYPES),
        oracle.manifest["daemon_session_types"]
    );
    for (name, types) in [
        ("ClientMessage", ClientSessionMessage::WIRE_TYPES),
        ("DaemonMessage", DaemonSessionMessage::WIRE_TYPES),
    ] {
        for tag in types {
            for size in ["minimal", "populated"] {
                let case = format!("{tag}-{size}-envelope");
                let fixture = oracle
                    .fixtures
                    .iter()
                    .find(|fixture| fixture.schema == name && fixture.case == case)
                    .unwrap_or_else(|| panic!("missing upstream fixture {name}/{case}"));
                let input = serde_json::to_vec(&fixture.input).unwrap();
                let encoded = if name == "ClientMessage" {
                    let message = decode_client(&input).unwrap();
                    assert_eq!(message.wire_type(), "session");
                    assert_eq!(message.as_session().unwrap().wire_type(), *tag);
                    let encoded = encode_client(&message).unwrap();
                    assert_eq!(decode_client(&encoded).unwrap(), message);
                    encoded
                } else {
                    let message = decode_daemon(&input).unwrap();
                    assert_eq!(message.wire_type(), "session");
                    assert_eq!(message.as_session().unwrap().wire_type(), *tag);
                    let encoded = encode_daemon(&message).unwrap();
                    assert_eq!(decode_daemon(&encoded).unwrap(), message);
                    encoded
                };
                assert_eq!(
                    canonical_numbers(serde_json::from_slice(&encoded).unwrap()),
                    canonical_numbers(fixture.expected.clone()),
                    "{name}/{case}"
                );
            }
        }
    }
}

#[test]
fn hello_auth_and_frame_boundaries() {
    for auth in [
        json!({"kind":"password", "password":"test-only"}),
        json!({"kind":"localCredential", "token":"test-only"}),
    ] {
        let hello = json!({"type":"hello", "clientId":"test-cli", "clientType":"cli", "protocolVersion":1, "auth":auth});
        let client: ClientMessage = serde_json::from_value(hello.clone()).unwrap();
        assert!(matches!(client, ClientMessage::Hello(_)));
        assert_eq!(serde_json::to_value(client).unwrap(), hello);
    }
    for input in [
        json!({"type":"hello", "clientId":"", "clientType":"cli", "protocolVersion":1}),
        json!({"type":"hello", "clientId":"cli", "clientType":"other", "protocolVersion":1}),
        json!({"type":"hello", "clientId":"cli", "clientType":"cli", "protocolVersion":1.5}),
        json!({"type":"hello", "clientId":"cli", "clientType":"cli", "protocolVersion":1, "auth":{"kind":"password","token":"wrong-shape"}}),
        json!({"type":"project.list.request","requestId":"r"}),
        json!({"type":"session","message":{"type":"future.request"}}),
    ] {
        assert!(serde_json::from_value::<ClientMessage>(input).is_err());
    }
    let request: ClientSessionMessage =
        serde_json::from_value(json!({"type":"project.list.request","requestId":"r"})).unwrap();
    let envelope = ClientMessage::session(request);
    let encoded = encode_client(&envelope).unwrap();
    assert_eq!(decode_client(&encoded).unwrap(), envelope);
    assert!(envelope.as_session().is_some());
}

#[test]
fn optional_null_and_required_nullable_are_distinct() {
    // Missing optional strings survive as missing; required-but-nullable fields
    // in snapshots and responses must still be present.
    let base = json!({"type":"fetch_agent_request","requestId":"r","agentId":"agent"});
    let request: ClientSessionMessage = serde_json::from_value(base).unwrap();
    assert!(matches!(
        request,
        ClientSessionMessage::FetchAgentRequest(_)
    ));
    for value in [Value::Null, json!(1), json!(false)] {
        assert!(
            serde_json::from_value::<ClientSessionMessage>(
                json!({"type":"fetch_agent_request","requestId":"r","agentId":value})
            )
            .is_err()
        );
    }
    let base = json!({"type":"hosts.update.request", "requestId":"r", "registrationId":"host", "patch":{}});
    let omitted: ClientSessionMessage = serde_json::from_value(base.clone()).unwrap();
    let mut explicit = base;
    explicit["patch"]["label"] = Value::Null;
    let nullable: ClientSessionMessage = serde_json::from_value(explicit.clone()).unwrap();
    assert_ne!(omitted, nullable);
    assert_eq!(serde_json::to_value(nullable).unwrap(), explicit);
}

#[test]
fn string_lengths_follow_oracle_unicode_rules_and_integer_lexemes_are_accepted() {
    let hello = br#"{"type":"hello","clientId":"cli","clientType":"cli","protocolVersion":1e0}"#;
    let decoded = decode_client(hello).unwrap();
    assert_eq!(serde_json::to_value(decoded).unwrap()["protocolVersion"], 1);
    for count in [128, 129, 256, 257] {
        let value = json!({"type":"hosts.update.request","requestId":"r","registrationId":"h","patch":{"label":"😀".repeat(count)}});
        assert_eq!(
            serde_json::from_value::<ClientSessionMessage>(value).is_ok(),
            count
                <= if ORACLE_STRING_LENGTH_UNIT == "utf16" {
                    128
                } else {
                    256
                }
        );
    }
}

#[test]
fn unknown_extensions_follow_upstream_strip_and_passthrough_rules() {
    let input = json!({"type":"hello","clientId":"cli","clientType":"cli","protocolVersion":1,"unknown":"stripped","capabilities":{"future_capability":{"enabled":true}}});
    let value =
        serde_json::to_value(serde_json::from_value::<ClientMessage>(input).unwrap()).unwrap();
    assert!(value.get("unknown").is_none());
    assert_eq!(
        value["capabilities"]["future_capability"],
        json!({"enabled":true})
    );
    let status = json!({"type":"session","message":{"type":"status","payload":{"status":"future_status","nested":{"forward":true}}}});
    let message = decode_daemon(&serde_json::to_vec(&status).unwrap()).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&encode_daemon(&message).unwrap()).unwrap(),
        status
    );
}

#[test]
fn integer_bounds_and_default_values_match_zod() {
    for limit in [0, 1, 200, 201, -1] {
        let input = json!({"type":"fetch_agents_request","requestId":"r","page":{"limit":limit}});
        assert_eq!(
            serde_json::from_value::<ClientSessionMessage>(input).is_ok(),
            (1..=200).contains(&limit)
        );
    }
    let capture = json!({"type":"capture_terminal_request","terminalId":"t","requestId":"r"});
    let parsed: ClientSessionMessage = serde_json::from_value(capture).unwrap();
    assert_eq!(serde_json::to_value(parsed).unwrap()["stripAnsi"], true);
    let create = json!({"type":"create_agent_request","requestId":"r","config":{"provider":"pi/xc","cwd":"/tmp/isolated"}});
    let parsed: ClientSessionMessage = serde_json::from_value(create).unwrap();
    assert_eq!(serde_json::to_value(parsed).unwrap()["labels"], json!({}));
}

#[test]
fn unknown_json_values_still_require_their_object_key() {
    let request = json!({"type":"set_agent_feature_request", "agentId":"a", "featureId":"feature", "requestId":"r", "value":null});
    assert!(serde_json::from_value::<ClientSessionMessage>(request.clone()).is_ok());
    let mut missing = request;
    missing.as_object_mut().unwrap().remove("value");
    let error = serde_json::from_value::<ClientSessionMessage>(missing)
        .unwrap_err()
        .to_string();
    assert!(error.contains("$.value"));
}

#[test]
fn checked_encoding_rejects_invalid_rust_constructed_values() {
    let mut message = decode_client(
        br#"{"type":"hello","clientId":"cli","clientType":"cli","protocolVersion":1}"#,
    )
    .unwrap();
    if let ClientMessage::Hello(hello) = &mut message {
        hello.protocol_version = i64::MAX;
    } else {
        panic!("expected hello");
    }
    assert!(encode_client(&message).is_err());
}

#[test]
fn validation_errors_do_not_echo_credentials() {
    let invalid = br#"{"type":"hello","clientId":"x","clientType":"cli","protocolVersion":1,"auth":{"kind":"password","password":{"secret":"must-not-appear"}}}"#;
    let error = decode_client(invalid).unwrap_err().to_string();
    assert!(error.contains("auth.password"));
    assert!(!error.contains("must-not-appear"));
}
