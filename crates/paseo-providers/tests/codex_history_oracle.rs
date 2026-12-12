use paseo_providers::{CodexCodec, contract::*};
use serde_json::{Value, json};

fn initialized() -> CodexCodec {
    let mut codec = CodexCodec::new();
    let spec = SessionSpec::new(ProviderKind::Codex, "/unused/offline", "/isolated/project");
    codec.start(&spec).unwrap();
    codec.on_frame(json!({"id":1,"result":{}})).unwrap();
    codec
        .on_frame(json!({"id":2,"result":{"thread":{"id":"source"}}}))
        .unwrap();
    codec
}

#[test]
fn released_reader_mapper_and_index_match_without_native_side_effects() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/codex-history-oracle.json"
    ))
    .unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 51);
    for case in cases {
        let input = &case["input"];
        let mut codec = initialized();
        let mut actions = codec
            .on_command(Command::ReadPromptHistory { request_id: 99 })
            .unwrap();
        let mut calls = vec![];
        let mut page = 0;
        let mut result = None;
        for _ in 0..20 {
            let mut next = vec![];
            for action in actions {
                match action {
                    Action::WriteJson(frame) => {
                        let method = frame["method"].as_str().unwrap();
                        let params = &frame["params"];
                        assert!(matches!(method, "thread/read" | "thread/items/list"));
                        let index = calls.len();
                        calls.push(json!({"method":method,"params":params}));
                        let reply = if method == "thread/read" {
                            if params["includeTurns"] == false {
                                input["metadata"].clone()
                            } else {
                                input["legacy"].clone()
                            }
                        } else {
                            let reply = input["pages"][page].clone();
                            page += 1;
                            reply
                        };
                        let response = if input["failAt"].as_u64() == Some(index as u64) {
                            json!({"id":frame["id"],"error":{"code":-32000,"message":"private synthetic error"}})
                        } else {
                            json!({"id":frame["id"],"result":reply})
                        };
                        next.extend(codec.on_frame(response).unwrap());
                    }
                    Action::PromptHistoryComplete {
                        request_id,
                        result: value,
                    } => {
                        assert_eq!(request_id, 99);
                        result = Some(value);
                    }
                    other => panic!("unexpected action {}: {other:?}", input["name"]),
                }
            }
            actions = next;
            if result.is_some() {
                break;
            }
        }
        let result = result.unwrap_or_else(|| panic!("no complete index {}", input["name"]));
        assert_eq!(
            calls,
            case["output"]["calls"].as_array().unwrap().clone(),
            "{}",
            input["name"]
        );
        assert_eq!(
            result.is_err(),
            case["output"]["error"] == true,
            "{}",
            input["name"]
        );
        match result {
            Ok(history) => {
                assert_eq!(
                    serde_json::to_value(history.prompts).unwrap(),
                    case["output"]["prompts"],
                    "{}",
                    input["name"]
                );
                assert_eq!(
                    serde_json::to_value(history.replay_prompt_ids).unwrap(),
                    case["output"]["replayPromptIds"],
                    "{}",
                    input["name"]
                );
            }
            Err(error) => assert_eq!(error, PromptHistoryFailure::Unavailable),
        }
        assert_eq!(codec.thread_id(), Some("source"));
        assert_eq!(codec.pending_count(), 0);
    }
}

fn history_result(legacy: Value) -> PromptHistoryResult {
    let mut codec = initialized();
    let request = codec
        .on_command(Command::ReadPromptHistory { request_id: 5 })
        .unwrap();
    assert!(matches!(request.as_slice(), [Action::WriteJson(_)]));
    codec
        .on_frame(json!({"id":3,"result":{"thread":{}}}))
        .unwrap();
    let actions = codec.on_frame(json!({"id":4,"result":legacy})).unwrap();
    match actions.into_iter().next().unwrap() {
        Action::PromptHistoryComplete { result, .. } => result,
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn budgets_reject_complete_container_index_and_duplicate_turn_growth() {
    assert!(history_result(json!({"thread":{"turns":vec![json!({});65537]}})).is_err());
    assert!(history_result(json!({"thread":{"turns":[{"items":(0..65537).map(|_| Value::Null).collect::<Vec<_>>() }]}})).is_err());
    assert!(history_result(json!({"thread":{"turns":[{"items":(0..8193).map(|i| json!({"type":"userMessage","id":format!("m{i}")})).collect::<Vec<_>>() }]}})).is_err());
    let items: Vec<_> = (0..2200)
        .map(|i| json!({"type":"userMessage","id":format!("m{i}{}", "x".repeat(900))}))
        .collect();
    // Replay fits under 4 MiB for both copies. Only updating existing IDs
    // to 1024-byte turns crosses the independent global index byte cap.
    assert!(history_result(json!({"thread":{"turns":[{"items":items.iter().flat_map(|item| [item.clone(),item.clone()]).collect::<Vec<_>>()},{"id":"t".repeat(1024),"items":items.into_iter().rev().collect::<Vec<_>>()}]}})).is_err());
    let repeated: Vec<_> = (0..8193)
        .map(|i| json!({"type":"userMessage","id":format!("m{}",i%2)}))
        .collect();
    assert!(history_result(json!({"thread":{"turns":[{"items":repeated}]}})).is_err());
    assert!(history_result(json!({"thread":{"turns":[{"id":"t1","items":[{"type":"userMessage","id":"m".repeat(1025)}]}]}})).is_err());
}

#[test]
fn unsupported_codecs_reject_history_without_writing_or_changing_state() {
    for (mut codec, provider) in [
        (
            Box::new(paseo_providers::ClaudeCodec::new()) as Box<dyn Codec>,
            ProviderKind::Claude,
        ),
        (
            Box::new(paseo_providers::AntigravityCodec::new()) as Box<dyn Codec>,
            ProviderKind::Antigravity,
        ),
    ] {
        codec
            .start(&SessionSpec::new(
                provider,
                "/unused/offline",
                "/isolated/project",
            ))
            .unwrap();
        let actions = codec
            .on_command(Command::ReadPromptHistory { request_id: 88 })
            .unwrap();
        assert_eq!(
            actions,
            vec![Action::PromptHistoryComplete {
                request_id: 88,
                result: Err(PromptHistoryFailure::Unsupported)
            }]
        );
    }
}
