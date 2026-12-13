use paseo_providers::{CodexCodec, contract::*};
use serde_json::{Value, json};

fn initialized(user_agent: &str) -> CodexCodec {
    let mut codec = CodexCodec::new();
    let mut spec = SessionSpec::new(ProviderKind::Codex, "/unused/offline", "/isolated/project");
    spec.model = Some("test-model".into());
    codec.start(&spec).unwrap();
    codec
        .on_frame(json!({"id":1,"result":{"userAgent":user_agent}}))
        .unwrap();
    codec
        .on_frame(json!({"id":2,"result":{"thread":{"id":"source"}}}))
        .unwrap();
    codec
}

#[test]
fn released_codex_rewind_calls_cuts_and_failure_boundaries_match() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/codex-rewind-oracle.json"
    ))
    .unwrap();
    let mut checked = 0;
    for case in fixture["cases"].as_array().unwrap() {
        let input = &case["input"];
        if input["fail"] == "bind"
            || (input["fail"] == "metadata" && input["rollbackAvailable"] == false)
        {
            continue;
        } // manager bind/history-read failures are a separate stage
        let mut codec = initialized(if input["rollbackAvailable"] == true {
            "codex/0.155.0"
        } else {
            "codex/0.156.0"
        });
        let mut actions = codec
            .on_command(Command::RewindConversation {
                request_id: 9,
                message_id: input["target"].as_str().unwrap().into(),
            })
            .unwrap();
        let mut calls = vec![];
        let mut final_result = None;
        let mut forked = false;
        for _ in 0..15 {
            let mut next = vec![];
            for action in actions {
                match action {
                    Action::WriteJson(frame) => {
                        let method = frame["method"].as_str().unwrap();
                        let params = frame["params"].clone();
                        let stage = match method {
                            "thread/fork" => "fork",
                            "thread/rollback" => "rollback",
                            _ => "metadata",
                        };
                        if stage != "metadata" {
                            calls.push(json!({"method":method,"params":params}));
                        }
                        let result = if input["malformed"] == stage {
                            json!({"thread":{"id":42}})
                        } else {
                            match method {
                                "thread/read" if params["includeTurns"] == false => {
                                    json!({"thread":{"historyMode":input["historyMode"]}})
                                }
                                "thread/read" => {
                                    json!({"thread":{"turns":input["messages"].as_array().unwrap().iter().map(|p| {
                                let mut turn = json!({"items":[{"type":"userMessage","id":p["messageId"]}]});
                                if !p["turnId"].is_null() { turn["id"] = p["turnId"].clone(); }
                                turn
                            }).collect::<Vec<_>>()}})
                                }
                                "thread/items/list" => {
                                    json!({"data":input["messages"].as_array().unwrap().iter().map(|p|json!({"turnId":p["turnId"],"item":{"type":"userMessage","id":p["messageId"]}})).collect::<Vec<_>>(),"nextCursor":null})
                                }
                                "thread/fork" => {
                                    forked = true;
                                    json!({"thread":{"id":"forked"},"model":"test-model","modelProvider":"offline","serviceTier":null,"cwd":"/isolated/project","approvalPolicy":"on-request","approvalsReviewer":"user","sandbox":{}})
                                }
                                "thread/rollback" => json!({"thread":{"id":"forked"}}),
                                _ => panic!("unexpected method"),
                            }
                        };
                        let response = if input["fail"] == stage {
                            json!({"id":frame["id"],"error":{"code":-32000,"message":"private native failure"}})
                        } else {
                            json!({"id":frame["id"],"result":result})
                        };
                        next.extend(codec.on_frame(response).unwrap());
                    }
                    Action::RewindComplete { request_id, result } => {
                        assert_eq!(request_id, 9);
                        final_result = Some(result);
                    }
                    other => panic!("unexpected action {other:?}"),
                }
            }
            actions = next;
            if final_result.is_some() {
                break;
            }
        }
        let result = final_result.unwrap_or_else(|| panic!("no result {}", input["name"]));
        let expected_calls: Vec<_> = case["output"]["calls"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|call| call["method"] != "thread/read" && call["method"] != "bind")
            .cloned()
            .collect();
        // Targets with no native turn are rejected when reading paginated history;
        // the published helper also rejects them before a fork.
        if input["fail"] != "metadata" {
            assert_eq!(calls, expected_calls, "{}", input["name"]);
        }
        assert_eq!(
            result.is_err(),
            case["output"]["error"] == true,
            "{}",
            input["name"]
        );
        match result {
            Ok(result) => {
                assert_eq!(
                    serde_json::to_value(result.cut).unwrap(),
                    case["output"]["cut"],
                    "{}",
                    input["name"]
                );
                assert_eq!(result.persistence.native_id, "forked");
                assert_eq!(codec.thread_id(), Some("forked"));
                assert!(forked);
            }
            Err(error) => {
                assert_eq!(error, RewindFailure::NotApplied);
                assert_eq!(codec.thread_id(), Some("source"));
            }
        }
        assert_eq!(codec.pending_count(), 0);
        checked += 1;
    }
    assert_eq!(checked, 36);
}
