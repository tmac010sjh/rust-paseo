use paseo_storage::{TimelineEntry, TimelineRetirement, TimelineRow, timeline_reduce::Projection};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

fn stable(value: &Value) -> Value {
    match value {
        Value::Array(values) => Value::Array(values.iter().map(stable).collect()),
        Value::Object(fields) => {
            let mut keys: Vec<_> = fields.keys().collect();
            keys.sort();
            Value::Object(
                keys.into_iter()
                    .map(|key| (key.clone(), stable(&fields[key])))
                    .collect(),
            )
        }
        _ => value.clone(),
    }
}
fn entry(seq: u64, shared: bool) -> TimelineEntry {
    serde_json::from_value(json!({"timestamp":"2026-01-01T00:00:00.000Z","provider":"pi","turnId":if shared {"shared-turn".into()}else{format!("t-{seq}")},"item":{"type":"assistant_message","messageId":if shared {"shared-message".into()}else{format!("m-{seq}")},"text":if shared {"x".repeat(32768)}else{"中🦀".repeat(3400)}}})).unwrap()
}
fn tool(status: &str) -> TimelineEntry {
    serde_json::from_value(json!({"timestamp":"2026-01-01T00:00:00.000Z","provider":"pi","turnId":"tool-turn","item":{"type":"tool_call","callId":"stable-call","name":"offline-shell","status":status,"error":null,"detail":{"type":"unknown","input":{"text":"x".repeat(24000)},"output":null}}})).unwrap()
}
#[test]
fn released_node_large_body_projection_matches_all_24_page_digests() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/payload-oracle.json"
    ))
    .unwrap();
    let mut pages = 0;
    for case in fixture["cases"].as_array().unwrap() {
        let shared = case["name"] == "merged-assistant-larger-than-resident-budget";
        let mut view = Projection::new("pi".into());
        if shared {
            for seq in 1..=180 {
                view.append(&TimelineRow {
                    seq,
                    entry: entry(seq, true),
                })
                .unwrap();
            }
        } else {
            view.append(&TimelineRow {
                seq: 1,
                entry: tool("running"),
            })
            .unwrap();
            for seq in 2..=221 {
                view.append(&TimelineRow {
                    seq,
                    entry: entry(seq, false),
                })
                .unwrap();
            }
            view.append(&serde_json::from_value(json!({"seq":222,"timestamp":"2026-01-01T00:00:00.000Z","provider":"pi","turnId":"target-turn","item":{"type":"user_message","messageId":"target","text":"target"}})).unwrap()).unwrap();
        }
        let pinned = view.clone();
        for state in case["states"].as_array().unwrap() {
            match state["action"]["kind"].as_str().unwrap() {
                "update" => view
                    .append(&TimelineRow {
                        seq: 223,
                        entry: tool("completed"),
                    })
                    .unwrap(),
                "retirement" => {
                    view.retire(&TimelineRetirement {
                        seq: 224,
                        retire_from_seq: 222,
                        applied_after_seq: 223,
                        intent_id: "retire".into(),
                    })
                    .unwrap();
                }
                "seed" => (),
                other => panic!("unknown action {other}"),
            }
            assert!(view.bytes() <= 4 * 1024 * 1024);
            assert_eq!(
                json!({"seq":view.head(),"size":view.size(),"retirementCount":view.retirement_count()}),
                state["head"]
            );
            for page in state["pages"].as_array().unwrap() {
                let options = &page["options"];
                let cursor = options["cursor"]["seq"].as_u64();
                let reset = cursor.is_some_and(|seq| seq > view.head());
                let actual = view
                    .select(
                        if reset {
                            "tail"
                        } else {
                            options["direction"].as_str().unwrap()
                        },
                        if reset { None } else { cursor },
                        options["limit"].as_u64().unwrap() as usize,
                        false,
                        view.head(),
                        16 * 1024 * 1024,
                    )
                    .unwrap();
                let raw = view
                    .select_raw(
                        if reset {
                            "tail"
                        } else {
                            options["direction"].as_str().unwrap()
                        },
                        if reset { None } else { cursor },
                        options["limit"].as_u64().unwrap() as usize,
                        false,
                        view.head(),
                        16 * 1024 * 1024,
                    )
                    .unwrap();
                let raw_digest = format!(
                    "{:x}",
                    Sha256::digest(serde_json::to_vec(&stable(&json!(raw.entries))).unwrap())
                );
                assert_eq!(
                    raw_digest, page["result"]["entriesSha256"],
                    "{} raw {options}",
                    case["name"]
                );
                let digest = format!(
                    "{:x}",
                    Sha256::digest(serde_json::to_vec(&stable(&json!(actual.entries))).unwrap())
                );
                // Independently compare immutable raw selection and public served content.
                let mut expected = page["result"].clone();
                let served = expected
                    .as_object_mut()
                    .unwrap()
                    .remove("servedEntriesSha256")
                    .unwrap_or_else(|| expected["entriesSha256"].clone());
                expected["entriesSha256"] = served;
                assert_eq!(
                    json!({"entriesSha256":digest,"anchors":actual.entries.iter().map(|row|row["seqStart"].clone()).collect::<Vec<_>>(),"start":actual.start,"end":actual.end,"hasOlder":actual.has_older,"hasNewer":actual.has_newer,"retirements":actual.retirements}),
                    expected,
                    "{} {options}",
                    case["name"]
                );
                pages += 1;
            }
        }
        assert_eq!(pinned.head(), if shared { 180 } else { 222 });
    }
    assert_eq!(pages, 24);
}
