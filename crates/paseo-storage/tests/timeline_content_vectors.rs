use paseo_storage::timeline_content::limit_item_content;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

fn expand(value: &Value) -> Value {
    match value {
        Value::Array(values) => Value::Array(values.iter().map(expand).collect()),
        Value::Object(fields) => {
            if let Some(length) = fields.get("$data") {
                return Value::String(format!(
                    "data:{}",
                    "x".repeat(length.as_u64().unwrap() as usize - 5)
                ));
            }
            if let Some(text) = fields.get("$repeat") {
                return Value::String(
                    text.as_str()
                        .unwrap()
                        .repeat(fields["count"].as_u64().unwrap() as usize),
                );
            }
            if let Some(child) = fields.get("$array") {
                return Value::Array(
                    (0..fields["count"].as_u64().unwrap())
                        .map(|_| expand(child))
                        .collect(),
                );
            }
            if let Some(depth) = fields.get("$depth") {
                let mut child = expand(&fields["value"]);
                for _ in 0..depth.as_u64().unwrap() {
                    child = serde_json::json!({"nested": child});
                }
                return child;
            }
            if let Some(count) = fields.get("$wide") {
                return Value::Object(
                    (0..count.as_u64().unwrap())
                        .map(|n| (format!("key-{n}"), expand(&fields["value"])))
                        .collect(),
                );
            }
            Value::Object(
                fields
                    .iter()
                    .map(|(key, child)| (key.clone(), expand(child)))
                    .collect(),
            )
        }
        _ => value.clone(),
    }
}

fn index_key(key: &str) -> Option<u32> {
    key.parse::<u32>()
        .ok()
        .filter(|n| *n != u32::MAX && n.to_string() == key)
}

fn stable(value: &Value) -> Value {
    match value {
        Value::Array(values) => Value::Array(values.iter().map(stable).collect()),
        Value::Object(fields) => {
            let mut keys: Vec<_> = fields.keys().collect();
            keys.sort();
            // JSON.stringify enumerates numeric keys before sorted string keys.
            keys.sort_by_key(|key| index_key(key).map_or((true, 0), |n| (false, n)));
            Value::Object(
                keys.into_iter()
                    .map(|key| (key.clone(), stable(&fields[key])))
                    .collect::<Map<_, _>>(),
            )
        }
        _ => value.clone(),
    }
}

fn bytes(value: &Value) -> Vec<u8> {
    serde_json::to_vec(&stable(value)).unwrap()
}

fn digest(value: &Value) -> String {
    format!("{:x}", Sha256::digest(bytes(value)))
}

#[test]
fn released_node_content_limits_match_core_items_and_preserve_original_bodies() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/content-oracle.json"
    ))
    .unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    for case in cases {
        let input = expand(&case["input"]);
        let expected = &case["result"];
        assert_eq!(
            digest(&input),
            expected["inputSha256"],
            "{} input",
            case["name"]
        );
        let mut output = input.clone();
        limit_item_content(&mut output);
        assert_eq!(
            digest(&output),
            expected["outputSha256"],
            "{} output",
            case["name"]
        );
        assert_eq!(
            output == input,
            expected["unchanged"].as_bool().unwrap(),
            "{} unchanged",
            case["name"]
        );
        assert_eq!(
            bytes(&output).len() as u64,
            expected["normalizedOutputBytes"].as_u64().unwrap(),
            "{} bytes",
            case["name"]
        );
        assert_eq!(
            digest(&input),
            expected["inputSha256"],
            "{} mutation",
            case["name"]
        );
        if serde_json::from_value::<paseo_protocol::AgentTimelineItem>(input.clone()).is_ok() {
            serde_json::from_value::<paseo_protocol::AgentTimelineItem>(output.clone())
                .unwrap_or_else(|_| {
                    panic!(
                        "{} public item no longer matches the protocol",
                        case["name"]
                    )
                });
        }
        let mut second = output.clone();
        limit_item_content(&mut second);
        assert_eq!(
            digest(&second),
            expected["secondPassSha256"],
            "{} second pass",
            case["name"]
        );
    }
    assert_eq!(cases.len(), 32);
}
