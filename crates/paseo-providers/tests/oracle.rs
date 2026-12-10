//! Offline half of the differential Oracle. Refresh the snapshot with tools/pi_oracle.mjs.
use std::path::PathBuf;

use paseo_providers::{
    PiEventTranslator, PiLaunch, PiMode, ProviderEvent, RuntimeInfo, SessionConfig,
};
use serde_json::{Value, json};

fn fixture(name: &str) -> String {
    std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(name),
    )
    .unwrap()
}

#[test]
fn launch_and_inspect_match_read_only_node_oracle() {
    let vectors: Value = serde_json::from_str(&fixture("oracle_vectors.json")).unwrap();
    let oracle: Value = serde_json::from_str(&fixture("oracle_snapshot.json")).unwrap();
    assert_eq!(oracle["baseline"], "@getpaseo/server@0.18.2");
    for (input, expected) in vectors["launches"]
        .as_array()
        .unwrap()
        .iter()
        .zip(oracle["launches"].as_array().unwrap())
    {
        let s = &input["session"];
        let mut config = SessionConfig::new(s["cwd"].as_str().unwrap(), "/isolated/home", "oracle");
        config.model = s["model"].as_str().map(str::to_owned);
        config.thinking = s["thinkingOptionId"].as_str().map(str::to_owned);
        config.session_file = s["session"].as_str().map(PathBuf::from);
        config.upstream_provider = s["extraArgs"][1].as_str().map(str::to_owned);
        if s["protocolMode"] == "json" {
            config.mode = PiMode::Json;
        }
        let launch = PiLaunch::build("pi".into(), &config).unwrap();
        let mut args: Vec<String> = launch
            .args
            .into_iter()
            .map(|arg| arg.into_string().unwrap())
            .collect();
        if config.mode == PiMode::Json {
            args.truncate(args.len() - 3);
        }
        assert_eq!(
            serde_json::to_value(args).unwrap(),
            expected["argv"],
            "{}",
            input["name"]
        );
    }
    for (state, expected) in vectors["states"]
        .as_array()
        .unwrap()
        .iter()
        .zip(oracle["runtime"].as_array().unwrap())
    {
        assert_eq!(
            serde_json::to_value(RuntimeInfo::from_state(state)).unwrap(),
            *expected
        );
    }
}

#[test]
fn stream_semantics_and_retry_boundaries_match_node_oracle() {
    let oracle: Value = serde_json::from_str(&fixture("oracle_snapshot.json")).unwrap();
    let mut translator = PiEventTranslator::default();
    let mut semantic: Vec<Value> = vec![];
    for line in fixture("stream.jsonl")
        .replace("@PROMPT@", "oracle")
        .lines()
    {
        let frame: Value = serde_json::from_str(line).unwrap();
        for event in translator.translate(&frame) {
            let row = match event {
                ProviderEvent::Text { text, .. } => json!({"type":"text","text":text}),
                ProviderEvent::Thinking { text, .. } => json!({"type":"thinking","text":text}),
                ProviderEvent::ToolCall {
                    call_id,
                    name,
                    arguments,
                } => {
                    json!({"type":"tool_call","call_id":call_id,"name":name,"command":arguments["command"]})
                }
                ProviderEvent::ToolResult {
                    call_id,
                    name,
                    result,
                    is_error,
                } => {
                    json!({"type":"tool_result","call_id":call_id,"name":name,"text":result["content"][0]["text"],"is_error":is_error})
                }
                ProviderEvent::ToolUpdate { .. } => continue,
                ProviderEvent::MessageStart { .. } | ProviderEvent::TurnEnd { .. } => continue,
                ProviderEvent::Error { message } => panic!("unexpected fixture error: {message}"),
            };
            if (row["type"] == "text" || row["type"] == "thinking")
                && let Some(last) = semantic
                    .last_mut()
                    .filter(|last| last["type"] == row["type"])
            {
                last["text"] = Value::String(format!(
                    "{}{}",
                    last["text"].as_str().unwrap(),
                    row["text"].as_str().unwrap()
                ));
                continue;
            }
            semantic.push(row);
        }
    }
    assert_eq!(serde_json::to_value(semantic).unwrap(), oracle["semantic"]);
    let mut translator = PiEventTranslator::default();
    let mut completions = 0;
    let mut actual = vec![];
    for boundary in oracle["boundaries"].as_array().unwrap() {
        completions += translator
            .translate(boundary)
            .iter()
            .filter(|event| matches!(event, ProviderEvent::TurnEnd { .. }))
            .count();
        actual.push(completions);
    }
    assert_eq!(
        serde_json::to_value(actual).unwrap(),
        oracle["boundaryCompletions"]
    );
}
