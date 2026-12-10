//! Same 21 tool lifecycles as tools/pi_tool_bench.mjs. No process/model/image I/O.
use paseo_providers::{PiProtocolAdapter, ProviderEvent};
use serde_json::{Value, json};
use std::time::Instant;

fn main() {
    let rounds: usize = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "5000".into())
        .parse()
        .unwrap();
    assert!(rounds > 0);
    let corpus: Value =
        serde_json::from_str(include_str!("../tests/fixtures/protocol_vectors.json")).unwrap();
    let tools = corpus["tools"].as_array().unwrap();
    let started = Instant::now();
    let mut events = 0;
    let mut bytes = 0;
    let mut latencies = Vec::with_capacity(rounds);
    for _ in 0..rounds {
        let t = Instant::now();
        let mut adapter = PiProtocolAdapter::default();
        for (i, tool) in tools.iter().enumerate() {
            let call_id = format!("c{i}");
            let name = tool["name"].as_str().unwrap().to_owned();
            let start = ProviderEvent::ToolCall {
                call_id: call_id.clone(),
                name: name.clone(),
                arguments: tool["args"].clone(),
            };
            let end = ProviderEvent::ToolResult {
                call_id,
                name,
                result: tool["result"].clone(),
                is_error: tool["isError"] == true,
            };
            for event in [start, end] {
                let output = adapter.translate(event).unwrap().unwrap();
                let wire = serde_json::to_vec(&output).unwrap();
                bytes += wire.len();
                events += 1;
                std::hint::black_box(wire);
            }
        }
        latencies.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    latencies.sort_by(f64::total_cmp);
    println!(
        "{}",
        json!({"implementation":"rust", "rounds":rounds, "tools_per_round":tools.len(), "events":events, "serialized_bytes":bytes,
        "elapsed_ms":elapsed_ms, "p99_round_ms":latencies[(rounds * 99 / 100).min(rounds - 1)], "scope":"21 tool lifecycles, argument/result mapping + JSON serialization; no image I/O, process spawn or models"})
    );
}
