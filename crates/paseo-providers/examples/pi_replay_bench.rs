//! Offline CPU replay only; this is not a daemon latency or RSS benchmark.
use std::time::Instant;

use paseo_providers::PiEventTranslator;
use serde_json::{Value, json};

fn main() {
    let turns: usize = std::env::args()
        .nth(1)
        .map_or(Ok(10_000), |arg| arg.parse())
        .expect("turn count");
    assert!(turns > 0);
    let frames: Vec<Value> = include_str!("../tests/fixtures/stream.jsonl")
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let start = Instant::now();
    let mut events = 0;
    for _ in 0..turns {
        let mut translator = PiEventTranslator::default();
        for frame in &frames {
            let output = translator.translate(std::hint::black_box(frame));
            events += output.len();
            for event in output {
                std::hint::black_box(event);
            }
        }
        assert!(translator.status().is_some());
    }
    let elapsed = start.elapsed();
    println!(
        "{}",
        json!({
            "corpus":"tests/fixtures/stream.jsonl", "turns":turns,
            "frames":frames.len() * turns, "events":events,
            "elapsed_ms":elapsed.as_secs_f64() * 1000.0,
            "turns_per_second":turns as f64 / elapsed.as_secs_f64(),
            "scope":"offline translator replay; no production comparison",
        })
    );
}
