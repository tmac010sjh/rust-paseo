//! NDJSON probe for the offline Node differential script; never echoes payloads.
use paseo_daemon::auth::HelloRequest;
use serde::Deserialize;
use serde_json::{Value, json};
use std::io::{self, BufRead};

#[derive(Deserialize)]
struct Probe {
    name: String,
    input: Value,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    for line in io::stdin().lock().lines() {
        let probe: Probe = serde_json::from_str(&line?)?;
        let accepted = HelloRequest::parse(probe.input).is_ok();
        println!("{}", json!({"name":probe.name,"accepted":accepted}));
    }
    Ok(())
}
