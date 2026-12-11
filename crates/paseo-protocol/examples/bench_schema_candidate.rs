//! Offline JSONL candidate for the W4.2 Node/Rust protocol differential.
//! Uses only the public session-message API; never opens a home or connection.

use std::io::{self, BufRead, Write};

use paseo_protocol::ClientSessionMessage;
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
struct Case {
    id: String,
    message: Value,
}

fn validate(line: &str) -> Result<Value, &'static str> {
    let case: Case = serde_json::from_str(line).map_err(|_| "invalid_case")?;
    match serde_json::from_value::<ClientSessionMessage>(case.message) {
        Ok(message) => {
            let normalized = serde_json::to_value(message).map_err(|_| "encode_failed")?;
            Ok(json!({"id": case.id, "accepted": true, "normalized": normalized}))
        }
        Err(_) => Ok(json!({"id": case.id, "accepted": false})),
    }
}

fn run(input: impl BufRead, mut output: impl Write) -> Result<(), &'static str> {
    for line in input.lines() {
        let line = line.map_err(|_| "read_failed")?;
        if line.trim().is_empty() {
            continue;
        }
        let result = validate(&line)?;
        serde_json::to_writer(&mut output, &result).map_err(|_| "write_failed")?;
        writeln!(output).map_err(|_| "write_failed")?;
    }
    output.flush().map_err(|_| "write_failed")
}

fn main() {
    if run(io::stdin().lock(), io::BufWriter::new(io::stdout().lock())).is_err() {
        // Do not echo input, schema errors, filesystem paths or runtime environment.
        eprintln!("rust_schema_candidate_failed");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_protocol_normalizes_unknown_fields_without_echoing_them() {
        let result = validate(
            r#"{"id":"extra","message":{"type":"project.list.request","requestId":"r","extra":"discard"}}"#,
        )
        .unwrap();
        assert_eq!(
            result,
            json!({"id":"extra","accepted":true,"normalized":{"type":"project.list.request","requestId":"r"}})
        );
    }

    #[test]
    fn invalid_messages_are_rejected_but_invalid_wrappers_fail_the_process() {
        for message in [
            json!(null),
            json!([]),
            json!({"type":"project.list.request"}),
        ] {
            let line = json!({"id":"invalid", "message":message}).to_string();
            assert_eq!(
                validate(&line).unwrap(),
                json!({"id":"invalid","accepted":false})
            );
        }
        for line in ["{", "{}", r#"{"id":1,"message":{}}"#, r#"{"id":"x"}"#] {
            assert_eq!(validate(line), Err("invalid_case"));
        }
    }

    #[test]
    fn jsonl_stream_preserves_case_order_and_keeps_ids_on_rejection() {
        let input = b"\n{\"id\":\"valid\",\"message\":{\"type\":\"ping\",\"requestId\":\"r\"}}\n{\"id\":\"invalid\",\"message\":{}}\n";
        let mut output = Vec::new();
        run(input.as_slice(), &mut output).unwrap();
        let lines: Vec<Value> = String::from_utf8(output)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["id"], "valid");
        assert_eq!(lines[0]["accepted"], true);
        assert_eq!(lines[1], json!({"id":"invalid","accepted":false}));
    }
}
