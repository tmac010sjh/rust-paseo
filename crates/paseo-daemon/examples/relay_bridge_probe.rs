//! Offline contract probe; never opens a socket or reads a daemon home.
use std::num::NonZeroUsize;

use paseo_daemon::relay_bridge::{ControlAction, ControlMessage, ControlState, RelayConfig};
use serde_json::{Value, json};

fn main() {
    let fixture: Value =
        serde_json::from_str(include_str!("../fixtures/relay-bridge/contracts.json")).unwrap();
    let urls: Vec<_> = fixture["url_cases"]
        .as_array()
        .unwrap()
        .iter()
        .map(|case| {
            let config = RelayConfig {
                endpoint: Some(case["endpoint"].as_str().unwrap().to_owned()),
                use_tls: Some(case["useTls"].as_bool().unwrap()),
                ..RelayConfig::default()
            }
            .resolve()
            .unwrap();
            let url = config
                .websocket_url(
                    case["serverId"].as_str().unwrap(),
                    case["connectionId"].as_str(),
                )
                .unwrap();
            json!({"name": case["name"], "url": url.as_str()})
        })
        .collect();
    let controls: Vec<_> = fixture["control_cases"]
        .as_array()
        .unwrap()
        .iter()
        .map(|case| {
            let message =
                ControlMessage::parse(case["raw"].as_str().unwrap().as_bytes(), 65536, 256);
            json!({"name": case["name"], "message": message})
        })
        .collect();
    let mut state = ControlState::new(NonZeroUsize::new(128).unwrap());
    let mut trace = Vec::new();
    for message in fixture["trace"].as_array().unwrap() {
        let message = ControlMessage::parse(message.to_string().as_bytes(), 65536, 256).unwrap();
        for action in state.apply(message) {
            match action {
                ControlAction::Open(token) => {
                    trace.push(json!({"event": "open", "connectionId": token.connection_id}))
                }
                ControlAction::Close(token) => {
                    trace.push(json!({"event": "close", "connectionId": token.connection_id}))
                }
                ControlAction::ReplyPong => {}
            }
        }
    }
    println!(
        "{}",
        json!({"urls": urls, "controls": controls, "trace": trace})
    );
}
