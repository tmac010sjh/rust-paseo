//! Optional sanitized capture of actual outbound stream frames for the Node Oracle.
use std::{
    fs::OpenOptions,
    io::Write,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
static CAPTURE: Mutex<()> = Mutex::new(());
static COUNT: AtomicUsize = AtomicUsize::new(0);
pub fn capture(source: &str, text: &str) {
    let Ok(path) = std::env::var("BATTLE_C_OUTBOUND_CAPTURE") else {
        return;
    };
    let value: serde_json::Value = serde_json::from_str(text).unwrap();
    if value["message"]["type"] != "agent_stream" {
        return;
    }
    if COUNT.fetch_add(1, Ordering::Relaxed) >= 64 {
        return;
    }
    let _guard = CAPTURE.lock().unwrap();
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    writeln!(
        file,
        "{}",
        serde_json::json!({
            "id":format!("{source}-{}", uuid::Uuid::new_v4()),
            "source":source, "wire":text
        })
    )
    .unwrap();
}
