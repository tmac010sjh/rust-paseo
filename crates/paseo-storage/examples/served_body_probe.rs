use paseo_storage::{timeline_reduce::Projection, TimelineRow};
use serde_json::json;
fn main() {
    let row: TimelineRow = serde_json::from_value(json!({
        "seq":1,"timestamp":"2026-01-01T00:00:00.000Z","provider":"pi",
        "turnId":"t","item":{"type":"assistant_message","messageId":"stable",
        "text":"x".repeat(300000)}})).unwrap();
    let mut view = Projection::new("pi".into());
    view.append(&row).unwrap();
    let page = view.select("tail", None, 1, false, 1, 16*1024*1024).unwrap();
    println!("raw_text_units={}", page.entries[0]["item"]["text"].as_str().unwrap().len());
    match view.select("tail", None, 1, false, 1, 40*1024) {
        Ok(_) => println!("public_40k=OK"),
        Err(e) => println!("public_40k={e}"),
    }
}
