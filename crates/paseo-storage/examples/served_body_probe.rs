use paseo_storage::{TimelineRow, timeline_reduce::Projection};
use serde_json::json;
fn main() {
    let row: TimelineRow = serde_json::from_value(json!({
        "seq":1,"timestamp":"2026-01-01T00:00:00.000Z","provider":"pi",
        "turnId":"t","item":{"type":"assistant_message","messageId":"stable",
        "text":"x".repeat(300000)}}))
    .unwrap();
    let mut view = Projection::new("pi".into());
    view.append(&row).unwrap();
    let page = view
        .select(
            "tail",
            None,
            1,
            false,
            1,
            paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES,
        )
        .unwrap();
    println!(
        "served_text_utf16_units={}",
        page.entries[0]["item"]["text"]
            .as_str()
            .unwrap()
            .encode_utf16()
            .count()
    );
    println!(
        "raw_text_utf16_units={}",
        view.rows().unwrap()[0]["item"]["text"]
            .as_str()
            .unwrap()
            .encode_utf16()
            .count()
    );
    match view.select("tail", None, 1, false, 1, 40 * 1024) {
        Ok(_) => println!("projected_with_40k_budget=OK"),
        Err(e) => println!("projected_with_40k_budget={e}"),
    }
}
