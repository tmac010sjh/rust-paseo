fn main() {
    println!(
        "rust-paseo CLI v{} (protocol baseline {})",
        env!("CARGO_PKG_VERSION"),
        paseo_protocol::PROTOCOL_BASELINE_VERSION
    );
}
