//! Offline differential driver. This is deliberately separate from rust-paseo.
//! cargo run -p paseo-cli --example oracle_projection > /tmp/rust-cli-oracle.json
//! node scripts/cli_offline_oracle.mjs --rust-json /tmp/rust-cli-oracle.json
#[path = "../tests/support/oracle_contract_support.rs"]
mod oracle;

fn main() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../tests/fixtures/oracle_vectors.json")).unwrap();
    println!(
        "{}",
        serde_json::to_string_pretty(&oracle::projections(&fixture)).unwrap()
    );
}
