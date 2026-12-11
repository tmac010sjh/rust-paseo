//! Offline driver for the independent Node structured-response/worktree Oracle.
#[path = "../tests/support/structured_contract_support.rs"]
mod support;
use serde_json::{Value, json};
use std::io::Read;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut text = String::new();
    std::io::stdin().read_to_string(&mut text)?;
    let input: Value = serde_json::from_str(&text)?;
    println!(
        "{}",
        json!({"structured":support::structured_cases(&input["structured"]), "worktrees":support::worktree_cases(&input["worktrees"])})
    );
    Ok(())
}
