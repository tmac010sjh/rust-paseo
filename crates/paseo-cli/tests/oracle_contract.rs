//! Expected values are executed from the original CLI by cli_offline_oracle.mjs.
//! These are offline integration tests, not assertions copied from Rust code.
#[path = "support/oracle_contract_support.rs"]
mod oracle;

#[test]
fn supervisor_json_matches_original_cli_golden_corpus() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/oracle_vectors.json")).unwrap();
    let actual = oracle::projections(&fixture);
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(actual.len(), cases.len());
    for (case, result) in cases.iter().zip(actual) {
        assert_eq!(
            result["actual"], case["expected"],
            "Original CLI contract: {}",
            case["name"]
        );
    }
}
