use paseo_daemon::auth::HelloRequest;
use serde_json::Value;

#[test]
fn frozen_core_hello_vectors_match_offline_acceptance_contract() {
    let fixture: Value = serde_json::from_str(include_str!("../fixtures/contracts.json")).unwrap();
    for case in fixture["hellos"].as_array().unwrap() {
        assert_eq!(
            HelloRequest::parse(case["input"].clone()).is_ok(),
            case["valid"].as_bool().unwrap(),
            "fixture: {}",
            case["name"]
        );
    }
}
