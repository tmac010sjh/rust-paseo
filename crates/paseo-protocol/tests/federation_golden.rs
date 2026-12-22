use paseo_protocol::federation::{
    FederatedReadView, FederationCredentialClaims, FederationNodeSnapshot, RouteIntent,
    aggregate_read_only, select_route,
};
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
struct Golden {
    now_ms: u64,
    max_age_ms: u64,
    route_intent: RouteIntent,
    snapshots: Vec<FederationNodeSnapshot>,
    expected_route: String,
    expected_view: Value,
    credential: FederationCredentialClaims,
    negative_credentials: Vec<NegativeCredential>,
}

#[derive(Deserialize)]
struct NegativeCredential {
    claims: FederationCredentialClaims,
    expected_error: String,
}

#[test]
fn federation_contract_matches_complete_golden_snapshot() {
    let golden: Golden = serde_json::from_str(include_str!("fixtures/federation-golden.json"))
        .expect("federation golden fixture parses");
    assert_eq!(
        select_route(&golden.snapshots, &golden.route_intent, golden.now_ms).unwrap(),
        Some(golden.expected_route)
    );
    let view = aggregate_read_only(&golden.snapshots, golden.now_ms, golden.max_age_ms).unwrap();
    assert_eq!(serde_json::to_value(&view).unwrap(), golden.expected_view);
    golden.credential.validate(golden.now_ms).unwrap();
    for negative in golden.negative_credentials {
        let error = negative.claims.validate(golden.now_ms).unwrap_err();
        assert_eq!(error.to_string(), negative.expected_error);
    }
    assert_eq!(
        serde_json::from_value::<FederatedReadView>(golden.expected_view).unwrap(),
        view
    );
}
