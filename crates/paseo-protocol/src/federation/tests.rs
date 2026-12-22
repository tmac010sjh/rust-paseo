use super::*;

fn node(id: &str, expires_at_ms: u64) -> FederationNode {
    FederationNode {
        node_id: id.into(),
        display_name: id.into(),
        role: NodeRole::Developer,
        labels: BTreeSet::from(["build".into(), "gpu".into()]),
        endpoint: None,
        protocol_version: "1".into(),
        discovered_at_ms: 1,
        expires_at_ms,
    }
}

fn snapshot(id: &str, state: LinkState) -> FederationNodeSnapshot {
    FederationNodeSnapshot {
        node: node(id, 200),
        link_state: state,
        observed_at_ms: 90,
        agents: Vec::new(),
        timeline: Vec::new(),
    }
}

#[test]
fn routing_is_label_complete_deterministic_and_online_only() {
    let nodes = vec![
        snapshot("zeta", LinkState::Connected),
        snapshot("db", LinkState::Disconnected),
        snapshot("alpha", LinkState::Connected),
    ];
    let intent = RouteIntent {
        required_labels: BTreeSet::from(["gpu".into(), "build".into()]),
        preferred_node_id: Some("zeta".into()),
    };
    assert_eq!(
        select_route(&nodes, &intent, 100).unwrap().as_deref(),
        Some("zeta")
    );
    let no_preference = RouteIntent {
        preferred_node_id: None,
        ..intent
    };
    assert_eq!(
        select_route(&nodes, &no_preference, 100)
            .unwrap()
            .as_deref(),
        Some("alpha")
    );
    assert_eq!(
        select_route(
            &nodes,
            &RouteIntent {
                required_labels: BTreeSet::from(["gpu".into(), "database".into()]),
                preferred_node_id: None,
            },
            100
        )
        .unwrap(),
        None
    );
    assert_eq!(
        select_route(
            &nodes,
            &RouteIntent {
                required_labels: BTreeSet::new(),
                preferred_node_id: None,
            },
            200
        )
        .unwrap(),
        None,
        "expired discovery leases are not routed to"
    );
}

#[test]
fn aggregation_marks_stale_and_rejects_ambiguous_or_misowned_records() {
    let mut stale = snapshot("alpha", LinkState::Degraded);
    stale.agents.push(AgentSummary {
        agent_id: "agent-1".into(),
        node_id: "other".into(),
        state: AgentState::Running,
        updated_at_ms: 90,
    });
    assert!(matches!(
        aggregate_read_only(&[stale.clone()], 100, 50),
        Err(FederationError::RecordNodeMismatch { .. })
    ));

    stale.agents[0].node_id = "alpha".into();
    let view = aggregate_read_only(&[stale.clone()], 100, 50).unwrap();
    assert!(view.partial);
    assert!(view.nodes[0].stale);
    assert!(view.agents[0].stale);
    assert!(matches!(
        aggregate_read_only(&[stale.clone(), stale], 100, 50),
        Err(FederationError::DuplicateNode(_))
    ));
    let future = FederationNodeSnapshot {
        observed_at_ms: 101,
        ..snapshot("future", LinkState::Connected)
    };
    assert!(matches!(
        aggregate_read_only(&[future], 100, 50),
        Err(FederationError::ObservationInFuture(_))
    ));
}

#[test]
fn credential_claims_are_inbound_read_only_and_time_bounded() {
    let claims = FederationCredentialClaims {
        credential_id: "cred-1".into(),
        issuer_node_id: "db".into(),
        subject_node_id: "dev".into(),
        audience_node_id: "db".into(),
        grants: BTreeSet::from([ReadGrant::AgentRead, ReadGrant::TimelineRead]),
        not_before_ms: 10,
        expires_at_ms: 200,
    };
    claims.validate(100).unwrap();
    let serialized = serde_json::to_value(&claims).unwrap();
    assert!(serialized.get("secret").is_none());
    assert!(serialized.get("write").is_none());
    let mut invalid = claims.clone();
    invalid.issuer_node_id = "dev".into();
    assert_eq!(
        invalid.validate(100),
        Err(FederationError::InvalidCredentialDirection)
    );
    let mut invalid = claims.clone();
    invalid.grants.clear();
    assert_eq!(invalid.validate(100), Err(FederationError::EmptyGrants));
    assert_eq!(
        claims.validate(200),
        Err(FederationError::ExpiredCredential)
    );
    assert!(serde_json::from_str::<ReadGrant>("\"agent_write\"").is_err());
}

#[test]
fn node_metadata_rejects_bad_labels_and_expiry_without_echoing_values() {
    let mut invalid = node("alpha", 10);
    invalid.labels.insert("not a route label".into());
    let error = invalid.validate().unwrap_err();
    assert_eq!(error.to_string(), "invalid federation label");
    invalid.labels.clear();
    invalid.expires_at_ms = invalid.discovered_at_ms;
    assert_eq!(invalid.validate(), Err(FederationError::InvalidExpiry));
}
