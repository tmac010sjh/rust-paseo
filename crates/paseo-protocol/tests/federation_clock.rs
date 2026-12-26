//! Fixed-clock cases for the public read-only federation API.

use paseo_protocol::federation::{
    AgentState, AgentSummary, AgentView, FederatedReadView, FederationError, FederationNode,
    FederationNodeSnapshot, LinkState, NodeFreshness, NodeRole, TimelineRecord, TimelineView,
    aggregate_read_only,
};

const MAX: u64 = u64::MAX;

struct Flags {
    probe_stale: bool,
    control_stale: bool,
    partial: bool,
}

const FRESH: Flags = Flags {
    probe_stale: false,
    control_stale: false,
    partial: false,
};
const PROBE_STALE: Flags = Flags {
    probe_stale: true,
    control_stale: false,
    partial: true,
};
const BOTH_STALE: Flags = Flags {
    probe_stale: true,
    control_stale: true,
    partial: true,
};

#[test]
fn observation_age_includes_the_limit_even_when_zero() {
    check_both_orders(0, 0, 0, 1, Ok(FRESH));
    for (max_age, observed, expected) in [
        (0, 100, FRESH),
        (0, 99, PROBE_STALE),
        (5, 95, FRESH),
        (5, 94, PROBE_STALE),
    ] {
        check_both_orders(100, max_age, observed, 200, Ok(expected));
    }
}

#[test]
fn lease_expiry_marks_an_otherwise_fresh_snapshot_stale() {
    for (expires, expected) in [(101, FRESH), (100, PROBE_STALE), (99, PROBE_STALE)] {
        check_both_orders(100, 5, 98, expires, Ok(expected));
    }
}

#[test]
fn invalid_lease_and_future_observations_reject_the_entire_view() {
    check_both_orders(100, 5, 98, 0, Err(FederationError::InvalidExpiry));
    for (now, max_age, observed, expires) in [(100, 5, 101, 200), (MAX - 1, MAX, MAX, MAX)] {
        check_both_orders(
            now,
            max_age,
            observed,
            expires,
            Err(FederationError::ObservationInFuture("probe".into())),
        );
    }
}

#[test]
fn age_and_expiry_hold_at_the_u64_ceiling() {
    for (max_age, observed, expected) in [
        (5, MAX - 6, FRESH),
        (5, MAX - 7, PROBE_STALE),
        (5, MAX - 2, FRESH), // Adding the age limit to the observation would overflow.
        (MAX - 1, 0, FRESH),
        (MAX - 2, 0, PROBE_STALE),
        (MAX, 1, FRESH),
    ] {
        check_both_orders(MAX - 1, max_age, observed, MAX, Ok(expected));
    }
    // No representable lease can remain live at MAX, even for the control.
    check_both_orders(MAX, 0, MAX, MAX, Ok(BOTH_STALE));
}

fn check_both_orders(
    now: u64,
    max_age: u64,
    observed: u64,
    expires: u64,
    expected: Result<Flags, FederationError>,
) {
    // Vary the probe's sorted position independently of its input position.
    for control_id in ["alpha", "zulu"] {
        let probe = snapshot("probe", observed, expires);
        let control = snapshot(control_id, now, MAX);
        let wanted = expected
            .as_ref()
            .map(|flags| flags.view(now, &probe, &control))
            .map_err(Clone::clone);
        let mut inputs = [probe, control];
        for _ in 0..2 {
            assert_eq!(
                aggregate_read_only(&inputs, now, max_age),
                wanted,
                "now={now} max_age={max_age} observed={observed} expires={expires} control={control_id} first={}",
                inputs[0].node.node_id,
            );
            inputs.swap(0, 1);
        }
    }
}

impl Flags {
    fn view(
        &self,
        now: u64,
        probe: &FederationNodeSnapshot,
        control: &FederationNodeSnapshot,
    ) -> FederatedReadView {
        // Equal event timestamps put all three collections in node ID order.
        let mut rows = [(control, self.control_stale), (probe, self.probe_stale)];
        rows.sort_by_key(|(s, _)| &s.node.node_id);
        FederatedReadView {
            generated_at_ms: now,
            partial: self.partial,
            nodes: rows
                .map(|(s, stale)| NodeFreshness {
                    node_id: s.node.node_id.clone(),
                    link_state: s.link_state,
                    observed_at_ms: s.observed_at_ms,
                    stale,
                })
                .into(),
            agents: rows
                .map(|(s, stale)| AgentView {
                    agent: s.agents[0].clone(),
                    stale,
                })
                .into(),
            timeline: rows
                .map(|(s, stale)| TimelineView {
                    event: s.timeline[0].clone(),
                    stale,
                })
                .into(),
        }
    }
}

fn snapshot(id: &str, observed_at_ms: u64, expires_at_ms: u64) -> FederationNodeSnapshot {
    FederationNodeSnapshot {
        node: FederationNode {
            node_id: id.into(),
            display_name: id.into(),
            role: NodeRole::Developer,
            labels: Default::default(),
            endpoint: None,
            protocol_version: "1".into(),
            discovered_at_ms: 0,
            expires_at_ms,
        },
        link_state: LinkState::Connected,
        observed_at_ms,
        // Both nodes carry identical local IDs and old records. Only the source
        // snapshot determines whether its records are stale.
        agents: vec![AgentSummary {
            agent_id: "shared".into(),
            node_id: id.into(),
            state: AgentState::Running,
            updated_at_ms: 0,
        }],
        timeline: vec![TimelineRecord {
            event_id: "event".into(),
            agent_id: "shared".into(),
            node_id: id.into(),
            timestamp_ms: 0,
            kind: "status".into(),
            summary: "running".into(),
        }],
    }
}
