//! Oracle for the generated, well-formed snapshots. No production validation,
//! routing, aggregation or comparator is used to construct an expectation.

use std::collections::{BTreeMap, BTreeSet};

use paseo_protocol::federation::{
    AgentView, FederatedReadView, FederationNodeSnapshot, LinkState, NodeFreshness, RouteIntent,
    TimelineView,
};

pub struct Query {
    pub intent: RouteIntent,
    matching: &'static [&'static str],
}

pub fn queries() -> Vec<Query> {
    // Truth table for the fixture's labels, already in fallback priority order.
    let rows: &[(&[&str], &[&str])] = &[
        (&[], &["a", "b", "c"]),
        (&["build"], &["a", "b"]),
        (&["gpu"], &["b", "c"]),
        (&["build", "gpu"], &["b"]),
        (&["missing"], &[]),
    ];
    let mut queries = Vec::new();
    for &(labels, matching) in rows {
        for preferred in [None, Some("a"), Some("b"), Some("c"), Some("unknown")] {
            queries.push(Query {
                matching,
                intent: RouteIntent {
                    required_labels: labels.iter().map(|s| (*s).into()).collect(),
                    preferred_node_id: preferred.map(str::to_owned),
                },
            });
        }
    }
    queries
}

pub struct Model<'a> {
    live: BTreeSet<&'a str>,
    pub view: FederatedReadView,
}

impl<'a> Model<'a> {
    pub fn predict(inputs: &'a [FederationNodeSnapshot], now: u64, max_age: u64) -> Self {
        let mut live = BTreeSet::new();
        let mut nodes = BTreeMap::new();
        let mut agents = BTreeMap::new();
        let mut events = BTreeMap::new();
        let mut fresh_count = 0;
        for source in inputs {
            let owner = source.node.node_id.as_str();
            let observed = source.observed_at_ms;
            // Discovery uses a half-open interval; cache age uses a closed one.
            if source.link_state == LinkState::Connected
                && (0..source.node.expires_at_ms).contains(&now)
            {
                live.insert(owner);
            }
            let fresh = live.contains(owner)
                && (observed..=observed.saturating_add(max_age)).contains(&now);
            fresh_count += usize::from(fresh);
            nodes.insert(
                owner,
                NodeFreshness {
                    node_id: owner.into(),
                    link_state: source.link_state,
                    observed_at_ms: observed,
                    stale: !fresh,
                },
            );
            for agent in &source.agents {
                agents.insert(
                    (owner, &agent.agent_id),
                    AgentView {
                        agent: agent.clone(),
                        stale: !fresh,
                    },
                );
            }
            for event in &source.timeline {
                events.insert(
                    (event.timestamp_ms, owner, &event.event_id),
                    TimelineView {
                        event: event.clone(),
                        stale: !fresh,
                    },
                );
            }
        }
        Self {
            live,
            view: FederatedReadView {
                generated_at_ms: now,
                partial: fresh_count != inputs.len(),
                nodes: nodes.into_values().collect(),
                agents: agents.into_values().collect(),
                timeline: events.into_values().collect(),
            },
        }
    }

    pub fn route(&self, query: &Query) -> Option<String> {
        query
            .matching
            .iter()
            .copied()
            .filter(|id| self.live.contains(id))
            .min_by_key(|&id| Some(id) != query.intent.preferred_node_id.as_deref())
            .map(str::to_owned)
    }
}
