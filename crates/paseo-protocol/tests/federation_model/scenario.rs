//! Deterministic inputs. A link change never renews discovery or the cached observation.

use paseo_protocol::federation::{
    AgentState, AgentSummary, FederationNode, FederationNodeSnapshot, LinkState, NodeRole,
    TimelineRecord,
};
use serde::{Deserialize, Serialize};

pub const ORDERS: [&str; 16] = [
    "", "a", "b", "c", "ab", "ba", "ac", "ca", "bc", "cb", "abc", "acb", "bac", "bca", "cab", "cba",
];
pub const MAX_AGE: u64 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Link {
    Up,
    Slow,
    Down,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum Step {
    At(u64),
    Link(char, Link),
    Observe(char),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Host {
    id: char,
    link: Link,
    observed: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct State {
    pub now: u64,
    hosts: Vec<Host>,
}

impl State {
    pub fn initial(order: &str) -> Self {
        assert!(ORDERS.contains(&order));
        Self {
            now: 10,
            hosts: order
                .chars()
                .map(|id| Host {
                    id,
                    link: Link::Up,
                    observed: if id == 'a' { 8 } else { 10 },
                })
                .collect(),
        }
    }

    pub fn next_steps(&self) -> Vec<Step> {
        // Visit both sides of the age deadlines (11, 13) and leases (12, 15, 16).
        let mut steps: Vec<_> = (self.now + 1..=17).map(Step::At).collect();
        for host in &self.hosts {
            for link in [Link::Down, Link::Slow, Link::Up] {
                if link != host.link {
                    steps.push(Step::Link(host.id, link));
                }
            }
            if host.link == Link::Up && host.observed != self.now {
                steps.push(Step::Observe(host.id));
            }
        }
        steps
    }

    pub fn apply(&mut self, step: Step) {
        match step {
            Step::At(time) => self.now = time,
            Step::Link(id, link) => self.hosts.iter_mut().find(|h| h.id == id).unwrap().link = link,
            Step::Observe(id) => {
                self.hosts.iter_mut().find(|h| h.id == id).unwrap().observed = self.now;
            }
        }
    }

    pub fn snapshots(&self) -> Vec<FederationNodeSnapshot> {
        self.hosts.iter().map(Host::snapshot).collect()
    }
}

impl Host {
    fn snapshot(&self) -> FederationNodeSnapshot {
        let (labels, expiry, state): (&[&str], _, _) = match self.id {
            'a' => (&["build"], 16, AgentState::Running),
            'b' => (&["build", "gpu"], 12, AgentState::Waiting),
            'c' => (&["gpu"], 15, AgentState::Completed),
            _ => unreachable!(),
        };
        let id = self.id.to_string();
        let agent = |name: &str, state, updated_at_ms| AgentSummary {
            node_id: id.clone(),
            agent_id: name.into(),
            state,
            updated_at_ms,
        };
        let event = |key: &str, name: &str, timestamp_ms| TimelineRecord {
            node_id: id.clone(),
            event_id: key.into(),
            agent_id: name.into(),
            timestamp_ms,
            kind: "update".into(),
            summary: format!("{id}/{key}"),
        };
        FederationNodeSnapshot {
            node: FederationNode {
                node_id: id.clone(),
                display_name: id.clone(),
                labels: labels.iter().map(|s| (*s).into()).collect(),
                role: NodeRole::Developer,
                protocol_version: "1".into(),
                endpoint: None,
                discovered_at_ms: 1,
                expires_at_ms: expiry,
            },
            link_state: match self.link {
                Link::Up => LinkState::Connected,
                Link::Slow => LinkState::Degraded,
                Link::Down => LinkState::Disconnected,
            },
            observed_at_ms: self.observed,
            // Reverse local order, reuse IDs across hosts and tie timestamps within and across hosts.
            agents: vec![
                agent("shared", state, self.observed),
                // Old record, potentially fresh snapshot: age belongs to the source.
                agent("local", AgentState::Starting, 3),
            ],
            timeline: vec![
                event("z", "local", 7),
                event("a", "shared", 7),
                event("m", "shared", 6),
            ],
        }
    }
}
