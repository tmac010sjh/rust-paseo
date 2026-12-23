//! Offline, bounded refresh of independently versioned federation sources.

use std::collections::BTreeMap;

use paseo_protocol::federation::{
    AgentState, AgentSummary, AgentView, FederatedReadView, FederationError, FederationNode,
    FederationNodeSnapshot, LinkState, NodeFreshness, NodeRole, TimelineRecord, TimelineView,
    aggregate_read_only,
};

const MAX_NODES: usize = 3;
const MAX_AGENTS: usize = 4;
const MAX_EVENTS: usize = 8;
const MAX_AGE_MS: u64 = 5;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Ticket {
    node_id: String,
    generation: u64,
}

#[derive(Debug, PartialEq, Eq)]
enum RefreshError {
    GenerationExhausted,
    WrongNode,
    OlderObservation,
    TooManyRows,
    Invalid(FederationError),
}

#[derive(Debug, PartialEq, Eq)]
struct Slot {
    generation: u64,
    pending: bool,
    expires_at_ms: u64,
    source: NodeFreshness,
    agents: Vec<AgentView>,
    timeline: Vec<TimelineView>,
}

#[derive(Default, Debug, PartialEq, Eq)]
struct Cache {
    now_ms: u64,
    last_generation: u64,
    slots: BTreeMap<String, Slot>,
}

impl Cache {
    fn advance(&mut self, elapsed_ms: u64) {
        self.now_ms = self.now_ms.saturating_add(elapsed_ms);
    }

    fn remove(&mut self, node_id: &str) {
        self.slots.remove(node_id);
    }

    // One instance-wide counter prevents ABA on removal or eviction without tombstones.
    fn begin(&mut self, node: &FederationNode) -> Result<Ticket, RefreshError> {
        node.validate().map_err(RefreshError::Invalid)?;
        let generation = self
            .last_generation
            .checked_add(1)
            .ok_or(RefreshError::GenerationExhausted)?;
        self.last_generation = generation;
        let node_id = node.node_id.clone();
        if let Some(slot) = self.slots.get_mut(&node_id) {
            slot.generation = generation;
            slot.pending = true;
        } else {
            if self.slots.len() == MAX_NODES {
                let oldest = self
                    .slots
                    .iter()
                    .min_by_key(|(_, slot)| slot.generation)
                    .unwrap()
                    .0
                    .clone();
                self.remove(&oldest);
            }
            self.slots.insert(
                node_id.clone(),
                Slot {
                    generation,
                    pending: true,
                    expires_at_ms: node.expires_at_ms,
                    source: NodeFreshness {
                        node_id: node_id.clone(),
                        link_state: LinkState::Disconnected,
                        observed_at_ms: 0,
                        stale: true,
                    },
                    agents: Vec::new(),
                    timeline: Vec::new(),
                },
            );
        }
        Ok(Ticket {
            node_id,
            generation,
        })
    }

    fn pending(&mut self, ticket: &Ticket) -> Option<&mut Slot> {
        self.slots
            .get_mut(&ticket.node_id)
            .filter(|slot| slot.pending && slot.generation == ticket.generation)
    }

    fn timeout(&mut self, ticket: &Ticket) -> bool {
        let Some(slot) = self.pending(ticket) else {
            return false;
        };
        slot.pending = false;
        slot.source.link_state = LinkState::Disconnected;
        slot.source.stale = true;
        true
    }

    // Ok(false) is an obsolete delivery. Validate before consuming the live ticket.
    fn reply(
        &mut self,
        ticket: &Ticket,
        snapshot: &FederationNodeSnapshot,
    ) -> Result<bool, RefreshError> {
        let now = self.now_ms;
        let Some(slot) = self.pending(ticket) else {
            return Ok(false);
        };
        if snapshot.node.node_id != ticket.node_id {
            return Err(RefreshError::WrongNode);
        }
        if snapshot.observed_at_ms < slot.source.observed_at_ms {
            return Err(RefreshError::OlderObservation);
        }
        if snapshot.agents.len() > MAX_AGENTS || snapshot.timeline.len() > MAX_EVENTS {
            return Err(RefreshError::TooManyRows);
        }
        let mut shard = aggregate_read_only(std::slice::from_ref(snapshot), now, MAX_AGE_MS)
            .map_err(RefreshError::Invalid)?;
        slot.source = shard.nodes.pop().expect("one input node");
        slot.expires_at_ms = snapshot.node.expires_at_ms;
        slot.agents = shard.agents;
        slot.timeline = shard.timeline;
        slot.pending = false;
        Ok(true)
    }

    fn view(&self) -> FederatedReadView {
        let mut nodes = Vec::with_capacity(self.slots.len());
        let mut agents = Vec::new();
        let mut streams = Vec::new();
        for slot in self.slots.values() {
            let mut source = slot.source.clone();
            // Time is monotone. Only a replacement can make an old shard fresh again.
            source.stale |= self.now_ms >= slot.expires_at_ms
                || self.now_ms - source.observed_at_ms > MAX_AGE_MS;
            let stale = source.stale;
            agents.extend(slot.agents.iter().map(|row| AgentView {
                agent: row.agent.clone(),
                stale,
            }));
            streams.push((slot.timeline.as_slice(), stale));
            nodes.push(source);
        }
        // At most MAX_NODES sorted streams. On equal timestamps min_by_key takes
        // the first stream (node ID order), preserving local event ID order and ties.
        let mut timeline = Vec::new();
        while let Some((rows, stale)) = streams
            .iter_mut()
            .filter(|(rows, _)| !rows.is_empty())
            .min_by_key(|(rows, _)| rows[0].event.timestamp_ms)
        {
            timeline.push(TimelineView {
                event: rows[0].event.clone(),
                stale: *stale,
            });
            *rows = &rows[1..];
        }
        FederatedReadView {
            generated_at_ms: self.now_ms,
            partial: nodes.iter().any(|node| node.stale),
            nodes,
            agents,
            timeline,
        }
    }
}

fn sample(id: &str, now: u64, revision: u64) -> FederationNodeSnapshot {
    FederationNodeSnapshot {
        node: FederationNode {
            node_id: id.into(),
            display_name: id.into(),
            role: NodeRole::Developer,
            labels: Default::default(),
            endpoint: None,
            protocol_version: "1".into(),
            discovered_at_ms: now,
            expires_at_ms: now + 10,
        },
        link_state: LinkState::Connected,
        observed_at_ms: now,
        agents: ["shared", "local"]
            .into_iter()
            .map(|agent_id| AgentSummary {
                node_id: id.into(),
                agent_id: agent_id.into(),
                state: if revision.is_multiple_of(2) {
                    AgentState::Waiting
                } else {
                    AgentState::Running
                },
                updated_at_ms: now,
            })
            .collect(),
        timeline: [
            (now, "z"),
            (now, "a"),
            (now.saturating_sub(1), "b"),
            (now, "a"),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, (timestamp_ms, event_id))| TimelineRecord {
            node_id: id.into(),
            agent_id: "shared".into(),
            event_id: event_id.into(),
            timestamp_ms,
            kind: "update".into(),
            summary: format!("{id}/{revision}/{i}"),
        })
        .collect(),
    }
}

fn main() {
    let mut cache = Cache::default();
    cache.advance(10);
    let a = sample("a", 10, 1);
    let b = sample("b", 10, 2);
    let first = cache.begin(&a.node).unwrap();
    let second = cache.begin(&b.node).unwrap();
    cache.reply(&second, &b).unwrap();
    cache.timeout(&first);
    let retry = cache.begin(&a.node).unwrap();
    let late = cache.reply(&first, &a).unwrap();
    println!("late accepted={late}, partial={}", cache.view().partial);
    cache.advance(1);
    cache
        .reply(&retry, &sample("a", 11, retry.generation))
        .unwrap();
    let view = cache.view();
    println!(
        "recovered: partial={}, agents={}, events={}",
        view.partial,
        view.agents.len(),
        view.timeline.len()
    );
}

#[cfg(test)]
#[path = "federation_refresh/differential.rs"]
mod differential;
#[cfg(test)]
#[path = "federation_refresh/tests.rs"]
mod tests;
