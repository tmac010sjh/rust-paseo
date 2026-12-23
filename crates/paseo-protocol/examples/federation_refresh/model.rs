//! Reconstruct the result from the input log, not from Cache or aggregated shards.

use super::{Observation, START_MS, Shape, Step, payload};
use paseo_protocol::federation::{
    AgentView, FederatedReadView, LinkState, NodeFreshness, TimelineView,
};

// Each residence ends on removal or eviction. Keep all starts in the current
// residence so even a timeout following several other starts can look back.
struct Residence {
    id: char,
    starts: Vec<(usize, usize)>, // (request number, log position)
}

pub(super) fn recompute(log: &[Step]) -> Observation {
    let mut residents: Vec<Residence> = Vec::new();
    let mut issued = 0;
    let mut now = START_MS;
    let mut times = Vec::new();
    for (pos, &step) in log.iter().enumerate() {
        match step {
            Step::Start(id) => {
                issued += 1;
                let mut entry = match residents.iter().position(|r| r.id == id) {
                    Some(index) => residents.remove(index),
                    None => Residence { id, starts: vec![] },
                };
                entry.starts.push((issued, pos));
                residents.push(entry);
                if residents.len() > 3 {
                    residents.remove(0);
                }
            }
            Step::Remove(id) => residents.retain(|r| r.id != id),
            Step::Tick(delta) => now += u64::from(delta),
            Step::Reply(..) | Step::Timeout(_) => {}
        }
        times.push(now);
    }

    let mut accepted = false;
    let mut active = Vec::new();
    let mut nodes = Vec::new();
    let mut agents = Vec::new();
    let mut timeline = Vec::new();
    for entry in residents {
        let id = entry.id.to_string();
        let mut data = payload(&id, 0, 0, Shape::Empty);
        data.link_state = LinkState::Disconnected;
        // A request owns the half-open interval up to its successor. Only the
        // first terminal event in that interval counts, regardless of later ties.
        for (i, &(request, start)) in entry.starts.iter().enumerate() {
            let next = entry.starts.get(i + 1);
            let end = next.map_or(log.len(), |&(_, position)| position);
            let finish = (start + 1..end).find(
                |&pos| matches!(log[pos], Step::Reply(n, _) | Step::Timeout(n) if n == request),
            );
            if next.is_none() {
                active.push((id.clone(), request as u64, finish.is_none()));
            }
            if let Some(pos) = finish {
                accepted |= pos + 1 == log.len();
                match log[pos] {
                    Step::Reply(_, shape) => data = payload(&id, times[pos], request, shape),
                    Step::Timeout(_) => data.link_state = LinkState::Disconnected,
                    _ => unreachable!(),
                }
            }
        }
        let fresh = data.link_state == LinkState::Connected
            && now < data.node.expires_at_ms
            && now <= data.observed_at_ms + 5;
        nodes.push(NodeFreshness {
            node_id: id,
            link_state: data.link_state,
            observed_at_ms: data.observed_at_ms,
            stale: !fresh,
        });
        agents.extend(data.agents.into_iter().map(|agent| AgentView {
            agent,
            stale: !fresh,
        }));
        timeline.extend(data.timeline.into_iter().map(|event| TimelineView {
            event,
            stale: !fresh,
        }));
    }
    active.sort();
    nodes.sort_by_key(|row| row.node_id.clone());
    agents.sort_by_key(|row| (row.agent.node_id.clone(), row.agent.agent_id.clone()));
    timeline.sort_by_key(|row| {
        (
            row.event.timestamp_ms,
            row.event.node_id.clone(),
            row.event.event_id.clone(),
        )
    });
    Observation {
        accepted,
        active,
        view: FederatedReadView {
            generated_at_ms: now,
            partial: nodes.iter().any(|row| row.stale),
            nodes,
            agents,
            timeline,
        },
    }
}
