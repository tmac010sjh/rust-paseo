//! Offline pagination of one immutable `aggregate_read_only` result.

use std::sync::Arc;

use paseo_protocol::federation::{
    FederatedReadView, FederationError, FederationNode, FederationNodeSnapshot, LinkState,
    NodeRole, TimelineRecord, TimelineView, aggregate_read_only,
};

#[derive(Debug)]
struct Snapshot {
    // Allocation identity, not the generation millisecond. Cursors keep only
    // this token alive, preventing reuse without retaining the entire view.
    identity: Arc<()>,
    view: FederatedReadView,
    valid_until_ms: u64,
}

#[derive(Debug)]
struct Cursor {
    identity: Arc<()>,
    // The aggregate's stable sort permits multiple rows with the same key.
    last_index: usize,
    timestamp_ms: u64,
    node_id: String,
    event_id: String,
}

#[derive(Debug)]
struct Page<'a> {
    generated_at_ms: u64,
    partial: bool,
    timeline: &'a [TimelineView],
    next: Option<Cursor>,
}

#[derive(Debug, PartialEq, Eq)]
enum PageError {
    ZeroLimit,
    OutsideWindow,
    WrongSnapshot,
    InvalidAnchor,
}

impl Snapshot {
    fn capture(
        nodes: &[FederationNodeSnapshot],
        now_ms: u64,
        max_age_ms: u64,
        valid_until_ms: u64,
    ) -> Result<Self, FederationError> {
        Ok(Self {
            identity: Arc::new(()),
            view: aggregate_read_only(nodes, now_ms, max_age_ms)?,
            valid_until_ms,
        })
    }

    fn page(
        &self,
        now_ms: u64,
        after: Option<&Cursor>,
        limit: usize,
    ) -> Result<Page<'_>, PageError> {
        if limit == 0 {
            return Err(PageError::ZeroLimit);
        }
        if !(self.view.generated_at_ms..self.valid_until_ms).contains(&now_ms) {
            return Err(PageError::OutsideWindow);
        }
        let rows = &self.view.timeline;
        let start = if let Some(cursor) = after {
            if !Arc::ptr_eq(&self.identity, &cursor.identity) {
                return Err(PageError::WrongSnapshot);
            }
            let anchor = rows
                .get(cursor.last_index)
                .ok_or(PageError::InvalidAnchor)?;
            if anchor.event.timestamp_ms != cursor.timestamp_ms
                || anchor.event.node_id != cursor.node_id
                || anchor.event.event_id != cursor.event_id
            {
                return Err(PageError::InvalidAnchor);
            }
            cursor.last_index + 1
        } else {
            0
        };
        let end = start.saturating_add(limit).min(rows.len());
        let next = (end < rows.len()).then(|| {
            let event = &rows[end - 1].event;
            Cursor {
                identity: Arc::clone(&self.identity),
                last_index: end - 1,
                timestamp_ms: event.timestamp_ms,
                node_id: event.node_id.clone(),
                event_id: event.event_id.clone(),
            }
        });
        Ok(Page {
            generated_at_ms: self.view.generated_at_ms,
            partial: self.view.partial,
            timeline: &rows[start..end],
            next,
        })
    }
}

fn source(id: &str, events: &[(u64, &str)]) -> FederationNodeSnapshot {
    FederationNodeSnapshot {
        node: FederationNode {
            node_id: id.into(),
            display_name: id.into(),
            role: NodeRole::Developer,
            labels: Default::default(),
            endpoint: None,
            protocol_version: "1".into(),
            discovered_at_ms: 1,
            expires_at_ms: 120,
        },
        link_state: LinkState::Connected,
        observed_at_ms: 95,
        agents: vec![],
        timeline: events
            .iter()
            .map(|&(timestamp_ms, event_id)| TimelineRecord {
                event_id: event_id.into(),
                agent_id: "agent".into(),
                node_id: id.into(),
                timestamp_ms,
                kind: "update".into(),
                summary: format!("{id}/{event_id}"),
            })
            .collect(),
    }
}

fn sample() -> [FederationNodeSnapshot; 3] {
    let mut offline = source("c", &[(88, "a"), (70, "m")]);
    offline.link_state = LinkState::Disconnected;
    [
        offline,
        source("a", &[(88, "z"), (70, "m"), (88, "a")]),
        source("b", &[(88, "a"), (70, "m"), (88, "z")]),
    ]
}

fn main() {
    let snapshot = Snapshot::capture(&sample(), 100, 10, 150).unwrap();
    let mut after = None;
    loop {
        let page = snapshot.page(100, after.as_ref(), 3).unwrap();
        println!("snapshot={} partial={}", page.generated_at_ms, page.partial);
        for row in page.timeline {
            println!(
                "  {} {} stale={}",
                row.event.timestamp_ms, row.event.summary, row.stale
            );
        }
        after = page.next;
        if after.is_none() {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Drive each traversal by the reference slices, not the pager's cursor.
    fn checked_snapshot(nodes: &[FederationNodeSnapshot], now: u64) -> Snapshot {
        let expected = aggregate_read_only(nodes, now, 10).unwrap();
        let snapshot = Snapshot::capture(nodes, now, 10, 150).unwrap();
        for limits in [
            &[1][..],
            &[2],
            &[3],
            &[8],
            &[usize::MAX],
            &[1, 2, usize::MAX],
        ] {
            let mut remaining = expected.timeline.as_slice();
            let mut joined = Vec::new();
            let mut after = None;
            for &limit in limits.iter().cycle() {
                // Advance beyond source leases without re-aging the frozen rows.
                let read_at = if after.is_none() { now } else { 149 };
                let page = snapshot.page(read_at, after.as_ref(), limit).unwrap();
                let (want, rest) = remaining.split_at(limit.min(remaining.len()));
                assert_eq!(page.generated_at_ms, expected.generated_at_ms);
                assert_eq!(page.partial, expected.partial);
                assert_eq!(page.timeline, want);
                assert_eq!(page.next.is_some(), !rest.is_empty());
                joined.extend_from_slice(page.timeline);
                if rest.is_empty() {
                    break;
                }
                after = page.next;
                remaining = rest;
            }
            assert_eq!(joined, expected.timeline);
        }
        snapshot
    }

    #[test]
    fn shuffled_sources_and_same_millisecond_ties_match_every_page() {
        let nodes = sample();
        let baseline = aggregate_read_only(&nodes, 100, 10).unwrap();
        for order in [
            [0_usize, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            for mask in 0..8 {
                let input = order.map(|i| {
                    let mut node = nodes[i].clone();
                    if mask & (1 << i) != 0 {
                        node.timeline.reverse();
                    }
                    node
                });
                assert_eq!(checked_snapshot(&input, 100).view, baseline);
            }
        }
    }

    #[test]
    fn identical_sort_keys_keep_each_occurrence_in_input_order() {
        let mut node = source("a", &[(80, "dup"); 4]);
        node.timeline[1].summary = "second occurrence".into();
        node.timeline[3].summary = "fourth occurrence".into();
        checked_snapshot(&[node], 100);
    }

    #[test]
    fn lease_and_observation_age_have_different_expiry_boundaries() {
        let mut lease = source("a", &[(80, "m")]);
        lease.node.expires_at_ms = 100;
        let mut cache = source("b", &[(80, "m")]);
        cache.observed_at_ms = 90;
        let nodes = [cache, lease];
        for (now, stale) in [
            (99, [false, false]),
            (100, [true, false]),
            (101, [true, true]),
        ] {
            let snapshot = checked_snapshot(&nodes, now);
            let page = snapshot.page(now, None, 2).unwrap();
            assert_eq!(page.partial, stale.contains(&true));
            assert_eq!([page.timeline[0].stale, page.timeline[1].stale], stale);
        }
    }

    #[test]
    fn partial_includes_sources_without_any_rows() {
        assert!(!checked_snapshot(&[], 100).view.partial);
        let mut expired = source("empty", &[]);
        expired.node.expires_at_ms = 100;
        assert!(
            checked_snapshot(std::slice::from_ref(&expired), 100)
                .view
                .partial
        );
        let fresh = source("a", &[(80, "m"), (81, "n")]);
        let snapshot = checked_snapshot(&[fresh, expired], 100);
        assert!(snapshot.view.partial);
        assert!(snapshot.view.timeline.iter().all(|row| !row.stale));
    }

    #[test]
    fn same_millisecond_replacement_rejects_old_cursor_even_if_anchor_matches() {
        let mut nodes = sample();
        let old = checked_snapshot(&nodes, 100);
        let cursor = old.page(100, None, 3).unwrap().next.unwrap();
        let identical = checked_snapshot(&nodes, 100);
        assert_eq!(
            identical.page(100, Some(&cursor), 1).unwrap_err(),
            PageError::WrongSnapshot
        );
        nodes[1].timeline[2].summary = "revised".into();
        let replay = old.page(149, Some(&cursor), 1).unwrap();
        assert_eq!(replay.timeline[0].event.summary, "a/a");
        assert_eq!(
            old.page(150, Some(&cursor), 1).unwrap_err(),
            PageError::OutsideWindow
        );
        drop(old);
        let replacement = checked_snapshot(&nodes, 100);
        assert_eq!(
            replacement.page(100, Some(&cursor), 1).unwrap_err(),
            PageError::WrongSnapshot
        );
        assert_eq!(replacement.view.timeline[3].event.summary, "revised");
    }

    #[test]
    fn invalid_inputs_do_not_restart_pagination() {
        let node = source("a", &[(80, "a"), (80, "b")]);
        let duplicate = [node.clone(), node];
        assert_eq!(
            Snapshot::capture(&duplicate, 100, 10, 150).unwrap_err(),
            FederationError::DuplicateNode("a".into())
        );
        let snapshot = checked_snapshot(&duplicate[..1], 100);
        assert_eq!(
            snapshot.page(100, None, 0).unwrap_err(),
            PageError::ZeroLimit
        );
        assert_eq!(
            snapshot.page(99, None, 1).unwrap_err(),
            PageError::OutsideWindow
        );
        let mut cursor = snapshot.page(100, None, 1).unwrap().next.unwrap();
        cursor.last_index = 1;
        assert_eq!(
            snapshot.page(100, Some(&cursor), 1).unwrap_err(),
            PageError::InvalidAnchor
        );
        cursor.last_index = usize::MAX;
        assert_eq!(
            snapshot.page(100, Some(&cursor), 1).unwrap_err(),
            PageError::InvalidAnchor
        );
    }
}
