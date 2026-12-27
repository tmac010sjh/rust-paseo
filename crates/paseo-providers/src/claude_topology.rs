//! Released Claude compact-boundary branch selection (compat PRD §49).
//!
//! Work only on the reader's bounded snapshot, in its blocking task. Raw file
//! order is retained in the fork; relinking is used solely to choose live IDs.
use std::collections::{HashMap, HashSet};

use serde_json::Value;

use crate::claude_transcript::TranscriptError;

type Result<T> = std::result::Result<T, TranscriptError>;

// Nested compactions and malicious cycles must not monopolize a blocking worker.
#[derive(Default)]
struct Work(usize);
impl Work {
    fn charge(&mut self, amount: usize) -> Result<()> {
        self.0 = self.0.checked_add(amount).ok_or(TranscriptError::Budget)?;
        if self.0 > 4 * 1024 * 1024 {
            return Err(TranscriptError::Budget);
        }
        Ok(())
    }
}

struct Replay {
    rows: Vec<usize>,
    terminal: Option<usize>,
}
fn message(row: &Value) -> bool {
    row["type"] == "user" || row["type"] == "assistant"
}
fn boundary(row: &Value) -> bool {
    row["type"] == "system" && row["subtype"] == "compact_boundary"
}

/// SDK IUe: pin the desired replay with a synthetic final system child, then
/// remove stale boundaries/ancestors/descendants until ordinary replay agrees.
/// Every successful iteration removes at least one row; all traversals charge
/// the same finite work budget. Never mutate caller data on an error.
pub(crate) fn prune(entries: &mut Vec<Value>) -> Result<()> {
    if entries.is_empty() || !entries.iter().any(boundary) {
        return Ok(());
    }
    let mut work = Work::default();
    let by_id = index(entries)?;
    let desired = replay(entries, &by_id, &HashSet::new(), true, &mut work)?;
    let Some(&start) = desired.rows.first() else {
        return Ok(());
    };
    let mut live = HashSet::new();
    for seed in std::iter::once(entries.len() - 1).chain(desired.rows.iter().copied()) {
        let mut next = Some(seed);
        while let Some(i) = next {
            work.charge(1)?;
            if !live.insert(i) {
                break;
            }
            next = parent(&entries[i], &by_id);
        }
    }
    let removable = |i: usize| !live.contains(&i) && i >= start;
    let mut omitted = HashSet::new();
    for (i, row) in entries.iter().enumerate() {
        work.charge(1)?;
        if boundary(row)
            && removable(i)
            && !super::claude_transcript::compact_references(row)
                .filter_map(Value::as_str)
                .filter_map(|id| by_id.get(id))
                .any(|i| live.contains(i))
        {
            remove(entries, &by_id, i, &removable, &mut omitted, &mut work)?;
        }
    }
    let desired: HashSet<_> = desired.rows.into_iter().collect();
    loop {
        let current = replay(entries, &by_id, &omitted, false, &mut work)?;
        if current.rows.len() == desired.len() && current.rows.iter().all(|i| desired.contains(i)) {
            break;
        }
        let Some(terminal) = current.terminal.filter(|i| removable(*i)) else {
            break;
        };
        let previous = omitted.len();
        remove(
            entries,
            &by_id,
            terminal,
            &removable,
            &mut omitted,
            &mut work,
        )?;
        if omitted.len() == previous {
            return Err(TranscriptError::Unsupported);
        }
    }
    let mut i = 0;
    entries.retain(|_| {
        let keep = !omitted.contains(&i);
        i += 1;
        keep
    });
    Ok(())
}

fn remove(
    entries: &[Value],
    by_id: &HashMap<&str, usize>,
    seed: usize,
    removable: &impl Fn(usize) -> bool,
    omitted: &mut HashSet<usize>,
    work: &mut Work,
) -> Result<()> {
    let mut next = Some(seed);
    while let Some(i) = next {
        work.charge(1)?;
        if !removable(i) || !omitted.insert(i) {
            break;
        }
        next = parent(&entries[i], by_id);
    }
    // The released SDK makes one file-order pass, not a transitive graph sort.
    for (i, row) in entries.iter().enumerate() {
        work.charge(1)?;
        if parent(row, by_id).is_some_and(|p| omitted.contains(&p)) {
            omitted.insert(i);
        }
    }
    Ok(())
}
fn index(entries: &[Value]) -> Result<HashMap<&str, usize>> {
    let mut result = HashMap::new();
    for (i, row) in entries.iter().enumerate() {
        let id = row["uuid"].as_str().ok_or(TranscriptError::Invalid)?;
        if result.insert(id, i).is_some() {
            return Err(TranscriptError::Unsupported);
        }
    }
    Ok(result)
}
fn parent(row: &Value, by_id: &HashMap<&str, usize>) -> Option<usize> {
    row["parentUuid"]
        .as_str()
        .and_then(|id| by_id.get(id))
        .copied()
}

fn replay(
    entries: &[Value],
    by_id: &HashMap<&str, usize>,
    omitted: &HashSet<usize>,
    sentinel: bool,
    work: &mut Work,
) -> Result<Replay> {
    work.charge(entries.len())?;
    let active = |i: usize| !omitted.contains(&i);
    let lookup = |id: &Value| {
        id.as_str()
            .and_then(|id| by_id.get(id))
            .copied()
            .filter(|i| active(*i))
    };
    let mut parents: Vec<_> = entries.iter().map(|e| lookup(&e["parentUuid"])).collect();
    let mut sentinel_parent = sentinel.then_some(entries.len() - 1);
    // SDK $p rewrites preserved edges for selection only. Unknown UUIDs are
    // dangling edges; preservedMessages with a missing member is ignored.
    for (_, row) in entries
        .iter()
        .enumerate()
        .filter(|(i, e)| active(*i) && boundary(e))
    {
        let metadata = &row["compactMetadata"];
        if let Some(preserved) = metadata
            .get("preservedMessages")
            .filter(|v| !v.is_null() && **v != Value::Bool(false))
        {
            let ids = preserved["uuids"]
                .as_array()
                .ok_or(TranscriptError::Unsupported)?;
            work.charge(ids.len())?;
            let retained: Option<Vec<_>> = ids.iter().map(lookup).collect();
            let Some(retained) = retained.filter(|ids| !ids.is_empty()) else {
                continue;
            };
            let anchor = lookup(&preserved["anchorUuid"]);
            let mut prior = anchor;
            for &id in &retained {
                parents[id] = prior;
                prior = Some(id);
            }
            if sentinel && anchor.is_some() && sentinel_parent == anchor {
                sentinel_parent = prior;
            }
            work.charge(entries.len())?;
            for (j, edge) in parents.iter_mut().enumerate().filter(|(j, _)| active(*j)) {
                if entries[j]["parentUuid"].is_string() || edge.is_some() {
                    // Compare resolved edges only when the anchor exists. A
                    // dangling anchor is compared by its original string.
                    let matches = anchor.map_or_else(
                        || entries[j]["parentUuid"] == preserved["anchorUuid"],
                        |a| *edge == Some(a),
                    );
                    if matches && j != retained[0] {
                        *edge = prior;
                    }
                }
            }
        } else if let Some(segment) = metadata.get("preservedSegment").filter(|v| v.is_object()) {
            let head = lookup(&segment["headUuid"]);
            let anchor = lookup(&segment["anchorUuid"]);
            if let Some(head) = head {
                parents[head] = anchor;
            }
            if sentinel && anchor.is_some() && sentinel_parent == anchor {
                sentinel_parent = lookup(&segment["tailUuid"]);
            }
            work.charge(entries.len())?;
            for (j, edge) in parents.iter_mut().enumerate().filter(|(j, _)| active(*j)) {
                let matches = anchor.map_or_else(
                    || {
                        entries[j]["parentUuid"].is_string()
                            && entries[j]["parentUuid"] == segment["anchorUuid"]
                    },
                    |a| *edge == Some(a),
                );
                if matches && Some(j) != head {
                    *edge = lookup(&segment["tailUuid"]);
                }
            }
        }
    }
    let mut has_child = HashSet::new();
    let mut has_any_child = HashSet::new();
    for (i, row) in entries.iter().enumerate().filter(|(i, _)| active(*i)) {
        if let Some(p) = parents[i] {
            has_any_child.insert(p);
            if eligible(row) {
                has_child.insert(p);
            }
        }
    }
    if let Some(p) = sentinel_parent {
        has_any_child.insert(p);
        has_child.insert(p);
    }
    // A synthetic child after the last raw row wins candidate order and pins
    // its ancestor conversation. It is never returned as a replay row.
    let mut candidates: Vec<_> = (0..entries.len())
        .rev()
        .filter(|i| active(*i) && eligible(&entries[*i]) && !has_child.contains(i))
        .map(|i| (i, false))
        .collect();
    if let Some(p) = sentinel_parent {
        candidates.insert(0, (p, true));
    }
    let mut dead = HashSet::new();
    let mut selected = None;
    let mut terminal = None;
    for (candidate, synthetic) in candidates {
        let mut path = HashSet::new();
        let mut next = Some(candidate);
        while let Some(i) = next {
            work.charge(1)?;
            if dead.contains(&i) || !path.insert(i) {
                break;
            }
            if message(&entries[i]) {
                selected = Some(i);
                terminal = (!synthetic).then_some(candidate);
                break;
            }
            next = parents[i];
        }
        if selected.is_some() {
            break;
        }
        dead.extend(path);
    }
    if selected.is_none() {
        let mut fallback = HashSet::new();
        for leaf in (0..entries.len()).filter(|i| active(*i) && !has_any_child.contains(i)) {
            let mut path = HashSet::new();
            let mut next = Some(leaf);
            while let Some(i) = next {
                work.charge(1)?;
                if !path.insert(i) {
                    break;
                }
                if message(&entries[i]) {
                    fallback.insert(i);
                    break;
                }
                next = parents[i];
            }
        }
        selected = fallback
            .iter()
            .copied()
            .filter(|i| eligible(&entries[*i]) && entries[*i]["isMeta"] != true)
            .max()
            .or_else(|| fallback.into_iter().max());
    }
    let mut rows = Vec::new();
    let mut seen = HashSet::new();
    let mut next = selected;
    while let Some(i) = next {
        work.charge(1)?;
        if !seen.insert(i) {
            break;
        }
        rows.push(i);
        next = parents[i];
    }
    rows.reverse();
    add_fragments(entries, &parents, omitted, &mut rows, &mut seen, work)?;
    Ok(Replay { rows, terminal })
}
fn native_id(row: &Value) -> Option<&str> {
    (row["type"] == "assistant")
        .then(|| row["message"]["id"].as_str())
        .flatten()
}
fn tool_ids<'a>(row: &'a Value, kind: &str, key: &str) -> Vec<&'a str> {
    row["message"]["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|v| v["type"] == kind)
        .filter_map(|v| v[key].as_str())
        .collect()
}

// SDK PMe: retain assistant fragments sharing a native response ID, then the
// matching tool results. Otherwise pruning can erase a boundary that still owns
// a live fragment, and the resulting CLI context differs from published replay.
fn add_fragments(
    entries: &[Value],
    parents: &[Option<usize>],
    omitted: &HashSet<usize>,
    rows: &mut Vec<usize>,
    seen: &mut HashSet<usize>,
    work: &mut Work,
) -> Result<()> {
    let representatives: HashMap<_, _> = rows
        .iter()
        .filter_map(|i| Some((native_id(&entries[*i])?, *i)))
        .collect();
    if representatives.is_empty() {
        return Ok(());
    }
    let mut groups: HashMap<&str, Vec<usize>> = HashMap::new();
    let mut owners: HashMap<&str, Option<usize>> = HashMap::new();
    let mut results = Vec::new();
    for (i, row) in entries
        .iter()
        .enumerate()
        .filter(|(i, _)| !omitted.contains(i))
    {
        work.charge(1)?;
        if let Some(id) = native_id(row) {
            groups.entry(id).or_default().push(i);
            for call in tool_ids(row, "tool_use", "id") {
                work.charge(1)?;
                owners
                    .entry(call)
                    .and_modify(|prior| {
                        if prior.is_some_and(|p| native_id(&entries[p]) != Some(id)) {
                            *prior = None;
                        }
                    })
                    .or_insert(Some(i));
            }
        } else if row["type"] == "user"
            && row["parentUuid"].as_str().is_some_and(|p| !p.is_empty())
            && !tool_ids(row, "tool_result", "tool_use_id").is_empty()
        {
            results.push(i);
        }
    }
    let mut by_assistant: HashMap<usize, Vec<usize>> = HashMap::new();
    for i in results {
        if let Some(p) = parents[i] {
            by_assistant.entry(p).or_default().push(i);
        }
        for call in tool_ids(&entries[i], "tool_result", "tool_use_id") {
            work.charge(1)?;
            if let Some(Some(owner)) = owners.get(call)
                && entries[i].get("agentId") == entries[*owner].get("agentId")
            {
                let values = by_assistant.entry(*owner).or_default();
                work.charge(values.len())?;
                if !values.contains(&i) {
                    values.push(i);
                }
            }
        }
    }
    let used_calls: HashSet<_> = rows
        .iter()
        .flat_map(|i| tool_ids(&entries[*i], "tool_result", "tool_use_id"))
        .collect();
    let mut additions = HashMap::new();
    let mut done = HashSet::new();
    for &i in rows.iter().filter(|i| native_id(&entries[**i]).is_some()) {
        let id = native_id(&entries[i]).expect("assistant");
        if !done.insert(id) {
            continue;
        }
        let members = &groups[id];
        work.charge(members.len() + used_calls.len())?;
        let member_ids: HashSet<_> = members.iter().copied().collect();
        let mut fragments: Vec<_> = members
            .iter()
            .copied()
            .filter(|i| !seen.contains(i))
            .collect();
        let mut direct = Vec::new();
        let mut indirect = Vec::new();
        let mut gathered = HashSet::new();
        for member in members {
            for &result in by_assistant.get(member).into_iter().flatten() {
                work.charge(1)?;
                if seen.contains(&result) || !gathered.insert(result) {
                    continue;
                }
                if parents[result].is_some_and(|p| member_ids.contains(&p)) {
                    direct.push(result);
                } else {
                    indirect.push(result);
                }
            }
        }
        let mut calls = used_calls.clone();
        for &result in &direct {
            calls.extend(tool_ids(&entries[result], "tool_result", "tool_use_id"));
        }
        indirect.sort_unstable();
        for result in indirect {
            let ids = tool_ids(&entries[result], "tool_result", "tool_use_id");
            work.charge(ids.len())?;
            if ids.iter().any(|id| {
                !calls.contains(id)
                    && owners
                        .get(id)
                        .is_some_and(|owner| owner.is_some_and(|owner| member_ids.contains(&owner)))
            }) {
                calls.extend(ids);
                direct.push(result);
            }
        }
        fragments.sort_by_key(|i| entries[*i]["timestamp"].as_str().unwrap_or(""));
        direct.sort_by_key(|i| entries[*i]["timestamp"].as_str().unwrap_or(""));
        fragments.extend(direct);
        seen.extend(fragments.iter().copied());
        additions.insert(representatives[id], fragments);
    }
    let mut output = Vec::new();
    for &i in rows.iter() {
        output.push(i);
        output.extend(additions.remove(&i).unwrap_or_default());
    }
    *rows = output;
    Ok(())
}

fn eligible(row: &Value) -> bool {
    // IUe normalizes team/sidechain fields before native replay selection.
    row["type"] != "progress"
        && !(row["type"] == "attachment" && row["attachment"]["type"] == "fork_briefing")
}

#[cfg(test)]
#[path = "claude_topology_tests.rs"]
mod boundary_tests;
