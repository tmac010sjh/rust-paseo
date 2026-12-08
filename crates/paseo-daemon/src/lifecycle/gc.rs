//! Bounded, fair TTL selection; no filesystem deletion or storage ownership here.

use serde::{Deserialize, Serialize};

pub const DEFAULT_CREATIONS_TTL_MS: u64 = 7 * 24 * 60 * 60 * 1000;
pub const DEFAULT_GC_INTERVAL_MS: u64 = 60 * 60 * 1000;
pub const DEFAULT_GC_SCAN_LIMIT: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryKind {
    File,
    Directory,
    Symlink,
    Other,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GcEntry {
    pub name: String,
    pub kind: EntryKind,
    pub modified_ms: Option<u64>,
    pub inode: u64,
    pub size: u64,
    pub active: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct GcPolicy {
    pub ttl_ms: u64,
    pub scan_limit: usize,
}

impl Default for GcPolicy {
    fn default() -> Self {
        Self {
            ttl_ms: DEFAULT_CREATIONS_TTL_MS,
            scan_limit: DEFAULT_GC_SCAN_LIMIT,
        }
    }
}

/// Fingerprint is required for revalidation under the storage creation lock.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GcCandidate {
    pub name: String,
    pub modified_ms: u64,
    pub inode: u64,
    pub size: u64,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GcPlan {
    pub scanned: usize,
    pub next_cursor: usize,
    pub candidates: Vec<GcCandidate>,
}

pub fn plan_gc(
    entries: &[GcEntry],
    cursor: usize,
    now_ms: u64,
    policy: GcPolicy,
) -> Result<GcPlan, &'static str> {
    if policy.ttl_ms == 0 || policy.scan_limit == 0 {
        return Err("GC limits must be positive");
    }
    let mut plan = GcPlan {
        scanned: 0,
        next_cursor: 0,
        candidates: Vec::new(),
    };
    if entries.is_empty() {
        return Ok(plan);
    }
    let mut index = cursor % entries.len();
    for _ in 0..policy.scan_limit.min(entries.len()) {
        let entry = &entries[index];
        plan.scanned += 1;
        index = if index + 1 == entries.len() {
            0
        } else {
            index + 1
        };
        if entry.kind != EntryKind::File || entry.active || !safe_leaf(&entry.name) {
            continue;
        }
        let Some(modified) = entry.modified_ms else {
            continue;
        };
        if now_ms
            .checked_sub(modified)
            .is_some_and(|age| age >= policy.ttl_ms)
        {
            plan.candidates.push(GcCandidate {
                name: entry.name.clone(),
                modified_ms: modified,
                inode: entry.inode,
                size: entry.size,
            });
        }
    }
    plan.next_cursor = index;
    Ok(plan)
}

fn safe_leaf(name: &str) -> bool {
    !name.is_empty() && name != "." && name != ".." && !name.contains(['/', '\0'])
}
