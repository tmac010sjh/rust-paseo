//! Pure timeline reduction shared by durable writers and frozen readers.
//! Identities own stable source anchors; source coverage survives retirement.
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use crate::timeline_payload::{Arena, Payload};
use crate::{Result, StorageError, TimelineRetirement, TimelineRow};
use paseo_protocol::{AgentMetric, AgentTimelineItem};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const MAX_SAFE_SEQUENCE: u64 = 9_007_199_254_740_991;

const MAX_BYTES: usize = 4 * 1024 * 1024;
const MAX_ROWS: usize = 8192;
/// Fold down to three quarters so folding amortizes instead of running on
/// every append once the working set reaches its row budget.
const FOLD_TARGET: usize = MAX_ROWS * 3 / 4;
/// Total resident rows before rows start collapsing into coverage-only spans.
/// Keep this close to the hot window: cold rows retain identity/coverage
/// metadata even after their bodies move to the overflow file, so a large
/// cold ceiling would still make a sustained stream grow its heap working set.
/// Older bodies remain recoverable from the durable timeline after folding.
const MAX_COLD_ROWS: usize = MAX_ROWS * 2;
const MAX_RANGES: usize = 32768;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Range {
    start_seq: u64,
    end_seq: u64,
}

// Nearly every projected row has one contiguous source span. Keep that
// span in the row until an interleaved event creates an actual gap. Both
// variants encode the same array as the timeline protocol.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged)]
enum SourceRanges {
    Single([Range; 1]),
    Multiple(Vec<Range>),
}

impl SourceRanges {
    fn as_slice(&self) -> &[Range] {
        match self {
            Self::Single(one) => one,
            Self::Multiple(ranges) => ranges,
        }
    }

    fn absorb(&mut self, next: &Range) {
        let last = match self {
            Self::Single([one]) => Some(one),
            Self::Multiple(ranges) => ranges.last_mut(),
        };
        if let Some(last) = last
            && next.start_seq <= last.end_seq.saturating_add(1)
        {
            last.end_seq = last.end_seq.max(next.end_seq);
            return;
        }
        match self {
            Self::Single([one]) => *self = Self::Multiple(vec![one.clone(), next.clone()]),
            Self::Multiple(ranges) => ranges.push(next.clone()),
        }
    }
}

// Reuse only the immediately preceding identifier. This keeps ownership
// local to live rows and snapshots, even when every turn has a new ID.
fn shared_label(value: &str, previous: Option<&Arc<str>>) -> Arc<str> {
    previous
        .filter(|s| s.as_ref() == value)
        .cloned()
        .unwrap_or_else(|| Arc::from(value))
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Entry {
    provider: Arc<str>,
    #[serde(skip)]
    provider_explicit: bool,
    // Compute this from canonical writer metadata, before spilling the body.
    #[serde(skip)]
    agent_prompt: bool,
    item: Payload,
    timestamp: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    turn_id: Option<Arc<str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    // Avoid reserving four inline JSON objects for every ordinary text
    // entry. Some(Box::new(Value::Null)) still serializes as explicit null.
    turn_metrics: Option<Box<Value>>,
    seq_start: u64,
    seq_end: u64,
    source_seq_ranges: SourceRanges,
    collapsed: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider_message_id: Option<Box<Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider_prompt_batch_start_seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider_prompt_text: Option<Box<Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rejected: Option<Box<Value>>,
}

pub(crate) struct PromptMember<'a> {
    pub seq: u64,
    pub item: &'a Value,
    pub provider_message_id: Option<&'a Value>,
    pub batch_start_seq: Option<u64>,
}

impl Entry {
    /// Fuse canonical-to-projection conversion at the decoded row boundary.
    fn from_row(row: &TimelineRow, provider: &str, previous: Option<&Entry>) -> Result<Self> {
        let invalid = || StorageError::Invalid("Invalid persisted timeline event");
        if row.seq > MAX_SAFE_SEQUENCE
            || row
                .entry
                .extra
                .get("provider")
                .is_some_and(|value| !value.is_string())
        {
            return Err(invalid());
        }
        let turn_id = row
            .entry
            .extra
            .get("turnId")
            .map(|value| value.as_str().ok_or_else(invalid))
            .transpose()?
            .filter(|id| !id.is_empty())
            .map(|id| shared_label(id, previous.and_then(|e| e.turn_id.as_ref())));
        let item: AgentTimelineItem =
            serde_json::from_value(row.entry.item.clone()).map_err(|_| invalid())?;
        let turn_metrics = row
            .entry
            .extra
            .get("turnMetrics")
            .map(|value| {
                serde_json::from_value::<Vec<AgentMetric>>(value.clone())
                    .map(|metrics| serde_json::to_value(metrics).expect("protocol metrics"))
                    .map_err(|_| invalid())
            })
            .transpose()?;
        Ok(Self {
            agent_prompt: row.entry.item["type"] == "tool_call"
                && crate::timeline_prompts::is_prompt(row),
            provider_explicit: row
                .entry
                .extra
                .get("provider")
                .and_then(Value::as_str)
                .is_some_and(|p| !p.is_empty()),
            provider: shared_label(
                row.entry
                    .extra
                    .get("provider")
                    .and_then(Value::as_str)
                    .filter(|value| !value.is_empty())
                    .unwrap_or(provider),
                previous.map(|e| &e.provider),
            ),
            item: serde_json::to_value(item).expect("protocol item").into(),
            timestamp: row.entry.timestamp.clone(),
            turn_id,
            turn_metrics: turn_metrics.map(Box::new),
            seq_start: row.seq,
            seq_end: row.seq,
            source_seq_ranges: SourceRanges::Single([Range {
                start_seq: row.seq,
                end_seq: row.seq,
            }]),
            collapsed: vec![],
            provider_message_id: row
                .entry
                .extra
                .get("providerMessageId")
                .cloned()
                .map(Box::new),
            provider_prompt_batch_start_seq: row
                .entry
                .extra
                .get("providerPromptBatchStartSeq")
                .and_then(Value::as_u64),
            provider_prompt_text: row
                .entry
                .extra
                .get("providerPromptText")
                .cloned()
                .map(Box::new),
            rejected: row.entry.extra.get("rejected").cloned().map(Box::new),
        })
    }

    fn kind(&self) -> &str {
        self.item.kind()
    }

    fn identity(&self) -> Option<String> {
        match self.kind() {
            // A prompt is immutable, even if a tool later reuses its call ID.
            "tool_call" if !self.agent_prompt => {
                self.item.metadata()["callId"].as_str().map(str::to_owned)
            }
            // JS template interpolation uses "undefined" for absent pluginId.
            "plugin" => Some(format!(
                "{}/{}",
                self.item.metadata()["pluginId"]
                    .as_str()
                    .unwrap_or("undefined"),
                self.item.metadata()["id"].as_str().unwrap_or("undefined")
            )),
            _ => None,
        }
    }

    fn collapse(&mut self, kind: &str) {
        if !self.collapsed.iter().any(|value| value == kind) {
            self.collapsed.push(kind.into());
        }
    }

    fn absorb_source(&mut self, incoming: &Self, kind: &str) {
        for range in incoming.source_seq_ranges.as_slice() {
            self.source_seq_ranges.absorb(range);
        }
        self.seq_end = self.seq_end.max(incoming.seq_end);
        self.timestamp.clone_from(&incoming.timestamp);
        self.collapse(kind);
    }

    fn continues_turn(&self, next: &Self) -> bool {
        if let (Some(previous), Some(next)) = (&self.turn_id, &next.turn_id) {
            return previous == next;
        }
        !matches!(next.kind(), "user_message" | "provider_switch")
            && !(next.kind() == "tool_call"
                && matches!(
                    next.item.metadata()["name"].as_str(),
                    Some(
                        "heartbeat"
                            | "agent_message"
                            | "agent_finished"
                            | "agent_errored"
                            | "agent_needs_permission"
                            | "agent_closed"
                    )
                ))
    }
}

#[derive(Debug, Default)]
pub struct Projection {
    provider: String,
    rows: Vec<Arc<Entry>>,
    identities: HashMap<String, u64>,
    active_segment_start_seq: u64,
    sizes: Vec<(usize, usize, usize)>,
    bytes: usize,
    arena: Option<Arc<Arena>>,
    ranges: usize,
    head: u64,
    source_frontier: u64,
    source: Vec<Coverage>,
    retirements: Vec<TimelineRetirement>,
    retired_identities: HashSet<String>,
    retired_turns: HashSet<String>,
    folded_rows: u64,
    /// Highest source seq whose projected row was folded away. Pages at or
    /// below this seq cannot be served from the resident view.
    folded_through: u64,
    /// `rows[..first_hot]` are arena-backed; `rows[first_hot..]` are hot.
    first_hot: usize,
}

// Snapshot readers pin the previous projection. A derived clone copies
// vectors at exactly their length, so the next append immediately grows
// all three arrays at a different allocation size for every cursor.
fn copy_for_append<T: Clone>(values: &[T]) -> Vec<T> {
    if values.is_empty() {
        return Vec::new();
    }
    // Keep the same geometric bound as normal Vec growth after one push,
    // without retaining any extra capacity from a previously folded prefix.
    let mut copy = Vec::with_capacity((values.len() + 1).next_power_of_two());
    copy.extend_from_slice(values);
    copy
}

impl Clone for Projection {
    fn clone(&self) -> Self {
        Self {
            provider: self.provider.clone(),
            rows: copy_for_append(&self.rows),
            identities: self.identities.clone(),
            active_segment_start_seq: self.active_segment_start_seq,
            sizes: copy_for_append(&self.sizes),
            bytes: self.bytes,
            arena: self.arena.clone(),
            ranges: self.ranges,
            head: self.head,
            source_frontier: self.source_frontier,
            source: copy_for_append(&self.source),
            retirements: self.retirements.clone(),
            retired_identities: self.retired_identities.clone(),
            retired_turns: self.retired_turns.clone(),
            folded_rows: self.folded_rows,
            folded_through: self.folded_through,
            first_hot: self.first_hot,
        }
    }
}

#[derive(Clone, Debug)]
struct Coverage {
    start: u64,
    end: u64,
    anchor: Option<u64>,
}

pub struct Selection {
    pub entries: Vec<Value>,
    pub start: Option<u64>,
    pub end: Option<u64>,
    pub has_older: bool,
    pub has_newer: bool,
    pub retirements: Vec<serde_json::Value>,
}

impl Projection {
    pub fn new(provider: String) -> Self {
        Self {
            provider,
            ..Self::default()
        }
    }

    /// A disjoint assistant suffix cannot update a prefix tool/plugin anchor.
    /// Keep one extra message as a boundary witness: only that first message
    /// could merge with a preceding assistant outside the retained hot window.
    /// All selected messages have different explicit IDs from their predecessor,
    /// so the complete projection produces identical entries and coverage.
    pub fn assistant_tail(
        provider: String,
        rows: &[Arc<TimelineRow>],
        limit: usize,
        head: u64,
        budget: usize,
    ) -> Result<Option<Selection>> {
        let Some(count) = limit
            .checked_add(1)
            .filter(|&count| limit > 0 && count <= rows.len())
        else {
            return Ok(None);
        };
        let suffix = &rows[rows.len() - count..];
        if suffix.last().is_none_or(|row| row.seq != head) {
            return Ok(None);
        }
        let mut previous: Option<&TimelineRow> = None;
        for row in suffix {
            let item = &row.entry.item;
            if item["type"] != "assistant_message"
                || item["messageId"].as_str().is_none_or(str::is_empty)
                || previous.is_some_and(|before| {
                    before.seq.checked_add(1) != Some(row.seq)
                        || before.entry.item["messageId"] == item["messageId"]
                })
            {
                return Ok(None);
            }
            previous = Some(row);
        }
        let mut projected = Self::new(provider);
        projected.head = suffix[0].seq - 1;
        for row in suffix {
            projected.append(row)?;
        }
        projected
            .select("tail", None, limit, false, head, budget)
            .map(Some)
    }

    pub fn append(&mut self, row: &TimelineRow) -> Result<()> {
        if row.seq != self.head + 1 || row.seq > MAX_SAFE_SEQUENCE {
            return Err(StorageError::Invalid("non-contiguous timeline event union"));
        }
        self.append_entry(Entry::from_row(
            row,
            &self.provider,
            self.rows.last().map(Arc::as_ref),
        )?)?;
        self.head = row.seq;
        self.source_frontier = row.seq;
        Ok(())
    }

    fn append_entry(&mut self, entry: Entry) -> Result<()> {
        self.fold_to_budget()?;
        let identity = entry.identity();
        let same_identity = identity
            .as_ref()
            .and_then(|key| self.identities.get(key))
            .and_then(|anchor| self.index(*anchor));
        let target = same_identity.filter(|&index| {
            let previous = &self.rows[index];
            entry.kind() == "plugin" && previous.kind() == "plugin"
                || entry.kind() == "tool_call"
                    && previous.kind() == "tool_call"
                    && previous.turn_id == entry.turn_id
        });
        if let Some(index) = target {
            let previous = Arc::make_mut(&mut self.rows[index]);
            let mut item = entry.item.load()?.into_owned();
            let kind = if entry.kind() == "tool_call" {
                item = merge_tool(previous.item.load()?.as_ref(), &item);
                if entry.turn_metrics.is_some() {
                    previous.turn_metrics.clone_from(&entry.turn_metrics);
                }
                "tool_lifecycle"
            } else {
                previous.provider.clone_from(&entry.provider);
                previous.turn_id.clone_from(&entry.turn_id);
                previous.turn_metrics.clone_from(&entry.turn_metrics);
                "identity"
            };
            previous.item = item.into();
            previous.absorb_source(&entry, kind);
            return self.account(index);
        }
        if let Some(index) = self.assistant_continuation(&entry) {
            let previous = Arc::make_mut(&mut self.rows[index]);
            let old_item = previous.item.load()?;
            let text = format!(
                "{}{}",
                old_item["text"].as_str().unwrap_or(""),
                entry.item.load()?["text"].as_str().unwrap_or("")
            );
            let mut item = json!({"type":"assistant_message","text":text});
            if let Some(id) = previous
                .item
                .message_id()
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
            {
                item["messageId"] = json!(id);
            }
            drop(old_item);
            previous.item = item.into();
            if entry.turn_metrics.is_some() {
                previous.turn_metrics.clone_from(&entry.turn_metrics);
            }
            previous.absorb_source(&entry, "assistant_merge");
            return self.account(index);
        }
        if let Some(previous) = self.rows.last_mut()
            && previous.kind() == "reasoning"
            && entry.kind() == "reasoning"
            && previous.seq_end + 1 == entry.seq_start
            && previous.turn_id == entry.turn_id
        {
            let previous = Arc::make_mut(previous);
            let text = format!(
                "{}{}",
                previous.item.load()?["text"].as_str().unwrap_or(""),
                entry.item.load()?["text"].as_str().unwrap_or("")
            );
            previous.item = json!({"type":"reasoning","text":text}).into();
            previous.absorb_source(&entry, "reasoning_merge");
            return self.account(self.rows.len() - 1);
        }
        // `fold_to_budget` runs at the top of every append, so a committed row
        // can never push the resident count past the cold-row ceiling. This is
        // a defensive assertion, not the admission policy: the hot window is
        // bounded by spilling bodies, and row count is bounded by folding the
        // oldest coverage. Rejecting at `MAX_ROWS` here would contradict both
        // tiers and drop a committed event from a sustained stream.
        if self.rows.len() >= MAX_COLD_ROWS {
            return Err(budget_error());
        }
        if entry.kind() == "provider_switch" {
            self.active_segment_start_seq = entry.seq_start;
            // Provider tool call IDs belong to their original session. Stable
            // plugin identities follow the upstream projection's own lifetime.
            let tools: HashSet<_> = self
                .rows
                .iter()
                .filter(|row| row.kind() == "tool_call")
                .map(|row| row.seq_start)
                .collect();
            self.identities.retain(|_, anchor| !tools.contains(anchor));
            self.retired_identities.clear();
            self.retired_turns.clear();
        }
        if let Some(key) = identity {
            self.identities.insert(key, entry.seq_start);
        }
        self.rows.push(Arc::new(entry));
        self.sizes.push((0, 0, 0));
        self.account(self.rows.len() - 1)
    }

    /// Keep the resident working set bounded without ever rejecting a committed
    /// event. Two tiers, cheapest first:
    ///
    /// 1. Once the hot window exceeds `MAX_ROWS`, spill the oldest hot bodies
    ///    to the process-private arena. The rows themselves stay readable, so
    ///    history and message identity survive unchanged.
    /// 2. Only when the total row count also exceeds `MAX_COLD_ROWS` do the
    ///    oldest rows collapse into coverage-only spans.
    fn fold_to_budget(&mut self) -> Result<()> {
        let hot = self.rows.len().saturating_sub(self.first_hot);
        if hot >= MAX_ROWS {
            self.spill_prefix(self.rows.len().saturating_sub(FOLD_TARGET))?;
        }
        if self.rows.len() >= MAX_COLD_ROWS {
            self.fold_prefix(self.rows.len().saturating_sub(MAX_COLD_ROWS * 3 / 4));
        }
        // Small rows cannot be spilled. `account` folds coverage only after a
        // real byte-budget overflow and after trying to spill bodies; folding
        // merely because a high-water threshold was crossed would discard
        // readable entries even when the working set remains within budget.
        Ok(())
    }

    /// Move the oldest hot bodies to the arena while keeping their rows, seq
    /// coverage and identities intact. `first_hot` only advances, so a row is
    /// spilt at most once and the invariant `rows[..first_hot]` are all cold.
    fn spill_prefix(&mut self, cut: usize) -> Result<()> {
        if cut <= self.first_hot {
            return Ok(());
        }
        if self.arena.as_ref().is_none_or(|arena| arena.full()) {
            self.arena = Some(Arena::new()?);
        }
        let arena = self.arena.as_ref().expect("overflow arena").clone();
        for index in self.first_hot..cut {
            let saved = Arc::make_mut(&mut self.rows[index]).item.spill(&arena)?;
            let (_, ranges, resident) = self.sizes[index];
            let resident = resident.saturating_sub(saved);
            self.sizes[index] = (self.sizes[index].0, ranges, resident);
            self.bytes = self.bytes.saturating_sub(saved);
        }
        self.first_hot = cut;
        Ok(())
    }

    /// Drop the oldest `count` resident rows while keeping their seq coverage.
    /// Used by bounded single-page replays: the caller keeps only the context
    /// window it needs to satisfy one request, so resident memory follows the
    /// window instead of total history length.
    pub fn discard_oldest(&mut self, count: usize) {
        self.fold_prefix(count.min(self.rows.len().saturating_sub(1)));
    }

    /// Bound the live writer's cache when the tail is an uninterrupted run
    /// of projected assistant messages. The last assistant (also reachable
    /// across trailing users) stays resident. No tool/plugin may still point
    /// into the prefix, and retirement grouping needs its original anchors.
    /// Cold pages and rewind must use the writer's pinned manifest.
    pub fn trim_live_assistant_tail(&mut self, keep: usize) {
        if keep == 0
            || self.rows.len() < keep.saturating_add(keep / 4)
            || !self.identities.is_empty()
            || !self.retirements.is_empty()
        {
            return;
        }
        let cut = self.rows.len() - keep;
        if self.rows[cut..]
            .iter()
            .rev()
            .all(|row| row.kind() == "assistant_message")
        {
            self.fold_prefix(cut);
        }
    }

    fn fold_prefix(&mut self, cut: usize) {
        if cut == 0 || cut >= self.rows.len() {
            return;
        }
        // Never split an interleaved tool/identity coverage span. The last
        // row by display order need not have the highest source sequence.
        let cut = covered_start(&self.spans(), cut);
        if cut == 0 {
            return;
        }
        let boundary = self.rows[cut].seq_start;
        self.folded_through = self.rows[..cut]
            .iter()
            .fold(self.folded_through, |end, row| end.max(row.seq_end));
        // A folded anchor can no longer be updated in place. Drop its index
        // entry without tombstoning the identity, so a later update starts a
        // fresh row instead of being misread as retired.
        self.identities.retain(|_, anchor| *anchor >= boundary);
        for (_, ranges, bytes) in self.sizes.drain(..cut) {
            self.bytes = self.bytes.saturating_sub(bytes);
            self.ranges = self.ranges.saturating_sub(ranges);
        }
        self.rows.drain(..cut);
        self.first_hot = self.first_hot.saturating_sub(cut);
        self.folded_rows = self.folded_rows.saturating_add(cut as u64);
        for range in &mut self.source {
            if range.anchor.is_some_and(|anchor| anchor < boundary) {
                range.anchor = None;
            }
        }
        merge_covered(&mut self.source, &self.retirements);
    }

    fn account(&mut self, index: usize) -> Result<()> {
        let entry = &self.rows[index];
        let seq = entry.seq_end;
        let anchor = Some(entry.seq_start);
        if let Some(last) = self.source.last_mut()
            && last.anchor == anchor
            && last.end + 1 == seq
        {
            last.end = seq;
        } else {
            self.source.push(Coverage {
                start: seq,
                end: seq,
                anchor,
            });
        }
        let size = serde_json::to_vec(entry)?.len();
        // Every admitted update carries a hot body; the previous version's
        // resident size may be smaller after an earlier spill.
        self.bytes = self.bytes - self.sizes[index].2 + size;
        self.ranges = self.ranges - self.sizes[index].1 + entry.source_seq_ranges.as_slice().len();
        self.sizes[index] = (size, entry.source_seq_ranges.as_slice().len(), size);
        if self.ranges > MAX_RANGES || self.source.len() > MAX_RANGES {
            return Err(budget_error());
        }
        if self.bytes > MAX_BYTES {
            // Bounded arenas release retired/obsolete bodies once the last
            // read version stops referencing them; do not pin one lifetime log.
            if self.arena.as_ref().is_none_or(|arena| arena.full()) {
                self.arena = Some(Arena::new()?);
            }
            let arena = self.arena.as_ref().expect("overflow arena");
            // Amortize eviction; retain all anchors and their immutable bodies.
            for (entry, size) in self.rows.iter_mut().zip(&mut self.sizes) {
                if self.bytes <= MAX_BYTES * 3 / 4 {
                    break;
                }
                let saved = Arc::make_mut(entry).item.spill(arena)?;
                size.2 -= saved;
                self.bytes -= saved;
            }
            // Many small rows carry too little body to spill (`Payload::spill`
            // refuses entries whose metadata would cost more than it saves), so
            // encoded row overhead alone can exhaust the byte budget long before
            // the row ceiling. Bound the resident bytes by folding the oldest
            // coverage instead of rejecting a committed event: folded rows stay
            // committed in storage and remain readable through `replay_page`.
            if self.bytes > MAX_BYTES {
                self.fold_prefix((self.rows.len() / 4).max(1));
            }
            if self.bytes > MAX_BYTES {
                return Err(budget_error());
            }
        }
        Ok(())
    }

    fn assistant_continuation(&self, entry: &Entry) -> Option<usize> {
        if entry.kind() != "assistant_message" {
            return None;
        }
        let mut index = self.rows.len().checked_sub(1)?;
        let mut through = self.rows[index].seq_end;
        while self.rows[index].kind() == "user_message" {
            index = index.checked_sub(1)?;
            through = through.max(self.rows[index].seq_end);
        }
        let previous = &self.rows[index];
        let skips_users = index + 1 < self.rows.len();
        (previous.kind() == "assistant_message"
            && previous.turn_id == entry.turn_id
            && (entry
                .item
                .message_id()
                .is_none_or(|id| id == previous.item.message_id().unwrap_or(&Value::Null)))
            && (!skips_users || entry.item.message_id().is_some())
            && through + 1 == entry.seq_start)
            .then_some(index)
    }

    /// Whether appending this persisted row would rewrite an already resident
    /// projection entry. Page replay uses this to allow large independent
    /// suffixes while refusing pages that depend on post-cursor merge events.
    pub(crate) fn would_merge(&self, row: &TimelineRow) -> Result<bool> {
        let entry = Entry::from_row(row, &self.provider, self.rows.last().map(Arc::as_ref))?;
        let identity_target = entry
            .identity()
            .as_ref()
            .and_then(|key| self.identities.get(key))
            .and_then(|anchor| self.index(*anchor))
            .is_some_and(|index| {
                let previous = &self.rows[index];
                entry.kind() == "plugin" && previous.kind() == "plugin"
                    || entry.kind() == "tool_call"
                        && previous.kind() == "tool_call"
                        && previous.turn_id == entry.turn_id
            });
        Ok(identity_target
            || self.assistant_continuation(&entry).is_some()
            || self.rows.last().is_some_and(|previous| {
                previous.kind() == "reasoning"
                    && entry.kind() == "reasoning"
                    && previous.seq_end + 1 == entry.seq_start
                    && previous.turn_id == entry.turn_id
            }))
    }

    pub fn provider(&self) -> &str {
        &self.provider
    }
    pub fn head(&self) -> u64 {
        self.head
    }
    pub fn source_frontier(&self) -> u64 {
        self.source_frontier
    }
    pub fn active_segment_start_seq(&self) -> u64 {
        self.active_segment_start_seq
    }
    pub fn size(&self) -> usize {
        self.rows.len()
    }
    /// Resident rows folded out of the projection while staying committed in
    /// storage. Reported separately so callers never mistake a bounded
    /// working set for lost history.
    pub fn folded_rows(&self) -> u64 {
        self.folded_rows
    }
    /// Highest seq that no longer has a resident projection row. A reader that
    /// needs an older page must rebuild it from persistence (`replay_page`).
    pub fn folded_through(&self) -> u64 {
        self.folded_through
    }

    /// A backward cursor is exclusive: at the first resident row even a
    /// one-row page needs the folded prefix. Count rows, not source sequence
    /// numbers, because an entry can cover multiple messages.
    pub fn needs_replay(&self, direction: &str, cursor: Option<u64>, limit: usize) -> bool {
        if self.folded_rows == 0 {
            return false;
        }
        if direction == "after" {
            return cursor.unwrap_or(0) < self.folded_through;
        }
        let available = if direction == "before" {
            self.rows
                .partition_point(|row| row.seq_start < cursor.unwrap_or(u64::MAX))
        } else {
            self.rows.len()
        };
        limit == 0 || limit > available
    }
    /// Encoded resident entry bytes, excluding allocator/index overhead and
    /// cold body bytes. This is a cache budget, not a process RSS measurement.
    pub fn bytes(&self) -> usize {
        self.bytes
    }
    pub fn retirement_count(&self) -> usize {
        self.retirements.len()
    }
    /// Borrow only prompt metadata; rewind bookkeeping must not serialize or
    /// clone every projected payload just to identify the active prefix.
    pub(crate) fn user_prompts(&self) -> impl Iterator<Item = PromptMember<'_>> {
        self.prompt_members()
            .filter(|member| member.item["type"] == "user_message")
    }

    pub(crate) fn prompt_members(&self) -> impl Iterator<Item = PromptMember<'_>> {
        self.rows
            .iter()
            .filter(|row| row.kind() == "user_message" || row.agent_prompt)
            .map(|row| PromptMember {
                seq: row.seq_start,
                item: row.item.metadata(),
                provider_message_id: row.provider_message_id.as_deref(),
                batch_start_seq: row.provider_prompt_batch_start_seq,
            })
    }
    /// Materialize all rows only for offline comparisons. Serving uses select.
    pub fn rows(&self) -> Result<Vec<Value>> {
        self.rows
            .iter()
            .map(|row| {
                let mut value = serde_json::to_value(row.as_ref())?;
                value["seq"] = json!(row.seq_end);
                Ok(value)
            })
            .collect()
    }
    fn index(&self, anchor: u64) -> Option<usize> {
        self.rows
            .binary_search_by_key(&anchor, |row| row.seq_start)
            .ok()
    }
    pub fn is_retired(&self, row: &TimelineRow) -> bool {
        let turn = row.entry.extra.get("turnId").and_then(Value::as_str);
        if turn.is_some_and(|id| self.retired_turns.contains(id)) {
            return true;
        }
        let identity = match row.entry.item["type"].as_str() {
            Some("tool_call") if !crate::timeline_prompts::is_prompt(row) => {
                row.entry.item["callId"].as_str().map(str::to_owned)
            }
            _ => None,
        };
        identity.is_some_and(|key| {
            !self.identities.contains_key(&key) && self.retired_identities.contains(&key)
        })
    }
    /// Tool identities are read at their stable projected anchors, before
    /// retirement. Missing source provider matches any child provider in Node.
    pub(crate) fn retiring_tools(&self, from: u64) -> Vec<(String, Option<String>)> {
        self.rows
            .iter()
            .filter(|row| row.seq_start >= from && row.kind() == "tool_call" && !row.agent_prompt)
            .filter_map(|row| {
                row.item.metadata()["callId"].as_str().map(|id| {
                    (
                        id.to_owned(),
                        row.provider_explicit.then(|| row.provider.to_string()),
                    )
                })
            })
            .collect()
    }
    /// Candidate retirement: all budgets are checked before a durable commit.
    pub fn retire(&mut self, retirement: &TimelineRetirement) -> Result<Vec<u64>> {
        if retirement.seq != self.head + 1
            || retirement.applied_after_seq != self.source_frontier
            || retirement.seq > MAX_SAFE_SEQUENCE
            || retirement.retire_from_seq <= self.folded_through
            || retirement.retire_from_seq <= self.active_segment_start_seq
            || retirement.retire_from_seq >= retirement.seq
            || retirement.intent_id.is_empty()
        {
            return Err(StorageError::Invalid(
                "invalid retirement event coordinates",
            ));
        }
        let cut = self
            .rows
            .partition_point(|row| row.seq_start < retirement.retire_from_seq);
        let active: HashSet<_> = self.rows[..cut]
            .iter()
            .filter(|row| row.seq_start > self.active_segment_start_seq)
            .filter_map(|row| row.turn_id.as_deref())
            .collect();
        let mut identities = self.retired_identities.clone();
        let mut turns = self.retired_turns.clone();
        for row in &self.rows[cut..] {
            if row.kind() == "tool_call"
                && let Some(key) = row.identity()
            {
                identities.insert(key);
            }
            if let Some(turn) = &row.turn_id
                && !active.contains(turn.as_ref())
            {
                turns.insert(turn.to_string());
            }
        }
        let tombstone_bytes: usize = identities
            .iter()
            .chain(turns.iter())
            .map(|key| key.len() + 32)
            .sum();
        if identities.len() + turns.len() > MAX_ROWS
            || tombstone_bytes > MAX_BYTES
            || self.source.len() >= MAX_RANGES
        {
            return Err(budget_error());
        }
        let retired = self.rows[cut..].iter().map(|row| row.seq_start).collect();
        self.retired_identities = identities;
        self.retired_turns = turns;
        self.identities
            .retain(|_, anchor| *anchor < retirement.retire_from_seq);
        self.rows.truncate(cut);
        self.first_hot = self.first_hot.min(cut);
        for (_, ranges, bytes) in self.sizes.drain(cut..) {
            self.bytes -= bytes;
            self.ranges -= ranges;
        }
        for range in &mut self.source {
            if range
                .anchor
                .is_some_and(|anchor| anchor >= retirement.retire_from_seq)
            {
                range.anchor = None;
            }
        }
        self.source.push(Coverage {
            start: retirement.seq,
            end: retirement.seq,
            anchor: None,
        });
        self.retirements.push(retirement.clone());
        self.head = retirement.seq;
        Ok(retired)
    }
    pub fn tombstone_bytes(&self) -> usize {
        self.retired_identities
            .iter()
            .chain(self.retired_turns.iter())
            .map(|key| key.len() + 32)
            .sum()
    }
    pub fn retirement_values(&self, start: u64, end: u64) -> Vec<Value> {
        let mut result: Vec<(u64, u64)> = Vec::new();
        for retirement in &self.retirements {
            if retirement.seq < start || retirement.seq > end {
                continue;
            }
            if let Some(last) = result.last_mut()
                && !self.rows.iter().any(|row| {
                    row.seq_start >= last.0 && row.seq_start < retirement.retire_from_seq
                })
            {
                last.0 = retirement.seq;
                last.1 = last.1.min(retirement.retire_from_seq);
            } else {
                result.push((retirement.seq, retirement.retire_from_seq));
            }
        }
        result
            .into_iter()
            .map(|(seq, from)| json!({"seq":seq,"retireFromSeq":from}))
            .collect()
    }
    /// Select a public page, applying the released content rules before its
    /// independent JSON byte budget. Stored entries and frozen views stay raw.
    pub fn select(
        &self,
        direction: &str,
        cursor: Option<u64>,
        limit: usize,
        whole_turns: bool,
        head: u64,
        budget: usize,
    ) -> Result<Selection> {
        self.select_content(direction, cursor, limit, whole_turns, head, budget, true)
    }

    /// Select immutable raw bodies for internal consumers and raw projection
    /// comparison. Public fetch uses `select` and its own response budget.
    pub fn select_raw(
        &self,
        direction: &str,
        cursor: Option<u64>,
        limit: usize,
        whole_turns: bool,
        head: u64,
        budget: usize,
    ) -> Result<Selection> {
        self.select_content(direction, cursor, limit, whole_turns, head, budget, false)
    }

    #[allow(clippy::too_many_arguments)]
    fn select_content(
        &self,
        direction: &str,
        cursor: Option<u64>,
        limit: usize,
        whole_turns: bool,
        head: u64,
        budget: usize,
        served: bool,
    ) -> Result<Selection> {
        if self.needs_replay(direction, cursor, limit) {
            return Err(StorageError::Invalid(
                "timeline page crosses replay fold boundary",
            ));
        }
        let min = u64::from(head > 0);
        if self.rows.is_empty() && (self.source.is_empty() || direction == "before") {
            return Ok(Selection {
                entries: vec![],
                start: None,
                end: None,
                has_older: match direction {
                    "after" => cursor.is_some_and(|seq| seq >= min),
                    "before" => cursor.unwrap_or(head + 1) > min,
                    _ => false,
                },
                has_newer: match direction {
                    "after" => cursor.is_none_or(|seq| seq < head),
                    "before" => cursor.unwrap_or(head + 1) <= head,
                    _ => false,
                },
                retirements: vec![],
            });
        }
        if self.rows.is_empty() && direction == "tail" {
            return Ok(Selection {
                entries: vec![],
                start: Some(min),
                end: Some(head),
                has_older: false,
                has_newer: false,
                retirements: self.retirement_values(min, head),
            });
        }
        let limit = if limit == 0 { usize::MAX } else { limit };
        let (indexes, start, end, older, newer) = if direction == "after" {
            let start = min.max(cursor.map_or(min, |seq| seq.saturating_add(1)));
            let mut indexes = HashSet::new();
            let mut covered = Vec::new();
            let mut retirements = 0;
            let low = self.source.partition_point(|range| range.end < start);
            for range in &self.source[low..] {
                if range.start > head {
                    break;
                }
                if let Some(anchor) = range.anchor {
                    indexes.insert(self.index(anchor).expect("live anchor"));
                } else {
                    covered.push((range.start.max(start), range.end));
                    if self
                        .retirements
                        .binary_search_by_key(&range.start, |r| r.seq)
                        .is_ok()
                    {
                        retirements += 1;
                    }
                }
                if indexes.len() + retirements >= limit {
                    break;
                }
            }
            let mut indexes: Vec<_> = indexes.into_iter().collect();
            indexes.sort_unstable();
            for &index in &indexes {
                covered.extend(
                    self.rows[index]
                        .source_seq_ranges
                        .as_slice()
                        .iter()
                        .map(|r| (r.start_seq, r.end_seq)),
                );
            }
            covered.sort_unstable();
            let mut end = start.saturating_sub(1);
            for (from, to) in covered {
                if to <= end {
                    continue;
                }
                if from > end + 1 {
                    break;
                }
                end = to.min(head);
            }
            let end = (end >= start).then_some(end);
            (
                indexes,
                end.map(|_| start),
                end,
                start > min,
                end.is_some_and(|seq| seq < head),
            )
        } else {
            let spans = self.spans();
            let (mut low, mut high, mut end) = if direction == "before" {
                let end = head.min(cursor.unwrap_or(head + 1).saturating_sub(1));
                let high = self.rows.partition_point(|row| row.seq_start <= end);
                if end < min || high == 0 {
                    return Ok(Selection {
                        entries: vec![],
                        start: None,
                        end: None,
                        has_older: false,
                        has_newer: true,
                        retirements: vec![],
                    });
                }
                (high.saturating_sub(limit), high, end)
            } else {
                (
                    covered_start(&spans, self.rows.len().saturating_sub(limit)),
                    self.rows.len(),
                    head,
                )
            };
            if whole_turns {
                loop {
                    while low > 0 && self.rows[low - 1].continues_turn(&self.rows[low]) {
                        low -= 1;
                    }
                    let covered = covered_start(&spans, low);
                    if covered == low {
                        break;
                    }
                    low = covered;
                }
                if low == 0 && self.folded_rows > 0 {
                    return Err(StorageError::Invalid(
                        "whole turn may cross timeline fold boundary",
                    ));
                }
                if direction == "before" {
                    while high < self.rows.len()
                        && self.rows[high - 1].continues_turn(&self.rows[high])
                    {
                        high += 1;
                    }
                    end = if high == self.rows.len() {
                        head
                    } else {
                        self.rows[high].seq_start - 1
                    };
                }
            }
            (
                (low..high).collect(),
                Some(self.rows[low].seq_start),
                Some(end),
                low > 0 || self.folded_rows > 0,
                end < head,
            )
        };
        let mut entries = Vec::with_capacity(indexes.len());
        let mut bytes = 0;
        for index in indexes {
            let mut entry = serde_json::to_value(self.rows[index].as_ref())?;
            if served {
                crate::timeline_content::limit_item_content(&mut entry["item"]);
            }
            bytes += serde_json::to_vec(&entry)?.len();
            if bytes > budget {
                return Err(StorageError::Invalid(
                    "Projected timeline page exceeds response budget",
                ));
            }
            entries.push(entry);
        }
        Ok(Selection {
            entries,
            start,
            end,
            has_older: older,
            has_newer: newer,
            retirements: match (start, end) {
                (Some(start), Some(end)) => self.retirement_values(start, end),
                _ => vec![],
            },
        })
    }
    // Disjoint coverage spans in display order. Interleaved lifecycle updates
    // can pull an otherwise tiny tail back to a much earlier tool-call anchor.
    fn spans(&self) -> Vec<(usize, u64)> {
        coverage_spans(
            self.rows
                .iter()
                .enumerate()
                .map(|(index, row)| (index, row.seq_start, row.seq_end)),
        )
    }
}

/// Merge source coverage into the same inclusive, transitive spans used by
/// projection selection and by CLI validation of expanded tail pages.
pub fn coverage_spans(entries: impl IntoIterator<Item = (usize, u64, u64)>) -> Vec<(usize, u64)> {
    let mut spans: Vec<(usize, u64)> = vec![];
    for (index, start, end) in entries {
        if let Some(last) = spans.last_mut()
            && last.1 >= start
        {
            last.1 = last.1.max(end);
        } else {
            spans.push((index, end));
        }
    }
    spans
}

/// Return the first entry index in the coverage span containing `index`.
pub fn covered_start(spans: &[(usize, u64)], index: usize) -> usize {
    spans[spans
        .partition_point(|span| span.0 <= index)
        .saturating_sub(1)]
    .0
}

fn merge_tool(previous: &Value, incoming: &Value) -> Value {
    let mut merged = previous.as_object().expect("validated tool").clone();
    merged.extend(incoming.as_object().expect("validated tool").clone());
    if previous["detail"]["type"] != "unknown" && incoming["detail"]["type"] == "unknown" {
        merged.insert("detail".into(), previous["detail"].clone());
    }
    if previous.get("metadata").is_some() || incoming.get("metadata").is_some() {
        let mut metadata = previous["metadata"]
            .as_object()
            .cloned()
            .unwrap_or_default();
        metadata.extend(
            incoming["metadata"]
                .as_object()
                .cloned()
                .unwrap_or_default(),
        );
        merged.insert("metadata".into(), Value::Object(metadata));
    }
    if matches!(incoming["status"].as_str(), Some("completed" | "canceled")) {
        merged.insert("error".into(), Value::Null);
    } else if incoming["status"] == "failed" && incoming.get("error").is_none() {
        merged.remove("error");
    }
    Value::Object(merged)
}

/// Folded coverage carries no anchor, so adjacent folded spans can merge. This
/// keeps `source` proportional to display segments instead of source rows.
fn merge_covered(source: &mut Vec<Coverage>, retirements: &[TimelineRetirement]) {
    // Each retirement occupies its own slot in the forward page limit.
    let is_retirement = |seq| {
        retirements
            .binary_search_by_key(&seq, |event| event.seq)
            .is_ok()
    };
    // dedup_by receives the later element first. Reusing the buffer avoids
    // a full-width allocation at every fold of a live timeline.
    source.dedup_by(|next, last| {
        if last.anchor.is_none()
            && next.anchor.is_none()
            && last.end + 1 == next.start
            && !is_retirement(last.start)
            && !is_retirement(next.start)
        {
            last.end = last.end.max(next.end);
            true
        } else {
            false
        }
    });
}

fn budget_error() -> StorageError {
    StorageError::Invalid("Timeline projection exceeds working-set budget")
}

#[cfg(test)]
mod tests {
    use super::*;
    fn canonical(row: &TimelineRow) -> Result<Value> {
        let mut value = json!({"provider":row.entry.extra.get("provider").cloned().unwrap_or(json!("unknown")),
            "item":row.entry.item,"timestamp":row.entry.timestamp,"seqStart":row.seq,"seqEnd":row.seq,
            "sourceSeqRanges":[{"startSeq":row.seq,"endSeq":row.seq}],"collapsed":[]});
        for field in ["turnId", "turnMetrics"] {
            if let Some(item) = row.entry.extra.get(field) {
                if field == "turnId" && item.as_str() == Some("") {
                    continue;
                }
                value[field] = item.clone();
            }
        }
        let parsed: paseo_protocol::AgentTimelineEntry = serde_json::from_value(value)
            .map_err(|_| StorageError::Invalid("Invalid persisted timeline event"))?;
        Ok(serde_json::to_value(parsed).unwrap())
    }

    fn reference_entry(row: &TimelineRow, provider: &str) -> Result<Entry> {
        let mut entry: Entry = serde_json::from_value(canonical(row)?)
            .map_err(|_| StorageError::Invalid("Invalid timeline entry"))?;
        entry.provider = row
            .entry
            .extra
            .get("provider")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .unwrap_or(provider)
            .into();
        entry.turn_id = entry.turn_id.filter(|id| !id.is_empty());
        Ok(entry)
    }

    fn row_with(item: Value) -> TimelineRow {
        serde_json::from_value(json!({"seq":1,"timestamp":"not-a-date","item":item})).unwrap()
    }

    fn equal_adapter(row: &TimelineRow) {
        let expected = reference_entry(row, "session-provider");
        let actual = Entry::from_row(row, "session-provider", None);
        match (actual, expected) {
            (Ok(actual), Ok(expected)) => assert_eq!(
                serde_json::to_value(actual).unwrap(),
                serde_json::to_value(expected).unwrap(),
                "{row:?}"
            ),
            (Err(actual), Err(expected)) => {
                assert_eq!(actual.to_string(), expected.to_string(), "{row:?}")
            }
            (actual, expected) => panic!(
                "acceptance differs: actual={} expected={} row={row:?}",
                actual.is_ok(),
                expected.is_ok()
            ),
        }
    }

    #[test]
    fn released_v021_switch_segments_preserve_sources_identities_and_all_pages() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/rp-3h-v021/switch-timeline-oracle.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let mut projection = Projection::new("fallback-provider".into());
            let rows = case["rows"].as_array().unwrap();
            for row in rows {
                projection
                    .append(&serde_json::from_value(row.clone()).unwrap())
                    .unwrap();
            }
            assert_eq!(
                serde_json::to_value(&projection.rows).unwrap(),
                case["entries"],
                "{}",
                case["name"]
            );
            assert_eq!(
                json!(projection.active_segment_start_seq),
                case["activeSegmentStartSeq"]
            );
            for page in case["pages"].as_array().unwrap() {
                let request = &page["request"];
                let actual = projection
                    .select(
                        request["direction"].as_str().unwrap(),
                        request["cursorSeq"].as_u64(),
                        request["limit"].as_u64().unwrap() as usize,
                        request["wholeTurns"].as_bool().unwrap(),
                        rows.len() as u64,
                        40 * 1024,
                    )
                    .unwrap();
                let expected_entries = case["entries"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|entry| {
                        page["anchors"]
                            .as_array()
                            .unwrap()
                            .contains(&entry["seqStart"])
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                assert_eq!(
                    actual.entries, expected_entries,
                    "{} {request}",
                    case["name"]
                );
                assert_eq!(
                    json!(actual.start),
                    page["start"],
                    "{} {request}",
                    case["name"]
                );
                assert_eq!(json!(actual.end), page["end"], "{} {request}", case["name"]);
                assert_eq!(
                    json!(actual.has_older),
                    page["hasOlder"],
                    "{} {request}",
                    case["name"]
                );
                assert_eq!(
                    json!(actual.has_newer),
                    page["hasNewer"],
                    "{} {request}",
                    case["name"]
                );
            }
        }
    }

    #[test]
    fn typed_adapter_matches_canonical_fields_defaults_and_rejections() {
        let fixtures: Vec<Value> = serde_json::from_str(include_str!(
            "../../paseo-daemon/fixtures/projection-cases.json"
        ))
        .unwrap();
        let mut items: Vec<Value> = fixtures
            .iter()
            .flat_map(|fixture| {
                fixture["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|row| row["item"].clone())
            })
            .collect();
        items.extend([
            json!({"type":"error","message":"bad"}),
            json!({"type":"notification","level":"warning","message":"notice"}),
            json!({"type":"compaction","status":"completed","preTokens":1}),
            json!({"type":"todo","items":[]}),
            json!({"type":"user_message","text":"image","images":[{"id":"i","fileName":"f","mimeType":"image/png","size":1.0,"path":"p","unknown":true}]}),
            json!({"type":"tool_call","callId":"default-error","name":"shell","detail":{"type":"unknown","input":null,"output":null},"status":"running"}),
            json!({"type":"plugin","id":"x","pluginId":"p","kind":"k","version":1,"data":{"__proto__":1,"nested":[null,1,true]}}),
        ]);
        for item in items {
            let mut row = row_with(item.clone());
            equal_adapter(&row);
            row.entry.extra.insert("provider".into(), json!("plugin"));
            row.entry.extra.insert("turnId".into(), json!(""));
            row.entry.extra.insert(
                "turnMetrics".into(),
                json!([
                    {"label":"tokens","value":"42","tone":"ok","unknown":true}
                ]),
            );
            equal_adapter(&row);
            row.entry.extra.insert("turnMetrics".into(), json!([]));
            equal_adapter(&row);
            // Test every field missing, null or ill-typed; optional fields may
            // be accepted but must normalize identically to the old adapter.
            for key in item.as_object().unwrap().keys() {
                for replacement in [None, Some(Value::Null), Some(json!([1, 2]))] {
                    let mut changed = row_with(item.clone());
                    match replacement {
                        None => {
                            changed.entry.item.as_object_mut().unwrap().remove(key);
                        }
                        Some(value) => {
                            changed.entry.item[key] = value;
                        }
                    }
                    equal_adapter(&changed);
                }
            }
            row.entry.item["unknown"] = json!({"extra":true});
            row.entry.extra.insert("unknown".into(), json!(true));
            equal_adapter(&row);
        }
        let item = json!({"type":"assistant_message","messageId":"","text":"hello"});
        for field in ["provider", "turnId", "turnMetrics"] {
            for value in [
                Value::Null,
                json!(false),
                json!(42),
                json!({}),
                json!([]),
                json!(""),
                json!("source"),
                json!([{"label":"L","value":1}]),
                json!([{"label":"L","value":"1","tone":"unknown"}]),
            ] {
                let mut row = row_with(item.clone());
                row.entry.extra.insert(field.into(), value);
                equal_adapter(&row);
            }
        }
        for seq in [0, 1, MAX_SAFE_SEQUENCE, MAX_SAFE_SEQUENCE + 1, u64::MAX] {
            let mut row = row_with(item.clone());
            row.seq = seq;
            equal_adapter(&row);
        }
    }

    #[test]
    fn typed_adapter_matches_complete_reference_projection_and_selection_errors() {
        let fixtures: Vec<Value> = serde_json::from_str(include_str!(
            "../../paseo-daemon/fixtures/projection-cases.json"
        ))
        .unwrap();
        for fixture in fixtures {
            let rows: Vec<TimelineRow> = fixture["rows"]
                .as_array()
                .unwrap()
                .iter()
                .enumerate()
                .map(|(index, row)| {
                    let mut row = row.clone();
                    row["seq"] = json!(index + 1);
                    row["timestamp"] = json!("2026-12-09T00:00:00Z");
                    serde_json::from_value(row).unwrap()
                })
                .collect();
            let mut actual = Projection::new("pi".into());
            let mut expected = Projection::new("pi".into());
            for row in &rows {
                actual.append(row).unwrap();
                expected
                    .append_entry(reference_entry(row, "pi").unwrap())
                    .unwrap();
                assert_eq!(
                    serde_json::to_value(&actual.rows).unwrap(),
                    serde_json::to_value(&expected.rows).unwrap()
                );
                assert_eq!(actual.sizes, expected.sizes);
                assert_eq!(
                    (actual.bytes, actual.ranges),
                    (expected.bytes, expected.ranges)
                );
                assert_eq!(actual.identities, expected.identities);
            }
            for direction in ["tail", "after", "before"] {
                for cursor in [
                    None,
                    Some(0),
                    Some(1),
                    Some(4),
                    Some(rows.len() as u64),
                    Some(rows.len() as u64 + 1),
                ] {
                    for limit in [0, 1, 2, 20] {
                        for whole in [false, true] {
                            for budget in [1, 512, MAX_BYTES] {
                                let a = actual.select(
                                    direction,
                                    cursor,
                                    limit,
                                    whole,
                                    rows.len() as u64,
                                    budget,
                                );
                                let b = expected.select(
                                    direction,
                                    cursor,
                                    limit,
                                    whole,
                                    rows.len() as u64,
                                    budget,
                                );
                                match (a, b) {
                                    (Ok(a), Ok(b)) => same_selection(&a, &b),
                                    (Err(a), Err(b)) => {
                                        assert_eq!(a.to_string(), b.to_string())
                                    }
                                    _ => {
                                        panic!("selection acceptance differs: {}", fixture["name"])
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    fn assistant_rows(count: u64) -> Vec<Arc<TimelineRow>> {
        (1..=count).map(|seq| Arc::new(serde_json::from_value(json!({
            "seq":seq,"timestamp":"2026-12-09T00:00:00Z","provider":"pi","turnId":"one-turn",
            "item":{"type":"assistant_message","messageId":format!("m-{seq}"),"text":format!("part-{seq}")}
        })).unwrap())).collect()
    }

    #[test]
    fn pinned_stream_copies_reserve_one_append_and_keep_folded_history() {
        let mut live = Arc::new(Projection::new("pi".into()));
        let rows = assistant_rows(900);
        let capacities =
            |v: &Projection| [v.rows.capacity(), v.sizes.capacity(), v.source.capacity()];
        assert_eq!(capacities(&live.as_ref().clone()), [0; 3]);
        let mut earlier = Vec::new();
        for row in &rows {
            if matches!(row.seq, 513 | 601 | 640 | 641 | 753 | 769) {
                earlier.push((live.clone(), live.rows().unwrap()));
                let v = Arc::make_mut(&mut live);
                assert_eq!(capacities(v), [1024; 3]);
                assert!(Arc::ptr_eq(&v.rows[0], &earlier.last().unwrap().0.rows[0]));
                v.append(row).unwrap();
                assert_eq!(capacities(v), [1024; 3]);
            } else {
                Arc::make_mut(&mut live).append(row).unwrap();
            }
            Arc::make_mut(&mut live).trim_live_assistant_tail(512);
        }
        assert_eq!(live.head(), 900);
        assert_eq!(live.folded_rows() + live.size() as u64, 900);
        for (view, expected) in earlier {
            assert_eq!(view.rows().unwrap(), expected);
            assert_eq!(view.head(), view.source_frontier());
            assert_eq!(view.folded_rows() + view.size() as u64, view.head());
        }
    }

    fn same_selection(actual: &Selection, expected: &Selection) {
        assert_eq!(actual.entries, expected.entries);
        assert_eq!(
            (actual.start, actual.end, actual.has_older, actual.has_newer),
            (
                expected.start,
                expected.end,
                expected.has_older,
                expected.has_newer
            )
        );
    }

    #[test]
    fn assistant_tail_matches_complete_projection_after_hot_eviction() {
        let mut rows = assistant_rows(650);
        // A distant nonlocal identity update must still be kept out of the
        // suffix: the helper proves the selected rows are disjoint from it.
        for (index, version) in [(0, 1), (200, 2)] {
            Arc::make_mut(&mut rows[index]).entry.item = json!({
                "type":"plugin","pluginId":"p","id":"anchor","kind":"test","version":version,"data":version
            });
        }
        let mut full = Projection::new("pi".into());
        for row in &rows {
            full.append(row).unwrap();
        }
        let hot = &rows[rows.len() - 512..];
        for limit in [1, 2, 20, 200] {
            let actual = Projection::assistant_tail("pi".into(), hot, limit, 650, MAX_BYTES)
                .unwrap()
                .unwrap();
            same_selection(
                &actual,
                &full
                    .select("tail", None, limit, false, 650, MAX_BYTES)
                    .unwrap(),
            );
        }
    }

    #[test]
    fn boundary_witness_may_merge_with_unseen_prefix() {
        let mut rows = assistant_rows(100);
        // The witness at 80 can merge through a user row with 78. It is never
        // returned, so the last 20 entries must still exactly match Node's rules.
        Arc::make_mut(&mut rows[77]).entry.item["messageId"] = json!("m-80");
        Arc::make_mut(&mut rows[78]).entry.item = json!({"type":"user_message","text":"steer"});
        let mut full = Projection::new("pi".into());
        for row in &rows {
            full.append(row).unwrap();
        }
        let actual = Projection::assistant_tail("pi".into(), &rows[79..], 20, 100, MAX_BYTES)
            .unwrap()
            .unwrap();
        same_selection(
            &actual,
            &full
                .select("tail", None, 20, false, 100, MAX_BYTES)
                .unwrap(),
        );
    }

    #[test]
    fn uncertain_assistant_suffix_declines_and_page_budget_is_preserved() {
        let rows = assistant_rows(30);
        for limit in [0, 30, usize::MAX] {
            assert!(
                Projection::assistant_tail("pi".into(), &rows, limit, 30, MAX_BYTES)
                    .unwrap()
                    .is_none()
            );
        }
        assert!(
            Projection::assistant_tail("pi".into(), &rows, 20, 31, MAX_BYTES)
                .unwrap()
                .is_none()
        );
        for item in [
            json!({"type":"reasoning","text":"r"}),
            json!({"type":"assistant_message","text":"anonymous"}),
            json!({"type":"assistant_message","messageId":"","text":"empty"}),
            json!({"type":"assistant_message","messageId":"m-29","text":"continuation"}),
            json!({"type":"user_message","text":"u"}),
        ] {
            let mut changed = rows.clone();
            Arc::make_mut(&mut changed[29]).entry.item = item;
            assert!(
                Projection::assistant_tail("pi".into(), &changed, 20, 30, MAX_BYTES)
                    .unwrap()
                    .is_none()
            );
        }
        let mut gap = rows.clone();
        Arc::make_mut(&mut gap[28]).seq -= 1;
        assert!(
            Projection::assistant_tail("pi".into(), &gap, 20, 30, MAX_BYTES)
                .unwrap()
                .is_none()
        );
        let mut full = Projection::new("pi".into());
        for row in &rows {
            full.append(row).unwrap();
        }
        assert!(full.select("tail", None, 20, false, 30, 1).is_err());
        assert!(Projection::assistant_tail("pi".into(), &rows, 20, 30, 1).is_err());
    }

    #[test]
    fn coverage_spans_match_exhaustive_interval_connectivity() {
        // Enumerate every inclusive interval family of up to five entries.
        // This covers isolated ranges, touching/intersecting ranges, chains,
        // containment, and late bridges that join earlier components.
        fn check_families(starts: &[u64], index: usize, ends: &mut Vec<u64>, checked: &mut usize) {
            if index < starts.len() {
                for end in starts[index]..=(starts.len() as u64 * 2) {
                    ends.push(end);
                    check_families(starts, index + 1, ends, checked);
                    ends.pop();
                }
                return;
            }

            let spans = coverage_spans(
                starts
                    .iter()
                    .copied()
                    .zip(ends.iter().copied())
                    .enumerate()
                    .map(|(entry, (start, end))| (entry, start, end)),
            );
            for target in 0..starts.len() {
                let mut component = vec![target];
                let mut seen = vec![false; starts.len()];
                seen[target] = true;
                while let Some(current) = component.pop() {
                    for candidate in 0..starts.len() {
                        if !seen[candidate]
                            && starts[current] <= ends[candidate]
                            && starts[candidate] <= ends[current]
                        {
                            seen[candidate] = true;
                            component.push(candidate);
                        }
                    }
                }
                let expected = seen.iter().position(|connected| *connected).unwrap();
                assert_eq!(
                    covered_start(&spans, target),
                    expected,
                    "starts={starts:?}, ends={ends:?}, target={target}"
                );
            }
            *checked += 1;
        }

        let mut families = 0;
        for count in 1..=5 {
            let starts: Vec<_> = (0..count).map(|index| index as u64 * 2).collect();
            check_families(&starts, 0, &mut Vec::new(), &mut families);
        }
        assert!(families > 10_000);
    }

    #[test]
    fn sustained_stream_spills_old_bodies_and_never_rejects_late_events() {
        let mut projection = Projection::new("pi".into());
        let total = (MAX_ROWS as u64) * 3;
        let mut hot_bytes = 0;
        for seq in 1..=total {
            let row: TimelineRow = serde_json::from_value(json!({
                "seq":seq,"timestamp":"2026-12-09T00:00:00Z",
                "item":{"type":"assistant_message","messageId":format!("m-{seq}"),
                        "text":format!("chunk-{seq}-{}", "x".repeat(4096))}
            }))
            .unwrap();
            hot_bytes += serde_json::to_vec(&row.entry.item).unwrap().len();
            projection
                .append(&row)
                .unwrap_or_else(|error| panic!("append {seq} rejected: {error}"));
        }
        assert_eq!(projection.head(), total);
        assert_eq!(projection.source_frontier(), total);
        // A sustained stream is never rejected: every committed row is either
        // still resident or folded into coverage that persistence can replay.
        assert_eq!(projection.size() as u64 + projection.folded_rows(), total);
        // Old bodies move to the process-private arena instead of staying hot.
        // Resident encoded bytes stay far below the full body bytes, proving the
        // working set is bounded by the window rather than by history length.
        // Byte-budget spills use per-row resident sizes; `first_hot` tracks only
        // the separate row-count spill prefix and need not advance here.
        assert!(projection.bytes() < hot_bytes / 4);
    }

    /// Regression for the sustained-throughput leak surface: many *small* rows
    /// carry too little body for `Payload::spill` to be worthwhile, so encoded
    /// row overhead alone reaches the byte budget long before the row ceiling.
    /// That must fold the oldest coverage, never reject a committed event.
    #[test]
    fn small_rows_bound_the_working_set_by_folding_not_by_rejecting() {
        let mut projection = Projection::new("pi".into());
        let total = (MAX_COLD_ROWS as u64) + 1;
        for seq in 1..=total {
            let row: TimelineRow = serde_json::from_value(json!({
                "seq":seq,"timestamp":"2026-12-09T00:00:00Z",
                "item":{"type":"notification","level":"info","message":seq.to_string()}
            }))
            .unwrap();
            projection
                .append(&row)
                .unwrap_or_else(|error| panic!("append {seq} rejected: {error}"));
        }
        assert_eq!(projection.head(), total);
        assert!(projection.folded_rows() > 0, "small rows must fold");
        assert!(projection.bytes() <= MAX_BYTES);
        assert_eq!(projection.size() as u64 + projection.folded_rows(), total);
        // A tail page still reads back from the resident window.
        let tail = projection
            .select("tail", None, 20, false, total, MAX_BYTES)
            .unwrap();
        assert_eq!(tail.entries.len(), 20);
        assert_eq!(tail.end, Some(total));
    }

    #[test]
    fn beyond_the_cold_budget_rows_fold_into_a_bounded_window() {
        let mut projection = Projection::new("pi".into());
        let total = (MAX_COLD_ROWS as u64) + (MAX_ROWS as u64);
        for seq in 1..=total {
            let row = serde_json::from_value(json!({
                "seq":seq,"timestamp":"2026-12-09T00:00:00Z",
                "item":{"type":"notification","level":"info","message":seq.to_string()}
            }))
            .unwrap();
            projection
                .append(&row)
                .unwrap_or_else(|error| panic!("append {seq} rejected: {error}"));
        }
        assert_eq!(projection.head(), total);
        assert!(projection.folded_rows() > 0);
        assert!(projection.size() <= MAX_COLD_ROWS);
        assert_eq!(projection.size() as u64 + projection.folded_rows(), total);
    }

    #[test]
    fn folded_prefix_still_reports_a_complete_older_window_and_a_live_tail() {
        let mut projection = Projection::new("pi".into());
        let total = (MAX_COLD_ROWS as u64) + 100;
        for seq in 1..=total {
            let row = serde_json::from_value(json!({
                "seq":seq,"timestamp":"2026-12-09T00:00:00Z",
                "item":{"type":"notification","level":"info","message":seq.to_string()}
            }))
            .unwrap();
            projection.append(&row).unwrap();
        }
        let tail = projection
            .select("tail", None, 20, false, total, MAX_BYTES)
            .unwrap();
        assert_eq!(tail.entries.len(), 20);
        assert_eq!(tail.end, Some(total));
        assert_eq!(tail.start, Some(total - 19));
        assert!(tail.has_older);
        // Coverage remains contiguous across the fold boundary, so a reader
        // asking for the oldest retained page never sees a phantom gap.
        let first_resident = projection.rows.first().unwrap().seq_start;
        assert!(
            projection
                .source
                .iter()
                .any(|range| { range.anchor.is_none() && range.start < first_resident })
        );
        let covered: u64 = projection
            .source
            .iter()
            .map(|range| range.end - range.start + 1)
            .sum();
        assert_eq!(covered, total);
    }

    #[test]
    fn folded_identity_is_not_treated_as_retired() {
        let mut projection = Projection::new("pi".into());
        for seq in 1..=(MAX_COLD_ROWS as u64) + 2 {
            let item = if seq == 1 {
                json!({"type":"tool_call","callId":"late-tool","name":"x","status":"running",
                       "detail":{"type":"unknown","input":null,"output":null},"error":null})
            } else {
                json!({"type":"notification","level":"info","message":seq.to_string()})
            };
            let row = serde_json::from_value(json!({
                "seq":seq,"timestamp":"2026-12-09T00:00:00Z","item":item
            }))
            .unwrap();
            projection
                .append(&row)
                .unwrap_or_else(|error| panic!("append {seq} rejected: {error}"));
        }
        assert!(projection.folded_rows() > 0);
        assert!(projection.identities.is_empty());
        // A folded anchor must not read back as retired, otherwise a later
        // lifecycle update would be dropped as if the turn were gone.
        let later = serde_json::from_value(json!({
            "seq":(MAX_COLD_ROWS as u64) + 3,"timestamp":"2026-12-09T00:00:00Z",
            "item":{"type":"tool_call","callId":"late-tool","name":"x","status":"completed",
                    "detail":{"type":"unknown","input":null,"output":null},"error":null}
        }))
        .unwrap();
        assert!(!projection.is_retired(&later));
    }

    #[test]
    fn selection_does_not_cap_large_limits_and_zero_selects_every_matching_row() {
        let mut projection = Projection::new("pi".into());
        for seq in 1..=650 {
            let row = serde_json::from_value(json!({
                "seq":seq,"timestamp":"2026-12-09T00:00:00Z",
                "item":{"type":"notification","level":"info","message":seq.to_string()}
            }))
            .unwrap();
            projection.append(&row).unwrap();
        }
        // Use a sufficient budget to test count semantics independently of the
        // wire's stricter 40 KiB response budget (tested through the dispatcher).
        for (direction, cursor, limit, count, start, end) in [
            ("tail", None, 501, 501, 150, 650),
            ("before", Some(620), 501, 501, 119, 619),
            ("after", Some(10), 501, 501, 11, 511),
            ("tail", None, 0, 650, 1, 650),
            ("before", Some(620), 0, 619, 1, 619),
            ("after", Some(10), 0, 640, 11, 650),
        ] {
            let selected = projection
                .select(direction, cursor, limit, false, 650, MAX_BYTES)
                .unwrap();
            assert_eq!(selected.entries.len(), count);
            assert_eq!(selected.start, Some(start));
            assert_eq!(selected.end, Some(end));
        }
    }
}

#[cfg(test)]
#[path = "timeline_projection_tests.rs"]
mod boundary_tests;
