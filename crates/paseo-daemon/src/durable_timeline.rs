//! Per-agent bounded single writers: durable commit precedes head changes and fanout.
use std::{
    collections::{BTreeMap, VecDeque},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use paseo_storage::{Storage, TimelineEntry, TimelineRow};
use serde_json::{Value, json};
use tokio::sync::{Semaphore, broadcast, mpsc, oneshot};
use uuid::Uuid;

use crate::{
    dispatch::{DispatchError, Result, now, reply},
    manager::{AgentManager, AgentPhase, ManagerError, RunToken},
    sharded::ShardedIndex,
    stream_capsule::StreamCapsule,
};

const HISTORY: usize = 512;
const HISTORY_BYTES: usize = 1024 * 1024;
const PAGE_BYTES: usize = 40 * 1024;
// Leave room for durable/canonical row metadata and the public stream envelope.
const EVENT_BYTES: usize = paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES - 32 * 1024;
const CHILD_EVENT_BYTES: usize = 32 * 1024;
const TOOL_OUTPUT_TRUNCATION_MARKER: &str =
    "\n\n[tool output truncated: durable timeline event size limit]";
const COMMANDS: usize = 64;
const LIVE_EVENTS: usize = 128;
const TAIL_SHADOW: usize = 21;

#[derive(Clone)]
struct FrozenRow {
    seq: u64,
    bytes: Arc<[u8]>,
}

impl FrozenRow {
    fn encoded_len(&self) -> usize {
        self.bytes.len()
    }

    fn decode(&self, decoded_rows: &AtomicUsize) -> Result<TimelineRow> {
        decoded_rows.fetch_add(1, Ordering::Relaxed);
        serde_json::from_slice(&self.bytes)
            .map_err(|_| DispatchError::internal("Invalid persisted timeline event"))
    }
}

enum Command {
    Publish(Option<RunToken>, Value, oneshot::Sender<Result<Value>>),
    Receipt(String, String, oneshot::Sender<Result<bool>>),
    Begin(Vec<(Value, String)>, oneshot::Sender<Result<RunToken>>),
    Finish(RunToken, Value, oneshot::Sender<Result<()>>),
    Cancel(oneshot::Sender<Result<()>>),
    Attention(
        crate::agent_attention::Mutation,
        oneshot::Sender<Result<bool>>,
    ),
    Resume(RunToken, Value, oneshot::Sender<Result<()>>),
    ConfirmPrompt(RunToken, String, String, oneshot::Sender<Result<bool>>),
    Child(RunToken, String, Value, oneshot::Sender<Result<bool>>),
    ChildActivity(oneshot::Sender<Result<Vec<Value>>>),
    Subscribe(Option<Value>, oneshot::Sender<Result<LiveTimeline>>),
    Snapshot(oneshot::Sender<Result<Snapshot>>),
    CanonicalSnapshot(oneshot::Sender<Result<CanonicalSnapshot>>),
    ProviderSwitch(switches::SwitchCommand, oneshot::Sender<Result<Value>>),
    Rewind(retirement::RewindCommand, oneshot::Sender<Result<Value>>),
}

struct State {
    loaded: bool,
    epoch: String,
    head: u64,
    bytes: usize,
    rows: VecDeque<FrozenRow>,
    typed_tail: VecDeque<Arc<TimelineRow>>,
    decoded_rows: Arc<AtomicUsize>,
    sender: broadcast::Sender<Arc<StreamCapsule>>,
    #[cfg(test)]
    encoded_capsules: usize,
    turn_id: Option<String>,
    owner: Option<crate::lifecycle::execution::ExecutionOwner>,
    control: paseo_storage::TimelineControl,
    view: Arc<crate::timeline_projection::Projection>,
    manifest: Option<paseo_storage::TimelineSnapshot>,
    child_updates: Option<broadcast::Sender<Arc<Value>>>,
    running_children: BTreeMap<String, Value>,
}

impl State {
    fn new(owner: Option<crate::lifecycle::execution::ExecutionOwner>) -> Self {
        Self {
            loaded: false,
            epoch: Uuid::new_v4().to_string(),
            head: 0,
            bytes: 0,
            rows: VecDeque::new(),
            typed_tail: VecDeque::new(),
            decoded_rows: Arc::new(AtomicUsize::new(0)),
            sender: broadcast::channel(LIVE_EVENTS).0,
            #[cfg(test)]
            encoded_capsules: 0,
            turn_id: None,
            owner,
            control: paseo_storage::TimelineControl::default(),
            view: Arc::new(crate::timeline_projection::Projection::new(
                "unknown".into(),
            )),
            manifest: None,
            child_updates: None,
            running_children: BTreeMap::new(),
        }
    }

    fn retain(&mut self, row: TimelineRow) -> Result<()> {
        if row.seq == 0 || row.seq > crate::timeline::MAX_SAFE_SEQUENCE {
            return Err(DispatchError::internal("Invalid timeline sequence"));
        }
        if self.head != 0 && row.seq != self.head + 1 {
            return Err(DispatchError::internal("Non-contiguous timeline history"));
        }
        let encoded = serde_json::to_vec(&row).expect("JSON row");
        let typed = Arc::new(row);
        let frozen = FrozenRow {
            seq: typed.seq,
            bytes: Arc::from(encoded.into_boxed_slice()),
        };
        self.head = typed.seq;
        self.bytes += frozen.encoded_len();
        self.rows.push_back(frozen);
        self.typed_tail.push_back(typed);
        while self.rows.len() > HISTORY || self.bytes > HISTORY_BYTES {
            self.bytes -= self.rows.pop_front().expect("retained row").encoded_len();
        }
        // The shadow is a bounded proof cache, not a second history. Remove
        // entries that byte eviction removed, then cap it to the 20-row page
        // plus one boundary witness. A single over-budget row evicts all data.
        if let Some(first) = self.rows.front() {
            while self
                .typed_tail
                .front()
                .is_some_and(|row| row.seq < first.seq)
            {
                self.typed_tail.pop_front();
            }
            while self.typed_tail.len() > TAIL_SHADOW {
                self.typed_tail.pop_front();
            }
        } else {
            self.typed_tail.clear();
        }
        Ok(())
    }

    async fn canonical_snapshot(&self, storage: &Storage, id: &str) -> Result<CanonicalSnapshot> {
        // A raw read needs a pinned source prefix, not an admitted projection.
        // Preserve the installed writer version when it is already available.
        let manifest = if self.loaded {
            self.manifest.clone().expect("loaded snapshot manifest")
        } else {
            storage
                .timelines
                .snapshot(id)
                .await
                .map_err(crate::timeline_projection::error)?
        };
        Ok(CanonicalSnapshot {
            manifest,
            epoch: self.epoch.clone(),
            rows: if self.loaded {
                self.rows.iter().cloned().collect()
            } else {
                vec![]
            },
            decoded_rows: self.decoded_rows.clone(),
        })
    }

    async fn load(&mut self, storage: &Storage, id: &str) -> Result<()> {
        if self.loaded {
            return Ok(());
        }
        let manifest = storage.timelines.snapshot(id).await?;
        let provider = storage
            .agents
            .get(id)
            .map_or_else(|| "unknown".into(), |record| record.provider.clone());
        let snapshot = manifest.clone();
        let (view, rows) = tokio::task::spawn_blocking(move || {
            let view = snapshot.replay(provider)?;
            let mut page = Page::new("tail", None, HISTORY, HISTORY_BYTES);
            snapshot.scan(|row| {
                page.push(row)
                    .map(|_| ())
                    .map_err(|_| paseo_storage::StorageError::Invalid("invalid canonical timeline"))
            })?;
            Ok::<_, paseo_storage::StorageError>((
                view,
                page.rows
                    .into_iter()
                    .map(|(row, _, _)| row)
                    .collect::<Vec<_>>(),
            ))
        })
        .await
        .map_err(|_| DispatchError::internal("Timeline reader failed"))?
        .map_err(crate::timeline_projection::error)?;
        let head = manifest.head;
        let control = manifest.control.clone();
        let previous_head = self.head;
        self.head = 0;
        self.bytes = 0;
        self.rows.clear();
        self.typed_tail.clear();
        let mut recovered = Vec::new();
        for row in rows {
            if row.seq > previous_head && row.entry.item["type"] == "provider_switch" {
                recovered.push((row.seq, self.marker_wire(id, &row)));
            }
            self.head = row.seq - 1;
            self.retain(row)?;
        }
        self.head = head;
        self.control = control;
        self.view = Arc::new(view);
        self.manifest = Some(manifest);
        self.loaded = true;
        for event in &self.control.retirements {
            if event.seq > previous_head {
                for child in self
                    .manifest
                    .as_ref()
                    .expect("loaded manifest")
                    .children
                    .retired_at(event.seq)
                {
                    self.running_children.remove(child);
                    self.fanout_child(storage, id, &json!({"type":"remove","subagentId":child}));
                }
                recovered.push((
                    event.seq,
                    reply(
                        "agent.timeline.rewind",
                        json!({
                            "agentId":id,"seq":event.seq,"epoch":self.epoch,
                            "retireFromSeq":event.retire_from_seq
                        }),
                    ),
                ));
            }
        }
        // A post-commit error must not strand observers on the previous view.
        // Recovered logical events are delivered once, in committed seq order.
        recovered.sort_by_key(|(seq, _)| *seq);
        for (_, wire) in recovered {
            self.fanout(&wire);
        }
        Ok(())
    }

    async fn publish(
        &mut self,
        storage: &Storage,
        id: &str,
        event: Value,
        fingerprint: Option<String>,
    ) -> Result<Value> {
        let record = storage
            .agents
            .get(id)
            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
        if record.archived_at.is_some() {
            return Err(DispatchError::conflict("Agent is archived"));
        }
        let timestamp = now();
        let mut payload = json!({"agentId":id,"event":event,"timestamp":timestamp});
        if event["type"] == "timeline" {
            if self.head >= crate::timeline::MAX_SAFE_SEQUENCE {
                return Err(DispatchError::internal("Timeline sequence exhausted"));
            }
            let mut extra = BTreeMap::new();
            extra.insert("provider".into(), event["provider"].clone());
            if let Some(fingerprint) = fingerprint {
                extra.insert("messageFingerprint".into(), json!(fingerprint));
            }
            if let Some(turn) = event.get("turnId") {
                extra.insert("turnId".into(), turn.clone());
            }
            for field in [
                "providerMessageId",
                "providerPromptText",
                "rejected",
                "turnMetrics",
            ] {
                if let Some(value) = event.get(field) {
                    extra.insert(field.into(), value.clone());
                }
            }
            let entry = TimelineEntry {
                timestamp,
                item: event["item"].clone(),
                extra,
            };
            let candidate_row = TimelineRow {
                seq: self.head + 1,
                entry: entry.clone(),
            };
            if self.view.is_retired(&candidate_row) {
                return Ok(Value::Null);
            }
            let candidate = self.append_candidate(candidate_row.clone()).await?;
            let row = match storage.timelines.append_if_head(id, entry, self.head).await {
                Ok(row) => row,
                Err(_) => {
                    self.loaded = false;
                    return Err(DispatchError::internal("Timeline persistence failed"));
                }
            };
            if row.seq != candidate_row.seq {
                self.loaded = false;
                return Err(DispatchError::internal("Timeline commit requires recovery"));
            }
            let manifest = match storage.timelines.snapshot(id).await {
                Ok(manifest) if manifest.head == row.seq => manifest,
                _ => {
                    self.loaded = false;
                    return Err(DispatchError::internal("Timeline commit requires recovery"));
                }
            };
            self.view = candidate;
            self.manifest = Some(manifest);
            payload["seq"] = json!(row.seq);
            payload["epoch"] = json!(self.epoch);
            self.retain(row)?;
        }
        let wire = reply("agent_stream", payload);
        self.fanout(&wire);
        Ok(wire)
    }

    async fn append_candidate(
        &self,
        row: TimelineRow,
    ) -> Result<Arc<crate::timeline_projection::Projection>> {
        let view = self.view.clone();
        tokio::task::spawn_blocking(move || {
            let mut candidate = (*view).clone();
            candidate
                .append(&row)
                .map_err(crate::timeline_projection::error)?;
            Ok(Arc::new(candidate))
        })
        .await
        .map_err(|_| DispatchError::internal("Timeline reduction failed"))?
    }

    fn fanout(&mut self, wire: &Value) {
        // Subscribe commands and publish commands are serialized by this writer.
        // A concurrent drop can make this encoding unnecessary, but no new reader
        // can attach between the zero-reader decision and this send.
        if self.sender.receiver_count() != 0 {
            #[cfg(test)]
            {
                self.encoded_capsules += 1;
            }
            let _ = self
                .sender
                .send(Arc::new(StreamCapsule::with_retirement_count(
                    wire,
                    wire["payload"]["seq"]
                        .as_u64()
                        .map_or(self.control.retirements.len(), |seq| {
                            self.control
                                .retirements
                                .partition_point(|event| event.seq <= seq)
                        }),
                )));
        }
    }
}

struct CanonicalSnapshot {
    manifest: paseo_storage::TimelineSnapshot,
    epoch: String,
    rows: Vec<FrozenRow>,
    decoded_rows: Arc<AtomicUsize>,
}

struct Snapshot {
    view: Arc<crate::timeline_projection::Projection>,
    manifest: paseo_storage::TimelineSnapshot,
    epoch: String,
    head: u64,
    active_segment_start_seq: u64,
    rows: Vec<FrozenRow>,
    #[cfg(test)]
    typed_tail: Vec<Arc<TimelineRow>>,
    decoded_rows: Arc<AtomicUsize>,
    #[cfg(test)]
    retained_capacity: usize,
    #[cfg(test)]
    retained_bytes: usize,
    #[cfg(test)]
    shadow_rows: usize,
    #[cfg(test)]
    shadow_capacity: usize,
}

pub(crate) struct DurableTimeline {
    storage: Storage,
    manager: Arc<AgentManager>,
    cells: ShardedIndex<String, mpsc::Sender<Command>>,
    readers: Arc<Semaphore>,
    owner: Option<crate::lifecycle::execution::ExecutionOwner>,
    child_updates: broadcast::Sender<Arc<Value>>,
}

pub(crate) struct LiveTimeline {
    pub(crate) epoch: String,
    pub(crate) current: bool,
    receiver: broadcast::Receiver<Arc<StreamCapsule>>,
}

impl LiveTimeline {
    pub(crate) async fn recv(
        &mut self,
    ) -> std::result::Result<Arc<Value>, broadcast::error::RecvError> {
        self.recv_prepared().await.map(|capsule| capsule.legacy())
    }

    pub(crate) async fn recv_prepared(
        &mut self,
    ) -> std::result::Result<Arc<StreamCapsule>, broadcast::error::RecvError> {
        self.receiver.recv().await
    }
}

impl DurableTimeline {
    #[cfg(test)]
    pub(crate) fn new(storage: Storage, manager: Arc<AgentManager>) -> Self {
        Self::with_owner(storage, manager, None)
    }

    pub(crate) fn with_owner(
        storage: Storage,
        manager: Arc<AgentManager>,
        owner: Option<crate::lifecycle::execution::ExecutionOwner>,
    ) -> Self {
        Self {
            storage,
            manager,
            cells: ShardedIndex::new(32),
            readers: Arc::new(Semaphore::new(2)),
            owner,
            child_updates: broadcast::channel(LIVE_EVENTS).0,
        }
    }

    async fn cell(&self, id: &str) -> Result<mpsc::Sender<Command>> {
        if self.storage.agents.get(id).is_none() {
            return Err(DispatchError::not_found("Agent not found"));
        }
        Ok(self
            .cells
            .write(&id.to_owned(), |shard| {
                shard
                    .entry(id.to_owned())
                    .or_insert_with(|| {
                        let (tx, rx) = mpsc::channel(COMMANDS);
                        tokio::spawn(run_writer(
                            self.storage.clone(),
                            self.manager.clone(),
                            id.to_owned(),
                            rx,
                            self.owner.clone(),
                            self.child_updates.clone(),
                        ));
                        tx
                    })
                    .clone()
            })
            .await)
    }

    async fn request<T>(
        &self,
        id: &str,
        make: impl FnOnce(oneshot::Sender<Result<T>>) -> Command,
    ) -> Result<T> {
        let cell = self.cell(id).await?;
        let (tx, rx) = oneshot::channel();
        cell.try_send(make(tx))
            .map_err(|_| DispatchError::conflict("Agent event queue is full or closed"))?;
        // The writer owns accepted commands even when this caller disconnects.
        rx.await
            .map_err(|_| DispatchError::internal("Agent event writer stopped"))?
    }

    pub(crate) async fn begin_provider_switch(
        &self,
        id: &str,
        input: paseo_storage::ProviderSwitchInput,
    ) -> Result<paseo_storage::ProviderSwitchIntent> {
        let intent = self
            .request(id, |reply| {
                Command::ProviderSwitch(switches::SwitchCommand::Begin(Box::new(input)), reply)
            })
            .await?;
        serde_json::from_value(intent)
            .map_err(|_| DispatchError::internal("Invalid provider switch intent"))
    }

    pub(crate) async fn commit_provider_switch(
        &self,
        id: &str,
        intent_id: &str,
        marker: Value,
        persistence: Option<Value>,
    ) -> Result<()> {
        self.request(id, |reply| {
            Command::ProviderSwitch(
                switches::SwitchCommand::Commit {
                    intent_id: intent_id.into(),
                    event: marker,
                    target_persistence: Some(persistence),
                },
                reply,
            )
        })
        .await?;
        Ok(())
    }

    pub(crate) async fn reconcile_provider_switch(&self, id: &str) -> Result<()> {
        self.request(id, |reply| {
            Command::ProviderSwitch(switches::SwitchCommand::Recover, reply)
        })
        .await?;
        Ok(())
    }

    /// Caller also holds the Agent lifecycle lock until retry admission.
    pub(crate) async fn empty_provider_switch_segment(&self, id: &str) -> Result<Option<Value>> {
        let marker = self
            .request(id, |reply| {
                Command::ProviderSwitch(switches::SwitchCommand::EmptySegment, reply)
            })
            .await?;
        Ok((!marker.is_null()).then_some(marker))
    }

    fn validate_event(event: Value) -> Result<Value> {
        Self::validate_bounded_event(event, EVENT_BYTES)
    }

    fn truncate_oversized_tool_output(event: &mut Value, budget: usize) {
        if event["type"] != "timeline" || event["item"]["type"] != "tool_call" {
            return;
        }
        let output = match event["item"]["detail"]["type"].as_str() {
            Some("unknown" | "shell") => Some("/item/detail/output"),
            Some("read" | "search" | "write") => Some("/item/detail/content"),
            Some("edit") => Some("/item/detail/unifiedDiff"),
            Some("fetch") => Some("/item/detail/result"),
            Some("sub_agent") => Some("/item/detail/log"),
            Some("plain_text" | "plan") => Some("/item/detail/text"),
            _ => None,
        };
        // Failed tools can duplicate the output in error.message, or use any
        // non-null JSON value directly as their error (including a string).
        let error = if event.pointer("/item/error/message").is_some() {
            "/item/error/message"
        } else {
            "/item/error"
        };
        let mut fields = Vec::new();
        for path in output.into_iter().chain(std::iter::once(error)) {
            if let Some(value) = event.pointer_mut(path).filter(|value| !value.is_null()) {
                let original = value.take();
                let bytes = serde_json::to_vec(&original)
                    .expect("JSON tool field")
                    .len();
                fields.push((path, original, bytes));
            }
        }
        // Charge full JSON values against the space left by null placeholders.
        // Keeping original Values avoids changing a small structured result's
        // type just because another field needs truncation.
        fields.sort_by_key(|(_, _, bytes)| *bytes);
        let overhead = serde_json::to_vec(event).expect("JSON event").len() - 4 * fields.len();
        let mut available = budget.saturating_sub(overhead);
        let count = fields.len();
        // A zero or trivial share means siblings already consumed the budget;
        // emptying a small field would lose information and gain nothing, so
        // leave it intact and let the last-resort pass shrink the real hogs.
        const MIN_SHARE: usize = 64;
        for (index, (path, original, bytes)) in fields.into_iter().enumerate() {
            let cap = available / (count - index);
            if bytes > cap && cap < MIN_SHARE {
                // Restore the value taken above; skipping must not null it.
                *event.pointer_mut(path).expect("existing tool field") = original;
                continue;
            }
            let value = if bytes <= cap {
                original
            } else {
                let text = match original {
                    Value::String(text) => text,
                    output => serde_json::to_string(&output).expect("JSON tool output"),
                };
                Value::String(truncate_tool_text(text, cap.saturating_sub(2)))
            };
            available = available
                .saturating_sub(serde_json::to_vec(&value).expect("JSON tool field").len());
            *event.pointer_mut(path).expect("existing tool field") = value;
        }
        // Typed result fields are the documented hot path, but new or nested
        // detail payloads (worktree setup logs, per-command logs, structured
        // sub-agent actions) can still exceed the budget. A single oversized
        // tool result must never abort a running turn, so fall back to cutting
        // the largest remaining string leaves, biggest first.
        if serde_json::to_vec(event).expect("JSON event").len() > budget {
            Self::truncate_largest_detail_strings(event, budget);
        }
    }

    /// Last-resort bound for tool-call payloads: shrink the largest string
    /// leaves under `item/detail` and `item/error` until the event fits.
    fn truncate_largest_detail_strings(event: &mut Value, budget: usize) {
        let mut fields = detail_string_fields(event);
        fields.sort_by_key(|(_, bytes)| std::cmp::Reverse(*bytes));
        let total = fields.len();
        // Biggest leaves first. Each one keeps its fair share of the *whole*
        // budget instead of absorbing the global excess, so one huge log does
        // not starve (or empty) small sibling fields. Already-small leaves are
        // left byte-identical.
        let mut remaining = budget;
        for (index, (path, bytes)) in fields.into_iter().enumerate() {
            let share = remaining / (total - index).max(1);
            if bytes <= share {
                remaining = remaining.saturating_sub(bytes);
                continue;
            }
            let cap = share.saturating_sub(4).max(2);
            let Some(value) = event.pointer_mut(&path) else {
                continue;
            };
            let Some(text) = value.as_str() else {
                continue;
            };
            let text = truncate_tool_text(text.to_owned(), cap);
            remaining = remaining.saturating_sub(serde_json::to_vec(&text).expect("field").len());
            *event.pointer_mut(&path).expect("existing tool field") = Value::String(text);
        }
        Self::cut_remaining_detail_bytes(event, budget);
    }

    /// Shares above are estimates: encoded escapes and fixed sibling metadata
    /// can still leave the event slightly over. Cut the largest remaining leaf
    /// by the exact excess, so an oversized tool result is always admitted.
    fn cut_remaining_detail_bytes(event: &mut Value, budget: usize) {
        for _ in 0..64 {
            let current = serde_json::to_vec(event).expect("JSON event").len();
            if current <= budget {
                return;
            }
            let excess = current - budget;
            let Some((path, bytes)) = detail_string_fields(event)
                .into_iter()
                .max_by_key(|(_, bytes)| *bytes)
            else {
                return;
            };
            let Some(value) = event.pointer_mut(&path) else {
                return;
            };
            let Some(text) = value.as_str() else {
                return;
            };
            // A leaf already reduced to its marker cannot shrink further.
            if text.len() <= TOOL_OUTPUT_TRUNCATION_MARKER.len() + 1 {
                return;
            }
            let cap = bytes.saturating_sub(excess + 8).max(2);
            let text = truncate_tool_text(text.to_owned(), cap);
            *event.pointer_mut(&path).expect("existing tool field") = Value::String(text);
        }
    }

    fn validate_bounded_event(event: Value, budget: usize) -> Result<Value> {
        let metadata: Vec<_> = [
            "providerMessageId",
            "providerPromptText",
            "rejected",
            "turnMetrics",
        ]
        .into_iter()
        .filter_map(|key| event.get(key).map(|value| (key, value.clone())))
        .collect();
        let event: paseo_protocol::AgentStreamEvent = serde_json::from_value(event)
            .map_err(|_| DispatchError::invalid("Invalid stream event"))?;
        let mut event = serde_json::to_value(event).expect("protocol event");
        for (key, value) in metadata {
            event[key] = value;
        }
        if serde_json::to_vec(&event).expect("JSON event").len() > budget {
            Self::truncate_oversized_tool_output(&mut event, budget);
            if serde_json::to_vec(&event).expect("JSON event").len() > budget {
                return Err(DispatchError::invalid("Timeline event exceeds byte limit"));
            }
        }
        Ok(event)
    }

    pub(crate) async fn publish(&self, id: &str, event: Value) -> Result<Value> {
        let event = Self::validate_event(event)?;
        self.request(id, |reply| Command::Publish(None, event, reply))
            .await
    }

    pub(crate) async fn publish_run(
        &self,
        id: &str,
        token: RunToken,
        event: Value,
    ) -> Result<Value> {
        let event = Self::validate_event(event)?;
        self.request(id, |reply| Command::Publish(Some(token), event, reply))
            .await
    }

    pub(crate) async fn receipt(&self, id: &str, key: &str, fingerprint: &str) -> Result<bool> {
        self.request(id, |reply| {
            Command::Receipt(key.into(), fingerprint.into(), reply)
        })
        .await
    }

    pub(crate) async fn begin_run(
        &self,
        id: &str,
        event: Value,
        fingerprint: String,
    ) -> Result<RunToken> {
        self.begin_batch(id, vec![(event, fingerprint)]).await
    }

    pub(crate) async fn begin_batch(
        &self,
        id: &str,
        events: Vec<(Value, String)>,
    ) -> Result<RunToken> {
        let events = events
            .into_iter()
            .map(|(event, fingerprint)| Ok((Self::validate_event(event)?, fingerprint)))
            .collect::<Result<Vec<_>>>()?;
        if events.is_empty() {
            return Err(DispatchError::invalid("Empty prompt batch"));
        }
        self.request(id, |reply| Command::Begin(events, reply))
            .await
    }

    pub(crate) async fn finish_run(&self, id: &str, token: RunToken, event: Value) -> Result<()> {
        let event = Self::validate_event(event)?;
        let cell = self.cell(id).await?;
        let (tx, rx) = oneshot::channel();
        cell.send(Command::Finish(token, event, tx))
            .await
            .map_err(|_| DispatchError::internal("Agent event writer stopped"))?;
        rx.await
            .map_err(|_| DispatchError::internal("Agent event writer stopped"))?
    }

    pub(crate) async fn cancel_run(&self, id: &str) -> Result<()> {
        // Control admission waits for space; it never fails just because output
        // commands occupy the bounded queue. No lock is held on a Tokio worker.
        let cell = self.cell(id).await?;
        let (tx, rx) = oneshot::channel();
        cell.send(Command::Cancel(tx))
            .await
            .map_err(|_| DispatchError::internal("Agent event writer stopped"))?;
        rx.await
            .map_err(|_| DispatchError::internal("Agent event writer stopped"))?
    }

    pub(crate) async fn attention(
        &self,
        id: &str,
        operation: crate::agent_attention::Mutation,
    ) -> Result<bool> {
        self.request(id, |reply| Command::Attention(operation, reply))
            .await
    }

    pub(crate) async fn resume_run(&self, id: &str, token: RunToken, handle: Value) -> Result<()> {
        self.request(id, |reply| Command::Resume(token, handle, reply))
            .await
    }

    /// Internal native identity confirmation. It does not add a public event.
    pub(crate) async fn confirm_prompt(
        &self,
        id: &str,
        token: RunToken,
        turn_id: &str,
        provider_message_id: &str,
    ) -> Result<bool> {
        self.request(id, |reply| {
            Command::ConfirmPrompt(token, turn_id.into(), provider_message_id.into(), reply)
        })
        .await
    }

    pub(crate) async fn subscribe(&self, id: &str, cursor: Option<&Value>) -> Result<LiveTimeline> {
        self.request(id, |reply| Command::Subscribe(cursor.cloned(), reply))
            .await
    }

    pub(crate) async fn fetch(&self, request: &Value, agent: Value) -> Result<Value> {
        let id = request["agentId"]
            .as_str()
            .ok_or_else(|| DispatchError::invalid("Invalid Agent ID"))?;
        let projection = request["projection"].as_str().unwrap_or("projected");
        let whole_turns = request["wholeTurns"] == true;
        if projection == "canonical" && whole_turns {
            return Err(DispatchError::unsupported(
                "Whole-turn paging requires projected history",
            ));
        }
        let (view, manifest, epoch, head, active_segment_start_seq, rows, decoded_rows) =
            if projection == "canonical" {
                let snapshot = self.request(id, Command::CanonicalSnapshot).await?;
                let head = snapshot.manifest.head;
                let active = snapshot.manifest.control.active_segment_start_seq;
                (
                    None,
                    snapshot.manifest,
                    snapshot.epoch,
                    head,
                    active,
                    snapshot.rows,
                    snapshot.decoded_rows,
                )
            } else {
                let Snapshot {
                    view,
                    manifest,
                    epoch,
                    head,
                    active_segment_start_seq,
                    rows,
                    decoded_rows,
                    ..
                } = self.request(id, Command::Snapshot).await?;
                (
                    Some(view),
                    manifest,
                    epoch,
                    head,
                    active_segment_start_seq,
                    rows,
                    decoded_rows,
                )
            };
        let retirement_count = manifest.control.retirements.len();
        let canonical_retirements = if projection == "canonical" {
            manifest.control.retirements.clone()
        } else {
            vec![]
        };
        let cursor = request.get("cursor");
        let direction = request["direction"]
            .as_str()
            .unwrap_or(if cursor.is_some() { "after" } else { "tail" });
        let seq = cursor.and_then(|value| value["seq"].as_u64());
        let stale = cursor.is_some_and(|value| {
            value["epoch"] != epoch
                || value["retirementCount"]
                    .as_u64()
                    .is_some_and(|count| count != retirement_count as u64)
        });
        let gap = !stale && seq.is_some_and(|value| value > head);
        let reset = stale || gap;
        let cursor_seq = if reset { None } else { seq };
        let actual_direction = if reset { "tail" } else { direction };
        let requested_limit = request["limit"].as_u64().unwrap_or(200);
        let (entries, start, end, has_older, has_newer) = if projection == "projected" {
            // Zero means every matching projected row. The selector enforces
            // the response budget; do not silently change the requested window.
            let limit = usize::try_from(requested_limit).unwrap_or(usize::MAX);
            let permit = self
                .readers
                .clone()
                .try_acquire_owned()
                .map_err(|_| DispatchError::conflict("Timeline readers are busy"))?;
            let direction = actual_direction.to_owned();
            let read_view = view.as_ref().expect("projected read version").clone();
            let selected = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                read_view
                    .select(
                        &direction,
                        cursor_seq,
                        limit,
                        whole_turns,
                        head,
                        paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES,
                    )
                    .map_err(crate::timeline_projection::error)
            })
            .await
            .map_err(|_| DispatchError::internal("Timeline reader failed"))??;
            (
                selected.entries,
                selected.start,
                selected.end,
                selected.has_older,
                selected.has_newer,
            )
        } else {
            let limit = requested_limit.clamp(1, 500) as usize;
            let hot_start = rows.first().map_or(head + 1, |row| row.seq);
            let use_hot = actual_direction == "tail" && rows.len() >= limit
                || actual_direction == "after"
                    && cursor_seq.is_some_and(|value| value.saturating_add(1) >= hot_start);
            let entries = if use_hot {
                let mut page = Page::new(actual_direction, cursor_seq, limit, PAGE_BYTES);
                for frozen in &rows {
                    let row = frozen.decode(&decoded_rows)?;
                    if !page.push(&row)? {
                        break;
                    }
                }
                page.entries()
            } else {
                let permit = self
                    .readers
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| DispatchError::conflict("Timeline readers are busy"))?;
                let direction = actual_direction.to_owned();
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    let mut page = Page::new(&direction, cursor_seq, limit, PAGE_BYTES);
                    manifest
                        .scan(|row| {
                            page.push(row).map(|_| ()).map_err(|_| {
                                paseo_storage::StorageError::Invalid("canonical page invalid")
                            })
                        })
                        .map_err(crate::timeline_projection::error)?;
                    Ok::<_, DispatchError>(
                        page.rows
                            .into_iter()
                            .map(|(row, _, _)| row)
                            .collect::<Vec<_>>(),
                    )
                })
                .await
                .map_err(|_| DispatchError::internal("Timeline reader failed"))??
                .iter()
                .map(canonical)
                .collect::<Result<Vec<_>>>()?
            };
            let start = entries.first().and_then(|row| row["seqStart"].as_u64());
            let end = entries.last().and_then(|row| row["seqEnd"].as_u64());
            let has_older =
                start.map_or(cursor_seq.is_some_and(|value| value > 1), |value| value > 1);
            let has_newer = end.map_or(cursor_seq.is_some_and(|value| value < head), |value| {
                value < head
            });
            (entries, start, end, has_older, has_newer)
        };
        let retirement_values = match (start, end) {
            (Some(start), Some(end)) => match &view {
                Some(view) => view.retirement_values(start, end),
                None => canonical_retirements
                    .iter()
                    .filter(|event| event.seq >= start && event.seq <= end)
                    .map(|event| json!({"seq":event.seq,"retireFromSeq":event.retire_from_seq}))
                    .collect(),
            },
            _ => vec![],
        };
        let cursor_value = |seq| json!({"epoch":epoch,"seq":seq});
        let mut response = reply(
            "fetch_agent_timeline_response",
            json!({
                "requestId":request["requestId"],"agentId":id,"agent":agent,
                "direction":direction,"projection":projection,"epoch":epoch,
                "reset":reset,"staleCursor":stale,"gap":gap,
                "window":{"minSeq":if head==0 {0}else{1},"maxSeq":head,"nextSeq":head+1},
                "startCursor":start.map(cursor_value),"endCursor":end.map(cursor_value),
                "hasOlder":has_older,"hasNewer":has_newer,
                "activeSegmentStartSeq":active_segment_start_seq,
                "retirementCount":retirement_count,
                "retirements":retirement_values,
                "entries":entries,"error":null
            }),
        );
        if request["mergeWindow"] == true {
            response["payload"]["mergeWindow"] = json!(true);
        }
        Ok(response)
    }
}

#[path = "durable_children.rs"]
mod children;
#[path = "durable_claude_rewinds.rs"]
mod claude_rewinds;
pub(crate) use claude_rewinds::configure_claude_fresh;
#[path = "durable_retirement.rs"]
mod retirement;
#[path = "durable_runs.rs"]
mod runs;
#[path = "durable_switches.rs"]
mod switches;

#[cfg(test)]
#[path = "prompt_identity_tests.rs"]
mod prompt_identity_tests;

#[cfg(test)]
#[path = "claude_fork_recovery_tests.rs"]
mod claude_fork_recovery_tests;
#[cfg(test)]
#[path = "claude_recovery_tests.rs"]
mod claude_recovery_tests;

#[cfg(test)]
#[path = "pi_recovery_tests.rs"]
mod pi_recovery_tests;

#[cfg(test)]
#[path = "codex_recovery_tests.rs"]
mod codex_recovery_tests;

#[cfg(test)]
#[path = "child_writer_tests.rs"]
mod child_writer_tests;

#[cfg(test)]
#[path = "durable_retirement_tests.rs"]
mod durable_retirement_tests;

async fn run_writer(
    storage: Storage,
    manager: Arc<AgentManager>,
    id: String,
    mut commands: mpsc::Receiver<Command>,
    owner: Option<crate::lifecycle::execution::ExecutionOwner>,
    child_updates: broadcast::Sender<Arc<Value>>,
) {
    let mut state = State::new(owner);
    state.child_updates = Some(child_updates);
    while let Some(command) = commands.recv().await {
        // Raw reads remain available even when projection metadata exceeds its
        // independent budget. All other commands still require admitted state.
        let loaded = if matches!(
            &command,
            Command::CanonicalSnapshot(_) | Command::ChildActivity(_)
        ) {
            Ok(())
        } else {
            state.load(&storage, &id).await
        };
        // Failure never latches an empty history. Subsequent commands may retry.
        if let Err(error) = loaded {
            match command {
                Command::Publish(_, _, tx)
                | Command::ProviderSwitch(_, tx)
                | Command::Rewind(_, tx) => {
                    let _ = tx.send(Err(error));
                }
                Command::Receipt(_, _, tx)
                | Command::Attention(_, tx)
                | Command::ConfirmPrompt(_, _, _, tx)
                | Command::Child(_, _, _, tx) => {
                    let _ = tx.send(Err(error));
                }
                Command::ChildActivity(tx) => {
                    let _ = tx.send(Err(error));
                }
                Command::Begin(_, tx) => {
                    let _ = tx.send(Err(error));
                }
                Command::Finish(_, _, tx) | Command::Resume(_, _, tx) | Command::Cancel(tx) => {
                    let _ = tx.send(Err(error));
                }
                Command::Subscribe(_, tx) => {
                    let _ = tx.send(Err(error));
                }
                Command::Snapshot(tx) => {
                    let _ = tx.send(Err(error));
                }
                Command::CanonicalSnapshot(tx) => {
                    let _ = tx.send(Err(error));
                }
            }
            continue;
        }
        match command {
            Command::ChildActivity(tx) => {
                let _ = tx.send(Ok(state.running_children.values().cloned().collect()));
            }
            Command::Child(token, provider, event, tx) => {
                let result = async {
                    manager
                        .validate_run(&id, token)
                        .await
                        .map_err(runs::manager_error)?;
                    state.publish_child(&storage, &id, &provider, event).await
                }
                .await;
                let _ = tx.send(result);
            }
            Command::CanonicalSnapshot(tx) => {
                let _ = tx.send(state.canonical_snapshot(&storage, &id).await);
            }
            Command::Rewind(operation, tx) => {
                let result = state.rewind(&storage, &manager, &id, operation).await;
                if result.is_err() {
                    state.loaded = false;
                }
                let _ = tx.send(result);
            }
            Command::Attention(operation, tx) => {
                let _ = tx.send(crate::agent_attention::mutate(&storage, &id, operation).await);
            }
            Command::ProviderSwitch(operation, tx) => {
                let _ = tx.send(state.switch(&storage, &manager, &id, operation).await);
            }
            Command::Publish(run, event, tx) => {
                let result = async {
                    if let Some(token) = run {
                        manager
                            .validate_run(&id, token)
                            .await
                            .map_err(runs::manager_error)?;
                    }
                    state.publish(&storage, &id, event, None).await
                }
                .await;
                let _ = tx.send(result);
            }
            Command::Receipt(key, fingerprint, tx) => {
                let _ = tx.send(state.receipt(&storage, &id, key, fingerprint).await);
            }
            Command::Begin(events, tx) => {
                let _ = tx.send(state.begin_run(&storage, &manager, &id, events).await);
            }
            Command::Finish(token, event, tx) => {
                let _ = tx.send(
                    state
                        .finish_run(&storage, &manager, &id, token, event)
                        .await,
                );
            }
            Command::Cancel(tx) => {
                let _ = tx.send(state.cancel_run(&storage, &manager, &id).await);
            }
            Command::Resume(token, handle, tx) => {
                let result = async {
                    manager
                        .validate_run(&id, token)
                        .await
                        .map_err(runs::manager_error)?;
                    claude_rewinds::persist_resume(&storage, &id, handle).await?;
                    Ok(())
                }
                .await;
                let _ = tx.send(result);
            }
            Command::ConfirmPrompt(token, turn_id, prompt_id, tx) => {
                let result = async {
                    manager
                        .validate_run(&id, token)
                        .await
                        .map_err(runs::manager_error)?;
                    if state.turn_id.as_deref() != Some(&turn_id) {
                        return Err(DispatchError::conflict(
                            "Submitted prompt turn is no longer current",
                        ));
                    }
                    let confirmed = storage
                        .timelines
                        .confirm_submitted_prompt(&id, &turn_id, &prompt_id, state.head)
                        .await;
                    // An atomic rename may have committed even if fsync reported
                    // failure. Never leave the writer on an older identity map.
                    state.loaded = false;
                    let confirmed = confirmed?;
                    state.load(&storage, &id).await?;
                    Ok(confirmed)
                }
                .await;
                let _ = tx.send(result);
            }
            Command::Subscribe(cursor, tx) => {
                let receiver = state.sender.subscribe();
                let current = cursor.as_ref().is_some_and(|value| {
                    value["epoch"] == state.epoch
                        && value["seq"].as_u64() == Some(state.head)
                        && value["retirementCount"]
                            .as_u64()
                            .is_none_or(|count| count == state.control.retirements.len() as u64)
                });
                let _ = tx.send(Ok(LiveTimeline {
                    epoch: state.epoch.clone(),
                    current,
                    receiver,
                }));
            }
            Command::Snapshot(tx) => {
                let _ = tx.send(Ok(Snapshot {
                    view: state.view.clone(),
                    manifest: state.manifest.clone().expect("loaded snapshot manifest"),
                    epoch: state.epoch.clone(),
                    head: state.head,
                    active_segment_start_seq: state.control.active_segment_start_seq,
                    rows: state.rows.iter().cloned().collect(),
                    #[cfg(test)]
                    typed_tail: state.typed_tail.iter().cloned().collect(),
                    decoded_rows: state.decoded_rows.clone(),
                    #[cfg(test)]
                    retained_capacity: state.rows.capacity(),
                    #[cfg(test)]
                    retained_bytes: state.bytes,
                    #[cfg(test)]
                    shadow_rows: state.typed_tail.len(),
                    #[cfg(test)]
                    shadow_capacity: state.typed_tail.capacity(),
                }));
            }
        }
    }
}

pub(crate) fn canonical(row: &TimelineRow) -> Result<Value> {
    let mut value = json!({
        "provider":row.entry.extra.get("provider").cloned().unwrap_or(json!("unknown")),
        "item":row.entry.item,"timestamp":row.entry.timestamp,"seqStart":row.seq,
        "seqEnd":row.seq,"sourceSeqRanges":[{"startSeq":row.seq,"endSeq":row.seq}],"collapsed":[]
    });
    for field in ["turnId", "turnMetrics"] {
        if let Some(item) = row.entry.extra.get(field) {
            // Node canonicalization treats an empty turnId as absent.
            if field == "turnId" && item.as_str() == Some("") {
                continue;
            }
            value[field] = item.clone();
        }
    }
    let parsed: paseo_protocol::AgentTimelineEntry = serde_json::from_value(value)
        .map_err(|_| DispatchError::internal("Invalid persisted timeline event"))?;
    Ok(serde_json::to_value(parsed).expect("protocol row"))
}

/// Collect JSON string leaves with their encoded size for last-resort truncation.
fn detail_string_fields(event: &Value) -> Vec<(String, usize)> {
    let mut fields = Vec::new();
    for root in ["/item/detail", "/item/error"] {
        if let Some(value) = event.pointer(root) {
            collect_string_fields(value, root, &mut fields);
        }
    }
    fields
}

/// Collect JSON string leaves with their encoded size for last-resort truncation.
fn collect_string_fields(value: &Value, path: &str, out: &mut Vec<(String, usize)>) {
    match value {
        Value::String(_) => out.push((
            path.to_owned(),
            serde_json::to_vec(value).expect("JSON string").len(),
        )),
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                collect_string_fields(item, &format!("{path}/{index}"), out);
            }
        }
        Value::Object(map) => {
            for (key, item) in map {
                let key = key.replace('~', "~0").replace('/', "~1");
                collect_string_fields(item, &format!("{path}/{key}"), out);
            }
        }
        _ => {}
    }
}

/// Bound serialized JSON bytes, counting escapes while retaining a UTF-8 prefix.
/// Only oversized tool results use this path; ordinary output stays unchanged.
fn truncate_tool_text(mut text: String, budget: usize) -> String {
    let marker_bytes = serde_json::to_vec(TOOL_OUTPUT_TRUNCATION_MARKER)
        .expect("JSON marker")
        .len()
        - 2;
    let available = budget.saturating_sub(marker_bytes);
    let mut bytes = 0;
    let end = text
        .char_indices()
        .find_map(|(index, ch)| {
            bytes += match ch {
                '"' | '\\' | '\u{08}' | '\u{0c}' | '\n' | '\r' | '\t' => 2,
                '\u{00}'..='\u{1f}' => 6,
                _ => ch.len_utf8(),
            };
            (bytes > available).then_some(index)
        })
        .unwrap_or(text.len());
    text.truncate(end);
    text.push_str(TOOL_OUTPUT_TRUNCATION_MARKER);
    text
}

/// A bounded sliding page, including when scanning arbitrarily long histories.
struct Page<'a> {
    direction: &'a str,
    cursor: Option<u64>,
    limit: usize,
    budget: usize,
    bytes: usize,
    rows: VecDeque<(TimelineRow, Value, usize)>,
}
impl<'a> Page<'a> {
    fn new(direction: &'a str, cursor: Option<u64>, limit: usize, budget: usize) -> Self {
        Self {
            direction,
            cursor,
            limit,
            budget,
            bytes: 0,
            rows: VecDeque::new(),
        }
    }
    fn push(&mut self, row: &TimelineRow) -> Result<bool> {
        if self.direction == "before" && self.cursor.is_some_and(|value| row.seq >= value) {
            return Ok(false);
        }
        if self.direction == "after" && self.cursor.is_some_and(|value| row.seq <= value) {
            return Ok(true);
        }
        let entry = canonical(row)?;
        let size = serde_json::to_vec(&entry).expect("JSON row").len();
        // Any admitted large event can occupy one page by itself, including on
        // cold replay. Keep the usual sliding budget for surrounding rows.
        if size > self.budget && size > paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES {
            return Err(DispatchError::internal(
                "Timeline row exceeds response budget",
            ));
        }
        if self.direction == "after"
            && (self.rows.len() >= self.limit
                || (!self.rows.is_empty() && self.bytes + size > self.budget))
        {
            return Ok(false);
        }
        self.rows.push_back((row.clone(), entry, size));
        self.bytes += size;
        while self.rows.len() > self.limit || (self.rows.len() > 1 && self.bytes > self.budget) {
            self.bytes -= self.rows.pop_front().expect("row").2;
        }
        Ok(true)
    }
    fn entries(self) -> Vec<Value> {
        self.rows.into_iter().map(|(_, value, _)| value).collect()
    }
}

fn scan_history(
    path: &Path,
    head: u64,
    mut visit: impl FnMut(&TimelineRow) -> Result<bool>,
) -> Result<()> {
    if head == 0 {
        return Ok(());
    }
    let snapshot = paseo_storage::TimelineSnapshot::open(path)
        .map_err(|_| DispatchError::internal("Timeline read failed"))?;
    let mut active = true;
    let mut failure = None;
    snapshot
        .scan(|row| {
            if active && row.seq <= head {
                match visit(row) {
                    Ok(keep) => active = keep,
                    Err(error) => {
                        failure = Some(error);
                        active = false;
                    }
                }
            }
            Ok(())
        })
        .map_err(|_| DispatchError::internal("Invalid timeline history"))?;
    if let Some(error) = failure {
        return Err(error);
    }
    Ok(())
}

#[cfg(test)]
#[path = "durable_switches_tests.rs"]
mod switch_tests;

#[cfg(test)]
#[path = "durable_timeline_tests.rs"]
mod tests;
