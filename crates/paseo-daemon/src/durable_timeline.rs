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
const EVENT_BYTES: usize = 32 * 1024;
const COMMANDS: usize = 64;
const LIVE_EVENTS: usize = 128;
const STORAGE_ROW_BYTES: usize = 4 * 1024 * 1024;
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
    Subscribe(Option<Value>, oneshot::Sender<Result<LiveTimeline>>),
    Snapshot(oneshot::Sender<Result<Snapshot>>),
    ProviderSwitch(switches::SwitchCommand, oneshot::Sender<Result<Value>>),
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

    async fn load(&mut self, storage: &Storage, id: &str) -> Result<()> {
        if self.loaded {
            return Ok(());
        }
        let control = storage.timelines.control(id).await?;
        // Read one storage-bounded footer to establish the committed head. Older
        // histories may contain 4 MiB rows: never ask storage to allocate N of them.
        let tail = storage.timelines.tail(id, 1).await?;
        let head = tail.rows.last().map_or(0, |row| row.seq);
        if head > crate::timeline::MAX_SAFE_SEQUENCE {
            return Err(DispatchError::internal("Timeline sequence exhausted"));
        }
        let path = storage
            .home
            .path()
            .join("timelines")
            .join(format!("{id}.jsonl"));
        let rows = tokio::task::spawn_blocking(move || {
            disk_page(&path, head, "tail", None, HISTORY, HISTORY_BYTES)
        })
        .await
        .map_err(|_| DispatchError::internal("Timeline reader failed"))??;
        let previous_head = self.head;
        self.head = 0;
        self.bytes = 0;
        self.rows.clear();
        self.typed_tail.clear();
        let mut recovered_markers = Vec::new();
        for row in rows {
            if row.seq > previous_head && row.entry.item["type"] == "provider_switch" {
                recovered_markers.push(row.clone());
            }
            self.retain(row)?;
        }
        self.head = head;
        self.control = control;
        self.loaded = true;
        // A failed post-commit JSONL fsync can be repaired by the next command.
        // Existing observers then see the recovered marker once, after durability.
        for row in recovered_markers {
            self.fanout(&self.marker_wire(id, &row));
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
            let row = storage
                .timelines
                .append(
                    id,
                    TimelineEntry {
                        timestamp,
                        item: event["item"].clone(),
                        extra,
                    },
                )
                .await
                .map_err(|_| DispatchError::internal("Timeline persistence failed"))?;
            payload["seq"] = json!(row.seq);
            payload["epoch"] = json!(self.epoch);
            self.retain(row)?;
        }
        let wire = reply("agent_stream", payload);
        self.fanout(&wire);
        Ok(wire)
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
            let _ = self.sender.send(Arc::new(StreamCapsule::from_wire(wire)));
        }
    }
}

struct Snapshot {
    epoch: String,
    head: u64,
    active_segment_start_seq: u64,
    rows: Vec<FrozenRow>,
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
        let event: paseo_protocol::AgentStreamEvent = serde_json::from_value(event)
            .map_err(|_| DispatchError::invalid("Invalid stream event"))?;
        let event = serde_json::to_value(event).expect("protocol event");
        if serde_json::to_vec(&event).expect("JSON event").len() > EVENT_BYTES {
            return Err(DispatchError::invalid("Timeline event exceeds byte limit"));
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
        let Snapshot {
            epoch,
            head,
            active_segment_start_seq,
            rows,
            typed_tail,
            decoded_rows,
            #[cfg(test)]
                retained_capacity: _,
            #[cfg(test)]
                retained_bytes: _,
            #[cfg(test)]
                shadow_rows: _,
            #[cfg(test)]
                shadow_capacity: _,
        } = self.request(id, Command::Snapshot).await?;
        let cursor = request.get("cursor");
        let direction = request["direction"]
            .as_str()
            .unwrap_or(if cursor.is_some() { "after" } else { "tail" });
        let seq = cursor.and_then(|value| value["seq"].as_u64());
        let stale = cursor.is_some_and(|value| value["epoch"] != epoch);
        let gap = !stale && seq.is_some_and(|value| value > head);
        let reset = stale || gap;
        let cursor_seq = if reset { None } else { seq };
        let actual_direction = if reset { "tail" } else { direction };
        let requested_limit = request["limit"].as_u64().unwrap_or(200);
        let (entries, start, end, has_older, has_newer) = if projection == "projected" {
            // Zero means every matching projected row. The selector enforces
            // the response budget; do not silently change the requested window.
            let limit = usize::try_from(requested_limit).unwrap_or(usize::MAX);
            // The permit belongs to the blocking closure, so dropping a request
            // cannot release capacity while its scan is still running.
            let permit = self
                .readers
                .clone()
                .try_acquire_owned()
                .map_err(|_| DispatchError::conflict("Timeline readers are busy"))?;
            let path = self
                .storage
                .home
                .path()
                .join("timelines")
                .join(format!("{id}.jsonl"));
            let direction = actual_direction.to_owned();
            let provider = agent["provider"].as_str().unwrap_or("unknown").to_owned();
            let hot = rows.first().is_some_and(|row| row.seq == 1) || head == 0;
            let decoded_rows = decoded_rows.clone();
            let shadow = typed_tail;
            let frozen = rows;
            let selected = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                if direction == "tail"
                    && cursor_seq.is_none()
                    && !whole_turns
                    && let Some(selected) = crate::timeline_projection::Projection::assistant_tail(
                        provider.clone(),
                        &shadow,
                        limit,
                        head,
                        PAGE_BYTES,
                    )?
                {
                    return Ok(selected);
                }
                let mut projected = crate::timeline_projection::Projection::new(provider);
                if hot {
                    // Frozen hot rows and disk rows intentionally converge on
                    // Projection::append's single typed-entry adapter.
                    for row in &frozen {
                        let decoded = row.decode(&decoded_rows)?;
                        projected.append(&decoded)?;
                    }
                } else {
                    scan_history(&path, head, |row| {
                        projected.append(row)?;
                        Ok(true)
                    })?;
                }
                projected.select(&direction, cursor_seq, limit, whole_turns, head, PAGE_BYTES)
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
                let path = self
                    .storage
                    .home
                    .path()
                    .join("timelines")
                    .join(format!("{id}.jsonl"));
                let direction = actual_direction.to_owned();
                tokio::task::spawn_blocking(move || {
                    disk_page(&path, head, &direction, cursor_seq, limit, PAGE_BYTES)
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
                "entries":entries,"error":null
            }),
        );
        if request["mergeWindow"] == true {
            response["payload"]["mergeWindow"] = json!(true);
        }
        Ok(response)
    }
}

#[path = "durable_runs.rs"]
mod runs;
#[path = "durable_switches.rs"]
mod switches;

async fn run_writer(
    storage: Storage,
    manager: Arc<AgentManager>,
    id: String,
    mut commands: mpsc::Receiver<Command>,
    owner: Option<crate::lifecycle::execution::ExecutionOwner>,
) {
    let mut state = State::new(owner);
    while let Some(command) = commands.recv().await {
        // Failure never latches an empty history. Subsequent commands may retry.
        if let Err(error) = state.load(&storage, &id).await {
            match command {
                Command::Publish(_, _, tx) | Command::ProviderSwitch(_, tx) => {
                    let _ = tx.send(Err(error));
                }
                Command::Receipt(_, _, tx) | Command::Attention(_, tx) => {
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
            }
            continue;
        }
        match command {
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
                    storage
                        .agents
                        .update(&id, move |record| {
                            record.extra.insert("providerResume".into(), handle);
                            Ok(())
                        })
                        .await?;
                    Ok(())
                }
                .await;
                let _ = tx.send(result);
            }
            Command::Subscribe(cursor, tx) => {
                let receiver = state.sender.subscribe();
                let current = cursor.as_ref().is_some_and(|value| {
                    value["epoch"] == state.epoch && value["seq"].as_u64() == Some(state.head)
                });
                let _ = tx.send(Ok(LiveTimeline {
                    epoch: state.epoch.clone(),
                    current,
                    receiver,
                }));
            }
            Command::Snapshot(tx) => {
                let _ = tx.send(Ok(Snapshot {
                    epoch: state.epoch.clone(),
                    head: state.head,
                    active_segment_start_seq: state.control.active_segment_start_seq,
                    rows: state.rows.iter().cloned().collect(),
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
        if size > self.budget {
            return Err(DispatchError::internal(
                "Timeline row exceeds response budget",
            ));
        }
        if self.direction == "after"
            && (self.rows.len() >= self.limit || self.bytes + size > self.budget)
        {
            return Ok(false);
        }
        self.rows.push_back((row.clone(), entry, size));
        self.bytes += size;
        while self.rows.len() > self.limit || self.bytes > self.budget {
            self.bytes -= self.rows.pop_front().expect("row").2;
        }
        Ok(true)
    }
    fn entries(self) -> Vec<Value> {
        self.rows.into_iter().map(|(_, value, _)| value).collect()
    }
}

fn disk_page(
    path: &Path,
    head: u64,
    direction: &str,
    cursor: Option<u64>,
    limit: usize,
    budget: usize,
) -> Result<Vec<TimelineRow>> {
    let mut page = Page::new(direction, cursor, limit, budget);
    scan_history(path, head, |row| page.push(row))?;
    Ok(page.rows.into_iter().map(|(row, _, _)| row).collect())
}

fn scan_history(
    path: &Path,
    head: u64,
    mut visit: impl FnMut(&TimelineRow) -> Result<bool>,
) -> Result<()> {
    use std::{
        fs::File,
        io::{BufRead, BufReader, Read},
    };
    if head == 0 {
        return Ok(());
    }
    let file = File::open(path).map_err(|_| DispatchError::internal("Timeline read failed"))?;
    let mut reader = BufReader::new(file);
    let mut expected = 1;
    loop {
        let mut line = Vec::new();
        // take() applies BEFORE allocation, including malformed newline-free files.
        let read = reader
            .by_ref()
            .take((STORAGE_ROW_BYTES + 1) as u64)
            .read_until(b'\n', &mut line)
            .map_err(|_| DispatchError::internal("Timeline read failed"))?;
        if read == 0 || line.last() != Some(&b'\n') || line.len() > STORAGE_ROW_BYTES + 1 {
            return Err(DispatchError::internal("Invalid timeline history"));
        }
        let row: TimelineRow = serde_json::from_slice(&line)
            .map_err(|_| DispatchError::internal("Invalid timeline history"))?;
        if row.seq != expected {
            return Err(DispatchError::internal("Non-contiguous timeline history"));
        }
        let keep_reading = visit(&row)?;
        if row.seq == head || !keep_reading {
            break;
        }
        expected += 1;
    }
    Ok(())
}

#[cfg(test)]
#[path = "durable_switches_tests.rs"]
mod switch_tests;

#[cfg(test)]
#[path = "durable_timeline_tests.rs"]
mod tests;
