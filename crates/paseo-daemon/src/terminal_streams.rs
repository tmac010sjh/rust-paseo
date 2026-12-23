//! Connection-owned terminal slots. Output and acknowledgements share one FIFO.
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use serde_json::{Value, json};
use tokio::{sync::watch, task::JoinHandle};

use crate::{
    dispatch::{DispatchError, Result, reply, text},
    terminal_screen::{Restore, ScreenEvent, ScreenReplay},
    terminal_service::{SizeConnection, SizeSource, TerminalRecord, TerminalService},
    transport::{SessionFrame, SessionOutput},
};

const OUTPUT: u8 = 1;
const INPUT: u8 = 2;
const RESIZE: u8 = 3;

struct Registration {
    terminal: Arc<TerminalRecord>,
    subscription_id: String,
    task: JoinHandle<()>,
}

#[derive(Default)]
struct State {
    streams: BTreeMap<u8, Registration>,
    next_slot: u8,
    closed: bool,
}

pub(crate) struct TerminalStreams {
    output: SessionOutput,
    stopping: watch::Sender<bool>,
    serial: tokio::sync::Mutex<()>,
    state: Mutex<State>,
    size_connection: Arc<SizeConnection>,
    owned: bool,
    chunked: bool,
}

impl TerminalStreams {
    #[cfg(test)]
    pub fn new(output: SessionOutput, stopping: watch::Sender<bool>, chunked: bool) -> Arc<Self> {
        Self::with_ownership(output, stopping, chunked, false)
    }

    pub fn with_ownership(
        output: SessionOutput,
        stopping: watch::Sender<bool>,
        chunked: bool,
        owned: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            output,
            stopping,
            serial: tokio::sync::Mutex::new(()),
            state: Mutex::new(State::default()),
            size_connection: Arc::default(),
            owned,
            chunked,
        })
    }

    pub async fn subscribe(
        self: &Arc<Self>,
        service: &TerminalService,
        request: &Value,
    ) -> Result<()> {
        let _serial = self.serial.lock().await;
        let restore = Restore::from_request(request, self.chunked)?;
        let terminal = service.get(text(request, "terminalId")?).await?;
        // server::serve_ordered_requests runs subscriptions and JSON input in
        // one dedicated task per socket. Bind once here: binary frames run in
        // separate short-lived tasks, and slots can be released or replaced.
        if let Some(lane) = tokio::task::try_id() {
            self.size_connection.get_or_init(|| lane);
        }
        if !self.owned
            && let Some(size) = request["restore"].get("size")
        {
            terminal.resize(self.size_source(), size).await?;
        }
        let mut attachment = terminal.screen.attach(restore).await?;
        if !self.chunked
            && attachment
                .replay
                .as_ref()
                .is_some_and(|replay| replay.data.len() > 40 * 1024)
        {
            return Err(DispatchError::conflict(
                "Terminal replay exceeds legacy frame budget; use terminal_chunked_replay",
            ));
        }
        let subscription_id = format!("sub_{}", uuid::Uuid::new_v4().simple());
        let mut state = self.state.lock().unwrap();
        if state.closed {
            return Err(DispatchError::conflict("Session is closing"));
        }
        let old = state.streams.iter().find_map(|(slot, stream)| {
            (!self.owned && stream.terminal.id == terminal.id).then_some(*slot)
        });
        let slot = (0..=u8::MAX)
            .map(|offset| state.next_slot.wrapping_add(offset))
            .find(|slot| !state.streams.contains_key(slot) || Some(*slot) == old)
            .ok_or_else(|| DispatchError::conflict("No terminal stream slots available"))?;
        let response = reply(
            "subscribe_terminal_response",
            json!({"terminalId":terminal.id,"slot":slot,
            "subscriptionId":subscription_id,"error":null,"requestId":request["requestId"]}),
        );
        self.output.try_send(response).map_err(|_| {
            self.stopping.send_replace(true);
            DispatchError::conflict("Session output queue is full")
        })?;
        if let Some(old) = old.and_then(|slot| state.streams.remove(&slot)) {
            old.task.abort();
        }
        state.next_slot = slot.wrapping_add(1);
        let weak = Arc::downgrade(self);
        let id = terminal.id.clone();
        let owner = subscription_id.clone();
        let task = tokio::spawn(async move {
            if let Some(replay) = attachment.replay.take() {
                let Some(streams) = weak.upgrade() else {
                    return;
                };
                if !streams.replay(slot, &owner, replay).await {
                    return;
                }
            }
            loop {
                let event = attachment.receiver.recv().await;
                let Some(streams) = weak.upgrade() else {
                    break;
                };
                match event {
                    Ok(ScreenEvent::Output(chunk)) => {
                        let mut frame = Vec::with_capacity(chunk.data.len() + 2);
                        frame.extend_from_slice(&[OUTPUT, slot]);
                        frame.extend_from_slice(&chunk.data);
                        if !streams.deliver(slot, &owner, SessionFrame::Binary(frame), false) {
                            break;
                        }
                    }
                    exit => {
                        let mut payload = json!({"terminalId":id,"subscriptionId":owner});
                        let error = match exit {
                            Ok(ScreenEvent::Exit(error)) => error,
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                                Some("Terminal output fell behind; subscribe again")
                            }
                            _ => Some("Terminal screen stream stopped"),
                        };
                        if let Some(error) = error {
                            payload["error"] = json!(error);
                        }
                        streams.deliver(
                            slot,
                            &owner,
                            SessionFrame::Json(reply("terminal_stream_exit", payload)),
                            true,
                        );
                        break;
                    }
                }
            }
        });
        // The same lock protects registration and delivery. No stream task can
        // publish before its acknowledgement or after replacement is enqueued.
        state.streams.insert(
            slot,
            Registration {
                terminal,
                subscription_id,
                task,
            },
        );
        Ok(())
    }

    async fn replay(&self, slot: u8, owner: &str, replay: ScreenReplay) -> bool {
        let mut frames = Vec::new();
        if self.chunked {
            let mut begin = vec![6, slot];
            begin.extend_from_slice(
                &serde_json::to_vec(&replay.metadata).expect("bounded replay metadata"),
            );
            frames.push(begin);
            for data in replay.data.chunks(16 * 1024) {
                let mut frame = vec![7, slot];
                frame.extend_from_slice(data);
                frames.push(frame);
            }
            frames.push(vec![8, slot]);
        } else {
            let mut frame = vec![5, slot];
            frame.extend_from_slice(&replay.data);
            frames.push(frame);
        }
        for frame in frames {
            let reserved =
                tokio::time::timeout(std::time::Duration::from_secs(2), self.output.reserve())
                    .await;
            let Ok(Ok(permit)) = reserved else {
                self.stopping.send_replace(true);
                return false;
            };
            let state = self.state.lock().unwrap();
            if state.closed
                || !state
                    .streams
                    .get(&slot)
                    .is_some_and(|stream| stream.subscription_id == owner)
            {
                return false;
            }
            // Reservation waits outside the registration lock. Replacement and
            // publication remain atomic; aborting this task releases its permit.
            if !permit.send(SessionFrame::Binary(frame)) {
                self.stopping.send_replace(true);
                return false;
            }
        }
        true
    }

    fn deliver(&self, slot: u8, owner: &str, frame: SessionFrame, finished: bool) -> bool {
        let mut state = self.state.lock().unwrap();
        if state.closed
            || !state
                .streams
                .get(&slot)
                .is_some_and(|stream| stream.subscription_id == owner)
        {
            return false;
        }
        let sent = match frame {
            SessionFrame::Json(message) => self.output.try_send(message),
            SessionFrame::Stream(stream) => self.output.try_send_prepared(stream),
            SessionFrame::Binary(bytes) => self.output.try_send_binary(bytes),
        };
        if sent.is_err() {
            self.stopping.send_replace(true);
        }
        if finished || sent.is_err() {
            state.streams.remove(&slot);
        }
        sent.is_ok() && !finished
    }

    pub fn release(&self, id: &str) -> bool {
        let mut state = self.state.lock().unwrap();
        let slot = state
            .streams
            .iter()
            .find_map(|(slot, entry)| (entry.subscription_id == id).then_some(*slot));
        if let Some(entry) = slot.and_then(|slot| state.streams.remove(&slot)) {
            entry.task.abort();
            true
        } else {
            false
        }
    }

    pub async fn unsubscribe(&self, id: &str) {
        let _serial = self.serial.lock().await;
        let mut state = self.state.lock().unwrap();
        let slot = state
            .streams
            .iter()
            .find_map(|(slot, stream)| (stream.terminal.id == id).then_some(*slot));
        if let Some(old) = slot.and_then(|slot| state.streams.remove(&slot)) {
            old.task.abort();
        }
    }

    fn size_source(&self) -> SizeSource {
        SizeSource::Socket(Arc::downgrade(&self.size_connection))
    }

    pub async fn binary_input(&self, bytes: &[u8]) -> Result<()> {
        let [opcode, slot, payload @ ..] = bytes else {
            return Err(DispatchError::invalid("Invalid terminal frame"));
        };
        // Ignore unknown/stale slots and server-only opcodes, like Node. Slots
        // are scoped to this authenticated connection, never the daemon registry.
        let terminal = {
            let state = self.state.lock().unwrap();
            if state.closed {
                return Ok(());
            }
            state
                .streams
                .get(slot)
                .map(|stream| stream.terminal.clone())
        };
        let Some(terminal) = terminal else {
            return Ok(());
        };
        match *opcode {
            INPUT => terminal.write(payload).await,
            RESIZE => {
                let size: Value = serde_json::from_slice(payload)
                    .map_err(|_| DispatchError::invalid("Invalid terminal resize payload"))?;
                terminal.resize(self.size_source(), &size).await
            }
            _ => Ok(()),
        }
    }

    pub async fn json_input(service: &TerminalService, request: &Value) -> Result<()> {
        let terminal = service.get(text(request, "terminalId")?).await?;
        let message = &request["message"];
        match text(message, "type")? {
            "input" => terminal.write(text(message, "data")?.as_bytes()).await,
            "resize" => {
                // JSON can also claim before the first subscription.
                let lane = tokio::task::try_id().ok_or_else(|| {
                    DispatchError::internal("Terminal resize requires a session lane")
                })?;
                terminal.resize(SizeSource::Json(lane), message).await
            }
            "palette" => Ok(()),
            _ => Err(DispatchError::unsupported(
                "Terminal mouse input is not supported",
            )),
        }
    }

    pub fn shutdown(&self) {
        let mut state = self.state.lock().unwrap();
        state.closed = true;
        for (_, stream) in std::mem::take(&mut state.streams) {
            stream.task.abort();
        }
    }
}

impl Drop for TerminalStreams {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[cfg(test)]
#[path = "terminal_stream_tests.rs"]
mod tests;
