use crate::{
    Config, Directory, Error, Event, Gap, Result,
    directory::Watch,
    transport::{self, Session, Socket},
    wire::{self, Request},
};
use futures_util::SinkExt;
use serde_json::Value;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::{
    sync::{Notify, broadcast, mpsc, oneshot, watch},
    time::{Instant, sleep, timeout, timeout_at},
};
use tokio_tungstenite::tungstenite::Message;

/// A clone shares one connection. Dropping the last client signals shutdown.
#[derive(Clone)]
pub struct Client {
    link: watch::Receiver<Option<Link>>,
    events: broadcast::WeakSender<Event>,
    shutdown: watch::Sender<bool>,
}

/// Does not keep the client or socket alive.
pub struct Events {
    initial: std::vec::IntoIter<Event>,
    live: Option<broadcast::Receiver<Event>>,
}

impl Events {
    /// Cancellation-safe. Drains buffered messages before returning `None`.
    pub async fn recv(&mut self) -> Option<Event> {
        if let Some(event) = self.initial.next() {
            return Some(event);
        }
        match self.live.as_mut()?.recv().await {
            Ok(event) => Some(event),
            Err(broadcast::error::RecvError::Lagged(n)) => Some(Event::Gap(Gap::Lagged(n))),
            Err(broadcast::error::RecvError::Closed) => None,
        }
    }
}

// A new channel, not merely a new socket, for every connection. Even a sender
// racing a disconnect can never submit an old write to the next connection.
#[derive(Clone)]
struct Link {
    calls: mpsc::Sender<Call>,
    cancelled: Arc<Notify>,
    info: Arc<Value>,
}

struct Call {
    request: Request,
    deadline: Instant,
    response: oneshot::Sender<Result<Value>>,
}

struct Waiting {
    response: oneshot::Receiver<Result<Value>>,
    cancelled: Arc<Notify>,
}

impl Drop for Waiting {
    fn drop(&mut self) {
        // Wake an otherwise idle reader when a future is aborted or expires.
        if !self.response.is_terminated() {
            self.response.close();
            self.cancelled.notify_one();
        }
    }
}

impl Client {
    pub async fn connect(config: Config) -> Result<Self> {
        Ok(Self::start(config, None).await?.0)
    }

    /// Includes the first directory response in `Events`. The managed watch is
    /// connection-scoped and only this read subscription is ever reissued.
    pub async fn connect_watching(config: Config, directory: Directory) -> Result<(Self, Events)> {
        Self::start(config, Some(Watch::new(directory))).await
    }

    async fn start(config: Config, mut directory: Option<Watch>) -> Result<(Self, Events)> {
        let mut session = transport::dial(&config, directory.as_mut(), None).await?;
        let (events, rx) = broadcast::channel(config.event_capacity);
        // Handshake data predates every subscribe() call. Keep it off the live
        // ring: a full pre-ACK buffer must not evict the initial snapshot.
        let first = Events {
            initial: std::mem::take(&mut session.initial).into_iter(),
            live: Some(rx),
        };
        let (shutdown, mut stop) = watch::channel(false);
        let (state, link) = watch::channel(None);
        let client = Client {
            link,
            shutdown,
            events: events.downgrade(),
        };
        let mut driver = Driver {
            config,
            directory,
            events,
            state,
        };
        let calls = driver.publish(session.info.clone());
        tokio::spawn(async move {
            driver.run(session, calls, &mut stop).await;
            drop(driver);
            drop(stop);
        });
        Ok((client, first))
    }

    /// Subscribe from now on; use `connect_watching` for the initial snapshot.
    pub fn subscribe(&self) -> Events {
        Events {
            initial: Default::default(),
            live: self.events.upgrade().map(|events| events.subscribe()),
        }
    }

    fn link(&self) -> Result<Link> {
        if self.shutdown.is_closed() || *self.shutdown.borrow() {
            return Err(Error::Closed);
        }
        self.link.borrow().clone().ok_or(Error::Disconnected)
    }

    pub fn server_info(&self) -> Result<Arc<Value>> {
        Ok(self.link()?.info)
    }

    /// Submit a v0.21.0 session request without its envelope or requestId.
    /// The response is the corresponding payload. A timeout or dropped future
    /// cancels the local wait, not an operation already sent to the daemon.
    pub async fn rpc(&self, request: Value, limit: Duration) -> Result<Value> {
        let deadline = Instant::now().checked_add(limit).ok_or(Error::Config)?;
        let link = self.link()?;
        let request = Request::new(request)?;
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        let (response, rx) = oneshot::channel();
        let mut waiting = Waiting {
            response: rx,
            cancelled: link.cancelled,
        };
        link.calls
            .try_send(Call {
                request,
                deadline,
                response,
            })
            .map_err(|e| match e {
                mpsc::error::TrySendError::Full(_) => Error::Busy,
                mpsc::error::TrySendError::Closed(_) => Error::Disconnected,
            })?;
        timeout_at(deadline, &mut waiting.response)
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|_| {
                if *self.shutdown.borrow() {
                    Error::Closed
                } else {
                    Error::Disconnected
                }
            })?
    }

    /// Idempotent across clones. Waits for the connection task to release its resources.
    pub async fn close(&self) {
        self.shutdown.send_replace(true);
        self.shutdown.closed().await;
    }
}

struct Driver {
    config: Config,
    directory: Option<Watch>,
    events: broadcast::Sender<Event>,
    state: watch::Sender<Option<Link>>,
}

struct Pending {
    expected: String,
    response: oneshot::Sender<Result<Value>>,
}

type Calls = (mpsc::Receiver<Call>, Arc<Notify>);

impl Driver {
    fn publish(&self, info: Arc<Value>) -> Calls {
        let (calls, rx) = mpsc::channel(self.config.max_in_flight);
        let cancelled = Arc::new(Notify::new());
        self.state.send_replace(Some(Link {
            calls,
            info,
            cancelled: cancelled.clone(),
        }));
        (rx, cancelled)
    }

    async fn run(
        &mut self,
        mut session: Session,
        mut calls: Calls,
        stop: &mut watch::Receiver<bool>,
    ) {
        loop {
            for event in session.initial {
                let _ = self.events.send(event);
            }
            let reason = tokio::select! {
                biased;
                _ = stop.changed() => Error::Closed,
                e = self.serve(&mut session.socket,calls) => e,
            };
            self.state.send_replace(None);
            if reason == Error::Closed {
                let _ = timeout(Duration::from_millis(250), session.socket.close(None)).await;
                return;
            }
            drop(session.socket);
            if reason != Error::Disconnected {
                let _ = self.events.send(Event::Stopped(reason));
                return;
            }
            let _ = self.events.send(Event::Disconnected);
            let previous = session.info["serverId"].as_str();
            let mut delay = Duration::from_millis(100);
            session = loop {
                let result = tokio::select! {
                    biased;
                    _ = stop.changed() => return,
                    result = async {
                        sleep(delay).await;
                        transport::dial(&self.config,self.directory.as_mut(),previous).await
                    } => result,
                };
                match result {
                    Ok(session) => break session,
                    Err(Error::Disconnected | Error::Timeout) => {
                        delay = (delay * 2).min(Duration::from_secs(5))
                    }
                    Err(error) => {
                        if self.directory.is_some() {
                            let _ = self.events.send(Event::Gap(Gap::RecoveryFailed));
                        }
                        let _ = self.events.send(Event::Stopped(error));
                        return;
                    }
                }
            };
            calls = self.publish(session.info.clone());
            let _ = self.events.send(Event::Reconnected);
        }
    }

    async fn serve(&mut self, socket: &mut Socket, (mut calls, cancelled): Calls) -> Error {
        let mut pending = HashMap::<String, Pending>::new();
        loop {
            tokio::select! {
                _ = cancelled.notified() => pending.retain(|_, p| !p.response.is_closed()),
                Some(call) = calls.recv() => {
                    if let Err(error) = self.submit(socket, &mut pending, call).await {
                        return error;
                    }
                }
                result = transport::receive(socket) => match result {
                    Ok(message) => self.dispatch(&mut pending, message),
                    Err(error) => return error,
                },
            }
        }
    }

    async fn submit(
        &self,
        socket: &mut Socket,
        pending: &mut HashMap<String, Pending>,
        call: Call,
    ) -> Result<()> {
        if call.response.is_closed() {
            return Ok(());
        }
        if Instant::now() >= call.deadline {
            let _ = call.response.send(Err(Error::Timeout));
            return Ok(());
        }
        if pending.len() >= self.config.max_in_flight {
            // The cancellation notification may still be queued behind this call.
            pending.retain(|_, p| !p.response.is_closed());
            if pending.len() >= self.config.max_in_flight {
                let _ = call.response.send(Err(Error::Busy));
                return Ok(());
            }
        }
        let Request {
            id,
            expected,
            frame,
        } = call.request;
        let by = call.deadline.min(Instant::now() + Duration::from_secs(5));
        // A partially flushed frame cannot be safely retried or skipped.
        timeout_at(by, socket.send(Message::text(frame)))
            .await
            .map_err(|_| Error::Disconnected)?
            .map_err(|_| Error::Disconnected)?;
        pending.insert(
            id,
            Pending {
                expected,
                response: call.response,
            },
        );
        Ok(())
    }

    fn dispatch(&mut self, pending: &mut HashMap<String, Pending>, message: Value) {
        if wire::is_reply(&message) {
            if let Some(id) = message["payload"]["requestId"].as_str()
                && let Some(p) = pending.remove(id)
            {
                let _ = p.response.send(wire::reply(message, &p.expected));
            }
            // Includes duplicates and replies to expired / cancelled calls.
            return;
        }
        if let Some(watch) = &mut self.directory {
            watch.route(message, |event| {
                let _ = self.events.send(event);
            });
        } else {
            let _ = self.events.send(Event::Message(message.into()));
        }
    }
}

#[cfg(test)]
mod pending_tests;
