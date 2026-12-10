//! Bounded ownership of authenticated sessions and concurrent request tasks.
use std::{io, net::SocketAddr, num::NonZeroUsize, sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, watch},
    task::{JoinHandle, JoinSet},
    time::timeout,
};

use crate::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    lifecycle::metrics::RuntimeMetrics,
    transport::{LocalServer, LocalSession, LocalTransportConfig},
};

#[derive(Clone, Debug)]
pub struct SessionServerConfig {
    pub transport: LocalTransportConfig,
    pub requests_per_session: NonZeroUsize,
    /// Allows accepted disk transactions to finish after the socket disconnects.
    pub shutdown_timeout: Duration,
}

impl Default for SessionServerConfig {
    fn default() -> Self {
        let mut transport = LocalTransportConfig::default();
        // Every admitted connection can finish hello during a burst, before
        // the session supervisor is scheduled again. The budget stays bounded.
        transport.pending_sessions = transport.max_connections;
        Self {
            transport,
            requests_per_session: NonZeroUsize::new(16).unwrap(),
            shutdown_timeout: Duration::from_secs(10),
        }
    }
}

pub struct SessionServer {
    address: SocketAddr,
    stop: watch::Sender<bool>,
    supervisor: Option<JoinHandle<io::Result<()>>>,
}

impl SessionServer {
    /// Lifecycle/CLI layers supply the explicit home through the dispatcher and
    /// the credential without exposing it to session handlers or logs.
    pub async fn bind(
        config: SessionServerConfig,
        dispatcher: Arc<SessionDispatcher>,
        credential: LocalCredential,
    ) -> io::Result<Self> {
        Self::bind_with_metrics(config, dispatcher, credential, None).await
    }

    pub async fn bind_with_metrics(
        config: SessionServerConfig,
        dispatcher: Arc<SessionDispatcher>,
        credential: LocalCredential,
        metrics: Option<Arc<RuntimeMetrics>>,
    ) -> io::Result<Self> {
        if config.shutdown_timeout.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "shutdown timeout must be positive",
            ));
        }
        let mut transport =
            LocalServer::bind_with_metrics(config.transport.clone(), credential, metrics.clone())
                .await?;
        let address = transport.local_addr();
        let (stop, mut stopping) = watch::channel(false);
        let supervisor = tokio::spawn(async move {
            let mut sessions = JoinSet::new();
            loop {
                tokio::select! {
                    biased;
                    _ = stopping.changed() => break,
                    Some(_) = sessions.join_next(), if !sessions.is_empty() => {},
                    session = transport.accept() => match session {
                        Some(session) if sessions.len() < config.transport.max_connections.get() => {
                            let session_metrics = metrics.clone();
                            sessions.spawn(serve_session(session,dispatcher.clone(),config.requests_per_session.get(),stopping.clone(),session_metrics));
                        }
                        Some(_) => {},
                        None => break,
                    }
                }
            }
            let result = transport.shutdown().await;
            let draining = async { while sessions.join_next().await.is_some() {} };
            if timeout(config.shutdown_timeout, draining).await.is_err() {
                sessions.abort_all();
                while sessions.join_next().await.is_some() {}
            }
            dispatcher.shutdown().await;
            result
        });
        Ok(Self {
            address,
            stop,
            supervisor: Some(supervisor),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }

    /// Wait for an unexpected supervisor exit as well as explicit shutdown.
    /// Cancellation leaves the join handle owned by this server for cleanup.
    pub async fn wait(&mut self) -> io::Result<()> {
        if let Some(supervisor) = self.supervisor.as_mut() {
            let result = supervisor.await;
            self.supervisor.take();
            result.map_err(|_| io::Error::other("session supervisor failed"))??;
        }
        Ok(())
    }

    /// Stop listener admission immediately; `shutdown` also joins all cleanup.
    pub fn request_shutdown(&self) {
        self.stop.send_replace(true);
    }

    pub async fn shutdown(mut self) -> io::Result<()> {
        self.request_shutdown();
        self.wait().await
    }
}

impl Drop for SessionServer {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
    }
}

async fn serve_session(
    mut session: LocalSession,
    dispatcher: Arc<SessionDispatcher>,
    request_limit: usize,
    mut stopping: watch::Receiver<bool>,
    metrics: Option<Arc<RuntimeMetrics>>,
) {
    let _session = metrics.as_ref().map(|metrics| metrics.session());
    if session
        .outbound
        .try_send(dispatcher.initial_state())
        .is_err()
    {
        return;
    }
    let context = crate::session_context::SessionContext::new(
        session.outbound.clone(),
        session.hello.terminal_chunked_replay,
    );
    // Match the SDK's ConnectionSubscriptions.restore(): the client's default
    // hello is modern even when it falls back to a broadcast-era server profile.
    let owned = crate::dispatch::OWNED_SUBSCRIPTIONS && session.hello.owned_subscriptions;
    dispatcher.attach_checkout(&context, !owned);
    let mut stream_stopping = context.stopping.subscribe();
    let mut requests = JoinSet::new();
    // Subscription controls share each domain's socket order. Separate bounded
    // lanes keep a slow Git bootstrap from delaying terminal input or normal RPC.
    let (terminal_input, terminal_receiver) = mpsc::channel(request_limit);
    // Legacy one-shot reads send all subscribe frames before their asynchronous
    // releases. Keep bounded headroom for both halves of a 24-read SDK burst.
    let (diff_input, diff_receiver) = mpsc::channel(request_limit.saturating_mul(4));
    let (events_input, events_receiver) = mpsc::channel(request_limit.saturating_mul(4));
    let mut ordered_requests = JoinSet::new();
    ordered_requests.spawn(serve_ordered_requests(
        terminal_receiver,
        dispatcher.clone(),
        context.clone(),
        Duration::from_secs(2),
    ));
    ordered_requests.spawn(serve_ordered_requests(
        diff_receiver,
        dispatcher.clone(),
        context.clone(),
        Duration::from_secs(30),
    ));
    ordered_requests.spawn(serve_ordered_requests(
        events_receiver,
        dispatcher.clone(),
        context.clone(),
        Duration::from_secs(2),
    ));
    // One in-flight binary operation preserves Input/Resize order for this
    // connection. Its backpressure never blocks JSON RPC or socket heartbeats.
    let mut binary_requests = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = stopping.changed() => break,
            _ = stream_stopping.changed() => break,
            _ = session.outbound.closed() => break,
            Some(_) = ordered_requests.join_next() => break,
            Some(result) = binary_requests.join_next(), if !binary_requests.is_empty() => {
                if !matches!(result, Ok(Ok(Ok(())))) { break; }
            }
            frame = session.binary_inbound.recv(), if binary_requests.is_empty() => match frame {
                Some(frame) => {
                    let streams = context.terminals.clone();
                    binary_requests.spawn(async move {
                        timeout(Duration::from_secs(2), streams.binary_input(&frame)).await
                    });
                }
                None => break,
            },
            Some(response) = requests.join_next(), if !requests.is_empty() => {
                match response {
                    Ok(Some(response)) => {
                        if session.outbound.try_send(response).is_err() { break; }
                    },
                    Ok(None) => {},
                    // Fail closed on a slow reader or task failure, leaving other sessions healthy.
                    _ => break,
                }
            }
            request = session.inbound.recv(), if requests.len() < request_limit => match request {
                Some(request) => {
                    if matches!(request["type"].as_str(), Some("subscribe_terminal_request" | "unsubscribe_terminal_request" | "subscribe_terminals_request" | "unsubscribe_terminals_request" | "terminal_input")) {
                        if terminal_input.try_send(request).is_err() { break; }
                    } else if matches!(request["type"].as_str(), Some("subscribe_checkout_diff_request" | "unsubscribe_checkout_diff_request")) {
                        if diff_input.try_send(request).is_err() { break; }
                    } else if matches!(request["type"].as_str(), Some("session.events.set_subscription.request" | "subscription.release.request")) {
                        if events_input.try_send(request).is_err() { break; }
                    } else {
                        let dispatcher = dispatcher.clone();
                        let context = context.clone();
                        requests.spawn(async move { dispatcher.dispatch_session(request, &context).await });
                    }
                }
                None => break,
            }
        }
    }
    // Disconnect does not cancel an accepted multi-step mutation. The owning
    // server gives all session tasks a bounded grace period during shutdown.
    context.shutdown();
    drop(terminal_input);
    drop(diff_input);
    drop(events_input);
    ordered_requests.abort_all();
    binary_requests.abort_all();
    while ordered_requests.join_next().await.is_some() {}
    while binary_requests.join_next().await.is_some() {}
    drop(session);
    while requests.join_next().await.is_some() {}
}

async fn serve_ordered_requests(
    mut inbound: mpsc::Receiver<serde_json::Value>,
    dispatcher: Arc<SessionDispatcher>,
    context: Arc<crate::session_context::SessionContext>,
    deadline: Duration,
) {
    while let Some(request) = inbound.recv().await {
        match timeout(deadline, dispatcher.dispatch_session(request, &context)).await {
            Ok(Some(response)) => {
                if context.outbound.try_send(response).is_err() {
                    context.stopping.send_replace(true);
                    return;
                }
            }
            Ok(None) => {}
            Err(_) => {
                context.stopping.send_replace(true);
                return;
            }
        }
    }
}
