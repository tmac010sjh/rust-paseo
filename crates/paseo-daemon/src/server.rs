//! Bounded ownership of authenticated sessions and concurrent request tasks.
use std::{io, net::SocketAddr, num::NonZeroUsize, sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::{JoinHandle, JoinSet},
    time::timeout,
};

use crate::{
    auth::{LocalCredential, SessionAdmission},
    dispatch::SessionDispatcher,
    lifecycle::metrics::RuntimeMetrics,
    relay_bridge::{
        RelayBridge, RelayConfig, RelayLimits, ResolvedRelayConfig, SecureRelayHandler,
        ingress::{RequestIngress, schedule},
    },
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

/// Identity/configuration loaded only from the caller's explicit daemon home.
pub struct RelaySessionConfig {
    pub relay: ResolvedRelayConfig,
    pub server_id: String,
    pub keypair: paseo_relay::KeyPair,
    pub limits: RelayLimits,
}

impl RelaySessionConfig {
    pub async fn load(home: &paseo_storage::HomeStorage) -> io::Result<Option<Self>> {
        let invalid = || io::Error::other("relay configuration or identity is invalid");
        let document = home.read_config().await.map_err(|_| invalid())?;
        let Some(document) = document else {
            return Ok(None);
        };
        // A present legacy relay object defaults enabled, like Node. A missing
        // relay section remains disabled for safe standalone local startup.
        if !document["daemon"]["relay"].is_object() {
            return Ok(None);
        }
        let mut relay =
            RelayConfig::from_config_json(&serde_json::to_vec(&document).map_err(|_| invalid())?)
                .map_err(|_| invalid())?;
        relay.enabled.get_or_insert(true);
        let relay = relay.resolve().map_err(|_| invalid())?;
        if !relay.enabled {
            return Ok(None);
        }
        let document = home
            .get_or_create_daemon_keypair(|| {
                let pair = paseo_relay::KeyPair::generate();
                let text = pair.to_daemon_json().map_err(|_| {
                    paseo_storage::StorageError::Invalid("daemon keypair generation failed")
                })?;
                serde_json::from_str(&text)
                    .map_err(|_| paseo_storage::StorageError::Invalid("invalid daemon keypair"))
            })
            .await
            .map_err(|_| invalid())?;
        let text = serde_json::to_string(&document).map_err(|_| invalid())?;
        let keypair = paseo_relay::KeyPair::from_daemon_json(&text).map_err(|_| invalid())?;
        Ok(Some(Self {
            relay,
            keypair,
            server_id: home
                .get_or_create_server_id()
                .await
                .map_err(|_| invalid())?,
            limits: RelayLimits::default(),
        }))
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
        Self::bind_with_runtime(
            config,
            dispatcher,
            Arc::new(SessionAdmission::LocalCredential(credential.clone())),
            None,
            Some(credential),
            metrics,
        )
        .await
    }

    pub async fn bind_with_relay(
        config: SessionServerConfig,
        dispatcher: Arc<SessionDispatcher>,
        credential: LocalCredential,
        relay: Option<RelaySessionConfig>,
    ) -> io::Result<Self> {
        Self::bind_with_runtime(
            config,
            dispatcher,
            Arc::new(SessionAdmission::LocalCredential(credential.clone())),
            relay,
            Some(credential),
            None,
        )
        .await
    }

    /// Both ingress paths share this exact policy and its bounded bcrypt budget.
    pub async fn bind_with_admission(
        config: SessionServerConfig,
        dispatcher: Arc<SessionDispatcher>,
        admission: Arc<SessionAdmission>,
        relay: Option<RelaySessionConfig>,
    ) -> io::Result<Self> {
        Self::bind_with_runtime(config, dispatcher, admission, relay, None, None).await
    }

    /// Health always requires the explicit local credential, even when the
    /// shared WebSocket admission policy deliberately allows Node open access.
    pub async fn bind_with_runtime(
        config: SessionServerConfig,
        dispatcher: Arc<SessionDispatcher>,
        admission: Arc<SessionAdmission>,
        relay: Option<RelaySessionConfig>,
        health_credential: Option<LocalCredential>,
        metrics: Option<Arc<RuntimeMetrics>>,
    ) -> io::Result<Self> {
        Self::bind_with_startup(
            config,
            dispatcher,
            admission,
            relay,
            health_credential,
            metrics,
            None,
        )
        .await
    }

    pub(crate) async fn bind_with_startup(
        config: SessionServerConfig,
        dispatcher: Arc<SessionDispatcher>,
        admission: Arc<SessionAdmission>,
        relay: Option<RelaySessionConfig>,
        health_credential: Option<LocalCredential>,
        metrics: Option<Arc<RuntimeMetrics>>,
        startup: Option<oneshot::Receiver<()>>,
    ) -> io::Result<Self> {
        if config.shutdown_timeout.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "shutdown timeout must be positive",
            ));
        }
        if let Some(store) = admission.password_store() {
            dispatcher.bind_password_store(store.clone())?;
        }
        if let Some(metrics) = &metrics {
            dispatcher.set_runtime_metrics(metrics.clone());
        }
        let (ingress, admitted) = RequestIngress::channel(NonZeroUsize::new(256).unwrap());
        let mut transport = LocalServer::bind_with_ingress(
            config.transport.clone(),
            admission.clone(),
            Some(ingress.clone()),
            health_credential,
            metrics.clone(),
        )
        .await?;
        let address = transport.local_addr();
        let (remote_tx, mut remote_sessions) = mpsc::channel(
            relay
                .as_ref()
                .map_or(config.transport.pending_sessions.get(), |r| {
                    r.limits.max_sessions.get()
                }),
        );
        let pairing_runtime =
            relay
                .as_ref()
                .map(|relay| crate::dispatch::pairing_rpc::PairingRuntime {
                    config: crate::pairing::PairingConfig::from_relay(
                        &relay.relay,
                        &dispatcher.startup_config,
                    ),
                    server_id: relay.server_id.clone(),
                    daemon_public_key_b64: paseo_relay::crypto::export_public_key(
                        &relay.keypair.public_key,
                    ),
                });
        let remote_limit = relay.as_ref().map_or(0, |r| r.limits.max_sessions.get());
        let remote_protected = relay
            .as_ref()
            .is_some_and(|r| r.relay.require_protected_security);
        let relay = if let Some(relay) = relay {
            let handler = SecureRelayHandler {
                keypair: Arc::new(relay.keypair),
                admission,
                config: config.transport.clone(),
                max_wire_bytes: relay.limits.max_wire_bytes.get(),
                sessions: remote_tx,
                ingress: ingress.remote(),
            };
            match RelayBridge::start(relay.relay, relay.server_id, relay.limits, handler) {
                Ok(bridge) => bridge,
                Err(_) => {
                    transport.shutdown().await?;
                    return Err(io::Error::other("relay startup failed"));
                }
            }
        } else {
            None
        };
        if dispatcher.pairing_runtime.set(pairing_runtime).is_err() {
            transport.shutdown().await?;
            return Err(io::Error::other(
                "dispatcher already bound to a session server",
            ));
        }
        drop(ingress);
        let (stop, mut stopping) = watch::channel(false);
        let supervisor = tokio::spawn(async move {
            // JoinSet aborts the admission task even if this owner is cancelled.
            let mut scheduler = JoinSet::new();
            scheduler.spawn(schedule(admitted));
            let mut local_sessions = JoinSet::new();
            let mut remote_tasks = JoinSet::new();
            let mut remote_open = relay.is_some();
            // Keep HTTP health available while sessions wait in bounded queues.
            let started = match startup {
                None => true,
                Some(ready) => tokio::select! {
                    biased;
                    _ = stopping.changed() => false,
                    result = ready => result.is_ok(),
                },
            };
            if started {
                loop {
                    tokio::select! {
                        biased;
                        _ = stopping.changed() => break,
                        Some(_) = remote_tasks.join_next(), if !remote_tasks.is_empty() => {},
                        Some(_) = local_sessions.join_next(), if !local_sessions.is_empty() => {},
                        session = remote_sessions.recv(), if remote_open => match session {
                            Some(session) if remote_tasks.len() < remote_limit => {
                                remote_tasks.spawn(serve_session(session,dispatcher.clone(),config.requests_per_session.get(),stopping.clone(),remote_protected,metrics.clone()));
                            }
                            Some(_) => {},
                            None => remote_open = false,
                        },
                        session = transport.accept() => match session {
                            Some(session) if local_sessions.len() < config.transport.max_connections.get() => {
                                local_sessions.spawn(serve_session(session,dispatcher.clone(),config.requests_per_session.get(),stopping.clone(),false,metrics.clone()));
                            }
                            Some(_) => {},
                            None => break,
                        }
                    }
                }
            }
            let relay_result = if let Some(bridge) = relay {
                bridge
                    .stop()
                    .await
                    .map_err(|_| io::Error::other("relay shutdown failed"))
            } else {
                Ok(())
            };
            let result = transport.shutdown().await.and(relay_result);
            let draining = async {
                while remote_tasks.join_next().await.is_some() {}
                while local_sessions.join_next().await.is_some() {}
            };
            if timeout(config.shutdown_timeout, draining).await.is_err() {
                remote_tasks.abort_all();
                local_sessions.abort_all();
                while remote_tasks.join_next().await.is_some() {}
                while local_sessions.join_next().await.is_some() {}
            }
            scheduler.abort_all();
            while scheduler.join_next().await.is_some() {}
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

// Regular and binary requests occupy a slot until the session reaps the
// task. Disconnect detaches outstanding mutations from this queue.
struct SessionSlots<'a> {
    metrics: Option<&'a RuntimeMetrics>,
    occupied: u64,
}

impl SessionSlots<'_> {
    fn acquire(&mut self) {
        self.occupied += 1;
        if let Some(metrics) = self.metrics {
            metrics.add_queue_depth(1);
        }
    }

    fn release(&mut self) {
        self.occupied -= 1;
        if let Some(metrics) = self.metrics {
            metrics.remove_queue_depth(1);
        }
    }
}

impl Drop for SessionSlots<'_> {
    fn drop(&mut self) {
        if self.occupied != 0
            && let Some(metrics) = self.metrics
        {
            metrics.remove_queue_depth(self.occupied);
        }
    }
}

// Ordered workers dequeue independently of the session's select loop.
// Tie the count to each waiting message, including a rejected or discarded one.
struct OrderedRequest {
    message: serde_json::Value,
    _queued: Option<crate::lifecycle::metrics::ActivityGuard>,
}

impl OrderedRequest {
    fn new(message: serde_json::Value, metrics: Option<&Arc<RuntimeMetrics>>) -> Self {
        Self {
            message,
            _queued: metrics.map(RuntimeMetrics::queued_request),
        }
    }
}

async fn serve_session(
    mut session: LocalSession,
    dispatcher: Arc<SessionDispatcher>,
    request_limit: usize,
    mut stopping: watch::Receiver<bool>,
    relay_protected_security: bool,
    metrics: Option<Arc<RuntimeMetrics>>,
) {
    let _session = metrics.as_ref().map(|metrics| metrics.session());
    let register = || {
        dispatcher.connected_clients.register_session(
            &session.hello,
            session.peer.clone(),
            session.revocation.clone(),
        )
    };
    let registration = match &session.password_store {
        Some(store) => store.admit_current(
            session.hello.auth_version,
            session.hello.auth_method == "local_credential",
            register,
        ),
        None => Some(register()),
    };
    let Some(registration) = registration else {
        let reason = if session.hello.auth_method == "unprotected" {
            "Password required"
        } else {
            "Incorrect password"
        };
        session.revocation.send_replace(Some(reason));
        return;
    };
    let mut revoked = session.revocation.subscribe();
    let mut password_status = session
        .password_store
        .as_ref()
        .map(|store| store.status_changes());
    if revoked.borrow().is_some() {
        return;
    }
    if session
        .outbound
        .try_send(session_info(
            &dispatcher,
            relay_protected_security,
            session.hello.auth_method,
        ))
        .is_err()
    {
        return;
    }
    let owned = crate::dispatch::OWNED_SUBSCRIPTIONS && session.hello.owned_subscriptions;
    let context = crate::session_context::SessionContext::with_ownership(
        session.outbound.clone(),
        session.hello.terminal_chunked_replay,
        owned,
    );
    let _ = context
        .timeline_rewind_operations
        .set(session.hello.timeline_rewind_operations);
    let _ = context
        .timeline_provider_switches
        .set(session.hello.timeline_provider_switches);
    let _ = context
        .workspace_waiting_status
        .set(session.hello.workspace_waiting_status);
    let _ = context
        .projected_subagent_timeline
        .set(session.hello.projected_subagent_timeline);
    let _ = context
        .provider_subagents
        .set(session.hello.provider_subagents);
    let _ = context
        .timeline_notifications
        .set(session.hello.timeline_notifications);
    let _ = context.client_id.set(registration.id.clone());
    let _ = context.auth_method.set(session.hello.auth_method);
    let _ = context.project_folders.set(project_folders_allowed(
        relay_protected_security,
        session.hello.auth_method,
    ));
    let _ = context.revoked.set(revoked.clone());
    // Match the SDK's ConnectionSubscriptions.restore(): the client's default
    // hello is modern even when it falls back to a broadcast-era server profile.
    dispatcher.attach_checkout(&context, !owned);
    if dispatcher.scripts.enabled()
        && crate::workspace_scripts::authenticated(context.auth_method.get().copied())
    {
        context.checkout_events.start_scripts(
            dispatcher.scripts.subscribe(),
            context.outbound.clone(),
            context.stopping.clone(),
        );
    }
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
        metrics.clone(),
    ));
    ordered_requests.spawn(serve_ordered_requests(
        diff_receiver,
        dispatcher.clone(),
        context.clone(),
        Duration::from_secs(30),
        metrics.clone(),
    ));
    ordered_requests.spawn(serve_ordered_requests(
        events_receiver,
        dispatcher.clone(),
        context.clone(),
        Duration::from_secs(2),
        metrics.clone(),
    ));
    // One in-flight binary operation preserves Input/Resize order for this
    // connection. Its backpressure never blocks JSON RPC or socket heartbeats.
    let mut binary_requests = JoinSet::new();
    let mut slots = SessionSlots {
        metrics: metrics.as_deref(),
        occupied: 0,
    };
    loop {
        if revoked.borrow().is_some() {
            break;
        }
        tokio::select! {
            biased;
            _ = revoked.changed() => break,
            _ = password_status_changed(&mut password_status) => {
                if context.checkout_events.emit_server_info(
                    &context.outbound,
                    session_info(&dispatcher, relay_protected_security, session.hello.auth_method),
                ).is_err() { break; }
            }
            _ = stopping.changed() => break,
            _ = stream_stopping.changed() => break,
            _ = session.outbound.closed() => break,
            _ = session.outbound.wait_overloaded() => break,
            Some(_) = ordered_requests.join_next() => break,
            Some(result) = binary_requests.join_next(), if !binary_requests.is_empty() => {
                slots.release();
                if !matches!(result, Ok(Ok(Ok(())))) { break; }
            }
            frame = session.binary_inbound.recv(), if binary_requests.is_empty() => match frame {
                Some(frame) => {
                    let streams = context.terminals.clone();
                    slots.acquire();
                    binary_requests.spawn(async move {
                        timeout(Duration::from_secs(2), streams.binary_input(&frame)).await
                    });
                }
                None => break,
            },
            Some(response) = requests.join_next(), if !requests.is_empty() => {
                slots.release();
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
                        if terminal_input.try_send(OrderedRequest::new(request, metrics.as_ref())).is_err() { break; }
                    } else if matches!(request["type"].as_str(), Some("subscribe_checkout_diff_request" | "unsubscribe_checkout_diff_request")) {
                        if diff_input.try_send(OrderedRequest::new(request, metrics.as_ref())).is_err() { break; }
                    } else if matches!(request["type"].as_str(), Some("fs.file.subscribe.request" | "fs.file.unsubscribe.request" | "session.events.set_subscription.request" | "subscription.release.request" | "daemon.clients.list.request"))
                        || (!owned && crate::dispatch::is_directory_subscription(&request))
                    {
                        // Legacy clients can replace or release a known directory
                        // ID before its snapshot arrives. Use the release lane so
                        // a late bootstrap cannot resurrect the old subscription.
                        if events_input.try_send(OrderedRequest::new(request, metrics.as_ref())).is_err() { break; }
                    } else {
                        let dispatcher = dispatcher.clone();
                        let context = context.clone();
                        let metrics = metrics.clone();
                        slots.acquire();
                        requests.spawn(async move {
                            let started = std::time::Instant::now();
                            let response = dispatcher.dispatch_session(request, &context).await;
                            if let Some(metrics) = metrics {
                                metrics.observe_request(started.elapsed());
                            }
                            response
                        });
                    }
                }
                None => break,
            }
        }
    }
    // Disconnect does not cancel an accepted multi-step mutation. The owning
    // server gives all session tasks a bounded grace period during shutdown.
    drop(slots);
    context.shutdown();
    drop(terminal_input);
    drop(diff_input);
    drop(events_input);
    ordered_requests.abort_all();
    binary_requests.abort_all();
    while ordered_requests.join_next().await.is_some() {}
    while binary_requests.join_next().await.is_some() {}
    drop(session);
    drop(registration);
    while requests.join_next().await.is_some() {}
}

// This flag is supplied by the server only for admitted, protected relay
// connections. It is never derived from client hello capabilities.
fn project_folders_allowed(protected_relay: bool, method: &str) -> bool {
    protected_relay || crate::workspace_scripts::authenticated(Some(method))
}

fn session_info(
    dispatcher: &SessionDispatcher,
    protected: bool,
    auth_method: &str,
) -> serde_json::Value {
    let mut message = dispatcher.initial_state_with_relay(protected);
    message["payload"]["features"]["sendAckTimeout"] = serde_json::json!(true);
    if project_folders_allowed(protected, auth_method) {
        message["payload"]["features"]["projectCreateDirectory"] = serde_json::json!(true);
    }
    if dispatcher.scripts.enabled() && crate::workspace_scripts::authenticated(Some(auth_method)) {
        message["payload"]["features"]["workspaceScriptTunnels"] = serde_json::json!(true);
        message["payload"]["permissions"]
            .as_array_mut()
            .expect("owner permissions")
            .push(serde_json::json!("tunnel.manage"));
    }
    message["payload"]["localCredentialAuth"] =
        serde_json::json!(auth_method == "local_credential");
    message
}

async fn password_status_changed(changes: &mut Option<watch::Receiver<u64>>) {
    if let Some(changes) = changes
        && changes.changed().await.is_ok()
    {
        return;
    }
    std::future::pending().await
}

async fn serve_ordered_requests(
    mut inbound: mpsc::Receiver<OrderedRequest>,
    dispatcher: Arc<SessionDispatcher>,
    context: Arc<crate::session_context::SessionContext>,
    deadline: Duration,
    metrics: Option<Arc<RuntimeMetrics>>,
) {
    while let Some(OrderedRequest {
        message: request,
        _queued,
    }) = inbound.recv().await
    {
        drop(_queued);
        let started = std::time::Instant::now();
        let result = timeout(deadline, dispatcher.dispatch_session(request, &context)).await;
        if let Some(metrics) = &metrics {
            metrics.observe_request(started.elapsed());
        }
        match result {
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

#[cfg(test)]
#[path = "server_teardown_tests.rs"]
mod server_teardown_tests;
