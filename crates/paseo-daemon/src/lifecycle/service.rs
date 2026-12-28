//! Explicit-home foreground ownership. CLI commands can reuse this entry point.

use std::{
    io,
    io::Write,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use crate::{
    auth::{LocalCredential, SessionAdmission},
    dispatch::SessionDispatcher,
    mcp_gateway::McpTcpServer,
    provider_runs::ProviderLaunchConfig,
    server::{RelaySessionConfig, SessionServer, SessionServerConfig},
};

use super::{
    creation_cleanup::{CreationCleanup, CreationCleanupConfig},
    log::{LifecycleEvent, LogLevel},
    log_worker::{LogHandle, LogWorker, LogWorkerConfig},
    metrics::{Phase, RuntimeMetrics},
    pid::{PidLock, PidLockInfo},
    shutdown::ShutdownCoordinator,
};

pub struct ForegroundConfig {
    pub home: PathBuf,
    pub listen: SocketAddr,
    pub mcp_listen: Option<SocketAddr>,
    pub unix_socket: Option<PathBuf>,
    pub providers: ProviderLaunchConfig,
    pub creations: CreationCleanupConfig,
}

/// Acquire exclusive ownership before touching storage, credentials or listeners.
/// Signals must already be registered by the caller. All admitted cleanup is
/// awaited before the PID guard is released; cancelling cleanup on a deadline
/// would otherwise allow a replacement daemon to race outstanding disk work.
pub async fn run_foreground(
    config: ForegroundConfig,
    shutdown: ShutdownCoordinator,
) -> io::Result<()> {
    run_foreground_with_ready(config, shutdown, |instance| {
        writeln!(
            io::stdout().lock(),
            "{}",
            serde_json::json!({"event":"listening","address":instance.listen})
        )
    })
    .await
}

/// CLI and standalone daemon publish readiness only after the same startup path.
pub async fn run_foreground_with_ready(
    config: ForegroundConfig,
    shutdown: ShutdownCoordinator,
    ready: impl FnOnce(&PidLockInfo) -> io::Result<()> + Send + 'static,
) -> io::Result<()> {
    if !config.home.is_absolute()
        || !config.listen.ip().is_loopback()
        || config
            .mcp_listen
            .is_some_and(|address| !address.ip().is_loopback())
        || config
            .unix_socket
            .as_ref()
            .is_some_and(|path| !path.is_absolute())
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid daemon home or listener",
        ));
    }
    let home = config.home.clone();
    let pid = Arc::new(Mutex::new(
        blocking(move || PidLock::acquire(&home, None)).await?,
    ));
    let metrics = Arc::new(RuntimeMetrics::default());
    let hostname = pid
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .info()
        .hostname
        .clone();
    let logs = match LogWorker::start(
        &config.home,
        hostname,
        LogWorkerConfig::default(),
        metrics.clone(),
    )
    .await
    {
        Ok(logs) => logs,
        Err(error) => {
            release_pid(pid).await?;
            return Err(error);
        }
    };
    let log = logs.handle();
    event(&log, LogLevel::Info, LifecycleEvent::Started);
    metrics.advance(Phase::Recovering);
    let result = serve(config, &shutdown, &metrics, &log, &pid, ready).await;
    metrics.advance(Phase::Draining);
    if let Err(failure) = &result {
        let _ = log.try_log_shutdown_failure(
            chrono::Utc::now().timestamp_millis().max(0) as u64,
            failure.stage,
            failure.error.raw_os_error(),
        );
    } else {
        event(&log, LogLevel::Info, LifecycleEvent::Stopped);
    }
    // Do not let either a sync error or a server error skip the remaining cleanup.
    let log_result = logs.shutdown().await;
    let pid_result = release_pid(pid).await;
    metrics.advance(Phase::Stopped);
    result
        .map_err(|failure| failure.error)
        .and(log_result.map(|_| ()))
        .and(pid_result)
}

struct ServeFailure {
    stage: &'static str,
    error: io::Error,
}

impl ServeFailure {
    fn new(stage: &'static str, error: io::Error) -> Self {
        Self { stage, error }
    }
}

async fn serve(
    config: ForegroundConfig,
    shutdown: &ShutdownCoordinator,
    metrics: &Arc<RuntimeMetrics>,
    log: &LogHandle,
    pid: &Arc<Mutex<PidLock>>,
    ready: impl FnOnce(&PidLockInfo) -> io::Result<()> + Send + 'static,
) -> Result<(), ServeFailure> {
    let mut stopping = shutdown.subscribe();
    if stopping.borrow().is_some() {
        event(log, LogLevel::Info, LifecycleEvent::ShutdownRequested);
        return Ok(());
    }
    event(log, LogLevel::Info, LifecycleEvent::Recovering);
    let dispatcher =
        match SessionDispatcher::open_managed_with_log(&config.home, config.providers, log.clone())
            .await
        {
            Ok((dispatcher, recovered)) => {
                metrics.add_recovered(recovered);
                dispatcher
            }
            Err(_) => {
                event(log, LogLevel::Error, LifecycleEvent::StartupFailed);
                return Err(ServeFailure::new(
                    "dispatcher_initialize",
                    io::Error::other("dispatcher initialization failed"),
                ));
            }
        };
    dispatcher.set_provider_log(log.clone());
    dispatcher.bind_control_log(log.clone());
    event(log, LogLevel::Info, LifecycleEvent::RecoveryComplete);
    let mut server_config = SessionServerConfig::default();
    server_config.transport.listen = config.listen;
    server_config.transport.unix_socket = config.unix_socket.clone();
    let (mut server, start_sessions) =
        match bind_server(server_config, dispatcher.clone(), metrics.clone()).await {
            Ok(server) => server,
            Err(error) => {
                event(log, LogLevel::Error, LifecycleEvent::StartupFailed);
                dispatcher.shutdown().await;
                return Err(ServeFailure::new("local_server_bind", error));
            }
        };
    let mut mcp_server = if let Some(address) = config.mcp_listen {
        let credential = match LocalCredential::load(dispatcher.storage().home.path()).await {
            Ok(credential) => credential,
            Err(_) => {
                let _ = server.shutdown().await;
                dispatcher.shutdown().await;
                return Err(ServeFailure::new(
                    "mcp_credential_load",
                    io::Error::other("MCP credential load failed"),
                ));
            }
        };
        match McpTcpServer::bind(address, dispatcher.clone(), credential).await {
            Ok(server) => Some(server),
            Err(error) => {
                let _ = server.shutdown().await;
                dispatcher.shutdown().await;
                return Err(ServeFailure::new("mcp_listener_bind", error));
            }
        }
    } else {
        None
    };
    let cleanup = match CreationCleanup::start(
        dispatcher.storage().creations.clone(),
        config.creations,
        metrics.clone(),
        log.clone(),
    ) {
        Ok(cleanup) => cleanup,
        Err(error) => {
            event(log, LogLevel::Error, LifecycleEvent::StartupFailed);
            // Keep PID ownership until both listener supervisors have joined.
            let _ = server.shutdown().await;
            if let Some(mcp_server) = mcp_server {
                let _ = mcp_server.shutdown().await;
            }
            return Err(ServeFailure::new("creation_cleanup_start", error));
        }
    };
    let address = server.local_addr();
    let result = if stopping.borrow().is_some() {
        Ok(())
    } else {
        match dispatcher.storage().home.get_or_create_server_id().await {
            Ok(server_id) => {
                let pid = pid.clone();
                blocking(move || {
                    pid.lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .publish_ready_with_unix_socket(address, server_id, config.unix_socket)
                })
                .await
                .map_err(|error| ServeFailure::new("server_identity_publish", error))
            }
            Err(_) => Err(ServeFailure::new(
                "server_identity",
                io::Error::other("server identity read failed"),
            )),
        }
    };
    let result = if result.is_ok() && stopping.borrow().is_none() {
        metrics.advance(Phase::Ready);
        // A background start treats the first server_info as a readiness signal.
        let _ = start_sessions.send(());
        let instance = pid.lock().unwrap_or_else(|e| e.into_inner()).info().clone();
        let ready = blocking(move || ready(&instance))
            .await
            .map_err(|error| ServeFailure::new("readiness_publish", error));
        // First-request-wins also handles a signal received during startup.
        if ready.is_ok() && stopping.borrow_and_update().is_none() {
            tokio::select! {
                // A listener that already died is the true cause; shutdown cannot
                // be blamed for it, and it must not stay undetected until a later
                // stop request turns it into a misleading `shutdown_failed`.
                biased;
                stopped = server.wait() => match stopped {
                    Ok(()) => Err(ServeFailure::new(
                        "session_server_exit",
                        io::Error::other("session server stopped unexpectedly"),
                    )),
                    Err(error) => Err(ServeFailure::new("session_server_exit", error)),
                },
                mcp_stopped = async {
                    match mcp_server.as_mut() {
                        Some(server) => server.wait().await,
                        None => std::future::pending().await,
                    }
                } => match mcp_stopped {
                    Ok(()) => Err(ServeFailure::new(
                        "mcp_server_exit",
                        io::Error::other("MCP server stopped unexpectedly"),
                    )),
                    Err(error) => Err(ServeFailure::new("mcp_server_exit", error)),
                },
                _ = stopping.changed() => Ok(()),
            }
        } else {
            ready
        }
    } else {
        result
    };
    metrics.advance(Phase::Draining);
    event(log, LogLevel::Info, LifecycleEvent::ShutdownRequested);
    server.request_shutdown();
    if let Some(mcp_server) = &mcp_server {
        mcp_server.request_shutdown();
    }
    let mcp_shutdown = async {
        match mcp_server {
            Some(server) => server.shutdown().await,
            None => Ok(()),
        }
    };
    let (gc_result, stopped, mcp_stopped) =
        tokio::join!(cleanup.shutdown(), server.shutdown(), mcp_shutdown);
    result
        .and(gc_result.map_err(|error| ServeFailure::new("creation_cleanup_shutdown", error)))
        .and(stopped.map_err(|error| ServeFailure::new("session_server_shutdown", error)))
        .and(mcp_stopped.map_err(|error| ServeFailure::new("mcp_server_shutdown", error)))
}

async fn bind_server(
    config: SessionServerConfig,
    dispatcher: Arc<SessionDispatcher>,
    metrics: Arc<RuntimeMetrics>,
) -> io::Result<(SessionServer, tokio::sync::oneshot::Sender<()>)> {
    let home = &dispatcher.storage().home;
    let token = match home
        .read_local_credential()
        .await
        .map_err(|_| io::Error::other("credential read failed"))?
    {
        Some(token) => token,
        None => home
            .rotate_local_credential()
            .await
            .map_err(|_| io::Error::other("credential initialization failed"))?,
    };
    let credential = LocalCredential::from_token(&token)
        .map_err(|_| io::Error::other("invalid local credential"))?;
    let relay = RelaySessionConfig::load(home)
        .await
        .map_err(|_| io::Error::other("relay initialization failed"))?;
    let admission = SessionAdmission::load(home, credential.clone())
        .await
        .map_err(|_| io::Error::other("session admission initialization failed"))?;
    let (start_sessions, startup) = tokio::sync::oneshot::channel();
    let server = SessionServer::bind_with_startup(
        config,
        dispatcher,
        Arc::new(admission),
        relay,
        Some(credential),
        Some(metrics),
        Some(startup),
    )
    .await
    .map_err(|_| io::Error::other("local server bind failed"))?;
    Ok((server, start_sessions))
}

async fn release_pid(pid: Arc<Mutex<PidLock>>) -> io::Result<()> {
    blocking(move || pid.lock().unwrap_or_else(|e| e.into_inner()).release()).await
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| io::Error::other("lifecycle worker failed"))?
}

fn event(log: &LogHandle, level: LogLevel, event: LifecycleEvent) {
    let _ = log.try_log(
        chrono::Utc::now().timestamp_millis().max(0) as u64,
        level,
        event,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use std::time::Duration;
    use tokio::time::timeout;
    use tokio_tungstenite::{connect_async, tungstenite::Message};

    #[tokio::test]
    async fn managed_session_waits_for_readiness() {
        let home = tempfile::tempdir().unwrap();
        let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
        let metrics = Arc::new(RuntimeMetrics::default());
        assert!(metrics.advance(Phase::Recovering));
        let (server, start) =
            bind_server(SessionServerConfig::default(), dispatcher, metrics.clone())
                .await
                .unwrap();
        let (mut socket, _) = connect_async(format!("ws://{}/ws", server.local_addr()))
            .await
            .unwrap();
        let credential = paseo_storage::HomeStorage::new(home.path())
            .read_local_credential()
            .await
            .unwrap()
            .unwrap();
        let hello = serde_json::json!({
            "type":"hello", "clientId":"startup-test", "clientType":"cli", "protocolVersion":1,
            "auth":{"kind":"localCredential", "token":credential}
        });
        socket.send(Message::text(hello.to_string())).await.unwrap();
        assert!(
            timeout(Duration::from_millis(100), socket.next())
                .await
                .is_err()
        );
        assert_eq!(metrics.health_response().0, 503);
        assert!(metrics.advance(Phase::Ready));
        start.send(()).unwrap();
        let frame = timeout(Duration::from_secs(5), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let info: serde_json::Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
        assert_eq!(info["message"]["payload"]["status"], "server_info");
        assert_eq!(metrics.health_response().0, 200);
        drop(socket);
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_before_readiness_does_not_wait_for_start_signal() {
        let home = tempfile::tempdir().unwrap();
        let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
        let (server, start) = bind_server(
            SessionServerConfig::default(),
            dispatcher,
            Arc::new(RuntimeMetrics::default()),
        )
        .await
        .unwrap();
        timeout(Duration::from_secs(5), server.shutdown())
            .await
            .unwrap()
            .unwrap();
        assert!(start.send(()).is_err());
    }
}

#[cfg(test)]
#[path = "startup_drain_tests.rs"]
mod startup_drain_tests;
