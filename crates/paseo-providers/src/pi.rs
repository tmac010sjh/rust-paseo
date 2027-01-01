use std::{collections::VecDeque, path::PathBuf, sync::Arc};

use async_trait::async_trait;
use paseo_protocol::AgentStreamEvent;
use serde_json::json;
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::timeout,
};

use crate::{
    AgentProvider, PiEventTranslator, PiLaunch, PiMode, PiProtocolAdapter, ProviderCatalog,
    ProviderError, ProviderEvent, ProviderLimits, RuntimeInfo, SessionConfig, SessionExit,
    Singleflight, TurnStatus, process::PiProcess,
};

#[derive(Clone)]
pub struct PiProvider {
    executable: PathBuf,
    catalog_config: SessionConfig,
    limits: ProviderLimits,
    catalog: Singleflight<ProviderCatalog>,
}

impl PiProvider {
    /// If interrupted during the RPC handshake, join the actor before handing
    /// the interruption back to the caller, which still owns the process slot.
    pub async fn open_session_until<T>(
        &self,
        config: SessionConfig,
        interrupt: impl Future<Output = T>,
    ) -> Result<std::ops::ControlFlow<T, crate::PiSession>, ProviderError> {
        crate::PiSession::open(
            self.executable.clone(),
            config,
            self.limits.clone(),
            interrupt,
        )
        .await
    }

    pub fn new(
        executable: impl Into<PathBuf>,
        catalog_config: SessionConfig,
        limits: ProviderLimits,
    ) -> Result<Self, ProviderError> {
        if limits.max_frame_bytes == 0
            || limits.event_capacity == 0
            || limits.request_timeout.is_zero()
            || limits.turn_idle_timeout.is_zero()
            || limits.shutdown_grace.is_zero()
        {
            return Err(ProviderError::Config(
                "limits and timeouts must be positive".into(),
            ));
        }
        let executable = executable.into();
        PiLaunch::build(executable.clone(), &catalog_config)?;
        Ok(Self {
            executable,
            catalog_config,
            catalog: Singleflight::new(limits.catalog_ttl, limits.catalog_error_ttl),
            limits,
        })
    }
}

#[async_trait]
impl AgentProvider for PiProvider {
    fn id(&self) -> &'static str {
        "pi"
    }

    async fn start_session(&self, config: SessionConfig) -> Result<ProviderSession, ProviderError> {
        let launch = PiLaunch::build(self.executable.clone(), &config)?;
        let process = PiProcess::spawn(&launch, &self.limits)?;
        let pid = process.pid()?;
        let (tx, rx) = mpsc::channel(self.limits.event_capacity);
        let (cancel, canceled) = watch::channel(false);
        let (info_tx, info) = watch::channel(RuntimeInfo::default());
        let limits = self.limits.clone();
        let protocol = PiProtocolAdapter::new(config.home.join(".paseo/paseo-attachments"));
        let completion = tokio::spawn(drive(process, config, limits, tx, canceled, info_tx));
        Ok(ProviderSession {
            rx,
            cancel,
            completion: Some(completion),
            result: None,
            terminal_seen: false,
            info,
            pid,
            protocol,
            protocol_pending: VecDeque::new(),
        })
    }

    async fn open_session(&self, config: SessionConfig) -> Result<crate::PiSession, ProviderError> {
        match self
            .open_session_until(config, std::future::pending::<std::convert::Infallible>())
            .await?
        {
            std::ops::ControlFlow::Continue(session) => Ok(session),
            std::ops::ControlFlow::Break(never) => match never {},
        }
    }

    async fn catalog(&self) -> Result<Arc<ProviderCatalog>, ProviderError> {
        let provider = self.clone();
        self.catalog
            .get_or_refresh(move || async move {
                // Catalog identity is fixed per instance, including home/cwd/environment.
                let mut config = provider.catalog_config.clone();
                config.mode = PiMode::Rpc;
                config.session_file = None;
                let launch = PiLaunch::build(provider.executable.clone(), &config)?;
                let mut process = PiProcess::spawn(&launch, &provider.limits)?;
                let result = timeout(provider.limits.request_timeout, async {
                    let models = process
                        .request(
                            "catalog-models",
                            "get_available_models",
                            provider.limits.request_timeout,
                        )
                        .await?;
                    let state = process
                        .request(
                            "catalog-state",
                            "get_state",
                            provider.limits.request_timeout,
                        )
                        .await?;
                    let models = models
                        .get("models")
                        .filter(|models| models.is_array())
                        .cloned()
                        .ok_or(ProviderError::InvalidFrame)?;
                    let models =
                        serde_json::from_value(models).map_err(|_| ProviderError::InvalidFrame)?;
                    Ok(ProviderCatalog {
                        models,
                        runtime: RuntimeInfo::from_state(&state),
                    })
                })
                .await
                .unwrap_or(Err(ProviderError::Timeout));
                process
                    .shutdown(false, provider.limits.shutdown_grace)
                    .await;
                result
            })
            .await
    }
}

/// A single prompt's stream. Consume recv() until None, then inspect wait().
/// Use AgentProvider::open_session for persistent multi-turn RPC control.
pub struct ProviderSession {
    rx: mpsc::Receiver<ProviderEvent>,
    cancel: watch::Sender<bool>,
    completion: Option<JoinHandle<Result<SessionExit, ProviderError>>>,
    result: Option<Result<SessionExit, ProviderError>>,
    terminal_seen: bool,
    info: watch::Receiver<RuntimeInfo>,
    pid: u32,
    protocol: PiProtocolAdapter,
    protocol_pending: VecDeque<AgentStreamEvent>,
}

impl ProviderSession {
    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// Actual state from Pi's get_state response; unknown until the RPC handshake succeeds.
    pub fn runtime_info(&self) -> RuntimeInfo {
        self.info.borrow().clone()
    }

    pub fn cancel(&self) {
        self.cancel.send_replace(true);
    }

    pub async fn recv(&mut self) -> Option<ProviderEvent> {
        if let Some(event) = self.rx.recv().await {
            return Some(event);
        }
        if self.terminal_seen {
            return None;
        }
        self.terminal_seen = true;
        // The terminal is delivered out of band after draining, so a full queue cannot lose it.
        let status = self
            .wait()
            .await
            .map(|exit| exit.status)
            .unwrap_or(TurnStatus::Failed);
        Some(ProviderEvent::TurnEnd { status })
    }

    /// Receive the next schema-validated Paseo event. This consumes the same stream as recv().
    pub async fn recv_protocol_event(&mut self) -> Result<Option<AgentStreamEvent>, ProviderError> {
        loop {
            if let Some(event) = self.protocol_pending.pop_front() {
                return Ok(Some(event));
            }
            let Some(event) = self.recv().await else {
                return Ok(None);
            };
            self.protocol_pending
                .extend(self.protocol.translate_all(event).await?);
        }
    }

    pub async fn wait(&mut self) -> Result<SessionExit, ProviderError> {
        if let Some(handle) = &mut self.completion {
            // Keep ownership across await so canceling a wait future cannot detach the task.
            let result = handle.await.unwrap_or(Err(ProviderError::TaskStopped));
            self.completion = None;
            self.result = Some(result);
        }
        self.result
            .clone()
            .unwrap_or(Err(ProviderError::TaskStopped))
    }

    pub async fn close(&mut self) -> Result<SessionExit, ProviderError> {
        self.cancel();
        self.wait().await
    }
}

impl Drop for ProviderSession {
    fn drop(&mut self) {
        self.cancel();
    }
}

async fn canceled(rx: &mut watch::Receiver<bool>) {
    loop {
        if *rx.borrow_and_update() {
            return;
        }
        if rx.changed().await.is_err() {
            return;
        }
    }
}

async fn emit(
    tx: &mpsc::Sender<ProviderEvent>,
    cancel: &mut watch::Receiver<bool>,
    events: Vec<ProviderEvent>,
) -> bool {
    for event in events {
        if matches!(event, ProviderEvent::TurnEnd { .. }) {
            continue;
        }
        tokio::select! {
            biased;
            _ = canceled(cancel) => return false,
            result = tx.send(event) => if result.is_err() { return false; },
        }
    }
    true
}

async fn drive(
    mut process: PiProcess,
    config: SessionConfig,
    limits: ProviderLimits,
    tx: mpsc::Sender<ProviderEvent>,
    mut cancel: watch::Receiver<bool>,
    info: watch::Sender<RuntimeInfo>,
) -> Result<SessionExit, ProviderError> {
    let mut translator = PiEventTranslator::default();
    let mut abort = false;
    let init = async {
        if config.mode == PiMode::Rpc {
            let state = process
                .request("initial-state", "get_state", limits.request_timeout)
                .await?;
            info.send_replace(RuntimeInfo::from_state(&state));
            timeout(limits.request_timeout, process.send(&json!({
                "id":"prompt", "type":"prompt", "message":config.prompt, "streamingBehavior":"followUp",
            }))).await.map_err(|_| ProviderError::Timeout)??;
        }
        Ok::<_, ProviderError>(())
    };
    let initialized = tokio::select! {
        biased;
        _ = canceled(&mut cancel) => { abort = true; None },
        _ = tx.closed() => { abort = true; None },
        result = init => Some(result),
    };
    match initialized {
        None => {
            translator.cancel();
        }
        Some(Err(error)) => {
            if !emit(&tx, &mut cancel, translator.fail(error.to_string())).await {
                abort = true;
            }
        }
        Some(Ok(())) => loop {
            let frame = tokio::select! {
                biased;
                _ = canceled(&mut cancel) => { abort = true; break; },
                _ = tx.closed() => { abort = true; break; },
                result = timeout(limits.turn_idle_timeout, process.next()) => {
                    match result {
                        Ok(frame) => frame,
                        Err(_) => Err(ProviderError::Timeout),
                    }
                },
            };
            let events = match frame {
                Ok(Some(frame)) if frame["type"] == "response" => {
                    if frame["id"] == "prompt" && frame["success"] == false {
                        translator.fail_with_stream_end(
                            crate::PiStreamEnd::PromptRejected,
                            frame["error"].as_str().unwrap_or("Pi prompt rejected"),
                        )
                    } else {
                        vec![]
                    }
                }
                Ok(Some(frame)) => {
                    if frame["type"] == "thinking_level_changed" {
                        let mut runtime = info.borrow().clone();
                        runtime.thinking_option_id = frame["level"].as_str().map(str::to_owned);
                        info.send_replace(runtime);
                    }
                    translator.translate(&frame)
                }
                Ok(None) => translator.fail_with_stream_end(
                    crate::PiStreamEnd::Eof,
                    ProviderError::EarlyExit(process.exit_code()).to_string(),
                ),
                Err(error) => translator
                    .fail_with_stream_end(crate::PiStreamEnd::StreamError, error.to_string()),
            };
            if !emit(&tx, &mut cancel, events).await {
                abort = true;
                break;
            }
            if translator.status().is_some() {
                break;
            }
        },
    }
    if abort {
        translator.cancel();
    }
    let status = if abort {
        TurnStatus::Canceled
    } else {
        translator.status().unwrap_or(TurnStatus::Failed)
    };
    let exit_code = process
        .shutdown(abort && config.mode == PiMode::Rpc, limits.shutdown_grace)
        .await;
    Ok(SessionExit { status, exit_code })
}

#[cfg(test)]
#[path = "pi_one_shot_tests.rs"]
mod one_shot_tests;
