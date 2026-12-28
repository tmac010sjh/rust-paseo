//! Authenticated workspace service lifecycle. The host policy bounds the number
//! of records. Each service owns a different lock and each run a fresh tunnel.
mod policy;
mod tunnel;

use crate::{
    auth_admission::OWNER_PERMISSIONS,
    dispatch::{DispatchError, reply},
    persistent_directory::PersistentDirectory,
    session_context::SessionContext,
    terminal_service::{TerminalRecord, TerminalService},
};
use paseo_protocol::DaemonPermission;
use policy::Approved;
use serde_json::{Value, json};
use std::{
    net::Ipv4Addr,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::{OwnedMutexGuard, broadcast};
use tunnel::{Target, Tunnel};

pub(crate) struct Scripts {
    services: Vec<Arc<Service>>,
    terminals: Arc<TerminalService>,
    updates: broadcast::Sender<Arc<Value>>,
    config_reads: Arc<tokio::sync::Semaphore>,
    closed: AtomicBool,
}

struct Service {
    grant: Arc<Approved>,
    // Last workspace projection for synchronous tunnel notifications only.
    configured: AtomicBool,
    lifecycle: tokio::sync::Mutex<()>,
    status: Mutex<Status>,
}

#[derive(Default)]
struct Status {
    run: Option<Arc<Run>>,
    terminal_id: Option<String>,
    exit_code: Option<i32>,
}

struct Run {
    terminal: Arc<TerminalRecord>,
    target: Target,
    tunnel: Arc<Tunnel>,
}

impl Service {
    fn running(&self) -> Option<Arc<Run>> {
        self.status.lock().unwrap().run.clone()
    }

    fn snapshot(&self) -> Option<Value> {
        let status = self.status.lock().unwrap();
        let run = status.run.as_ref();
        if run.is_none() && !self.configured.load(Ordering::Acquire) {
            return None;
        }
        let tunnel = run.map_or(Value::Null, |run| run.tunnel.snapshot());
        let url = &tunnel["url"];
        Some(
            json!({"scriptName":self.grant.name, "type":"service", "hostname":self.grant.name,
            "port":run.map(|run| run.target.port).or(self.grant.port), "localProxyUrl":null,
            "publicProxyUrl":url,"proxyUrl":url,"tunnel":tunnel,
            "lifecycle": if run.is_some() {"running"} else {"stopped"},
            "health":null, "exitCode": status.exit_code, "terminalId":status.terminal_id}),
        )
    }

    fn response(&self) -> Result<Value, String> {
        self.snapshot().ok_or_else(|| {
            format!(
                "Script '{}' did not produce a status record",
                self.grant.name
            )
        })
    }
}

const OPEN: &str = "workspace.script.tunnel.open.request";
const CLOSE: &str = "workspace.script.tunnel.close.request";
const LIST: &str = "workspace.script.list.request";
const START: &str = "workspace.script.start.request";
const LEGACY_START: &str = "start_workspace_script_request";
const STOP: &str = "workspace.script.stop.request";

pub(crate) fn is_request(kind: &str) -> bool {
    matches!(kind, OPEN | CLOSE | START | LEGACY_START | STOP | LIST)
}

pub(crate) fn authenticated(method: Option<&str>) -> bool {
    matches!(method, Some("local_credential" | "password"))
}

/// The protocol decoder discards unknown fields. Reject additional input
/// before normalization so callers cannot add a command or override a target.
pub(crate) fn invalid_fields(kind: &str, request: &Value) -> bool {
    is_request(kind)
        && request.as_object().is_some_and(|fields| {
            fields.keys().any(|key| match key.as_str() {
                "type" | "requestId" | "workspaceId" => false,
                "scriptName" => kind == LIST,
                "providerId" => kind != OPEN,
                _ => true,
            })
        })
}

impl Scripts {
    pub async fn load(
        home: &Path,
        terminals: Arc<TerminalService>,
    ) -> crate::dispatch::Result<Arc<Self>> {
        let home = home.to_owned();
        let mut grants = tokio::task::spawn_blocking(move || policy::load(&home))
            .await
            .ok()
            .and_then(Result::ok)
            .ok_or_else(|| DispatchError::invalid("Invalid workspace service policy"))?;
        grants.sort_by(|a, b| a.name.cmp(&b.name));
        let services = grants
            .into_iter()
            .map(|grant| {
                Arc::new(Service {
                    grant: Arc::new(grant),
                    configured: AtomicBool::new(false),
                    lifecycle: Default::default(),
                    status: Default::default(),
                })
            })
            .collect();
        Ok(Arc::new(Self {
            services,
            terminals,
            updates: broadcast::channel(32).0,
            config_reads: Arc::new(tokio::sync::Semaphore::new(2)),
            closed: AtomicBool::new(false),
        }))
    }

    pub fn enabled(&self) -> bool {
        !self.services.is_empty() && !self.closed.load(Ordering::Acquire)
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Arc<Value>> {
        self.updates.subscribe()
    }

    // Policy loading guarantees one root per workspace. Read it once for all
    // approved names. A stalled filesystem retains its slot after the timeout.
    async fn refresh_config(&self, grant: &Arc<Approved>) -> Value {
        let source = grant.clone();
        let reads = self.config_reads.clone();
        let read = async move {
            let permit = reads.acquire_owned().await.ok()?;
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                source.read_config().ok()
            })
            .await
            .ok()?
        };
        let document = tokio::time::timeout(std::time::Duration::from_secs(5), read)
            .await
            .ok()
            .flatten()
            .unwrap_or_default();
        for service in &self.services {
            if service.grant.workspace == grant.workspace {
                service
                    .configured
                    .store(service.grant.configured(&document), Ordering::Release);
            }
        }
        document
    }

    fn list(&self, workspace: &str) -> Value {
        Value::Array(
            self.services
                .iter()
                .filter(|s| s.grant.workspace == workspace)
                .filter_map(|s| s.snapshot())
                .collect(),
        )
    }

    fn changed(&self, service: &Service) {
        let workspace = &service.grant.workspace;
        let _ = self.updates.send(Arc::new(reply(
            "script_status_update",
            json!({"workspaceId": workspace,"scripts":self.list(workspace)}),
        )));
    }

    pub async fn route(
        self: &Arc<Self>,
        directory: &PersistentDirectory,
        context: Option<&SessionContext>,
        request: &Value,
    ) -> crate::dispatch::Result<Value> {
        let kind = request["type"].as_str().unwrap();
        // The sidebar requests this empty view even without a host policy.
        // No workspace or script state is read in that case.
        if kind == LIST && self.services.is_empty() {
            return Ok(reply(
                "workspace.script.list.response",
                json!({
                    "requestId":request["requestId"],"workspaceId":request["workspaceId"],
                    "scripts":[],"error":null
                }),
            ));
        }
        let permission = match kind {
            OPEN | CLOSE => DaemonPermission::TunnelManage,
            LIST => DaemonPermission::WorkspaceRead,
            _ => DaemonPermission::WorkspaceWrite,
        };
        let Some(context) = context.filter(|c| {
            authenticated(c.auth_method.get().copied())
                && OWNER_PERMISSIONS.contains(&permission)
                && !*c.stopping.borrow()
        }) else {
            return Ok(reply(
                "rpc_error",
                json!({"requestId":request["requestId"],"requestType":kind,"code":"access_denied", "error":format!("Session is not authorized for {kind}")}),
            ));
        };
        let workspace = request["workspaceId"].as_str().unwrap();
        let name = request["scriptName"].as_str().unwrap_or_default();
        let provider = request["providerId"].as_str().unwrap_or_default().trim();
        if !policy::valid_id(workspace)
            || (kind != LIST && !policy::valid_id(name))
            || (kind == OPEN && (provider.is_empty() || provider.chars().any(char::is_control)))
            || !request["requestId"]
                .as_str()
                .is_some_and(|id| !id.is_empty() && id.len() <= 512)
        {
            return Err(DispatchError::invalid("Invalid workspace script request"));
        }
        let result = self.perform(directory, context, request).await;
        let mut payload = json!({"requestId":request["requestId"],"workspaceId":workspace,"error":result.as_ref().err()});
        if kind == LIST {
            payload["scripts"] = result.unwrap_or_else(|_| json!([]));
        } else {
            payload["scriptName"] = json!(name);
            let script = result.unwrap_or_default();
            if kind == LEGACY_START {
                payload["terminalId"] = script["terminalId"].clone();
            } else {
                payload["script"] = script;
            }
        }
        Ok(reply(&kind.replace("request", "response"), payload))
    }

    async fn perform(
        self: &Arc<Self>,
        directory: &PersistentDirectory,
        context: &SessionContext,
        request: &Value,
    ) -> Result<Value, String> {
        let kind = request["type"].as_str().unwrap();
        let workspace = request["workspaceId"].as_str().unwrap();
        let name = request["scriptName"].as_str().unwrap_or_default();
        let (guard, ws) = directory
            .lock_workspace(workspace)
            .await
            .map_err(|_| format!("Workspace not found: {workspace}"))?;
        if !self.enabled() {
            return Err(if matches!(kind, OPEN | CLOSE) {
                "Tunnel providers are not available on this daemon"
            } else {
                "Workspace scripts are not available on this daemon"
            }
            .into());
        }
        let permitted = |s: &&Arc<Service>| {
            s.grant.workspace == workspace
                && ws["cwd"].as_str() == s.grant.cwd.to_str()
                && ws["workspaceId"] == workspace
        };
        if kind == LIST {
            let Some(service) = self.services.iter().find(permitted) else {
                return Err(format!("Workspace not found: {workspace}"));
            };
            self.refresh_config(&service.grant).await;
            return Ok(self.list(workspace));
        }
        let not_running = || format!("Service '{name}' is not running");
        let Some(service) = self
            .services
            .iter()
            .filter(permitted)
            .find(|s| s.grant.name == name)
        else {
            return Err(match kind {
                OPEN => not_running(),
                CLOSE => format!("Script '{name}' did not produce a status record"),
                STOP => format!("Script '{name}' is not running"),
                _ => format!("Script '{name}' is not configured in paseo.json"),
            });
        };
        if *context.stopping.borrow() || context.revoked.get().is_some_and(|r| r.borrow().is_some())
        {
            return Err("Tunnel exposure request was aborted".into());
        }
        match kind {
            START | LEGACY_START => {
                if !ws["untrustedSource"].is_null() || ws["internal"] == true {
                    return Err("Workspace automation is blocked".into());
                }
                let scripts = self.clone();
                let service = service.clone();
                return tokio::spawn(async move { scripts.start(service, guard).await })
                    .await
                    .map_err(|_| "Failed to start workspace script")?;
            }
            STOP => {
                if !self.finish(service, None).await {
                    return Err(format!("Script '{name}' is not running"));
                }
            }
            OPEN => {
                let run = service.running().ok_or_else(not_running)?;
                if run.terminal.session.is_closing() || run.terminal.session.exit_status().is_some()
                {
                    return Err(not_running());
                }
                let provider = request["providerId"].as_str().unwrap().trim();
                if provider != tunnel::PROVIDER {
                    return Err(format!("Unknown tunnel provider: {provider}"));
                }
                // The run's retire fence protects against stop/restart while ready
                // is pending. Release the project queue so close can cancel open.
                drop(guard);
                let mut stopping = context.stopping.subscribe();
                if *stopping.borrow() {
                    return Err("Tunnel exposure request was aborted".into());
                }
                tokio::select! {
                    biased;
                    _ = stopping.changed() => return Err("Tunnel exposure request was aborted".into()),
                    result = run.tunnel.open(run.target, name) => result?,
                }
            }
            CLOSE => {
                if let Some(run) = service.running() {
                    run.tunnel.close().await;
                }
                self.refresh_config(&service.grant).await;
            }
            _ => unreachable!(),
        }
        service.response()
    }

    async fn start(
        self: Arc<Self>,
        service: Arc<Service>,
        _guard: OwnedMutexGuard<()>,
    ) -> Result<Value, String> {
        let _lifecycle = service.lifecycle.lock().await;
        let grant = &service.grant;
        if service.running().is_some() {
            return Err(format!("Script '{}' is already running", grant.name));
        }
        // Only a fresh read can authorize launch. Cached flags are for display.
        let check = grant.clone();
        if !grant.configured(&self.refresh_config(grant).await)
            || !tokio::task::spawn_blocking(move || check.check_executable())
                .await
                .is_ok_and(|r| r.is_ok())
        {
            return Err(format!(
                "Script '{}' is not configured in paseo.json",
                grant.name
            ));
        }
        let reservation =
            tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, grant.port.unwrap_or(0)))
                .await
                .map_err(|_| "Service port is unavailable")?;
        let port = reservation
            .local_addr()
            .map_err(|_| "Service port is unavailable")?
            .port();
        if !self.enabled() || port == 6767 {
            return Err("Workspace scripts are not available on this daemon".into());
        }
        drop(reservation);
        let terminal = self
            .terminals
            .launch(
                grant.options(port),
                grant.cwd.clone(),
                grant.workspace.clone(),
                grant.name.clone(),
                true,
            )
            .await
            .map_err(|e| e.message)?;
        let owner = Arc::downgrade(&self);
        let source = Arc::downgrade(&service);
        let run = Arc::new(Run {
            target: Target {
                pid: terminal.session.pid(),
                port,
            },
            terminal,
            tunnel: Tunnel::new(&grant.workspace, &grant.name, move || {
                if let (Some(owner), Some(service)) = (owner.upgrade(), source.upgrade()) {
                    owner.changed(&service);
                }
            }),
        });
        *service.status.lock().unwrap() = Status {
            terminal_id: Some(run.terminal.id.clone()),
            run: Some(run.clone()),
            exit_code: None,
        };
        self.changed(&service);
        let scripts = Arc::downgrade(&self);
        let watched = service.clone();
        tokio::spawn(async move {
            run.terminal.session.wait().await;
            if let Some(scripts) = scripts.upgrade() {
                scripts.finish(&watched, Some(&run)).await;
            }
        });
        service.response()
    }

    async fn finish(&self, service: &Service, expected: Option<&Arc<Run>>) -> bool {
        let _lifecycle = service.lifecycle.lock().await;
        let Some(run) = service.running() else {
            return false;
        };
        if expected.is_some_and(|old| !Arc::ptr_eq(old, &run)) {
            return false;
        }
        run.tunnel.retire().await;
        self.terminals.close_record(&run.terminal).await;
        let code = run.terminal.session.wait().await.code;
        if self.enabled() {
            self.refresh_config(&service.grant).await;
        }
        *service.status.lock().unwrap() = Status {
            run: None,
            terminal_id: Some(run.terminal.id.clone()),
            exit_code: code,
        };
        self.changed(service);
        true
    }

    pub async fn stop_workspace(&self, workspace: &str) {
        for service in &self.services {
            if service.grant.workspace == workspace {
                self.finish(service, None).await;
            }
        }
    }

    pub async fn shutdown(&self) {
        self.closed.store(true, Ordering::Release);
        futures_util::future::join_all(self.services.iter().map(|s| self.finish(s, None))).await;
    }
}

#[cfg(test)]
#[path = "lifecycle_route_tests.rs"]
mod lifecycle_route_tests;
