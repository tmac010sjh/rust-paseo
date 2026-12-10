use std::{net::SocketAddr, path::PathBuf};

use paseo_daemon::{
    auth::{LocalCredential, SessionAdmission},
    dispatch::SessionDispatcher,
    provider_runs::ProviderLaunchConfig,
    server::{RelaySessionConfig, SessionServer, SessionServerConfig},
};

struct Args {
    home: PathBuf,
    listen: SocketAddr,
    unix_socket: Option<PathBuf>,
    workers: usize,
    providers: ProviderLaunchConfig,
}

fn args() -> Result<Option<Args>, &'static str> {
    let mut args = std::env::args().skip(1);
    let mut providers = ProviderLaunchConfig::default();
    let (mut home, mut listen, mut unix_socket, mut workers) =
        (None, "127.0.0.1:0".parse::<SocketAddr>().unwrap(), None, 4);
    while let Some(arg) = args.next() {
        if arg == "--help" || arg == "-h" {
            println!(
                "paseo-daemon --home <absolute-path> [--listen 127.0.0.1:0] [--unix-socket <absolute-path>] [--worker-threads <positive>] [--pi-binary <path>] [--claude-binary <path>] [--codex-binary <path>]"
            );
            return Ok(None);
        }
        let value = args.next().ok_or("missing argument value")?;
        match arg.as_str() {
            "--home" => home = Some(PathBuf::from(value)),
            "--listen" => listen = value.parse().map_err(|_| "invalid listen address")?,
            "--unix-socket" => unix_socket = Some(PathBuf::from(value)),
            "--pi-binary" => providers.pi = value.into(),
            "--claude-binary" => providers.claude = value.into(),
            "--codex-binary" => providers.codex = value.into(),
            "--worker-threads" => workers = value.parse().map_err(|_| "invalid worker count")?,
            _ => return Err("unknown argument"),
        }
    }
    let home = home.ok_or("--home is required")?;
    if !home.is_absolute() || unix_socket.as_ref().is_some_and(|path| !path.is_absolute()) {
        return Err("home and socket paths must be absolute");
    }
    if workers == 0 || workers > 256 {
        return Err("worker count must be 1..256");
    }
    if !listen.ip().is_loopback() {
        return Err("listen address must be loopback");
    }
    Ok(Some(Args {
        home,
        listen,
        unix_socket,
        workers,
        providers,
    }))
}

fn main() {
    let result = (|| -> Result<(), String> {
        let Some(args) = args().map_err(str::to_owned)? else {
            return Ok(());
        };
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(args.workers)
            .enable_all()
            .build()
            .map_err(|_| "runtime initialization failed")?;
        runtime.block_on(run(args))
    })();
    if let Err(error) = result {
        eprintln!("paseo-daemon: {error}");
        std::process::exit(1);
    }
}

async fn run(args: Args) -> Result<(), String> {
    let dispatcher = SessionDispatcher::open_with_providers(&args.home, args.providers)
        .await
        .map_err(|error| error.to_string())?;
    let home = &dispatcher.storage().home;
    let token = if let Some(token) = home
        .read_local_credential()
        .await
        .map_err(|_| "credential read failed")?
    {
        token
    } else {
        home.rotate_local_credential()
            .await
            .map_err(|_| "credential initialization failed")?
    };
    let relay = RelaySessionConfig::load(home)
        .await
        .map_err(|_| "relay initialization failed")?;
    let credential = LocalCredential::from_token(&token).map_err(|_| "invalid local credential")?;
    let admission = SessionAdmission::load(home, credential)
        .await
        .map_err(|_| "session admission initialization failed")?;
    let mut config = SessionServerConfig::default();
    config.transport.listen = args.listen;
    config.transport.unix_socket = args.unix_socket;
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|_| "signal initialization failed")?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
        .map_err(|_| "signal initialization failed")?;
    let server = SessionServer::bind_with_admission(
        config,
        dispatcher,
        std::sync::Arc::new(admission),
        relay,
    )
    .await
    .map_err(|_| "local server bind failed")?;
    // Readiness contains only the bound endpoint. Never print credentials or home contents.
    println!(
        "{}",
        serde_json::json!({"event":"listening", "address":server.local_addr()})
    );
    tokio::select! { _ = terminate.recv() => {}, _ = interrupt.recv() => {} }
    server
        .shutdown()
        .await
        .map_err(|_| "server shutdown failed".into())
}
