#[cfg(feature = "mimalloc")]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::{net::SocketAddr, path::PathBuf, time::Duration};

use paseo_daemon::{
    lifecycle::{
        service::{ForegroundConfig, run_foreground},
        shutdown::{ProcessWatchdog, ShutdownCoordinator, ShutdownReason},
    },
    provider_runs::ProviderLaunchConfig,
};

struct Args {
    home: PathBuf,
    listen: SocketAddr,
    mcp_listen: Option<SocketAddr>,
    unix_socket: Option<PathBuf>,
    workers: usize,
    providers: ProviderLaunchConfig,
}

fn args() -> Result<Option<Args>, &'static str> {
    let mut args = std::env::args().skip(1);
    let mut providers = ProviderLaunchConfig {
        supervisor_binary: Some(
            std::env::current_exe().map_err(|_| "cannot resolve daemon executable")?,
        ),
        ..Default::default()
    };
    if let Some(value) = std::env::var_os("PASEO_MAX_PROVIDER_STARTUPS") {
        providers.max_starting_processes = value
            .to_str()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|value| (1..=256).contains(value))
            .ok_or("PASEO_MAX_PROVIDER_STARTUPS must be 1..256")?;
    }
    if let Some(value) = std::env::var_os("PASEO_PROVIDER_STARTUP_TIMEOUT_SECS") {
        let secs = value
            .to_str()
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|value| (5..=300).contains(value))
            .ok_or("PASEO_PROVIDER_STARTUP_TIMEOUT_SECS must be 5..300")?;
        providers.startup_timeout = Duration::from_secs(secs);
    }
    let (mut home, mut listen, mut mcp_listen, mut unix_socket, mut workers) = (
        None,
        "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        None,
        None,
        4,
    );
    while let Some(arg) = args.next() {
        if arg == "--help" || arg == "-h" {
            println!(
                "paseo-daemon --home <absolute-path> [--listen 127.0.0.1:0] [--mcp-listen 127.0.0.1:<port>] [--unix-socket <absolute-path>] [--worker-threads <positive>] [--pi-binary <path>] [--claude-binary <path>] [--codex-binary <path>]"
            );
            return Ok(None);
        }
        let value = args.next().ok_or("missing argument value")?;
        match arg.as_str() {
            "--home" => home = Some(PathBuf::from(value)),
            "--listen" => listen = value.parse().map_err(|_| "invalid listen address")?,
            "--mcp-listen" => {
                mcp_listen = Some(
                    value
                        .parse::<SocketAddr>()
                        .map_err(|_| "invalid MCP listen address")?,
                )
            }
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
    if mcp_listen.is_some_and(|address| !address.ip().is_loopback()) {
        return Err("MCP listen address must be loopback");
    }
    Ok(Some(Args {
        home,
        listen,
        mcp_listen,
        unix_socket,
        workers,
        providers,
    }))
}

fn main() {
    if let Some(code) = paseo_daemon::lifecycle::supervisor::run_internal() {
        std::process::exit(code);
    }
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
    // Register before PID/storage initialization; a startup signal is retained by
    // the coordinator and cannot turn into an unhandled process termination.
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|_| "signal initialization failed")?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
        .map_err(|_| "signal initialization failed")?;
    let shutdown = ShutdownCoordinator::default();
    let _deadline =
        ProcessWatchdog::start(&shutdown).map_err(|_| "shutdown watchdog initialization failed")?;
    let signals = shutdown.clone();
    let signal_task = tokio::spawn(async move {
        let reason = tokio::select! {
            _ = terminate.recv() => ShutdownReason::Sigterm,
            _ = interrupt.recv() => ShutdownReason::Sigint,
        };
        signals.request(reason);
    });
    let result = run_foreground(
        ForegroundConfig {
            home: args.home,
            listen: args.listen,
            mcp_listen: args.mcp_listen,
            unix_socket: args.unix_socket,
            providers: args.providers,
            creations: Default::default(),
        },
        shutdown,
    )
    .await;
    signal_task.abort();
    let _ = signal_task.await;
    result.map_err(|error| error.to_string())
}
