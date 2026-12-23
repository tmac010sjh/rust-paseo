//! Regression coverage for `paseo ls -g` failing with DAEMON_UNREACHABLE while a
//! local daemon is restarting.
//!
//! Field incident bug-20261217-2dda97: the old daemon exited with
//! DAEMON_SERVE_FAILED, leaving its `paseo.pid` record published while the
//! listener was already closed. The CLI connected once, hit ECONNREFUSED and
//! reported DAEMON_UNREACHABLE even though systemd had restarted the daemon
//! seconds earlier. A replacement daemon also acquires `paseo.pid.lock` before
//! it publishes any record, and a graceful release unlinks `paseo.pid` first,
//! so "nothing on disk right now" is not proof that no daemon is coming.
//!
//! Retries here are driven by observed daemon evidence only; a home that never
//! had a daemon must still fail immediately.
use futures_util::{SinkExt, StreamExt};
use paseo_cli::{
    args::{Command, GlobalArgs, ListArgs},
    execute,
    target::DaemonTarget,
};
use serde_json::{Value, json};
use std::{
    path::Path,
    time::{Duration, Instant},
};
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};

/// Serve exactly one CLI session: hello, server_info, one directory page.
async fn serve_one_session(listener: TcpListener) {
    let (stream, _) = listener.accept().await.unwrap();
    let mut ws = accept_async(stream).await.unwrap();
    let _hello: Value =
        serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    ws.send(Message::text(
        json!({"type":"session","message":{"type":"status","payload":{"status":"server_info","version":"0.21.0","serverId":"srv_fixture"}}})
            .to_string(),
    ))
    .await
    .unwrap();
    let request: Value =
        serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(request["message"]["type"], "fetch_agents_request");
    ws.send(Message::text(
        json!({"type":"session","message":{"type":"fetch_agents_response","payload":{
            "requestId":request["message"]["requestId"],
            "entries":[],
            "pageInfo":{"hasMore":false}
        }}})
        .to_string(),
    ))
    .await
    .unwrap();
}

fn write_instance(home: &Path, listen: &str) {
    std::fs::write(
        home.join("paseo.pid"),
        json!({
            "pid": 4_194_303,
            "startedAt": "2026-12-17T10:46:15.554Z",
            "hostname": "fixture",
            "uid": 1001,
            "listen": listen,
        })
        .to_string(),
    )
    .unwrap();
}

async fn list_global(home: &Path) -> Result<(), paseo_cli::CliError> {
    execute::execute(
        Command::Ls(ListArgs {
            global: true,
            ..ListArgs::default()
        }),
        GlobalArgs {
            json: true,
            ..GlobalArgs::default()
        },
        DaemonTarget::Local {
            home: home.to_path_buf(),
        },
        home,
        home,
    )
    .await
}

async fn list_global_binary(home: &Path) -> std::process::Output {
    let home = home.to_path_buf();
    tokio::task::spawn_blocking(move || {
        std::process::Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
            .env_clear()
            .env("HOME", &home)
            .env("PATH", "/usr/bin:/bin")
            .current_dir(&home)
            .arg("--home")
            .arg(home)
            .args(["ls", "-g", "--json"])
            .output()
    })
    .await
    .unwrap()
    .unwrap()
}

/// The restart window: a published endpoint whose listener is already closed.
#[tokio::test]
async fn ls_global_recovers_when_restarting_daemon_republishes_endpoint() {
    let home = tempfile::tempdir().unwrap();
    let reservation = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = reservation.local_addr().unwrap();
    assert_ne!(address.port(), 6767);
    drop(reservation);
    // Stale record from the daemon that already exited.
    write_instance(home.path(), &address.to_string());

    let server = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let listener = TcpListener::bind(address).await.unwrap();
        serve_one_session(listener).await;
    });

    let output = list_global_binary(home.path()).await;
    assert!(
        output.status.success(),
        "the real paseo ls -g command must recover during daemon restart; stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result, json!([]));
    server.await.unwrap();
}

/// A replacement daemon holds the ownership sidecar before publishing any
/// record; a graceful release unlinks `paseo.pid` first, so the CLI can observe
/// an empty home for a moment and must still wait.
#[tokio::test]
async fn ls_global_waits_while_restart_placeholder_holds_ownership_lock() {
    let home = tempfile::tempdir().unwrap();
    let reservation = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = reservation.local_addr().unwrap();
    assert_ne!(address.port(), 6767);
    drop(reservation);

    // Stand in for the supervisor-owned startup: keep the advisory lock while
    // `paseo.pid` does not exist yet.
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(home.path().join("paseo.pid.lock"))
        .unwrap();
    lock.try_lock().expect("test owns the startup lock");

    let path = home.path().to_path_buf();
    let server = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        write_instance(&path, &address.to_string());
        let listener = TcpListener::bind(address).await.unwrap();
        serve_one_session(listener).await;
    });

    let result = list_global(home.path()).await;
    assert!(
        result.is_ok(),
        "an in-progress daemon start must not be reported as not running: {result:?}"
    );
    server.await.unwrap();
}

/// A graceful release unlinks `paseo.pid` before the replacement publishes its
/// own endpoint, which is often a different ephemeral port. Evidence observed
/// earlier in the window must survive that gap, and the retry must re-read the
/// record instead of reusing the dead address.
#[tokio::test]
async fn ls_global_follows_a_republished_endpoint_across_a_missing_record() {
    let home = tempfile::tempdir().unwrap();
    let dead = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_address = dead.local_addr().unwrap();
    assert_ne!(dead_address.port(), 6767);
    drop(dead);
    write_instance(home.path(), &dead_address.to_string());

    let path = home.path().to_path_buf();
    let server = tokio::spawn(async move {
        // The exited daemon releases its record; nothing is published yet.
        tokio::time::sleep(Duration::from_millis(120)).await;
        std::fs::remove_file(path.join("paseo.pid")).unwrap();
        tokio::time::sleep(Duration::from_millis(120)).await;
        // The replacement picks its own ephemeral port.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        assert_ne!(address.port(), 6767);
        assert_ne!(address.port(), dead_address.port());
        write_instance(&path, &address.to_string());
        serve_one_session(listener).await;
    });

    let result = list_global(home.path()).await;
    assert!(
        result.is_ok(),
        "a republished endpoint must be re-read, not the dead one: {result:?}"
    );
    server.await.unwrap();
}

/// No evidence means no retry: a clean home fails immediately with the specific
/// code instead of burning the connect window.
#[tokio::test]
async fn ls_global_fails_fast_on_a_home_that_never_had_a_daemon() {
    let home = tempfile::tempdir().unwrap();
    let started = Instant::now();
    let error = list_global(home.path())
        .await
        .expect_err("a home without a daemon must fail");
    assert_eq!(error.code, "DAEMON_NOT_RUNNING");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "clean homes must not wait: {:?}",
        started.elapsed()
    );
    assert_eq!(
        std::fs::read_dir(home.path()).unwrap().count(),
        0,
        "the CLI must not write to the selected home"
    );
}

/// A stale record whose owner is gone and which publishes no endpoint is not
/// evidence of a live daemon either.
#[tokio::test]
async fn ls_global_fails_fast_on_a_stale_record_without_an_endpoint() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(
        home.path().join("paseo.pid"),
        json!({"pid": 4_194_303, "startedAt": "2026-12-17T10:46:15.554Z", "hostname": "fixture", "uid": 1001, "listen": null})
            .to_string(),
    )
    .unwrap();
    let started = Instant::now();
    let error = list_global(home.path())
        .await
        .expect_err("a dead record must fail closed");
    assert_eq!(error.code, "DAEMON_NOT_RUNNING");
    assert!(started.elapsed() < Duration::from_secs(1));
}

/// The explicit `--host` target has no local ownership to observe, so a refused
/// endpoint stays a single decisive failure rather than a five second hang.
#[tokio::test]
async fn endpoint_targets_do_not_retry() {
    let home = tempfile::tempdir().unwrap();
    let reservation = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = reservation.local_addr().unwrap();
    drop(reservation);
    let started = Instant::now();
    let error = execute::execute(
        Command::Ls(ListArgs {
            global: true,
            ..ListArgs::default()
        }),
        GlobalArgs {
            json: true,
            ..GlobalArgs::default()
        },
        DaemonTarget::Endpoint {
            address: format!("ws://{address}/ws"),
        },
        home.path(),
        home.path(),
    )
    .await
    .expect_err("a refused explicit endpoint must fail");
    assert_eq!(error.code, "DAEMON_UNREACHABLE");
    assert!(started.elapsed() < Duration::from_secs(1));
}
