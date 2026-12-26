//! PRD: docs/prd/rp-15n-providers-catalog-partial-cancel.md
#![cfg(target_os = "linux")]

use std::{
    fmt::Debug,
    fs,
    future::poll_fn,
    os::unix::{fs::PermissionsExt, net::UnixDatagram},
    pin::pin,
    sync::Arc,
    task::Poll,
    time::Duration,
};

use paseo_providers::{
    AgentProvider, AntigravityCatalog, PiProvider, ProviderError, ProviderKind, ProviderLimits,
    SessionConfig, SessionSpec,
};
use rustix::{
    io::Errno,
    process::{Pid, test_kill_process},
};
use tempfile::TempDir;
use tokio::{
    sync::Barrier,
    task::{JoinSet, spawn_blocking},
    time::{sleep, timeout},
};

// Gate the actual discovery request. Pi closes its RPC child with SIGTERM,
// whereas the one-shot models command must exit before its output is parsed.
const PEER: &str = r#"#!/usr/bin/python3 -I
import json, os, signal, socket, sys

signal.alarm(15)
assert os.path.samefile(os.environ['HOME'], '.')
with open('generation') as f:
    gen = int(f.read())
pid = os.getpid()

def record(event, *details):
    with open('events', 'a') as log:
        print(event, gen, pid, *details, file=log)

def request(kind):
    req = json.loads(input())
    assert req['type'] == kind
    return req['id']

def reply(req_id, **fields):
    print(json.dumps(dict(type='response', id=req_id, **fields)), flush=True)

record('start')
pi = sys.argv[1:] != ['models']
if pi:
    assert sys.argv[1:] == ['--mode', 'rpc', '--no-session']
    assert os.environ['PI_OFFLINE'] == '1'
    signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM})
    req_id = request('get_available_models')
with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as gate:
    gate.bind(f'gate-{gen}')
    gate.sendto(json.dumps([gen, pid]).encode(), 'ready')
    fail = gate.recv(16) == b'fail'

model = dict(provider='offline', id=f'model-{gen}')
if pi:
    if fail:
        reply(req_id, success=False, error=f'unavailable-{gen}')
    else:
        reply(req_id, success=True, data=dict(models=[model]))
        reply(request('get_state'), success=True, data=dict(model=model))
    signal.sigwait({signal.SIGTERM})
elif not fail:
    print(json.dumps([model]), flush=True)
status = 1 if fail and not pi else 0
record('exit', status)
sys.exit(status)
"#;

const SUCCESS_TTL: Duration = Duration::from_secs(1);
const ERROR_TTL: Duration = Duration::from_millis(500);

fn limits() -> ProviderLimits {
    ProviderLimits {
        catalog_ttl: SUCCESS_TTL,
        catalog_error_ttl: ERROR_TTL,
        // Allow the RPC peer to log SIGTERM even on a busy test host.
        shutdown_grace: Duration::from_secs(1),
        ..ProviderLimits::default()
    }
}

type Reply<T> = Result<Arc<T>, ProviderError>;

async fn add_pending<T, F>(tasks: &mut JoinSet<Reply<T>>, query: &impl Fn() -> F, count: usize)
where
    T: Debug + Send + Sync + 'static,
    F: Future<Output = Reply<T>> + Send + 'static,
{
    let barrier = Arc::new(Barrier::new(count + 1));
    for _ in 0..count {
        let barrier = barrier.clone();
        let call = query();
        tasks.spawn(async move {
            let mut call = pin!(call);
            // A task reaching a start barrier may not have polled the catalog yet.
            poll_fn(|cx| {
                assert!(call.as_mut().poll(cx).is_pending(), "early catalog result");
                Poll::Ready(())
            })
            .await;
            barrier.wait().await;
            call.await
        });
    }
    // A cache hit or panic before the barrier must not strand the test at it.
    tokio::select! {
        _ = barrier.wait() => {}
        result = tasks.join_next() => panic!("catalog completed before release: {result:?}"),
    }
}

struct Peer {
    home: TempDir,
    ready: UnixDatagram,
}

impl Peer {
    fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let binary = home.path().join("peer");
        fs::write(&binary, PEER).unwrap();
        fs::set_permissions(binary, fs::Permissions::from_mode(0o700)).unwrap();
        let ready = UnixDatagram::bind(home.path().join("ready")).unwrap();
        ready
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        Self { home, ready }
    }

    async fn started(&self, generation: usize) -> Pid {
        let ready = self.ready.try_clone().unwrap();
        let (actual, pid): (usize, i32) = spawn_blocking(move || {
            let mut buf = [0; 64];
            let n = ready.recv(&mut buf).expect("no discovery request");
            serde_json::from_slice(&buf[..n]).unwrap()
        })
        .await
        .unwrap();
        assert_eq!(actual, generation);
        Pid::from_raw(pid).unwrap()
    }

    async fn exercise<T, F>(
        &self,
        query: impl Fn() -> F,
        failure_exit_code: u8,
        expected_error: ProviderError,
        check_success: impl Fn(usize, &T),
    ) where
        T: Debug + Send + Sync + 'static,
        F: Future<Output = Reply<T>> + Send + 'static,
    {
        let home = self.home.path();
        let events = home.join("events");
        let mut expected = String::new();
        for generation in 1..=3 {
            let fail = generation == 2;
            fs::write(home.join("generation"), generation.to_string()).unwrap();
            // Establish the identity of the initiating caller before adding followers.
            let mut cancelled = JoinSet::new();
            let mut readers = JoinSet::new();
            add_pending(&mut cancelled, &query, 1).await;
            let pid = self.started(generation).await;
            expected.push_str(&format!("start {generation} {pid}\n"));
            tokio::join!(
                add_pending(&mut cancelled, &query, 15),
                add_pending(&mut readers, &query, 16),
            );
            cancelled.abort_all();
            while let Some(result) = cancelled.join_next().await {
                assert!(result.unwrap_err().is_cancelled());
            }

            add_pending(&mut readers, &query, 8).await;
            assert_eq!(readers.len(), 24);
            assert!(readers.try_join_next().is_none(), "early catalog result");
            test_kill_process(pid).expect("partial cancellation killed discovery");
            assert_eq!(fs::read_to_string(&events).unwrap(), expected);
            let gate = home.join(format!("gate-{generation}"));
            self.ready
                .send_to(if fail { b"fail" } else { b"ok" }, gate)
                .unwrap();

            let first = readers.join_next().await.unwrap().unwrap();
            if fail {
                assert_eq!(first.as_ref().unwrap_err(), &expected_error);
            } else {
                check_success(generation, first.as_deref().unwrap());
            }
            let code = if fail { failure_exit_code } else { 0 };
            expected.push_str(&format!("exit {generation} {pid} {code}\n"));
            assert_eq!(fs::read_to_string(&events).unwrap(), expected);
            // Signal 0 still sees zombies. The provider must have reaped the PID.
            assert_eq!(test_kill_process(pid), Err(Errno::SRCH), "unreaped {pid:?}");
            let assert_shared = |reply: Reply<T>| match (&first, reply) {
                (Ok(a), Ok(b)) => assert!(Arc::ptr_eq(a, &b)),
                (Err(a), Err(b)) => assert_eq!(*a, b),
                pair => panic!("generation {generation} diverged: {pair:?}"),
            };
            assert_shared(query().await);
            while let Some(result) = readers.join_next().await {
                assert_shared(result.unwrap());
            }
            assert_eq!(fs::read_to_string(&events).unwrap(), expected);
            if generation < 3 {
                // Expire the real cache only between generations, never to order callers.
                sleep(if fail { ERROR_TTL } else { SUCCESS_TTL }).await;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pi_partial_cancel_shares_catalog_and_rpc_error_then_recovers() {
    let peer = Peer::new();
    let home = peer.home.path();
    let provider = PiProvider::new(
        home.join("peer"),
        SessionConfig::new(home, home, ""),
        limits(),
    )
    .unwrap();
    let run = peer.exercise(
        || {
            let provider = provider.clone();
            async move { provider.catalog().await }
        },
        0, // An RPC error still allows a clean Pi shutdown.
        ProviderError::Rpc("unavailable-2".into()),
        |generation, catalog| {
            let model = format!("offline/model-{generation}");
            assert_eq!(catalog.models.len(), 1);
            assert_eq!(catalog.models[0].qualified_id(), model);
            assert_eq!(catalog.runtime.model.as_ref(), Some(&model));
        },
    );
    timeout(Duration::from_secs(12), run)
        .await
        .expect("Pi catalog stalled");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn antigravity_partial_cancel_shares_models_and_exit_error_then_recovers() {
    let peer = Peer::new();
    let home = peer.home.path();
    let mut spec = SessionSpec::new(ProviderKind::Antigravity, home.join("peer"), home);
    spec.env.insert("HOME".into(), home.display().to_string());
    let catalog = AntigravityCatalog::new(spec, limits()).unwrap();
    let run = peer.exercise(
        || {
            let catalog = catalog.clone();
            async move { catalog.models().await }
        },
        1,
        ProviderError::Protocol(
            "Antigravity catalog: discovery process exited unsuccessfully".into(),
        ),
        |generation, models| {
            assert_eq!(models.len(), 1);
            assert_eq!(
                models[0].qualified_id(),
                format!("antigravity/model-{generation}")
            );
        },
    );
    timeout(Duration::from_secs(12), run)
        .await
        .expect("Antigravity catalog stalled");
}
