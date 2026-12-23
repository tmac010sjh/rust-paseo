//! PRD: docs/prd/rp-7c-catalog-waves.md. Real native catalog actors, offline peers only.
#![cfg(target_os = "linux")]

use std::{
    fs,
    future::poll_fn,
    os::unix::{fs::PermissionsExt, net::UnixDatagram},
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::Poll,
    time::{Duration, Instant},
};

use paseo_protocol::ListProviderModelsResponsePayloadModelsItem as Model;
use paseo_providers::{
    ProviderError, ProviderKind, ProviderLimits, SessionSpec, Singleflight, discover_native_catalog,
};
use rustix::{
    io::Errno,
    process::{Pid, test_kill_process},
};
use tempfile::TempDir;
use tokio::{
    sync::{Barrier, watch},
    task::{JoinSet, spawn_blocking},
    time::timeout,
};

// The side channel gates the real handshake, not the loader future. A descendant
// keeps the pipes open until the process-group actor terminates and reaps it.
const PEER: &str = r#"#!/usr/bin/python3 -I
import json, os, signal, socket, sys

signal.alarm(20)
gen = int(os.environ['GEN'])
with open('starts', 'a') as log:
    print(gen, file=log)
init = json.loads(input())
codex = sys.argv[1:] == ['app-server']
if codex:
    assert init['method'] == 'initialize'
else:
    assert init['request']['subtype'] == 'initialize'
helper = os.fork()
if not helper:
    signal.alarm(20)
    signal.pause()
    os._exit(0)
gate = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
gate.bind(f'gate-{gen}')
gate.sendto(json.dumps([gen, os.getpid(), helper]).encode(), 'ready')

def send(frame):
    print(json.dumps(frame), flush=True)

model = f'offline-{gen}'
if gate.recv(16) == b'fail':
    send({'type': 'invalid-catalog'})
elif codex:
    send({'id': init['id'], 'result': {}})
    assert json.loads(input())['method'] == 'initialized'
    for method, result in [('model/list', {'data': [{'id': model}]}),
                           ('getUserSavedConfig', {'config': {}}), ('config/read', {'config': {}})]:
        req = json.loads(input())
        assert req['method'] == method
        send({'id': req['id'], 'result': result})
else:
    send({'type': 'control_response', 'response': {'subtype': 'success',
          'request_id': init['request_id'], 'response': {
          'models': [{'value': model, 'displayName': model}]}}})
signal.pause()
"#;

const WAITERS: usize = 32;
type Reply = Result<Arc<Vec<Model>>, ProviderError>;
type Wave = JoinSet<Reply>;

// As in provider_catalog.rs, each key has one cache and each load a fresh session.
struct Key {
    name: &'static str,
    home: TempDir,
    ready: UnixDatagram,
    loads: AtomicUsize,
    cache: Singleflight<Vec<Model>>,
}

impl Key {
    fn new(name: &'static str) -> Arc<Self> {
        let home = tempfile::tempdir().unwrap();
        let peer = home.path().join("peer");
        fs::write(&peer, PEER).unwrap();
        fs::set_permissions(peer, fs::Permissions::from_mode(0o700)).unwrap();
        let ready = UnixDatagram::bind(home.path().join("ready")).unwrap();
        ready
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let limits = ProviderLimits::default();
        Arc::new(Self {
            name,
            home,
            ready,
            loads: AtomicUsize::new(0),
            cache: Singleflight::new(limits.catalog_ttl, limits.catalog_error_ttl),
        })
    }

    async fn query(self: &Arc<Self>, since: Option<Instant>) -> Reply {
        let key = self.clone();
        self.cache
            .get_or_refresh_since(since, move || async move {
                let generation = key.loads.fetch_add(1, Ordering::SeqCst) + 1;
                let home = key.home.path();
                let mut spec = SessionSpec::new(
                    ProviderKind::try_from(key.name).unwrap(),
                    home.join("peer"),
                    home,
                );
                spec.env.insert("HOME".into(), home.display().to_string());
                spec.env.insert("GEN".into(), generation.to_string());
                let (_stop, stopping) = watch::channel(false);
                discover_native_catalog(spec, ProviderLimits::default(), stopping).await
            })
            .await
    }

    async fn wave(self: &Arc<Self>, since: Option<Instant>) -> Wave {
        let barrier = Arc::new(Barrier::new(WAITERS + 1));
        let mut wave = Wave::new();
        for _ in 0..WAITERS {
            let (key, barrier) = (self.clone(), barrier.clone());
            wave.spawn(async move {
                barrier.wait().await;
                // A start barrier alone allows aborting tasks before they have
                // joined the flight. Require a pending first poll from every caller.
                let mut query = pin!(key.query(since));
                poll_fn(|cx| {
                    assert!(query.as_mut().poll(cx).is_pending(), "unexpected cache hit");
                    Poll::Ready(())
                })
                .await;
                barrier.wait().await;
                query.await
            });
        }
        barrier.wait().await;
        barrier.wait().await;
        wave
    }

    async fn started(&self, generation: usize) -> [Pid; 2] {
        let ready = self.ready.try_clone().unwrap();
        let (actual, leader, helper): (usize, i32, i32) = spawn_blocking(move || {
            let mut buf = [0; 128];
            let n = ready
                .recv(&mut buf)
                .expect("offline peer did not reach initialize");
            serde_json::from_slice(&buf[..n]).unwrap()
        })
        .await
        .unwrap();
        assert_eq!(actual, generation);
        self.assert_counts(generation);
        [leader, helper].map(|pid| Pid::from_raw(pid).unwrap())
    }

    fn assert_counts(&self, generation: usize) {
        assert_eq!(
            self.loads.load(Ordering::SeqCst),
            generation,
            "{} loads",
            self.name
        );
        let starts = fs::read_to_string(self.home.path().join("starts")).unwrap();
        assert!(
            starts
                .lines()
                .map(|row| row.parse::<usize>().unwrap())
                .eq(1..=generation),
            "{} process starts: {starts:?}",
            self.name
        );
    }

    async fn finish(
        self: &Arc<Self>,
        generation: usize,
        pids: [Pid; 2],
        mut wave: Wave,
        fail: bool,
    ) -> Reply {
        self.assert_counts(generation);
        for pid in pids {
            test_kill_process(pid).expect("waiter cancellation killed shared work");
        }
        let gate = self.home.path().join(format!("gate-{generation}"));
        self.ready
            .send_to(if fail { b"fail" } else { b"ok" }, gate)
            .unwrap();
        let first = wave.join_next().await.unwrap().unwrap();
        for pid in pids {
            // Signal 0 still sees a zombie, so disappearance also checks reaping.
            assert_eq!(test_kill_process(pid), Err(Errno::SRCH), "unreaped {pid:?}");
        }
        if fail {
            // Actor failure notification and closing the result channel can race.
            assert!(
                matches!(
                    first,
                    Err(ProviderError::InvalidFrame | ProviderError::TaskStopped)
                ),
                "{first:?}"
            );
        } else {
            let models = first.as_ref().unwrap();
            assert_eq!(models.len(), 1);
            assert_eq!(models[0].provider, self.name);
            assert_eq!(models[0].id, format!("offline-{generation}"));
        }
        while let Some(result) = wave.join_next().await {
            assert_shared(&first, result.unwrap());
        }
        assert_shared(&first, self.query(None).await);
        self.assert_counts(generation);
        first
    }
}

fn assert_shared(expected: &Reply, actual: Reply) {
    match (expected, actual) {
        (Ok(a), Ok(b)) => assert!(Arc::ptr_eq(a, &b)),
        (Err(a), Err(b)) => assert_eq!(*a, b),
        pair => panic!("different catalog outcomes: {pair:?}"),
    }
}

async fn cancel_all(mut wave: Wave) {
    wave.abort_all();
    while let Some(result) = wave.join_next().await {
        assert!(result.unwrap_err().is_cancelled());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn all_waiters_can_repeatedly_cancel_and_reenter_across_providers() {
    timeout(Duration::from_secs(12), async {
        let (claude, codex) = (Key::new("claude"), Key::new("codex"));
        let (mut a, mut b) = tokio::join!(claude.wave(None), codex.wave(None));
        let (claude_pids, codex_pids) = tokio::join!(claude.started(1), codex.started(1));
        for _ in 0..3 {
            tokio::join!(cancel_all(a), cancel_all(b));
            (a, b) = tokio::join!(claude.wave(None), codex.wave(Some(Instant::now())));
        }
        // Codex must finish and serve its cache while Claude is still gated.
        codex.finish(1, codex_pids, b, false).await.unwrap();
        claude.finish(1, claude_pids, a, false).await.unwrap();
    })
    .await
    .expect("independent catalog waves stalled");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_refresh_is_cached_until_a_new_forced_wave_recovers() {
    timeout(Duration::from_secs(12), async {
        let key = Key::new("claude");
        for generation in 1..=3 {
            let since = Instant::now();
            let mut wave = key.wave(Some(since)).await;
            let pids = key.started(generation).await;
            if generation == 3 {
                cancel_all(wave).await;
                wave = key.wave(Some(Instant::now())).await;
            }
            let result = key.finish(generation, pids, wave, generation == 2).await;
            // Late callers with the original fence must not start another process.
            assert_shared(&result, key.query(Some(since)).await);
            key.assert_counts(generation);
        }
    })
    .await
    .expect("forced refresh stalled");
}
