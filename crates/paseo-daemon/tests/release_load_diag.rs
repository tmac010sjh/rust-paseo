//! rp-13n: exercise the failed rp-13e package with the repository's offline Pi driver.
//! Keep this separate from the formal native release gates and shared benchmark code.
#![cfg(all(target_os = "linux", target_arch = "aarch64"))]

use serde_json::Value;
use std::{
    env, fs,
    path::{Path, PathBuf},
    process::Command,
};

// Reuse the real WS/CLI validators, open-loop scheduler and per-reader sequence
// checks. Keeping the phase boundaries here avoids changing the release driver.
const DRIVER: &str = r#"
import asyncio, hashlib, http.client, json, os, signal, sys, tempfile, time
from collections import Counter
from pathlib import Path
from benchlib.integrity import StreamIntegrity
from benchlib.load import offer_load
from benchlib.model import BenchConfig, OPERATIONS, StreamStats, percentile
from benchlib.real import operation_request
from benchlib.release import ReleaseTarget, validate_load_rpc, validate_timeline_items
from benchlib.websocket import local_endpoint

# package_binary_sha256 from the failed rp-13e local-arm64 reports.
releases = {
    '859c06202884b2b3642a6629d926ba2c6fd3fc3c5b104272c85a3ed161cf026f': 'fded2234',
    '5f1cf1911469b350218a766611004c13b005508ecf68d4f0b5544772e9b36317': '5757e964',
    '89579e1bf5eff89ab190467e97cf5051362090b8b54a0d632c938dbc13bce776': '3bed3374',
    # 561011b5: scripts/qualification/load/evidence/local-arm64-a47f7438.json
    'c0afaf5730969bb9b17a53091a8ffbbce11ff2bf3d25e8644ec5f0238eb9fde3': 'a47f7438',
}
config = BenchConfig(duration=5, idle_seconds=0.5)
mode = sys.argv[2]
report = dict(mode=mode, eligible=False, config=config.to_dict(), phases={}, requests={}, streams={})
phase = 'startup'
samples = []
timeline_samples = []
pauses = [0] * config.connections
integrity = StreamIntegrity(config)

def io_pressure():
    # Linux PSI reports the percentage of time with at least one I/O stall.
    try:
        for line in Path('/proc/pressure/io').read_text().splitlines():
            if line.startswith('some '):
                return float(dict(kv.split('=') for kv in line.split()[1:])['avg10'])
    except OSError:  # Kernels without readable PSI still use the disk probe.
        return None

def wait_for_disk():
    # The queue releases its build slot before running tests. Avoid launching
    # into a write burst from the next build. No daemon has started yet.
    started = time.monotonic()
    deadline = started + 300
    stats = report['preflight'] = dict(busy_checks=0, syncs=0, max_sync_ms=0, consecutive=0)
    with tempfile.TemporaryFile(dir=Path(sys.argv[1]).parent) as probe:
        while time.monotonic() < deadline:
            pressure = stats['io_some_avg10'] = io_pressure()
            if pressure is not None and pressure >= 20:
                stats['busy_checks'] += 1
                stats['consecutive'] = 0
                time.sleep(max(0, min(2, deadline - time.monotonic())))
                continue
            before = time.monotonic()
            probe.write(bytes(4096))
            probe.flush()
            os.fdatasync(probe.fileno())
            elapsed = time.monotonic() - before
            stats['syncs'] += 1
            stats['max_sync_ms'] = max(stats['max_sync_ms'], round(1000 * elapsed, 1))
            # A single sync should fit in one 20 Hz producer interval.
            stats['consecutive'] = stats['consecutive'] + 1 if elapsed < 1 / config.stream_hz else 0
            if stats['consecutive'] == 10:
                break
            time.sleep(.2)
    stats['wait_s'] = round(time.monotonic() - started, 2)
    if stats['consecutive'] < 10 or time.monotonic() >= deadline:
        raise TimeoutError('disk contention before launch')

def pipe_wait(pid):
    # A peer publishes its heartbeat only after flushing the event to stdout.
    # Do not log task IDs or raw wait channels. Hidden channels read as 0.
    try:
        tasks = Path(f'/proc/{pid}/task')
        waits = [path.read_text().strip() for path in tasks.glob('*/wchan')]
        if any('pipe_write' in wait for wait in waits):
            return True
        return False if waits and all(wait not in ('', '0') for wait in waits) else None
    except OSError:
        return None

class ObservedTarget(ReleaseTarget):
    def source_diagnostics(self):
        # Reuse the shared monitor's exact sample, including transient failures
        # that have recovered by the time we ask the sources to stop.
        rows = super().source_diagnostics()
        if phase in ('warmup', 'mixed', 'fanout', 'writers') and 'first_unhealthy' not in report:
            for index, row in rows.items():
                if row['healthy'] and row['phase'] == 'emitting':
                    continue
                fault = report['first_unhealthy'] = dict(index=int(index), window=phase,
                    **{k: row.get(k) for k in ('phase', 'thread_alive', 'process_alive',
                                               'state_age_ms', 'emitted', 'error_code')})
                if row.get('process_alive'):
                    fault['pipe_write'] = pipe_wait(self.prompt_pids[int(index)])
                if timeline_samples:
                    label, sample = timeline_samples[-1]
                    fault.update(append_window=label,
                                 sample_age_ms=round(1000*(time.monotonic()-sample['t']), 1),
                                 inflight=sample['timelineDurableAppendInflight'],
                                 committed=sample['timelineDurableAppendCommitted'],
                                 max_wait_ms=sample['timelineDurableAppendWaitMsMax'])
                break
        return rows

target = ObservedTarget('rust', rust_executable=sys.argv[1])

# Use a fresh direct loopback connection. Never follow redirects or use proxies.
def diagnostics(path):
    host, port = local_endpoint(target.endpoint)
    conn = http.client.HTTPConnection(host, port, timeout=0.5)
    try:
        conn.request('GET', path, headers={'Authorization': 'Bearer ' + target.token})
        response = conn.getresponse()
        if response.status != 200:
            raise OSError('diagnostics unavailable')
        return json.loads(response.read(65536))
    finally:
        conn.close()

def snapshot():
    data = diagnostics('/diagnostics')
    status = Path(f'/proc/{target.pid}/status').read_text().splitlines()
    anon = next(int(line.split()[1]) for line in status if line.startswith('RssAnon:'))
    return dict(queue=data['runtime']['queueDepth'], sessions=data['health']['activeSessions'],
                connections=data['health']['activeConnections'], fds=data['process']['openFileDescriptors'],
                rss=round(data['process']['rssBytes'] / 2**20, 3), anon=round(anon / 1024, 3))

def timeline_snapshot():
    data = diagnostics('/diagnostics/timeline')
    fields = ('timelineAgents', 'timelineRetainedBytes', 'projectionEncodedBytes',
              'timelineBroadcastPendingEvents', 'timelineDurableAppendInflight',
              'timelineDurableAppendCommitted', 'timelineDurableAppendFailures',
              'timelineDurableAppendWaitMsTotal', 'timelineDurableAppendWaitMsMax')
    if any(type(data[k]) is not int or data[k] < 0 for k in fields):
        raise ValueError('invalid timeline counters')
    return {k: data[k] for k in fields}

async def observe():
    next_timeline = 0
    while True:
        started, label = time.monotonic(), phase
        try:
            row = await asyncio.to_thread(snapshot)
            if label == phase:
                # A closed reader can retain an EOF sentinel in its event queue.
                row['client_events'] = sum(s.events.qsize() for s in target.sessions
                                           if not s.reader_task.done())
                row['t'] = time.monotonic()
                samples.append((label, row))
                # Serialize the two probes so only one observer socket is counted.
                if report['revision'] != 'fded2234' and row['t'] >= next_timeline:
                    next_timeline = row['t'] + .2
                    counters = await asyncio.to_thread(timeline_snapshot)
                    if label == phase:
                        counters['t'] = time.monotonic()
                        timeline_samples.append((label, counters))
        except OSError:
            report['sample_errors'] += 1
        await asyncio.sleep(max(0, started + 0.020 - time.monotonic()))

def summarize(series):
    phases = {}
    for label in dict.fromkeys(name for name, _ in series):
        rows = [r for name, r in series if name == label]
        gaps = [1000*(b['t'] - a['t']) for a,b in zip(rows, rows[1:])]
        summary = dict(samples=len(rows), max_gap_ms=round(max(gaps, default=0), 1))
        for key in rows[0]:
            if key == 't':
                continue
            values = [r[key] for r in rows]
            summary[key] = [values[0], max(values), values[-1]]
        phases[label] = summary
    return phases

async def consume(index, session):
    # Count the shared driver's one-second silence deadline without abandoning
    # the reader. A late event must still reconcile with its source on drain.
    try:
        while True:
            try:
                event = await asyncio.wait_for(session.next_event(), 1)
            except asyncio.TimeoutError:
                pauses[index] += 1
                continue
            integrity.observe(index, event)
            if phase in windows:
                windows[phase].observe(index, index % config.agents, event)
    except (RuntimeError, OSError, ValueError) as error:
        if not (target.stop_requested and str(error) == 'provider_stream_ended'):
            integrity.error(index, str(error))

windows = {name: StreamStats(config.payload_bytes) for name in ('mixed','fanout')}

def request_summary(bucket):
    total, service = bucket.latency_ms, bucket.service_ms
    lag = [a - b for a, b in zip(total, service, strict=True)]
    def p99(values):
        return round(percentile(values, .99), 3) if values else None
    result = dict(offered=bucket.offered, ok=bucket.succeeded,
                  failures=dict(bucket.error_codes), p99_ms=p99(total),
                  service_p99_ms=p99(service), dispatch_p99_ms=p99(lag))
    if total:
        # Nearest rank selects an actual request. Match before rounding to
        # avoid combining times from two different requests at the tail.
        index = total.index(percentile(total, .99))
        result['at_p99_ms'] = dict(dispatch=round(lag[index], 3),
                                   service=round(service[index], 3))
    return result

class ObservedRequests:
    # RPCs share the socket with the stream. A terminal reader failure can
    # reject many later RPCs before the daemon receives another frame.
    def __init__(self, client):
        self.client = client
        self.errors = Counter()

    async def request(self, operation, agent):
        socket = self.client.session
        failed = socket.failed is not None
        try:
            return await self.client.request(operation, agent)
        except asyncio.TimeoutError:
            raise  # The scheduler accounts for timeouts separately.
        except (RuntimeError, OSError, ValueError):
            state = ('already_failed' if failed else
                     'failed_during_call' if socket.failed is not None else 'still_open')
            self.errors[state] += 1
            raise

async def queries(label, sessions, seconds):
    global phase
    observed = [ObservedRequests(s) for s in sessions]
    phase = label
    stats, elapsed = await offer_load(target, observed, config, seconds)
    result = {'seconds': round(elapsed, 3)}
    result['ws_errors_by_reader'] = {str(i): s.errors for i, s in enumerate(observed) if s.errors}
    if sum(s.errors.total() for s in observed) != stats['persistent'].errors:
        raise ValueError('ws_error_count_mismatch')
    for family in ('persistent','cli'):
        for op in OPERATIONS:
            key = family + '.' + op
            result[key] = request_summary(stats[key])
    report['requests'][label] = result

def emitting_sources():
    return sum(row['healthy'] is True and row['phase'] == 'emitting'
               for row in target.source_diagnostics().values())

def check_before_stop():
    # metadata() would synchronously hash both roles of the single executable
    # while peers keep writing and the event loop cannot service readers.
    started = time.monotonic()
    report['source_failures'] = len(target.source_failures)
    report['emitting_at_stop'] = emitting_sources()
    report['healthy'] = report['emitting_at_stop'] == config.agents and not target.source_failures
    report['source_check_ms'] = round(1000*(time.monotonic()-started), 1)

async def writer_tail(i, agent):
    payload = await target.control.request(operation_request('logs', agent), timeout=config.timeout)
    validate_load_rpc('logs', payload, agent)
    items = [row['item'] for row in payload['entries']]
    validate_timeline_items(items, i, config.payload_bytes)
    if len(items) == 1 and items[0]['type'] == 'user_message':
        return 0
    # A projected assistant message may contain several adjacent records.
    text = items[-1]['text']
    decoder, offset = json.JSONDecoder(), 0
    while offset < len(text):
        record, offset = decoder.raw_decode(text, offset)
    return record['seq']

async def writes_only(tasks):
    # Keep the control WS, with no subscriptions or load queries. Check every
    # timeline only after cooldown so the reads cannot influence its RSS.
    global phase
    phase = 'first_events'
    await target.begin_streams()
    phase = 'writers'
    monitor = asyncio.create_task(target.monitor_sources())
    tasks.append(monitor)
    await asyncio.sleep(8)
    monitor.cancel()
    check_before_stop()
    phase = 'writer_stop'
    stop = target.root / '.stream-stop.tmp'
    stop.write_text('stop')
    stop.replace(target.root / 'stream-stop')
    async with asyncio.timeout(5):
        while not all(row['phase'] == 'stopped' for row in target.source_diagnostics().values()):
            await asyncio.sleep(.05)
    phase = 'cooldown'
    await asyncio.sleep(3)
    phase = 'check_tails'
    emitted = report['emitted'] = {k: v['emitted'] for k, v in target.source_diagnostics().items()}
    last = report['last'] = {}
    # A peer's stop acknowledgement does not fence the daemon's timeline writer.
    # Keep all validation reads outside the fixed three-second RSS window.
    started = time.monotonic()
    check = report['writer_check'] = dict(rounds=0)
    async with asyncio.timeout(10):
        while True:
            for i, agent in enumerate(target.agent_ids):
                key = str(i)
                if last.get(key) == emitted[key]:
                    continue
                seq = await writer_tail(i, agent)
                if not last.get(key, 0) <= seq <= emitted[key]:
                    raise ValueError('invalid_writer_progress')
                last[key] = seq
            check['rounds'] += 1
            check['remaining'] = sum(n - last[k] for k, n in emitted.items())
            check['elapsed_ms'] = round(1000*(time.monotonic()-started), 1)
            if check['rounds'] == 1:
                check.update(first=last.copy(), at_first=check['remaining'],
                             first_ms=check['elapsed_ms'])
            if not check['remaining']:
                break
            phase = 'late_writes'
            await asyncio.sleep(.5)

async def drain_readers():
    global phase
    at_stop = integrity.last.copy()
    started = time.monotonic()
    drain = await target.stop_streams(integrity)
    report['stopped'] = drain['provider_sources_stopped']
    report['drained'] = drain['all_subscription_events_drained']
    report['emitted'] = drain['final_source_emitted']
    if report['stopped']:
        # Only the stopped peers publish definitive counts. Their running
        # counters can be a second old, even when readers are up to date.
        def pending(last):
            return sum(max(0, report['emitted'][str(i % config.agents)] - last.get(i, 0))
                       for i in range(config.connections))

        timing = report['drain'] = dict(at_stop=pending(at_stop),
            at_return=pending(integrity.last), elapsed_ms=round(1000*(time.monotonic()-started), 1))
        if timing['at_return']:
            # Observe late records separately. Never turn a failed drain into a pass.
            phase = 'late_delivery'
            deadline = time.monotonic() + 10
            while pending(integrity.last) and time.monotonic() < deadline:
                await asyncio.sleep(.05)
        timing['at_close'] = pending(integrity.last)
        timing['observed_ms'] = round(1000*(time.monotonic()-started), 1)
    report['last'] = {str(i): seq for i, seq in integrity.last.items()}

async def exercise(tasks):
    global phase
    await target.start(config)
    report['sample_errors'] = 0
    phase = 'idle'
    tasks.append(asyncio.create_task(observe()))
    await asyncio.sleep(config.idle_seconds)
    if mode == 'writers':
        return await writes_only(tasks)
    phase = 'setup'
    for _ in range(config.cold_runs):
        await asyncio.wait_for(target.cold_start(), config.timeout)
    sessions = [await target.connect(i % config.agents) for i in range(config.connections)]
    await queries('queries', sessions, 2)
    phase = 'first_events'
    await target.begin_streams()
    integrity.started = time.monotonic()
    readers = [asyncio.create_task(consume(i,s)) for i,s in enumerate(sessions)]
    tasks.extend(readers)
    if not await integrity.wait_first():
        raise RuntimeError('invalid first events')
    monitor = asyncio.create_task(target.monitor_sources())
    tasks.append(monitor)
    await queries('warmup', sessions, config.warmup)
    await queries('mixed', sessions, config.duration)
    phase = 'fanout'
    report['active_sources'] = emitting_sources()
    await asyncio.sleep(3)
    monitor.cancel()
    for name, stats in windows.items():
        report['streams'][name] = stats.report(config)
    report['pauses_1s'] = pauses.copy()
    check_before_stop()
    phase = 'drain'
    await drain_readers()
    phase = 'closing'
    for reader in readers:
        reader.cancel()
    await asyncio.gather(*readers, return_exceptions=True)
    report['streams']['total'] = integrity.stats.report(config)
    await target.close_subscriptions()
    phase = 'cooldown'
    await asyncio.sleep(3)

async def main():
    tasks = []
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, asyncio.current_task().cancel)
    try:
        async with asyncio.timeout(100):
            await exercise(tasks)
            metadata = target.metadata()
            report['unchanged'] = (metadata['release_artifacts_unchanged'] and
                set(metadata['release_artifacts_sha256'].values()) == {digest})
            report['peer_sha256'] = target.peer_hash
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await target.stop()  # also checks every recorded Pi peer PID is gone
        report['reaped'] = target.process is not None and target.process.returncode is not None
        report['root_removed'] = target.root is not None and not target.root.exists()
        report['peers_reaped'] = len(target.peer_pids)
        report['phases'] = summarize(samples)
        if mode == 'mixed':
            report['reader_errors'] = {str(i): codes for i, codes in integrity.failures.items() if codes}
        if timeline_samples:
            report['timeline'] = summarize(timeline_samples)
    for task in tasks:
        if not task.cancelled():
            task.result()

try:
    digest = hashlib.sha256(target.rust_executable.read_bytes()).hexdigest()
    if digest not in releases:
        phase = 'unrecognized_package_digest'
        raise ValueError('unexpected historical executable')
    report['revision'] = releases[digest]
    phase = 'disk_preflight'
    wait_for_disk()
    phase = 'startup'
    asyncio.run(main())
except BaseException as error:
    report['failure'] = [phase, target.stage, type(error).__name__]
    sys.exit(1)
finally:
    print(json.dumps(report, allow_nan=False), flush=True)
"#;

#[test]
fn release_diagnostic_rejects_unpinned_package_before_startup() {
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap();
    let temporary = tempfile::tempdir().unwrap();
    let binary = temporary.path().join("unrecognized-rust-paseo");
    fs::write(&binary, b"unrecognized release sample").unwrap();

    let output = Command::new("python3")
        .current_dir(repo.join("scripts"))
        .args(["-B", "-c", DRIVER])
        .arg(&binary)
        .arg("mixed")
        .env("TMPDIR", temporary.path())
        .env_remove("PYTHONPATH")
        .output()
        .expect("run isolated release diagnostic guard");

    assert!(!output.status.success());
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["failure"][0], "unrecognized_package_digest");
    assert_eq!(report["failure"][1], "not_started");
    assert_eq!(report["failure"][2], "ValueError");
    assert_eq!(report["eligible"], false);
    assert!(report["phases"].as_object().unwrap().is_empty());
    assert!(report.get("preflight").is_none());
}

#[test]
#[ignore = "requires a pinned historical Linux ARM64 package via RP13N_BINARY"]
fn release_profile_records_rpc_stream_queue_and_disconnect_rss_evidence() {
    let binary = env::var_os("RP13N_BINARY")
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
        .expect("set RP13N_BINARY to a pinned historical rp-13e release executable");
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap();
    // Pin one private copy before either driver checks its digest or starts a process.
    let temporary = tempfile::tempdir_in(&repo).unwrap();
    fs::copy(binary, temporary.path().join("rust-paseo")).unwrap();
    let data = run_diagnostic(&repo, temporary.path(), "mixed");
    let writers = run_diagnostic(&repo, temporary.path(), "writers");
    temporary.close().unwrap();
    check_mixed(&data);
    assert_eq!(writers["revision"], data["revision"]);
    assert_eq!(writers["peer_sha256"], data["peer_sha256"]);
    assert_eq!(writers["phases"]["writers"]["sessions"][1], 1);
    assert_eq!(writers["writer_check"]["remaining"], 0);
    assert_eq!(writers["emitted"], writers["last"]);
}

fn run_diagnostic(repo: &Path, temporary: &Path, mode: &str) -> Value {
    let output = Command::new("python3")
        .current_dir(repo.join("scripts"))
        .args(["-B", "-c", DRIVER])
        .arg(temporary.join("rust-paseo"))
        .arg(mode)
        .env("TMPDIR", temporary)
        .env_remove("PYTHONPATH")
        .output()
        .expect("run isolated release diagnostic");
    let data: Value = serde_json::from_slice(&output.stdout).expect("numeric diagnostic report");
    eprintln!("rp-13n short evidence {data}");
    assert!(
        output.status.success(),
        "diagnostic failed at {}, preflight {}",
        data["failure"],
        data["preflight"]
    );
    assert_eq!(data["eligible"], false);
    assert_eq!(
        data["healthy"], true,
        "{mode}: first unhealthy {}, monitor failures {}, emitting at stop {}, drain {}",
        data["first_unhealthy"], data["source_failures"], data["emitting_at_stop"], data["drain"]
    );
    for key in ["unchanged", "reaped", "root_removed"] {
        assert_eq!(data[key], true, "{key}");
    }
    assert_eq!(data["emitted"].as_object().unwrap().len(), 10);
    for i in 0..10 {
        assert!(data["emitted"][i.to_string()].as_u64().unwrap() > 0);
    }
    assert!(data["peers_reaped"].as_u64().unwrap() >= 10);
    for (key, expected) in [("connections", 50), ("agents", 10), ("payload_bytes", 128)] {
        assert_eq!(data["config"][key], expected);
    }
    for (key, expected) in [
        ("short_rate", 20.),
        ("stream_hz", 20.),
        ("request_rate", 1.),
    ] {
        assert_eq!(data["config"][key], expected);
    }
    let phases = &data["phases"];
    let labels: &[&str] = if mode == "mixed" {
        &["idle", "queries", "mixed", "fanout", "cooldown"]
    } else {
        &["idle", "writers", "cooldown"]
    };
    for &label in labels {
        assert!(phases[label]["samples"].as_u64().unwrap() >= 2, "{label}");
        assert!(phases[label]["queue"][1].is_u64());
        assert!(phases[label]["rss"][2].as_f64().unwrap() > 0.);
    }
    assert_eq!(phases["cooldown"]["sessions"][2], 1); // control socket
    assert_eq!(phases["cooldown"]["queue"][2], 0);
    if data["revision"] != "fded2234" {
        let timeline = &data["timeline"];
        for label in [mode, "cooldown"] {
            assert!(timeline[label]["samples"].as_u64().unwrap() >= 2, "{label}");
        }
        assert!(timeline[mode]["timelineRetainedBytes"][1].as_u64().unwrap() > 0);
        assert_eq!(timeline["cooldown"]["timelineDurableAppendFailures"][2], 0);
    }
    data
}

fn check_mixed(data: &Value) {
    assert!(data["reader_errors"].as_object().unwrap().is_empty());
    assert_eq!(data["active_sources"], 10, "{}", data["first_unhealthy"]);
    assert_eq!(data["stopped"], true);
    assert_eq!(
        data["drained"], true,
        "shared drain failed: {}",
        data["drain"]
    );
    assert_eq!(data["drain"]["at_return"], 0);
    assert_eq!(data["drain"]["at_close"], 0);
    assert!(data["phases"]["mixed"]["sessions"][1].as_u64().unwrap() >= 51);
    for (label, seconds) in [("queries", 2_u64), ("warmup", 5), ("mixed", 5)] {
        let errors = &data["requests"][label]["ws_errors_by_reader"];
        assert!(errors.as_object().unwrap().is_empty(), "{label}: {errors}");
        for (family, rate) in [("persistent", 50_u64), ("cli", 20)] {
            let mut count = 0_u64;
            for op in ["logs", "inspect", "project_ls", "workspace_ls"] {
                let bucket = &data["requests"][label][format!("{family}.{op}")];
                assert_eq!(bucket["offered"], bucket["ok"], "{label} {family}.{op}");
                let total = bucket["p99_ms"].as_f64().unwrap();
                let pair = &bucket["at_p99_ms"];
                let dispatch = pair["dispatch"].as_f64().unwrap();
                let service = pair["service"].as_f64().unwrap();
                // A split rounded separately to microseconds can differ by one.
                assert!(
                    (total - dispatch - service).abs() < 0.0011,
                    "{label} {family}.{op}: {bucket}"
                );
                count += bucket["offered"].as_u64().unwrap();
            }
            assert_eq!(count, seconds * rate);
        }
    }
    for label in ["mixed", "fanout", "total"] {
        let stream = &data["streams"][label];
        for key in ["gaps", "duplicates", "out_of_order", "invalid", "errors"] {
            assert_eq!(stream[key], 0, "{label} {key}");
        }
        for i in 0..50 {
            let n = stream["by_connection"][i.to_string()].as_u64().unwrap();
            assert!(n > 0, "{label} reader {i}");
            if label == "total" {
                assert_eq!(data["emitted"][(i % 10).to_string()], n);
                assert_eq!(data["last"][i.to_string()], n);
            }
        }
    }
}
