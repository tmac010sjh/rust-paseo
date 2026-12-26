"""Open-loop scheduling: count every offered request, including saturation."""

import asyncio
from contextlib import nullcontext
import heapq
import math
import os
import platform
import time

from .cpu import OwnedTreeSampler, account_trace
from .cpu_lifecycle import summarize_collector_usage, summarize_lifecycle_reports
from .integrity import StreamIntegrity
from .model import OPERATIONS, RequestStats, StreamStats
from .process import ResourceGroupMonitor, ResourceMonitor, daemon_intervals, sample_proc
from .rss_live import RssSeriesWriter, wait_phase
from .tree_clock import clock_report


class TreeResourceMonitor:
    """Async procfs sampler for the owned daemon tree."""

    def __init__(self, pid, interval=0.05):
        self.pid = pid
        self.interval = interval
        self.sampler = None
        self.missing = 0
        self.task = None

    def sample(self):
        if self.sampler is None:
            root = sample_proc(self.pid)
            if root is None:
                self.missing += 1
                return
            self.sampler = OwnedTreeSampler(self.pid, root.start_ticks)
        try:
            self.sampler.sample()
        except (OSError, ValueError):
            self.missing += 1

    async def _run(self):
        while True:
            await asyncio.sleep(self.interval)
            self.sample()

    async def __aenter__(self):
        self.sample()
        self.task = asyncio.create_task(self._run())
        return self

    async def __aexit__(self, *_):
        self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)
        self.sample()

    def report(self):
        if self.sampler is None or len(self.sampler.snapshots) < 2:
            return {
                'scope': 'owned_daemon_tree', 'complete': False,
                'issues': ['root_identity_unavailable'], 'samples': 0,
                'missing_samples': self.missing, 'cpu_mean_pct': None,
                'user_cpu_mean_pct': None, 'system_cpu_mean_pct': None,
                'rss_max_mib': None, 'vmhwm_mib': None,
            }
        try:
            scope = account_trace(self.sampler.trace())['daemon_tree']
        except (OSError, ValueError, KeyError):
            return {
                'scope': 'owned_daemon_tree', 'complete': False,
                'issues': ['tree_accounting_failed'], 'samples': len(self.sampler.snapshots),
                'missing_samples': self.missing, 'cpu_mean_pct': None,
                'user_cpu_mean_pct': None, 'system_cpu_mean_pct': None,
                'rss_max_mib': None, 'vmhwm_mib': None,
            }
        # account_trace only sees the snapshots that reached the sampler.
        if self.missing:
            scope['issues']['sample_not_recorded'] = self.missing
            scope['complete'] = False
            scope['cpu_mean_pct'] = None
        scope.update({
            'scope': 'owned_daemon_tree',
            'samples': len(self.sampler.snapshots),
            'missing_samples': self.missing + sum(
                not snapshot['complete'] for snapshot in self.sampler.snapshots),
        })
        return scope


class MeasuredStreams(StreamStats):
    """A late RPC must not make up a missing delta by extending the stream window."""

    def __init__(self, config, start, now, profile=None):
        super().__init__(config.payload_bytes)
        self.deadline = start + config.duration
        self.now = now
        self.request_drain_events = 0
        self.intervals = profile.start_workload(start, config.duration) if profile else None

    def observe(self, connection, agent, event):
        now = self.now()
        if now < self.deadline:
            invalid = self.invalid
            super().observe(connection, agent, event)
            if self.intervals is not None and self.invalid == invalid:
                self.intervals.delivered(now)
        else:
            self.request_drain_events += 1

    def report(self, config):
        return {**super().report(config), 'request_drain_events': self.request_drain_events}


async def next_after_startup(session, timeout, on_timeout):
    # Fail every expired read, but do not abandon the shared WS and its RPCs.
    # An exception from the session itself is terminal, not a reason to spin.
    loop = asyncio.get_running_loop()
    while True:
        deadline = asyncio.timeout(timeout)
        try:
            async with deadline:
                event = await session.next_event()
        except asyncio.TimeoutError:
            if not deadline.expired():
                raise
            on_timeout()
            continue
        # A synchronous read or a stalled event loop can beat the timeout
        # callback after the deadline. Record the miss without dropping data.
        if loop.time() >= deadline.when():
            on_timeout()
        return event


async def offer_load(target, sessions, config, duration, *, start=None):
    loop = asyncio.get_running_loop()
    if start is None:
        start = loop.time()
    stats = {"persistent": RequestStats(), "cli": RequestStats()}
    for operation in OPERATIONS:
        stats[f"persistent.{operation}"] = RequestStats()
        stats[f"cli.{operation}"] = RequestStats()
    inflight = set()
    # A heap of the next arrival for each source is bounded by connection count.
    arrivals = [(i / (config.connections * config.request_rate), "persistent", i, 0)
                for i in range(config.connections)]
    arrivals.append((0.0, "cli", 0, 0))
    heapq.heapify(arrivals)

    async def execute(kind, index, iteration, scheduled, operation, buckets):
        sent = loop.time()
        remaining = scheduled + config.timeout - sent
        phase = 'before_dispatch'
        try:
            if remaining <= 0:
                raise asyncio.TimeoutError
            phase = 'awaiting_result'
            if kind == "persistent":
                call = sessions[index].request(operation, index % config.agents)
            else:
                call = target.cli(operation, iteration % config.agents)
            await asyncio.wait_for(call, remaining)
            completed = loop.time()
            if completed > scheduled + config.timeout:
                # A blocked event loop can delay asyncio's timeout callback too.
                phase = 'late_result'
                raise asyncio.TimeoutError
            for bucket in buckets:
                bucket.success(scheduled, sent, completed)
        except asyncio.TimeoutError:
            for bucket in buckets:
                bucket.failure("timeout", phase=phase)
        except (RuntimeError, OSError, ValueError, ConnectionError):
            for bucket in buckets:
                bucket.failure("request_failed")

    try:
        while arrivals:
            offset, kind, index, iteration = heapq.heappop(arrivals)
            if offset >= duration:
                continue
            scheduled = start + offset
            await asyncio.sleep(max(0, scheduled - loop.time()))
            operation = OPERATIONS[(index + iteration) % len(OPERATIONS)]
            buckets = (stats[kind], stats[f"{kind}.{operation}"])
            for bucket in buckets:
                bucket.offered += 1
            if len(inflight) >= config.max_inflight:
                for bucket in buckets:
                    bucket.failure("overload")
            else:
                task = asyncio.create_task(execute(kind, index, iteration, scheduled,
                                                    operation, buckets))
                inflight.add(task)
                task.add_done_callback(inflight.discard)
            if kind == "persistent":
                next_offset = (index / config.connections + iteration + 1) / config.request_rate
            else:
                next_offset = (iteration + 1) / config.short_rate
            heapq.heappush(arrivals, (next_offset, kind, index, iteration + 1))
        # Maintain the full requested observation window even after the last arrival.
        await asyncio.sleep(max(0, start + duration - loop.time()))
        if inflight:
            await asyncio.gather(*tuple(inflight))
        elapsed = loop.time() - start
        return stats, elapsed
    finally:
        pending = tuple(inflight)
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)


def evaluate(config, requests, streams, resources, alive):
    minimum_events = max(1, math.floor(config.duration * config.stream_hz * 0.9))
    checks = {
        "no_request_failures": all(
            item["offered"] == item["succeeded"] and not item["samples_truncated"]
            for item in requests.values()),
        "all_connections_streaming": all(
            count >= minimum_events for count in streams["by_connection"].values()),
        "streams_intact": not any(streams[key] for key in
                                  ("gaps", "duplicates", "out_of_order", "invalid", "errors")),
        "daemon_alive": alive,
        "resource_samples_complete": all(
            item["samples"] >= 2 and item["missing_samples"] == 0
            for item in (resources["daemon_idle"], resources["daemon_load"])),
    }
    # These numeric checks are informative for fixtures, never performance claims.
    p99s = [requests[f"persistent.{op}"]["latency"]["p99_ms"] for op in OPERATIONS]
    cold = requests["cold_start"]["latency"]["p99_ms"]
    idle = resources["daemon_idle"]["rss_max_mib"]
    thresholds = {
        "persistent_each_operation_p99_lt_50ms": all(p is not None and p < 50 for p in p99s),
        "idle_rss_lt_35mib": idle is not None and idle < 35,
        "cli_cold_p99_lt_15ms": cold is not None and cold < 15,
    }
    return checks, thresholds

def kernel_resource_scope(scopes, window_seconds):
    """Sum observed system time across disjoint benchmark process scopes."""
    if (type(window_seconds) not in (int, float) or not math.isfinite(window_seconds)
            or window_seconds <= 0):
        raise ValueError('invalid_kernel_scope_window')
    complete = True
    system = 0.0
    for scope in scopes:
        if not isinstance(scope, dict) or scope.get('complete') is not True:
            complete = False
        value = scope.get('system_cpu_seconds') if isinstance(scope, dict) else None
        if value is None and isinstance(scope, dict):
            value = scope.get('system_seconds')
        if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
            complete = False
        else:
            system += value
    return {
        'scope': 'owned_daemon_provider_driver_cli_system_time',
        'complete': complete,
        'issues': [] if complete else ['missing_process_system_time'],
        'user_seconds': None,
        'system_seconds': system if complete else None,
        'observed_cpu_seconds': system if complete else None,
        'observed_cpu_pct': 100 * system / window_seconds if complete else None,
        'cpu_mean_pct': 100 * system / window_seconds if complete else None,
        'system_cpu_mean_pct': 100 * system / window_seconds if complete else None,
        'samples': None, 'missing_samples': None,
    }


async def check_stream_tail(target, integrity, report, drain):
    """Keep measured rows even if the post-window replay fails."""
    target.stage = 'reconnect_history'
    try:
        replay = await target.verify_reconnect_history(drain)
    except (RuntimeError, OSError, ValueError, EOFError, TypeError, KeyError):
        replay = {'passed': False, 'error': 'reconnect_history_failed'}
    report['reconnect_history'] = replay
    report['stream_tail'] = drain
    sources = {key: row['source'] for key, row in report['stream_diagnostics']['by_agent'].items()}
    # Source health refers to the live window, not to an intentionally stopped peer.
    report['stream_diagnostics'] = integrity.report(sources)
    cfg = integrity.config
    final = drain['final_source_emitted']
    checks = report['acceptance']['checks']
    checks['subscriptions_drained'] = (
        drain['provider_sources_stopped'] and drain['all_subscription_events_drained']
        and len(drain['pending_client_events']) == cfg.connections
        and not any(drain['pending_client_events'].values())
        and not integrity.stats.errors
        and all(integrity.first.get(i, {}).get('seq') == 1
                and integrity.stats.counts[i] == integrity.last.get(i)
                == final.get(str(i % cfg.agents)) for i in range(cfg.connections)))
    checks['reconnect_history_complete'] = replay['passed']
    checks['full_window_streams'] = all(
        count >= math.floor(cfg.duration * cfg.stream_hz)
        for count in report['streams']['by_connection'].values())
    report['self_test_passed'] = all(checks.values())
    report['acceptance']['passed'] = (report['acceptance']['eligible'] and report['self_test_passed']
                                      and all(report['acceptance']['threshold_checks'].values()))


async def run_benchmark(target, config):
    loop = asyncio.get_running_loop()
    wall_start = loop.time()
    report = None
    consumers = []
    active_streams = None
    verify_tail = getattr(target, 'verify_stream_tail', False)
    stream_failures = [0]
    integrity = StreamIntegrity(config) if getattr(target, 'require_first_events', False) else None
    source_monitor = None
    rss_writer = None

    async def stop_subscriptions():
        nonlocal source_monitor
        target.stage = 'stop_streams'
        if source_monitor is not None:
            source_monitor.cancel()
            await asyncio.gather(source_monitor, return_exceptions=True)
            source_monitor = None
        drain = await target.stop_streams(integrity)
        for task in consumers:
            task.cancel()
        await asyncio.gather(*consumers, return_exceptions=True)
        consumers.clear()
        await target.close_subscriptions()
        return drain

    target.cleanup_completed = False
    try:
        await target.start(config)
        startup_seconds = loop.time() - wall_start
        if getattr(target, 'rss_series_path', None):
            rss_writer = RssSeriesWriter(
                target.pid,
                target.rss_series_path,
                endpoint=getattr(target, 'endpoint', None),
                credential=getattr(target, 'token', None),
            )
            await rss_writer.__aenter__()
            await rss_writer.set_phase('idle')
        async with ResourceMonitor(target.pid) as idle_monitor:
            await asyncio.sleep(config.idle_seconds)
        cold = RequestStats()
        for _ in range(config.cold_runs):
            cold.offered += 1
            phase = 'awaiting_result'
            start = loop.time()
            try:
                await asyncio.wait_for(target.cold_start(), config.timeout)
                completed = loop.time()
                if completed > start + config.timeout:
                    phase = 'late_result'
                    raise asyncio.TimeoutError
                cold.success(start, start, completed)
            except asyncio.TimeoutError:
                cold.failure("timeout", phase=phase)
            except (RuntimeError, OSError, ValueError):
                cold.failure("request_failed")
        sessions = []
        for i in range(config.connections):
            sessions.append(await asyncio.wait_for(target.connect(i % config.agents), config.timeout))

        async def consume(index, session):
            def timed_out():
                stream_failures[0] += 1
                integrity.error(index, 'stream_timeout')

            try:
                while True:
                    first = integrity is not None and index not in integrity.first
                    event_timeout = config.timeout if first else max(1, 5 / config.stream_hz)
                    if verify_tail and integrity is not None and not first:
                        event = await next_after_startup(session, event_timeout, timed_out)
                    else:
                        event = await asyncio.wait_for(session.next_event(), event_timeout)
                    if integrity is not None:
                        integrity.observe(index, event)
                    if active_streams is not None:
                        active_streams.observe(index, index % config.agents, event)
            except (RuntimeError, asyncio.TimeoutError, OSError, ValueError) as error:
                expected_stop = (getattr(target, 'stop_requested', False)
                                 and str(error) == 'provider_stream_ended')
                if not expected_stop:
                    stream_failures[0] += 1
                    if integrity is not None:
                        integrity.error(index, 'stream_timeout' if isinstance(error, asyncio.TimeoutError)
                                        else str(error))

        if rss_writer is not None:
            await rss_writer.set_phase('load')
        if hasattr(target, "begin_streams"):
            await target.begin_streams()
        # Spawn evidence can also include short-lived, non-prompt peers.
        provider_pids = tuple(getattr(target, 'prompt_pids', {}).values())
        if integrity is not None:
            integrity.started = time.monotonic()
        consumers = [asyncio.create_task(consume(i, session)) for i, session in enumerate(sessions)]
        if integrity is not None and not await integrity.wait_first():
            raise RuntimeError('first_stream_events_invalid')
        if hasattr(target, 'monitor_sources'):
            source_monitor = asyncio.create_task(target.monitor_sources())
        if config.warmup:
            target.stage = 'warmup'
            await offer_load(target, sessions, config, config.warmup)
        warmup_reports = getattr(target, 'cli_lifecycle_reports', [])
        warmup_errors = getattr(target, 'cli_lifecycle_errors', 0)
        warmup_usages = getattr(target, 'cli_collector_usages', [])
        target.cli_lifecycle_reports = []
        target.cli_lifecycle_errors = 0
        target.cli_collector_usages = []
        workers = getattr(target, 'lifecycle_workers', None)
        cancelled_before = workers.cancelled_during_acquire if workers is not None else 0
        target.stage = 'measuring'
        profile_window = getattr(target, 'profile_window', None)
        async with (profile_window or nullcontext(),
                    ResourceMonitor(target.pid) as load_monitor,
                    ResourceMonitor(os.getpid()) as driver_monitor,
                    ResourceGroupMonitor(provider_pids) as provider_monitor,
                    TreeResourceMonitor(target.pid) as tree_monitor):
            clock = getattr(target, 'tree_clock', None)
            before = clock.snapshot() if clock else None
            start = loop.time() if verify_tail else None
            stream_stats = (MeasuredStreams(config, start, loop.time, profile_window) if verify_tail
                            else StreamStats(config.payload_bytes))
            active_streams = stream_stats
            stats, elapsed = await offer_load(target, sessions, config, config.duration, start=start)
            active_streams = None
            after = clock.snapshot() if clock else None
        stream_stats.errors = stream_failures[0]
        if verify_tail:
            # Never block the live readers with trace accounting, CLI report
            # reduction or hashing the binaries. Preserve pre-stop health.
            live_sources = target.source_diagnostics()
            drain = await stop_subscriptions()
        streams = stream_stats.report(config)
        requests = {key: value.report(elapsed) for key, value in stats.items()}
        requests["cold_start"] = cold.report(0)
        daemon_load = load_monitor.report()
        driver_load = driver_monitor.report()
        provider_load = provider_monitor.report()
        daemon_tree = tree_monitor.report()
        cli_reports = getattr(target, 'cli_lifecycle_reports', [])
        cli_errors = getattr(target, 'cli_lifecycle_errors', 0)
        cli_children = summarize_lifecycle_reports(cli_reports, elapsed, cli_errors)
        if workers is not None:
            cli_children['cancelled_during_acquire'] = workers.cancelled_during_acquire - cancelled_before
        cli_usages = getattr(target, 'cli_collector_usages', [])
        cli_collector = summarize_collector_usage(cli_usages, elapsed, cli_errors)
        cold_reports = getattr(target, 'cold_lifecycle_reports', [])
        cold_errors = getattr(target, 'cold_lifecycle_errors', 0)
        cold_window = sum(row.get('window_seconds', 0) for row in cold_reports)
        cold_children = summarize_lifecycle_reports(
            cold_reports, max(cold_window, 1e-9), cold_errors)
        warmup_window = sum(row.get('window_seconds', 0) for row in warmup_reports)
        warmup_children = summarize_lifecycle_reports(
            warmup_reports, max(warmup_window, 1e-9), warmup_errors)
        warmup_collector = summarize_collector_usage(
            warmup_usages, max(warmup_window, 1e-9), warmup_errors)
        resources = {
            "scope": ("daemon root, sampled daemon tree, owned Provider PID set, parent driver, "
                      "and wait4 CLI children are separate; lifecycle collector is separate"),
            "cpu_convention": "one logical core = 100%",
            "daemon_idle": idle_monitor.report(),
            "daemon_load": daemon_load,
            "daemon_tree": daemon_tree,
            "daemon_tree_clock": clock_report(before, after),
            "provider_load": provider_load,
            "driver_load": driver_load,
            "cli_children": cli_children,
            "cli_warmup_children": warmup_children,
            "cli_cold_children": cold_children,
            "cli_collector": cli_collector,
            "cli_warmup_collector": warmup_collector,
        }
        resources['kernel_load'] = kernel_resource_scope(
            [daemon_load, provider_load, driver_load, cli_children, cli_collector], elapsed)
        alive = target.process.returncode is None if hasattr(target, "process") else True
        is_real = target.measurement_kind == "paseo_release_benchmark"
        checks, thresholds = evaluate(config, requests, streams, resources, alive)
        if is_real:
            checks["tree_clock_complete"] = resources['daemon_tree_clock']['complete']
            checks["provider_samples_complete"] = provider_load.get("complete") is True
            checks["process_accounting_complete"] = (
                daemon_tree.get("complete") is True
                and cli_children.get("complete") is True
                and cli_children.get("workload_successful") is True)
        if verify_tail:
            target_info = target.metadata(sources=live_sources)
        else:
            target_info = target.metadata() if hasattr(target, 'metadata') else {}
        if "release_artifacts_unchanged" in target_info:
            checks["release_artifacts_unchanged"] = target_info["release_artifacts_unchanged"]
        if integrity is not None:
            target.diagnostics = integrity.report(live_sources if verify_tail else target.source_diagnostics())
            checks['first_events_valid'] = target.diagnostics['startup_ready']
            checks['whole_run_streams_intact'] = not any(getattr(integrity.stats, key) for key in
                ('gaps', 'duplicates', 'out_of_order', 'invalid', 'errors'))
            checks['provider_sources_healthy'] = target_info['provider_sources_healthy']
        full_workload = (config.duration >= 300 and config.connections == 50
                         and config.short_rate == 20 and config.agents == 10
                         and config.stream_hz == 20 and config.request_rate == 1
                         and config.cold_runs >= 20 and config.payload_bytes == 128
                         and config.warmup >= 5 and config.idle_seconds >= 2)
        rss_window = (rss_writer is None or
                      (config.duration >= 1800 and config.idle_seconds >= 30
                       and getattr(target, 'cooldown_seconds', 0) >= 120))
        eligible = is_real and full_workload and rss_window and profile_window is None
        ineligible = ('profile_diagnostic_only' if profile_window is not None
                      else 'fixture_or_incomplete_workload')
        report = {
            "schema_version": 1,
            "backend": target.backend,
            "measurement_kind": target.measurement_kind,
            "config": config.to_dict(),
            "environment": {"platform": platform.system(), "machine": platform.machine(),
                            "logical_cpus": os.cpu_count(), "python": platform.python_version()},
            "elapsed_seconds": elapsed,
            "offered_rps": (stats["cli"].offered + stats["persistent"].offered) / config.duration,
            "throughput_rps": (stats["cli"].succeeded + stats["persistent"].succeeded) / elapsed,
            "requests": requests,
            "streams": streams,
            "stream_diagnostics": target.diagnostics if integrity is not None else {},
            "resources": resources,
            "self_test_passed": all(checks.values()),
            "acceptance": {"eligible": eligible,
                           "passed": eligible and all(checks.values()) and all(thresholds.values()),
                           "checks": checks, "threshold_checks": thresholds,
                           "reasons": ([] if eligible else [ineligible])},
            "perf_gain": None,
            "mem_reduction": None,
            "target": target_info,
            "metrics_note": (("Real daemon, CLI and same offline Pi RPC subprocess; daemon root, inherited tree CPU, sampled tree RSS, "
                              "Provider, driver and wait4 CLI CPU/RSS scopes are separate; lifecycle collector "
                              "overhead is separate; no model/network calls or direct timeline injection. "
                              "Latency includes scheduled-arrival delay; page cache kept warm. "
                              "Per-target results require a paired comparison for gains.") if is_real else
                             ("Offline TCP/JSONL fixture, not Paseo WS or Rust/Node performance. "
                              "Latency includes scheduled-arrival delay; failed requests counted separately. "
                              "No measured cross-target comparison.")),
        }
        if verify_tail:
            report['environment'].update(kernel=platform.release(),
                clock_ticks_per_second=os.sysconf('SC_CLK_TCK'),
                sample_interval_seconds=load_monitor.interval)
            resources['daemon_intervals'] = daemon_intervals(load_monitor.samples, load_monitor.missing)
            await check_stream_tail(target, integrity, report, drain)
            return report
        if rss_writer is not None:
            drain = await stop_subscriptions()
            target.stage = 'cooldown'
            await rss_writer.set_phase('cooldown')
            await wait_phase(target.cooldown_seconds)
            report['cooldown'] = drain
            # Close the measured series before reconnect/history reads. Those
            # reads validate recovery but must not contaminate the idle tail.
            await rss_writer.__aexit__(None, None, None)
            rss_identity = rss_writer.identity()
            rss_writer = None
            report['rss_series'] = {**rss_identity, 'phase_samples_complete':
                rss_identity['missing_samples'] == 0 and rss_identity['sampler_error'] is None,
                'assessment': {'eligible': False, 'passed': False,
                               'reasons': (['subscriptions_not_drained']
                                           if not drain['all_subscription_events_drained'] else
                                           ['offline_stream_isolation_does_not_measure_allocation_sources'])}}
            reconnect = await target.verify_reconnect_history(drain)
            report['reconnect_history'] = reconnect
            report['self_test_passed'] = (report['self_test_passed'] and
                                          drain['provider_sources_stopped'] and
                                          drain['all_subscription_events_drained'] and
                                          report['rss_series']['phase_samples_complete'])
            report['acceptance']['checks']['cooldown_sources_stopped'] = drain['provider_sources_stopped']
            report['acceptance']['checks']['cooldown_subscriptions_drained'] = drain['all_subscription_events_drained']
            report['acceptance']['checks']['rss_samples_complete'] = (
                report['rss_series']['missing_samples'] == 0
                and report['rss_series']['sampler_error'] is None)
            report['acceptance']['checks']['reconnect_history_complete'] = reconnect['passed']
            report['self_test_passed'] = report['self_test_passed'] and reconnect['passed']
            report['acceptance']['passed'] = (report['acceptance']['eligible'] and
                report['self_test_passed'] and all(report['acceptance']['threshold_checks'].values()))
        return report
    finally:
        for task in consumers:
            task.cancel()
        await asyncio.gather(*consumers, return_exceptions=True)
        if source_monitor is not None:
            source_monitor.cancel()
            await asyncio.gather(source_monitor, return_exceptions=True)
        if integrity is not None and not target.diagnostics:
            target.diagnostics = integrity.report(target.source_diagnostics())
        if rss_writer is not None:
            await rss_writer.__aexit__(None, None, None)
            if report is not None and 'rss_series' in report:
                report['rss_series'].update(rss_writer.identity())
        stop_start = loop.time()
        await target.stop()
        process = getattr(target, 'process', None)
        root = getattr(target, 'root', None)
        target.lifecycle = {
            "startup_seconds": startup_seconds if report is not None else None,
            "shutdown_seconds": loop.time() - stop_start,
            "total_wall_seconds": loop.time() - wall_start,
            "owned_daemon_reaped": process is None or process.returncode is not None,
            "temporary_root_removed": root is None or not root.exists(),
        }
        target.cleanup_completed = (target.lifecycle['owned_daemon_reaped']
                                    and target.lifecycle['temporary_root_removed'])
        if report is not None:
            report["lifecycle"] = target.lifecycle
