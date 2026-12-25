"""Open-loop scheduling: count every offered request, including saturation."""

import asyncio
import heapq
import math
import os
import platform
import time

from .integrity import StreamIntegrity
from .model import OPERATIONS, RequestStats, StreamStats
from .process import ResourceMonitor
from .rss_live import RssSeriesWriter, wait_phase


async def offer_load(target, sessions, config, duration):
    loop = asyncio.get_running_loop()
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
        try:
            if remaining <= 0:
                raise asyncio.TimeoutError
            if kind == "persistent":
                call = sessions[index].request(operation, index % config.agents)
            else:
                call = target.cli(operation, iteration % config.agents)
            await asyncio.wait_for(call, remaining)
            completed = loop.time()
            if completed > scheduled + config.timeout:
                # A blocked event loop can delay asyncio's timeout callback too.
                raise asyncio.TimeoutError
            for bucket in buckets:
                bucket.success(scheduled, sent, completed)
        except asyncio.TimeoutError:
            for bucket in buckets:
                bucket.failure("timeout")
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


async def run_benchmark(target, config):
    loop = asyncio.get_running_loop()
    wall_start = loop.time()
    report = None
    consumers = []
    active_streams = [None]
    stream_failures = [0]
    integrity = StreamIntegrity(config) if getattr(target, 'require_first_events', False) else None
    source_monitor = None
    rss_writer = None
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
            start = loop.time()
            try:
                await asyncio.wait_for(target.cold_start(), config.timeout)
                completed = loop.time()
                if completed > start + config.timeout:
                    raise asyncio.TimeoutError
                cold.success(start, start, completed)
            except asyncio.TimeoutError:
                cold.failure("timeout")
            except (RuntimeError, OSError, ValueError):
                cold.failure("request_failed")
        sessions = []
        for i in range(config.connections):
            sessions.append(await asyncio.wait_for(target.connect(i % config.agents), config.timeout))

        async def consume(index, session):
            try:
                while True:
                    event_timeout = (config.timeout if integrity is not None and index not in integrity.first
                                     else max(1, 5 / config.stream_hz))
                    event = await asyncio.wait_for(session.next_event(), event_timeout)
                    if integrity is not None:
                        integrity.observe(index, event)
                    if active_streams[0] is not None:
                        active_streams[0].observe(index, index % config.agents, event)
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
        target.stage = 'measuring'
        stream_stats = StreamStats(config.payload_bytes)
        active_streams[0] = stream_stats
        async with ResourceMonitor(target.pid) as load_monitor, ResourceMonitor(os.getpid()) as driver_monitor:
            stats, elapsed = await offer_load(target, sessions, config, config.duration)
        active_streams[0] = None
        stream_stats.errors = stream_failures[0]
        streams = stream_stats.report(config)
        requests = {key: value.report(elapsed) for key, value in stats.items()}
        requests["cold_start"] = cold.report(0)
        resources = {
            "scope": "daemon_only; driver separate; CLI child CPU/RSS excluded",
            "cpu_convention": "one logical core = 100%",
            "daemon_idle": idle_monitor.report(),
            "daemon_load": load_monitor.report(),
            "driver_load": driver_monitor.report(),
        }
        alive = target.process.returncode is None if hasattr(target, "process") else True
        checks, thresholds = evaluate(config, requests, streams, resources, alive)
        target_info = target.metadata() if hasattr(target, "metadata") else {}
        if "release_artifacts_unchanged" in target_info:
            checks["release_artifacts_unchanged"] = target_info["release_artifacts_unchanged"]
        if integrity is not None:
            target.diagnostics = integrity.report(target.source_diagnostics())
            checks['first_events_valid'] = target.diagnostics['startup_ready']
            checks['whole_run_streams_intact'] = not any(getattr(integrity.stats, key) for key in
                ('gaps', 'duplicates', 'out_of_order', 'invalid', 'errors'))
            checks['provider_sources_healthy'] = target_info['provider_sources_healthy']
        is_real = target.measurement_kind == "paseo_release_benchmark"
        full_workload = (config.duration >= 300 and config.connections == 50
                         and config.short_rate == 20 and config.agents == 10
                         and config.stream_hz == 20 and config.request_rate == 1
                         and config.cold_runs >= 20 and config.payload_bytes == 128
                         and config.warmup >= 5 and config.idle_seconds >= 2)
        rss_window = (rss_writer is None or
                      (config.duration >= 1800 and config.idle_seconds >= 30
                       and getattr(target, 'cooldown_seconds', 0) >= 120))
        eligible = is_real and full_workload and rss_window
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
                           "reasons": ([] if eligible else ["fixture_or_incomplete_workload"])},
            "perf_gain": None,
            "mem_reduction": None,
            "target": target_info,
            "metrics_note": (("Real daemon, CLI and same offline Pi RPC subprocess; daemon-only CPU/RSS; "
                              "no model/network calls or direct timeline injection. "
                              "Latency includes scheduled-arrival delay; page cache kept warm. "
                              "Per-target results require a paired comparison for gains.") if is_real else
                             ("Offline TCP/JSONL fixture, not Paseo WS or Rust/Node performance. "
                              "Latency includes scheduled-arrival delay; failed requests counted separately. "
                              "No measured cross-target comparison.")),
        }
        if report is None:
            return None
        if rss_writer is not None:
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
