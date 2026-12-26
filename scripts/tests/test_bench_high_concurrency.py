"""Offline correctness tests for the harness, not Rust performance assertions."""

import asyncio
from dataclasses import replace
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))

from benchlib.load import kernel_resource_scope, offer_load, run_benchmark
from benchlib.model import BenchConfig, RequestStats, StreamStats, percentile
from benchlib.process import (ProcSample, ResourceGroupMonitor, isolated_env, parse_proc,
                              resource_summary, run_owned, sample_proc, spawn_owned, stop_child)
from benchlib.target import FIXTURE_CLI, FixtureTarget
from bench_high_concurrency import rss_series_path_for_round


class RssRoundPathTests(unittest.TestCase):
    def test_each_serial_rss_round_gets_a_distinct_path(self):
        source = Path('/tmp/rp-4f-series.jsonl')
        self.assertEqual(rss_series_path_for_round(source, 0, 1), source)
        self.assertEqual(rss_series_path_for_round(source, 0, 3),
                         Path('/tmp/rp-4f-series-round-1.jsonl'))
        self.assertEqual(rss_series_path_for_round(source, 2, 3),
                         Path('/tmp/rp-4f-series-round-3.jsonl'))


class MetricsTests(unittest.TestCase):
    def test_nearest_rank_and_empty_distribution(self):
        self.assertIsNone(percentile([], 0.99))
        self.assertEqual(percentile([40, 10, 30, 20], 0.5), 20)
        self.assertEqual(percentile(list(range(1, 101)), 0.99), 99)
        with self.assertRaises(ValueError):
            percentile([1], 0)

    def test_scheduled_delay_is_included_and_failures_stay_counted(self):
        stats = RequestStats(offered=4)
        stats.success(1.0, 1.020, 1.025)
        for kind in ("timeout", "overload", "request_failed"):
            stats.failure(kind)
        result = stats.report(2)
        self.assertAlmostEqual(result["latency"]["p99_ms"], 25)
        self.assertAlmostEqual(result["service"]["p99_ms"], 5)
        self.assertEqual(result["throughput_rps"], 0.5)
        self.assertEqual(result["succeeded"] + result["errors"] + result["timeouts"]
                         + result["overload"], result["offered"])

    def test_kernel_scope_sums_disjoint_system_time_and_keeps_missing_unknown(self):
        scopes = [
            {'complete': True, 'system_cpu_seconds': 0.2},
            {'complete': True, 'system_seconds': 0.3},
        ]
        report = kernel_resource_scope(scopes, 10)
        self.assertTrue(report['complete'])
        self.assertAlmostEqual(report['system_seconds'], 0.5)
        self.assertAlmostEqual(report['cpu_mean_pct'], 5)
        incomplete = kernel_resource_scope(scopes + [{'complete': False}], 10)
        self.assertFalse(incomplete['complete'])
        self.assertIsNone(incomplete['cpu_mean_pct'])
        self.assertIsNone(incomplete['system_seconds'])
        for invalid_window in (0, float('nan')):
            with self.assertRaises(ValueError):
                kernel_resource_scope(scopes, invalid_window)

    def test_provider_pid_reuse_invalidates_the_scope(self):
        monitor = ResourceGroupMonitor((101, 102))
        with patch('benchlib.process.sample_proc', side_effect=[
            ProcSample(1, 1, 5, 10, user_seconds=0.8, system_seconds=0.2),
            ProcSample(1, 2, 6, 20, user_seconds=1.7, system_seconds=0.3),
            ProcSample(2, 1.5, 5, 11, user_seconds=1.1, system_seconds=0.4),
            ProcSample(2, 3, 6, 20, user_seconds=2.5, system_seconds=0.5),
        ]):
            monitor.sample()
            monitor.sample()
        report = monitor.report()
        self.assertFalse(report['complete'])
        self.assertEqual(report['missing_samples'], 1)
        self.assertIsNone(report['cpu_mean_pct'])

    def test_invalid_configs_cannot_disable_workload(self):
        for change in ({"duration": 0}, {"duration": float("nan")}, {"timeout": float("inf")},
                       {"short_rate": -1}, {"connections": 9}, {"connections": 50.0},
                       {"cold_runs": 0}, {"payload_bytes": 100_000}, {"warmup": -1}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                BenchConfig(**change)

    def test_stream_validation_detects_gap_duplicate_order_and_payload(self):
        stats = StreamStats(payload_bytes=2)
        for seq in (10, 11, 14, 14, 12, 15):
            stats.observe(0, 0, {"agent": 0, "seq": seq, "payload": "xx"})
        stats.observe(0, 0, {"agent": 1, "seq": 16, "payload": "xx"})
        stats.observe(0, 0, {"agent": 0, "seq": 16, "payload": "corrupt"})
        self.assertEqual((stats.gaps, stats.duplicates, stats.out_of_order, stats.invalid), (2, 1, 1, 2))
        self.assertEqual(stats.last_sequence[0], 15)

    def test_proc_parser_handles_parentheses_and_machine_page_size(self):
        fields = ["S"] + ["0"] * 21
        fields[11], fields[12], fields[19] = "200", "50", "1000"
        stat = "123 (a process (with spaces)) " + " ".join(fields)
        result = parse_proc(stat, "400 32 0", 5, 100, 65_536)
        self.assertEqual(result, ProcSample(5, 2.5, 2.0, 1000))
        fields[0] = "Z"
        with self.assertRaises(ValueError):
            parse_proc("123 (zombie) " + " ".join(fields), "1 0", 5, 100, 4096)

    def test_resource_cpu_can_exceed_one_hundred_percent_and_missing_is_unknown(self):
        samples = [ProcSample(1, 2, 20, 10), ProcSample(2, 4.5, 21, 10)]
        result = resource_summary(samples, 0)
        self.assertEqual(result["cpu_mean_pct"], 250)
        self.assertEqual(result["rss_max_mib"], 21)
        self.assertIsNone(resource_summary([], 1)["rss_max_mib"])
        self.assertIsNone(resource_summary(samples, 1)["cpu_mean_pct"])
        reused = [samples[0], ProcSample(2, 4.5, 21, 11)]
        self.assertEqual(resource_summary(reused, 0)["missing_samples"], 1)
        self.assertIsNotNone(sample_proc(os.getpid()))

    def test_environment_excludes_secrets_and_redirects_homes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch.dict(os.environ, {"OPENAI_API_KEY": "synthetic-secret", "PASEO_HOME": "/unsafe"}):
                env = isolated_env(root)
            self.assertNotIn("OPENAI_API_KEY", env)
            self.assertEqual(Path(env["PASEO_HOME"]), root / "paseo")
            self.assertTrue(all(str(root) in env[key] for key in
                                ("HOME", "TMPDIR", "XDG_CONFIG_HOME", "XDG_DATA_HOME")))


class SlowSession:
    def __init__(self, delay, block=False):
        self.delay = delay
        self.block = block

    async def request(self, *_):
        if self.block:
            time.sleep(self.delay)
        else:
            await asyncio.sleep(self.delay)


class SlowTarget(SlowSession):
    async def cli(self, *args):
        await self.request(*args)


class LoadTests(unittest.IsolatedAsyncioTestCase):
    async def test_open_loop_counts_offers_even_when_saturated(self):
        config = BenchConfig(duration=0.2, warmup=0, idle_seconds=0.1, connections=2,
                             agents=1, request_rate=20, short_rate=20, max_inflight=1,
                             timeout=1, cold_runs=1)
        target = SlowTarget(0.15)
        stats, elapsed = await offer_load(target, [SlowSession(0.15)] * 2, config, config.duration)
        self.assertEqual(stats["persistent"].offered, 8)
        self.assertEqual(stats["cli"].offered, 4)
        self.assertGreater(stats["persistent"].overload + stats["cli"].overload, 0)
        self.assertGreaterEqual(elapsed, config.duration)
        for item in stats.values():
            self.assertEqual(item.offered, item.succeeded + item.errors + item.timeouts + item.overload)

    async def test_timeouts_do_not_reduce_arrival_count(self):
        config = BenchConfig(duration=0.2, warmup=0, connections=2, agents=1,
                             request_rate=20, short_rate=20, timeout=0.03, cold_runs=1)
        stats, _ = await offer_load(SlowTarget(0.2), [SlowSession(0.2)] * 2, config, config.duration)
        self.assertEqual((stats["persistent"].offered, stats["cli"].offered), (8, 4))
        self.assertEqual((stats["persistent"].timeouts, stats["cli"].timeouts), (8, 4))
        self.assertEqual(stats["persistent"].succeeded, 0)
        self.assertIsNone(stats["persistent"].report(1)["latency"]["p99_ms"])

    async def test_delayed_timeout_callback_cannot_record_success(self):
        config = BenchConfig(duration=0.01, warmup=0, connections=1, agents=1,
                             request_rate=1, short_rate=1, timeout=0.01, cold_runs=1)
        stats, _ = await offer_load(SlowTarget(0.03, block=True),
                                   [SlowSession(0.03, block=True)], config, config.duration)
        self.assertEqual(stats["persistent"].succeeded + stats["cli"].succeeded, 0)
        self.assertEqual(stats["persistent"].timeouts + stats["cli"].timeouts, 2)

    async def test_gap_injection_fails_self_test_and_still_cleans_up(self):
        config = replace(BenchConfig.quick(), duration=0.4, warmup=0, connections=2,
                         agents=1, short_rate=4, cold_runs=1)
        target = FixtureTarget(gap_every=2)
        report = await run_benchmark(target, config)
        self.assertFalse(report["self_test_passed"])
        self.assertGreater(report["streams"]["gaps"], 0)
        self.assertFalse(target.root.exists())

    async def test_error_response_is_counted_instead_of_success(self):
        config = replace(BenchConfig.quick(), duration=0.4, warmup=0, connections=2,
                         agents=1, short_rate=10, cold_runs=1)
        target = FixtureTarget(fail_operation="logs")
        report = await run_benchmark(target, config)
        self.assertFalse(report["self_test_passed"])
        self.assertGreater(report["requests"]["cli.logs"]["errors"], 0)
        self.assertEqual(report["requests"]["cli.logs"]["succeeded"], 0)
        self.assertIsNotNone(target.process.returncode)

    async def test_mid_run_cancellation_reaps_fixture(self):
        target = FixtureTarget()
        ready = asyncio.Event()
        original_start = target.start

        async def start(config):
            await original_start(config)
            ready.set()

        with patch.object(target, "start", start):
            task = asyncio.create_task(run_benchmark(target, replace(BenchConfig.quick(), duration=30)))
            await asyncio.wait_for(ready.wait(), 5)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertIsNotNone(target.process.returncode)
        self.assertFalse(target.root.exists())

    async def test_cancelling_owned_cli_reaps_the_process(self):
        children = []
        started = asyncio.Event()

        async def tracked_spawn(*args):
            child = await spawn_owned(*args)
            children.append(child)
            started.set()
            return child

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch("benchlib.process.spawn_owned", tracked_spawn):
                task = asyncio.create_task(run_owned(
                    [sys.executable, "-c", "import time; time.sleep(30)"], root, isolated_env(root)))
                await asyncio.wait_for(started.wait(), 5)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
        self.assertEqual(len(children), 1)
        self.assertIsNotNone(children[0].returncode)
        self.assertFalse(Path("/proc", str(children[0].pid)).exists())

    async def test_uncooperative_owned_process_is_killed_and_reaped(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = ("import signal,time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                      "print('ready', flush=True); time.sleep(30)")
            child = await spawn_owned([sys.executable, "-B", "-c", source], root, isolated_env(root))
            try:
                self.assertEqual(await asyncio.wait_for(child.stdout.readline(), 5), b"ready\n")
                await asyncio.wait_for(stop_child(child), 5)
                self.assertEqual(child.returncode, -signal.SIGKILL)
                self.assertFalse(Path("/proc", str(child.pid)).exists())
            finally:
                await stop_child(child)

    async def test_fixture_cli_refuses_unowned_home_and_production_port(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            env = isolated_env(root)
            home = root / "paseo"
            argv = [sys.executable, "-B", str(FIXTURE_CLI), "--home", str(home),
                    "--operation", "project_ls", "--agent", "0"]
            with self.assertRaises(RuntimeError):
                await run_owned(argv, root, env)
            (home / ".bench-owned").touch()
            (home / "fixture-endpoint.json").write_text('{"port":6767}')
            with self.assertRaises(RuntimeError):
                await run_owned(argv, root, env)

    async def test_sigterm_entrypoint_cleans_up_its_daemon(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            child = await spawn_owned(
                [sys.executable, "-B", str(SCRIPTS / "bench_high_concurrency.py"),
                 "--quick", "--duration", "30"], root, isolated_env(root))
            daemon_pid = None
            try:
                deadline = asyncio.get_running_loop().time() + 5
                while asyncio.get_running_loop().time() < deadline:
                    children = Path(f"/proc/{child.pid}/task/{child.pid}/children")
                    if children.exists() and children.read_text().split():
                        daemon_pid = int(children.read_text().split()[0])
                        break
                    await asyncio.sleep(0.02)
                self.assertIsNotNone(daemon_pid)
                # Wait until start() has completed; cancellation is also tested earlier.
                await asyncio.sleep(0.2)
                os.kill(child.pid, signal.SIGTERM)
                stdout, _ = await asyncio.wait_for(child.communicate(), 5)
                self.assertEqual(child.returncode, 130)
                self.assertEqual(json.loads(stdout)["error"], "interrupted")
                self.assertFalse(Path("/proc", str(daemon_pid)).exists())
            finally:
                await stop_child(child)


class CliContractTests(unittest.TestCase):
    def test_full_quick_fixture_through_real_entrypoint(self):
        # Run the real entrypoint outside unittest's debug event loop. Debug stack
        # capture on every asyncio task makes the generator itself miss deadlines.
        result = subprocess.run(
            [sys.executable, "-B", str(SCRIPTS / "bench_high_concurrency.py"), "--quick"],
            capture_output=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout.decode())
        report = json.loads(result.stdout)
        self.assertTrue(report["self_test_passed"])
        self.assertEqual(report["requests"]["persistent"]["offered"], 100)
        self.assertEqual(report["requests"]["cli"]["offered"], 40)
        for operation in ("logs", "inspect", "project_ls", "workspace_ls"):
            self.assertEqual(report["requests"][f"cli.{operation}"]["succeeded"], 10)
        self.assertEqual(len(report["streams"]["by_connection"]), 50)
        self.assertEqual(len(report["streams"]["by_agent"]), 10)
        self.assertIsNone(report["resources"]["cli_children"]["cpu_mean_pct"])
        self.assertTrue(report["resources"]["daemon_tree"]["complete"])
        self.assertIsNone(report["resources"]["provider_load"]["cpu_mean_pct"])
        self.assertIsNotNone(report["resources"]["driver_load"]["system_cpu_mean_pct"])
        self.assertFalse(report["resources"]["kernel_load"]["complete"])
        self.assertFalse(report["acceptance"]["eligible"])
        self.assertFalse(report["acceptance"]["passed"])
        self.assertIsNone(report["perf_gain"])
        self.assertIsNone(report["mem_reduction"])

    def test_missing_release_binary_fails_without_fixture_fallback(self):
        with tempfile.TemporaryDirectory() as target:
            result = subprocess.run(
                [sys.executable, "-B", str(SCRIPTS / "bench_high_concurrency.py"),
                 "--quick", "--backend", "rust"],
                env=dict(os.environ, CARGO_TARGET_DIR=target), capture_output=True, timeout=10)
            self.assertEqual(result.returncode, 1)
            report = json.loads(result.stdout)
            self.assertEqual(report["error"], "benchmark_failed")
            self.assertNotIn("self_test_passed", report)
            self.assertNotIn("perf_gain", report)


if __name__ == "__main__":
    unittest.main()
