"""Regression checks for rp-6c-latency-budget; run directly with python3 -B."""

import asyncio
from copy import deepcopy
import json
import math
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from analyze import analyze_bucket, analyze_report
from benchlib.load import run_benchmark
from benchlib.model import BenchConfig, MAX_SAMPLES, OPERATIONS, RequestStats
from benchlib.process import isolated_env
from benchlib.target import FixtureTarget


HERE = Path(__file__).resolve().parent
# Above the fixture's request timeout: test integrity without a host-speed gate.
LOOSE_MS = 5000


def recorded(pairs):
    stats = RequestStats()
    for queue_ms, service_ms in pairs:
        stats.offered += 1
        stats.success(0, queue_ms / 1000, (queue_ms + service_ms) / 1000)
    return stats


class PairedSamples(unittest.TestCase):
    def test_tails_belong_to_different_requests(self):
        stats = recorded([(0, 5)] * 98 + [(0, 100), (100, 20)])
        result = analyze_bucket(stats.report(1))
        # Nearest rank 99: total=100, service=20, queue=0 (NOT 80).
        self.assertEqual(result["latency"]["p99_ms"], 100)
        self.assertAlmostEqual(result["service"]["p99_ms"], 20)
        self.assertEqual(result["queue"]["p99_ms"], 0)
        self.assertEqual(result["latency"]["over_budget_ratio"], .02)
        self.assertEqual(result["queue"]["over_budget_ratio"], .01)
        self.assertEqual(result["service"]["over_budget_ratio"], .01)
        self.assertFalse(result["passed"])

    def test_budget_boundary_and_joint_causes(self):
        stats = recorded([(50, 0), (0, 50), (60, 60), (25, 25), (5, 5)])
        result = analyze_bucket(stats.report(1))
        self.assertEqual(result["over_budget_causes"], {
            "queue_only": 1, "service_only": 1, "both": 1, "combined": 1})
        self.assertEqual(result["latency"]["over_budget_ratio"], .8)
        self.assertFalse(analyze_bucket(recorded([(0, 50)]).report(1))["passed"])
        rare = analyze_bucket(recorded([(1, 1)] * 99 + [(0, 51)]).report(1))
        self.assertTrue(rare["passed"])
        self.assertEqual(rare["latency"]["over_budget_count"], 1)

    def test_no_estimates_from_incomplete_or_impossible_pairs(self):
        good = recorded([(2, 3), (4, 5)]).report(1)
        self.assertTrue(analyze_bucket(good)["passed"])
        cases = [None, RequestStats().report(1), dict(good, offered=3),
                 dict(good, errors=True), dict(good, samples_truncated=True),
                 dict(good, service_samples_ms=[1]), dict(good, latency_samples_ms=[5]),
                 dict(good, service_samples_ms=[6, 1])]
        for key in ("samples_truncated", "latency_samples_ms", "service_samples_ms"):
            cases.append({k: v for k, v in good.items() if k != key})
        for value in (-1, float('nan'), float('inf'), True, None, "1"):
            cases.append(dict(good, service_samples_ms=[value, 1]))
            cases.append(dict(good, latency_samples_ms=[value, 9]))
        for index, case in enumerate(cases):
            with self.subTest(case=index):
                result = analyze_bucket(case)
                self.assertFalse(result["passed"])
                self.assertIsNone(result["queue"])

    def test_actual_sample_cap(self):
        stats = recorded((0, 1) for _ in range(MAX_SAMPLES + 1))
        result = analyze_bucket(stats.report(1))
        self.assertIn("truncated_or_unknown", result["reasons"])
        self.assertFalse(result["passed"])

    def test_failures_do_not_dilute_the_ratio_or_pass(self):
        for kind in ("timeout", "request_failed", "overload"):
            with self.subTest(kind=kind):
                stats = recorded([(1, 1)] * 99 + [(51, 0)])
                stats.offered += 1
                stats.failure(kind)
                result = analyze_bucket(stats.report(1))
                self.assertFalse(result["passed"])
                self.assertEqual(result["reasons"], ["request_failures"])
                self.assertEqual(result["latency"]["over_budget_ratio"], .01)


class LoopbackTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temp = tempfile.TemporaryDirectory(dir=HERE)
        cls.addClassCleanup(temp.cleanup)
        cls.root = Path(temp.name)
        cls.env = isolated_env(cls.root)
        cls.addClassCleanup(setattr, tempfile, "tempdir", tempfile.tempdir)
        tempfile.tempdir = cls.env["TMPDIR"]
        cls.target, cls.row = cls.measure(4)

    @staticmethod
    def measure(connections, fail_operation=None, *, duration=.5, request_rate=2, short_rate=8):
        config = BenchConfig(duration=duration, warmup=0, idle_seconds=.1, connections=connections,
                             agents=1, request_rate=request_rate, short_rate=short_rate, stream_hz=10,
                             timeout=4, cold_runs=1)
        target = FixtureTarget(delay=.060, fail_operation=fail_operation)
        row = asyncio.run(asyncio.wait_for(run_benchmark(target, config), timeout=20))
        return target, row

    def check_cleanup(self, target):
        self.assertTrue(0 < target.port < 65536 and target.port != 6767)
        self.assertIsNotNone(target.process.returncode)
        self.assertFalse(target.root.exists())

    def cli(self, text, expected_exit, *args):
        path = self.root / "report.json"
        path.write_text(text, encoding="utf-8")
        process = subprocess.run([sys.executable, "-B", str(HERE / "analyze.py"), str(path), *args],
                                 cwd=self.root, env=self.env, capture_output=True, text=True, timeout=10)
        self.assertEqual(process.returncode, expected_exit, process.stderr)
        self.assertNotIn("samples_ms", process.stdout)
        self.assertNotIn("private-marker", process.stdout)
        result = json.loads(process.stdout)
        self.assertIs(result["passed"], expected_exit == 0)
        return result

    def test_real_delay_service_through_cli(self):
        self.check_cleanup(self.target)
        self.assertTrue(self.row["self_test_passed"])
        self.assertFalse(self.row["acceptance"]["eligible"])
        text = json.dumps(dict(self.row, complete=True, round=1, ignored="private-marker"))
        self.cli(text, 0, "--budget-ms", str(LOOSE_MS), "--cold-budget-ms", str(LOOSE_MS))
        result = self.cli(text, 1, "--cold-budget-ms", str(LOOSE_MS))
        groups = result["runs"][0]["groups"]
        self.assertEqual(groups["cold_start"]["queue"]["p99_ms"], 0)
        for kind in ("persistent", "cli"):
            group = groups[kind]
            self.assertEqual(group["samples"], 4)
            self.assertEqual(group["reasons"], ["p99_over_budget"])
            self.assertEqual(group["service"]["over_budget_ratio"], 1)
            self.assertEqual(group["latency"]["over_budget_ratio"], 1)
            for op in OPERATIONS:
                self.assertEqual(groups[f"{kind}.{op}"]["service"]["over_budget_count"], 1)
            print(f"fixture {kind} n=4 P99 ms: " + ", ".join(
                f"{k}={group[k]['p99_ms']:.3f}" for k in ("latency", "queue", "service")))

    def test_fractional_window_matches_the_actual_scheduler(self):
        # The final persistent request is scheduled at (1/3 + 1 + 1) / 7.
        # Rounding (1/3 + 2) / 7 instead would put it outside the window.
        target, row = self.measure(3, duration=math.nextafter(1 / 3, math.inf),
                                   request_rate=7, short_rate=12)
        self.check_cleanup(target)
        self.assertEqual(row["requests"]["persistent"]["offered"], 8)
        self.assertEqual(row["requests"]["cli"]["offered"], 5)
        result = analyze_report(row, LOOSE_MS, LOOSE_MS)
        self.assertTrue(result["passed"], result["runs"][0]["reasons"])

    def test_missing_samples_and_inconsistent_groups(self):
        for mode in ("missing_group", "summary_only", "truncated", "mismatch", "wrong_load"):
            with self.subTest(mode=mode):
                row = deepcopy(self.row)
                group = row["requests"]["persistent.logs"]
                if mode == "missing_group":
                    del row["requests"]["persistent.logs"]
                elif mode == "summary_only":
                    del group["service_samples_ms"], group["latency_samples_ms"]
                elif mode == "truncated":
                    group["samples_truncated"] = True
                elif mode == "mismatch":
                    # Still a valid, in-budget pair, but no longer in its parent.
                    group["service_samples_ms"][0] /= 2
                else:
                    row["config"]["duration"] *= 2
                result = analyze_report(row, LOOSE_MS, LOOSE_MS)
                self.assertFalse(result["passed"])

    def test_source_failures_and_incomplete_reports(self):
        row = dict(self.row, round=1)
        wrapper = {"backend": "fixture", "complete": True, "schema_version": 1, "results": [row]}
        self.assertTrue(analyze_report(wrapper, LOOSE_MS, LOOSE_MS)["passed"])
        for report in (dict(wrapper, complete=False), dict(wrapper, results=[row, row]),
                       dict(wrapper, backend="compare"), dict(row, self_test_passed=False),
                       dict(row, acceptance=dict(row["acceptance"], eligible=True, passed=False)),
                       dict(row, error="benchmark_failed")):
            self.assertFalse(analyze_report(report, LOOSE_MS, LOOSE_MS)["passed"])

    def test_cli_rejects_invalid_inputs(self):
        self.cli('{"private-marker":', 1)
        self.cli('{"results":[]}', 1)
        text = json.dumps(self.row)
        self.cli('{"complete":false,"complete":true,' + text[1:], 1,
                 "--budget-ms", str(LOOSE_MS), "--cold-budget-ms", str(LOOSE_MS))
        for limit in ("0", "nan", "inf", "-1"):
            result = self.cli(text, 1, "--budget-ms", limit)
            self.assertIn("invalid_input", result["reasons"])

    def test_failed_load_not_hidden_by_a_good_round(self):
        target, row = self.measure(8, fail_operation="logs")
        self.check_cleanup(target)
        report = {"backend": "fixture", "complete": True, "schema_version": 1,
                  "results": [dict(self.row, round=1), dict(row, round=2)]}
        result = analyze_report(report, LOOSE_MS, LOOSE_MS)
        self.assertFalse(result["passed"])
        good, bad = result["runs"]
        self.assertTrue(good["passed"])
        self.assertFalse(bad["passed"])
        self.assertEqual([r["load"]["connections"] for r in result["runs"]], [4, 8])
        self.assertEqual(good["groups"]["persistent"]["samples"], 4)
        self.assertEqual(bad["groups"]["persistent"]["samples"], 6)
        self.assertEqual(bad["groups"]["persistent.logs"]["errors"], 2)
        self.assertEqual(bad["groups"]["cli.logs"]["errors"], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
