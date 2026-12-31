import asyncio
from dataclasses import replace
import os
import shutil
import subprocess
import tempfile
from unittest.mock import patch
import json
from pathlib import Path
import sys
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from checks import (CLI_SCOPES, MAX_AGE_NS, PROCESS_CHECKS, THRESHOLDS, cli_accounted, cli_scopes_match, finalize,
                    measured_window, measurement_excludes_startup, request_samples, rss_trend, sampled,
                    completion_samples, thresholds_pass, totals, validate_report)
from benchlib.model import BenchConfig, OPERATIONS, RequestStats
from run import load_json, native_target, run_id_and_attempt, unique_object
from verify import (FixtureFailure, fixture_controls, fixture_rejected, metrics,
                    run_qualification_cli, within_invocation)


class LoadQualificationContractTests(unittest.TestCase):
    def test_local_receipt_must_fit_both_parent_clocks(self):
        second = 10**9
        start, duration = time.time_ns() - 320 * second, 307 * second
        end = start + duration
        row = dict(ok=True, started_unix_ns=start, finished_unix_ns=end,
                   observation={"driver_wall_seconds": 307.})
        self.assertTrue(within_invocation(row, start, end, duration))
        self.assertFalse(within_invocation(row, start + 1, end + 1, duration))
        self.assertFalse(within_invocation(row, start - 1, end - 1, duration))
        self.assertFalse(within_invocation(row, start, end, duration - 1))
        self.assertFalse(within_invocation(dict(row, finished_unix_ns=end - 1), start, end, duration))
        for driver in (None, False, 306.999, 307.001, float("nan")):
            row["observation"]["driver_wall_seconds"] = driver
            self.assertFalse(within_invocation(row, start, end, duration))

    def test_local_child_replaces_old_pass_on_early_failure_even_with_ci_parent(self):
        with tempfile.TemporaryDirectory() as temp, patch.dict(os.environ, {
                "GITHUB_ACTIONS": "true", "GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "4"}):
            archive, out = Path(temp) / "bad.tar.gz", Path(temp) / "receipt.json"
            archive.write_bytes(b"not a package")
            out.write_text('{"ok":true}')
            report, code = run_qualification_cli(archive, "a" * 40, native_target()[0], out)
            self.assertEqual(code, 1)
            self.assertEqual(report, load_json(out))
            self.assertEqual((report["error"], report["origin"], report["run_attempt"]),
                             ("package_failed", "local", 1))
            self.assertTrue(report["run_id"].startswith("local-"))
            self.assertIs(report["ok"], False)

    def test_duplicate_json_keys_and_non_native_target_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "duplicate_json_key"):
            json.loads('{"a":1,"a":2}', object_pairs_hook=unique_object)
        target, machine = native_target()
        self.assertIn(target, ("aarch64-unknown-linux-gnu", "x86_64-unknown-linux-gnu"))
        self.assertIn(machine, (62, 183))

    def test_local_and_ci_run_identity_are_separate(self):
        with patch.dict(os.environ, {}, clear=True):
            local_id, attempt = run_id_and_attempt()
            self.assertTrue(local_id.startswith("local-"))
            self.assertEqual(attempt, 1)
            os.environ["GITHUB_ACTIONS"] = "true"
            with self.assertRaises(ValueError):
                run_id_and_attempt()
            os.environ.update(GITHUB_RUN_ID="42", GITHUB_RUN_ATTEMPT="3")
            self.assertEqual(run_id_and_attempt(), ("42", 3))
            os.environ["GITHUB_RUN_ID"] = "0"
            with self.assertRaises(ValueError):
                run_id_and_attempt()

    def test_no_stale_success_on_invalid_archive(self):
        with tempfile.TemporaryDirectory() as temp:
            archive = Path(temp) / "invalid.tar.gz"
            archive.write_bytes(b"not tar")
            out = Path(temp) / "report.json"
            out.write_text('{"ok":true}')
            result = subprocess.run([sys.executable, "-B", str(Path(__file__).with_name("run.py")),
                                     "--archive", archive, "--sha", "a" * 40,
                                     "--target", native_target()[0], "--out", out], capture_output=True)
            self.assertEqual(result.returncode, 1)
            row = load_json(out)
            self.assertFalse(row["ok"])
            self.assertGreater(row["failed"], 0)
            self.assertEqual(row["total"], row["failed"] + row["passed"])
            for document in ('{}', '', '{"a":NaN}', '{"a":1e400}', '{"a":Infinity}', '{"a":1,"a":1}'):
                out.write_text(document)
                with self.assertRaises(ValueError):
                    load_json(out)

    def test_cli_replaces_stale_green_on_partial_ci_identity_and_unknown_target(self):
        with tempfile.TemporaryDirectory() as temp:
            archive, out = Path(temp) / "bad.tar.gz", Path(temp) / "report.json"
            archive.write_bytes(b"not a release")
            env = {"HOME": temp, "PATH": "/usr/bin:/bin", "GITHUB_ACTIONS": "true", "GITHUB_RUN_ID": "42"}
            for attempt, triple, stage in ((None, native_target()[0], "identity"),
                                           (str(2**64), native_target()[0], "identity"),
                                           ("3", "non-native", "package")):
                with self.subTest(attempt=attempt, target=triple):
                    if attempt is not None:
                        env["GITHUB_RUN_ATTEMPT"] = attempt
                    out.write_text('{"ok":true}')
                    result = subprocess.run([sys.executable, "-B", str(Path(__file__).with_name("run.py")),
                                             "--archive", archive, "--sha", "a" * 40,
                                             "--target", triple, "--out", out], env=env,
                                            capture_output=True, timeout=10)
                    self.assertEqual(result.returncode, 1)
                    row = load_json(out)
                    self.assertEqual(row["error"], f"{stage}_failed")
                    self.assertIs(row["ok"], False)
                    self.assertIs(row["complete"], False)
                    self.assertGreater(row["failed"], 0)
                    self.assertEqual(row["total"], row["failed"] + row["passed"])
                    self.assertEqual(json.loads(result.stdout)["failed"], row["failed"])
                    self.assertEqual((row["origin"], row["run_id"], row["run_attempt"]),
                                     ("github", "42", 3) if stage == "package" else (None, None, None))
                    self.assertEqual(archive.read_bytes(), b"not a release")

    def test_bad_shape_and_false_exit_cannot_self_certify(self):
        row = finalize({"benchmark_exit_code": 1, "acceptance": {"threshold_checks": None},
                        "package_binary_sha256": "a" * 64, "requests": [None]})
        row.update(ok=True, passed=row["total"], failed=0, skipped=0)
        self.assertFalse(validate_report(row)["ok"])
        self.assertFalse(validate_report(row)["checks"]["reported_counts_match"])

    def test_report_ok_must_match_recomputed_qualification_totals(self):
        row = finalize({"benchmark_exit_code": 1, "acceptance": {"threshold_checks": None},
                        "package_binary_sha256": "a" * 64, "requests": [None]})
        self.assertTrue(validate_report(row)["checks"]["reported_counts_match"])
        row["ok"] = not row["ok"]
        self.assertFalse(validate_report(row)["checks"]["reported_counts_match"])

    def test_rss_series_requires_coverage_and_detects_drift(self):
        points = [[t, 31] for t in range(-5, 306)]
        self.assertTrue(rss_trend(points)["stable"])
        self.assertIsNone(rss_trend(points[10:]))
        self.assertIsNone(rss_trend(points[:-5]))  # five seconds of warmup are not measurement
        self.assertIsNone(rss_trend(points[:-1] + [[304.999, 31]]))
        self.assertIsNone(rss_trend(points[:50] + points[60:]))
        self.assertIsNone(rss_trend(points + [[305, 31]]))
        self.assertFalse(rss_trend([[t, 31 + t / 64] for t, _ in points])["stable"])

    def test_wall_clock_covers_all_nonoverlapping_phases(self):
        life = {"startup_seconds": 5, "shutdown_seconds": 1, "total_wall_seconds": 313.7}
        readers = {str(i): {"first_event_after_ms": 100} for i in range(50)}
        readers["49"]["first_event_after_ms"] = 500
        row = {"lifecycle": life, "elapsed_seconds": 300, "started_unix_ns": 1,
               "stream_diagnostics": {"by_subscription": readers},
               "finished_unix_ns": 316 * 10**9, "requests": {"cold_start": {"latency_samples_ms": [10] * 20}}}
        observed = {"driver_wall_seconds": 314, "rss_since_stream_epoch": [[t, 25] for t in range(306)]}
        self.assertTrue(measured_window(row, observed))
        for wall in (308, 313.199, 313.699999, 314.001):
            life["total_wall_seconds"] = wall
            self.assertFalse(measured_window(row, observed))
        life["total_wall_seconds"] = 313.7
        for wait in (500.001, 2000, None, False, -1, float("inf")):
            readers["49"]["first_event_after_ms"] = wait
            self.assertFalse(measured_window(row, observed))
        del readers["49"]
        self.assertFalse(measured_window(row, observed))

    def test_complete_flags_and_cli_exit_counts_cannot_contradict_samples(self):
        samples = dict(samples=2, missing_samples=0)
        self.assertEqual(sampled(samples), not PROCESS_CHECKS)
        self.assertTrue(sampled(dict(samples, complete=True)))
        for invalid in (1, None, False):
            self.assertFalse(sampled(dict(samples, complete=invalid)))
        for name, expected in (("cli_cold_children", 20), ("cli_children", 6000)):
            total, failures = CLI_SCOPES[name]
            self.assertEqual(total, expected)
            row = dict(complete=True, workload_successful=True, kernel_usage_matches=True, issues=[],
                       invocations=expected, accounted_invocations=expected, successful_invocations=expected,
                       failed_invocations=0, timed_out_invocations=0, cancelled_invocations=0, collection_errors=0)
            if name == "cli_children":
                row["cancelled_during_acquire"] = 0
            self.assertTrue(cli_accounted(row, total, failures))
            for key in row:
                changed = row.copy()
                del changed[key]
                with self.subTest(scope=name, key=key):
                    self.assertFalse(cli_accounted(changed, total, failures))
                    changed[key] = False if key in failures else 1
                    self.assertFalse(cli_accounted(changed, total, failures))

    if PROCESS_CHECKS:
        def test_real_fixture_cold_processes_reconcile_separately(self):
            from benchlib.load import run_benchmark
            from benchlib.target import FixtureTarget

            target = FixtureTarget()
            target.collect_cli_lifecycle = True
            config = replace(BenchConfig(), duration=.6, warmup=0, idle_seconds=.1,
                             connections=2, agents=1, short_rate=5)
            report = asyncio.run(run_benchmark(target, config))
            if not fixture_rejected(report):
                self.fail(FixtureFailure("cold_process_control_failed", report).details)
            cold = report["resources"]["cli_cold_children"]
            self.assertTrue(cli_accounted(cold, *CLI_SCOPES["cli_cold_children"]))
            self.assertEqual(cold["accounted_invocations"], report["requests"]["cold_start"]["succeeded"])
            self.assertEqual(report["resources"]["cli_children"]["invocations"], 3)
            self.assertTrue(cli_scopes_match(report["resources"]))
            self.assertTrue(metrics(report)["cli_scopes_match"])
            wrong = dict(cold, scope=report["resources"]["cli_collector"]["scope"])
            changed = dict(report["resources"], cli_cold_children=wrong)
            self.assertFalse(cli_scopes_match(changed))
            self.assertFalse(metrics(dict(report, resources=changed))["cli_scopes_match"])
            self.assertFalse(cli_accounted(cold, *CLI_SCOPES["cli_children"]))
            # The ordinary fixture has no separate provider to sample.
            self.assertFalse(report["resources"]["kernel_load"]["complete"])

        def test_real_collector_and_five_process_scopes(self):
            from benchlib.load import run_benchmark
            from benchlib.process import isolated_env
            from benchlib.release import PEER
            from benchlib.target import FixtureTarget
            from checks import SYSTEM_TIME_FIELDS, kernel_accounted, process_samples, resource_samples

            # Give the group sampler a separate live offline peer. The fixture
            # still serves its own streams and is never a release measurement.
            target = FixtureTarget()
            target.collect_cli_lifecycle = True
            config = replace(BenchConfig.quick(), duration=.6, warmup=0, idle_seconds=.1,
                             connections=2, agents=1, cold_runs=1, short_rate=5)
            with tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                peer = shutil.copyfile(PEER, root / "peer.py")
                (root / "stream-config.json").write_text(json.dumps(config.to_dict()))
                with subprocess.Popen([sys.executable, "-B", peer], cwd=root, env=isolated_env(root),
                                      stdin=subprocess.PIPE, stdout=subprocess.DEVNULL) as child:
                    target.prompt_pids = {0: child.pid}
                    report = asyncio.run(run_benchmark(target, config))
                    self.assertIsNone(child.poll())
                self.assertEqual(child.returncode, 0)
            self.assertTrue(fixture_rejected(report))
            self.assertFalse(resource_samples(report))
            resources, elapsed = report["resources"], report["elapsed_seconds"]
            provider = resources["provider_load"]
            self.assertEqual(provider["scope"], "owned_provider_pid_set")
            self.assertTrue(process_samples(provider))
            for key in ("rss_mean_mib", "rss_max_mib", "vmhwm_mib", "cpu_mean_pct", "cpu_peak_pct"):
                for invalid in (None, -1, False, float("inf")):
                    with self.subTest(field=key, invalid=invalid):
                        self.assertFalse(process_samples({**provider, key: invalid}))
            self.assertEqual(resources["cli_collector"]["invocations"], 3)
            self.assertTrue(kernel_accounted(resources, elapsed))
            for name, key in SYSTEM_TIME_FIELDS.items():
                for invalid in (None, False, -1, float("inf")):
                    with self.subTest(scope=name, invalid=invalid):
                        wrong = {**resources, name: {**resources[name], key: invalid}}
                        self.assertFalse(kernel_accounted(wrong, elapsed))
            for name in ("cli_collector", "kernel_load"):
                self.assertFalse(kernel_accounted({**resources, name: None}, elapsed))
                for invalid in (False, 1):
                    wrong = {**resources, name: dict(resources[name], complete=invalid)}
                    self.assertFalse(kernel_accounted(wrong, elapsed))

    def test_slow_samples_still_reconcile_but_do_not_pass_threshold(self):
        requests = {}
        for kind in ("cli", "persistent"):
            aggregate = RequestStats(offered=4)
            for i, op in enumerate(OPERATIONS):
                bucket = RequestStats(offered=1)
                for stats in (bucket, aggregate):
                    stats.success(0, .01 * i, .05)
                requests[f"{kind}.{op}"] = bucket.report(300)
            requests[kind] = aggregate.report(300)
        row = {"requests": requests, "elapsed_seconds": 300}
        self.assertTrue(request_samples(row))
        audit = {"threshold_checks": dict.fromkeys(THRESHOLDS, True)}
        self.assertFalse(thresholds_pass(row, audit))  # exactly 50ms
        requests["persistent"]["latency"]["p99_ms"] = 49.999
        self.assertTrue(thresholds_pass(row, audit))
        audit["threshold_checks"][THRESHOLDS[-1]] = 1
        self.assertFalse(thresholds_pass(row, audit))
        requests["persistent.inspect"]["service_samples_ms"][0] = .01
        self.assertFalse(request_samples(row))

    def test_single_zero_service_cannot_hide_below_positive_percentiles(self):
        requests = {}
        for kind in ("persistent", "cli"):
            aggregate = RequestStats(offered=40)
            for op in OPERATIONS:
                bucket = RequestStats(offered=10)
                for _ in range(10):
                    bucket.success(0, 0, .001)
                    aggregate.success(0, 0, .001)
                requests[f"{kind}.{op}"] = bucket.report(300)
            requests[kind] = aggregate.report(300)
        cold = RequestStats(offered=20)
        for _ in range(20):
            cold.success(0, 0, .001)
        requests["cold_start"] = cold.report(0)
        row = {"requests": requests, "elapsed_seconds": 300}
        self.assertTrue(request_samples(row))
        for kind in ("persistent", "cli", "cold_start"):
            with self.subTest(kind=kind):
                keys = [kind] if kind == "cold_start" else [kind, f"{kind}.{OPERATIONS[0]}"]
                fields = ["service_samples_ms"] if kind != "cold_start" else ["service_samples_ms", "latency_samples_ms"]
                for key in keys:
                    for field in fields:
                        requests[key][field][0] = 0.
                self.assertFalse(request_samples(row))
                for key in keys:
                    for field in fields:
                        requests[key][field][0] = 1.
                self.assertTrue(request_samples(row))

    def test_paired_completion_order_preserves_ties_and_multiplicity(self):
        def bucket(*values):
            return {"latency_samples_ms": list(values), "service_samples_ms": [1.] * len(values)}

        requests = {f"cli.{op}": bucket() for op in OPERATIONS}
        requests.update({"cli": bucket(1, 2, 1, 3), "cli.logs": bucket(1, 1, 3), "cli.inspect": bucket(2)})
        self.assertIsNotNone(completion_samples(requests, "cli"))
        requests["cli.logs"] = bucket(1, 3, 1)  # same multiset, impossible completion order
        self.assertIsNone(completion_samples(requests, "cli"))
        requests["cli.logs"] = bucket(1, 2, 3)  # both subsequences fit, one sample used twice
        self.assertIsNone(completion_samples(requests, "cli"))

    def test_tied_completions_must_have_distinct_positions_across_operations(self):
        def bucket(*values):
            stats = RequestStats(offered=len(values))
            for ms in values:
                stats.success(0, 0, ms / 1000)
            return stats.report(300)

        requests = {}
        for kind in ("cli", "persistent"):
            requests[kind] = bucket(1, 2, 1, 3, 4, 5)
            for op, values in zip(OPERATIONS, ((1, 2), (1, 3), (4,), (5,)), strict=True):
                requests[f"{kind}.{op}"] = bucket(*values)
        row = {"requests": requests, "elapsed_seconds": 300}
        for kind in ("cli", "persistent"):
            original = requests[kind]
            # Both assignments of the first 1 can be valid, depending on the
            # next completion. A single greedy choice would reject one of them.
            for order, expected in (((1, 2, 1, 3), True), ((1, 3, 1, 2), True),
                                    ((1, 2, 3, 1), False), ((1, 3, 2, 1), False)):
                with self.subTest(kind=kind, order=order):
                    requests[kind] = bucket(*order, 4, 5)
                    self.assertEqual(requests[kind]["latency"], original["latency"])
                    self.assertEqual(requests[kind]["service"], original["service"])
                    self.assertIs(request_samples(row), expected)
            requests[kind] = original

    def test_real_fixture_and_missing_events_do_not_qualify(self):
        with tempfile.TemporaryDirectory(prefix="rp13e-controls-") as temp:
            result = fixture_controls(Path(temp))
            self.assertIs(result["quick_fixture_exit_zero_rejected"], True)
            self.assertGreater(result["detected_gaps"], 0)
            self.assertEqual(result["rejected_error_responses"], {"persistent": 1, "cli": 2})
            self.assertIs(result["fixtures_cleaned"], True)
            quick = load_json(Path(temp) / "quick-fixture.json")
            self.assertTrue(fixture_rejected(quick))
            for kind in ("persistent", "cli"):
                requests = quick["requests"]
                self.assertIsNotNone(completion_samples(requests, kind))
                logs = requests[f"{kind}.logs"]
                for key in ("latency_samples_ms", "service_samples_ms"):
                    logs[key].reverse()
                self.assertIsNone(completion_samples(requests, kind))
                if kind == "persistent":
                    self.assertIsNone(metrics(quick)["ws_timings"])
                for key in ("latency_samples_ms", "service_samples_ms"):
                    logs[key].reverse()
            timings = metrics(quick)["ws_timings"]
            for key, paired in timings["p99_by_operation"].items():
                bucket = quick["requests"][key]
                self.assertEqual(paired["latency_ms"], bucket["latency"]["p99_ms"])
                self.assertEqual(paired["after_dispatch_ms"],
                                 bucket["service_samples_ms"][paired["success_ordinal"] - 1])
            self.assertFalse(fixture_rejected(quick, "streams_intact"))
            quick["lifecycle"]["owned_daemon_reaped"] = False
            self.assertFalse(fixture_rejected(quick))
            quick["acceptance"]["checks"].update(daemon_alive=False, unrelated_field=False)
            quick["streams"]["errors"] = "non-numeric"
            details = FixtureFailure("quick_fixture_negative_failed", quick, 1).details
            self.assertEqual(details["failed_checks"], ["daemon_alive"])
            self.assertIs(details["cleaned"], False)
            self.assertIsNone(details["stream_errors"]["errors"])
            self.assertEqual(details["requests"]["persistent"]["offered"], 100)

    def test_measurement_excludes_first_event_on_every_subscription(self):
        measured = {str(i): 6000 for i in range(50)}
        whole = {k: n + 1 for k, n in measured.items()}
        row = {"streams": {"by_connection": measured},
               "stream_diagnostics": {"whole_run": {"by_connection": whole}}}
        self.assertTrue(measurement_excludes_startup(row))
        for invalid in (0, True, 6000.0, None, 6001, 6002):
            with self.subTest(measured=invalid):
                measured["49"] = invalid
                self.assertFalse(measurement_excludes_startup(row))
        del measured["49"]
        del whole["49"]
        self.assertFalse(measurement_excludes_startup(row))
        whole["49"] = 6001
        row["streams"] = row["stream_diagnostics"]["whole_run"]
        self.assertFalse(measurement_excludes_startup(row))
        self.assertFalse(measurement_excludes_startup({}))

    def test_cleanup_requires_both_observer_and_benchmark_evidence(self):
        row = {"lifecycle": {"owned_daemon_reaped": True, "temporary_root_removed": True},
               "observation": {"no_orphans": True, "probe_root_removed": True,
                               "orphan_counts": {"exited": 0, "running": 0}}}
        self.assertTrue(validate_report(row)["checks"]["cleanup"])
        for fields in row.values():
            for key, original in fields.items():
                with self.subTest(key=key):
                    for value in (False, None, 1):
                        fields[key] = value
                        self.assertFalse(validate_report(row)["checks"]["cleanup"])
                    fields[key] = original
        counts = row["observation"]["orphan_counts"]
        for key in ("running", "exited"):
            for invalid in (1, -1, False, 0.0, None):
                with self.subTest(state=key, value=invalid):
                    counts[key] = invalid
                    self.assertFalse(validate_report(row)["checks"]["cleanup"])
            del counts[key]
            self.assertFalse(validate_report(row)["checks"]["cleanup"])
            counts[key] = 0
        del row["observation"]["orphan_counts"]
        self.assertFalse(validate_report(row)["checks"]["cleanup"])

    def test_each_limit_rejects_a_lie_independently_of_the_other_limits(self):
        # Deliberately incomplete input: these are per-metric assertions, not a run.
        ws, idle, cold = THRESHOLDS
        flags = dict.fromkeys(THRESHOLDS, True)
        requests = {f"persistent.{op}": {"latency": {"p99_ms": 49.999}} for op in OPERATIONS}
        requests["cold_start"] = {"latency": {"p99_ms": 14.999}}
        rss = {"rss_max_mib": 34.999}
        row = {"package_binary_sha256": None, "requests": requests, "resources": {"daemon_idle": rss},
               "acceptance": {"threshold_checks": flags}}

        def limits():
            audit = validate_report(row)
            self.assertIs(audit["ok"], False)
            return {k for k in THRESHOLDS if audit["checks"][f"threshold:{k}"] is True}

        self.assertEqual(limits(), {ws, idle, cold})
        flags[ws] = 1
        self.assertEqual(limits(), {idle, cold})
        flags[ws] = True
        requests["persistent.logs"]["latency"]["p99_ms"] = 50
        self.assertEqual(limits(), {idle, cold})
        rss["rss_max_mib"] = 35
        self.assertEqual(limits(), {cold})
        requests["cold_start"]["latency"]["p99_ms"] = 15
        self.assertEqual(limits(), set())

    def test_ineligible_exit_zero_and_incomplete_checklists_are_never_green(self):
        self.assertFalse(totals({})["ok"])
        self.assertFalse(totals({"x": 1})["ok"])
        checks = finalize({"complete": True, "round": 1, "self_test_passed": True,
                           "benchmark_exit_code": 0, "backend": "rust",
                           "measurement_kind": "paseo_release_benchmark",
                           "acceptance": {"eligible": False, "passed": True, "reasons": [],
                                          "threshold_checks": {THRESHOLDS[0]: 1}}})["qualification_checks"]
        self.assertTrue(checks["benchmark_exit_zero"])
        self.assertFalse(checks["eligible"])
        self.assertFalse(checks["gate_set"])
        self.assertFalse(checks[f"threshold:{THRESHOLDS[0]}"])
        self.assertFalse(totals(checks)["ok"])

    def test_incomplete_empty_and_nan_reports_never_qualify(self):
        self.assertFalse(validate_report({}).get("ok"))
        self.assertFalse(validate_report(None).get("ok"))
        self.assertFalse(validate_report({"elapsed_seconds": float("nan")}).get("ok"))

    def test_finite_and_integer_validation_rejects_bool_and_infinity(self):
        # A complete report has a large evidence surface; a boundary-only input
        # must fail closed rather than infer values from absent fields.
        row = {"schema_version": 1, "suite": "load", "sha": "a" * 40,
               "target": "aarch64-unknown-linux-gnu", "archive_sha256": "b" * 64,
               "run_id": "local-test", "run_attempt": True, "started_unix_ns": 1,
               "finished_unix_ns": time.time_ns(), "complete": True, "backend": "rust",
               "measurement_kind": "paseo_release_benchmark", "config": {},
               "elapsed_seconds": float("inf")}
        audit = validate_report(row)
        self.assertFalse(audit["valid_document"])
        self.assertFalse(audit.get("ok"))

    def test_report_age_boundary_is_strictly_one_day(self):
        now = time.time_ns()
        cutoff = now - 24 * 3600 * 10**9
        self.assertEqual(now - cutoff, MAX_AGE_NS)
        duration = 320 * 10**9

        def fresh(started, finished):
            row = {"started_unix_ns": started, "finished_unix_ns": finished}
            return validate_report(row, now_ns=now)["checks"]["fresh_timestamps"]

        self.assertTrue(fresh(cutoff, cutoff + duration))
        self.assertTrue(fresh(now - duration, now))
        self.assertFalse(fresh(cutoff - 1, cutoff - 1 + duration))
        self.assertFalse(fresh(cutoff - 1 - duration, cutoff - 1))
        self.assertFalse(fresh(now - 2 * MAX_AGE_NS, now))
        self.assertFalse(fresh(now - duration, now + 1))
        self.assertFalse(fresh(now, now))
        self.assertFalse(fresh(now, now - duration))
        self.assertFalse(fresh(float(now - duration), now))


if __name__ == "__main__":
    unittest.main()
