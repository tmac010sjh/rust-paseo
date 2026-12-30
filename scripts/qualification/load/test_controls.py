"""Exercise the report mutations offline. Never issue a qualifying report."""
import hashlib
from pathlib import Path
import sys
import time
import unittest

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parents[1] / "tests")]
from test_bench_formal_audit import healthy_row
from checks import (PEER, PROCESS_CHECKS, SYSTEM_TIME_FIELDS, TIMEOUT_PHASES, cli_scopes_match, finalize, stream_budget,
                    stream_schedule, validate_report, warmup_accounted)
from verify import metrics, negative_controls
from benchlib.model import BenchConfig, distribution


class ReportControlsTests(unittest.TestCase):
    def test_collector_cannot_replace_a_cli_exit_ledger(self):
        child = dict(scope="short_lived_cli_children_wait4_disjoint_subtrees", coverage="each_reaped_cli_exit_subtree")
        collector = dict(scope="isolated_lifecycle_collector_processes")
        scopes = dict(cli_children=child, cli_cold_children=child, cli_collector=collector)
        self.assertTrue(cli_scopes_match(scopes))
        for name, fields in scopes.items():
            for field in fields:
                with self.subTest(ledger=name, field=field):
                    changed = {**scopes, name: fields.copy()}
                    del changed[name][field]
                    self.assertFalse(cli_scopes_match(changed))
                    for value in (True, None, "", "daemon", "each_invocation"):
                        changed[name][field] = value
                        self.assertFalse(cli_scopes_match(changed))

    def test_warmup_exit_counts_are_separate_from_the_measured_window(self):
        children = dict(scope="short_lived_cli_children_wait4_disjoint_subtrees",
                        coverage="each_reaped_cli_exit_subtree", complete=True, issues=[],
                        invocations=100, accounted_invocations=100, successful_invocations=99,
                        failed_invocations=1, timed_out_invocations=1, cancelled_invocations=0,
                        collection_errors=0, workload_successful=False, kernel_usage_matches=True)
        collector = dict(scope="isolated_lifecycle_collector_processes", complete=True, issues=[], invocations=100)
        resources = dict(cli_warmup_children=children, cli_warmup_collector=collector)
        self.assertTrue(warmup_accounted(resources))
        for key, original in resources.items():
            self.assertFalse(warmup_accounted({key: original}))
            for field, value in original.items():
                with self.subTest(scope=key, field=field):
                    broken = original.copy()
                    del broken[field]
                    self.assertFalse(warmup_accounted({**resources, key: broken}))
                    broken[field] = not value if type(value) is int else 1
                    self.assertFalse(warmup_accounted({**resources, key: broken}))
        for change in (dict(failed_invocations=0), dict(timed_out_invocations=2), dict(collection_errors=1),
                       dict(scope=collector["scope"]), dict(workload_successful=True)):
            self.assertFalse(warmup_accounted(dict(resources, cli_warmup_children=dict(children, **change))))
        for n in (20, 99, 101, 6000):
            other = dict(children, invocations=n, accounted_invocations=n, successful_invocations=n - 1)
            self.assertFalse(warmup_accounted(dict(cli_warmup_children=other,
                                                    cli_warmup_collector=dict(collector, invocations=n))))

    def test_source_snapshot_age_must_fit_after_the_last_reported_flush(self):
        row = healthy_row("rust", 1)
        row["benchmark_target"] = row.pop("target")
        row["package_binary_sha256"] = "a" * 64
        row["lifecycle"].update(startup_seconds=1, shutdown_seconds=1, total_wall_seconds=310.02)
        source = row["stream_diagnostics"]["by_agent"]["9"]["source"]
        for seq, age, valid in ((6121, 0, True), (6121, .1, False), (6121, 2000, False),
                                (6081, 2000, True), (6081, 2000.1, False), (6081, False, False)):
            with self.subTest(seq=seq, age=age):
                source.update(emitted=seq, state_age_ms=age)
                self.assertIs(validate_report(row)["checks"]["stream_integrity"], valid)
        source.update(emitted=6121, state_age_ms=.1)
        self.assertTrue(stream_schedule(row, 306.00005))
        self.assertFalse(stream_schedule(row, 306.000049))

    def test_whole_streams_fit_the_peer_schedule_even_when_all_tallies_agree(self):
        row = healthy_row("rust", 1)
        row["benchmark_target"] = row.pop("target")
        row["package_binary_sha256"] = "a" * 64
        row["lifecycle"].update(startup_seconds=1, shutdown_seconds=1, total_wall_seconds=310.02)
        budget = stream_budget(row)
        self.assertEqual(budget, 306)
        diag = row["stream_diagnostics"]
        whole = diag["whole_run"]
        self.assertTrue(stream_schedule(row, budget))  # 6100 published, 6120 consumed
        for count in (6121, 6122, 1_000_000):
            with self.subTest(count=count):
                delta = count - whole["by_connection"]["49"]
                diag["by_subscription"]["49"].update(events=count, last_seq=count)
                whole["by_connection"]["49"] = count
                whole["by_agent"]["9"] += delta
                whole["events"] += delta
                self.assertEqual(stream_schedule(row, budget), count == 6121)
                self.assertEqual(validate_report(row)["checks"]["stream_integrity"], count == 6121)

    def test_source_bounds_and_strict_reader_identities(self):
        row = healthy_row("rust", 1)
        target = row["benchmark_target"] = row.pop("target")
        agent = row["stream_diagnostics"]["by_agent"]["1"]
        for obj, key, invalid in ((target, "active_provider_processes", 10.0),
                                  (target, "active_provider_threads", 10.0),
                                  (agent, "subscriptions_with_events", 5.0),
                                  (agent, "subscriptions", [True, 11, 21, 31, 41]),
                                  (agent["source"], "error_code", False),
                                  (agent["source"], "emitted", 6122)):
            with self.subTest(field=key):
                good = obj[key]
                self.assertTrue(stream_schedule(row, 306))
                obj[key] = invalid
                self.assertFalse(stream_schedule(row, 306))
                obj[key] = good

    def test_each_mutation_targets_a_previously_passing_check(self):
        # Use the shared audit test's counters and samples only in memory.
        # There is no source commit, native host or run ID. This is not a release.
        row = healthy_row("rust", 1)
        target = row.pop("target")
        binary = "a" * 64
        target["release_artifacts_sha256"] = dict.fromkeys(("rust-paseo", "paseo-daemon"), binary)
        target.update(provider="pi", provider_driver="same_offline_rpc_subprocess",
                      direct_timeline_injection=False, peer_sha256=hashlib.sha256(PEER.read_bytes()).hexdigest())
        row.update(suite="unit-test", benchmark_target=target, package_binary_sha256=binary, bytes_unchanged=True,
                   benchmark_exit_code=0, complete=True, started_unix_ns=time.time_ns() - 320 * 10**9,
                   observation={"owned_exe_verified": True, "live_binary_sha256": binary,
                                "no_orphans": True, "orphan_counts": {"running": 0, "exited": 0},
                                "probe_root_removed": True, "driver_wall_seconds": 318,
                                "rss_since_stream_epoch": [[t, 10] for t in range(-1, 306)],
                                "peer_progress": [[t, t + .01, [[20 * t, t] for _ in range(10)]]
                                                  for t in range(5, 305)]})
        row["lifecycle"].update(startup_seconds=1, shutdown_seconds=1, total_wall_seconds=310)
        row["acceptance"]["reasons"] = []
        for name, bucket in row["requests"].items():
            rate = bucket["succeeded"] / row["elapsed_seconds"]
            bucket["throughput_rps"] = None if name == "cold_start" else rate
            if TIMEOUT_PHASES:
                bucket["timeout_phases"] = dict.fromkeys(TIMEOUT_PHASES, 0)
        for stats in row["resources"].values():
            stats.update(rss_mean_mib=10, vmhwm_mib=10, cpu_mean_pct=20, cpu_peak_pct=25)

        extra = []
        if PROCESS_CHECKS:
            from benchlib.load import kernel_resource_scope
            from benchlib.tree_clock import clock_report

            def snapshot(ns):
                return dict.fromkeys(("task_clock_ns", "enabled_ns", "running_ns", "wall_ns"), ns)

            row["acceptance"]["checks"].update(dict.fromkeys(PROCESS_CHECKS, True))
            for stats in row["resources"].values():
                stats["complete"] = True
            cold = dict(scope="short_lived_cli_children_wait4_disjoint_subtrees",
                        coverage="each_reaped_cli_exit_subtree",
                        complete=True, workload_successful=True, kernel_usage_matches=True, issues=[],
                        invocations=20, accounted_invocations=20, successful_invocations=20, failed_invocations=0,
                        timed_out_invocations=0, cancelled_invocations=0, collection_errors=0)
            row["resources"].update(
                daemon_tree_clock=clock_report(snapshot(10**9), snapshot(301_870_000_000)),
                daemon_tree=dict(complete=True, samples=50, missing_samples=0, issues={}),
                provider_load=dict(row["resources"]["daemon_load"], scope="owned_provider_pid_set"),
                cli_collector=dict(scope="isolated_lifecycle_collector_processes", complete=True,
                                   invocations=6000, issues=[]),
                cli_warmup_children=dict(cold, invocations=100,
                                         accounted_invocations=100, successful_invocations=100),
                cli_warmup_collector=dict(scope="isolated_lifecycle_collector_processes", complete=True,
                                          invocations=100, issues=[]),
                cli_cold_children=cold,
                cli_children=dict(cold, invocations=6000, accounted_invocations=6000,
                                  successful_invocations=6000, cancelled_during_acquire=0))
            scopes = row["resources"]
            for i, (name, field) in enumerate(SYSTEM_TIME_FIELDS.items()):
                scopes[name][field] = float(i)
            scopes["kernel_load"] = kernel_resource_scope([scopes[k] for k in SYSTEM_TIME_FIELDS], row["elapsed_seconds"])
            # The counter starts after warmup and may enclose the request drain.
            # Even reproducible clock snapshots cannot borrow the first-event wait.
            self.assertTrue(validate_report(finalize(row))["checks"]["resource_samples"])
            for ns in (301_870_000_001, 302_000_000_000, 301_009_999_999):
                changed = dict(scopes, daemon_tree_clock=clock_report(snapshot(10**9), snapshot(ns)))
                self.assertTrue(changed["daemon_tree_clock"]["complete"])
                audit = validate_report(dict(row, resources=changed))["checks"]
                self.assertTrue(audit["duration"])
                self.assertFalse(audit["resource_samples"])
            summary = metrics(row)
            self.assertTrue(summary["cli_scopes_match"])
            self.assertTrue(summary["warmup_accounted"])
            self.assertEqual(summary["cli_warmup_collector"], {"complete": True, "invocations": 100})
            self.assertEqual(summary["cli_warmup_children"]["accounted_invocations"], 100)
            self.assertEqual(summary["cli_collector"], {"complete": True, "invocations": 6000})
            self.assertEqual(summary["kernel_load"]["system_seconds"], 10)
            self.assertEqual(summary["kernel_load"]["system_seconds_by_scope"]["cli_collector"], 4)
            self.assertEqual(summary["cli_cold_children"]["accounted_invocations"], 20)
            self.assertIs(summary["cli_children"]["kernel_usage_matches"], True)
            self.assertNotIn("cancelled_during_acquire", summary["cli_cold_children"])
            extra += ["wrong_cli_scope", "wrong_collector_scope", "missing_cold_coverage",
                      "short_warmup", "missing_warmup_collector", "missing_process_check",
                      "non_boolean_process_check", "invalid_clock",
                      "clock_shorter_than_load", "clock_longer_than_run", "clock_overlaps_warmup", "clock_issue",
                      "incomplete_daemon_sample", "inconsistent_tree", "missing_provider_sample",
                      "missing_provider_rss", "wrong_provider_scope",
                      "missing_cli_invocation", "cli_kernel_mismatch", "missing_collector_sample", "collector_error",
                      "missing_kernel_summary", "missing_system_time", "wrong_system_time",
                      "missing_cold_invocation", "cold_timeout"]
        if TIMEOUT_PHASES:
            extra.append("hidden_timeout")

        audit = validate_report(finalize(row))
        self.assertEqual(row["total"], 33)
        self.assertIs(row["ok"], False)
        self.assertIs(audit["ok"], False)
        self.assertEqual({k for k, v in audit["checks"].items() if v is not True},
                         {"schema", "identity", "native_linux"})
        config = BenchConfig().to_dict()
        self.assertEqual(validate_report(dict(row, config=config)), audit)
        for field in ("connections", "agents", "payload_bytes", "max_inflight", "cold_runs"):
            with self.subTest(float_count=field):
                changed = {**config, field: float(config[field])}
                checks = validate_report(dict(row, config=changed))["checks"]
                self.assertFalse(checks["integrity"])
                self.assertTrue(checks["request_samples"])
                self.assertTrue(checks["stream_integrity"])
        self.assertCountEqual(negative_controls(row), [
            "quick", "float_connections", "fixture", "short_window", "overlapping_first_event_wait",
            "missing_stream", "startup_counted_as_load",
            "impossible_reader", "impossible_source", "boolean_reader",
            "missing_peer_progress", "missing_peer_sample",
            "missing_sample", "zero_cli_service", "wrong_offered", "cold_dispatch_gap", "boundary_p99",
            "boundary_idle", "boundary_cold",
            "checkpoint", "false_self_test", "false_acceptance", "false_flag", "empty_thresholds",
            "stale", "stale_start", "nan", "infinity", "orphan", "hidden_exited_orphan", "hidden_running_orphan",
            "daemon_not_reaped", "temp_not_removed", "missing_live_digest", "wrong_live_digest", "fake_green", *extra,
        ])
        self.assertEqual(validate_report(row), audit)

        # Even with zero successful calls the remaining controls must run.
        for bucket in row["requests"].values():
            bucket.update(succeeded=0, errors=bucket["offered"], error_codes={"request_error": bucket["offered"]},
                          latency_samples_ms=[], service_samples_ms=[], latency=distribution([]), service=distribution([]))
            if bucket["throughput_rps"] is not None:
                bucket["throughput_rps"] = 0.
        self.assertFalse(validate_report(row)["checks"]["request_samples"])
        controls = negative_controls(row)
        self.assertTrue({"missing_sample_group", "boundary_idle", "orphan", "fake_green"} <= set(controls))
        self.assertTrue({"missing_sample", "zero_cli_service", "boundary_p99", "boundary_cold"}.isdisjoint(controls))


if __name__ == "__main__":
    unittest.main()
