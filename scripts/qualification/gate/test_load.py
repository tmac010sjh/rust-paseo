"""Check load admission invariants independently of the benchmark's own tests."""
import runpy
from types import SimpleNamespace
import unittest

from evidence import (LOAD_CHECKS, LOAD_PROFILE, LOAD_RECHECKS, PROCESS_CHECKS, ROOT, TIMEOUT_PHASES,
                      GateError, check_cli_scope_audit, check_duration_audit, check_load_audit, check_load_contract, check_load_window,
                      check_request_audit, check_resource_audit, check_warmup_audit, validate_details)


class LoadContractTests(unittest.TestCase):
    def test_measured_and_cold_exits_require_independent_cli_scopes(self):
        child = {"scope": "short_lived_cli_children_wait4_disjoint_subtrees", "coverage": "each_reaped_cli_exit_subtree"}
        expected = {"cli_children": child, "cli_cold_children": child,
                    "cli_collector": {"scope": "isolated_lifecycle_collector_processes"}}
        seen = set()

        def audit(resources, ignore=None):
            self.assertEqual(resources.keys(), expected.keys())
            faults = {(name, key, "mixed" if key in resources[name] else "missing")
                      for name, fields in expected.items() for key, value in fields.items()
                      if resources[name].get(key) != value}
            self.assertLessEqual(len(faults), 1)
            seen.update(faults)
            return faults <= {ignore}

        check_cli_scope_audit(audit)
        self.assertEqual(len(seen), 10)
        for fault in sorted(seen):
            with self.subTest(fault=fault), self.assertRaisesRegex(GateError, "CLI scope audit accepted"):
                check_cli_scope_audit(lambda resources: audit(resources, ignore=fault))
        for invalid in (None, lambda _: False, lambda _: 1, lambda _: True):
            with self.assertRaisesRegex(GateError, "CLI scope audit"):
                check_cli_scope_audit(invalid)

    def test_warmup_controls_require_separate_and_complete_exit_records(self):
        def audit(resources, *, ignore=None):
            self.assertFalse({"cli_children", "cli_collector", "cli_cold_children"} & resources.keys())
            children = resources.get("cli_warmup_children")
            collector = resources.get("cli_warmup_collector")
            if not children or not collector:
                return ignore == ("children" if not children else "collector")
            self.assertEqual(children["accounted_invocations"], collector["invocations"])
            self.assertEqual(children["invocations"], collector["invocations"])
            self.assertIs(children["workload_successful"], children["timed_out_invocations"] == 0)
            errors = children["collection_errors"]
            faults = {name for name, bad in (
                ("short", collector["invocations"] != 100), ("scope", children["scope"] == collector["scope"]),
                ("boolean", type(errors) is not int), ("error", errors != 0),
                ("exits", children["successful_invocations"] + children["failed_invocations"] != children["invocations"]),
            ) if bad}
            self.assertLessEqual(len(faults), 1)
            return faults <= {ignore}

        check_warmup_audit(audit)
        for fault in ("children", "collector", "short", "scope", "boolean", "error", "exits"):
            with self.subTest(fault=fault), self.assertRaisesRegex(GateError, f"failed control {fault}"):
                check_warmup_audit(lambda resources: audit(resources, ignore=fault))
        for invalid in (None, lambda r: 1, lambda r: r["cli_warmup_children"]["workload_successful"]):
            with self.assertRaisesRegex(GateError, "warmup accounting"):
                check_warmup_audit(invalid)

    def test_resource_controls_isolate_clock_and_provider_faults(self):
        def clock(before, after):
            return after["wall_ns"] - before["wall_ns"]

        def kernel(scopes, elapsed):
            self.assertEqual(elapsed, 300)
            self.assertEqual(len(scopes), 5)
            return sum(s.get("system_cpu_seconds", s.get("system_seconds")) for s in scopes)

        def audit(row, *, ignore=None):
            self.assertFalse({"run_id", "sha", "archive_sha256"} & row.keys())
            resources = row["resources"]
            self.assertEqual(resources["kernel_load"], 5)
            self.assertEqual(resources["cli_children"]["cancelled_during_acquire"], 0)
            ns = resources["daemon_tree_clock"]
            provider = resources["provider_load"]
            faults = {name for name, bad in (
                ("overlap", ns > 300_250_000_000), ("short", ns < 300_000_000_000),
                ("scope", provider["scope"] != "owned_provider_pid_set"),
                ("rss", "rss_mean_mib" not in provider), ("cpu", type(provider["cpu_peak_pct"]) is bool),
            ) if bad}
            self.assertLessEqual(len(faults), 1)
            return {"ok": False, "checks": {"duration": True, "resource_samples": faults <= {ignore}}}

        check_resource_audit(audit, clock, kernel)
        for fault in ("overlap", "short", "scope", "rss", "cpu"):
            with self.subTest(fault=fault), self.assertRaisesRegex(GateError, f"failed control {fault}"):
                check_resource_audit(lambda row: audit(row, ignore=fault), clock, kernel)
        for duration, resource in ((False, True), (True, False), (True, 1)):
            result = {"ok": False, "checks": {"duration": duration, "resource_samples": resource}}
            with self.assertRaisesRegex(GateError, "failed control boundary"):
                check_resource_audit(lambda row: result, clock, kernel)

    def test_duration_auditor_must_include_the_last_first_event(self):
        def audit(row, *, ignore=None):
            self.assertFalse({"run_id", "sha", "archive_sha256"} & row.keys())
            readers = row["stream_diagnostics"]["by_subscription"]
            life = row["lifecycle"]
            budget = life["total_wall_seconds"] - life["startup_seconds"] - life["shutdown_seconds"]
            budget -= sum(row["requests"]["cold_start"]["latency_samples_ms"]) / 1000
            budget -= LOAD_PROFILE["idle_seconds"] + LOAD_PROFILE["warmup"] + row["elapsed_seconds"]
            self.assertEqual(budget, 0.5)
            waits = [sub.get("first_event_after_ms") for sub in readers.values()]
            if len(waits) != 50:
                fault = "missing"
            elif None in waits:
                fault = "untimed"
            elif max(waits) > budget * 1000:
                fault = "late"
            else:
                self.assertEqual(max(waits), budget * 1000)
                fault = None
            return {"ok": False, "checks": {"duration": fault in (None, ignore)}}

        check_duration_audit(audit)
        for fault in ("late", "untimed", "missing"):
            with self.subTest(fault=fault), self.assertRaisesRegex(GateError, f"failed control {fault}"):
                check_duration_audit(lambda row: audit(row, ignore=fault))
        for bad in ({}, {"ok": False, "checks": {"duration": False}}, {"ok": True, "checks": {"duration": True}}):
            with self.assertRaisesRegex(GateError, "failed control boundary"):
                check_duration_audit(lambda row: bad)

    def test_request_auditor_must_distinguish_each_fault_from_ordered_samples(self):
        model = SimpleNamespace(**runpy.run_path(str(ROOT / "scripts/benchlib/model.py")))
        # Both legal orders are needed: a greedy assignment of the first
        # repeated pair to a fixed operation loses one of them.
        legal = {(1, 2, 1, 3), (1, 3, 1, 2)}
        conflicts = {(1, 2, 3, 1), (1, 3, 2, 1)}
        seen = set()

        def audit(row, *, ignore=None, flip=None):
            requests = row["requests"]
            invalid = set()
            for kind in ("cli", "persistent"):
                latency = requests[kind]["latency_samples_ms"]
                if len(latency) == 6:
                    order = tuple(latency[:4])
                    case = kind, order
                    seen.add(case)
                    self.assertEqual(latency[4:], [4, 5])
                    self.assertEqual(requests[kind]["service_samples_ms"], [v / 2 for v in latency])
                    for op, values in zip(model.OPERATIONS, ([1, 2], [1, 3], [4], [5]), strict=True):
                        bucket = requests[f"{kind}.{op}"]
                        self.assertEqual(bucket["latency_samples_ms"], values)
                        self.assertEqual(bucket["service_samples_ms"], [v / 2 for v in values])
                    accepted = order in legal
                    if case == flip:
                        accepted = not accepted
                    if not accepted:
                        invalid.add("tied_" + kind)
                    continue
                if 0 in requests[kind]["service_samples_ms"]:
                    invalid.add("zero_" + kind)
                for key in ("latency_samples_ms", "service_samples_ms"):
                    times = requests[f"{kind}.logs"][key]
                    expected = requests[kind][key][::2][:2]
                    self.assertCountEqual(times, expected)
                    if times != expected:
                        invalid.add(kind)
            cold = requests["cold_start"]
            if cold["service_samples_ms"] != cold["latency_samples_ms"]:
                invalid.add("cold_start")
            if 0 in cold["service_samples_ms"]:
                invalid.add("zero_cold_start")
            for bucket in requests.values():
                self.assertGreater(min(bucket["service"].values()), 0)
            self.assertLessEqual(len(invalid), 1)
            return {"ok": False, "checks": {"request_samples": invalid <= {ignore}}}

        check_request_audit(audit, model)
        self.assertEqual(seen, {(kind, order) for kind in ("persistent", "cli") for order in legal | conflicts})
        for case in sorted(seen):
            with self.subTest(case=case), self.assertRaisesRegex(GateError, f"failed control tied_{case[0]}"):
                check_request_audit(lambda row: audit(row, flip=case), model)
        for kind in ("persistent", "cli", "cold_start", "zero_persistent", "zero_cli", "zero_cold_start"):
            with self.subTest(kind=kind), self.assertRaisesRegex(GateError, f"failed control {kind}"):
                check_request_audit(lambda row: audit(row, ignore=kind), model)
        for result in ({}, {"ok": False, "checks": {"request_samples": False}},
                       {"ok": True, "checks": {"request_samples": True}}):
            with self.subTest(result=result), self.assertRaisesRegex(GateError, "failed control ordered"):
                check_request_audit(lambda row: result, model)
        with self.assertRaisesRegex(GateError, "benchmark operations"):
            check_request_audit(audit, SimpleNamespace(OPERATIONS=model.OPERATIONS[:-1]))

    def test_load_must_fit_this_invocation_on_both_clocks(self):
        second = 10**9
        start = dict(unix_ns=5000 * second, monotonic_ns=second)
        end = dict(unix_ns=5307 * second, monotonic_ns=308 * second)
        report = dict(started_unix_ns=start["unix_ns"], finished_unix_ns=end["unix_ns"],
                      observation={"driver_wall_seconds": 307})
        check_load_window(report, start, end)
        for first, last in ((5000 * second - 1, 5307 * second), (5000 * second, 5307 * second + 1),
                            (1400 * second, 1707 * second), (5307 * second, 5000 * second)):
            with self.subTest(first=first, last=last), self.assertRaisesRegex(GateError, "outside this invocation"):
                check_load_window(dict(started_unix_ns=first, finished_unix_ns=last), start, end)
        # A wall clock jump cannot make a short process eligible. A long
        # running process cannot make a quick measurement eligible either.
        for interval in (300 * second, 305 * second, 307 * second - 1):
            with self.subTest(interval=interval, clock="wall"), self.assertRaisesRegex(GateError, "insufficient time"):
                check_load_window(dict(report, finished_unix_ns=start["unix_ns"] + interval), start, end)
            with self.subTest(interval=interval, clock="monotonic"), self.assertRaisesRegex(GateError, "insufficient time"):
                check_load_window(report, start, dict(end, monotonic_ns=start["monotonic_ns"] + interval))

    def test_load_rejects_missing_and_malformed_timing_evidence(self):
        data = [dict(started_unix_ns=2, finished_unix_ns=400_000_000_000, observation={"driver_wall_seconds": 320}),
                dict(unix_ns=1, monotonic_ns=1), dict(unix_ns=500_000_000_000, monotonic_ns=500_000_000_000)]
        check_load_window(*data)
        with self.assertRaisesRegex(GateError, "missing preflight clock"):
            check_load_window(data[0], None, data[2])
        for index, fields in enumerate(data):
            for key in fields.keys() - {"observation"}:
                for value in (None, True, float(fields[key]), str(fields[key]), 0, -1):
                    changed = [item.copy() for item in data]
                    if value is None:
                        del changed[index][key]
                    else:
                        changed[index][key] = value
                    with self.subTest(index=index, key=key, value=value), self.assertRaises(GateError):
                        check_load_window(*changed)

    def test_reported_driver_must_fit_wall_and_monotonic_time(self):
        second = 10**9
        start = dict(unix_ns=second, monotonic_ns=second)
        for elapsed, wall in ((310, 320), (320, 310)):
            report = dict(started_unix_ns=2 * second, finished_unix_ns=(wall + 2) * second)
            end = dict(unix_ns=325 * second, monotonic_ns=(elapsed + 1) * second)
            for driver in (307, 308.5, 310):
                check_load_window(dict(report, observation={"driver_wall_seconds": driver}), start, end)
            for driver in (None, True, "310", 306.999, 310.001, 318, float("nan"), float("inf")):
                obs = {} if driver is None else {"driver_wall_seconds": driver}
                with self.subTest(driver=driver, elapsed=elapsed), self.assertRaisesRegex(GateError, "driver duration"):
                    check_load_window(dict(report, observation=obs), start, end)

    def test_live_daemon_and_both_benchmark_roles_must_match_archive(self):
        binary = "a" * 64
        roles = {"paseo-daemon": binary, "rust-paseo": binary}
        target = dict(release_artifacts_unchanged=True, release_artifacts_sha256=roles)
        obs = dict(owned_exe_verified=True, live_binary_sha256=binary)
        report = dict(origin="github", complete=True, benchmark_exit_code=0, package_binary_sha256=binary,
                      bytes_unchanged=True, observation=obs, benchmark_target=target)

        def rejected(reason, **changes):
            with self.subTest(changes=changes), self.assertRaisesRegex(GateError, reason):
                validate_details(report | changes, "load", {}, binary)

        # A consistent identity alone still cannot reach the sample audit.
        rejected("benchmark checklist")
        for value in (None, False, 0.0, 1, -1):
            rejected("benchmark exit status", benchmark_exit_code=value)
        rejected("running daemon", observation=None)
        rejected("running daemon", observation={"owned_exe_verified": True})
        rejected("benchmark roles", benchmark_target=None)
        for value in (False, 1, None):
            rejected("running daemon", bytes_unchanged=value)
            rejected("running daemon", observation=dict(obs, owned_exe_verified=value))
            rejected("benchmark roles", benchmark_target=dict(target, release_artifacts_unchanged=value))
        for digest in (None, 1, "b" * 64, binary[:-1]):
            rejected("running daemon", observation=dict(obs, live_binary_sha256=digest))
        for role in roles:
            missing = dict(roles)
            del missing[role]
            for changed in (missing, roles | {role: "b" * 64}, roles | {"other": binary}):
                rejected("benchmark roles", benchmark_target=dict(target, release_artifacts_sha256=changed))

    def test_final_health_cannot_replace_continuous_peer_evidence(self):
        binary = "a" * 64
        target = dict(release_artifacts_unchanged=True, provider_sources_healthy=True,
                      release_artifacts_sha256={"paseo-daemon": binary, "rust-paseo": binary})
        observation = dict(owned_exe_verified=True, live_binary_sha256=binary)
        report = dict(origin="github", complete=True, benchmark_exit_code=0, package_binary_sha256=binary, bytes_unchanged=True,
                      benchmark_target=target, qualification_checks=dict.fromkeys(LOAD_CHECKS, True))
        for progress in (None, [], True, "passed", {"ok": True}):
            obs = observation if progress is None else dict(observation, peer_progress=progress)
            with self.subTest(progress=progress), self.assertRaisesRegex(GateError, "peer progress samples"):
                validate_details(dict(report, observation=obs), "load", {}, binary)

    def test_frozen_workload_cannot_shrink(self):
        profile = dict(duration=300, warmup=5, idle_seconds=2, connections=50, short_rate=20,
                       request_rate=1, agents=10, stream_hz=20, payload_bytes=128, timeout=2,
                       max_inflight=256, cold_runs=20)
        phases, checks = sorted(TIMEOUT_PHASES), sorted(PROCESS_CHECKS)
        check_load_contract(profile, checks, phases)
        driver = runpy.run_path(str(ROOT / "scripts/benchlib/model.py"))["BenchConfig"]
        actual = driver(duration=300.0).to_dict()
        check_load_contract(actual, checks, phases)
        for key in ("connections", "agents", "payload_bytes", "max_inflight", "cold_runs"):
            changed = {**actual, key: float(actual[key])}
            with self.subTest(field=key):
                with self.assertRaises(ValueError):
                    driver(**changed)
                with self.assertRaisesRegex(GateError, "frozen workload"):
                    check_load_contract(changed, checks, phases)
        for changed in (driver.quick().to_dict(), driver(max_inflight=255).to_dict(), dict(actual, extra=1)):
            with self.assertRaisesRegex(GateError, "frozen workload"):
                check_load_contract(changed, checks, phases)
        for key in profile:
            for value in (0, True, None):
                changed = dict(profile)
                if value is None:
                    del changed[key]
                else:
                    changed[key] = value
                with self.subTest(key=key, value=value), self.assertRaisesRegex(GateError, "frozen workload"):
                    check_load_contract(changed, checks, phases)

    def test_old_drivers_must_not_disable_process_or_timeout_checks(self):
        checks = ("tree_clock_complete", "provider_samples_complete", "process_accounting_complete")
        phases = ("before_dispatch", "awaiting_result", "late_result")
        check_load_contract(LOAD_PROFILE, checks, phases)
        for label, items in (("process checks", checks), ("timeout phases", phases)):
            for key in items:
                rest = tuple(item for item in items if item != key)
                for changed in ((), None, rest, rest + (rest[0],), rest + ("unknown",), items + (key,)):
                    with self.subTest(label=label, changed=changed), self.assertRaisesRegex(GateError, label):
                        check_load_contract(LOAD_PROFILE, changed if items is checks else checks,
                                            changed if items is phases else phases)

    def test_every_recomputed_check_must_be_present_and_true(self):
        checks = dict.fromkeys(LOAD_CHECKS, True)
        checks.update(dict.fromkeys(("qualification_check_map", "reported_counts_match", "matches:sha",
                                    "matches:target", "matches:archive_sha256", "matches:package_binary_sha256"), True))
        self.assertEqual(len(checks), 39)
        audit = dict(ok=True, total=39, passed=39, failed=0, skipped=0, checks=checks)
        check_load_audit(audit)
        for key in checks:
            missing = dict(checks)
            del missing[key]
            for changed in (missing, missing | {"unrelated": True}, checks | {key: False}, checks | {key: 1}):
                with self.subTest(key=key), self.assertRaisesRegex(GateError, "sample rechecks"):
                    check_load_audit(audit | {"checks": changed})

    def test_validator_success_flag_or_contradictory_counts_cannot_authorize(self):
        audit = dict(ok=True, total=39, passed=39, failed=0, skipped=0, checks=dict.fromkeys(LOAD_RECHECKS, True))
        for result in (None, {}, {"ok": True}, audit | {"ok": 1}, audit | {"ok": False}):
            with self.assertRaises(GateError):
                check_load_audit(result)
        for key, value in (("total", 33), ("passed", 38), ("failed", 1), ("skipped", 1)):
            for replacement in (value, False, None, float(audit[key])):
                with self.subTest(key=key, value=replacement), self.assertRaisesRegex(GateError, "recheck counts"):
                    check_load_audit(audit | {key: replacement})
