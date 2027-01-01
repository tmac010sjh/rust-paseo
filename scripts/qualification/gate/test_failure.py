"""Run the actual qualification shell against failing, isolated processes."""
import json
import shutil
import subprocess
from types import SimpleNamespace

from evidence import ROOT, GateError, read_record
from failure import discovery_failure, summary
from test_gate import SmokeFixture, action_source, nonpassing_counts
from wiring import SUITE, load, verify_layout


class QualificationFixture(SmokeFixture):
    def smoke_step(self):
        doc = load()
        verify_layout(doc)
        script = doc["jobs"]["qualify"]["steps"][-2]["run"].replace(SUITE, "smoke")
        shutil.copytree(self.inputs / f"package-{self.native}", self.root / "candidate-input")
        output = self.root / "outputs"
        env = dict(self.env, **action_source(self.batch.sha), ARCH=self.native, GITHUB_ACTIONS="true",
                   GITHUB_JOB="qualify", GITHUB_SHA=self.batch.sha, GITHUB_RUN_ID=self.batch.run_id,
                   GITHUB_RUN_ATTEMPT=self.batch.run_attempt, RUNNER_TEMP=str(self.root), TMPDIR=str(self.root),
                   GATE_NEEDS=json.dumps({"build": self.needs["build"]}), GITHUB_OUTPUT=str(output),
                   PASEO_QUALIFICATION_NODE_MODULES=str(self.root / "unreviewed-host-sdk"),
                   GITHUB_ENV=str(output), GITHUB_PATH=str(output), GITHUB_STATE=str(output), GITHUB_STEP_SUMMARY=str(output))
        green = self.base / f"raw-{self.native}-smoke.json"
        return script, output, env, green


class ReceiptTests(QualificationFixture):
    # Interrupt the signer in the disposable checkout only. For late faults,
    # let the real checker finish and change its output during Python shutdown.
    module = "scripts/qualification/gate/sources.py"
    extra_sources = SmokeFixture.extra_sources | {module: (ROOT / module).read_text() + r"""
if 'check-report' in sys.argv:
    import atexit
    fault = os.environ['SIGNER_FAULT']
    evidence = Path(os.environ['RUNNER_TEMP']) / 'evidence.json'
    receipt = Path(os.environ['GITHUB_OUTPUT'])
    if fault == 'early':
        os._exit(0)
    if fault == 'changed':
        atexit.register(evidence.write_bytes, b'private fixture')
    if fault == 'linked':
        atexit.register(lambda: evidence.symlink_to(evidence.rename(evidence.with_suffix('.old'))))
    if fault == 'extra':
        atexit.register(lambda: receipt.write_bytes(receipt.read_bytes() + b'\n'))
    if fault == 'failed':
        atexit.register(os._exit, 7)
"""}

    def test_upload_requires_a_fresh_matching_receipt(self):
        script, output, env, green = self.smoke_step()
        evidence = self.root / "evidence.json"
        for fault in ("early", "changed", "linked", "extra", "failed"):
            with self.subTest(fault=fault):
                if fault == "early":
                    shutil.copyfile(green, evidence)
                result = subprocess.run(["bash", "-c", script], cwd=self.repo, timeout=20, capture_output=True,
                                        text=True, env=dict(env, FIXTURE=str(green), STATUS="0", SIGNER_FAULT=fault))
                self.assertEqual(result.returncode, 7 if fault == "failed" else 1, result.stderr)
                if fault != "failed":
                    self.assertIn("::error::", result.stderr)
                self.assertNotIn("private fixture", result.stdout + result.stderr)
                self.assertFalse(output.exists())
                self.assertFalse(list(self.root.glob("qualification.*")))
            evidence.unlink(missing_ok=True)
            output.unlink(missing_ok=True)


class FailureTests(QualificationFixture):
    def test_failure_path_cannot_issue_a_receipt(self):
        script, output, env, green = self.smoke_step()
        good = read_record(green)
        balanced = []
        for index, change in enumerate(nonpassing_counts(good["total"])):
            path = self.root / f"nonpassing-{index}.json"
            path.write_text(json.dumps(good | change))
            balanced.append((0, path, "smoke: empty, failed, skipped or incomplete results"))
        cleanup = self.root / "cleanup.json"
        bad = dict(good, ok=False, error="pid_file_left", failed=1,
                   checks=[{"name": "official_sdk", "status": "failed"}])
        bad["passed"] -= 1
        cleanup.write_text(json.dumps(bad))
        stale = self.root / "stale.json"
        stale.write_text(json.dumps(dict(bad, run_attempt="1")))
        wrong = self.root / "wrong.json"
        wrong.write_text(json.dumps(dict(bad, archive_sha256="0" * 64)))
        broken = self.root / "invalid.json"
        broken.write_text('{"private fixture report":')
        for status, report, message in (*balanced,
                                        (7, green, "success claim rejected"), (130, green, "success claim rejected"),
                                        (1, cleanup, "error_code=pid_file_left failed_check=official_sdk"),
                                        (1, stale, "invalid report identity or counts"),
                                        (1, wrong, "invalid report identity or counts"),
                                        (3, cleanup, "unverified candidate inputs"),
                                        (4, cleanup, "unverified candidate inputs"),
                                        (9, cleanup, "diagnostics unavailable"),
                                        (2, broken, "missing or invalid report"), (1, "missing", "missing or invalid report"),
                                        (0, green, "missing or changed native preflight digest"),
                                        (0, broken, "Release blocked (check-report)"), (0, "missing", "Release blocked (check-report)")):
            with self.subTest(status=status, report=report):
                alter = "1" if status == 3 or (status == 0 and report == green) else ""
                checkout = self.repo
                if status in (4, 9):
                    checkout = shutil.copytree(self.repo, self.root / f"mutated-{status}")
                result = subprocess.run(["bash", "-ec", script], cwd=checkout, timeout=20, capture_output=True,
                                        text=True, env=dict(env, FIXTURE=str(report), STATUS=str(status), ALTER_PREFLIGHT=alter,
                                                           DIRTY_TREE="1" if status == 4 else "",
                                                           REMOVE_DIAGNOSTIC="1" if status == 9 else ""))
                logs = result.stdout + result.stderr
                self.assertEqual(result.returncode, status or 1, logs)
                self.assertIn(message, logs)
                if status:
                    self.assertIn(f"::error::{self.native}/smoke failed (exit {status})", logs)
                if report in (stale, wrong) or status in (3, 4, 9):
                    self.assertNotIn("pid_file_left", logs)
                    self.assertNotIn("passed=", logs)
                self.assertNotIn("private fixture", logs)
                self.assertFalse(output.exists())
                self.assertFalse((self.root / "evidence.json").exists())
                self.assertFalse(list(self.root.glob("qualification.*")))
            # A failed subtest must not leave a receipt for the next case or the control.
            output.unlink(missing_ok=True)
            (self.root / "evidence.json").unlink(missing_ok=True)
        # Control: the same input and process with an untouched marker.
        subprocess.run(["bash", "-ec", script], cwd=self.repo, timeout=20, capture_output=True, check=True,
                       env=dict(env, FIXTURE=str(green), STATUS="0"))
        key = f"checks_{self.native}_smoke"
        self.assertEqual(output.read_text(), f"{key}={self.needs['qualify']['outputs'][key]}\n")
        self.assertFalse(list(self.root.glob("qualification.*")))

    def test_diagnostics_only_show_reviewed_check_names_and_counts(self):
        raw = self.root / "report.json"
        private = "private fixture payload"
        report = read_record(self.base / f"raw-{self.native}-smoke.json")
        raw.write_text(json.dumps(dict(report, ok=False, error=private, total=private, passed=True, failed=1,
                                      skipped=-1, checks=[{"name": private, "status": "failed"},
                                                          {"name": "install_audit", "status": "failed"}])))
        self.assertEqual(summary("smoke", raw), "failed=1 failed_check=install_audit")
        raw.write_text(json.dumps(dict(suite="load", error=private, qualification_checks={
            private: False, "duration": False, "threshold:idle_rss_lt_35mib": False, "resource_samples": True})))
        self.assertEqual(summary("load", raw), "failed_checks=duration,threshold:idle_rss_lt_35mib")
        self.assertEqual(summary("full", raw), "wrong suite in report")
        raw.write_text(json.dumps(dict(suite="full", total=3, passed=2, failed=1, details=private)))
        self.assertEqual(summary("full", raw), "total=3 passed=2 failed=1")
        raw.write_text(json.dumps(dict(suite="full", first_failure=dict(shard="product:" + private, reason=private))))
        self.assertEqual(summary("full", raw), "family=product")
        for reason, suffix in (("open_obligations", " error_code=open_obligations"),
                               ("run_incomplete", " error_code=run_incomplete"),
                               ("chromium_unavailable", " error_code=chromium_unavailable"),
                               ("restart_setup_drift", " error_code=restart_setup_drift"),
                               ("restart_record_drift", " error_code=restart_record_drift"),
                               ("restart_inputs_drift", " error_code=restart_inputs_drift"),
                               ("restart_metadata_drift", " error_code=restart_metadata_drift"),
                               ("chromium_unavailable:" + private, ""), ("restart_inputs_drift " + private, ""),
                               ("run_incomplete\n" + private, ""), (private, ""), ([], "")):
            raw.write_text(json.dumps(dict(suite="full", failed=1, active=private, first_failure={"reason": reason,
                                                                                "case_id": private, "shard": private})))
            self.assertEqual(summary("full", raw), "failed=1" + suffix)

    def test_full_checkpoint_keeps_prior_failure_and_only_reviewed_progress(self):
        raw = self.root / "report.json"
        first = dict(reason="process_exit", shard="private")
        interrupted = dict(reason="run_incomplete", shard="private")
        report = dict(suite="full", ok=False, complete=False, active="private", stage="executing",
                      executed=1, first_failure=first, errors=[first, interrupted])

        def diagnose(**changes):
            raw.write_text(json.dumps(report | changes))
            return summary("full", raw)

        base = "error_code=process_exit"
        self.assertEqual(diagnose(), base + " checkpoint_stage=executing executed=1")
        for stage in ("checkout", "inventory", "catalog", "fixtures", "discovery", "executing"):
            with self.subTest(stage=stage):
                self.assertEqual(diagnose(stage=stage, executed=0, first_failure=interrupted, errors=[interrupted]),
                                 f"error_code=run_incomplete checkpoint_stage={stage} executed=0")
        for stage in ("executing\nprivate", [], None):
            self.assertEqual(diagnose(stage=stage), base + " checkpoint_stage=unknown executed=1")
        for count in (True, 1.0, -1, 2**31, "private", None):
            self.assertEqual(diagnose(executed=count), base + " checkpoint_stage=executing")
        self.assertEqual(diagnose(ok=True), "success claim rejected " + base)
        for change in (dict(complete=True), dict(complete=0), dict(ok=0), dict(errors=[]),
                       dict(errors=[first]), dict(errors=[None]), dict(errors=[{"reason": "run_incomplete\nprivate"}])):
            self.assertEqual(diagnose(**change), base)

    def test_full_distinguishes_zero_case_failures_before_discovery(self):
        raw = self.root / "report.json"
        row = dict(suite="full", total=0, passed=0, failed=0, skipped=0, ok=False, error="archive_unavailable")
        counts = "total=0 passed=0 failed=0 skipped=0"
        for code in ("sha_mismatch", "native_runner_required", "archive_unavailable", "archive_audit_failed",
                     "unsafe_member_mode", "resource_mismatch", "dirty_tree"):
            for first in ({"reason": code}, {"reason": code + "\nprivate"}, {"reason": [code]}, None, code):
                with self.subTest(first=first):
                    raw.write_text(json.dumps(row | {"first_failure": first}))
                    suffix = f" error_code={code}" if first == {"reason": code} else ""
                    self.assertEqual(summary("full", raw), counts + suffix)

    def test_load_failure_counts_and_success_latency_are_bounded_and_independent(self):
        raw = self.root / "report.json"
        private = "private fixture payload"
        counts = dict(succeeded=100, errors=3, timeouts=2, overload=1, offered=106, error_codes={private: 3})
        operation = dict(counts, latency_samples_ms=list(range(100, 0, -1)), samples_truncated=False,
                         latency={"p99_ms": 1}, service_samples_ms=[2] * 100)
        requests = {"persistent": counts, "cli": counts, "persistent." + private: operation,
                    "persistent.workspace_ls": operation, "cli.logs": operation}
        row = dict(suite="load", ok=False, requests=requests, streams=dict(errors=4, details=private),
                   qualification_checks={"request_samples": False, private: False})
        raw.write_text(json.dumps(row))
        self.assertEqual(summary("load", raw), "failed_checks=request_samples stream_errors=4 "
                         "persistent_succeeded=100/106 persistent_errors=3 persistent_timeouts=2 persistent_overload=1 "
                         "cli_succeeded=100/106 cli_errors=3 cli_timeouts=2 cli_overload=1 ws_workspace_ls_success_p99_ms=99.000")
        for change in (dict(samples_truncated=True), dict(samples_truncated=0), dict(succeeded=1),
                       dict(succeeded=100.0), dict(succeeded=True, latency_samples_ms=[1]),
                       dict(succeeded=0, latency_samples_ms=[]), dict(latency_samples_ms=private),
                       *(dict(succeeded=1, latency_samples_ms=[v]) for v in (True, {}, private, -1, 0, 10**100))):
            with self.subTest(change=change):
                raw.write_text(json.dumps(dict(row, streams={"errors": True}, requests={
                    "persistent": dict(counts, errors=True), "cli": dict(counts, offered=107),
                    "persistent.inspect": operation | change})))
                self.assertEqual(summary("load", raw), "failed_checks=request_samples")
        for change in (dict(ok=True), dict(ok=None), dict(qualification_checks={"request_samples": True}),
                       dict(requests=[], streams=private)):
            raw.write_text(json.dumps(row | change))
            self.assertNotIn("_succeeded", summary("load", raw))
            self.assertNotIn("_p99_ms", summary("load", raw))

    def test_load_p99_split_uses_the_same_completion_and_rejects_invalid_pairs(self):
        raw = self.root / "report.json"
        # At rank 99, the first of two 99 ms requests took 9 ms after dispatch.
        # The independently ranked service interval is different.
        samples = [99, *range(98, 0, -1), 99]
        services = [9, *range(98, 0, -1), 70]
        base = dict(succeeded=100, samples_truncated=False, latency_samples_ms=samples)

        def diagnose(**change):
            row = dict(suite="load", ok=False, qualification_checks={"request_samples": False},
                       requests={"persistent.logs": base | change})
            raw.write_text(json.dumps(row))
            return summary("load", raw)

        total = "failed_checks=request_samples ws_logs_success_p99_ms=99.000"
        self.assertEqual(diagnose(service_samples_ms=services),
                         total + " ws_logs_p99_before_dispatch_ms=90.000 ws_logs_p99_after_dispatch_ms=9.000")
        self.assertEqual(diagnose(), total)
        for invalid in (None, "private", services[1:], services + [1],
                        *(services[:98] + [bad, 70] for bad in (True, "private", {}, 0, -1, 2, 10**90))):
            self.assertEqual(diagnose(service_samples_ms=invalid), total)
        self.assertEqual(diagnose(samples_truncated=True, service_samples_ms=services),
                         "failed_checks=request_samples")

    def test_reviewed_full_failure_counts_without_identifiers(self):
        private = "do-not-publish"
        raw = self.root / "report.json"
        failure = dict(shard="product:" + private, reason="catalog_execution_failed")
        orphan = dict(shard="rust:" + private, reason="orphaned_descendant")
        row = dict(shard="product:" + private, expected=2, cases={private: "failed", "ok": "passed"})
        report = dict(suite="full", complete=True, ok=False, failed=2, first_failure=failure,
                      errors=[failure, orphan, orphan], shards=[row, dict(row, shard=private)])
        raw.write_text(json.dumps(report))
        self.assertEqual(summary("full", raw), "failed=2 family=product error_code=catalog_execution_failed "
                         "orphan_family=rust failed_product=1 process_errors=orphaned_descendant")
        for change in (dict(complete=False), dict(ok=True), dict(failed=3),
                       dict(shards=[dict(row, expected=True)]), dict(shards=[None]),
                       dict(shards=[dict(row, cases={private: "failed", "ok": None})])):
            raw.write_text(json.dumps(report | change))
            self.assertNotIn("failed_product", summary("full", raw))
            self.assertNotIn(private, summary("full", raw))

    def test_full_groups_count_failed_cases_and_orphan_shards_separately(self):
        private = "private-name"
        raw = self.root / "report.json"

        def shard(prefix, *states):
            return dict(shard=prefix + private, expected=len(states),
                        cases={private + str(i): state for i, state in enumerate(states)})

        passed = shard("rust:paseo-providers:test:", "passed")
        partial = shard("python:scripts/qualification/gate/", "failed", "passed", "failed")
        another = shard("python:scripts/qualification/gate/another-", "failed")
        unknown = shard("scenario:", "failed")
        orphan = dict(shard=passed["shard"], reason="orphaned_descendant")
        report = dict(suite="full", complete=True, ok=False, failed=4,
                      errors=[orphan, orphan, dict(orphan, shard=partial["shard"]), dict(orphan, shard=private)],
                      shards=[passed, partial, another, unknown])
        raw.write_text(json.dumps(report))
        self.assertEqual(summary("full", raw), "failed=4 orphan_family=python orphan_family=rust "
                         "failed_python=3 failed_scenario=1 failed_cases=python_gate:3,scenario_other:1 "
                         "orphan_shards=python_gate:1,rust_providers:1 process_errors=orphaned_descendant")
        raw.write_text(json.dumps(dict(report, failed=0, shards=[passed], errors=[orphan])))
        self.assertIn("orphan_shards=rust_providers:1", summary("full", raw))
        for change in (dict(shards=report["shards"] + [passed]), dict(failed=True), dict(failed=3),
                       dict(complete=False), dict(ok=True), dict(shards=[dict(passed, expected=True)], failed=0)):
            raw.write_text(json.dumps(report | change))
            result = summary("full", raw)
            self.assertNotIn("failed_cases=", result)
            self.assertNotIn("orphan_shards=", result)
            self.assertNotIn(private, result)

    def test_task_clock_setup_is_hosted_only_and_restores_after_errors(self):
        script = load()["jobs"]["qualify"]["steps"][-2]["run"]
        fragment = script[script.index("initial_paranoid="):script.index("python3 -B scripts/qualification/gate/verify.py preflight")]
        for suite, runner, available, after, expected, changed in (
            ("smoke", "github-hosted", 1, 1, 37, False),
            ("full", "github-hosted", 0, 1, 37, False),
            ("load", "self-hosted", 1, 0, 1, False),
            ("load", "github-hosted", 1, 0, 37, True),
            ("full", "github-hosted", 1, 1, 1, True),
        ):
            with self.subTest(suite=suite, runner=runner, available=available, after=after):
                probe = self.root / "clock-state"
                probe.write_text("4")
                work = self.root / "scratch"
                work.mkdir()
                shell = r"""set -euo pipefail
tmp=$1
state=$2
python3() { if [[ $(<"$state") == 4 ]]; then return "__FIRST__"; else return "__SECOND__"; fi; }
sudo() {
  [[ "$*" == "-n /usr/sbin/sysctl -q -w kernel.perf_event_paranoid="* ]] || exit 91
  value=${5#*=}
  echo "clock=$value"
  echo "$value" > "$state"
}
""".replace("__FIRST__", str(available)).replace("__SECOND__", str(after))
                shell += fragment.replace(SUITE, suite).replace("/proc/sys/kernel/perf_event_paranoid", '"$state"')
                result = subprocess.run(["bash", "-c", shell + "\nexit 37\n", "test", work, probe],
                                        env={"RUNNER_ENVIRONMENT": runner, "GITHUB_JOB": "qualify", "PATH": "/usr/bin:/bin"},
                                        capture_output=True, text=True, timeout=5)
                self.assertEqual(result.returncode, expected, result.stderr)
                self.assertEqual(probe.read_text().strip(), "4")
                self.assertEqual([s for s in result.stdout.splitlines() if s.startswith("clock=")],
                                 ["clock=1", "clock=4"] if changed else [])
                self.assertFalse(work.exists())

    def test_load_resource_diagnostics_allowlist_and_complete_intervals(self):
        raw = self.root / "report.json"
        private = "private fixture payload"
        samples = [[i, 25 + i // 60] for i in range(0, 306, 5)]
        report = dict(suite="load", ok=False, qualification_checks={"resource_samples": False},
                      acceptance={"checks": {"tree_clock_complete": False, private: False}},
                      resources={"daemon_tree_clock": {"issues": [private, "tree_clock_unavailable"]},
                                 "cli_children": {"issues": ["kernel_usage_mismatch", private]}},
                      observation={"rss_since_stream_epoch": samples})
        base = ("failed_checks=resource_samples failed_process_check=tree_clock_complete "
                "daemon_tree_clock=tree_clock_unavailable cli_children=kernel_usage_mismatch")
        raw.write_text(json.dumps(report))
        self.assertEqual(summary("load", raw), base + " rss_medians_kib=27648,28672,29696")
        for bad in (samples[1:], samples[:-1], samples[:20] + samples[22:],
                    samples[:-1] + [[305, True]], samples[:-1] + [[305, private]], [[0, 1]] * 10001):
            raw.write_text(json.dumps(report | {"observation": {"rss_since_stream_epoch": bad}}))
            self.assertEqual(summary("load", raw), base)
        raw.write_text(json.dumps(report | {"ok": True}))
        self.assertNotIn("failed_process_check", summary("load", raw))

    def test_discovery_errors_before_and_after_the_full_report(self):
        class SmokeError(Exception):
            pass

        runtime = SimpleNamespace(SmokeError=SmokeError)
        raw = self.root / "report.json"
        message = "full: independent discovery failed"
        for code in ("unreviewed_or_missing_path", "unreviewed_declarations", "cargo_test_failed",
                     "rust_ignore_mismatch", "missing_native_registration", "cli_crash_fixture_drift", "restart_projection_mismatch",
                     "process_deadline", "orphaned_descendant", "descendant_cleanup_timeout", "verifier_fd_leak",
                     "subreaper_restore", "subreaper_unavailable", "unexpected_existing_child"):
            with self.subTest(code=code):
                # The projection assertion runs after discovery has finished.
                suffix = "" if code == "restart_projection_mismatch" else f" (error_code={code})"
                self.assertEqual(discovery_failure(SmokeError(code), runtime), message + suffix)
                for bad in (ValueError(code), SmokeError(code, "private"), SmokeError(code + "\nprivate"),
                            SmokeError([code]), SmokeError()):
                    self.assertEqual(discovery_failure(bad, runtime), message)
                self.assertEqual(discovery_failure(SmokeError(code), None), message)
                for reason in (code, code + " private"):
                    raw.write_text(json.dumps(dict(suite="full", failed=1, first_failure={"reason": reason})))
                    self.assertEqual(summary("full", raw), "failed=1" + (f" error_code={code}" if reason == code else ""))

    def test_full_retains_process_failures_even_when_all_case_events_passed(self):
        raw = self.root / "report.json"
        counts = "total=1 passed=1 failed=0 skipped=0"
        report = dict(suite="full", total=1, passed=1, failed=0, skipped=0, ok=False)
        orphan = dict(reason="orphaned_descendant", case_id="private", shard="private")
        errors = [orphan, orphan, {"reason": "process_deadline"}, {"reason": "process_exit"},
                  {"reason": "process_deadline\nprivate"}, {"reason": []}, None, "private"]
        for first, extra in ((orphan, "error_code=orphaned_descendant process_errors=process_deadline"),
                             (dict(reason="process_exit"),
                              "error_code=process_exit process_errors=orphaned_descendant,process_deadline")):
            raw.write_text(json.dumps(dict(report, first_failure=first, errors=errors)))
            self.assertEqual(summary("full", raw), counts + " " + extra)
        for invalid in ([], None, "process_deadline", orphan, [dict(reason="orphaned_descendant private")]):
            raw.write_text(json.dumps(dict(report, first_failure=orphan, errors=invalid)))
            self.assertEqual(summary("full", raw), counts + " error_code=orphaned_descendant")

    def test_only_literal_error_codes_for_the_failed_suite_are_shown(self):
        raw = self.root / "report.json"
        for suite, code in (("full", "missing_audit"), ("full", "unexpected_audit"), ("full", "invalid_audit"),
                            ("smoke", "pid_file_left"), ("smoke", "archive_audit_failed"),
                            ("load", "package_failed"), ("load", "unreaped_descendants")):
            for value in (code, code + "\nprivate", code + "_private", code.upper(), [code], {code: True}, None):
                with self.subTest(suite=suite, code=code, value=value):
                    detail = (dict(first_failure=dict(reason=value, shard="private")) if suite == "full"
                              else dict(error=value))
                    raw.write_text(json.dumps(dict(suite=suite, failed=1, **detail)))
                    expected = f"failed=1 error_code={code}" if value == code else "failed=1"
                    self.assertEqual(summary(suite, raw), expected)
            for other in {"full", "smoke", "load"} - {suite}:
                raw.write_text(json.dumps(dict(suite=other, failed=1, error=code)))
                self.assertEqual(summary(other, raw), "failed=1")

    def test_yaml_failure_must_propagate_and_keep_output_private(self):
        for before, after in (('exit "$status"', 'exit 0'), ('exit "$status"', ''), ('-u GITHUB_OUTPUT', ''),
                              ('GITHUB_OUTPUT="$receipt"', ''), ('cmp -s "$receipt"', 'true'),
                              ('GATE_PREFLIGHT_SHA256="$preflight_sha256"', ''), ('sha256sum <', 'cat <'),
                              ('-u PASEO_QUALIFICATION_NODE_MODULES', ''), ('>/dev/null 2>&1', ''), ('status=$?', 'status=0')):
            doc = load()
            step = doc["jobs"]["qualify"]["steps"][-2]
            step["run"] = step["run"].replace(before, after)
            with self.subTest(before=before, after=after), self.assertRaisesRegex(GateError, "invalid step"):
                verify_layout(doc)
