"""Safety and report regression tests for the isolated chaos harness."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from chaos import harness  # noqa: E402
from soak_audit import verify  # noqa: E402


class IsolationTests(unittest.TestCase):
    @unittest.skipUnless(Path("/proc/self/task").is_dir(), "Linux procfs required")
    def test_child_process_count_tracks_simultaneous_leader_and_worker_children(self):
        def spawn():
            child = subprocess.Popen([sys.executable, "-I", "-B", "-c",
                                      "import sys; sys.stdin.buffer.read(1)"], stdin=subprocess.PIPE)
            return threading.get_native_id(), child

        pid = os.getpid()
        before = harness.child_process_count(pid)
        self.assertIsNotNone(before)
        with ThreadPoolExecutor(max_workers=1) as worker:
            for start in (spawn, lambda: worker.submit(spawn).result(timeout=5)):
                tid, child = start()
                try:
                    owned = Path(f"/proc/self/task/{tid}/children").read_text().split()
                    self.assertIn(str(child.pid), owned)
                    self.assertEqual(harness.child_process_count(pid), before + 1)
                finally:
                    child.stdin.close()
                    try:
                        child.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait()
                        raise
                self.assertEqual(child.returncode, 0)
                self.assertEqual(harness.child_process_count(pid), before)
                self.assertIsNone(harness.child_process_count(child.pid))

    def test_incomplete_campaign_is_not_eligible(self):
        class Runner:
            seed = verify.SEED

            def run_once(self):
                return verify.row()

        with tempfile.TemporaryDirectory() as directory:
            files = verify.Files(Path(directory))
            snapshots = []
            runner = Runner()
            final = harness.run_campaign(runner, 2, 0, lambda doc: snapshots.append(files.write(doc)))
            prefix, last = snapshots
            first = json.loads(prefix.read_text())
            self.assertEqual((first["iterations"], first["iterations_requested"]), (1, 2))
            self.assertTrue(first["passed"])
            self.assertFalse(first["complete"])
            self.assertFalse(first["acceptance_eligible"])
            self.assertEqual(files.run(prefix, ok=False)["runs"][0]["missing_rounds"], 1)
            files.run(files.write(dict(first, complete=True, acceptance_eligible=True)), ok=False)
            files.run(files.write(dict(first, iterations_requested=True)), ok=False)
            self.assertTrue(final["complete"] and final["acceptance_eligible"])
            files.run(last, prefix, expected=2)
            files.run(prefix, last)
            files.run(prefix, files.write(dict(final, iterations_requested=1)), ok=False)
            early = harness._campaign_report(runner, 1, 1, [verify.row()], elapsed_seconds=3599)
            self.assertFalse(early["acceptance_eligible"])
            partial = files.write(early)
            files.run(partial, ok=False)
            files.run(partial, files.write(harness._campaign_report(
                runner, 1, 1, [verify.row()], elapsed_seconds=3600)))

    def test_port_allocator_never_selects_production_port(self):
        ports = {harness.reserve_loopback_port() for _ in range(12)}
        self.assertTrue(all(1 <= port <= 65535 and port != 6767 for port in ports))

    def test_port_allocator_retries_if_kernel_returns_production_port(self):
        ports = iter((6767, 43001))

        class FakeSocket:
            def __init__(self, *_args):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def bind(self, _address):
                self.port = next(ports)

            def getsockname(self):
                return "127.0.0.1", self.port

        with patch.object(harness.socket, "socket", side_effect=FakeSocket):
            self.assertEqual(harness.reserve_loopback_port(), 43001)

    def test_home_guard_rejects_production_path_before_cli_execution(self):
        runner = harness.IsolatedRun(Path(sys.executable), 41)
        with self.assertRaisesRegex(harness.ChaosError, "production Paseo home"):
            runner.command(harness.PRODUCTION_HOME, ["--version"])
        self.assertEqual(runner.commands, 0)

    def test_owned_pid_requires_exact_endpoint_and_process_identity(self):
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(10)"])
        try:
            identity = harness._proc_identity(child.pid)
            self.assertIsNotNone(identity)
            with tempfile.TemporaryDirectory(prefix="chaos-pid-test-") as directory:
                home = Path(directory)
                record = {"pid": child.pid, "uid": os.getuid(), "listen": "127.0.0.1:43127",
                          "processStartTicks": identity[1],
                          "bootId": Path("/proc/sys/kernel/random/boot_id").read_text().strip()}
                (home / "paseo.pid").write_text(json.dumps(record))
                self.assertEqual(harness.read_owned_daemon(home, 43127)["pid"], child.pid)
                with self.assertRaisesRegex(harness.ChaosError, "unverified identity"):
                    harness.read_owned_daemon(home, 43128)
                record["listen"] = "127.0.0.1:43127"
                record.pop("processStartTicks")
                (home / "paseo.pid").write_text(json.dumps(record))
                with self.assertRaisesRegex(harness.ChaosError, "unverified identity"):
                    harness.read_owned_daemon(home, 43127)
                record["processStartTicks"] = identity[1]
                record["listen"] = "127.0.0.1:6767"
                (home / "paseo.pid").write_text(json.dumps(record))
                with self.assertRaisesRegex(harness.ChaosError, "unverified identity"):
                    harness.read_owned_daemon(home, 6767)
        finally:
            child.terminate()
            child.wait(timeout=5)

    def test_cleanup_signals_only_the_revalidated_owned_process(self):
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(10)"])
        try:
            identity = harness._proc_identity(child.pid)
            self.assertIsNotNone(identity)
            with tempfile.TemporaryDirectory(prefix="chaos-cleanup-test-") as directory:
                home = Path(directory)
                record = {"pid": child.pid, "uid": os.getuid(), "listen": "127.0.0.1:43127",
                          "processStartTicks": identity[1],
                          "bootId": Path("/proc/sys/kernel/random/boot_id").read_text().strip()}
                (home / "paseo.pid").write_text(json.dumps(record))
                runner = harness.IsolatedRun(Path(sys.executable), 41)
                self.assertFalse(runner.cleanup_daemon(home, 43128))
                self.assertIsNotNone(harness._proc_identity(child.pid))
                self.assertTrue(runner.cleanup_daemon(home, 43127))
                child.wait(timeout=2)
                self.assertIsNone(harness._proc_identity(child.pid))
        finally:
            if child.poll() is None:
                child.terminate()
                child.wait(timeout=5)

    def test_child_process_count_tracks_worker_children(self):
        """Count children created by both the leader and a live worker thread."""
        parent_pid = os.getpid()
        baseline = harness.child_process_count(parent_pid)
        self.assertIsNotNone(baseline)
        child_code = "import sys; sys.stdin.read()"
        leader_child = subprocess.Popen(
            [sys.executable, "-c", child_code], stdin=subprocess.PIPE,
        )
        ready = threading.Event()
        release = threading.Event()
        worker_child = []
        worker_tid = []

        def spawn_from_worker():
            worker_tid.append(threading.get_native_id())
            worker_child.append(subprocess.Popen(
                [sys.executable, "-c", child_code], stdin=subprocess.PIPE,
            ))
            ready.set()
            release.wait(timeout=5)

        worker = threading.Thread(target=spawn_from_worker)
        worker.start()
        try:
            self.assertTrue(ready.wait(timeout=5))
            deadline = time.monotonic() + 2
            observed = None
            worker_children = []
            while time.monotonic() < deadline:
                observed = harness.child_process_count(parent_pid)
                if worker_tid and worker_child:
                    try:
                        worker_children = (Path(
                            f"/proc/{parent_pid}/task/{worker_tid[0]}/children"
                        ).read_text().split())
                    except OSError:
                        worker_children = []
                if (observed is not None and observed - baseline == 2
                        and str(worker_child[0].pid) in worker_children):
                    break
                time.sleep(0.01)
            self.assertEqual(observed, baseline + 2)
            self.assertIn(str(worker_child[0].pid), worker_children)
        finally:
            release.set()
            for child in (leader_child, *(worker_child or [])):
                if child.stdin is not None:
                    child.stdin.close()
                child.wait(timeout=5)
            worker.join(timeout=5)
            self.assertFalse(worker.is_alive())

    def test_campaign_schema_records_scenarios_and_never_counts_skips_as_passes(self):
        class FakeRunner:
            seed = 7
            rng = harness.random.Random(7)

            def __init__(self):
                self.calls = 0

            def run_once(self):
                self.calls += 1
                return {"scenarios": [
                    {"name": "sigkill_restart", "status": "passed"},
                    {"name": "slow_consumer_storm", "status": "skipped"},
                ]}

        runner = FakeRunner()
        checkpoints = []
        report = harness.run_campaign(
            runner, iterations=2, duration_hours=0, on_iteration=checkpoints.append)
        self.assertEqual([entry["iterations"] for entry in checkpoints], [1, 2])
        self.assertFalse(report["passed"])
        self.assertFalse(report["acceptance_eligible"])
        self.assertEqual(report["skipped_scenarios"], ["slow_consumer_storm"])
        self.assertEqual(report["iterations"], 2)
        self.assertEqual(report["scenario_counts"]["slow_consumer_storm"], 2)
        self.assertEqual(runner.calls, 2)

    def test_campaign_reports_failed_scenarios(self):
        class FailedRunner:
            seed = 9

            class Rng:
                @staticmethod
                def uniform(_low, _high):
                    return 0

            rng = Rng()

            def run_once(self):
                return {"scenarios": [{"name": "sigkill_restart", "status": "failed"}]}

        self.assertFalse(harness.run_campaign(FailedRunner(), 1, 0)["passed"])

    def test_report_is_atomic_json_and_private(self):
        with tempfile.TemporaryDirectory(prefix="chaos-report-test-") as directory:
            report_path = Path(directory) / "reports" / "sample.json"
            harness.write_report(report_path, {"passed": True, "seed": 5})
            self.assertEqual(json.loads(report_path.read_text()), {"passed": True, "seed": 5})
            self.assertEqual(report_path.stat().st_mode & 0o777, 0o600)
            self.assertEqual(list(report_path.parent.iterdir()), [report_path])

    def test_report_guard_refuses_production_home(self):
        path = harness.PRODUCTION_HOME / "chaos-report.json"
        with self.assertRaisesRegex(harness.ChaosError, "production Paseo home"):
            harness.write_report(path, {"passed": True})

    def test_campaign_rejects_non_finite_duration(self):
        class NeverRun:
            seed = 1
            rng = harness.random.Random(1)

            def run_once(self):
                self.fail("invalid duration must be rejected before running")

        for duration in (float("nan"), float("inf")):
            with self.subTest(duration=duration), self.assertRaisesRegex(
                    harness.ChaosError, "duration-hours finite"):
                harness.run_campaign(NeverRun(), iterations=1, duration_hours=duration)


if __name__ == "__main__":
    unittest.main()
