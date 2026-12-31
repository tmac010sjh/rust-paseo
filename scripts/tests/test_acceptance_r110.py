"""Exercise the r110 driver against the official FIFO wrapper, using fake Cargo."""
import fcntl
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts/run_acceptance_r110.sh"
ORACLE = ROOT / "scripts/qualification/support/cargo_queue.py"


class AcceptanceQueueTests(unittest.TestCase):
    def test_waiter_survives_caller_and_resumes_once(self):
        self.exercise(0)

    def test_cargo_failure_is_not_reported_as_pass(self):
        self.exercise(23)

    def test_missing_or_malformed_stage_is_not_success(self):
        with tempfile.TemporaryDirectory(prefix="r110-status-") as tmp:
            root = Path(tmp)
            (root / "Cargo.toml").touch()
            (root / "scripts").mkdir()
            script = shutil.copyfile(SCRIPT, root / "scripts" / SCRIPT.name)
            art = root / "target/perf-1-protocol-fast-path"
            art.mkdir(parents=True)
            for stage, value, expected in [("tests", "0", 125), ("clippy", "256", 125),
                                           ("clippy", "bad", 125), ("clippy", "21", 21),
                                           ("clippy", "0", 0)]:
                (art / f"acceptance-r110-{stage}.exit").write_text(value + "\n")
                self.assertEqual(subprocess.call(["bash", script, "--status"]), expected)
            self.assertEqual(subprocess.call(["bash", script, "--dev", "--status"]), 125)

    def exercise(self, cargo_rc):
        # The PATH shim queues only inside the managed repository. Use a private
        # queue and a temporary Cargo project here, not a passthrough in /tmp.
        (ROOT / "target").mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="r110-oracle-", dir=ROOT / "target") as tmp:
            root = Path(tmp)
            art = root / "target/perf-1-protocol-fast-path"
            art.mkdir(parents=True)
            (root / "scripts").mkdir()
            script = shutil.copyfile(SCRIPT, root / "scripts" / SCRIPT.name)
            (root / "Cargo.toml").touch()
            queue = root / "queue"
            queue.mkdir()
            fake = root / "fake-cargo"
            fake.write_text('#!/bin/sh\nprintf "%s\\n" "$*" >> "$FAKE_LOG"\nexit "$FAKE_RC"\n')
            fake.chmod(0o700)
            env = dict(os.environ, SWARM_WORKTREE=str(root), SWARM_SLOT_TARGET_DIR=str(root / "cache"),
                       RUST_PASEO_COMPILE_QUEUE_DIR=str(queue), RUST_PASEO_REAL_CARGO=str(fake),
                       CARGO_TARGET_DIR=str(root / "cache"), RUST_PASEO_COMPILE_SLOTS="1",
                       RUST_PASEO_OFFLOAD="0", RUST_PASEO_SPLIT_TEST="0",
                       FAKE_LOG=str(root / "calls"), FAKE_RC=str(cargo_rc))
            shim = root / "cargo"
            shim.write_text('#!/bin/sh\nexec python3 -B "$TEST_QUEUE" "$@"\n')
            shim.chmod(0o700)
            env.update(PATH=str(root) + os.pathsep + env["PATH"], TEST_QUEUE=str(ORACLE))
            env.pop("RUST_PASEO_QUEUE_ACTIVE", None)
            env.pop("RUST_PASEO_QUEUE_BYPASS", None)
            caller = None
            try:
                with (queue / "slot-0.lock").open("w") as lock:
                    fcntl.flock(lock, fcntl.LOCK_EX)
                    caller = subprocess.Popen(["bash", str(script)], env=env, stdout=subprocess.DEVNULL,
                                              stderr=subprocess.DEVNULL, start_new_session=True)
                    self.until(lambda: bool(list(queue.glob("waiters/*.json"))))
                    state = json.loads(subprocess.check_output(["python3", ORACLE, "--status", "--json"], env=env))
                    self.assertEqual((state["active_count"], state["waiting_count"]), (0, 1))
                    self.assertFalse((root / "calls").exists())
                    self.assertEqual(subprocess.call(["bash", str(script), "--status"], env=env,
                                                     stdout=subprocess.DEVNULL), 75)
                    self.assertEqual(subprocess.call(["bash", str(script), "--dev", "--start"],
                                                     env=env), 75)
                    os.killpg(caller.pid, signal.SIGTERM)
                    caller.wait(timeout=3)
                    subprocess.run(["bash", str(script), "--start"], env=env, check=True,
                                   stdout=subprocess.DEVNULL)
                    self.assertEqual(len(list(queue.glob("waiters/*.json"))), 1)
                expected = "clippy" if cargo_rc == 0 else "tests"
                self.until(lambda: (art / f"acceptance-r110-{expected}.exit").exists())
                self.assertEqual(subprocess.call(["bash", str(script), "--status"], env=env,
                                                 stdout=subprocess.DEVNULL), cargo_rc)
                calls = (root / "calls").read_text().splitlines()
                self.assertEqual(len(calls), 2 if cargo_rc == 0 else 1)
                self.assertTrue(all("-j 2" in call for call in calls))
                self.assertTrue(calls[0].startswith("test --release --locked "))
                if not cargo_rc:
                    self.assertIn("--all-targets -- -D warnings", calls[-1])
                self.assertEqual((art / "acceptance-r110-tests.exit").read_text().strip(), str(cargo_rc))
                if cargo_rc:
                    self.assertFalse((art / "acceptance-r110-clippy.exit").exists())
            finally:
                if caller and caller.poll() is None:
                    os.killpg(caller.pid, signal.SIGTERM)
                    caller.wait(timeout=3)
                pidfile = art / "acceptance-r110-driver.pid"
                if pidfile.exists():
                    try:
                        os.killpg(int(pidfile.read_text()), signal.SIGTERM)
                    except ProcessLookupError:
                        pass

    def until(self, predicate):
        deadline = time.monotonic() + 5
        while not predicate():
            if time.monotonic() >= deadline:
                self.fail("driver did not reach expected queue/result state")
            time.sleep(.02)


if __name__ == "__main__":
    unittest.main()
