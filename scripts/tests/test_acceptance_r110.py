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
SCRIPT = ROOT / "target/perf-1-protocol-fast-path/run_acceptance_r110.sh"
ORACLE = "/home/ubuntu/ws/project/rust-paseo/scripts/cargo_queue.py"


class AcceptanceQueueTests(unittest.TestCase):
    def test_waiter_survives_caller_and_resumes_once(self):
        self.exercise(0)

    def test_cargo_failure_is_not_reported_as_pass(self):
        self.exercise(23)

    def exercise(self, cargo_rc):
        with tempfile.TemporaryDirectory(prefix="r110-oracle-") as tmp:
            root = Path(tmp)
            art = root / "target/perf-1-protocol-fast-path"
            art.mkdir(parents=True)
            script = art / SCRIPT.name
            shutil.copyfile(SCRIPT, script)
            (root / "Cargo.toml").touch()
            queue = root / "queue"
            queue.mkdir()
            fake = root / "fake-cargo"
            fake.write_text('#!/bin/sh\nprintf "%s\\n" "$*" >> "$FAKE_LOG"\nexit "$FAKE_RC"\n')
            fake.chmod(0o700)
            env = dict(os.environ, SWARM_WORKTREE=str(root), SWARM_SLOT_TARGET_DIR=str(root / "cache"),
                       RUST_PASEO_COMPILE_QUEUE_DIR=str(queue), RUST_PASEO_REAL_CARGO=str(fake),
                       RUST_PASEO_QUEUE_SCRIPT=ORACLE, FAKE_LOG=str(root / "calls"), FAKE_RC=str(cargo_rc))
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
