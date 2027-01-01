"""Exercise the r110 driver against the official FIFO wrapper, using fake Cargo."""
import ctypes
import fcntl
import json
import os
from pathlib import Path
import select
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

    def adopt_driver(self):
        # The caller is deliberately terminated while the driver is queued.
        # Own only this fixture's two known grandchildren and check both exits.
        libc = ctypes.CDLL(None)
        original = ctypes.c_int()
        self.assertEqual(libc.prctl(37, ctypes.byref(original), 0, 0, 0), 0)
        self.assertEqual(libc.prctl(36, 1, 0, 0, 0), 0)
        self.addCleanup(lambda: self.assertEqual(libc.prctl(36, original.value, 0, 0, 0), 0))

    def queue_children(self, caller, pidfile):
        children = Path(f"/proc/{caller}/task/{caller}/children")
        driver = int(pidfile.read_text())
        self.assertGreater(driver, 1)
        self.assertEqual(os.getsid(driver), driver)
        self.assertEqual(os.getpgid(driver), driver)
        waiters = set(map(int, children.read_text().split()))
        self.assertIn(driver, waiters)
        waiters.remove(driver)
        self.assertEqual(len(waiters), 1)
        waiter, = waiters
        self.assertEqual(os.getpgid(waiter), caller)
        self.assertEqual(Path(f"/proc/{waiter}/cmdline").read_bytes().split(b"\0"), [b"flock", b"9", b""])
        waiter_fd = os.pidfd_open(waiter)
        self.addCleanup(os.close, waiter_fd)
        return driver, waiter_fd

    def reap_waiter(self, fd):
        # Bash may have reaped its foreground flock before dying. The pidfd
        # identifies the original waiter even after the PID has been reused.
        poller = select.poll()
        poller.register(fd, select.POLLIN)
        self.assertTrue(poller.poll(3000), "flock did not exit with its caller")
        try:
            status = os.waitid(os.P_PIDFD, fd, os.WEXITED | os.WNOHANG)
        except ChildProcessError:
            self.assertEqual(poller.poll(0)[0][1] & select.POLLHUP, select.POLLHUP)
        else:
            self.assertIsNotNone(status)
            self.assertEqual((status.si_code, status.si_status), (os.CLD_KILLED, signal.SIGTERM))

    def check_child_exit(self, pid, expected):
        # waitid with WNOWAIT keeps PID ownership until waitpid consumes it.
        self.until(lambda: os.waitid(os.P_PID, pid, os.WEXITED | os.WNOHANG | os.WNOWAIT))
        done, status = os.waitpid(pid, 0)
        self.assertEqual((done, os.waitstatus_to_exitcode(status)), (pid, expected))

    def exercise(self, cargo_rc):
        self.adopt_driver()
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
            caller = driver = waiter_fd = None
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
                    driver, waiter_fd = self.queue_children(caller.pid, art / "acceptance-r110-driver.pid")
                    os.killpg(caller.pid, signal.SIGTERM)
                    self.assertEqual(caller.wait(timeout=3), -signal.SIGTERM)
                    self.reap_waiter(waiter_fd)
                    waiter_fd = None
                    subprocess.run(["bash", str(script), "--start"], env=env, check=True,
                                   stdout=subprocess.DEVNULL)
                    self.assertEqual(len(list(queue.glob("waiters/*.json"))), 1)
                expected = "clippy" if cargo_rc == 0 else "tests"
                self.until(lambda: (art / f"acceptance-r110-{expected}.exit").exists())
                self.check_child_exit(driver, cargo_rc)
                driver = None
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
                if waiter_fd is not None:
                    self.reap_waiter(waiter_fd)
                if driver is not None:
                    # Never signal a PID read from a stale or unverified file.
                    try:
                        if not os.waitpid(driver, os.WNOHANG)[0]:
                            os.killpg(driver, signal.SIGTERM)
                            self.until(lambda: os.waitpid(driver, os.WNOHANG)[0])
                    except (ChildProcessError, ProcessLookupError):
                        pass

    def until(self, predicate):
        deadline = time.monotonic() + 5
        while not predicate():
            if time.monotonic() >= deadline:
                self.fail("driver did not reach expected queue/result state")
            time.sleep(.02)


if __name__ == "__main__":
    unittest.main()
