"""Exercise the Linux descendant guard in dedicated processes, not the test runner."""
import json
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


PROBE = """
import json, os, sys, tempfile
from pathlib import Path
import run, observe

with tempfile.TemporaryDirectory(prefix='rp13e-guard-') as tmp:
    root = Path(tmp)
    command = [sys.executable, '-B', '-c', sys.argv[1]]
    code, observed = observe.run_observed(command, root / 'not-a-daemon', Path.cwd())
    print(json.dumps([code, observed['no_orphans'], observed['orphan_counts'],
                      observed['owned_exe_verified'], observe.children(os.getpid())]))
"""

# WNOWAIT makes the zombie deterministic without relying on a sleep or a
# Popen destructor, which may reap the child before the driver exits.
EXITED_CHILD = """
import os
pid = os.fork()
if not pid:
    os._exit(0)
os.waitid(os.P_PID, pid, os.WEXITED | os.WNOWAIT)
"""
LIVE_CHILD = 'import subprocess; subprocess.Popen(["sleep", "20"], start_new_session=True)'


def interrupt_fixture(mode):
    """Run inside PROBE's isolated child; the probe is an independent reaper."""
    import os
    import signal
    import threading
    import time
    import verify

    root = Path(os.environ["HOME"])
    ready = threading.Event()

    def watch():
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if any((root / "tmp").glob("rust-paseo-bench-*/paseo/fixture-endpoint.json")):
                ready.set()
                if mode == "signal":
                    os.kill(os.getpid(), signal.SIGTERM)
                return
            time.sleep(.01)

    try:
        with verify.verification_guard():
            threading.Thread(target=watch, daemon=True).start()
            if mode == "signal":
                verify.fixture_controls(root)
            else:
                command = [sys.executable, "-B", str(verify.ROOT / "scripts/bench_high_concurrency.py"),
                           "--quick", "--duration", "30"]
                verify.run_child(command, verify.isolated_env(root), timeout=2)
    except (KeyboardInterrupt, subprocess.TimeoutExpired) as exc:
        if (ready.is_set() and isinstance(exc, KeyboardInterrupt) == (mode == "signal")
                and not list((root / "tmp").glob("rust-paseo-bench-*"))):
            return
    raise AssertionError("fixture was not interrupted and cleaned as expected")


class DescendantTests(unittest.TestCase):
    def test_candidate_disappearing_during_cmdline_read(self):
        from unittest.mock import patch
        import run
        import observe

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            probe = root / "paseo-rust-probe-test"
            probe.mkdir()
            (probe / ".bench-owned").touch()
            binary = Path(sys.executable)
            argv = b"\0".join([os.fsencode(binary), b"--home", os.fsencode(probe / "paseo"),
                               b"daemon", b"start", b"--foreground", b"--listen", b"127.0.0.1:0", b"--json", b""])
            with patch.object(observe, "children", return_value=[123, os.getpid()]):
                for error in (FileNotFoundError, ProcessLookupError):
                    with self.subTest(error=error), patch.object(Path, "read_bytes", side_effect=[error(), argv]):
                        self.assertEqual(observe.find_daemon(1, binary, root), (os.getpid(), probe))
                with patch.object(Path, "read_bytes", side_effect=ProcessLookupError):
                    self.assertIsNone(observe.find_daemon(1, binary, root))
                with patch.object(Path, "read_bytes", side_effect=PermissionError):
                    with self.assertRaises(PermissionError):
                        observe.find_daemon(1, binary, root)
                with patch.object(Path, "read_bytes", return_value=argv):
                    with self.assertRaisesRegex(ValueError, "invalid_owned_daemon"):
                        observe.find_daemon(1, binary, root / "foreign")

    def test_live_executable_requires_the_running_inode_and_matching_digest(self):
        import run
        from observe import live_executable
        from verify import metrics

        with tempfile.TemporaryDirectory() as temp:
            binary = shutil.copy(Path("/bin/sleep"), Path(temp) / "child")
            other = shutil.copy(binary, Path(temp) / "same-bytes")
            expected = hashlib.sha256(binary.read_bytes()).hexdigest()
            with subprocess.Popen([binary, "15"], env={"HOME": temp}, cwd=temp) as child:
                try:
                    identity, digest = live_executable(child.pid, binary)
                    self.assertTrue(os.path.samestat(identity, binary.stat()))
                    self.assertEqual(digest, expected)
                    with self.assertRaisesRegex(ValueError, "invalid_owned_daemon"):
                        live_executable(child.pid, other)
                finally:
                    child.terminate()
        row = {"package_binary_sha256": expected, "bytes_unchanged": True,
               "observation": {"owned_exe_verified": True, "live_binary_sha256": digest}}
        self.assertTrue(run.evidence_checks(row, 0)["owned_exe"])
        self.assertEqual(metrics(row)["live_binary_sha256"], expected)
        for invalid in (None, 1, "private-text", digest[:-1], "a" * 64):
            row["observation"]["live_binary_sha256"] = invalid
            self.assertFalse(run.evidence_checks(row, 0)["owned_exe"])
        row["observation"]["live_binary_sha256"] = "private-text"
        self.assertIsNone(metrics(row)["live_binary_sha256"])

    def check_probe(self, script, *, exited=0, running=0):
        output = subprocess.check_output([sys.executable, "-B", "-c", PROBE, script],
                                         cwd=Path(__file__).resolve().parent, timeout=15)
        code, clean, counts, owned, remaining = json.loads(output)
        self.assertEqual(code, 0)
        self.assertIs(clean, exited == running == 0)
        self.assertEqual(counts, {"exited": exited, "running": running})
        self.assertIs(owned, False)
        self.assertEqual(remaining, [])

    def test_verify_stops_the_live_fixture_on_signal_and_timeout(self):
        for mode in ("signal", "timeout"):
            with self.subTest(mode=mode):
                script = f"from test_observe import interrupt_fixture; interrupt_fixture({mode!r})"
                self.check_probe(script)

    def test_verify_guard_rejects_a_successful_driver_that_left_a_child(self):
        script = f"""
import os, sys, verify
try:
    with verify.verification_guard():
        code, _ = verify.run_child([sys.executable, '-B', '-c', {(EXITED_CHILD + LIVE_CHILD)!r}],
                                   os.environ, timeout=3)
except verify.DescendantError as error:
    if (str(error) == 'verification_orphans' and code == 0
            and error.counts == {{'exited': 1, 'running': 1}}):
        sys.exit(0)
raise AssertionError('driver leak not detected')
"""
        self.check_probe(script)

    def test_no_child_process_is_not_daemon_evidence(self):
        self.check_probe("pass")

    def test_orphan_in_another_process_group_fails_and_is_reaped(self):
        self.check_probe(LIVE_CHILD, running=1)

    def test_exited_unwaited_child_alone_fails_and_is_reaped(self):
        self.check_probe(EXITED_CHILD, exited=1)

    def test_term_ignoring_child_is_killed_and_counted_only_once(self):
        # SIG_IGN survives exec, including before sleep finishes starting up.
        self.check_probe("import signal; signal.signal(signal.SIGTERM, signal.SIG_IGN)\n" + LIVE_CHILD,
                         running=1)

    def test_child_adopted_during_cleanup_is_counted_once(self):
        # The live child holds a zombie until the observer terminates it.
        script = """
import os, time
reader, writer = os.pipe()
if os.fork():
    os.close(writer)
    assert os.read(reader, 1) == b'1'
    os._exit(0)
os.close(reader)
os.setsid()
""" + EXITED_CHILD + """
os.write(writer, b'1')
time.sleep(20)
"""
        self.check_probe(script, running=1, exited=1)


if __name__ == "__main__":
    unittest.main()
