"""Deterministic races on disposable files. No shared binary is required here."""

from concurrent.futures import ThreadPoolExecutor
import hashlib
import os
from pathlib import Path
import signal
import stat
import tempfile
from threading import Barrier
import unittest
from unittest.mock import patch

if __package__:
    from . import pin
else:
    import pin


# Same length, with differences on both sides of the first copy boundary.
A = b"A" * (2 * pin.BLOCK_SIZE + 19)
B = b"B" * len(A)


class PinTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="paseo-pin-test-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.pins = self.root / "pins"
        self.pins.mkdir()
        self.source = self.root / "cli"
        self.source.write_bytes(A)
        self.source.chmod(0o700)

    def tearDown(self):
        # Check before removing the fixture so outer cleanup cannot mask a leak.
        self.assertEqual(list(self.pins.iterdir()), [])

    def acquire(self):
        return pin.pinned_cli(self.source, parent=self.pins)

    def replace(self):
        other = self.root / "next"
        other.write_bytes(B)
        other.chmod(0o700)
        os.replace(other, self.source)

    def check_copy(self, cli, expected):
        self.assertEqual(stat.S_IMODE(cli.path.parent.stat().st_mode), 0o700)
        self.assertEqual(stat.S_IMODE(cli.path.stat().st_mode), 0o500)
        self.assertFalse(cli.path.samefile(self.source))
        self.assertEqual(cli.size, len(expected))
        self.assertEqual(cli.sha256, hashlib.sha256(expected).hexdigest())
        self.assertEqual(cli.path.read_bytes(), expected)

    def test_consumer_failure_does_not_change_source_or_leave_pin(self):
        before = self.source.stat()
        with self.assertRaisesRegex(RuntimeError, "consumer failed"):
            with self.acquire() as cli:
                self.check_copy(cli, A)
                raise RuntimeError("consumer failed")
        self.assertEqual(self.source.stat().st_ctime_ns, before.st_ctime_ns)
        self.assertEqual(self.source.read_bytes(), A)

    def test_invalid_inputs(self):
        executable = self.root / "executable"
        self.source.rename(executable)
        for kind in ("non-executable", "empty", "fifo", "symlink", "missing"):
            with self.subTest(kind=kind):
                if kind == "non-executable":
                    self.source.write_bytes(A)
                    self.source.chmod(0o600)
                elif kind == "empty":
                    self.source.write_bytes(b"")
                    self.source.chmod(0o700)
                elif kind == "fifo":
                    os.mkfifo(self.source)
                elif kind == "symlink":
                    self.source.symlink_to(executable)
                with self.assertRaises((OSError, pin.PinError)):
                    with self.acquire():
                        self.fail("invalid input was accepted")
                self.source.unlink(missing_ok=True)

    def reject_mid_copy(self, interrupt, error=pin.PinError):
        # Interleave at the first completed write, not a scheduler-dependent sleep.
        # The generator, writes, reads, metadata and hashes all remain real.
        blocks = pin._blocks
        triggered = False

        def interleave(reader, size):
            nonlocal triggered
            partial = next(self.pins.glob("*/rust-paseo"), None)
            for block in blocks(reader, size):
                yield block
                if partial is not None and not triggered:
                    self.assertEqual(partial.stat().st_size, pin.BLOCK_SIZE)
                    self.assertFalse(os.access(partial, os.X_OK))
                    triggered = True
                    interrupt(partial)

        with patch.object(pin, "_blocks", interleave), self.assertRaises(error):
            with self.acquire():
                self.fail("unstable or interrupted pin was published")
        self.assertTrue(triggered)

    def test_atomic_replace_during_copy(self):
        self.reject_mid_copy(lambda _: self.replace())
        self.assertEqual(self.source.read_bytes(), B)

    def test_rewrite_behind_cursor_with_restored_mtime(self):
        def rewrite(_):
            before = self.source.stat()
            with self.source.open("r+b") as stream:
                stream.write(B[:1024])
            os.utime(self.source, ns=(before.st_atime_ns, before.st_mtime_ns))

        self.reject_mid_copy(rewrite)

    def test_rewrite_ahead_of_cursor(self):
        def rewrite(_):
            with self.source.open("r+b") as stream:
                stream.seek(-1, os.SEEK_END)
                stream.write(b"B")

        self.reject_mid_copy(rewrite)

    def test_truncated_source(self):
        self.reject_mid_copy(lambda _: os.truncate(self.source, pin.BLOCK_SIZE))

    def test_corrupt_copy_same_size(self):
        def corrupt(partial):
            with partial.open("r+b") as stream:
                stream.write(b"!")

        self.reject_mid_copy(corrupt)

    def test_sigint_during_copy(self):
        previous = signal.signal(signal.SIGINT, signal.default_int_handler)
        self.addCleanup(signal.signal, signal.SIGINT, previous)
        self.reject_mid_copy(lambda _: signal.raise_signal(signal.SIGINT), KeyboardInterrupt)

    def test_parallel_readers_across_replace(self):
        # All original pins must stay live while every reader acquires a new one.
        readers = 4
        swap = Barrier(readers, action=self.replace, timeout=10)
        ready = Barrier(readers, timeout=10)

        def read_pair():
            with self.acquire() as old:
                self.check_copy(old, A)
                swap.wait()
                with self.acquire() as new:
                    ready.wait()
                    self.check_copy(new, B)
                    self.check_copy(old, A)
                    return old.path, new.path

        with ThreadPoolExecutor(max_workers=readers) as pool:
            results = [pool.submit(read_pair) for _ in range(readers)]
            paths = {path for result in results for path in result.result()}
        self.assertEqual(len(paths), 2 * readers)


if __name__ == "__main__":
    unittest.main()
