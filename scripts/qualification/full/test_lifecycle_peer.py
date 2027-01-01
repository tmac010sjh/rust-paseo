"""The SDK crash driver must reap exactly the guardian it observed."""
import os
from pathlib import Path
import signal
import subprocess
import sys
import unittest

if __package__:
    from .lifecycle_peer import reap_guardian
else:
    from lifecycle_peer import reap_guardian


class GuardianTests(unittest.TestCase):
    def exercise(self, action, expected):
        with subprocess.Popen([sys.executable, '-IS', '-c', action], start_new_session=True) as child:
            ticks = Path(f'/proc/{child.pid}/stat').read_bytes().rsplit(b') ', 1)[1].split()[19]
            receipt = str(child.pid).encode() + b' ' + ticks
            self.assertFalse(reap_guardian(receipt + b'0'))
            self.assertEqual(reap_guardian(receipt), expected)
            with self.assertRaises(ChildProcessError):
                os.waitpid(child.pid, os.WNOHANG)

    def test_normal_and_terminated_peer(self):
        for status in (0, 128 + signal.SIGTERM):
            self.exercise(f'raise SystemExit({status})', True)

    def test_unexpected_status_or_signal(self):
        self.exercise('raise SystemExit(7)', False)
        self.exercise('import os, signal; os.kill(os.getpid(), signal.SIGTERM)', False)

    def test_invalid_receipt_never_waits(self):
        for invalid in (b'', b'-1 10', b'0 10', b'1 10', b'4294967295 1', b'2 4\n3 5'):
            self.assertFalse(reap_guardian(invalid))
