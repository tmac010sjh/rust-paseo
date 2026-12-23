"""Negative control: a real stopped writer must not pass as a slow consumer."""
import os
import random
import signal
import time
import unittest

from verify import run_case


class StalledWriter(unittest.TestCase):
    def test_deadline_and_cleanup(self):
        def suspend(pipe):
            # Stop only this session's child. Wait for the kernel to confirm
            # before freeing the first slot; do not race the blocked write.
            pid = pipe.child.pid
            os.kill(pid, signal.SIGSTOP)
            while not os.waitid(os.P_PID, pid, os.WSTOPPED | os.WNOHANG):
                pipe.remaining()
                time.sleep(0.001)

        trials = []
        with self.assertRaisesRegex(TimeoutError, 'drain_after_resume'):
            run_case('full_short', trials, random.Random(8108), False, suspend)
        result, = trials
        self.assertEqual(result['drain_bytes'], result['capacity_bytes'])
        self.assertEqual(result['unread_at_timeout'], 0)
        self.assertEqual(result['drain_status'], 'stalled_after_resume')
        self.assertNotIn('settled', result)
        self.assertTrue(result['reaped'])


if __name__ == '__main__':
    unittest.main()
