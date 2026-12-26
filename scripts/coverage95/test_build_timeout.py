"""Exercise the local Cargo queue interface and its two deadline calculations."""

import os
import unittest

from build import build_budget, queue, queue_status, queued_build


class BuildTimeout(unittest.TestCase):
    def test_wait_does_not_consume_build_budget(self):
        for group in ('waiters', 'pending'):
            status = {group: [{'pid': 42, 'waiting_sec': 3541.59}]}
            phase, wait, left = build_budget(status, 42, 3542)
            self.assertEqual((phase, wait), ('queue', 3541.59))
            self.assertGreater(left, 0)
        active = {'active': [{'pid': 42, 'waited_sec': 3542}]}
        self.assertEqual(build_budget(active, 42, 3549), ('compile', 3542, 2393))
        self.assertEqual(build_budget(active, 42, 5942), ('compile', 3542, 0))

    def test_queue_deadline_also_applies_to_late_admission(self):
        for group, key in [('waiters', 'waiting_sec'), ('pending', 'waiting_sec'),
                           ('active', 'waited_sec')]:
            status = {group: [{'pid': 42, key: 7201}]}
            self.assertEqual(build_budget(status, 42, 7201), ('queue', 7201, -1))

    def test_unknown_or_unrelated_status_cannot_grant_time(self):
        for status in ({}, {'waiters': [{'pid': 12, 'waiting_sec': 2396}]},
                       {'active': [{'pid': 42, 'waited_sec': 5000}]},
                       {'pending': [{'pid': 42, 'waiting_sec': 'invalid'}]}):
            self.assertEqual(build_budget(status, 42, 2400), ('unknown', 0, 0))
            self.assertEqual(build_budget(status, 42, 2400, 80), ('unknown', 80, 80))

    def test_real_queued_version_and_status(self):
        wrapper = queue()
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE='1')
        version = queued_build([wrapper, '--version'], env)
        self.assertEqual(version.returncode, 0)
        self.assertTrue(version.stdout.startswith('cargo '))
        if wrapper.name == 'cargo-queued':
            status = queue_status(wrapper, env)
            for group in ('waiters', 'active', 'pending'):
                self.assertIsInstance(status[group], list)


if __name__ == '__main__':
    unittest.main()
