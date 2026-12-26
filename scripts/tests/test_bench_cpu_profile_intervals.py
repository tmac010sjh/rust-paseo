"""Cross-check timestamped stack counts against the driver's delivery window."""

import copy
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bench_daemon_cpu_audit import profile_evidence
from benchlib.daemon_profile import DaemonProfile, ProfileIntervals, aggregate
from benchlib.load import MeasuredStreams
from benchlib.model import BenchConfig


class IntervalTests(unittest.TestCase):
    def setUp(self):
        self.intervals = ProfileIntervals(101.25, 35)
        self.intervals.events[:] = [11, 3]
        self.report = '# Total Lost Samples: 0\n  6  [.] cpu  paseo-daemon'
        self.script = []
        for pid, stamp in [(10, '101.249999999'), (10, '101.250000000'),
                           (10, '131.249999999'), (20, '131.250000000'),
                           (10, '131.250000000'), (10, '136.250000000')]:
            self.script.append(f'{pid}  {stamp}:   10101010 ')
            for symbol in ('paseo_storage::timeline_index::scan_batches',
                           'paseo_storage::timeline_index::scan_into',
                           'paseo_storage::timeline_index::update_known_append',
                           '<paseo_daemon::durable_timeline::State>::append_candidate::{closure#0}',
                           '<paseo_storage::timeline_reduce::Projection as core::clone::Clone>::clone'):
                self.script.append(f'   135f {symbol} (/private/paseo-daemon)')
        self.stacks = aggregate(self.script, self.report, 10, self.intervals)

    def audit(self, stacks):
        return profile_evidence({'profile_usable': True, 'stacks': stacks}, duration=35, events=14)

    def test_half_open_intervals_exclude_children_and_preserve_outside_samples(self):
        profile = self.audit(self.stacks)
        self.assertEqual(profile['daemon_samples'], 5)
        self.assertEqual(profile['excluded_samples'], 1)
        segments = profile['intervals']
        self.assertEqual([row['events'] for row in segments['window']], [11, 3])
        rows = [segments['before'], *segments['window'], segments['after']]
        for key in ('daemon_samples', 'candidate_clone', 'known_append_scan', 'index_scan'):
            self.assertEqual([row[key] for row in rows], [1, 2, 1, 1])
        for forbidden in ('private', 'paseo_storage', '101.25', '131.25'):
            self.assertNotIn(forbidden, json.dumps(profile))

    def test_bad_timestamps_or_lost_samples_cannot_publish_segments(self):
        for header in ('10   100', '10   101.25000: 100', '10   101.2500000000: 100'):
            result = aggregate([header, *self.script[1:]], self.report, 10, self.intervals)
            self.assertFalse(result['usable'])
            self.assertNotIn('intervals', result)
        lost = aggregate(self.script, self.report.replace('Samples: 0', 'Samples: 1'), 10, self.intervals)
        self.assertNotIn('intervals', self.audit(lost))

    def test_any_counter_mismatch_including_outside_samples_is_rejected(self):
        for key, value in [('events', 4), ('writer_append', 1), ('daemon_samples', 3),
                           ('candidate_clone', 0), ('known_append_scan', 0), ('extra', 0),
                           ('events', True), ('index_scan', None)]:
            doc = copy.deepcopy(self.stacks)
            doc['intervals']['window'][1][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.audit(doc)
        doc = copy.deepcopy(self.stacks)
        doc['intervals']['after']['daemon_samples'] += 1
        with self.assertRaises(ValueError):
            self.audit(doc)
        del doc['intervals']
        self.assertNotIn('intervals', self.audit(doc))

    def test_valid_deliveries_use_the_original_observation_time_once(self):
        config = BenchConfig(duration=35, connections=1, agents=1)
        times = iter([101.25, 102., 131.249999, 131.25, 136.25])
        profile = object.__new__(DaemonProfile)
        measured = MeasuredStreams(config, 101.25, times.__next__, profile)
        for seq in (1, 0, 2, 3, 4):
            measured.observe(0, 0, {'agent': 0, 'seq': seq, 'payload': 'x' * 128})
        self.assertEqual(profile.intervals.events, [2, 1])
        self.assertEqual(measured.report(config)['events'], 3)
        self.assertEqual(measured.invalid, 1)
        self.assertEqual(measured.request_drain_events, 1)
