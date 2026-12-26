"""Independent checks over saved rp-4g samples and stopped source counts."""

import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from bench_daemon_cpu_audit import audit_requests, delivery, profile_evidence
from benchlib.daemon_profile import aggregate
from test_bench_cpu_evidence import full
from test_bench_cpu_hotspots import REPORT, SCRIPT


def run_with_samples():
    doc = full()
    for row in doc['requests'].values():
        n = row['succeeded']
        row.update(latency_samples_ms=[12.5] * n, service_samples_ms=[10.] * n,
                   service={'p99_ms': 10.})
    return doc


class AuditTests(unittest.TestCase):
    def test_wait_percentile_uses_paired_latencies_even_when_extremes_differ(self):
        doc = run_with_samples()
        row = doc['requests']['cold_start']
        row['latency_samples_ms'][0] = 11.
        row['service_samples_ms'][0] = 1.
        result = audit_requests(doc)
        self.assertEqual(result['cold_start']['schedule_wait'], 10.)
        self.assertEqual(result['cli.logs']['schedule_wait'], 2.5)
        row['latency']['p99_ms'] = 11.
        with self.assertRaisesRegex(ValueError, 'incorrect_p99'):
            audit_requests(doc)

    def test_pair_mismatch_hidden_by_identical_marginal_distributions(self):
        doc = run_with_samples()
        for name in ('cli', 'cli.logs'):
            doc['requests'][name]['latency_samples_ms'][0] = 11.
        doc['requests']['cli']['service_samples_ms'][0] = 9.
        doc['requests']['cli.logs']['service_samples_ms'][1] = 9.
        with self.assertRaisesRegex(ValueError, 'request_family_mismatch'):
            audit_requests(doc)

    def test_missing_samples_and_unbalanced_failures_rejected(self):
        doc = run_with_samples()
        row = doc['requests']['persistent']
        row['service_samples_ms'].pop()
        with self.assertRaisesRegex(ValueError, 'request_count_mismatch'):
            audit_requests(doc)
        row['service_samples_ms'].append(10.)
        row['timeouts'] = 1
        with self.assertRaisesRegex(ValueError, 'request_count_mismatch'):
            audit_requests(doc)

    def test_excess_cannot_offset_short_reader_or_hide_unconfirmed_tail(self):
        doc = full()
        doc['streams']['by_connection'].update({'0': 5997, '10': 6003})
        doc['stream_tail']['final_source_emitted']['0'] += 2
        doc['stream_diagnostics']['by_subscription']['0']['error_codes'] = {'stream_timeout': 1}
        result = delivery(doc)
        self.assertEqual(result['window_missing_deliveries'], 3)
        self.assertEqual(result['window_short_subscriptions'], 1)
        self.assertEqual(result['unconfirmed_at_end'], 10)
        self.assertEqual(result['final_emitted'], 61022)
        doc['stream_diagnostics']['whole_run']['gaps'] = 1
        self.assertIsNone(delivery(doc)['unconfirmed_at_end'])

    def test_unknown_or_unstopped_source_has_no_final_estimate(self):
        for source in (None, 6102):
            doc = full()
            doc['stream_tail']['final_source_emitted']['2'] = source
            doc['stream_tail']['provider_sources_stopped'] = source is None
            result = delivery(doc)
            self.assertIsNone(result['final_emitted'])
            self.assertIsNone(result['unconfirmed_at_end'])

    def test_counted_frames_only_and_failed_capture_is_unknown(self):
        stacks = aggregate(SCRIPT.splitlines(), REPORT, 101)
        profile = {'profile_usable': True, 'stacks': stacks}
        result = profile_evidence(profile)
        self.assertEqual(result['daemon_samples'], 2)
        self.assertNotIn('paseo_daemon', json.dumps(result))
        stacks['timeline_stack_counts']['known_append_scan'] = 1
        with self.assertRaisesRegex(ValueError, 'invalid_stack_counts'):
            profile_evidence(profile)
        stacks['zero_lost_samples'] = False
        self.assertIsNone(profile_evidence(profile)['timeline'])

    def test_old_profile_has_no_inferred_paths_and_invalid_overlaps_are_rejected(self):
        stacks = aggregate(SCRIPT.splitlines(), REPORT, 101)
        profile = {'profile_usable': True, 'stacks': stacks}
        paths = stacks.pop('path_stack_counts')
        self.assertNotIn('paths', profile_evidence(profile))
        for invalid in [None, {}, dict(paths, candidate_clone=1), dict(paths, projection_clone=3),
                        dict(paths, read_tail=2, snapshot_locked=1), dict(paths, fanout=None),
                        dict(paths, read_tail=-1), dict(paths, unexpected_symbol=0)]:
            stacks['path_stack_counts'] = invalid
            with self.assertRaises(ValueError):
                profile_evidence(profile)
        stacks['path_stack_counts'] = dict(paths, projection_clone=1, append_candidate=2, candidate_clone=1)
        result = profile_evidence(profile)
        self.assertEqual(result['paths']['candidate_clone'], {'samples': 1, 'pct': 50.0})
        self.assertNotIn('paseo_daemon', json.dumps(result))
