"""The serial rp-4g plan cannot cherry-pick targets or conflate CPU scopes."""

import os
from pathlib import Path
import platform
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bench_daemon_cpu_evidence import evidence
from bench_daemon_cpu_series import fingerprints, matches, plan, summarize
from test_bench_cpu_evidence import full


def samples():
    runs = []
    for index, role in plan(False):
        doc = full()
        doc['backend'] = 'node' if role == 'node' else 'rust'
        doc['resources']['daemon_load']['cpu_mean_pct'] = (
            (15, 23, 9) if role == 'candidate' else (20, 28, 17))[index - 1]
        runs.append({'role': role, 'round': index, 'exit': 0, 'evidence': evidence(doc),
                     'sha256': str(len(runs)), 'cleaned': True, 'verified': True})
    return runs


class SeriesTests(unittest.TestCase):
    def test_rotation_and_medians_do_not_mix_scopes(self):
        runs = samples()
        for start in range(3):
            self.assertEqual({r['role'] for r in runs[start::3]}, {'base', 'candidate', 'node'})
        result = summarize(runs, False)
        self.assertTrue(result['rust_comparison_ready'])
        self.assertTrue(result['node_traffic_intact'])
        medians = result['rust_medians']
        self.assertEqual(medians['daemon_cpu_pct'], {'base': 20, 'candidate': 15, 'reduction_pct': 25})
        self.assertEqual(medians['inherited_tree_cpu_pct']['reduction_pct'], 0)
        self.assertIsNone(summarize(runs[:3], True)['rust_medians'])
        self.assertIsNone(summarize(runs[:-1], False)['rust_medians'])

    def test_repeated_or_swapped_round_and_unverified_cleanup_are_invalid(self):
        runs = samples()
        self.assertFalse(summarize(runs[::-1], False)['series_complete'])
        for key, invalid in [('sha256', runs[1]['sha256']), ('verified', False), ('cleaned', False)]:
            changed = [dict(runs[0], **{key: invalid}), *runs[1:]]
            self.assertIsNone(summarize(changed, False)['rust_medians'])

    def test_node_failure_cannot_create_cross_backend_gain_or_hide_bad_rust_round(self):
        runs = samples()
        runs[2]['evidence']['checks']['requests_intact'] = False
        result = summarize(runs, False)
        self.assertFalse(result['node_traffic_intact'])
        self.assertNotIn('perf_gain', result)
        self.assertTrue(result['rust_comparison_ready'])
        bad = full()
        bad['streams']['by_connection']['32'] -= 1
        runs[-1]['evidence'] = evidence(bad)
        self.assertIsNone(summarize(runs, False)['rust_medians'])

    def test_pinned_release_peer_and_harness_roles(self):
        doc = full()
        ids = {'rust': {'base': {'paseo-daemon': 'a'}, 'candidate': {'paseo-daemon': 'b'}}, 'peer': 'p'}
        doc['environment'] = dict(machine=platform.machine(), kernel=platform.release(),
                                  logical_cpus=os.cpu_count(), sample_interval_seconds=.05)
        doc['target'] = dict(release_artifacts_sha256=ids['rust']['base'], release_artifacts_unchanged=True,
                             peer_sha256='p', provider_driver='same_offline_rpc_subprocess',
                             direct_timeline_injection=False, rust_tokio_workers=4, cli_version='rust-paseo release')
        self.assertTrue(matches(doc, 'base', ids, False))
        self.assertFalse(matches(doc, 'candidate', ids, False))
        self.assertFalse(matches(doc, 'base', ids, True))
        doc['target']['peer_sha256'] = 'changed'
        self.assertFalse(matches(doc, 'base', ids, False))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'release').mkdir()
            for name in ('paseo-daemon', 'rust-paseo'):
                (root / 'release' / name).write_bytes(b'same')
            with self.assertRaisesRegex(ValueError, 'identical_daemons'):
                fingerprints(dict(base=root, candidate=root))
