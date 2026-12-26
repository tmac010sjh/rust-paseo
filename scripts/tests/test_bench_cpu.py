"""CPU accounting boundaries; sampled descendants must not look like complete CPU."""

import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.cpu import OwnedTreeSampler, account_trace, parse_stat
from benchlib.load import TreeResourceMonitor
from bench_daemon_cpu_oracle import CORPUS, equivalent, reference, run

CASES = {c['id']: c for c in json.loads(CORPUS.read_text())['cases']}


def trace(name='stable-multicore'):
    return copy.deepcopy(CASES[name]['trace'])


def stat(pid, ppid, start=10, user=100, system=20, rss_pages=2):
    # Fields 3..24; nonzero cutime/cstime ensure they are never added to CPU.
    fields = ['S', str(ppid)] + ['0'] * 18 + ['4096', str(rss_pages)]
    fields[11], fields[12] = str(user), str(system)
    fields[13], fields[14] = '990000', '880000'
    fields[19] = str(start)
    return f'{pid} (numeric ) fake (comm)) ' + ' '.join(fields)


class AccountingTests(unittest.TestCase):
    def test_all_corpus_cases_agree_with_independent_fraction_reference(self):
        for case in CASES.values():
            with self.subTest(case=case['id']):
                self.assertTrue(equivalent(account_trace(case['trace']), reference(case['trace'])))

    def test_multicore_cpu_and_concurrent_tree_rss(self):
        result = account_trace(trace())
        self.assertEqual(result['daemon']['cpu_mean_pct'], 250)
        self.assertEqual(result['daemon_tree']['cpu_mean_pct'], 300)
        self.assertEqual(result['descendants']['cpu_mean_pct'], 50)
        self.assertEqual(result['daemon']['user_seconds'], 4)
        self.assertEqual(result['daemon']['system_seconds'], 1)
        self.assertEqual(result['daemon_tree']['rss_peak_bytes'], 36 * 1024**2)
        self.assertEqual(result['daemon_tree']['coverage'], 'sampled_processes_only')
        self.assertFalse(result['acceptance']['eligible'])

    def test_window_weights_intervals_instead_of_averaging_cpu_percentages(self):
        result = account_trace(trace('time-weighted-not-mean-of-percentages'))
        self.assertEqual(result['daemon']['cpu_mean_pct'], 25)

    def test_child_churn_cannot_invalidate_daemon_or_claim_complete_tree(self):
        for name in ('child-appeared', 'child-exited', 'child-pid-reused'):
            with self.subTest(case=name):
                result = account_trace(trace(name))
                self.assertTrue(result['daemon']['complete'])
                self.assertIsNone(result['daemon_tree']['cpu_mean_pct'])
                self.assertEqual(result['daemon_tree']['observed_cpu_pct'], 100)
        issues = account_trace(trace('child-pid-reused'))['daemon_tree']['issues']
        self.assertEqual(issues, {'process_appeared': 1, 'process_disappeared': 1})

    def test_missing_samples_are_not_bridged_and_keep_full_denominator(self):
        result = account_trace(trace('missing-sample-no-bridge'))['daemon']
        self.assertIsNone(result['cpu_mean_pct'])
        self.assertEqual(result['observed_cpu_seconds'], 1)
        self.assertEqual(result['observed_cpu_pct'], 25)
        self.assertEqual(result['issues'], {'incomplete_snapshot': 2})

    def test_root_reuse_and_regression_do_not_count_ambiguous_cpu(self):
        for name in ('root-pid-reused', 'counter-regressed'):
            result = account_trace(trace(name))
            self.assertIsNone(result['daemon']['cpu_mean_pct'])
            self.assertEqual(result['daemon']['observed_cpu_seconds'], 0)

    def test_rss_is_max_of_concurrent_sums_not_sum_of_individual_peaks(self):
        data = trace()
        data['snapshots'][0]['processes'][0]['rss_bytes'] = 100
        data['snapshots'][0]['processes'][1]['rss_bytes'] = 10
        data['snapshots'][1]['processes'][0]['rss_bytes'] = 10
        data['snapshots'][1]['processes'][1]['rss_bytes'] = 100
        self.assertEqual(account_trace(data)['daemon_tree']['rss_peak_bytes'], 110)

    def test_invalid_ticks_clocks_and_counters_rejected(self):
        mutations = [lambda d: d.update(ticks_per_second=0),
                     lambda d: d.update(ticks_per_second=True),
                     lambda d: d['snapshots'][1].update(wall_seconds=1),
                     lambda d: d['snapshots'][1].update(wall_seconds=float('nan')),
                     lambda d: d['snapshots'][0]['processes'][0].update(user_ticks=-1),
                     lambda d: d['snapshots'][0]['processes'][0].update(user_ticks=2**53),
                     lambda d: d['snapshots'][0].update(complete=1)]
        for mutate in mutations:
            with self.subTest(mutation=mutate):
                data = trace()
                mutate(data)
                with self.assertRaises(ValueError):
                    account_trace(data)

    def test_foreign_process_cycle_and_duplicate_pid_rejected(self):
        for mode in ('foreign', 'cycle', 'duplicate'):
            data = trace()
            rows = data['snapshots'][0]['processes']
            if mode == 'foreign':
                rows[1]['ppid'] = 999
            elif mode == 'cycle':
                rows[1]['ppid'] = rows[1]['pid']
            else:
                rows.append(copy.deepcopy(rows[1]))
            with self.subTest(mode=mode), self.assertRaises(ValueError):
                account_trace(data)

    def test_proc_stat_parentheses_page_size_and_child_counters(self):
        row = parse_stat(stat(100, 1), 16384)
        self.assertEqual(row, {'pid': 100, 'ppid': 1, 'start_ticks': 10,
                               'user_ticks': 100, 'system_ticks': 20, 'rss_bytes': 32768})
        with self.assertRaises(ValueError):
            parse_stat(stat(100, 1).replace(' S ', ' Z '), 4096)


class SamplerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='rp-4g-proc-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def proc(self, pid, ppid, start, tasks):
        directory = self.root / str(pid)
        directory.mkdir()
        (directory / 'stat').write_text(stat(pid, ppid, start=start))
        for tid, children in tasks.items():
            task = directory / 'task' / str(tid)
            task.mkdir(parents=True)
            (task / 'children').write_text(children)

    def test_children_of_worker_threads_are_discovered_once_without_host_scan(self):
        self.proc(100, 1, 10, {100: '', 110: '101 101'})
        self.proc(101, 100, 11, {101: '102'})
        self.proc(102, 101, 12, {102: ''})
        self.proc(999, 1, 99, {999: ''})  # Never touched or included.
        sampler = OwnedTreeSampler(100, 10, proc_root=self.root)
        result = sampler.sample()
        self.assertTrue(result['complete'])
        self.assertEqual([p['pid'] for p in result['processes']], [100, 101, 102])
        self.assertNotIn('comm', json.dumps(result))
        sampler.sample()
        self.assertTrue(account_trace(sampler.trace())['daemon']['complete'])

    def test_tree_monitor_cannot_claim_complete_after_sample_limit(self):
        self.proc(100, 1, 10, {100: ''})
        monitor = TreeResourceMonitor(100)
        monitor.sampler = OwnedTreeSampler(100, 10, proc_root=self.root)
        with patch('benchlib.cpu.MAX_SNAPSHOTS', 2):
            monitor.sample()
            monitor.sample()
            self.assertTrue(monitor.report()['complete'])
            monitor.sample()
        scope = monitor.report()
        self.assertEqual(scope['samples'], 2)
        self.assertEqual(scope['missing_samples'], 1)
        self.assertFalse(scope['complete'])
        self.assertIsNone(scope['cpu_mean_pct'])
        self.assertEqual(scope['observed_cpu_seconds'], 0)

    def test_failed_child_read_is_incomplete_not_zero_cpu(self):
        self.proc(100, 1, 10, {100: '101'})
        sampler = OwnedTreeSampler(100, 10, proc_root=self.root)
        self.assertFalse(sampler.sample()['complete'])
        sampler.sample()
        result = account_trace(sampler.trace())
        self.assertIsNone(result['daemon_tree']['cpu_mean_pct'])

    def test_recycled_root_never_attaches_to_new_owner(self):
        self.proc(100, 1, 11, {100: ''})
        result = OwnedTreeSampler(100, 10, proc_root=self.root).sample()
        self.assertEqual(result['processes'], [])
        self.assertFalse(result['complete'])

    def test_root_reuse_during_traversal_is_detected(self):
        self.proc(100, 1, 10, {100: ''})
        sampler = OwnedTreeSampler(100, 10, proc_root=self.root)
        row = parse_stat(stat(100, 1), 4096)
        with patch.object(sampler, '_row', side_effect=[row, {**row, 'start_ticks': 11}]):
            self.assertFalse(sampler.sample()['complete'])

    def test_owned_live_process_smoke_reaps_child_and_removes_temporary_home(self):
        # This process is created here with an isolated HOME; no daemon or ports.
        env = {'PATH': os.environ.get('PATH', ''), 'HOME': str(self.root),
               'PYTHONDONTWRITEBYTECODE': '1'}
        child = subprocess.Popen([sys.executable, '-B', '-c',
                                  'import sys; sys.stdout.write("ready\\n"); sys.stdout.flush(); sys.stdin.read()'],
                                 env=env, cwd=self.root, stdin=subprocess.PIPE,
                                 stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        try:
            self.assertEqual(child.stdout.readline(), b'ready\n')
            row = parse_stat(Path(f'/proc/{child.pid}/stat').read_text(), os.sysconf('SC_PAGE_SIZE'))
            sampler = OwnedTreeSampler(child.pid, row['start_ticks'])
            sampler.sample()
            sampler.sample()
            result = account_trace(sampler.trace())
            self.assertTrue(result['daemon']['complete'])
            self.assertEqual(len(sampler.snapshots[0]['processes']), 1)
            self.assertGreaterEqual(result['daemon_tree']['observed_cpu_seconds'], 0)
        finally:
            child.stdin.close()
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait(timeout=5)
            child.stdout.close()
        self.assertFalse(Path(f'/proc/{child.pid}').exists())


class OracleTests(unittest.TestCase):
    def test_default_oracle_executes_real_candidate_cli_on_fixed_corpus(self):
        result = run()
        self.assertTrue(result['passed'])
        self.assertEqual(result['cases'], 11)
        self.assertFalse(result['acceptance']['eligible'])

    def test_oracle_rejects_a_candidate_that_counts_no_work(self):
        command = [sys.executable, '-B', '-c', 'import sys; sys.stdin.read(); print("{}")']
        with self.assertRaises((ValueError, KeyError)):
            run(command=command)

    def test_reference_is_checked_against_fixed_human_readable_anchors(self):
        corpus = json.loads(CORPUS.read_text())
        corpus['cases'][0]['expected']['daemon_cpu_pct'] = 0
        with tempfile.TemporaryDirectory(prefix='rp-4g-corpus-') as tmp:
            path = Path(tmp) / 'corpus.json'
            path.write_text(json.dumps(corpus))
            with self.assertRaisesRegex(ValueError, 'anchor_mismatch'):
                run(path)


if __name__ == '__main__':
    unittest.main()
