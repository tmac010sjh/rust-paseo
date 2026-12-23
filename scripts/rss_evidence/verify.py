#!/usr/bin/env python3
"""Short, isolated verification. Generated contract vectors are NOT long-run evidence."""

import copy
import hashlib
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import tempfile
import time
import unittest

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from benchlib.integrity import StreamIntegrity
from benchlib.model import BenchConfig, OPERATIONS, RequestStats
from benchlib.process import isolated_env, sample_proc
from rss_evidence import audit, workload
from rss_evidence.series import Invalid, POLICY, identity, replay


def write_rows(path, samples):
    path.write_text(''.join(json.dumps(s) + '\n' for s in samples), encoding='utf-8')


def vector(index):
    """An analytic boundary case: 198 points, 15 flat buckets, early cooldown >35."""
    owner = {'pid': 100 + index, 'start_ticks': 200_000 * index}
    rows, phases = [], {}
    for name, start, values in [('idle', 0, [25] * 4), ('load', 40, [48] * 181),
                                ('cooldown', 1850, [41] * 6 + [27] * 7)]:
        for i, value in enumerate(values):
            rows.append(dict(owner, phase=name, t_seconds=start + 10 * i, rss_mib=value,
                             hwm_mib=64, anon_mib=20, timeline_retained_bytes=9876543))
        phases[name] = dict(samples=len(values), missing_samples=0, sampling_complete=True,
                            span_seconds=(len(values) - 1) * 10, max_gap_seconds=10,
                            rss_max_mib=max(values), rss_first_mib=values[0], rss_last_mib=values[-1],
                            rss_delta_mib=values[-1] - values[0])
    buckets = [dict(start_seconds=940 + 60 * i, end_seconds=1000 + 60 * i,
                    samples=7 if i == 14 else 6, rss_median_mib=48) for i in range(15)]
    offline = dict(eligible=False, passed=False)
    analysis = dict(schema_version=1, measurement_kind='rss_series_analysis', policy=dict(POLICY),
                    samples=198, phases=phases, acceptance=offline,
                    recovery=dict(initial_idle_max_mib=25, load_peak_mib=48, cooldown_tail_max_mib=27,
                                  released_mib=21, residual_mib=2),
                    steady_load=dict(status='within_budget', slope_mib_per_min=0, drift_mib=0,
                                     buckets=buckets),
                    assessment=dict(complete=True, passed=True, checks=dict.fromkeys(audit.ANALYSIS_CHECKS, True)))
    return rows, dict(owner, sample_count=198, missing_samples=0, sampling_interval_seconds=10,
                      health_samples=198, health_failures=0, sampler_error=None,
                      phase_samples_complete=True, assessment=offline, analysis=analysis)


def request_vectors():
    # Model the complete arrays required by the contract, not the current
    # writer's 65,536-entry truncation. That failure is exercised separately.
    def bucket(n):
        return RequestStats(offered=n, succeeded=n, latency_ms=[2] * n, service_ms=[1] * n).report(1800)

    requests = {'cold_start': bucket(20)}
    for name, total in [('persistent', 90_000), ('cli', 36_000)]:
        requests[name] = bucket(total)
        for op in OPERATIONS:
            requests[f'{name}.{op}'] = bucket(total // 4)
    return requests


def bench_row(index, series, digests, requests):
    config = BenchConfig(duration=1800, idle_seconds=30)
    integrity = StreamIntegrity(config)
    for i in range(50):
        integrity.first[i] = dict(seq=1, after_ms=10)
        integrity.last[i] = integrity.stats.counts[i] = 36_100
    source = dict(phase='emitting', thread_alive=True, process_alive=True,
                  healthy=True, error_code=None, emitted=36_100)
    diag = integrity.report({str(i): source.copy() for i in range(10)})
    target = dict(provider='pi', provider_driver='same_offline_rpc_subprocess',
                  direct_timeline_injection=False, provider_sources_healthy=True,
                  active_provider_threads=10, active_provider_processes=10, provider_source_failures={},
                  release_artifacts_sha256={'paseo-daemon': digests[0], 'rust-paseo': digests[1]},
                  release_artifacts_unchanged=True, peer_sha256=digests[2],
                  binary_layout='separate_release_roles', rust_tokio_workers=4)
    scope = 'daemon_only; driver separate; CLI child CPU/RSS excluded'
    resources = dict(scope=scope, daemon_idle=dict(samples=601, missing_samples=0,
                     rss_max_mib=25, rss_mean_mib=25, vmhwm_mib=27),
                     daemon_load=dict(samples=36_001, missing_samples=0,
                     rss_max_mib=49, rss_mean_mib=47, vmhwm_mib=64))
    return dict(schema_version=1, backend='rust', round=index, measurement_kind='paseo_release_benchmark',
                environment=dict(platform='Linux', machine='test', logical_cpus=4, python='test'),
                config=config.to_dict(), elapsed_seconds=1800, target=target, rss_series=series,
                resources=resources, requests=requests, stream_diagnostics=diag,
                streams=integrity.stats.report(config), self_test_passed=True,
                acceptance=dict(eligible=True, passed=True, reasons=[], checks=dict.fromkeys(workload.CHECKS, True),
                                threshold_checks=dict.fromkeys(workload.THRESHOLDS, True)),
                lifecycle=dict(owned_daemon_reaped=True, temporary_root_removed=True, total_wall_seconds=2000),
                cooldown=dict(provider_sources_stopped=True, all_subscription_events_drained=True,
                              final_source_emitted=dict.fromkeys(workload.AGENTS, 36_100),
                              final_subscription_seq=dict.fromkeys(workload.CONNECTIONS, 36_100)),
                reconnect_history=dict(passed=True, prompt_rows=1, pages=142, business_deltas=36_100))


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix='rp6q-rss-')
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.env = isolated_env(self.root)
        self.path = self.root / 'rss.jsonl'
        self.report = self.root / 'report.json'
        self.files = [self.root / name for name in ('daemon', 'cli', 'peer')]
        for path in self.files:
            path.write_bytes(b'contract fixture: ' + path.name.encode())
        self.digests = [hashlib.sha256(p.read_bytes()).hexdigest() for p in self.files]

    def cli(self, passed=False):
        cmd = [sys.executable, '-B', str(SCRIPTS / 'rss_evidence/audit.py'),
               '--report', self.report, '--rss-series', self.path,
               '--daemon', self.files[0], '--cli', self.files[1], '--peer', self.files[2]]
        child = subprocess.run(cmd, cwd=self.root, env=self.env, capture_output=True, timeout=30)
        self.assertEqual(child.stderr, b'')
        self.assertNotIn(b'private-marker', child.stdout)
        result = json.loads(child.stdout)
        self.assertEqual(child.returncode, 0 if passed else 1, result)
        self.assertIs(result['rss_evidence_passed'], passed)
        self.assertEqual(result['acceptance'], {'eligible': False, 'passed': False})
        return result

    def sample_child(self):
        # The child waits at each phase, so statm, status and benchlib see the
        # same resident pages. No listening socket, daemon or borrowed PID.
        code = '''import os, sys
assert sys.argv[1:] == ['--home', os.environ['PASEO_HOME']]
for size in (0, 8, 0):
    allocation = bytearray(size * 1024 * 1024)
    os.write(1, b'+')
    if not os.read(0, 1): break
'''
        cmd = [sys.executable, '-I', '-B', '-S', '-c', code, '--home', self.env['PASEO_HOME']]
        rows = []
        with subprocess.Popen(cmd, cwd=self.root, env=self.env, stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE) as child:
            try:
                proc = Path('/proc') / str(child.pid)
                start = time.monotonic()
                for phase in ('idle', 'load', 'cooldown'):
                    self.assertTrue(select.select([child.stdout], [], [], 5)[0])
                    self.assertEqual(child.stdout.read(1), b'+')
                    for _ in range(2):
                        sample = sample_proc(child.pid)
                        self.assertIsNotNone(sample)
                        pages = int((proc / 'statm').read_text().split()[1])
                        ticks = int((proc / 'stat').read_text().rsplit(')', 1)[1].split()[19])
                        self.assertEqual(sample.rss_mib * 2**20, pages * os.sysconf('SC_PAGE_SIZE'))
                        self.assertEqual(sample.start_ticks, ticks)
                        hwm = next(line for line in (proc / 'status').read_text().splitlines()
                                   if line.startswith('VmHWM:'))
                        self.assertEqual(sample.hwm_mib * 1024, int(hwm.split()[1]))
                        rows.append(dict(t_seconds=sample.wall - start, phase=phase, pid=child.pid,
                                         start_ticks=ticks, rss_mib=sample.rss_mib, hwm_mib=sample.hwm_mib))
                        time.sleep(0.01)
                    child.stdin.write(b'+')
                    child.stdin.flush()
                self.assertEqual(child.wait(timeout=5), 0)
            finally:
                if child.poll() is None:
                    child.kill()
        self.assertIsNone(sample_proc(child.pid))
        self.assertGreater(rows[2]['rss_mib'], rows[0]['rss_mib'] + 4)
        return rows

    def test_real_owned_processes_are_not_long_runs(self):
        first, second = self.sample_child(), self.sample_child()
        self.assertNotEqual(identity(first[0]), identity(second[0]))
        for samples, reason in [(first, 'idle_too_short'), (first[:4] + second[4:], 'process_changed')]:
            write_rows(self.path, samples)
            with self.assertRaisesRegex(Invalid, reason):
                replay(self.path, identity(first[0]))

    def test_cli_contract_and_missing_round(self):
        requests = request_vectors()
        report = dict(schema_version=1, backend='rust', complete=True, results=[])
        for index in range(1, 4):
            rows, series = vector(index)
            if index == 3:
                series.update(health_failures=1, health_samples=197)
            write_rows(self.root / f'rss-round-{index}.jsonl', rows)
            report['results'].append(bench_row(index, series, self.digests, requests))
        self.report.write_text(json.dumps(report))
        result = self.cli(passed=True)
        self.assertEqual([r['samples'] for r in result['rounds']], [198] * 3)
        self.assertEqual(result['rounds'][0]['recovery']['cooldown_tail_max_mib'], 27)
        self.assertEqual(result['rounds'][2]['health_failures'], 1)
        report['results'].pop()
        self.report.write_text(json.dumps(report))
        result = self.cli()
        self.assertEqual(result['errors'], ['insufficient_rounds'])
        self.assertTrue(all(not r['errors'] for r in result['rounds']))
        report['complete'] = False
        report['results'][1]['round'] = 3
        self.report.write_text(json.dumps(report))
        (self.root / 'rss-round-1.jsonl').unlink()
        self.files[0].write_bytes(b'changed binary')
        result = self.cli()
        self.assertIn('incomplete_report', result['errors'])
        self.assertIn('unreadable_file', result['rounds'][0]['errors'])
        self.assertIn('build_mismatch', result['rounds'][0]['errors'])
        self.assertIn('round_order', result['rounds'][1]['errors'])

    def test_cli_damaged_or_ambiguous_input(self):
        for bad, reason in [(b'{"private-marker":', 'invalid_data'),
                            (b'{"private-marker":1,"private-marker":2}', 'duplicate_key'),
                            (b'{"private-marker":1e999}', 'nonfinite_number')]:
            self.report.write_bytes(bad)
            self.assertIn(reason, self.cli()['errors'])
        rows, series = vector(1)
        row = bench_row(1, series, self.digests, {})
        self.report.write_text(json.dumps(dict(row, complete=True)))
        write_rows(self.path, rows)
        data = self.path.read_bytes()
        for bad, reason in [(data[:-5], 'truncated_line'), (data[:-1], 'truncated_line'),
                            (data.splitlines(keepends=True)[0] * 2, 'time_order'),
                            (b'x' * 65537, 'series_limit'), (b'{"a":0,"a":1}\n', 'duplicate_key')]:
            self.path.write_bytes(bad)
            self.assertIn(reason, self.cli()['rounds'][0]['errors'])

    def test_series_rejections(self):
        rows, series = vector(1)
        for i, patch, reason in [
            (6, {'pid': 1}, 'process_changed'), (-1, {'start_ticks': 200_001}, 'process_changed'),
            (6, {'start_ticks': None}, 'unknown_process'), (5, {'phase': 'idle'}, 'phase_order'),
            (4, {'t_seconds': 40.001}, 'sampling_gap'), (5, {'t_seconds': 40}, 'time_order'),
            (0, {'t_seconds': 0.001}, 'idle_too_short'), (-1, {'t_seconds': 1969.999}, 'cooldown_too_short'),
            (6, {'rss_mib': None}, 'missing_rss'), (6, {'rss_mib': True}, 'invalid_rss_mib'),
            (6, {'rss_mib': 0.123}, 'invalid_rss_mib'), (6, {'rss_mib': 48 * 1024}, 'invalid_hwm_mib'),
            (6, {'rss_bytes': 48 * 2**20}, 'sample_fields'), (6, {'rss_mib': float('nan')}, 'nonfinite_number'),
        ]:
            with self.subTest(reason=reason, index=i):
                changed = rows.copy()
                changed[i] = dict(rows[i], **patch)
                write_rows(self.path, changed)
                with self.assertRaisesRegex(Invalid, reason):
                    replay(self.path, identity(series))
        for point in rows[184:]:
            point['t_seconds'] -= 0.001
        write_rows(self.path, rows)
        with self.assertRaisesRegex(Invalid, 'load_too_short'):
            replay(self.path, identity(series))

    def test_thresholds_and_cross_checks(self):
        rows, series = vector(1)
        row = bench_row(1, series, self.digests, {})
        write_rows(self.path, rows)
        observed = replay(self.path, identity(series))
        audit.check_series(row, observed)
        for field, value, reason in [('missing_samples', 1, 'sampler_failed'),
                                     ('sampler_error', 'error', 'sampler_failed'),
                                     ('sample_count', 199, 'sample_count'), ('rss_unit', 'MB', 'rss_unit')]:
            with self.assertRaisesRegex(Invalid, reason):
                audit.check_series(dict(row, rss_series={**series, field: value}), observed)
        for index, reason in [(0, 'idle_limit'), (-7, 'cooldown_limit')]:
            changed = rows.copy()
            changed[index] = dict(changed[index], rss_mib=35)
            write_rows(self.path, changed)
            with self.assertRaisesRegex(Invalid, reason):
                audit.check_series(row, replay(self.path, identity(series)))
        # Bucket 11 has centered x=4 and sum(x²)=280, so +7 means exactly 0.1.
        for start, delta, stable in [(1600, 7, True), (1600, 7 + 1/1024, False),
                                     (1780, 2, True), (1780, 2 + 1/1024, False)]:
            changed = copy.deepcopy(rows)
            for point in changed:
                if point['phase'] == 'load' and start <= point['t_seconds'] < start + 61:
                    point['rss_mib'] += delta
            write_rows(self.path, changed)
            actual = replay(self.path, identity(series))
            self.assertEqual(actual['steady_load']['status'] == 'within_budget', stable)
            with self.assertRaisesRegex(Invalid, 'analysis_mismatch' if stable else 'sustained_growth'):
                audit.check_series(row, actual)

    def test_stale_claims_are_not_evidence(self):
        rows, series = vector(1)
        write_rows(self.path, rows)
        with self.assertRaisesRegex(Invalid, 'inconsistent_wall_time'):
            replay(self.path, identity(series), wall_seconds=1969.999)
        observed = replay(self.path, identity(series), wall_seconds=1970)
        row = bench_row(1, series, self.digests, {})
        for target, field, change, reason, check in [
            (row['target'], 'release_artifacts_unchanged', False, 'release_changed',
             lambda: audit.check_build(row, row, tuple(self.digests))),
            (row, 'elapsed_seconds', 1799.99, 'elapsed_too_short', lambda: workload.check_config(row)),
            (series['analysis']['policy'], 'min_idle_seconds', 2, 'analysis_mismatch',
             lambda: audit.check_series(row, observed)),
            (series['analysis']['phases']['load'], 'missing_samples', 1, 'analysis_mismatch',
             lambda: audit.check_series(row, observed)),
            (row['stream_diagnostics']['by_subscription']['0'], 'first_seq', True,
             'subscription_incomplete', lambda: workload.check_streams(row)),
            (row['reconnect_history'], 'business_deltas', 2, 'reconnect_incomplete',
             lambda: workload.check_streams(row)),
        ]:
            with self.subTest(field=field):
                original, target[field] = target[field], change
                with self.assertRaisesRegex(Invalid, reason):
                    check()
                target[field] = original

    def test_repeated_process_and_failed_workload(self):
        rows, series = vector(1)
        row = bench_row(1, series, self.digests, request_vectors())
        write_rows(self.root / 'rss-round-1.jsonl', rows)
        report = dict(schema_version=1, backend='rust', complete=True,
                      results=[row, dict(row, round=2), dict(row, round=3)])
        row['requests']['persistent']['samples_truncated'] = True
        self.report.write_text(json.dumps(report))
        result = self.cli()
        self.assertIn('process_reused_or_reordered', result['rounds'][1]['errors'])
        self.assertIn('request_failed_or_truncated', result['rounds'][0]['errors'])
        row['resources']['daemon_load']['missing_samples'] = 1
        with self.assertRaisesRegex(Invalid, 'resource_sampling'):
            workload.check_resources(row['resources'])
        row['cooldown']['final_subscription_seq']['39'] -= 1
        with self.assertRaisesRegex(Invalid, 'subscription_incomplete'):
            workload.check_streams(row)


if __name__ == '__main__':
    unittest.main(verbosity=2)
