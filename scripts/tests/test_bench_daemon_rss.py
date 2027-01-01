"""Offline RSS trend/recovery evidence; no daemon or external model is invoked."""

import asyncio
import copy
from dataclasses import replace
from decimal import getcontext
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
import bench_daemon_rss as cli
from bench_daemon_rss_oracle import compare_case, reference_metrics, run as run_oracle
from benchlib.process import isolated_env
from benchlib.rss import MAX_LINE_BYTES, MAX_SAMPLES, RssPolicy, analyze_series
from benchlib.rss_live import RssSeriesWriter

CORPUS = SCRIPTS / 'fixtures/daemon_rss_series.json'
CASES = {case['id']: case for case in json.loads(CORPUS.read_text())['cases']}


def fixture(name='stable_and_recovers'):
    case = copy.deepcopy(CASES[name])
    return case['samples'], RssPolicy(**case['policy'])


def assert_not_acceptance(test, report):
    test.assertEqual(report['acceptance'], {
        'eligible': False, 'passed': False,
        'reasons': ['offline_series_not_workload_acceptance'],
    })
    test.assertIsNone(report['perf_gain'])
    test.assertIsNone(report['mem_reduction'])


class HealthSamplerContractTests(unittest.TestCase):
    def test_maps_authenticated_health_counters_and_leaves_unknown_sources_absent(self):
        writer = RssSeriesWriter(123, Path('/tmp/unused-rss.jsonl'),
                                 endpoint='ws://127.0.0.1:41231/ws', credential='x' * 43)
        payload = json.dumps({
            'timelineRetainedBytes': 4096,
            'timelineBroadcastPendingEvents': 128,
            'projectionEncodedBytes': 8192,
            'projectionRows': 512,
            'projectionFoldedRows': 64,
            'timelineDurableAppendInflight': 2,
            'timelineDurableAppendCommitted': 100,
            'timelineDurableAppendFailures': 3,
            'timelineDurableAppendWaitMsTotal': 450,
            'timelineDurableAppendWaitMsMax': 12,
            'activeConnections': 10,
        }).encode()

        class Response(io.BytesIO):
            status = 200

            def __enter__(self):
                return self

            def __exit__(self, *_):
                self.close()

        with patch('benchlib.rss_live.urllib.request.urlopen', return_value=Response(payload)) as opened:
            fields = writer._health()
        self.assertEqual(fields, {
            'timeline_retained_bytes': 4096,
            'timeline_broadcast_pending_events': 128,
            'projection_encoded_bytes': 8192,
            'projection_rows': 512,
            'projection_folded_rows': 64,
            'timeline_durable_append_inflight': 2,
            'timeline_durable_append_committed': 100,
            'timeline_durable_append_failures': 3,
            'timeline_durable_append_wait_ms_total': 450,
            'timeline_durable_append_wait_ms_max': 12,
        })
        self.assertEqual(writer.health_samples, 1)
        request = opened.call_args.args[0]
        self.assertEqual(request.full_url, 'http://127.0.0.1:41231/diagnostics/timeline')
        self.assertEqual(request.get_header('Authorization'), 'Bearer ' + 'x' * 43)

    def test_unusable_health_payload_does_not_invent_counter_values(self):
        writer = RssSeriesWriter(123, Path('/tmp/unused-rss.jsonl'),
                                 endpoint='ws://127.0.0.1:41231/ws', credential='token')

        class Response(io.BytesIO):
            status = 200

            def __enter__(self):
                return self

            def __exit__(self, *_):
                self.close()

        with patch('benchlib.rss_live.urllib.request.urlopen',
                   return_value=Response(b'{"timelineRetainedBytes":true}')):
            self.assertEqual(writer._health(), {})
        self.assertEqual(writer.health_samples, 0)
        self.assertEqual(writer.health_failures, 0)


    def test_untrusted_or_malformed_health_endpoints_are_ignored(self):
        for endpoint in ('http://127.0.0.1:41231/ws', 'ws://192.0.2.1:41231/ws',
                         'ws://user:secret@127.0.0.1:41231/ws',
                         'ws://127.0.0.1:invalid/ws'):
            with self.subTest(endpoint=endpoint):
                self.assertIsNone(RssSeriesWriter._health_url(endpoint))


class RssSamplerAsyncTests(unittest.IsolatedAsyncioTestCase):
    async def test_proc_and_health_sampling_does_not_block_load_event_loop(self):
        writer = RssSeriesWriter(123, Path('/tmp/unused-rss.jsonl'))
        with tempfile.TemporaryFile(mode='w+', encoding='utf-8') as output:
            writer.file = output
            with patch('benchlib.rss_live.sample_proc', side_effect=lambda _pid: time.sleep(0.3)):
                sampling = asyncio.create_task(writer._sample())
                started = asyncio.get_running_loop().time()
                await asyncio.sleep(0.01)
                event_loop_delay = asyncio.get_running_loop().time() - started
                await sampling
            self.assertLess(event_loop_delay, 0.2)
            self.assertEqual(writer.rows, 1)
            self.assertEqual(writer.missing, 1)

    async def test_cancel_waits_for_inflight_thread_before_file_can_close(self):
        writer = RssSeriesWriter(123, Path('/tmp/unused-rss.jsonl'))
        with tempfile.TemporaryFile(mode='w+', encoding='utf-8') as output:
            writer.file = output
            with patch('benchlib.rss_live.sample_proc', side_effect=lambda _pid: time.sleep(0.15)):
                sampling = asyncio.create_task(writer._sample())
                await asyncio.sleep(0.01)
                sampling.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await sampling
            self.assertEqual(writer.rows, 1)
            self.assertFalse(output.closed)


class RssEvidenceTests(unittest.TestCase):
    def test_durable_append_counters_roundtrip(self):
        keys = ['timeline_durable_append_' + suffix for suffix in
                ('inflight', 'committed', 'failures', 'wait_ms_total', 'wait_ms_max')]
        rows, _ = fixture()
        first, last = rows[:2]
        for key in keys:
            sample = {**first, key: 0}
            report = analyze_series([sample])
            self.assertFalse(report['assessment']['complete'])
            self.assertIn(key, report['observations']['idle'])
            for bad in (True, -1, 1.5, '1'):
                with self.assertRaisesRegex(ValueError, 'invalid_rss_observation'):
                    analyze_series([{**first, key: bad}])
        with self.assertRaisesRegex(ValueError, 'invalid_rss_sample'):
            analyze_series([{**first, 'timeline_durable_append_unknown': 1}])
        first.update(dict.fromkeys(keys, 1))
        last.update(dict.fromkeys(keys, 4))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'samples.jsonl'
            path.write_text(''.join(json.dumps(row) + '\n' for row in (first, last)))
            report = analyze_series(cli.read_jsonl(path))
        assert_not_acceptance(self, report)
        for key in keys:
            self.assertEqual(report['observations']['idle'][key], {'first': 1, 'last': 4, 'delta': 3})
        self.assertNotIn(keys[0], report['observations']['load'])

    def test_fixed_corpus_verdicts_never_grant_workload_acceptance(self):
        for name, case in CASES.items():
            with self.subTest(case=name):
                report = analyze_series(case['samples'], RssPolicy(**case['policy']))
                self.assertEqual(report['steady_load']['status'], case['expected']['status'])
                for key in ('complete', 'passed'):
                    self.assertIs(report['assessment'][key], case['expected'][key])
                assert_not_acceptance(self, report)

    def test_default_policy_requires_a_long_window_and_same_process_survives_stop(self):
        rows = []
        for phase, start, end, rss in (('idle', 0, 30, 28), ('load', 31, 1831, 80),
                                       ('cooldown', 1832, 1952, 29)):
            rows.extend({'t_seconds': t, 'phase': phase, 'pid': 424242,
                         'start_ticks': 101, 'rss_mib': rss} for t in range(start, end + 1))
        report = analyze_series(rows)
        self.assertTrue(report['assessment']['passed'])
        self.assertEqual(report['recovery']['released_mib'], 51)
        self.assertEqual(report['recovery']['residual_mib'], 1)
        self.assertEqual(len(report['steady_load']['buckets']), 15)
        # A 5-minute historical run is insufficient for this long-window policy.
        short = [row for row in rows if row['phase'] != 'load' or row['t_seconds'] <= 331]
        report = analyze_series(short)
        self.assertFalse(report['assessment']['complete'])
        self.assertFalse(report['assessment']['checks']['load_window_complete'])
        self.assertIsNone(report['steady_load']['slope_mib_per_min'])

    def test_regression_uses_bucket_medians_and_the_last_endpoint_once(self):
        rows, policy = fixture('sustained_growth')
        trend = analyze_series(rows, policy)['steady_load']
        self.assertEqual([b['samples'] for b in trend['buckets']], [4, 4, 5])
        self.assertEqual([b['rss_median_mib'] for b in trend['buckets']], [40.75, 42.75, 45])
        self.assertAlmostEqual(trend['slope_mib_per_min'], 31.875)
        self.assertEqual(trend['drift_mib'], 4.25)
        rows, policy = fixture('transient_spike')
        report = analyze_series(rows, policy)
        self.assertEqual(report['recovery']['load_peak_mib'], 80)
        self.assertEqual(report['steady_load']['slope_mib_per_min'], 0)
        self.assertTrue(report['assessment']['passed'])

    def test_leading_partial_bucket_is_excluded_and_times_are_translation_invariant(self):
        rows, policy = fixture()
        # Extend load by 1 second: its half-span has a 0.5-second remainder.
        for row in rows:
            if row['t_seconds'] >= 29:
                row['t_seconds'] += 1
        rows.insert(29, {**rows[28], 't_seconds': 29})
        next(row for row in rows if row['t_seconds'] == 17)['rss_mib'] = 100
        report = analyze_series(rows, policy)
        self.assertEqual(report['steady_load']['buckets'][0]['start_seconds'], 18)
        self.assertEqual(report['steady_load']['slope_mib_per_min'], 0)
        for row in rows:
            row['t_seconds'] += 1_000_000
        shifted = analyze_series(rows, policy)
        self.assertEqual(shifted['steady_load']['slope_mib_per_min'], 0)
        self.assertEqual(shifted['assessment'], report['assessment'])

    def test_fractional_bucket_edges_and_window_lengths_are_exact(self):
        for factor in (0.1, 0.25, 0.3, 1.7):
            for offset in (0, 0.1, 1000):
                case = copy.deepcopy(CASES['sustained_growth'])
                for row in case['samples']:
                    row['t_seconds'] = round(row['t_seconds'] * factor + offset, 8)
                for key in ('min_idle_seconds', 'min_load_seconds', 'min_cooldown_seconds',
                            'max_gap_seconds', 'bucket_seconds', 'cooldown_tail_seconds'):
                    case['policy'][key] = round(case['policy'][key] * factor, 8)
                with self.subTest(factor=factor, offset=offset):
                    report = analyze_series(case['samples'], RssPolicy(**case['policy']))
                    self.assertTrue(report['assessment']['complete'])
                    self.assertEqual(compare_case(case, report), [])

    def test_drift_and_slope_have_independent_budgets(self):
        rows, policy = fixture('sustained_growth')
        for changes in ({'max_slope_mib_per_min': 100}, {'max_drift_mib': 100}):
            with self.subTest(changes=changes):
                report = analyze_series(rows, replace(policy, **changes))
                self.assertFalse(report['assessment']['checks']['no_sustained_growth'])
        rows, policy = fixture('decreasing')
        report = analyze_series(rows, policy)
        self.assertLess(report['steady_load']['slope_mib_per_min'], 0)
        self.assertTrue(report['assessment']['checks']['no_sustained_growth'])

    def test_cooldown_uses_tail_window_maximum_and_strict_limit(self):
        for time in (34, 37, 38):
            rows, policy = fixture()
            next(row for row in rows if row['t_seconds'] == time)['rss_mib'] = 35
            report = analyze_series(rows, policy)
            self.assertEqual(report['recovery']['cooldown_tail_max_mib'], 35)
            self.assertFalse(report['assessment']['checks']['post_load_idle_lt_limit'])
        rows, policy = fixture()
        next(row for row in rows if row['t_seconds'] == 30)['rss_mib'] = 100
        self.assertTrue(analyze_series(rows, policy)['assessment']['passed'])

    def test_missing_samples_in_any_phase_never_count_as_zero_rss(self):
        for time in (0, 6, 22, 30, 36):
            rows, policy = fixture()
            next(row for row in rows if row['t_seconds'] == time)['rss_mib'] = None
            report = analyze_series(rows, policy)
            self.assertFalse(report['assessment']['complete'])
            self.assertFalse(report['assessment']['passed'])
            phase = rows[time]['phase']
            self.assertEqual(report['phases'][phase]['missing_samples'], 1)
            if phase == 'cooldown':
                self.assertIsNone(report['recovery']['cooldown_tail_max_mib'])

    def test_gaps_between_phases_also_invalidate_sampling(self):
        rows, policy = fixture()
        for row in rows:
            if row['phase'] != 'idle':
                row['t_seconds'] += 10
        report = analyze_series(rows, policy)
        self.assertTrue(all(item['sampling_complete'] for item in report['phases'].values()))
        self.assertFalse(report['assessment']['checks']['sampling_complete'])
        self.assertFalse(report['assessment']['passed'])

    def test_incomplete_phases_and_single_samples_cannot_pass(self):
        rows, policy = fixture()
        for subset in (rows[:1], rows[:5], rows[5:30], rows[30:],
                       [rows[0], rows[5], rows[30]],
                       [row for row in rows if row['t_seconds'] != 4]):
            with self.subTest(times=[r['t_seconds'] for r in subset]):
                report = analyze_series(subset, policy)
                self.assertFalse(report['assessment']['complete'])
                self.assertFalse(report['assessment']['passed'])
        report = analyze_series([{**rows[0], 'pid': None, 'start_ticks': None}], policy)
        self.assertFalse(report['assessment']['checks']['identity_known'])

    def test_logical_counters_are_reported_without_heap_or_leak_attribution(self):
        rows, policy = fixture()
        report = analyze_series(rows, policy)
        self.assertEqual(report['observations']['load']['allocator_active_bytes']['delta'], 24 * 64)
        self.assertEqual(report['observations']['load']['timeline_retained_bytes']['delta'], 0)
        self.assertNotIn('allocator_resident_bytes', report['observations']['load'])
        self.assertNotIn('leak', report)
        self.assertNotIn('attribution', report)
        del rows[5]['allocator_active_bytes']
        self.assertNotIn('allocator_active_bytes', analyze_series(rows, policy)['observations']['load'])

    def test_broadcast_pending_events_are_preserved_as_nonbyte_health_data(self):
        rows, policy = fixture()
        for row in rows:
            if row['phase'] == 'load':
                row['timeline_broadcast_pending_events'] = 17
        load_rows = [row for row in rows if row['phase'] == 'load']
        load_rows[-1]['timeline_broadcast_pending_events'] = 3
        report = analyze_series(rows, policy)
        observed = report['observations']['load']['timeline_broadcast_pending_events']
        self.assertEqual(observed['first'], 17)
        self.assertEqual(observed['last'], 3)
        self.assertEqual(observed['delta'], -14)

    def test_durable_append_counters_load_phase_deltas(self):
        rows, policy = fixture()
        fields = (
            'timeline_durable_append_inflight',
            'timeline_durable_append_committed',
            'timeline_durable_append_failures',
            'timeline_durable_append_wait_ms_total',
            'timeline_durable_append_wait_ms_max',
        )
        for index, row in enumerate(rows):
            for offset, field in enumerate(fields):
                row[field] = index + offset
        report = analyze_series(rows, policy)
        for field in fields:
            with self.subTest(field=field):
                observed = report['observations']['load'][field]
                load_rows = [row for row in rows if row['phase'] == 'load']
                self.assertEqual(observed['first'], load_rows[0][field])
                self.assertEqual(observed['last'], load_rows[-1][field])
                self.assertEqual(observed['delta'], len(load_rows) - 1)

    def test_working_set_rows_report_a_plateau_and_flags_folded_rows(self):
        rows, policy = fixture()
        for index, row in enumerate(rows):
            row['projection_rows'] = 512
            row['projection_folded_rows'] = 64 if row['phase'] == 'load' and index > 20 else 0
        report = analyze_series(rows, policy)
        self.assertEqual(report['working_set']['status'], 'bounded')
        self.assertEqual(report['working_set']['resident_rows_last'], 512)
        self.assertTrue(report['working_set']['folded_any'])
        # Folded rows are diagnostic only and never imply lost history.
        self.assertFalse(report['acceptance']['eligible'])
        self.assertIsNone(report['mem_reduction'])

        for row in rows:
            if row['phase'] == 'load':
                row['projection_rows'] = 256
        last = [row for row in rows if row['phase'] == 'load'][-1]
        last['projection_rows'] = 4096
        self.assertEqual(analyze_series(rows, policy)['working_set']['status'], 'growing')

    def test_working_set_is_unobserved_without_row_gauges(self):
        rows, policy = fixture()
        report = analyze_series(rows, policy)
        self.assertEqual(report['working_set']['status'], 'unobserved')
        self.assertIsNone(report['working_set']['resident_rows_first'])
        self.assertFalse(report['working_set']['folded_any'])
        self.assertNotIn('leak', report['working_set'])

    def test_bucket_allocation_is_bounded_for_sparse_extreme_ages(self):
        rows, policy = fixture()
        load = [row for row in rows if row['phase'] == 'load']
        load[-1]['t_seconds'] = 1e300
        for bucket_width in (4, 1e-300):
            with self.subTest(width=bucket_width):
                report = analyze_series(load, replace(policy, bucket_seconds=bucket_width))
                self.assertEqual(report['steady_load']['status'], 'insufficient_evidence')
                self.assertEqual(report['steady_load']['buckets'], [])


class RssValidationTests(unittest.TestCase):
    def test_rejects_ambiguous_numbers_and_unknown_fields(self):
        changes = [
            ('t_seconds', True), ('t_seconds', -1), ('t_seconds', float('inf')),
            ('rss_mib', True), ('rss_mib', 0), ('rss_mib', -1),
            ('rss_mib', float('nan')), ('rss_mib', 10**400), ('rss_mib', '28'),
            ('pid', True), ('pid', 0), ('pid', None), ('start_ticks', None),
            ('start_ticks', -1), ('start_ticks', 1.5), ('phase', 'warmup'),
            ('anon_mib', -1), ('hwm_mib', float('inf')), ('projection_encoded_bytes', True),
            ('token', 'do-not-echo'),
        ]
        for key, value in changes:
            rows, policy = fixture()
            rows[0][key] = value
            with self.subTest(key=key, value=repr(value)), self.assertRaises(ValueError):
                analyze_series(rows, policy)
        rows, policy = fixture()
        for invalid in ([], {}, None, [None], [rows[0]] * (MAX_SAMPLES + 1)):
            with self.subTest(type=type(invalid)), self.assertRaises(ValueError):
                analyze_series(invalid, policy)
        del rows[0]['rss_mib']
        with self.assertRaises(ValueError):
            analyze_series(rows, policy)

    def test_rejects_duplicate_time_phase_regression_and_process_replacement(self):
        for changes in ({'t_seconds': 0}, {'phase': 'load'}, {'pid': 424243},
                        {'start_ticks': 102}, {'pid': None, 'start_ticks': None}):
            rows, policy = fixture()
            rows[1].update(changes)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                analyze_series(rows, policy)

    def test_time_order_uses_the_same_decimal_semantics_as_bucketing(self):
        # Python sees this float as 1000000000000000128; the frozen JSON
        # decimal contract reads its shortest representation as ...0100.
        pair = (1_000_000_000_000_000_101, 1.0000000000000001e18)
        self.assertLess(*pair)
        rows, policy = fixture()
        rows = [{**rows[0], 't_seconds': time} for time in pair]
        with self.assertRaisesRegex(ValueError, '^invalid_rss_sample$'):
            analyze_series(rows, policy)
        # Both timestamps mean ...0100 under the decimal contract.
        rows[0]['t_seconds'] -= 1
        with self.assertRaisesRegex(ValueError, '^invalid_rss_sample$'):
            analyze_series(rows, policy)

    def test_policy_rejects_nonfinite_boolean_negative_and_zero_windows(self):
        for name in RssPolicy().to_dict():
            for value in (True, -1, None, '1', float('nan'), float('inf')):
                with self.subTest(name=name, value=value), self.assertRaises(ValueError):
                    RssPolicy(**{name: value})
            if name not in ('max_slope_mib_per_min', 'max_drift_mib'):
                with self.subTest(name=name, value=0), self.assertRaises(ValueError):
                    RssPolicy(**{name: 0})
        RssPolicy(max_slope_mib_per_min=0, max_drift_mib=0)


class RssImportTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix='rss-import-test-')
        self.addCleanup(self.temporary.cleanup)
        self.path = Path(self.temporary.name) / 'series'

    def test_jsonl_roundtrip_and_input_limits(self):
        rows, _ = fixture()
        self.path.write_text(''.join(json.dumps(row) + '\n' for row in rows))
        self.assertEqual(cli.read_jsonl(self.path), rows)
        with patch.object(cli, 'MAX_SAMPLES', 2), self.assertRaises(ValueError):
            cli.read_jsonl(self.path)
        self.path.write_bytes(b' ' * (MAX_LINE_BYTES + 1))
        with self.assertRaises(ValueError):
            cli.read_jsonl(self.path)

    def test_json_decoding_rejects_duplicate_keys_and_nonfinite_constants(self):
        for value in ('{"rss_mib": 28, "rss_mib": 30}', 'NaN', 'Infinity', '-Infinity'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                cli.decode(value)

    def test_legacy_groups_preserve_age_and_do_not_fabricate_identity_or_cooldown(self):
        self.path.write_text(
            'round,backend,daemon_age_s,rss_mib,hwm_mib,anon_mib,cpu_seconds\n'
            '1,rust,100,60,61,40,1\n'
            '2,node,2,200,201,180,2\n'
            '2,rust,5,37,38,15,1\n'
            '2,rust,10,39,40,17,2\n')
        rows = cli.read_legacy_csv(self.path, 'rust', 2)
        self.assertEqual([row['t_seconds'] for row in rows], [5, 10])
        self.assertEqual([row['rss_mib'] for row in rows], [37, 39])
        self.assertEqual(rows[0]['hwm_mib'], 38)
        self.assertEqual(rows[0]['anon_mib'], 15)
        self.assertTrue(all(row['pid'] is None and row['start_ticks'] is None
                            and row['phase'] == 'load' for row in rows))
        report = analyze_series(rows)
        self.assertFalse(report['assessment']['complete'])
        self.assertIsNone(report['recovery']['cooldown_tail_max_mib'])
        for backend, number in (('other', 2), ('rust', 0), ('rust', None), ('rust', True),
                                ('rust', 3)):
            with self.subTest(backend=backend, number=number), self.assertRaises(ValueError):
                cli.read_legacy_csv(self.path, backend, number)

    def test_bad_csv_headers_rows_and_unselected_oversized_input_are_rejected(self):
        header = 'round,backend,daemon_age_s,rss_mib,hwm_mib,anon_mib\n'
        inputs = ['wrong,header\n1,rust\n',
                  header.rstrip() + ',rss_mib\n1,rust,1,28,28,10,99\n',
                  header + '1,rust,1,28,28\n',
                  header + '1,rust,1,28,28,10,extra\n',
                  header + '1,rust,"unterminated,28,28,10\n',
                  header + '2,node,1,28,28,' + '1' * MAX_LINE_BYTES + '\n']
        for content in inputs:
            self.path.write_text(content)
            with self.subTest(content=content[:90]), self.assertRaises((ValueError, cli.csv.Error)):
                cli.read_legacy_csv(self.path, 'rust', 1)
        self.path.write_text(header + '2,node,1,28,28,' + '1' * MAX_LINE_BYTES + '\n')
        with self.assertRaisesRegex(ValueError, '^rss_input_limit$'):
            cli.read_legacy_csv(self.path, 'rust', 1)
        self.path.write_text(header + '2,node,1,28,28,10\n' * 3)
        with patch.object(cli, 'MAX_SAMPLES', 2), self.assertRaisesRegex(ValueError, '^rss_input_limit$'):
            cli.read_legacy_csv(self.path, 'rust', 1)

    def test_duplicate_legacy_times_cannot_be_analyzed(self):
        self.path.write_text('round,backend,daemon_age_s,rss_mib,hwm_mib,anon_mib\n'
                             '2,rust,5,37,38,15\n2,rust,5,39,40,17\n')
        with self.assertRaises(ValueError):
            analyze_series(cli.read_legacy_csv(self.path, 'rust', 2))


class RssCliTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix='rss-cli-test-')
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.env = isolated_env(self.root)
        self.input = self.root / 'series.jsonl'
        self.policy = self.root / 'policy.json'
        self.output = self.root / 'report.json'

    def invoke(self, *args, stdin=None, oracle=False):
        script = 'bench_daemon_rss_oracle.py' if oracle else 'bench_daemon_rss.py'
        return subprocess.run([sys.executable, '-B', str(SCRIPTS / script), *map(str, args)],
                              input=stdin, capture_output=True, text=True, timeout=30,
                              cwd=self.root, env=self.env)

    def write_fixture(self, name='stable_and_recovers'):
        rows, policy = fixture(name)
        self.input.write_text(''.join(json.dumps(row) + '\n' for row in rows))
        self.policy.write_text(json.dumps(policy.to_dict()))

    def test_cli_writes_report_and_completeness_exit_code(self):
        self.write_fixture()
        args = ('analyze', '--input', self.input, '--policy', self.policy, '--output', self.output)
        child = self.invoke(*args, '--require-complete')
        self.assertEqual(child.returncode, 0, child.stdout + child.stderr)
        report = json.loads(child.stdout)
        self.assertEqual(json.loads(self.output.read_text()), report)
        self.assertTrue(report['assessment']['passed'])
        assert_not_acceptance(self, report)
        self.write_fixture('retained_after_stop')
        child = self.invoke(*args, '--require-complete')
        self.assertEqual(child.returncode, 1)
        self.assertFalse(json.loads(child.stdout)['assessment']['passed'])
        self.assertEqual(self.invoke(*args).returncode, 0)
        self.assertEqual(sorted(p.name for p in self.root.iterdir() if 'report' in p.name), ['report.json'])

    def test_default_policy_cannot_be_bypassed_by_short_fixture(self):
        self.write_fixture()
        child = self.invoke('analyze', '--input', self.input, '--require-complete')
        self.assertEqual(child.returncode, 1)
        self.assertFalse(json.loads(child.stdout)['assessment']['complete'])

    def test_candidate_jsonl_real_process_preserves_ids(self):
        cases = [CASES[name] for name in ('stable_and_recovers', 'sustained_growth')]
        data = ''.join(json.dumps({k: case[k] for k in ('id', 'samples', 'policy')}) + '\n'
                       for case in cases)
        child = self.invoke('candidate', stdin=data)
        self.assertEqual(child.returncode, 0, child.stdout + child.stderr)
        replies = [json.loads(line) for line in child.stdout.splitlines()]
        self.assertEqual([item['id'] for item in replies], [case['id'] for case in cases])
        for item, case in zip(replies, cases):
            self.assertEqual(compare_case(case, item['report']), [])

    def test_invalid_cli_inputs_only_emit_fixed_error_and_preserve_existing_report(self):
        secret = 'SECRET-INPUT-MUST-NOT-APPEAR'
        self.output.write_text('previous-report')
        for body in (secret, 'NaN\n', '{}\n', '[1,2]\n',
                     '{"rss_mib":1,"rss_mib":2}\n', '"' + 'x' * MAX_LINE_BYTES + '"'):
            self.input.write_text(body)
            child = self.invoke('analyze', '--input', self.input, '--output', self.output)
            with self.subTest(body=body[:30]):
                self.assertEqual(child.returncode, 1)
                self.assertEqual(json.loads(child.stdout), {'schema_version': 1, 'error': 'rss_analysis_failed'})
                self.assertEqual(child.stderr, '')
                self.assertNotIn(secret, child.stdout)
                self.assertEqual(self.output.read_text(), 'previous-report')
        child = self.invoke('candidate', stdin=json.dumps({'id': secret, 'samples': []}) + '\n')
        self.assertEqual(child.returncode, 1)
        self.assertNotIn(secret, child.stdout + child.stderr)

    def test_invalid_policy_and_csv_errors_are_sanitized(self):
        self.write_fixture()
        for policy in ('{} ' + ' ' * MAX_LINE_BYTES, '{"min_idle_seconds":NaN}',
                       '{"unknown":1}', '{"max_gap_seconds":true}', '[]'):
            self.policy.write_text(policy)
            child = self.invoke('analyze', '--input', self.input, '--policy', self.policy)
            with self.subTest(policy=policy[:30]):
                self.assertEqual(child.returncode, 1)
                self.assertEqual(child.stderr, '')
                self.assertEqual(json.loads(child.stdout)['error'], 'rss_analysis_failed')
        self.input.write_text('round,backend,daemon_age_s,rss_mib,hwm_mib,anon_mib\n'
                              '1,rust,"unterminated,28,28,10\n')
        child = self.invoke('analyze', '--input', self.input, '--format', 'legacy-csv', '--round', 1)
        self.assertEqual(child.returncode, 1)
        self.assertEqual(child.stderr, '')
        self.assertEqual(json.loads(child.stdout)['error'], 'rss_analysis_failed')

    def test_legacy_cli_keeps_a_partial_report_ineligible(self):
        self.input.write_text('round,backend,daemon_age_s,rss_mib,hwm_mib,anon_mib\n'
                              '2,rust,6.7,37.14,37.14,14.74\n'
                              '2,rust,306.7,151.25,153.16,128.73\n')
        child = self.invoke('analyze', '--input', self.input, '--format', 'legacy-csv',
                            '--backend', 'rust', '--round', 2)
        self.assertEqual(child.returncode, 0, child.stdout + child.stderr)
        report = json.loads(child.stdout)
        self.assertAlmostEqual(report['phases']['load']['rss_delta_mib'], 114.11)
        self.assertAlmostEqual(report['observations']['load']['anon_mib']['delta'], 113.99)
        self.assertFalse(report['assessment']['complete'])
        assert_not_acceptance(self, report)

    def test_oracle_rejects_ambiguous_corpus_without_echoing_input(self):
        corpus = self.root / 'corpus.json'
        self.output.write_text('previous-report')
        for data in (b'{"cases": [], "cases": ["PRIVATE-INPUT"]}',
                     b'{"cases": [], "private": NaN}',
                     b'\xff', b'{"cases": []}'):
            corpus.write_bytes(data)
            child = self.invoke('--corpus', corpus, '--output', self.output, oracle=True)
            with self.subTest(data=data):
                self.assertEqual(child.returncode, 1)
                self.assertEqual(child.stderr, '')
                self.assertEqual(json.loads(child.stdout),
                                 {'schema_version': 1, 'error': 'rss_oracle_failed'})
                self.assertEqual(self.output.read_text(), 'previous-report')

    def test_independent_oracle_runs_actual_candidate_cli(self):
        child = self.invoke('--output', self.output, oracle=True)
        self.assertEqual(child.returncode, 0, child.stdout + child.stderr)
        report = json.loads(child.stdout)
        self.assertTrue(report['passed'])
        self.assertEqual(report['cases'], len(CASES))
        self.assertEqual(report['differences'], [])
        self.assertEqual(json.loads(self.output.read_text()), report)
        self.assertFalse(report['acceptance']['eligible'])


class RssOracleTests(unittest.TestCase):
    def test_decimal_reference_agrees_with_hand_computed_growth(self):
        metrics = reference_metrics(CASES['sustained_growth'])
        self.assertEqual(metrics['bucket_medians'], [40.75, 42.75, 45])
        self.assertEqual(metrics['slope_mib_per_min'], 31.875)
        self.assertEqual(metrics['drift_mib'], 4.25)

    def test_reference_large_time_offsets_do_not_cancel_or_change_global_precision(self):
        precision = getcontext().prec
        for offset in (10**10, 10**100, 10**300):
            case = copy.deepcopy(CASES['sustained_growth'])
            for row in case['samples']:
                row['t_seconds'] += offset
            with self.subTest(offset=offset):
                reference = reference_metrics(case)
                self.assertEqual(reference['slope_mib_per_min'], 31.875)
                self.assertEqual(reference['drift_mib'], 4.25)
                report = analyze_series(case['samples'], RssPolicy(**case['policy']))
                self.assertEqual(compare_case(case, report), [])
        self.assertEqual(getcontext().prec, precision)

    def test_oracle_corpus_read_is_bounded(self):
        with patch('bench_daemon_rss_oracle.MAX_CORPUS_BYTES', 10):
            with self.assertRaisesRegex(ValueError, '^rss_oracle_input_limit$'):
                run_oracle(CORPUS)

    def test_oracle_detects_numeric_verdict_and_acceptance_mutations(self):
        case = CASES['stable_and_recovers']
        rows, policy = fixture()
        report = analyze_series(rows, policy)
        report['steady_load']['slope_mib_per_min'] = 3
        report['assessment']['passed'] = False
        report['recovery']['cooldown_tail_max_mib'] = 100
        report['acceptance']['passed'] = True
        report['mem_reduction'] = 'invented'
        differences = compare_case(case, report)
        self.assertTrue({'slope_mib_per_min', 'assessment.passed', 'cooldown_tail_max_mib',
                         'acceptance', 'unmeasured_gain'} <= set(differences))

    def test_oracle_rejects_duplicate_ids_and_nonzero_candidate(self):
        with tempfile.TemporaryDirectory(prefix='rss-oracle-test-') as directory:
            path = Path(directory) / 'corpus.json'
            path.write_text(json.dumps({'cases': [CASES['stable_and_recovers']] * 2}))
            with self.assertRaises(ValueError):
                run_oracle(path)
        with patch('bench_daemon_rss_oracle.subprocess.run',
                   return_value=subprocess.CompletedProcess([], 3, stdout='', stderr='private')):
            with self.assertRaises(ValueError):
                run_oracle(CORPUS)


if __name__ == '__main__':
    unittest.main()
