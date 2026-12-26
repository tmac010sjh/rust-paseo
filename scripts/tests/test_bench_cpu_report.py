"""Historical CPU summaries must reject reduced or incomplete benchmark traffic."""

import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bench_daemon_cpu_oracle import CORPUS
from benchlib.cpu import account_trace
from benchlib.cpu_report import REQUIRED_CHECKS, scheduled_arrivals, summarize_benchmark
from benchlib.model import BenchConfig, OPERATIONS
from benchlib.tree_clock import clock_report

CLI = Path(__file__).resolve().parents[1] / 'bench_daemon_cpu.py'


def request(offered):
    return {'offered': offered, 'succeeded': offered, 'errors': 0, 'timeouts': 0,
            'overload': 0, 'latency': {'p99_ms': 12.5}, 'samples_truncated': False}


def benchmark(backend='rust'):
    config = BenchConfig()
    requests = {'persistent': request(15000), 'cli': request(6000), 'cold_start': request(20)}
    for family, offered in (('persistent', 3750), ('cli', 1500)):
        for operation in OPERATIONS:
            requests[f'{family}.{operation}'] = request(offered)
    resource = {'cpu_mean_pct': 35.27, 'rss_max_mib': 153.4, 'vmhwm_mib': 153.5,
                'samples': 6001, 'missing_samples': 0}
    return {
        'schema_version': 1, 'backend': backend, 'measurement_kind': 'paseo_release_benchmark',
        'config': config.to_dict(), 'round': 1, 'complete': True,
        'elapsed_seconds': 300.0, 'throughput_rps': 70.0, 'offered_rps': 70.0,
        'requests': requests,
        'streams': {'events': 300000, 'by_connection': {str(i): 6000 for i in range(50)},
                    'by_agent': {str(i): 30000 for i in range(10)},
                    'gaps': 0, 'duplicates': 0, 'out_of_order': 0, 'invalid': 0, 'errors': 0},
        'resources': {key: copy.deepcopy(resource) for key in ('daemon_idle', 'daemon_load', 'driver_load')},
        'self_test_passed': True,
        'acceptance': {'passed': True, 'checks': {key: True for key in REQUIRED_CHECKS}},
        'lifecycle': {'owned_daemon_reaped': True, 'temporary_root_removed': True},
    }


def sampled_tree():
    cases = json.loads(CORPUS.read_text())['cases']
    trace = next(c['trace'] for c in cases if c['id'] == 'stable-multicore')
    return {**account_trace(trace)['daemon_tree'], 'samples': len(trace['snapshots']),
            'missing_samples': 0}


def only_result(source):
    return summarize_benchmark(source)['results'][0]


class HistoricalCpuReportTests(unittest.TestCase):
    def assert_incomplete(self, source, check):
        result = only_result(source)
        self.assertFalse(result['full_traffic_verified'])
        self.assertFalse(result['full_traffic_checks'][check])
        return result

    def test_full_traffic_keeps_each_operation_cpu_rss_and_unknown_tree(self):
        source = benchmark()
        source['resources']['driver_load']['cpu_mean_pct'] = 13.3
        report = summarize_benchmark(source)
        result = report['results'][0]
        self.assertTrue(result['full_traffic_verified'])
        self.assertEqual(result['resources']['daemon_load']['cpu_mean_pct'], 35.27)
        self.assertEqual(result['resources']['driver_load']['cpu_mean_pct'], 13.3)
        self.assertEqual(result['resources']['daemon_load']['vmhwm_mib'], 153.5)
        self.assertIsNone(result['resources']['daemon_tree'])
        self.assertIsNone(result['resources']['cli_children'])
        for family in ('persistent', 'cli'):
            for operation in OPERATIONS:
                self.assertEqual(result['requests'][f'{family}.{operation}']['p99_ms'], 12.5)
        self.assertFalse(report['acceptance']['eligible'])
        self.assertIsNone(report['perf_gain'])
        self.assertIsNone(report['mem_reduction'])

    def test_tree_summary_keeps_sampled_scope_split_cpu_and_simultaneous_rss(self):
        source = benchmark()
        tree = source['resources']['daemon_tree'] = sampled_tree()
        report = summarize_benchmark(source)
        scope = report['results'][0]['resources']['daemon_tree']
        for key in ('coverage', 'user_seconds', 'system_seconds', 'rss_peak_bytes'):
            self.assertEqual(scope[key], tree[key])
        self.assertEqual(scope['user_cpu_seconds'], tree['user_seconds'])
        self.assertEqual(scope['system_cpu_seconds'], tree['system_seconds'])
        self.assertEqual(scope['rss_max_mib'], 36)
        self.assertIsNone(scope['vmhwm_mib'])
        self.assertEqual(report['summary']['rust']['sampled_daemon_tree_cpu_pct'], 300)
        self.assertEqual(report['summary']['rust']['daemon_cpu_pct'], 35.27)
        self.assertFalse(report['acceptance']['eligible'])

    def test_inherited_tree_summary_is_disjoint_from_sampled_tree(self):
        first, second = benchmark(), benchmark()
        second['round'] = 2
        document = {'schema_version': 1, 'complete': True, 'results': [first, second]}
        for row in document['results']:
            row['resources']['daemon_tree'] = sampled_tree()
            seconds = row['round'] * 90
            row['resources']['daemon_tree_clock'] = clock_report(
                {'task_clock_ns': 0, 'enabled_ns': 0, 'running_ns': 0, 'wall_ns': 1},
                {'task_clock_ns': seconds * 10**9, 'enabled_ns': seconds * 10**9,
                 'running_ns': seconds * 10**9, 'wall_ns': 300 * 10**9 + 1})
        report = summarize_benchmark(document)
        self.assertEqual(report['summary']['rust']['full_daemon_tree_cpu_pct'], 45)
        self.assertEqual(report['summary']['rust']['sampled_daemon_tree_cpu_pct'], 300)
        for bad in (None, {'cpu_mean_pct': 61}, {'before': None}, {'missing_samples': 1}):
            clock = second['resources']['daemon_tree_clock']
            second['resources']['daemon_tree_clock'] = {**clock, **bad} if bad else None
            summary = summarize_benchmark(document)['summary']['rust']
            self.assertIsNone(summary['full_daemon_tree_cpu_pct'])
            self.assertEqual(summary['sampled_daemon_tree_cpu_pct'], 300)
            second['resources']['daemon_tree_clock'] = clock

    def test_incomplete_tree_never_enters_median_or_erases_observed_cpu(self):
        first, second = benchmark(), benchmark()
        first['resources']['daemon_tree'] = sampled_tree()
        second['round'] = 2
        document = {'schema_version': 1, 'complete': True, 'results': [first, second]}
        key = 'sampled_daemon_tree_cpu_pct'
        self.assertIsNone(summarize_benchmark(document)['summary']['rust'][key])
        for update in ({'complete': False}, {'missing_samples': 1}, {'samples': 1},
                       {'coverage': 'must-not-appear'}, {'coverage': None}):
            with self.subTest(update=update):
                second['resources']['daemon_tree'] = {**sampled_tree(), **update}
                report = summarize_benchmark(document)
                scope = report['results'][1]['resources']['daemon_tree']
                self.assertIsNone(scope['cpu_mean_pct'])
                self.assertEqual(scope['observed_cpu_pct'], 300)
                self.assertIsNone(report['summary']['rust'][key])
                self.assertNotIn('must-not-appear', json.dumps(report))

    def test_three_round_medians_keep_failed_round_and_never_calculate_gains(self):
        rows = []
        for index, cpu in enumerate((40, 30, 5), 1):
            row = benchmark()
            row['round'] = index
            row['resources']['daemon_load']['cpu_mean_pct'] = cpu
            if index == 3:
                row['streams']['errors'] = 5
                row['self_test_passed'] = False
            rows.append(row)
        report = summarize_benchmark({'schema_version': 1, 'complete': True, 'results': rows})
        self.assertEqual(len(report['results']), 3)
        self.assertEqual(report['summary']['rust']['daemon_cpu_pct'], 30)
        self.assertFalse(report['summary']['rust']['all_rounds_full_traffic'])
        self.assertIsNone(report['perf_gain'])

    def test_single_round_is_diagnostic_even_if_full_traffic(self):
        report = summarize_benchmark(benchmark())
        self.assertEqual(report['summary']['rust']['rounds'], 1)
        self.assertTrue(report['summary']['rust']['all_rounds_full_traffic'])
        self.assertFalse(report['acceptance']['eligible'])
        self.assertIsNone(report['perf_gain'])

    def test_failure_retains_timeouts_and_success_only_p99(self):
        source = benchmark('node')
        for bucket in ('cli', 'cli.logs'):
            source['requests'][bucket]['succeeded'] -= 1
            source['requests'][bucket]['timeouts'] += 1
        source['self_test_passed'] = False
        source['acceptance']['checks']['no_request_failures'] = False
        result = self.assert_incomplete(source, 'requests_intact')
        self.assertEqual(result['requests']['cli.logs']['timeouts'], 1)
        self.assertEqual(result['requests']['cli.logs']['p99_ms'], 12.5)

    def test_reduced_arrivals_and_operation_redistribution_are_detected(self):
        source = benchmark()
        for bucket in ('cli', 'cli.logs'):
            source['requests'][bucket]['offered'] -= 1
            source['requests'][bucket]['succeeded'] -= 1
        self.assert_incomplete(source, 'scheduled_arrivals_match')
        source = benchmark()
        for key in ('offered', 'succeeded'):
            source['requests']['persistent.logs'][key] -= 1
            source['requests']['persistent.inspect'][key] += 1
        result = self.assert_incomplete(source, 'scheduled_arrivals_match')
        self.assertTrue(result['full_traffic_checks']['request_totals_match'])

    def test_family_and_operation_counts_cannot_disagree(self):
        source = benchmark()
        source['requests']['persistent']['offered'] -= 1
        self.assert_incomplete(source, 'request_totals_match')

    def test_truncated_latency_samples_and_missing_operation_cannot_pass(self):
        source = benchmark()
        source['requests']['cli.logs']['samples_truncated'] = True
        self.assert_incomplete(source, 'requests_intact')
        source = benchmark()
        del source['requests']['persistent.inspect']
        self.assert_incomplete(source, 'requests_intact')

    def test_lost_stream_tail_cannot_use_legacy_ninety_percent_allowance(self):
        source = benchmark()
        source['streams']['by_connection']['0'] = 5999
        source['streams']['by_agent']['0'] -= 1
        source['streams']['events'] -= 1
        self.assert_incomplete(source, 'full_window_streams')

    def test_missing_connection_and_inconsistent_agent_and_total_stream_counts(self):
        for mode in ('connection', 'agent', 'total'):
            with self.subTest(mode=mode):
                source = benchmark()
                if mode == 'connection':
                    del source['streams']['by_connection']['5']
                elif mode == 'agent':
                    source['streams']['by_agent']['5'] -= 1
                else:
                    source['streams']['events'] -= 1
                self.assert_incomplete(source, 'full_window_streams')

    def test_missing_resource_metrics_never_become_zero_or_valid_cpu(self):
        for scope in ('daemon_idle', 'daemon_load', 'driver_load'):
            for metric in ('cpu_mean_pct', 'rss_max_mib', 'vmhwm_mib', 'samples', 'missing_samples'):
                with self.subTest(scope=scope, metric=metric):
                    source = benchmark()
                    del source['resources'][scope][metric]
                    result = self.assert_incomplete(source, 'resource_samples_complete')
                    self.assertIsNone(result['resources'][scope][metric])
        source = benchmark()
        del source['resources']['daemon_load']['cpu_mean_pct']
        self.assertIsNone(summarize_benchmark(source)['summary']['rust']['daemon_cpu_pct'])

    def test_failure_markers_cleanups_and_completeness_are_required(self):
        for mode in ('source_check_missing', 'source_check_false', 'self_test', 'cleanup', 'complete'):
            with self.subTest(mode=mode):
                source = benchmark()
                check = 'source_integrity_passed'
                if mode == 'source_check_missing':
                    del source['acceptance']['checks']['streams_intact']
                elif mode == 'source_check_false':
                    source['acceptance']['checks']['streams_intact'] = False
                elif mode == 'self_test':
                    source['self_test_passed'] = False
                elif mode == 'cleanup':
                    source['lifecycle']['temporary_root_removed'] = False
                    check = 'owned_processes_cleaned'
                else:
                    del source['complete']
                    check = 'report_complete'
                self.assert_incomplete(source, check)

    def test_unknown_throughput_and_incorrect_denominator_are_not_full_traffic(self):
        for metric, value in (('throughput_rps', None), ('throughput_rps', 71),
                              ('offered_rps', None), ('offered_rps', 69),
                              ('elapsed_seconds', 299), ('elapsed_seconds', None)):
            with self.subTest(metric=metric, value=value):
                source = benchmark()
                source[metric] = value
                self.assert_incomplete(source, 'rates_consistent')

    def test_full_config_required_and_threshold_failure_stays_separate(self):
        for key, value in (('duration', 299), ('connections', 49), ('short_rate', 19),
                           ('stream_hz', 19), ('timeout', 3), ('max_inflight', 512)):
            source = benchmark()
            source['config'][key] = value
            with self.subTest(key=key):
                self.assert_incomplete(source, 'full_config')
        source = benchmark('node')
        source['acceptance']['passed'] = False
        source['acceptance']['threshold_checks'] = {'persistent_each_operation_p99_lt_50ms': False}
        result = only_result(source)
        self.assertTrue(result['full_traffic_verified'])
        self.assertFalse(result['source_acceptance_passed'])
        source['backend'] = 'fixture'
        self.assert_incomplete(source, 'real_backend')

    def test_invalid_schema_duplicates_and_nonfinite_metrics_rejected(self):
        for mode in ('schema', 'row_schema', 'duplicate', 'config', 'nan', 'bool', 'negative'):
            with self.subTest(mode=mode):
                source = benchmark()
                if mode == 'schema':
                    source['schema_version'] = True
                elif mode == 'row_schema':
                    source['schema_version'] = 2
                    source = {'schema_version': 1, 'complete': True, 'results': [source]}
                elif mode == 'duplicate':
                    source = {'schema_version': 1, 'complete': True, 'results': [source, copy.deepcopy(source)]}
                elif mode == 'config':
                    del source['config']['timeout']
                elif mode == 'nan':
                    source['resources']['daemon_load']['cpu_mean_pct'] = float('nan')
                elif mode == 'bool':
                    source['requests']['cli']['offered'] = True
                else:
                    source['resources']['daemon_load']['rss_max_mib'] = -1
                with self.assertRaises(ValueError):
                    summarize_benchmark(source)

    def test_sample_flags_are_typed_and_never_echo_arbitrary_input(self):
        source = benchmark()
        source['requests']['cli']['samples_truncated'] = 'must-not-appear'
        with self.assertRaisesRegex(ValueError, '^invalid_benchmark_sample_flag$'):
            summarize_benchmark(source)

    def test_output_uses_allowlisted_fields_and_omits_arbitrary_text(self):
        source = benchmark()
        source['environment'] = {'secret': 'must-not-appear'}
        source['requests']['cli']['error_codes'] = {'must-not-appear': 0}
        source['resources']['scope'] = 'must-not-appear'
        source['streams']['by_connection']['must-not-appear'] = 0
        output = json.dumps(summarize_benchmark(source))
        self.assertNotIn('must-not-appear', output)

    def test_schedule_formula_matches_explicit_uneven_open_loop_arrivals(self):
        config = BenchConfig(duration=2.15, request_rate=1.3, short_rate=2.3, connections=11, agents=3)
        expected = {family: {op: 0 for op in OPERATIONS} for family in ('persistent', 'cli')}
        for index in range(config.connections):
            iteration = 0
            while (index / config.connections + iteration) / config.request_rate < config.duration:
                expected['persistent'][OPERATIONS[(index + iteration) % 4]] += 1
                iteration += 1
        iteration = 0
        while iteration / config.short_rate < config.duration:
            expected['cli'][OPERATIONS[iteration % 4]] += 1
            iteration += 1
        self.assertEqual(scheduled_arrivals(config), expected)


class CpuCliTests(unittest.TestCase):
    def run_cli(self, *args, input_text=None):
        return subprocess.run([sys.executable, '-B', str(CLI), *args], input=input_text,
                              capture_output=True, text=True, timeout=10, check=False)

    def test_summarize_cli_atomically_writes_diagnostic_json(self):
        with tempfile.TemporaryDirectory(prefix='rp-4g-summary-') as tmp:
            source, output = Path(tmp) / 'source.json', Path(tmp) / 'out' / 'report.json'
            source.write_text(json.dumps(benchmark()))
            result = self.run_cli('summarize', '--input', str(source), '--output', str(output))
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout), json.loads(output.read_text()))
            self.assertFalse(output.with_suffix('.json.tmp').exists())
            self.assertFalse(json.loads(result.stdout)['acceptance']['eligible'])

    def test_invalid_json_and_malformed_shapes_emit_only_fixed_error(self):
        for content in ('must-not-appear', '[]', '{}', '{"schema_version":1,"results":[null]}'):
            with self.subTest(content=content), tempfile.TemporaryDirectory(prefix='rp-4g-invalid-') as tmp:
                source = Path(tmp) / 'must-not-appear.json'
                source.write_text(content)
                result = self.run_cli('summarize', '--input', str(source))
                self.assertEqual(result.returncode, 2)
                self.assertEqual(result.stdout, '')
                self.assertEqual(json.loads(result.stderr), {'error': 'invalid_cpu_input_or_io'})
                self.assertNotIn('must-not-appear', result.stderr)

    def test_candidate_does_not_leak_bad_input_or_raw_stat(self):
        result = self.run_cli('candidate', input_text='{"id":"must-not-appear","trace":null}\n')
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, '')
        self.assertEqual(json.loads(result.stderr), {'error': 'invalid_cpu_input_or_io'})


if __name__ == '__main__':
    unittest.main()
