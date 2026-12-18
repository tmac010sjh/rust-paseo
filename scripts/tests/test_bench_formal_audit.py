"""Independent audit mutations use synthetic offline results, never performance data."""
import contextlib
import copy
import hashlib
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bench_audit_stream_integrity import FROZEN, FROZEN_FILES, OPERATIONS, audit_report, distribution, main, verify_artifacts


def request_bucket(offered):
    return {
        'offered': offered, 'succeeded': offered, 'errors': 0, 'timeouts': 0,
        'overload': 0, 'error_codes': {}, 'samples_truncated': False,
        'latency': {'p50_ms': 1., 'p99_ms': 1., 'max_ms': 1.},
        'service': {'p50_ms': 1., 'p99_ms': 1., 'max_ms': 1.},
        'latency_samples_ms': [1.] * offered, 'service_samples_ms': [1.] * offered,
    }


def stream_stats(per_subscription):
    return {'events': 50 * per_subscription,
            'by_connection': {str(i): per_subscription for i in range(50)},
            'by_agent': {str(i): 5 * per_subscription for i in range(10)},
            **{k: 0 for k in ('gaps', 'duplicates', 'out_of_order', 'invalid', 'errors')}}


def healthy_row(backend, round_index):
    # Synthetic 300-second fixture for auditor tests only, not a measured daemon.
    source = {'healthy': True, 'process_alive': True, 'thread_alive': True,
              'phase': 'emitting', 'emitted': 6100, 'state_age_ms': 999., 'error_code': None}
    request_counts = {'persistent': 15000, 'cli': 6000, 'cold_start': 20}
    request_counts.update({f'{family}.{op}': n for family, n in
                          (('persistent', 3750), ('cli', 1500)) for op in OPERATIONS})
    return {
        'backend': backend, 'round': round_index, 'config': dict(FROZEN),
        'measurement_kind': 'paseo_release_benchmark', 'elapsed_seconds': 300.01,
        'offered_rps': 70., 'throughput_rps': 21000 / 300.01,
        'self_test_passed': True,
        'requests': {k: request_bucket(n) for k, n in request_counts.items()},
        'streams': stream_stats(6000),
        'stream_diagnostics': {
            'startup_ready': True, 'whole_run': stream_stats(6120),
            'by_subscription': {str(i): {'agent': i % 10, 'events': 6120,
                'first_seq': 1, 'first_event_after_ms': 110., 'last_seq': 6120,
                'error_codes': {}} for i in range(50)},
            'by_agent': {str(i): {'source': dict(source), 'classification': 'healthy',
                'subscriptions': list(range(i, 50, 10)), 'subscriptions_with_events': 5}
                for i in range(10)},
        },
        'acceptance': {'eligible': True, 'passed': True, 'checks': {
            'no_request_failures': True, 'all_connections_streaming': True, 'streams_intact': True,
            'resource_samples_complete': True, 'daemon_alive': True, 'first_events_valid': True,
            'whole_run_streams_intact': True, 'provider_sources_healthy': True,
            'release_artifacts_unchanged': True,
        }, 'threshold_checks': {'persistent_each_operation_p99_lt_50ms': True,
                               'idle_rss_lt_35mib': True, 'cli_cold_p99_lt_15ms': True}},
        'resources': {scope: {'samples': 40, 'missing_samples': 0, 'rss_max_mib': 10.}
                      for scope in ('daemon_idle', 'daemon_load', 'driver_load')},
        'target': {'release_artifacts_unchanged': True, 'peer_sha256': 'peer',
            'active_provider_processes': 10, 'active_provider_threads': 10,
            'provider_sources_healthy': True, 'provider_source_failures': {},
            'binary_layout': 'single_file' if backend == 'rust' else 'separate_release_roles',
            'release_artifacts_sha256': {'paseo-daemon': 'binary', 'rust-paseo': 'binary'}
                                        if backend == 'rust' else {}},
        'lifecycle': {'owned_daemon_reaped': True, 'temporary_root_removed': True},
    }


class FormalAuditTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.base = {'complete': True, 'acceptance': {'eligible': True, 'passed': True},
                    'results': [healthy_row(b, r) for r in range(1, 4) for b in ('node', 'rust')]}
        cls.manifest = {'frozen_config': dict(FROZEN), 'rounds': 3, 'order': ['node', 'rust'],
                        'fingerprints': {'single_file_binary_sha256': 'binary', 'files_sha256': {
                            'scripts/fixtures/bench_pi_peer.py': 'peer'}}}

    def setUp(self):
        # Only the first row needs mutable independent storage in most mutations.
        self.report = {**self.base, 'results': [copy.deepcopy(self.base['results'][0]),
                                               *self.base['results'][1:]]}
        self.row = self.report['results'][0]

    def audit(self):
        return audit_report(self.report, self.manifest, {'test_fingerprints_unchanged': True})

    def fail_node(self, *checks):
        for k in checks:
            self.row['acceptance']['checks'][k] = False
        self.row['self_test_passed'] = self.row['acceptance']['passed'] = False
        self.report['acceptance'] = {'eligible': True, 'passed': False}
        self.report['perf_gain'] = self.report['mem_reduction'] = None

    def test_six_complete_windows_pass_without_equating_periodic_source_snapshot_to_last_seq(self):
        result = self.audit()
        self.assertTrue(result['evidence_consistent'])
        self.assertTrue(result['complete_six_300_second_targets'])
        self.assertTrue(result['formal_acceptance_passed'])
        self.assertEqual(result['results'][0]['by_agent']['5']['source']['emitted'], 6100)
        self.assertEqual(result['results'][0]['by_subscription']['5']['last_seq'], 6120)

    def test_interrupted_checkpoint_cannot_be_counted_as_complete(self):
        self.report.update(complete=False, results=[self.row])
        result = self.audit()
        self.assertTrue(result['evidence_consistent'])
        self.assertFalse(result['complete_six_300_second_targets'])
        self.assertFalse(result['formal_acceptance_passed'])

    def test_duplicating_or_reordering_rounds_is_rejected(self):
        self.report['results'][1] = self.row
        result = self.audit()
        self.assertFalse(result['evidence_checks']['serial_order_is_valid_prefix'])
        self.assertFalse(result['formal_acceptance_passed'])

    def test_missing_subscription_cannot_hide_in_aggregate_totals(self):
        del self.row['stream_diagnostics']['by_subscription']['45']
        result = self.audit()
        self.assertFalse(result['evidence_consistent'])
        self.assertFalse(result['results'][0]['evidence_checks']['fifty_subscriptions'])

    def test_wrong_agent_identity_and_wrong_aggregate_counts_are_rejected(self):
        self.row['stream_diagnostics']['by_subscription']['5']['agent'] = True
        self.row['streams']['by_agent']['5'] += 1
        checks = self.audit()['results'][0]['evidence_checks']
        self.assertFalse(checks['subscription_counts_reconcile'])
        self.assertFalse(checks['measurement_counts_reconcile'])

    def test_sequence_loss_cannot_hide_behind_zero_error_counters(self):
        self.row['stream_diagnostics']['by_subscription']['5']['last_seq'] += 1
        result = self.audit()
        self.assertFalse(result['results'][0]['evidence_checks']['zero_error_sequence_summaries_match'])
        self.assertFalse(result['formal_acceptance_passed'])

    def test_late_first_event_cannot_hide_behind_startup_ready(self):
        self.row['stream_diagnostics']['by_subscription']['5']['first_event_after_ms'] = 2000.01
        result = self.audit()
        self.assertFalse(result['results'][0]['stream_checks']['first_seq_one_within_deadline'])
        self.assertFalse(result['evidence_consistent'])

    def test_request_timeout_is_a_consistent_failed_complete_run_with_no_gains(self):
        for k in ('persistent', 'persistent.logs'):
            b = self.row['requests'][k]
            b.update(succeeded=b['succeeded'] - 1, timeouts=1, error_codes={'timeout': 1})
            b['latency_samples_ms'].pop()
            b['service_samples_ms'].pop()
        self.row['throughput_rps'] = sum(
            self.row['requests'][k]['succeeded'] for k in ('persistent', 'cli')) / self.row['elapsed_seconds']
        self.fail_node('no_request_failures')
        result = self.audit()
        self.assertTrue(result['evidence_consistent'])
        self.assertTrue(result['complete_six_300_second_targets'])
        self.assertTrue(result['all_streams_passed'])
        self.assertFalse(result['all_requests_passed'])
        self.assertFalse(result['formal_acceptance_passed'])

    def test_delivery_failure_is_distinct_from_dead_fixture_and_preserves_failed_subscription(self):
        diag = self.row['stream_diagnostics']
        for stats, new_count in ((self.row['streams'], 900), (diag['whole_run'], 1000)):
            lost = stats['by_connection']['5'] - new_count
            stats['by_connection']['5'] -= lost
            stats['by_agent']['5'] -= lost
            stats['events'] -= lost
            stats['errors'] = 1
        diag['by_subscription']['5'].update(events=1000, last_seq=1000, error_codes={'stream_timeout': 1})
        diag['by_agent']['5']['classification'] = 'delivery_failure'
        self.fail_node('all_connections_streaming', 'streams_intact', 'whole_run_streams_intact')
        result = self.audit()
        self.assertTrue(result['evidence_consistent'])
        self.assertFalse(result['all_streams_passed'])
        self.assertEqual(result['results'][0]['by_agent']['5']['classification'], 'delivery_failure')
        self.assertEqual(result['results'][0]['by_subscription']['5']['measurement_events'], 900)
        self.assertTrue(result['results'][0]['stream_checks']['ten_live_emitting_sources'])
        # A dead source changes attribution even if the daemon process is still alive.
        diag['by_agent']['5']['source'].update(healthy=False, thread_alive=False,
            phase='failed', error_code='invalid_stream_epoch')
        diag['by_agent']['5']['classification'] = 'fixture_failure'
        self.row['target'].update(active_provider_threads=9, provider_sources_healthy=False,
                                 provider_source_failures={'5': 'invalid_stream_epoch'})
        self.fail_node('provider_sources_healthy')
        result = self.audit()
        self.assertTrue(result['evidence_consistent'])
        self.assertEqual(result['results'][0]['by_agent']['5']['classification'], 'fixture_failure')
        self.assertFalse(result['results'][0]['stream_checks']['ten_live_emitting_sources'])

    def test_missing_source_evidence_stays_unknown_in_redacted_output(self):
        self.row['stream_diagnostics']['by_agent']['5'].update(
            source={'phase': 'unknown', 'healthy': None, 'emitted': None,
                    'error_code': 'peer_evidence_unavailable'}, classification='unresolved')
        self.row['target']['provider_sources_healthy'] = False
        self.fail_node('provider_sources_healthy')
        result = self.audit()
        source = result['results'][0]['by_agent']['5']
        self.assertIsNone(source['source']['healthy'])
        self.assertIsNone(source['source']['thread_alive'])
        self.assertEqual(source['classification'], 'unresolved')
        self.assertFalse(result['formal_acceptance_passed'])

    def test_source_staleness_is_not_hidden_by_healthy_flag(self):
        self.row['stream_diagnostics']['by_agent']['5']['source']['state_age_ms'] = 2001
        self.assertFalse(self.audit()['results'][0]['stream_checks']['ten_live_emitting_sources'])

    def test_recovered_source_does_not_erase_a_historical_health_failure(self):
        self.row['target'].update(provider_sources_healthy=False,
                                 provider_source_failures={'5': 'peer_source_unhealthy'})
        self.fail_node('provider_sources_healthy')
        result = self.audit()
        agent = result['results'][0]['by_agent']['5']
        self.assertTrue(agent['source']['healthy'])
        self.assertTrue(agent['source']['thread_alive'])
        self.assertTrue(agent['source_health_failed_during_run'])
        self.assertEqual(agent['historical_source_error_code'], 'peer_source_unhealthy')
        self.assertFalse(result['formal_acceptance_passed'])
        self.assertTrue(result['evidence_consistent'])
        self.assertIsNone(result['results'][0]['by_agent']['4']['historical_source_error_code'])

    def test_raw_success_samples_and_percentile_tampering_are_detected(self):
        self.row['requests']['cli']['latency']['p99_ms'] = .5
        self.assertFalse(self.audit()['results'][0]['evidence_checks']['success_samples_and_percentiles_match'])
        self.row['requests']['cli']['latency']['p99_ms'] = 1.
        self.row['requests']['cli']['latency_samples_ms'].pop()
        self.assertFalse(self.audit()['results'][0]['evidence_checks']['success_samples_and_percentiles_match'])

    def test_success_after_deadline_cannot_hide_in_valid_samples_and_percentiles(self):
        for key in ('persistent', 'persistent.logs'):
            bucket = self.row['requests'][key]
            for family in ('latency', 'service'):
                bucket[family + '_samples_ms'][-1] = 2000.001
                bucket[family] = distribution(bucket[family + '_samples_ms'])
        result = self.audit()
        checks = result['results'][0]['evidence_checks']
        self.assertTrue(checks['success_samples_and_percentiles_match'])
        self.assertFalse(checks['successful_samples_within_deadline'])
        self.assertFalse(result['evidence_consistent'])
        self.assertFalse(result['formal_acceptance_passed'])

    def test_rates_cannot_hide_failures_or_use_the_wrong_measurement_window(self):
        for field in ('offered_rps', 'throughput_rps'):
            original = self.row[field]
            self.row[field] *= 2
            result = self.audit()
            self.assertFalse(result['results'][0]['evidence_checks']['rates_match_counts_and_window'])
            self.assertFalse(result['formal_acceptance_passed'])
            self.row[field] = original

    def test_measurement_events_cannot_exceed_the_same_subscriptions_whole_run(self):
        self.row['streams'] = stream_stats(7000)
        result = self.audit()
        self.assertFalse(result['results'][0]['evidence_checks']['measurement_is_subset_of_whole_run'])
        self.assertFalse(result['formal_acceptance_passed'])

    def test_request_error_codes_must_reconcile_with_failure_kinds(self):
        for k in ('persistent', 'persistent.logs'):
            b = self.row['requests'][k]
            b.update(succeeded=b['succeeded'] - 1, timeouts=1, error_codes={'request_failed': 1})
            b['latency_samples_ms'].pop()
            b['service_samples_ms'].pop()
        self.fail_node('no_request_failures')
        result = self.audit()
        self.assertFalse(result['results'][0]['evidence_checks']['request_error_codes_reconcile'])
        self.assertFalse(result['evidence_consistent'])

    def test_negative_error_counts_cannot_cancel_each_other(self):
        self.row['requests']['cli']['error_codes'] = {'timeout': -1, 'request_failed': 1}
        result = self.audit()
        self.assertFalse(result['results'][0]['evidence_checks']['request_error_codes_reconcile'])
        self.assertFalse(result['formal_acceptance_passed'])

    def test_operation_error_codes_must_sum_to_the_family_error_codes(self):
        for k, error in (('persistent', 'first_failure'), ('persistent.logs', 'second_failure')):
            b = self.row['requests'][k]
            b.update(succeeded=b['succeeded'] - 1, errors=1, error_codes={error: 1})
            b['latency_samples_ms'].pop()
            b['service_samples_ms'].pop()
        self.fail_node('no_request_failures')
        result = self.audit()
        self.assertTrue(result['results'][0]['evidence_checks']['request_error_codes_reconcile'])
        self.assertFalse(result['results'][0]['evidence_checks']['operation_error_codes_reconcile'])
        self.assertFalse(result['evidence_consistent'])

    def test_service_samples_cannot_exceed_scheduled_arrival_latency(self):
        b = self.row['requests']['cli']
        b['service_samples_ms'] = [2.] * b['succeeded']
        b['service'] = {'p50_ms': 2., 'p99_ms': 2., 'max_ms': 2.}
        result = self.audit()
        self.assertFalse(result['results'][0]['evidence_checks']['success_samples_and_percentiles_match'])
        self.assertFalse(result['formal_acceptance_passed'])

    def test_operation_counts_must_reconcile_even_when_family_total_is_valid(self):
        self.row['requests']['persistent.logs']['offered'] -= 1
        self.row['requests']['persistent.logs']['succeeded'] -= 1
        result = self.audit()['results'][0]
        self.assertTrue(result['evidence_checks']['request_counts_reconcile'])
        self.assertFalse(result['evidence_checks']['operation_counts_reconcile'])

    def test_node_numeric_thresholds_are_informative_and_do_not_replace_rust_thresholds(self):
        self.row['resources']['daemon_idle']['rss_max_mib'] = 250.
        self.row['acceptance']['threshold_checks']['idle_rss_lt_35mib'] = False
        self.row['acceptance']['passed'] = False
        result = self.audit()
        self.assertTrue(result['evidence_consistent'])
        self.assertTrue(result['formal_acceptance_passed'])

    def test_failed_integrity_cannot_publish_gains(self):
        self.row['target']['provider_sources_healthy'] = False
        self.fail_node('provider_sources_healthy')
        self.report['perf_gain'] = '999x'
        result = self.audit()
        self.assertFalse(result['evidence_checks']['failed_integrity_has_no_gains'])
        self.assertFalse(result['formal_acceptance_passed'])

    def test_output_does_not_copy_arbitrary_exception_text_or_source_fields(self):
        secret = 'token=private; /home/secret'
        self.row['stream_diagnostics']['by_subscription']['5']['error_codes'][secret] = 1
        self.row['stream_diagnostics']['by_agent']['5']['source']['error_code'] = secret
        self.row['stream_diagnostics']['by_agent']['5']['source']['unexpected'] = secret
        self.row['requests']['cli']['error_codes'][secret] = 1
        self.row['target']['provider_source_failures']['5'] = secret
        self.row['environment'] = {'token': secret}
        rendered = json.dumps(self.audit())
        self.assertNotIn(secret, rendered)
        self.assertIn('unrecognized_error', rendered)

    def test_fingerprint_drift_and_missing_exit_record_fail_without_rewriting_sources(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report, peer, binary = (root / p for p in ('report.json', 'peer.py', 'binary'))
            for p in (report, binary, *(root / name for name in FROZEN_FILES)):
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text(p.name)
            peer = root / 'scripts/fixtures/bench_pi_peer.py'
            sha = lambda p: hashlib.sha256(p.read_bytes()).hexdigest()
            manifest = {'fingerprints': {'single_file_binary_sha256': sha(binary),
                        'files_sha256': {name: sha(root / name) for name in FROZEN_FILES}}}
            exit_record = {'fingerprints_unchanged': True, 'report_sha256': sha(report)}
            self.assertTrue(all(verify_artifacts(report, manifest, exit_record, binary, root).values()))
            truncated = copy.deepcopy(manifest)
            del truncated['fingerprints']['files_sha256']['Cargo.lock']
            self.assertFalse(verify_artifacts(report, truncated, exit_record, binary, root)['frozen_file_set_complete'])
            peer.write_text('changed')
            checks = verify_artifacts(report, manifest, {}, binary, root)
            self.assertFalse(checks['frozen_files_unchanged'])
            self.assertFalse(checks['runner_exit_record_present'])
            self.assertFalse(checks['runner_report_hash_matches'])
            self.assertEqual(report.read_text(), 'report.json')

    def test_cli_runner_status_must_agree_with_complete_report(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report, manifest, exit_record, output = (root / n for n in
                ('report.json', 'manifest.json', 'exit.json', 'audit.json'))
            report.write_text(json.dumps(self.report))
            manifest.write_text(json.dumps(self.manifest))
            args = ['--report', str(report), '--manifest', str(manifest),
                    '--exit-record', str(exit_record), '--binary', str(root / 'binary'),
                    '--output', str(output)]
            for status, expected in ((0, 0), (1, 1)):
                exit_record.write_text(json.dumps({'exit_code': status}))
                with patch('bench_audit_stream_integrity.verify_artifacts', return_value={'files_match': True}), \
                     contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(main(args), expected)
                audit = json.loads(output.read_text())
                self.assertIs(audit['artifact_checks']['runner_exit_status_matches_report'], status == 0)
                self.assertIs(audit['formal_acceptance_passed'], status == 0)

    def test_duplicate_json_keys_in_any_audit_input_are_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report, manifest, exit_record = (root / n for n in ('report.json', 'manifest.json', 'exit.json'))
            report.write_text('{"complete":false,"complete":true}')
            manifest.write_text(json.dumps(self.manifest))
            exit_record.write_text(json.dumps({'exit_code': 1}))
            output = root / 'audit.json'
            args = ['--report', str(report), '--manifest', str(manifest),
                    '--exit-record', str(exit_record), '--binary', str(root / 'binary'),
                    '--output', str(output)]
            for path, content in (
                (report, '{"complete":false,"complete":true}'),
                (manifest, '{"frozen_config":{},"rounds":3,"rounds":2}'),
                (exit_record, '{"exit_code":0,"exit_code":1}'),
            ):
                path.write_text(content)
                stdout = io.StringIO()
                with contextlib.redirect_stdout(stdout):
                    self.assertEqual(main(args), 1)
                self.assertEqual(json.loads(stdout.getvalue()),
                                 {'schema_version': 1, 'error': 'audit_input_invalid'})
                self.assertFalse(output.exists())

    def test_cli_input_failure_is_redacted_and_does_not_overwrite_raw_report(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report, manifest = root / 'report.json', root / 'manifest.json'
            report.write_text(json.dumps(self.report))
            manifest.write_text(json.dumps(self.manifest))
            args = ['--report', str(report), '--manifest', str(manifest),
                    '--exit-record', str(root / 'missing.json'), '--binary', str(root / 'missing-binary'),
                    '--output', str(report)]
            before = report.read_bytes()
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                code = main(args)
            self.assertEqual(code, 1)
            self.assertEqual(json.loads(output.getvalue())['error'], 'audit_input_invalid')
            self.assertEqual(report.read_bytes(), before)
            # A distinct path to the same inode must not bypass read-only evidence.
            linked = root / 'hardlink.json'
            linked.hardlink_to(report)
            args[-1] = str(linked)
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                self.assertEqual(main(args), 1)
            self.assertEqual(json.loads(output.getvalue())['error'], 'audit_input_invalid')
            self.assertEqual(report.read_bytes(), before)


if __name__ == '__main__':
    unittest.main()
