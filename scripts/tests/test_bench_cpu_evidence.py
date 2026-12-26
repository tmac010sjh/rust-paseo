"""Cross-check single-run evidence without relaxing the underlying CLI gates."""

import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from bench_daemon_cpu_evidence import CHECKS, THRESHOLDS, evidence
from benchlib.tree_clock import clock_report
from test_bench_cpu_report import benchmark, sampled_tree


def full():
    doc = benchmark()
    doc['acceptance'].update(eligible=True, threshold_checks=dict.fromkeys(THRESHOLDS, True))
    doc['acceptance']['checks'].update(dict.fromkeys(CHECKS, True))
    scopes = doc['resources']
    for scope in scopes.values():
        scope.update(complete=True)
    scopes['daemon_idle']['rss_max_mib'] = 18
    scopes['daemon_tree'] = sampled_tree()
    scopes['daemon_tree_clock'] = clock_report(
        dict.fromkeys(('task_clock_ns', 'enabled_ns', 'running_ns', 'wall_ns'), 0),
        dict(task_clock_ns=120*10**9, enabled_ns=120*10**9, running_ns=120*10**9, wall_ns=300*10**9))
    for name in ('provider_load', 'kernel_load', 'cli_children', 'cli_cold_children', 'cli_collector'):
        n = 20 if name == 'cli_cold_children' else 6000
        scopes[name] = dict(complete=True, cpu_mean_pct=8, kernel_usage_matches=True,
                            workload_successful=True, invocations=n, accounted_invocations=n)
    doc['streams']['request_drain_events'] = 0
    counts = {str(i): 6102 for i in range(50)}
    doc['stream_tail'] = dict(provider_sources_stopped=True, all_subscription_events_drained=True,
                              completed_subscriptions=50, final_subscription_seq=counts.copy(),
                              pending_client_events=dict.fromkeys(counts, 0),
                              final_source_emitted={str(i): 6102 for i in range(10)})
    doc['stream_diagnostics'] = {
        'whole_run': dict(doc['streams'], by_connection=counts, events=305100),
        'by_subscription': {str(i): dict(agent=i % 10, events=6102, last_seq=6102, first_seq=1,
                                         error_codes={}) for i in range(50)}}
    doc['reconnect_history'] = dict(passed=True, pages=24, business_deltas=6102, agent='private-id')
    return doc


class EvidenceTests(unittest.TestCase):
    def test_independent_ledgers_and_no_identifier_or_gain(self):
        view = evidence(full())
        self.assertTrue(view['comparison_ready'], view['checks'])
        self.assertEqual(view['scopes']['daemon_tree_clock']['cpu_mean_pct'], 40)
        self.assertEqual(view['scopes']['daemon_tree']['cpu_mean_pct'], 300)
        self.assertNotIn('private-id', json.dumps(view))
        self.assertNotIn('perf_gain', view)

    def test_window_shortage_survives_successful_drain(self):
        doc = full()
        doc['streams']['by_connection'].update({'0': 5999, '10': 6001})
        view = evidence(doc)
        self.assertTrue(view['streams']['verified'])
        self.assertFalse(view['checks']['full_window_streams'])
        self.assertFalse(view['comparison_ready'])

    def test_reaped_cancelled_cli_cannot_pass_by_claiming_workload_success(self):
        for key in ('cli_children', 'cli_cold_children'):
            doc = full()
            self.assertNotIn('cancelled_invocations', evidence(doc)['scopes'][key])
            doc['resources'][key]['cancelled_invocations'] = 1
            view = evidence(doc)
            self.assertEqual(view['scopes'][key]['cancelled_invocations'], 1)
            self.assertTrue(view['scopes'][key]['complete'])
            self.assertFalse(view['checks']['accounting_complete'])
            self.assertFalse(view['comparison_ready'])

    def test_acquisition_cancellation_is_separate_from_reaped_cancellations(self):
        doc = full()
        self.assertNotIn('cancelled_during_acquire', evidence(doc)['scopes']['cli_children'])
        doc['resources']['cli_children'].update(cancelled_during_acquire=2, cancelled_invocations=0)
        view = evidence(doc)
        self.assertEqual(view['scopes']['cli_children']['cancelled_during_acquire'], 2)
        self.assertEqual(view['scopes']['cli_children']['cancelled_invocations'], 0)
        self.assertFalse(view['comparison_ready'])

    def test_tail_failures_are_checked_even_if_original_gate_says_success(self):
        for field, key, val in [('final_subscription_seq', '24', 6101),
                                ('pending_client_events', '18', 1), ('final_source_emitted', '9', 6103)]:
            doc = full()
            doc['stream_tail'][field][key] = val
            self.assertFalse(evidence(doc)['comparison_ready'], field)
        doc = full()
        doc['reconnect_history']['business_deltas'] -= 1
        self.assertFalse(evidence(doc)['checks']['tail_cross_checked'])

    def test_diagnostic_threshold_and_missing_ledger_excluded(self):
        doc = full()
        doc['profile'] = {}
        self.assertFalse(evidence(doc)['comparison_ready'])
        doc = full()
        del doc['streams']['request_drain_events']
        self.assertFalse(evidence(doc)['comparison_ready'])
        doc = full()
        del doc['acceptance']['threshold_checks'][THRESHOLDS[0]]
        self.assertFalse(evidence(doc)['comparison_ready'])
        for key in ('daemon_tree_clock', 'cli_collector', 'cli_children', 'provider_load'):
            doc = full()
            del doc['resources'][key]
            self.assertFalse(evidence(doc)['checks']['accounting_complete'], key)

    def test_issue_breakdown_does_not_export_unknown_error_text(self):
        doc = full()
        doc['resources']['daemon_tree'].update(complete=False, cpu_mean_pct=None,
            issues={'process_appeared': 1, 'private/path': 2, 'another_private_message': 1})
        doc['resources']['cli_children']['collection_errors'] = 1
        subs = doc['stream_diagnostics']['by_subscription']
        subs['3']['error_codes'] = {'stream_timeout': 4}
        subs['9']['error_codes'] = {'stream_timeout': 2, 'private/path': 2}
        view = evidence(doc)
        self.assertFalse(view['comparison_ready'])
        self.assertEqual(view['sampled_tree_issues'], {'process_appeared': 1, 'other': 3})
        self.assertEqual(view['streams']['whole_error_codes'], {'stream_timeout': 6, 'other': 2})
        self.assertEqual(view['scopes']['cli_children']['collection_errors'], 1)
        self.assertNotIn('private', json.dumps(view))
        doc['resources']['daemon_tree']['issues'] = ['root_identity_unavailable']
        self.assertEqual(evidence(doc)['sampled_tree_issues'], {'root_identity_unavailable': 1})

    def test_positive_threshold_flags_cannot_hide_failing_metrics(self):
        for field, limit in [('persistent.workspace_ls', 50), ('cold_start', 15)]:
            doc = full()
            doc['requests'][field]['latency']['p99_ms'] = limit
            self.assertFalse(evidence(doc)['checks']['thresholds_passed'])
        doc = full()
        doc['resources']['daemon_idle']['rss_max_mib'] = 35
        self.assertFalse(evidence(doc)['comparison_ready'])

    def test_request_drain_must_fit_between_first_events_and_whole_total(self):
        doc = full()
        doc['streams']['request_drain_events'] = 5050
        self.assertTrue(evidence(doc)['comparison_ready'])
        doc['streams']['request_drain_events'] += 1
        self.assertFalse(evidence(doc)['checks']['separate_request_drain'])

    def test_partial_or_cancelled_cli_remains_visible(self):
        doc = full()
        doc['requests']['cli.logs'].update(timeouts=1, succeeded=1499)
        doc['resources']['cli_children'].update(complete=False, cpu_mean_pct=None, observed_cpu_pct=4)
        view = evidence(doc)
        self.assertFalse(view['comparison_ready'])
        self.assertEqual(view['requests']['cli.logs']['timeouts'], 1)
        self.assertIsNone(view['scopes']['cli_children']['cpu_mean_pct'])
        self.assertEqual(view['scopes']['cli_children']['observed_cpu_pct'], 4)
