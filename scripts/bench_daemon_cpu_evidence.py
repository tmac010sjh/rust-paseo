#!/usr/bin/env python3
"""Compact, allowlisted evidence for a single rp-4g run (never compute gains)."""

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path

from benchlib.cpu_report import count, summarize_benchmark
from benchlib.integrity import ERROR_CODES
from benchlib.model import BenchConfig, OPERATIONS


SCOPES = ('daemon_idle', 'daemon_load', 'daemon_tree_clock', 'daemon_tree', 'provider_load',
          'driver_load', 'cli_children', 'cli_collector', 'cli_cold_children', 'kernel_load')
CHECKS = ('tree_clock_complete', 'provider_samples_complete', 'process_accounting_complete',
          'first_events_valid', 'whole_run_streams_intact', 'provider_sources_healthy',
          'subscriptions_drained', 'reconnect_history_complete', 'full_window_streams')
THRESHOLDS = ('persistent_each_operation_p99_lt_50ms', 'idle_rss_lt_35mib', 'cli_cold_p99_lt_15ms')


TREE_ISSUES = {'process_appeared', 'process_disappeared', 'counter_regressed',
               'root_identity_missing', 'incomplete_snapshot', 'sample_not_recorded',
               'root_identity_unavailable', 'tree_accounting_failed'}


def issue_counts(issues, allowed):
    # Some early-failure paths return a list of codes rather than a Counter.
    if isinstance(issues, list):
        issues = Counter(issues)
    if not isinstance(issues, dict):
        raise ValueError('invalid_issue_counts')
    result = Counter()
    for key, value in issues.items():
        if count(value) is None:
            raise ValueError('missing_issue_count')
        result[key if key in allowed else 'other'] += value
    return result


def tail_evidence(doc, row):
    cfg = row['config']
    tail = doc.get('stream_tail', {})
    diagnostics = doc.get('stream_diagnostics', {})
    whole = diagnostics.get('whole_run', {})
    sources = tail.get('final_source_emitted', {})
    replay = doc.get('reconnect_history', {})
    total = 0
    intact = 0
    errors = Counter()
    for i in range(cfg['connections']):
        key, agent = str(i), i % cfg['agents']
        final = count(sources.get(str(agent)))
        sub = diagnostics.get('by_subscription', {}).get(key, {})
        errors.update(issue_counts(sub.get('error_codes', {}), ERROR_CODES))
        measured = row['streams']['by_connection'][key]
        if (final and measured is not None and final >= measured and sub.get('agent') == agent
                and sub.get('first_seq') == 1 and sub.get('error_codes') == {}
                and count(sub.get('events')) == count(sub.get('last_seq')) == final
                and count(whole.get('by_connection', {}).get(key)) == final
                and count(tail.get('final_subscription_seq', {}).get(key)) == final
                and count(tail.get('pending_client_events', {}).get(key)) == 0):
            intact += 1
        total += final or 0
    valid = (tail.get('provider_sources_stopped') is True
             and tail.get('all_subscription_events_drained') is True
             and count(tail.get('completed_subscriptions')) == intact == cfg['connections']
             and count(whole.get('events')) == total
             and all(count(whole.get(k)) == 0 for k in ('gaps', 'duplicates', 'out_of_order',
                                                        'invalid', 'errors'))
             and replay.get('passed') is True and replay.get('business_deltas') == sources.get('0')
             and (count(replay.get('pages')) or 0) > 0)
    return {'verified': valid, 'intact_subscriptions': intact, 'whole_events': count(whole.get('events')),
            'whole_error_codes': dict(errors),
            'replayed_source_0': count(replay.get('business_deltas')), 'pages': count(replay.get('pages'))}


def evidence(doc):
    if 'results' in doc:
        raise ValueError('expected_individual_run')
    row = summarize_benchmark(doc)['results'][0]
    streams = row['streams']
    counts = list(streams['by_connection'].values())
    tail = tail_evidence(doc, row)
    drain_events = count(doc['streams'].get('request_drain_events'))
    resources = {k: row['resources'][k] or {} for k in SCOPES}
    scope_fields = ('complete', 'cpu_mean_pct', 'observed_cpu_pct', 'user_cpu_mean_pct',
                    'system_cpu_mean_pct', 'window_seconds', 'rss_mean_mib', 'rss_max_mib',
                    'vmhwm_mib', 'missing_samples', 'invocations', 'accounted_invocations',
                    'failed_invocations', 'timed_out_invocations', 'cancelled_invocations',
                    'cancelled_during_acquire', 'collection_errors')
    sampled = doc.get('resources', {}).get('daemon_tree') or {}
    accounting = all(scope.get('complete') is True and scope.get('cpu_mean_pct') is not None
                     for scope in resources.values())
    for scope, family in (('cli_children', 'cli'), ('cli_cold_children', 'cold_start')):
        child = resources[scope]
        accounting &= (child.get('kernel_usage_matches') is True
                       and child.get('workload_successful') is True
                       and all(child.get(field) in (None, 0) for field in (
                           'failed_invocations', 'timed_out_invocations', 'cancelled_invocations',
                           'cancelled_during_acquire', 'collection_errors'))
                       and child.get('accounted_invocations') == child.get('invocations')
                       == row['requests'][family]['offered'])
    accounting &= resources['cli_collector'].get('invocations') == row['requests']['cli']['offered']
    clock_window = resources['daemon_tree_clock'].get('window_seconds')
    accounting &= clock_window is not None and clock_window >= row['config']['duration']
    acceptance = doc.get('acceptance', {})
    original = acceptance.get('checks', {})
    def below(value, bound):
        return value is not None and value < bound

    measured = {
        'persistent_each_operation_p99_lt_50ms': all(
            below(row['requests'][f'persistent.{op}']['p99_ms'], 50) for op in OPERATIONS),
        'idle_rss_lt_35mib': below(resources['daemon_idle'].get('rss_max_mib'), 35),
        'cli_cold_p99_lt_15ms': below(row['requests']['cold_start']['p99_ms'], 15),
    }
    thresholds = {k: measured[k] and acceptance.get('threshold_checks', {}).get(k) is True
                  for k in THRESHOLDS}
    checks = {**row['full_traffic_checks'], 'standard_config': row['config'] == BenchConfig().to_dict(),
              'separate_request_drain': (drain_events is not None and streams['events'] is not None
                                         and tail['whole_events'] is not None
                                         and len(counts) + streams['events'] + drain_events
                                         <= tail['whole_events']),
              'tail_cross_checked': tail['verified'], 'accounting_complete': accounting,
              'all_cpu_gates': all(original.get(k) is True for k in CHECKS),
              'unprofiled': 'profile' not in doc, 'eligible': acceptance.get('eligible') is True,
              'thresholds_passed': all(thresholds.values()) and row['source_acceptance_passed']}
    return {'backend': row['backend'], 'duration_s': row['config']['duration'],
            'elapsed_s': row['elapsed_seconds'], 'offered_rps': row['offered_rps'],
            'throughput_rps': row['throughput_rps'], 'requests': row['requests'],
            'streams': {**{k: streams[k] for k in ('events', 'gaps', 'duplicates', 'out_of_order',
                                                  'invalid', 'errors')},
                        'request_drain_events': drain_events,
                        'min_per_connection': min(counts) if None not in counts else None,
                        'max_per_connection': max(counts) if None not in counts else None, **tail},
            'scopes': {key: {field: scope.get(field) for field in scope_fields
                             if field in scope and (field == 'cpu_mean_pct' or scope[field] is not None)}
                       for key, scope in resources.items()},
            'sampled_tree_issues': dict(issue_counts(sampled.get('issues', {}), TREE_ISSUES)),
            'lifecycle': row['lifecycle'], 'thresholds': thresholds, 'checks': checks,
            'comparison_ready': all(checks.values())}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('inputs', type=Path, nargs='+')
    args = parser.parse_args()
    results = []
    try:
        for path in args.inputs:
            data = path.read_bytes()
            results.append({'sha256': hashlib.sha256(data).hexdigest(), **evidence(json.loads(data))})
    except (OSError, KeyError, ValueError, TypeError, AttributeError, OverflowError):
        print(json.dumps({'error': 'invalid_single_run_report'}))
        return 2
    print(json.dumps(results, allow_nan=False, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
