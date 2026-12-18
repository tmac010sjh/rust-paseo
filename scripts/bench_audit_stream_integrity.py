#!/usr/bin/env python3
"""Read-only audit of rp-4e frozen stream benchmarks; no daemon/model calls.

PRD: docs/prd/rp-4e-formal-audit.md. A consistent failed benchmark is still a
failure. Partial checkpoints never count as a complete three-pair rerun.
"""
import argparse
from collections import Counter
import hashlib
import json
import math
from pathlib import Path
import sys

FROZEN = {
    'duration': 300, 'warmup': 5, 'idle_seconds': 2, 'connections': 50,
    'short_rate': 20, 'request_rate': 1, 'agents': 10, 'stream_hz': 20,
    'payload_bytes': 128, 'timeout': 2, 'max_inflight': 256, 'cold_runs': 20,
}
OPERATIONS = ('logs', 'inspect', 'project_ls', 'workspace_ls')
COUNTERS = ('offered', 'succeeded', 'errors', 'timeouts', 'overload')
STREAM_ERRORS = ('gaps', 'duplicates', 'out_of_order', 'invalid', 'errors')
CODES = frozenset({
    'first_event_timeout', 'first_sequence_not_one', 'invalid_stream_record',
    'stream_gap', 'stream_duplicate', 'stream_out_of_order', 'stream_timeout',
    'stream_read_failed', 'invalid_stream_event', 'unexpected_stream_agent',
    'provider_stream_ended', 'invalid_stream_item', 'unexpected_provider_item',
    'stream_queue_full', 'invalid_provider_delta', 'timeline_invalidated',
    'session_read_failed', 'session_closed', 'invalid_stream_epoch',
    'peer_output_failed', 'peer_source_unhealthy', 'peer_evidence_unavailable',
    'peer_not_emitting', 'timeout', 'request_failed', 'overload',
})
RESOURCE_FIELDS = ('samples', 'missing_samples', 'rss_mean_mib', 'rss_max_mib',
                   'vmhwm_mib', 'cpu_mean_pct', 'cpu_peak_pct')
FROZEN_FILES = frozenset({
    'scripts/bench_high_concurrency.py', 'scripts/bench_node_target.mjs',
    'scripts/fixtures/bench_pi_peer.py', 'docs/prd/rp-4e-stream-integrity.md',
    'Cargo.lock', 'Cargo.toml',
})


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate_json_key')
        result[key] = value
    return result


def number(value):
    return value if type(value) in (int, float) and math.isfinite(value) else None


def count(value):
    return type(value) is int and value >= 0


def flag(value):
    return value if type(value) is bool else None


def codes(values):
    result = Counter()
    for code, value in values.items():
        if count(value):
            result[code if code in CODES else 'unrecognized_error'] += value
    return dict(result)


def frozen(config):
    return config == FROZEN and all(number(v) is not None for v in config.values())


def distribution(samples):
    ordered = sorted(samples)
    return {label: ordered[math.ceil(len(ordered) * p) - 1] if ordered else None
            for label, p in (('p50_ms', .5), ('p99_ms', .99), ('max_ms', 1))}


def valid_samples(bucket):
    for family in ('latency', 'service'):
        values = bucket.get(family + '_samples_ms', [])
        if (not isinstance(values, list) or len(values) != bucket.get('succeeded')
                or any(number(v) is None or v < 0 for v in values)):
            return False
        if bucket.get(family) != distribution(values):
            return False
    return bucket.get('samples_truncated') is False and all(
        service <= latency for service, latency in
        zip(bucket['service_samples_ms'], bucket['latency_samples_ms']))


def valid_request_errors(bucket):
    errors = bucket.get('error_codes', {})
    return (isinstance(errors, dict) and all(count(v) for v in errors.values())
            and all(count(bucket.get(k)) for k in ('errors', 'timeouts', 'overload'))
            and sum(errors.values()) == sum(bucket[k] for k in ('errors', 'timeouts', 'overload'))
            and errors.get('timeout', 0) == bucket['timeouts']
            and errors.get('overload', 0) == bucket['overload'])


def tally(stats, connections, agents):
    by_connection, by_agent = stats.get('by_connection', {}), stats.get('by_agent', {})
    return (set(by_connection) == connections and set(by_agent) == agents
            and all(count(v) for v in (*by_connection.values(), *by_agent.values()))
            and count(stats.get('events')) and stats['events'] == sum(by_connection.values())
            and all(by_agent[str(a)] == sum(by_connection[str(i)]
                    for i in range(a, 50, 10)) for a in range(10)))


def classification(source, failed):
    if source.get('healthy') is False:
        return 'fixture_failure'
    if failed and source.get('healthy') is True and (number(source.get('emitted')) or 0) > 0:
        return 'delivery_failure'
    if failed:
        return 'unresolved'
    return 'healthy' if source.get('healthy') is True else 'unresolved'


def audit_row(row, fingerprints):
    """Recompute gates from counters; expose only whitelisted numeric evidence."""
    diag = row.get('stream_diagnostics', {})
    subscriptions, agents = diag.get('by_subscription', {}), diag.get('by_agent', {})
    streams, whole = row.get('streams', {}), diag.get('whole_run', {})
    requests, target = row.get('requests', {}), row.get('target', {})
    connections, agent_keys = {str(i) for i in range(50)}, {str(i) for i in range(10)}
    expected_requests = {'persistent': 15000, 'cli': 6000, 'cold_start': 20}
    expected_requests.update({f'{family}.{op}': total // 4
                             for family, total in (('persistent', 15000), ('cli', 6000))
                             for op in OPERATIONS})
    request_counters = set(requests) == set(expected_requests) and all(
        all(count(bucket.get(k)) for k in COUNTERS)
        and bucket['offered'] == sum(bucket[k] for k in COUNTERS[1:])
        for bucket in requests.values())
    no_request_failures = bool(requests) and all(
        bucket.get('offered') == bucket.get('succeeded')
        and all(bucket.get(k) == 0 for k in ('errors', 'timeouts', 'overload'))
        and bucket.get('samples_truncated') is False for bucket in requests.values())
    request_errors = bool(requests) and all(valid_request_errors(b) for b in requests.values())
    checks = {
        'frozen_config': frozen(row.get('config', {})),
        'fifty_subscriptions': set(subscriptions) == connections,
        'ten_agents': set(agents) == agent_keys,
        'measurement_counts_reconcile': tally(streams, connections, agent_keys),
        'whole_run_counts_reconcile': tally(whole, connections, agent_keys),
        'subscription_counts_reconcile': set(subscriptions) == connections and all(
            whole.get('by_connection', {}).get(i) == s.get('events')
            and type(s.get('agent')) is int and s['agent'] == int(i) % 10
            and count(s.get('events')) for i, s in subscriptions.items()),
        'whole_run_error_counts_reconcile': count(whole.get('errors')) and whole['errors'] == sum(
            sum(v for v in s.get('error_codes', {}).values() if count(v)) for s in subscriptions.values()),
        'five_subscriptions_per_agent': set(agents) == agent_keys and all(
            a.get('subscriptions') == list(range(int(i), 50, 10))
            and a.get('subscriptions_with_events') == sum(
                subscriptions.get(str(j), {}).get('first_seq') is not None
                for j in range(int(i), 50, 10)) for i, a in agents.items()),
        'source_classifications_match': set(agents) == agent_keys and all(
            a.get('classification') == classification(a.get('source', {}), any(
                subscriptions.get(str(j), {}).get('error_codes') for j in range(int(i), 50, 10)))
            for i, a in agents.items()),
        'request_counts_reconcile': request_counters,
        'request_error_codes_reconcile': request_errors,
        'operation_error_codes_reconcile': request_errors and request_counters and all(
            Counter(requests[family].get('error_codes', {})) == sum(
                (Counter(requests[f'{family}.{op}'].get('error_codes', {})) for op in OPERATIONS), Counter())
            for family in ('persistent', 'cli')),
        'offered_counts_match_frozen_schedule': set(requests) == set(expected_requests) and all(
            requests[k].get('offered') == total for k, total in expected_requests.items()),
        'operation_counts_reconcile': request_counters and all(
            requests[family][k] == sum(requests[f'{family}.{op}'][k] for op in OPERATIONS)
            for family in ('persistent', 'cli') for k in COUNTERS),
        'success_samples_and_percentiles_match': bool(requests) and all(
            valid_samples(bucket) for bucket in requests.values()),
    }
    checks['measurement_is_subset_of_whole_run'] = (
        checks['measurement_counts_reconcile'] and checks['whole_run_counts_reconcile']
        and all(streams['by_connection'][i] <= whole['by_connection'][i] for i in connections)
        and all(count(streams.get(k)) and count(whole.get(k)) and streams[k] <= whole[k]
                for k in STREAM_ERRORS))
    first_valid = set(subscriptions) == connections and all(
        type(s.get('first_seq')) is int and s['first_seq'] == 1
        and number(s.get('first_event_after_ms')) is not None
        and 0 <= s['first_event_after_ms'] <= 2000 for s in subscriptions.values())
    zero_stream_errors = bool(streams) and bool(whole) and all(
        type(s.get(k)) is int and s[k] == 0 for s in (streams, whole) for k in STREAM_ERRORS)
    checks['zero_error_sequence_summaries_match'] = (not zero_stream_errors or (
        set(subscriptions) == connections and all(
            type(s.get('first_seq')) is int and s['first_seq'] == 1
            and count(s.get('last_seq')) and s['last_seq'] == s.get('events')
            for s in subscriptions.values())))
    source_health = set(agents) == agent_keys and all(
        a.get('source', {}).get('healthy') is True
        and a['source'].get('process_alive') is True and a['source'].get('thread_alive') is True
        and a['source'].get('phase') == 'emitting' and not a['source'].get('error_code')
        and number(a['source'].get('state_age_ms')) is not None
        and 0 <= a['source']['state_age_ms'] <= 2000
        and count(a['source'].get('emitted')) and a['source']['emitted'] >= 5400
        for a in agents.values())
    stream_checks = {
        'first_seq_one_within_deadline': first_valid and diag.get('startup_ready') is True,
        'whole_run_sequences_conserved': set(subscriptions) == connections and all(
            count(s.get('last_seq')) and s['last_seq'] == s.get('events')
            and not s.get('error_codes') for s in subscriptions.values()),
        'measurement_minimum_5400_per_subscription': checks['measurement_counts_reconcile'] and all(
            v >= 5400 for v in streams['by_connection'].values()),
        'zero_stream_errors': zero_stream_errors,
        'ten_live_emitting_sources': source_health and target.get('active_provider_processes') == 10
            and target.get('active_provider_threads') == 10 and target.get('provider_sources_healthy') is True
            and target.get('provider_source_failures') == {},
    }
    acceptance = row.get('acceptance', {})
    reported = acceptance.get('checks', {})
    resources = row.get('resources', {})
    samples_complete = all(
        count(resources.get(scope, {}).get('samples')) and resources[scope]['samples'] >= 2
        and resources[scope].get('missing_samples') == 0 for scope in ('daemon_idle', 'daemon_load'))
    thresholds = {
        'persistent_each_operation_p99_lt_50ms': all(
            number(requests.get(f'persistent.{op}', {}).get('latency', {}).get('p99_ms')) is not None
            and requests[f'persistent.{op}']['latency']['p99_ms'] < 50 for op in OPERATIONS),
        'idle_rss_lt_35mib': number(resources.get('daemon_idle', {}).get('rss_max_mib')) is not None
            and resources['daemon_idle']['rss_max_mib'] < 35,
        'cli_cold_p99_lt_15ms': number(requests.get('cold_start', {}).get('latency', {}).get('p99_ms')) is not None
            and requests['cold_start']['latency']['p99_ms'] < 15,
    }
    completed = (not row.get('error') and number(row.get('elapsed_seconds')) is not None
                 and row['elapsed_seconds'] >= 300 and checks['frozen_config']
                 and row.get('measurement_kind') == 'paseo_release_benchmark')
    if not row.get('error'):
        checks['successful_samples_within_deadline'] = checks['success_samples_and_percentiles_match'] and all(
            sample <= FROZEN['timeout'] * 1000 for bucket in requests.values()
            for sample in bucket['latency_samples_ms'])
        elapsed, offered, throughput = (number(row.get(k)) for k in
                                        ('elapsed_seconds', 'offered_rps', 'throughput_rps'))
        checks['rates_match_counts_and_window'] = (request_counters and elapsed is not None and elapsed > 0
            and offered is not None and throughput is not None
            and math.isclose(offered, sum(requests[k]['offered'] for k in ('persistent', 'cli')) / 300,
                             rel_tol=1e-12, abs_tol=1e-12)
            and math.isclose(throughput, sum(requests[k]['succeeded'] for k in ('persistent', 'cli')) / elapsed,
                             rel_tol=1e-12, abs_tol=1e-12))
        independently_known = {
            'no_request_failures': no_request_failures,
            'all_connections_streaming': stream_checks['measurement_minimum_5400_per_subscription'],
            'streams_intact': bool(streams) and all(streams.get(k) == 0 for k in STREAM_ERRORS),
            'resource_samples_complete': samples_complete,
            'first_events_valid': first_valid and diag.get('startup_ready') is True,
            'whole_run_streams_intact': bool(whole) and all(whole.get(k) == 0 for k in STREAM_ERRORS),
        }
        checks['reported_gates_match_counters'] = all(reported.get(k) is v
                                                      for k, v in independently_known.items())
        checks['reported_thresholds_match_metrics'] = acceptance.get('threshold_checks') == thresholds
        checks['self_test_matches_reported_checks'] = bool(reported) and row.get('self_test_passed') is all(reported.values())
        checks['acceptance_matches_gates'] = (acceptance.get('eligible') is completed
            and acceptance.get('passed') is (completed and all(reported.values()) and all(thresholds.values())))
    peer_hash = fingerprints.get('files_sha256', {}).get('scripts/fixtures/bench_pi_peer.py')
    artifact_ok = (target.get('release_artifacts_unchanged') is True and peer_hash is not None
                   and target.get('peer_sha256') == peer_hash)
    if row.get('backend') == 'rust':
        artifact_ok = (artifact_ok and target.get('binary_layout') == 'single_file'
            and set(target.get('release_artifacts_sha256', {})) == {'paseo-daemon', 'rust-paseo'}
            and set(target['release_artifacts_sha256'].values()) == {fingerprints.get('single_file_binary_sha256')})
    lifecycle = row.get('lifecycle', {})
    cleanup = all(lifecycle.get(k) is True for k in ('owned_daemon_reaped', 'temporary_root_removed'))
    integrity = (all(checks.values()) and all(stream_checks.values()) and no_request_failures
                 and samples_complete and artifact_ok and cleanup and reported.get('daemon_alive') is True
                 and target.get('provider_sources_healthy') is True and not target.get('provider_source_failures'))
    return {
        'backend': row.get('backend') if row.get('backend') in ('node', 'rust') else 'unknown',
        'round': row.get('round') if type(row.get('round')) is int else None,
        'completed_300_seconds': completed,
        'evidence_checks': checks, 'evidence_consistent': all(checks.values()),
        'stream_checks': stream_checks, 'stream_integrity_passed': all(stream_checks.values()),
        'request_integrity_passed': no_request_failures,
        'resource_samples_complete': samples_complete, 'release_artifacts_match': artifact_ok,
        'cleanup_complete': cleanup, 'integrity_passed': integrity,
        'threshold_checks': thresholds,
        'elapsed_seconds': number(row.get('elapsed_seconds')),
        'throughput_rps': number(row.get('throughput_rps')),
        'requests': {k: {**{f: number(b.get(f)) for f in COUNTERS},
                        'error_codes': codes(b.get('error_codes', {})),
                        **{f: {p: number(b.get(f, {}).get(p)) for p in ('p50_ms', 'p99_ms', 'max_ms')}
                           for f in ('latency', 'service')}}
                     for k, b in requests.items() if k in expected_requests},
        'streams': {f: number(streams.get(f)) for f in ('events', *STREAM_ERRORS)},
        'whole_run': {f: number(whole.get(f)) for f in ('events', *STREAM_ERRORS)},
        'by_subscription': {i: {**{k: number(s.get(k)) for k in
            ('agent', 'events', 'first_seq', 'first_event_after_ms', 'last_seq')},
            'measurement_events': number(streams.get('by_connection', {}).get(i)),
            'error_codes': codes(s.get('error_codes', {}))}
            for i, s in subscriptions.items() if i in connections},
        'by_agent': {i: {
            'source': {**{k: flag(a.get('source', {}).get(k)) for k in ('healthy', 'process_alive', 'thread_alive')},
                **{k: number(a.get('source', {}).get(k)) for k in ('emitted', 'state_age_ms')},
                'phase': a.get('source', {}).get('phase') if a.get('source', {}).get('phase') in
                         ('waiting', 'emitting', 'failed', 'stopped') else 'unknown',
                'error_code': (next(iter(codes({a['source']['error_code']: 1})))
                               if a.get('source', {}).get('error_code') else None)},
            'source_health_failed_during_run': i in target.get('provider_source_failures', {}),
            'historical_source_error_code': (next(iter(codes({target['provider_source_failures'][i]: 1})))
                if i in target.get('provider_source_failures', {}) else None),
            'classification': classification(a.get('source', {}), any(
                subscriptions.get(str(j), {}).get('error_codes') for j in range(int(i), 50, 10))),
            'subscriptions': list(range(int(i), 50, 10)),
        } for i, a in agents.items() if i in agent_keys},
        'resources': {scope: {k: number(resources.get(scope, {}).get(k)) for k in RESOURCE_FIELDS}
                      for scope in ('daemon_idle', 'daemon_load', 'driver_load')},
    }


def audit_report(report, manifest, artifact_checks):
    rows = [audit_row(row, manifest.get('fingerprints', {})) for row in report.get('results', [])]
    expected_order = [(backend, r) for r in range(1, 4) for backend in ('node', 'rust')]
    actual_order = [(row['backend'], row['round']) for row in rows]
    evidence = {
        'frozen_manifest_config': frozen(manifest.get('frozen_config', {})),
        'frozen_rounds_and_order': manifest.get('rounds') == 3 and manifest.get('order') == ['node', 'rust'],
        'serial_order_is_valid_prefix': actual_order == expected_order[:len(rows)],
        'row_evidence_consistent': bool(rows) and all(row['evidence_consistent'] for row in rows),
    }
    complete = (report.get('complete') is True and actual_order == expected_order
                and all(row['completed_300_seconds'] for row in rows))
    all_integrity = bool(rows) and all(row['integrity_passed'] for row in rows)
    rust_thresholds = any(row['backend'] == 'rust' for row in rows) and all(
        all(row['threshold_checks'].values()) for row in rows if row['backend'] == 'rust')
    accepted = complete and all_integrity and rust_thresholds
    if report.get('complete') is True:
        evidence['failed_integrity_has_no_gains'] = all_integrity or (
            report.get('perf_gain') is None and report.get('mem_reduction') is None)
        evidence['comparison_acceptance_matches'] = report.get('acceptance') == {
            'eligible': complete, 'passed': accepted}
    return {
        'schema_version': 1, 'measurement_kind': 'read_only_frozen_benchmark_audit',
        'evidence_checks': evidence, 'artifact_checks': artifact_checks,
        'evidence_consistent': all(evidence.values()) and bool(artifact_checks) and all(artifact_checks.values()),
        'complete_six_300_second_targets': complete,
        'all_streams_passed': bool(rows) and all(row['stream_integrity_passed'] for row in rows),
        'all_requests_passed': bool(rows) and all(row['request_integrity_passed'] for row in rows),
        'rust_thresholds_passed': rust_thresholds,
        'formal_acceptance_passed': accepted and all(evidence.values())
            and bool(artifact_checks) and all(artifact_checks.values()),
        'results': rows,
        'perf_gain': None, 'mem_reduction': None,
        'metrics_note': 'Independent counter/sequence/sample audit. Numeric metrics describe successful requests; '
                        'failures remain separate. No gains are computed by this auditor. Source emitted is a '
                        'periodic snapshot, not the exact subscription end sequence. Historical source health '
                        'failures remain separate from the final snapshot. A consumer stops after a stream '
                        'timeout; delivery_failure does not identify a unique daemon root cause.',
    }


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def verify_artifacts(report_path, manifest, exit_record, binary, root):
    fingerprints = manifest.get('fingerprints', {})
    files = fingerprints.get('files_sha256', {})
    file_checks = []
    for name, expected in files.items():
        path = (root / name).resolve()
        file_checks.append(path.is_relative_to(root) and path.is_file() and digest(path) == expected)
    required = FROZEN_FILES | {str(p.relative_to(root)) for p in (root / 'scripts/benchlib').glob('*.py')}
    return {
        'frozen_file_set_complete': set(files) == required,
        'frozen_files_unchanged': bool(files) and all(file_checks),
        'frozen_binary_unchanged': binary.is_file() and digest(binary) == fingerprints.get('single_file_binary_sha256'),
        'runner_exit_record_present': bool(exit_record),
        'runner_fingerprints_unchanged': exit_record.get('fingerprints_unchanged') is True,
        'runner_report_hash_matches': exit_record.get('report_sha256') == digest(report_path),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report', type=Path, required=True)
    parser.add_argument('--manifest', type=Path, required=True)
    parser.add_argument('--exit-record', type=Path, required=True)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--output', type=Path)
    args = parser.parse_args(argv)
    try:
        report = json.loads(args.report.read_text(), object_pairs_hook=unique_object)
        manifest = json.loads(args.manifest.read_text(), object_pairs_hook=unique_object)
        exit_record = (json.loads(args.exit_record.read_text(), object_pairs_hook=unique_object)
                       if args.exit_record.exists() else {})
        checks = verify_artifacts(args.report, manifest, exit_record, args.binary, Path(__file__).resolve().parents[1])
        checks['runner_exit_status_matches_report'] = (report.get('complete') is True
            and type(exit_record.get('exit_code')) is int
            and exit_record['exit_code'] == (0 if report.get('acceptance', {}).get('passed') is True else 1))
        result = audit_report(report, manifest, checks)
        result['raw_report_sha256'] = digest(args.report)
        result['runner_exit_code'] = number(exit_record.get('exit_code'))
        text = json.dumps(result, indent=2, allow_nan=False) + '\n'
        if args.output:
            inputs = (args.report, args.manifest, args.exit_record, args.binary)
            if any(args.output.resolve() == p.resolve() or (
                    args.output.exists() and p.exists() and args.output.samefile(p)) for p in inputs):
                raise ValueError('refusing_to_overwrite_evidence')
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(text)
        print(text, end='')
        return 0 if result['formal_acceptance_passed'] else 1
    except (OSError, ValueError, TypeError, KeyError, AttributeError, OverflowError):
        print(json.dumps({'schema_version': 1, 'error': 'audit_input_invalid'}))
        return 1


if __name__ == '__main__':
    sys.exit(main())
