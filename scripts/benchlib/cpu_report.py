"""Sanitized per-round view of existing rp-4b reports; never invent tree CPU."""

import math
import statistics

from .model import BenchConfig, OPERATIONS, TIMEOUT_PHASES
from .tree_clock import verified_clock

REQUIRED_CHECKS = frozenset({
    'all_connections_streaming', 'daemon_alive', 'no_request_failures',
    'release_artifacts_unchanged', 'resource_samples_complete', 'streams_intact',
})


def scheduled_arrivals(config):
    """Count the original open-loop schedule, including each operation's phase."""
    counts = {family: {op: 0 for op in OPERATIONS} for family in ('persistent', 'cli')}
    for family in counts:
        sources = range(config.connections) if family == 'persistent' else range(1)
        rate = config.request_rate if family == 'persistent' else config.short_rate
        for index in sources:
            phase = index / config.connections if family == 'persistent' else 0
            offered = max(0, math.ceil(config.duration * rate - phase))
            for offset, op in enumerate(OPERATIONS):
                first = (offset - index) % len(OPERATIONS)
                counts[family][op] += max(0, (offered + len(OPERATIONS) - 1 - first) // len(OPERATIONS))
    return counts


def number(value):
    if value is not None and (type(value) not in (int, float)
                              or not math.isfinite(value) or value < 0):
        raise ValueError('invalid_benchmark_metric')
    return value


def count(value):
    if value is not None and (type(value) is not int or value < 0):
        raise ValueError('invalid_benchmark_count')
    return value


def request_view(row):
    truncated = row.get('samples_truncated')
    if truncated is not None and type(truncated) is not bool:
        raise ValueError('invalid_benchmark_sample_flag')
    result = {key: count(row.get(key)) for key in
              ('offered', 'succeeded', 'errors', 'timeouts', 'overload')}
    result.update(p99_ms=number(row.get('latency', {}).get('p99_ms')), samples_truncated=truncated)
    phases = row.get('timeout_phases')
    if phases is not None:
        if (not isinstance(phases, dict) or set(phases) != set(TIMEOUT_PHASES)
                or any(count(n) is None for n in phases.values())
                or sum(phases.values()) != result['timeouts']):
            raise ValueError('invalid_timeout_phases')
        result['timeout_phases'] = {key: phases[key] for key in TIMEOUT_PHASES}
    return result


def add_sampled_tree_fields(view, source):
    """Translate account_trace units without upgrading sampled CPU to lifetime CPU."""
    coverage = source.get('coverage')
    view['coverage'] = coverage if coverage == 'sampled_processes_only' else None
    for mode in ('user', 'system'):
        seconds = number(source.get(f'{mode}_seconds'))
        view[f'{mode}_seconds'] = seconds
        if seconds is not None:
            view[f'{mode}_cpu_seconds'] = seconds
    peak = count(source.get('rss_peak_bytes'))
    view['rss_peak_bytes'] = peak
    if peak is not None:
        view['rss_max_mib'] = peak / 1024**2
    if (view['coverage'] is None or view['complete'] is not True
            or (view['samples'] or 0) < 2 or view['missing_samples'] != 0):
        view['complete'] = False
        view['cpu_mean_pct'] = None


def median_optional(rows, path):
    values = []
    for row in rows:
        value = row
        for key in path:
            if not isinstance(value, dict) or key not in value:
                return None
            value = value[key]
        if value is None:
            return None
        values.append(value)
    return statistics.median(values) if values else None


def summarize_benchmark(document):
    if type(document.get('schema_version')) is not int or document['schema_version'] != 1:
        raise ValueError('invalid_benchmark_schema')
    rows = document.get('results', [document])
    if not isinstance(rows, list) or not rows:
        raise ValueError('missing_benchmark_results')
    results = []
    seen = set()
    for row in rows:
        if type(row.get('schema_version')) is not int or row['schema_version'] != 1:
            raise ValueError('invalid_benchmark_schema')
        backend = row['backend']
        if backend not in ('rust', 'node', 'fixture'):
            raise ValueError('invalid_benchmark_backend')
        round_index = row.get('round', 1)
        if type(round_index) is not int or not 1 <= round_index <= 20:
            raise ValueError('invalid_benchmark_round')
        key = backend, round_index
        if key in seen:
            raise ValueError('duplicate_benchmark_round')
        seen.add(key)
        config = row.get('config', {})
        # Validate all config fields, then emit only the known numeric contract.
        if set(config) != set(BenchConfig().to_dict()):
            raise ValueError('incomplete_benchmark_config')
        for value in config.values():
            number(value)
        cfg = BenchConfig(**config)
        requests = {bucket: request_view(row.get('requests', {}).get(bucket, {}))
                    for bucket in ('persistent', 'cli', 'cold_start') + tuple(
                        f'{family}.{op}' for family in ('persistent', 'cli') for op in OPERATIONS)}
        streams = row.get('streams', {})
        stream_view = {key: count(streams.get(key)) for key in
                       ('events', 'gaps', 'duplicates', 'out_of_order', 'invalid', 'errors')}
        stream_view['by_connection'] = {
            str(i): count(streams.get('by_connection', {}).get(str(i)))
            for i in range(cfg.connections)}
        stream_view['by_agent'] = {
            str(i): count(streams.get('by_agent', {}).get(str(i)))
            for i in range(cfg.agents)}
        resources = row.get('resources', {})
        resource_view = {}
        def scope_view(source):
            if not isinstance(source, dict):
                return None
            view = {key: number(source.get(key)) for key in (
                'cpu_mean_pct', 'cpu_peak_pct', 'rss_max_mib', 'rss_mean_mib', 'vmhwm_mib',
                'user_cpu_seconds', 'system_cpu_seconds', 'user_cpu_mean_pct',
                'system_cpu_mean_pct', 'observed_cpu_seconds', 'observed_cpu_pct')}
            view.update({key: count(source.get(key)) for key in (
                'samples', 'missing_samples', 'invocations', 'accounted_invocations',
                'successful_invocations', 'failed_invocations', 'timed_out_invocations',
                'cancelled_invocations', 'cancelled_during_acquire', 'collection_errors')})
            for key in ('complete', 'kernel_usage_matches', 'workload_successful',
                        'rss_is_per_invocation_max'):
                value = source.get(key)
                if value is not None and type(value) is not bool:
                    raise ValueError('invalid_benchmark_scope_flag')
                view[key] = value
            return view
        for scope in ('daemon_idle', 'daemon_load', 'driver_load', 'provider_load', 'kernel_load'):
            resource_view[scope] = scope_view(resources.get(scope, {})) or {
                key: None for key in ('cpu_mean_pct', 'cpu_peak_pct', 'rss_max_mib',
                                      'rss_mean_mib', 'vmhwm_mib', 'user_cpu_seconds',
                                      'system_cpu_seconds', 'user_cpu_mean_pct',
                                      'system_cpu_mean_pct', 'observed_cpu_seconds',
                                      'observed_cpu_pct', 'samples', 'missing_samples',
                                      'invocations', 'accounted_invocations',
                                      'successful_invocations', 'failed_invocations',
                                      'timed_out_invocations', 'cancelled_invocations',
                                      'cancelled_during_acquire', 'collection_errors',
                                      'complete', 'kernel_usage_matches',
                                      'workload_successful', 'rss_is_per_invocation_max')}
        resource_view['daemon_tree_clock'] = verified_clock(resources.get('daemon_tree_clock'))
        tree = resources.get('daemon_tree')
        resource_view['daemon_tree'] = scope_view(tree)
        if resource_view['daemon_tree'] is not None:
            add_sampled_tree_fields(resource_view['daemon_tree'], tree)
        resource_view['cli_children'] = scope_view(resources.get('cli_children'))
        resource_view['cli_warmup_children'] = scope_view(resources.get('cli_warmup_children'))
        resource_view['cli_cold_children'] = scope_view(resources.get('cli_cold_children'))
        resource_view['cli_collector'] = scope_view(resources.get('cli_collector'))
        resource_view['cli_warmup_collector'] = scope_view(resources.get('cli_warmup_collector'))
        full_config = (cfg.duration >= 300 and cfg.warmup >= 5 and cfg.idle_seconds >= 2
                       and cfg.cold_runs >= 20 and all(config[k] == v for k, v in {
                           'connections': 50, 'short_rate': 20, 'request_rate': 1,
                           'agents': 10, 'stream_hz': 20, 'payload_bytes': 128,
                           'timeout': 2, 'max_inflight': 256}.items()))
        request_integrity = all(
            bucket['offered'] is not None and bucket['offered'] > 0
            and bucket['offered'] == bucket['succeeded'] and bucket['p99_ms'] is not None
            and bucket['samples_truncated'] is False
            and all(bucket[k] == 0 for k in ('errors', 'timeouts', 'overload'))
            for bucket in requests.values())
        totals_match = all(
            requests[family][metric] == sum(requests[f'{family}.{op}'][metric] or 0
                                           for op in OPERATIONS)
            for family in ('persistent', 'cli')
            for metric in ('offered', 'succeeded', 'errors', 'timeouts', 'overload'))
        arrivals = scheduled_arrivals(cfg)
        expected_arrivals = (
            all(requests[f'{family}.{op}']['offered'] == offered
                for family, operations in arrivals.items() for op, offered in operations.items())
            and requests['cold_start']['offered'] == cfg.cold_runs)
        stream_integrity = (
            all(stream_view[k] == 0 for k in ('gaps', 'duplicates', 'out_of_order', 'invalid', 'errors'))
            and all(v is not None and v >= math.floor(cfg.duration * cfg.stream_hz)
                    for v in stream_view['by_connection'].values())
            and stream_view['events'] == sum(v or 0 for v in stream_view['by_connection'].values())
            and all(stream_view['by_agent'][str(agent)] == sum(
                stream_view['by_connection'][str(i)] or 0
                for i in range(cfg.connections) if i % cfg.agents == agent)
                for agent in range(cfg.agents)))
        valid_resources = all(
            resource_view[k]['samples'] is not None and resource_view[k]['samples'] >= 2
            and resource_view[k]['missing_samples'] == 0
            and resource_view[k]['cpu_mean_pct'] is not None
            and all(resource_view[k][metric] is not None and resource_view[k][metric] > 0
                    for metric in ('rss_max_mib', 'vmhwm_mib'))
            for k in ('daemon_idle', 'daemon_load', 'driver_load'))
        checks = row.get('acceptance', {}).get('checks', {})
        source_integrity = (row.get('self_test_passed') is True
                            and REQUIRED_CHECKS.issubset(checks)
                            and all(value is True for value in checks.values()))
        lifecycle = {k: row.get('lifecycle', {}).get(k) is True
                     for k in ('owned_daemon_reaped', 'temporary_root_removed')}
        elapsed = number(row.get('elapsed_seconds'))
        throughput = number(row.get('throughput_rps'))
        offered_rps = number(row.get('offered_rps'))
        rate_consistent = (
            elapsed is not None and elapsed >= cfg.duration
            and throughput is not None and offered_rps is not None
            and all(requests[k][metric] is not None for k in ('persistent', 'cli')
                    for metric in ('offered', 'succeeded'))
            and math.isclose(throughput, sum(requests[k]['succeeded'] for k in
                             ('persistent', 'cli')) / elapsed, rel_tol=1e-9, abs_tol=1e-9)
            and math.isclose(offered_rps, sum(requests[k]['offered'] for k in
                             ('persistent', 'cli')) / cfg.duration, rel_tol=1e-9, abs_tol=1e-9))
        full_traffic_checks = {
            'real_backend': backend in ('rust', 'node') and row.get('measurement_kind') == 'paseo_release_benchmark',
            'full_config': full_config, 'requests_intact': request_integrity,
            'request_totals_match': totals_match, 'scheduled_arrivals_match': expected_arrivals,
            'full_window_streams': stream_integrity, 'resource_samples_complete': valid_resources,
            'source_integrity_passed': source_integrity, 'owned_processes_cleaned': all(lifecycle.values()),
            'rates_consistent': rate_consistent, 'report_complete': document.get('complete') is True,
        }
        results.append({
            'backend': backend, 'round': round_index, 'config': cfg.to_dict(),
            'elapsed_seconds': elapsed, 'throughput_rps': throughput, 'offered_rps': offered_rps,
            'requests': requests, 'streams': stream_view, 'resources': resource_view,
            'source_integrity_passed': source_integrity,
            'source_acceptance_passed': row.get('acceptance', {}).get('passed') is True,
            'full_traffic_checks': full_traffic_checks,
            'full_traffic_verified': all(full_traffic_checks.values()),
            'lifecycle': lifecycle,
        })
    medians = {}
    for backend in sorted({row['backend'] for row in results}):
        group = [r for r in results if r['backend'] == backend]
        cpus = [r['resources']['daemon_load']['cpu_mean_pct'] for r in group]
        medians[backend] = {
            'rounds': len(group),
            'daemon_cpu_pct': statistics.median(cpus) if all(v is not None for v in cpus) else None,
            'full_daemon_tree_cpu_pct': median_optional(
                group, ('resources', 'daemon_tree_clock', 'cpu_mean_pct')),
            'sampled_daemon_tree_cpu_pct': median_optional(
                group, ('resources', 'daemon_tree', 'cpu_mean_pct')),
            'provider_cpu_pct': median_optional(group, ('resources', 'provider_load', 'cpu_mean_pct')),
            'driver_cpu_pct': median_optional(group, ('resources', 'driver_load', 'cpu_mean_pct')),
            'cli_cpu_pct': median_optional(group, ('resources', 'cli_children', 'cpu_mean_pct')),
            'kernel_cpu_pct': median_optional(group, ('resources', 'kernel_load', 'cpu_mean_pct')),
            'all_rounds_full_traffic': all(r['full_traffic_verified'] for r in group),
        }
    return {
        'schema_version': 1, 'measurement_kind': 'historical_cpu_diagnostic',
        'cpu_convention': 'one logical core = 100%', 'results': results, 'summary': medians,
        'acceptance': {'eligible': False, 'passed': False,
                       'reasons': ['historical_daemon_only_no_tree_or_hotspot_evidence']},
        'perf_gain': None, 'mem_reduction': None,
    }
