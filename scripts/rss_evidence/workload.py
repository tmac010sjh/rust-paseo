"""Reject failed or non-equivalent rp-4f workloads even with good RSS curves."""

import math

from bench_audit_stream_integrity import OPERATIONS, STREAM_ERRORS, tally, valid_samples
from .series import POLICY, WINDOWS, count, number, require, resident_mib


CHECKS = {
    'no_request_failures', 'all_connections_streaming', 'streams_intact', 'daemon_alive',
    'resource_samples_complete', 'release_artifacts_unchanged', 'first_events_valid',
    'whole_run_streams_intact', 'provider_sources_healthy', 'cooldown_sources_stopped',
    'cooldown_subscriptions_drained', 'rss_samples_complete', 'reconnect_history_complete',
    'rss_diagnostics_passed',
}
THRESHOLDS = {'persistent_each_operation_p99_lt_50ms', 'idle_rss_lt_35mib', 'cli_cold_p99_lt_15ms'}
CONNECTIONS = {str(i) for i in range(50)}
AGENTS = {str(i) for i in range(10)}


def all_true(flags, required):
    return required <= flags.keys() and all(v is True for v in flags.values())


def check_config(row):
    cfg = row['config']
    require(all(number(v) for v in cfg.values())
            and all(count(cfg[k]) for k in ('agents', 'connections', 'payload_bytes',
                                             'cold_runs', 'max_inflight'))
            and cfg['duration'] >= WINDOWS['load'] and cfg['idle_seconds'] >= WINDOWS['idle']
            and cfg['warmup'] >= 5 and cfg['cold_runs'] >= 20 and cfg['timeout'] > 0
            and cfg['max_inflight'] > 0 and cfg['connections'] == 50 and cfg['agents'] == 10
            and cfg['short_rate'] == cfg['stream_hz'] == 20 and cfg['request_rate'] == 1
            and cfg['payload_bytes'] == 128, 'wrong_workload')
    require(number(row['elapsed_seconds']) and row['elapsed_seconds'] >= cfg['duration'],
            'elapsed_too_short')
    life = row['lifecycle']
    require(life['owned_daemon_reaped'] is True and life['temporary_root_removed'] is True
            and number(life['total_wall_seconds']) and life['total_wall_seconds'] >= row['elapsed_seconds'],
            'lifecycle')


def check_resources(resources):
    require(resources['scope'] == 'daemon_only; driver separate; CLI child CPU/RSS excluded',
            'resource_scope')
    for key in ('daemon_idle', 'daemon_load'):
        phase = resources[key]
        require(count(phase['samples']) and phase['samples'] >= 2
                and count(phase['missing_samples']) and phase['missing_samples'] == 0,
                'resource_sampling')
        peak = phase['rss_max_mib']
        require(phase.get('rss_unit', 'MiB') == 'MiB' and resident_mib(peak)
                and number(phase['rss_mean_mib']) and 0 < phase['rss_mean_mib'] <= peak
                and resident_mib(phase['vmhwm_mib']) and peak <= phase['vmhwm_mib'],
                'resource_units')
    require(resources['daemon_idle']['rss_max_mib'] < POLICY['idle_limit_mib'], 'resource_idle_limit')


def check_requests(requests, cfg):
    totals = {'persistent': math.ceil(50 * cfg['duration']), 'cli': math.ceil(20 * cfg['duration']),
              'cold_start': cfg['cold_runs']}
    for family in ('persistent', 'cli'):
        require(sum(requests[f'{family}.{op}']['offered'] for op in OPERATIONS) == totals[family],
                'request_totals')
    expected = totals.keys() | {f'{k}.{op}' for k in ('persistent', 'cli') for op in OPERATIONS}
    require(requests.keys() == expected, 'request_buckets')
    for name, bucket in requests.items():
        offered = bucket['offered']
        require(count(offered) and offered > 0 and count(bucket['succeeded'])
                and offered == bucket['succeeded'] == totals.get(name, offered)
                and all(count(bucket[k]) and bucket[k] == 0 for k in ('errors', 'timeouts', 'overload'))
                and bucket['error_codes'] == {} and bucket['samples_truncated'] is False,
                'request_failed_or_truncated')
        require(valid_samples(bucket), 'request_samples')
        p99 = bucket['latency']['p99_ms']
        require(number(p99) and (not name.startswith('persistent.') or p99 < 50)
                and (name != 'cold_start' or p99 < 15), 'latency_threshold')


def check_streams(row):
    target, drain, diag = row['target'], row['cooldown'], row['stream_diagnostics']
    require(target['provider'] == 'pi' and target['provider_driver'] == 'same_offline_rpc_subprocess'
            and target['direct_timeline_injection'] is False and target['provider_sources_healthy'] is True
            and target['provider_source_failures'] == {}
            and target['active_provider_threads'] == target['active_provider_processes'] == 10
            and diag['startup_ready'] is True, 'provider_sources')
    emitted, delivered = drain['final_source_emitted'], drain['final_subscription_seq']
    require(drain['provider_sources_stopped'] is True and drain['all_subscription_events_drained'] is True
            and emitted.keys() == AGENTS and delivered.keys() == CONNECTIONS, 'not_drained')
    for stats in (row['streams'], diag['whole_run']):
        require(tally(stats, CONNECTIONS, AGENTS)
                and all(count(stats[k]) and stats[k] == 0 for k in STREAM_ERRORS), 'stream_counts')
    require(diag['by_agent'].keys() == AGENTS and diag['by_subscription'].keys() == CONNECTIONS,
            'stream_coverage')
    for key in AGENTS:
        agent = diag['by_agent'][key]
        source = agent['source']
        require(agent['classification'] == 'healthy' and source['phase'] == 'emitting'
                and source['thread_alive'] is True and source['process_alive'] is True
                and source['healthy'] is True and source['error_code'] is None
                and count(source['emitted']) and count(emitted[key])
                and 0 < source['emitted'] <= emitted[key], 'agent_unhealthy')
    minimum = math.floor(row['config']['duration'] * 20 * 0.9)
    for key in CONNECTIONS:
        sub = diag['by_subscription'][key]
        agent = int(key) % 10
        events = diag['whole_run']['by_connection'][key]
        require(count(sub['agent']) and sub['agent'] == agent and count(sub['first_seq'])
                and sub['first_seq'] == 1 and sub['error_codes'] == {}
                and minimum <= row['streams']['by_connection'][key] <= events
                and events == sub['events'] == sub['last_seq'] <= delivered[key] == emitted[str(agent)],
                'subscription_incomplete')
    history = row['reconnect_history']
    require(history['passed'] is True and count(history['prompt_rows']) and history['prompt_rows'] == 1
            and count(history['pages']) and history['pages'] > 0
            and history['business_deltas'] == emitted['0'], 'reconnect_incomplete')


def check_workload(row):
    check_config(row)
    check_resources(row['resources'])
    check_streams(row)
    check_requests(row['requests'], row['config'])
    gate = row['acceptance']
    require(row['self_test_passed'] is True and gate['eligible'] is True and gate['passed'] is True
            and gate['reasons'] == [] and all_true(gate['checks'], CHECKS)
            and all_true(gate['threshold_checks'], THRESHOLDS), 'benchmark_failed')
