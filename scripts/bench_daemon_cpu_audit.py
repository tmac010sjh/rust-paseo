#!/usr/bin/env python3
"""Recompute rp-4g full-window diagnostics offline without changing acceptance."""

import argparse
from collections import Counter
import hashlib
import json
import math
from pathlib import Path

from bench_daemon_cpu_evidence import evidence
from benchlib.cpu_report import count, number, request_view
from benchlib.daemon_profile import _OVERLAPS, _PATHS, _TIMELINE
from benchlib.model import BenchConfig, OPERATIONS, TIMEOUT_PHASES


def p99(values):
    return sorted(values)[(99 * len(values) - 1) // 100] if values else None


def audit_requests(doc):
    cfg = BenchConfig()
    if doc['config'] != cfg.to_dict() or doc.get('complete') is not True:
        raise ValueError('expected_full_run')
    req, elapsed = doc['requests'], number(doc['elapsed_seconds'])
    fields = ('offered', 'succeeded', 'timeouts', 'errors', 'overload')
    pairs, result, phases = {}, {}, {}
    # Independent of the scheduling heap. The fixed 300s plan rotates evenly.
    expected = {'cold_start': 20, 'persistent': 15000, 'cli': 6000}
    for family in ('persistent', 'cli'):
        expected.update({f'{family}.{op}': expected[family] // 4 for op in OPERATIONS})
    for key, offered in expected.items():
        row = req[key]
        phases[key] = request_view(row).get('timeout_phases')
        latency, service = row['latency_samples_ms'], row['service_samples_ms']
        if (row['samples_truncated'] is not False or row['offered'] != offered
                or sum(count(row[k]) for k in fields[1:]) != offered
                or len(latency) != row['succeeded'] or len(service) != len(latency)):
            raise ValueError('request_count_mismatch')
        pairs[key] = list(zip(latency, service))
        if any(not number(s) <= number(t) <= cfg.timeout * 1000 for t, s in pairs[key]):
            raise ValueError('invalid_sample_pair')
        if p99(latency) != row['latency']['p99_ms'] or p99(service) != row['service']['p99_ms']:
            raise ValueError('incorrect_p99')
        # Quantiles of differences are not differences of quantiles.
        result[key] = {'service': p99(service), 'schedule_wait': p99([t - s for t, s in pairs[key]])}
    for family in ('persistent', 'cli'):
        keys = [f'{family}.{op}' for op in OPERATIONS]
        if any(phases[k] is not None for k in (family, *keys)):
            if (any(phases[k] is None for k in (family, *keys))
                    or any(phases[family][p] != sum(phases[k][p] for k in keys)
                           for p in TIMEOUT_PHASES)):
                raise ValueError('timeout_phase_mismatch')
        if (any(req[family][k] != sum(req[key][k] for key in keys) for k in fields)
                or Counter(pairs[family]) != Counter(pair for key in keys for pair in pairs[key])):
            raise ValueError('request_family_mismatch')
    successes = req['persistent']['succeeded'] + req['cli']['succeeded']
    if (elapsed < cfg.duration or doc['offered_rps'] != 70
            or not math.isclose(successes / elapsed, number(doc['throughput_rps']))):
        raise ValueError('incorrect_rate')
    return result


def delivery(doc):
    """A stopped source is an upper bound, not its exact timed-window count."""
    cfg = BenchConfig()
    tail, diag = doc['stream_tail'], doc['stream_diagnostics']
    whole = diag['whole_run']
    emitted = [count(tail['final_source_emitted'].get(str(a))) for a in range(cfg.agents)]
    stopped = tail.get('provider_sources_stopped') is True and None not in emitted
    contiguous = stopped and all(whole[k] == 0 for k in ('gaps', 'duplicates', 'out_of_order', 'invalid'))
    timed_short = outstanding = received = short_readers = 0
    for index in range(cfg.connections):
        key, agent = str(index), index % cfg.agents
        sub = diag['by_subscription'][key]
        measured = count(doc['streams']['by_connection'][key])
        delta = max(0, int(cfg.stream_hz * cfg.duration) - measured)
        short_readers += delta > 0
        timed_short += delta
        last = count(tail['final_subscription_seq'].get(key))
        if (contiguous and sub['agent'] == agent and sub['first_seq'] == 1
                and measured <= count(sub['events']) == count(sub['last_seq']) == last
                == count(whole['by_connection'][key]) <= emitted[agent]):
            received += last
            outstanding += emitted[agent] - last
        else:
            contiguous = False
    return {'window_short_subscriptions': short_readers, 'window_missing_deliveries': timed_short,
            'sources_stopped': stopped, 'final_emitted': sum(emitted) if stopped else None,
            'final_emitted_range': [min(emitted), max(emitted)] if stopped else None,
            'completed_subscriptions': count(tail.get('completed_subscriptions')),
            'unconfirmed_at_end': outstanding if contiguous and received == whole['events'] else None}


def interval_evidence(segments, totals, duration, events):
    """Reconcile the entire recording, including samples outside the timed load."""
    if (not isinstance(segments, dict) or set(segments) != {'before', 'window', 'after'}
            or not isinstance(segments['window'], list)
            or len(segments['window']) != math.ceil(duration / 30) or count(events) is None):
        raise ValueError('invalid_profile_intervals')
    rows = [segments['before'], *segments['window'], segments['after']]
    overlaps = {**_OVERLAPS, 'known_append_scan': ('known_append', 'index_scan'),
                'known_append_row_decode': ('known_append', 'row_decode')}
    for i, row in enumerate(rows):
        fields = set(totals)
        if 0 < i < len(rows) - 1:
            fields.add('events')
        if (not isinstance(row, dict) or set(row) != fields
                or any(count(v) is None for v in row.values())
                or any(row[k] > row['daemon_samples'] for k in totals)
                or any(not max(0, row[a] + row[b] - row['daemon_samples']) <= row[key]
                       <= min(row[a], row[b]) for key, (a, b) in overlaps.items())):
            raise ValueError('invalid_profile_interval_counts')
    if (sum(row['events'] for row in segments['window']) != events
            or any(sum(row[k] for row in rows) != total for k, total in totals.items())):
        raise ValueError('profile_interval_total_mismatch')
    return segments


def profile_evidence(profile, *, duration=300, events=None):
    stacks = profile.get('stacks', {})
    total = count(stacks.get('daemon_samples'))
    usable = (profile.get('profile_usable') is True and stacks.get('usable') is True
              and stacks.get('zero_lost_samples') is True and stacks.get('malformed_records') == 0
              and total and total + count(stacks['excluded_samples'])
              == count(stacks['script_samples']) == count(stacks['report_samples']))
    if not usable:
        return {'usable': False, 'daemon_samples': total, 'timeline': None}
    counts = stacks['timeline_stack_counts']
    keys = (*_TIMELINE, 'known_append_scan', 'known_append_row_decode')
    if (any(count(counts[k]) > total for k in keys)
            or counts['known_append_scan'] > min(counts['known_append'], counts['index_scan'])
            or counts['known_append_row_decode'] > min(counts['known_append'], counts['row_decode'])):
        raise ValueError('invalid_stack_counts')
    result = {'usable': True, 'daemon_samples': total, 'excluded_samples': stacks['excluded_samples'],
              'zero_lost_samples': True, 'timeline': {k: {'samples': counts[k],
                  'pct': round(100 * counts[k] / total, 3)} for k in keys}}
    if 'path_stack_counts' in stacks:
        paths = stacks['path_stack_counts']
        if (not isinstance(paths, dict) or set(paths) != set(_PATHS) | set(_OVERLAPS)
                or any(count(v) is None or v > total for v in paths.values())
                or any(not max(0, paths[a] + paths[b] - total) <= paths[key] <= min(paths[a], paths[b])
                       for key, (a, b) in _OVERLAPS.items())):
            raise ValueError('invalid_path_counts')
        result['paths'] = {k: {'samples': paths[k], 'pct': round(100 * paths[k] / total, 3)}
                           for k in (*_PATHS, *_OVERLAPS)}
    if 'intervals' in stacks:
        if 'path_stack_counts' not in stacks:
            raise ValueError('missing_interval_paths')
        totals = {'daemon_samples': total, **{k: counts[k] for k in keys}, **paths}
        result['intervals'] = interval_evidence(stacks['intervals'], totals, duration, events)
    return result


def audit(path):
    data = path.read_bytes()
    doc = json.loads(data)
    return {'sha256': hashlib.sha256(data).hexdigest(), 'success_p99_ms': audit_requests(doc),
            'delivery': delivery(doc), 'evidence': evidence(doc),
            'profile': profile_evidence(doc['profile'], duration=doc['config']['duration'],
                                        events=doc['streams']['events']) if 'profile' in doc else None}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('inputs', type=Path, nargs='+')
    args = parser.parse_args()
    try:
        print(json.dumps([audit(path) for path in args.inputs], indent=2, allow_nan=False))
    except (OSError, KeyError, TypeError, ValueError, AttributeError, OverflowError):
        print(json.dumps({'error': 'invalid_cpu_diagnostic'}))
        raise SystemExit(2)
