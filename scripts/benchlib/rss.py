"""Offline, daemon-only RSS diagnostics; never a workload acceptance gate.

Logical byte counters may overlap and are not estimates of resident heap size.
The analyser deliberately makes no leak/allocator attribution from RSS alone.
"""

from dataclasses import asdict, dataclass
from fractions import Fraction
import math
import statistics

MAX_SAMPLES = 200_000
MAX_LINE_BYTES = 64 * 1024
PHASES = ('idle', 'load', 'cooldown')
DURABLE_APPEND_COUNTERS = (
    'timeline_durable_append_inflight', 'timeline_durable_append_committed',
    'timeline_durable_append_failures', 'timeline_durable_append_wait_ms_total',
    'timeline_durable_append_wait_ms_max',
)
OBSERVATIONS = ('hwm_mib', 'anon_mib', 'timeline_retained_bytes',
                'timeline_broadcast_pending_events', 'subscription_pending_bytes',
                'projection_encoded_bytes', 'projection_rows', 'projection_folded_rows',
                'allocator_active_bytes', 'allocator_resident_bytes', *DURABLE_APPEND_COUNTERS)
# Row gauges, not bytes: they identify a bounded working set independently of
# resident-body size. `folded_rows` counts rows collapsed out of the resident
# projection while staying committed in storage.
ROW_OBSERVATIONS = ('projection_rows', 'projection_folded_rows')
REQUIRED = {'t_seconds', 'phase', 'pid', 'start_ticks', 'rss_mib'}


def finite_number(value, *, minimum=0, strict=False):
    try:
        return (type(value) in (int, float) and math.isfinite(value)
                and (value > minimum if strict else value >= minimum))
    except OverflowError:
        return False


def exact(value):
    """Use the decoded JSON number's decimal representation, not binary edges."""
    return Fraction(str(value))


def output_number(value):
    try:
        result = float(value)
        if math.isfinite(result):
            return result
    except OverflowError:
        pass
    raise ValueError('rss_derived_out_of_range')


@dataclass(frozen=True)
class RssPolicy:
    min_idle_seconds: float = 30
    min_load_seconds: float = 1800
    min_cooldown_seconds: float = 120
    max_gap_seconds: float = 10
    bucket_seconds: float = 60
    cooldown_tail_seconds: float = 60
    max_slope_mib_per_min: float = 0.1
    max_drift_mib: float = 2
    idle_limit_mib: float = 35

    def __post_init__(self):
        for key, value in asdict(self).items():
            if not finite_number(value, strict=key not in
                                 ('max_slope_mib_per_min', 'max_drift_mib')):
                raise ValueError('invalid_rss_policy')

    def to_dict(self):
        return asdict(self)


def validate_samples(samples):
    if not isinstance(samples, list) or not 1 <= len(samples) <= MAX_SAMPLES:
        raise ValueError('invalid_rss_samples')
    previous_time, previous_phase, identity = -1, -1, None
    for row in samples:
        if (not isinstance(row, dict) or not REQUIRED <= row.keys()
                or row.keys() - REQUIRED - set(OBSERVATIONS)
                or not finite_number(row['t_seconds'])
                or exact(row['t_seconds']) <= previous_time
                or row['phase'] not in PHASES):
            raise ValueError('invalid_rss_sample')
        phase = PHASES.index(row['phase'])
        if phase < previous_phase:
            raise ValueError('rss_phase_regressed')
        pid, ticks = row['pid'], row['start_ticks']
        if not ((pid is None and ticks is None)
                or (type(pid) is int and pid > 0 and type(ticks) is int and ticks >= 0)):
            raise ValueError('invalid_rss_identity')
        if identity is not None and identity != (pid, ticks):
            raise ValueError('rss_identity_changed')
        if row['rss_mib'] is not None and not finite_number(row['rss_mib'], strict=True):
            raise ValueError('invalid_rss_value')
        for key in OBSERVATIONS:
            value = row.get(key)
            if value is None:
                continue
            if not finite_number(value) or (key in DURABLE_APPEND_COUNTERS and type(value) is not int):
                raise ValueError('invalid_rss_observation')
        identity = (pid, ticks)
        previous_time, previous_phase = exact(row['t_seconds']), phase
    return samples


def span(rows):
    return exact(rows[-1]['t_seconds']) - exact(rows[0]['t_seconds']) if len(rows) >= 2 else 0


def summarize_phase(rows, policy):
    times = [exact(row['t_seconds']) for row in rows]
    largest_gap = max((b - a for a, b in zip(times, times[1:])), default=None)
    valid = [row['rss_mib'] for row in rows if row['rss_mib'] is not None]
    return {'samples': len(rows), 'missing_samples': len(rows) - len(valid),
            'span_seconds': output_number(span(rows)),
            'max_gap_seconds': output_number(largest_gap) if largest_gap is not None else None,
            'sampling_complete': (len(rows) >= 2 and len(valid) == len(rows)
                                  and largest_gap <= exact(policy.max_gap_seconds)),
            'rss_max_mib': max(valid, default=None),
            'rss_first_mib': rows[0]['rss_mib'] if rows else None,
            'rss_last_mib': rows[-1]['rss_mib'] if rows else None,
            'rss_delta_mib': (rows[-1]['rss_mib'] - rows[0]['rss_mib']
                              if rows and rows[0]['rss_mib'] is not None
                              and rows[-1]['rss_mib'] is not None else None)}


def steady_trend(rows, policy, sampling_complete):
    buckets, medians = [], []
    width = exact(policy.bucket_seconds)
    if len(rows) >= 2:
        end = exact(rows[-1]['t_seconds'])
        count = span(rows) // (2 * width)
        # Bound allocation by samples, never by a sparse/malicious timestamp.
        if count > len(rows) // 2:
            return {'status': 'insufficient_evidence', 'buckets': [],
                    'slope_mib_per_min': None, 'drift_mib': None}
        start = end - count * width
        groups = [[] for _ in range(count)]
        for row in rows:
            time = exact(row['t_seconds'])
            if count and time >= start:
                index = min(count - 1, (time - start) // width)
                groups[index].append(row['rss_mib'])
        for index, values in enumerate(groups):
            left = start + index * width
            complete = len(values) >= 2 and all(value is not None for value in values)
            median = statistics.median([exact(value) for value in values]) if complete else None
            medians.append(median)
            buckets.append({'start_seconds': output_number(left), 'end_seconds': output_number(left + width),
                            'samples': len(values),
                            'rss_median_mib': output_number(median) if median is not None else None})
    usable = sampling_complete and len(buckets) >= 3 and all(value is not None for value in medians)
    slope = drift = None
    within_budget = None
    if usable:
        # Equal-width bucket centers differ by one bucket. Center the integer
        # indices before regression; no cancellation of large absolute ages.
        xs = [Fraction(2 * index - len(medians) + 1, 2) for index in range(len(medians))]
        slope = sum(x * y for x, y in zip(xs, medians)) / sum(x * x for x in xs) * 60 / width
        drift = medians[-1] - medians[0]
        within_budget = slope <= exact(policy.max_slope_mib_per_min) and drift <= exact(policy.max_drift_mib)
    return {'status': ('within_budget' if within_budget else 'growth_threshold_exceeded')
            if usable else 'insufficient_evidence',
            'buckets': buckets,
            'slope_mib_per_min': output_number(slope) if slope is not None else None,
            'drift_mib': output_number(drift) if drift is not None else None}


def working_set_evidence(phases):
    """Report whether the resident projection stayed bounded during load.

    Row counts are gauges, so a plateau proves the working set stopped growing;
    it says nothing about heap or allocator behaviour. Folded rows are a
    diagnostic only: they show the projection collapsed rows while storage kept
    them, which must never be read as lost history.
    """
    load = phases['load']
    resident = [row['projection_rows'] for row in load
                if row.get('projection_rows') is not None]
    folded = [row['projection_folded_rows'] for row in load
              if row.get('projection_folded_rows') is not None]
    status = 'unobserved'
    if len(resident) >= 2:
        status = 'bounded' if resident[-1] <= resident[0] else 'growing'
    return {
        'status': status,
        'resident_rows_first': resident[0] if resident else None,
        'resident_rows_last': resident[-1] if resident else None,
        'resident_rows_max': max(resident) if resident else None,
        'folded_rows_first': folded[0] if folded else None,
        'folded_rows_last': folded[-1] if folded else None,
        'folded_any': bool(folded and folded[-1] > 0),
        'note': 'Row gauges only; a bounded window does not prove absence of leaks.',
    }


def analyze_series(samples, policy=None):
    policy = policy or RssPolicy()
    validate_samples(samples)
    phases = {phase: [row for row in samples if row['phase'] == phase] for phase in PHASES}
    summaries = {phase: summarize_phase(rows, policy) for phase, rows in phases.items()}
    trend = steady_trend(phases['load'], policy, summaries['load']['sampling_complete'])
    cooldown = phases['cooldown']
    tail = [row for row in cooldown
            if exact(row['t_seconds']) >= exact(cooldown[-1]['t_seconds']) - exact(policy.cooldown_tail_seconds)]
    tail_complete = (summaries['cooldown']['sampling_complete']
                     and span(cooldown) >= exact(policy.cooldown_tail_seconds))
    tail_max = max((row['rss_mib'] for row in tail), default=None) if tail_complete else None
    initial_max = summaries['idle']['rss_max_mib']
    load_peak = summaries['load']['rss_max_mib']
    checks = {
        'identity_known': samples[0]['pid'] is not None,
        'sampling_complete': all(summary['sampling_complete'] for summary in summaries.values())
                              and all(exact(b['t_seconds']) - exact(a['t_seconds']) <= exact(policy.max_gap_seconds)
                                      for a, b in zip(samples, samples[1:])),
        'idle_window_complete': span(phases['idle']) >= exact(policy.min_idle_seconds),
        'load_window_complete': span(phases['load']) >= exact(policy.min_load_seconds),
        'cooldown_window_complete': span(cooldown) >= exact(policy.min_cooldown_seconds) and tail_complete,
        'steady_trend_observed': trend['slope_mib_per_min'] is not None,
    }
    complete = all(checks.values())
    checks.update({
        'no_sustained_growth': (trend['status'] == 'within_budget'
                                if checks['steady_trend_observed'] else None),
        'initial_idle_lt_limit': (initial_max < policy.idle_limit_mib
                                  if checks['idle_window_complete']
                                  and summaries['idle']['sampling_complete'] else None),
        'post_load_idle_lt_limit': (tail_max < policy.idle_limit_mib
                                    if checks['cooldown_window_complete'] else None),
    })
    observations = {
        phase: {key: {'first': rows[0][key], 'last': rows[-1][key],
                       'delta': rows[-1][key] - rows[0][key]}
                for key in OBSERVATIONS
                if rows and rows[0].get(key) is not None and rows[-1].get(key) is not None}
        for phase, rows in phases.items()
    }
    working_set = working_set_evidence(phases)
    return {
        'schema_version': 1, 'measurement_kind': 'rss_series_analysis',
        'policy': policy.to_dict(), 'samples': len(samples), 'phases': summaries,
        'steady_load': trend,
        'recovery': {'initial_idle_max_mib': initial_max, 'load_peak_mib': load_peak,
                     'cooldown_tail_max_mib': tail_max,
                     'released_mib': (load_peak - tail_max
                                      if load_peak is not None and tail_max is not None else None),
                     'residual_mib': (tail_max - initial_max
                                      if initial_max is not None and tail_max is not None else None)},
        'observations': observations,
        'working_set': working_set,
        'assessment': {'complete': complete,
                       'passed': complete and all(value is True for value in checks.values()),
                       'checks': checks},
        'acceptance': {'eligible': False, 'passed': False,
                       'reasons': ['offline_series_not_workload_acceptance']},
        'perf_gain': None, 'mem_reduction': None,
        'metrics_note': 'Daemon RSS only; byte observations may overlap and are not heap/RSS. '
                        'A bounded observed window does not prove absence of leaks. '
                        'Workload integrity, history, reconnect and latency are unverified.',
    }
