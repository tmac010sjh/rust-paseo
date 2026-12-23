"""Independent replay of rp-4f v1 daemon samples, not a benchmark runner."""

from fractions import Fraction
import json
import math
from statistics import median


WINDOWS = {'idle': 30, 'load': 1800, 'cooldown': 120}
POLICY = {
    **{f'min_{phase}_seconds': seconds for phase, seconds in WINDOWS.items()},
    'max_gap_seconds': 10, 'bucket_seconds': 60, 'cooldown_tail_seconds': 60,
    'max_slope_mib_per_min': 0.1, 'max_drift_mib': 2, 'idle_limit_mib': 35,
}
MAX_LINE = 64 * 1024
MAX_SAMPLES = 200_000
REQUIRED = {'t_seconds', 'phase', 'pid', 'start_ticks', 'rss_mib'}
OPTIONAL = {
    'anon_mib', 'hwm_mib', 'timeline_retained_bytes', 'timeline_broadcast_pending_events',
    'subscription_pending_bytes', 'projection_encoded_bytes', 'projection_rows',
    'projection_folded_rows', 'allocator_active_bytes', 'allocator_resident_bytes',
    'timeline_durable_append_inflight', 'timeline_durable_append_committed',
    'timeline_durable_append_failures', 'timeline_durable_append_wait_ms_total',
    'timeline_durable_append_wait_ms_max',
}


class Invalid(ValueError):
    """Only fixed reason codes may be returned to the CLI."""


def require(ok, code):
    if not ok:
        raise Invalid(code)


def number(x):
    return type(x) in (float, int) and math.isfinite(x) and x >= 0


def count(x):
    return type(x) is int and x >= 0


def _object(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs), 'duplicate_key')
    return obj


def _finite(raw):
    value = float(raw)
    require(math.isfinite(value), 'nonfinite_number')
    return value


def decode(data):
    return json.loads(data.decode('utf-8'), object_pairs_hook=_object,
                      parse_constant=_finite, parse_float=_finite)


def identity(row):
    pid, ticks = row.get('pid'), row.get('start_ticks')
    require(count(pid) and pid > 0 and count(ticks), 'unknown_process')
    return pid, ticks


def resident_mib(value):
    # Linux statm resident pages and status kB are integral KiB. Do not guess
    # units from magnitude, round a decimal MB value, or fall back to VmHWM.
    return number(value) and value > 0 and (Fraction(value) * 1024).denominator == 1


def read_phases(path, expected):
    phases = {name: [] for name in WINDOWS}
    previous, phase = None, 'idle'
    require(path.is_file(), 'unreadable_file')
    with path.open('rb') as stream:
        for index in range(MAX_SAMPLES + 1):
            raw = stream.readline(MAX_LINE + 1)
            if not raw:
                break
            require(index < MAX_SAMPLES and len(raw) <= MAX_LINE, 'series_limit')
            require(raw.endswith(b'\n'), 'truncated_line')
            row = decode(raw)
            require(isinstance(row, dict) and REQUIRED <= row.keys() <= REQUIRED | OPTIONAL,
                    'sample_fields')
            require(identity(row) == expected, 'process_changed')
            current = row['phase']
            if current != phase:
                require(phases[phase] and (phase, current) in
                        (('idle', 'load'), ('load', 'cooldown')), 'phase_order')
                phase = current
            require(number(row['t_seconds']), 'invalid_time')
            now = Fraction(str(row['t_seconds']))
            if previous is not None:
                require(now > previous, 'time_order')
                require(now - previous <= POLICY['max_gap_seconds'], 'sampling_gap')
            previous = now
            rss = row['rss_mib']
            require(rss is not None, 'missing_rss')
            require(resident_mib(rss), 'invalid_rss_mib')
            require(all(row[k] is None or number(row[k]) for k in row.keys() & OPTIONAL),
                    'invalid_observation')
            hwm = row.get('hwm_mib')
            require(hwm is None or (resident_mib(hwm) and rss <= hwm), 'invalid_hwm_mib')
            phases[phase].append((now, rss))
    return phases


def phase_summary(name, points):
    require(len(points) >= 2, f'{name}_incomplete')
    span = points[-1][0] - points[0][0]
    require(span >= WINDOWS[name], f'{name}_too_short')
    values = [v for _, v in points]
    return {
        'samples': len(points), 'missing_samples': 0, 'sampling_complete': True,
        'span_seconds': float(span),
        'max_gap_seconds': float(max(b[0] - a[0] for a, b in zip(points, points[1:]))),
        'rss_max_mib': max(values), 'rss_first_mib': values[0], 'rss_last_mib': values[-1],
        'rss_delta_mib': values[-1] - values[0],
    }


def steady_load(points):
    # Full minutes of the second half, anchored at the final load timestamp.
    # read_phases has already bounded the duration by 10s per adjacent pair.
    end = points[-1][0]
    width = POLICY['bucket_seconds']
    size = (end - points[0][0]) // (2 * width)
    require(3 <= size <= len(points) // 2, 'insufficient_buckets')
    start = end - size * width
    groups = [[] for _ in range(size)]
    for timestamp, rss in points:
        if timestamp >= start:
            groups[min((timestamp - start) // width, size - 1)].append(Fraction(str(rss)))
    require(all(len(group) >= 2 for group in groups), 'insufficient_buckets')
    ys = [median(group) for group in groups]
    # Exact least squares with unit-minute spacing; no large absolute ages.
    sx = sum(range(size))
    sxx = sum(i * i for i in range(size))
    sxy = sum(i * y for i, y in enumerate(ys))
    slope = (size * sxy - sx * sum(ys)) / (size * sxx - sx * sx)
    drift = ys[-1] - ys[0]
    stable = (slope <= Fraction(str(POLICY['max_slope_mib_per_min']))
              and drift <= POLICY['max_drift_mib'])
    return {
        'status': 'within_budget' if stable else 'growth_threshold_exceeded',
        'slope_mib_per_min': float(slope), 'drift_mib': float(drift),
        'buckets': [{'start_seconds': float(start + i * width),
                     'end_seconds': float(start + (i + 1) * width),
                     'samples': len(group), 'rss_median_mib': float(ys[i])}
                    for i, group in enumerate(groups)],
    }


def replay(path, expected, wall_seconds=None):
    """Return the verifiable subset of rss_series.analysis, never its verdict."""
    phases = read_phases(path, expected)
    summaries = {k: phase_summary(k, v) for k, v in phases.items()}
    idle = summaries['idle']['rss_max_mib']
    peak = summaries['load']['rss_max_mib']
    cooldown = phases['cooldown']
    if wall_seconds is not None:
        require(number(wall_seconds) and cooldown[-1][0] <= Fraction(str(wall_seconds)),
                'inconsistent_wall_time')
    cutoff = cooldown[-1][0] - POLICY['cooldown_tail_seconds']
    tail = max(rss for timestamp, rss in cooldown if timestamp >= cutoff)
    return {
        'schema_version': 1, 'measurement_kind': 'rss_series_analysis', 'policy': POLICY,
        'samples': sum(map(len, phases.values())), 'phases': summaries,
        'steady_load': steady_load(phases['load']),
        'recovery': {'initial_idle_max_mib': idle, 'load_peak_mib': peak,
                     'cooldown_tail_max_mib': tail, 'released_mib': peak - tail,
                     'residual_mib': tail - idle},
    }
