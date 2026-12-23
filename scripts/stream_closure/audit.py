"""Offline tail check for one StreamIntegrity report (PRD rp-6n).

python3 -B scripts/stream_closure/audit.py [report.json|-]
Exit 0 only if every subscription is proved complete, 1 for other verdicts,
2 for invalid input. Only the bounded summary is safe to publish.
"""
import json
import sys
from collections import Counter

MAX_INPUT = 4 * 1024 * 1024
MAX_DETAILS = 50
STATUSES = ('complete', 'tail_missing', 'source_failure', 'insufficient_evidence')


def _count(value):
    return type(value) is int and 0 <= value < 2**63


def _generation(value):
    return isinstance(value, str) and 0 < len(value) <= 128


def _require(condition):
    if not condition:
        raise ValueError('invalid_report')


def _check_report(report, config):
    """Reconcile topology and whole-run counts, not the measurement window."""
    subs, agents, whole = report['by_subscription'], report['by_agent'], report['whole_run']
    n, m = len(subs), len(agents)
    _require(1 <= m <= n <= 1000 and type(report['startup_ready']) is bool)
    if config is not None:
        _require(_count(config['connections']) and config['connections'] == n
                 and _count(config['agents']) and config['agents'] == m)
    _require(len(whole['by_connection']) == n and len(whole['by_agent']) == m)
    errors = Counter()
    total = 0
    for a in range(m):
        agent = agents[str(a)]
        indices = agent['subscriptions']
        _require(indices == list(range(a, n, m)) and all(_count(i) for i in indices))
        received = started = 0
        for i in indices:
            row = subs[str(i)]
            events = row['events']
            _require(_count(row['agent']) and row['agent'] == a and _count(events))
            count = whole['by_connection'][str(i)]
            _require(_count(count) and count == events)
            if events:
                _require(all(_count(row[k]) and row[k] > 0 for k in ('first_seq', 'last_seq')))
                started += 1
            else:
                _require(row['first_seq'] is None and row['last_seq'] is None)
            codes = row['error_codes']
            _require(isinstance(codes, dict) and len(codes) <= 32
                     and all(_count(v) and v > 0 for v in codes.values()))
            errors.update(codes)
            received += events
        _require(_count(agent['subscriptions_with_events']) and agent['subscriptions_with_events'] == started)
        count = whole['by_agent'][str(a)]
        _require(_count(count) and count == received)
        total += received
    _require(_count(whole['events']) and whole['events'] == total)
    _require(_count(whole['errors']) and whole['errors'] == sum(errors.values()))
    for key, code in [('duplicates', 'stream_duplicate'), ('out_of_order', 'stream_out_of_order'),
                      ('invalid', 'invalid_stream_record')]:
        _require(_count(whole[key]) and whole[key] == errors[code])
    # StreamStats counts missing positions; StreamIntegrity counts gap incidents.
    _require(_count(whole['gaps']) and whole['gaps'] >= errors['stream_gap']
             and bool(whole['gaps']) == bool(errors['stream_gap']))
    all_started = all(sub['events'] for sub in subs.values())
    _require(all_started if report['startup_ready'] else errors or not all_started)


def _source(source, mark, agent):
    """Return a fixed reason or None. A periodic sample is never a watermark."""
    phase = source.get('phase')
    if phase == 'failed' or (source.get('healthy') is False and phase not in ('stopped', 'unknown')):
        return 'source_failed'
    if not isinstance(mark, dict) or not mark:
        return 'no_stop'
    if not _count(mark.get('agent')) or mark['agent'] != agent:
        return 'wrong_agent'
    start = mark.get('start_generation')
    if (not _generation(start) or not _generation(mark.get('generation'))
            or source.get('generation') not in (start, mark['generation'])):
        return 'unbound_source'
    if mark['generation'] != start:
        return 'source_restarted'
    if mark.get('state') == 'failed':
        return 'source_failed'
    if (mark.get('state') != 'stopped' or not _count(mark.get('final_seq')) or not mark['final_seq']):
        return 'no_stop'
    if (source.get('healthy') is not True or phase not in (None, 'emitting') or source.get('error_code')
            or source.get('thread_alive', True) is not True or source.get('process_alive', True) is not True):
        return 'unknown_source'
    # A same-generation pre-stop sample cannot exceed a confirmed final write.
    if not _count(source.get('emitted')) or source['emitted'] > mark['final_seq']:
        return 'inconsistent_source'
    return None


def _subscription(i, row, source, mark, drain):
    result = {'agent': row['agent'], 'events': row['events'], 'first_seq': row['first_seq'],
              'last_seq': row['last_seq'], 'status': 'insufficient_evidence'}
    reason = _source(source, mark, row['agent'])
    if reason:
        if reason in ('source_failed', 'source_restarted'):
            result['status'] = 'source_failure'
        return dict(result, reason=reason)
    final = result['final_seq'] = mark['final_seq']
    state = drain.get('state') if isinstance(drain, dict) else None
    if state != 'fenced':
        return dict(result, reason=state if state in ('timeout', 'read_failed') else 'no_fence')
    fence = drain.get('watermark')
    if (not isinstance(fence, dict)
            or not _count(drain.get('subscription')) or drain['subscription'] != i
            or not _count(fence.get('agent')) or fence['agent'] != row['agent']
            or not _count(fence.get('final_seq')) or fence['final_seq'] != final
            or fence.get('state') != 'stopped' or fence.get('generation') != mark['generation']):
        return dict(result, reason='fence_mismatch')
    if not _count(drain.get('events')) or drain['events'] != row['events']:
        return dict(result, reason='inconsistent_drain')
    if row['error_codes'] or row['first_seq'] != 1 or row['events'] != row['last_seq']:
        return dict(result, reason='unproven_prefix')
    if row['last_seq'] > final:
        return dict(result, reason='beyond_stop')
    missing = final - row['last_seq']
    return dict(result, status='tail_missing' if missing else 'complete', missing=missing)


def _invalid(reason):
    return {'all_complete': False, 'status': 'insufficient_evidence', 'reason': reason}


def audit(document):
    """Accept a bare diagnostics object or one benchmark row with optional closure evidence."""
    try:
        report = document.get('stream_diagnostics', document)
        _check_report(report, document.get('config'))
        closure = document.get('stream_closure', {})
        if type(closure.get('version')) is not int or closure['version'] != 1:
            closure = {}
        marks, drains = closure.get('watermarks', {}), closure.get('drains', {})
        _require(marks.keys() <= report['by_agent'].keys())
        _require(drains.keys() <= report['by_subscription'].keys())
        rows = {}
        for i in range(len(report['by_subscription'])):
            sub = report['by_subscription'][str(i)]
            a = str(sub['agent'])
            source = report['by_agent'][a]['source']
            mark, drain = marks.get(a, {}), drains.get(str(i), {})
            rows[str(i)] = _subscription(i, sub, source, mark, drain)
    except (AttributeError, KeyError, TypeError, ValueError):
        return _invalid('invalid_report')
    counts = Counter(row['status'] for row in rows.values())
    # Include exceptions first. Totals cover every subscriber, even beyond the display cap.
    order = sorted(rows, key=lambda k: rows[k]['status'] == 'complete')
    return {'all_complete': counts['complete'] == len(rows), 'subscriptions': len(rows),
            'counts': {s: counts[s] for s in STATUSES},
            'confirmed_missing_events': sum(row.get('missing', 0) for row in rows.values()),
            'by_subscription': {k: rows[k] for k in order[:MAX_DETAILS]},
            'omitted': max(0, len(rows) - MAX_DETAILS)}


def _unique(pairs):
    obj = dict(pairs)
    _require(len(obj) == len(pairs))
    return obj


def main(args):
    try:
        _require(len(args) <= 1)
        if not args or args[0] == '-':
            data = sys.stdin.buffer.read(MAX_INPUT + 1)
        else:
            with open(args[0], 'rb') as file:
                data = file.read(MAX_INPUT + 1)
        _require(len(data) <= MAX_INPUT)
        result = audit(json.loads(data, object_pairs_hook=_unique, parse_constant=lambda _: _require(False)))
    except (OSError, ValueError, RecursionError):
        result = _invalid('invalid_input')
    print(json.dumps(result, separators=(',', ':'), allow_nan=False))
    return 2 if 'reason' in result else int(not result['all_complete'])


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
