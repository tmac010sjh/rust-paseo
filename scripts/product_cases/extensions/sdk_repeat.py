"""Compare fresh SDK runs without sorting events or discarding failed observations."""
from collections import Counter

from . import evidence, ledger, sdk_events
from .profiles import run
from .sdk_events import changed_fields


def drift(first, second):
    ids = [r['case_id'] for r in first]
    if (not ids or not all(ids) or len(set(ids)) != len(ids)
            or ids != [r['case_id'] for r in second]):
        raise ValueError('missing or displaced SDK case')
    changes = {}
    for before, after in zip(first,second,strict=True):
        # The public validator checks both verdicts against their own peer data.
        # A verdict may change on replay, the operation and initial state may not.
        changed = set(evidence.delta(before, after))
        if (changed - {'node','rust','differences','status'} or
                changed and not changed.intersection(('node','rust'))):
            raise ValueError('SDK replay identity or verdict changed without evidence')
        for peer in ('node','rust'):
            if peer not in changed:
                continue
            left, right = before[peer], after[peer]
            a, b = left['sequence'], right['sequence']
            kind = 'fields' if a == b else 'order' if Counter(a) == Counter(b) else 'events'
            changes.setdefault(peer + '.' + kind, []).append(before['case_id'])
            for field in changed_fields(left, right):
                if field != 'sequence':
                    changes.setdefault(peer + '.' + field, []).append(before['case_id'])
    return changes


def workspace_summary(rows):
    work = [row for row in rows if row.get('journey') in ('workspace-watch', 'workspace-title')]
    return {peer: dict(sorted(Counter(
        f"{row[peer]['workspace']['timestamp_format']}/{row[peer]['workspace']['timestamp_ok']}"
        for row in work).items())) for peer in ('node', 'rust')}


def compare(first, second):
    changes = drift(first, second)
    rounds = {'first':first, 'second':second}
    return dict(first=ledger.execution(first), second=ledger.execution(second), changes=changes,
                timestamps={key:workspace_summary(rows) for key,rows in rounds.items()},
                different={key:[row['case_id'] for row in rows if row['status'] != 'matched']
                           for key,rows in rounds.items()})


def inspect(version, dual, entries, rows):
    # The first pass belongs to the validated full plan. The repeat contains
    # SDK rows only, so filtering it would accidentally accept extra rows.
    first = [row for row in dual['results'] if row['driver'] == 'sdk']
    if dual['upstream_version'] != version or not isinstance(rows, list):
        raise ValueError('missing or wrong-version SDK repeat')
    trace = sdk_events.check_rows(version, rows, entries)
    return dict(upstream_version=version, results=rows, sdk_events=trace, summary=compare(first, rows))


def execute(version, profile, cli, dual, entries):
    cases = [case for item in profile['plan'] for case in item['cases'] if case.get('driver') == 'sdk']
    ledger.verify(sdk_events.contract(version), cases)
    rows = run.run_sdk(cases, cli, profile['oracle'])
    return inspect(version, dual, entries, rows)


def verify(version, dual, entries, repeat):
    if not isinstance(repeat, dict):
        raise ValueError('missing SDK repeat evidence')
    observed = inspect(version, dual, entries, repeat.get('results'))
    ledger.verify(observed, repeat)
    return observed['summary']
