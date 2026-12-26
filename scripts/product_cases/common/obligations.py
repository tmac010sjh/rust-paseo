"""Versioned open cases and immutable bindings for subsets of a verified plan."""
from collections import defaultdict
from urllib.parse import quote

# One immutable projection per version, populated only after full snapshot audit.
# Caller-owned dictionaries can then be mutated without changing the reference.
_reviewed = {}


def reserve(plan, legacy):
    tag = 'v0182' if legacy else 'v021'
    for item in plan:
        name = item['behavior_id'].removeprefix('legacy:')
        if name.startswith('history:'):
            continue  # Keep the original incident-specific IDs.
        if 'pending_case_ids' in item:
            raise ValueError('duplicate reservation for ' + name)
        if item['unimplemented']:
            # Quote each component separately, including literal @ and %.
            stem = f"rp13b.{item['domain']}.pending.{quote(name, safe='')}@"
            item['pending_case_ids'] = {gap: stem + quote(gap, safe='') + '.' + tag + '.r1'
                                        for gap in item['unimplemented']}


def metadata(item):
    return {k: v for k, v in item.items() if k != 'cases'}


def bind(plan, legacy, digest):
    owners = {item['behavior_id'] for item in plan}
    if len(owners) != len(plan):
        raise ValueError('duplicate behavior in reviewed plan')
    records, cases, scopes = {}, {}, {}
    for item in plan:
        owner = item['behavior_id']
        records[owner] = digest(metadata(item))
        for scope in ('all', item['domain']):
            scopes.setdefault(scope, []).append((owner, len(item['cases'])))
        for ref in item.get('reference_cases', []):
            if set(ref['related']) - owners:
                raise ValueError('unregistered reference association')
        for position, case in enumerate(item['cases']):
            if set(case.get('related', ())) - owners:
                raise ValueError('unregistered behavior linked to ' + case['case_id'])
            if case['case_id'] in cases:
                raise ValueError('duplicate execution ID in reviewed plan')
            cases[case['case_id']] = (position, digest(case))
    _reviewed[legacy] = records, cases, scopes


def check_subset(items, legacy, digest):
    if legacy not in _reviewed:
        raise ValueError('load the verified catalog before selecting cases')
    records, cases, _ = _reviewed[legacy]
    for item in items:
        if records.get(item['behavior_id']) != digest(metadata(item)):
            raise ValueError('unreviewed behavior, owner or pending obligation')
        previous = -1
        for case in item['cases']:
            position, expected = cases.get(case['case_id'], (-1, None))
            if position <= previous or digest(case) != expected:
                raise ValueError('unknown, altered or out-of-order reviewed case')
            previous = position


def require_complete(items, legacy, suite):
    # check_subset already binds every case to a unique position in its owner.
    # Require all positions and owners, including those with only open work.
    expected = _reviewed[legacy][2].get(suite)
    actual = [(item['behavior_id'], len(item['cases'])) for item in items]
    if actual != expected:
        raise ValueError(f'incomplete or reordered behavior or case plan for {suite}')


def report(items, rows):
    # Limit back-references to evidence present in this exact report. A related
    # case retains its original owner and never discharges a pending obligation.
    linked = defaultdict(list)
    for row in rows:
        for name in [row['behavior_id'], *row['related']]:
            linked[name].append(row['case_id'])
    unmet = []
    for item in items:
        if item['unimplemented']:
            gap = dict(metadata(item), linked_case_ids=linked[item['behavior_id']])
            if references := gap.pop('reference_cases', None):
                gap['reference_case_ids'] = {c['gap']: c['case_id'] for c in references}
            unmet.append(gap)
    return unmet
