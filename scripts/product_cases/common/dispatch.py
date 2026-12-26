"""Enforce one owner and one ordered evidence row per reviewed operation."""
from itertools import zip_longest

from catalog import DOMAINS, digest
import obligations
from process import journey_info
from restart_inspect import DRIVER as INSPECT

SURFACES = {'cli': 'cli', 'sdk': 'api', 'cli-list': 'cli', 'cli-config': 'cli',
            'cli-plugin': 'cli', 'cli-send': 'history', INSPECT: 'history'}
RESULT_FIELDS = {'driver', 'case_id', 'case_sha256', 'domain', 'behavior_id', 'scenario', 'related',
                 'kind', 'node', 'rust', 'status', 'differences'}


def unique_names(names):
    return (isinstance(names, list) and all(isinstance(n, str) and n for n in names)
            and len(names) == len(set(names)))


def validate(items, *, executing=False):
    """Check the whole input before filtering. Partial reports can omit other domains and steps."""
    if not items or not isinstance(items[0], dict) or not isinstance(items[0].get('behavior_id'), str):
        raise ValueError('empty or invalid behavior plan')
    legacy = items[0]['behavior_id'].startswith('legacy:')
    prefix, suffix = ('legacy:', '.v0182.r1') if legacy else ('', '.v021.r1')
    surfaces = tuple(prefix + s + ':' for s in ('cli', 'api', 'ws', 'config', 'history'))
    owners, ids, journeys = set(), set(), {}

    def reserve(name, domain):
        if (not isinstance(name, str) or not name.startswith(f'rp13b.{domain}.')
                or not name.endswith(suffix) or name in ids):
            raise ValueError('duplicate, unowned or wrong-version case ID')
        ids.add(name)

    for item in items:
        if not isinstance(item, dict):
            raise ValueError('invalid behavior record')
        owner, domain = item.get('behavior_id'), item.get('domain')
        cases, gaps = item.get('cases'), item.get('unimplemented')
        if (not isinstance(owner, str) or not owner.startswith(surfaces) or owner in owners
                or domain not in DOMAINS or not isinstance(cases, list) or not unique_names(gaps)
                or not (cases or gaps)):
            raise ValueError('invalid, empty or duplicate behavior or obligation')
        owners.add(owner)
        if owner.startswith(prefix + 'history:') and (
                not isinstance(item.get('anchor'), str) or not item['anchor'].startswith(prefix + 'cli:')):
            raise ValueError('unlinked historical replay')
        pending = item.get('pending_case_ids', {})
        if not isinstance(pending, dict) or list(pending) != gaps:
            raise ValueError('missing or unlinked pending obligation')
        for name in pending.values():
            reserve(name, domain)
        for ref in item.get('reference_cases', []):
            if (not isinstance(ref, dict) or ref.get('behavior_id') != owner or ref.get('domain') != domain
                    or ref.get('gap') not in pending or ref.get('reference_only') is not True):
                raise ValueError('unlinked reference-only case')
            reserve(ref.get('case_id'), domain)
        scenarios = set()
        for case in cases:
            if not isinstance(case, dict):
                raise ValueError('invalid case record')
            reserve(case.get('case_id'), domain)
            scenario, driver = case.get('scenario'), case.get('driver', 'cli')
            links = case.get('related', [])
            if (case.get('domain') != domain or case.get('behavior_id') != owner
                    or not isinstance(scenario, str) or not scenario or scenario in scenarios
                    or not isinstance(driver, str) or driver not in SURFACES
                    or not owner.startswith(prefix + SURFACES[driver] + ':')
                    or not unique_names(links) or any(not k.startswith(surfaces) or k == owner for k in links)):
                raise ValueError('duplicate scenario or wrong case association')
            scenarios.add(scenario)
            if driver == 'cli':
                if ('driver' in case or 'related' in case or case.get('assertion') not in
                        ('version', 'help', 'rejection')):
                    raise ValueError('invalid parser declaration')
            elif 'related' not in case or case.get('assertion') not in (driver, 'rejection'):
                raise ValueError('invalid action declaration')
            if 'journey' not in case:
                if driver not in ('cli', 'sdk') or 'step' in case or 'boot' in case:
                    raise ValueError('missing journey or orphan step')
                continue
            name, step, boot = case['journey'], case.get('step'), case.get('boot')
            if (driver == 'cli' or not isinstance(name, str) or not name or type(step) is not int
                    or type(boot) is not int or not 1 <= boot <= step):
                raise ValueError('invalid journey identity or step')
            binding, steps = journeys.setdefault(name, ((driver, domain), {}))
            if binding != (driver, domain) or step in steps:
                raise ValueError('duplicate step or mixed journey')
            steps[step] = boot
    obligations.check_subset(items, legacy, digest)
    if executing:
        for _, steps in journeys.values():
            previous = 0
            for step in range(1, len(steps) + 1):
                if steps.get(step) not in (previous, previous + 1):
                    raise ValueError('discontinuous journey step or boot')
                previous = steps[step]
    return legacy


def checked_batch(cases, rows):
    """Consume even a lazy driver to its end before publishing its results."""
    try:
        rows = iter(rows)
    except TypeError:
        raise ValueError('missing execution batch') from None
    driver = cases[0].get('driver', 'cli') if cases else 'empty'
    checked = []
    missing = object()
    for case, row in zip_longest(cases, rows, fillvalue=missing):
        if case is missing or row is missing:
            reason = 'extra' if case is missing else 'missing'
            raise ValueError(f'{reason} execution in {driver} batch at position {len(checked) + 1}')
        journey = journey_info(case)
        kind = 'rejection' if case['assertion'] == 'rejection' else 'positive'
        if (not isinstance(row, dict) or row.keys() != RESULT_FIELDS | journey.keys()
                or any(type(row[k]) is not type(v) or row[k] != v for k, v in journey.items())
                or any(row[k] != case[k] for k in ('case_id', 'domain', 'behavior_id', 'scenario'))
                or row['case_sha256'] != digest(case) or row['kind'] != kind
                or row['driver'] != case.get('driver', 'cli') or row['related'] != case.get('related', [])):
            raise ValueError('duplicate, out-of-order or misassociated execution')
        checked.append(row)
    return checked
