"""Completed schedule RPCs, exact static run ordering and durable state transitions."""
from copy import deepcopy
import hashlib
import json

import run
from catalog import digest
from process import differences, result
import schedule
from verify_dispatch import check_evidence
from sdk import side

NEGATIVE = {'schedule-' + s for s in ('completed', 'missing', 'empty-prompt', 'incompatible',
                                     'deleted', 'gone', 'still-gone')}


def check_schedule(plan, rows, rejects, *, legacy=False):
    subset = [dict(i, cases=selected) for i in plan
              if (selected := [c for c in i['cases'] if c.get('journey') == schedule.JOURNEY])]
    found = [r for r in rows if r.get('journey') == schedule.JOURNEY]
    cases = sorted((c for i in subset for c in i['cases']), key=lambda c: c['step'])
    ordered = sorted(found, key=lambda r: r['step'])

    def report(data):
        return run.summarize(subset, 'services', {}, data, legacy=legacy, focused=True)

    counts = report(found)
    check_evidence(subset, found, rejects, legacy=legacy)
    verbs = ('list inspect logs pause resume update update inspect update inspect '
             'inspect list logs delete inspect delete logs list inspect inspect logs list').split()
    if (len(cases) != 22 or [c['boot'] for c in cases] != [1] * 10 + [2] * 8 + [3] * 4
            or {c['scenario'] for c in cases if c['negative']} != NEGATIVE
            or any(not i['unimplemented'] for i in subset)):
        raise AssertionError('missing schedule steps or API obligations')
    prefix = 'legacy:' if legacy else ''
    for n, (c, row, op) in enumerate(zip(cases, ordered, verbs, strict=True), 1):
        sent = 'schedule/' + op
        negative = c['scenario'] in NEGATIVE
        reply = 'rpc_error' if negative else sent + '/response'
        links = [prefix + 'ws:session.in:' + sent, prefix + 'ws:session.out:' + reply]
        obs = row['node']
        if (c['behavior_id'] != prefix + 'api:client:DaemonClientCore.schedule' + op.capitalize()
                or c['related'] != links or c['step'] != n or c['domain'] != 'services'
                or not obs['assertion_ok'] or obs['success'] == negative
                or obs['schedule']['change'] != {9: 'replaced', 14: 'removed'}.get(n, 'same')):
            raise AssertionError('wrong schedule contract: ' + c['scenario'])
    if ([r['id'] for r in cases[0]['schedule']['response']['payload']['schedules']] != ['z-done', 'a-keep']
            or [r['id'] for r in cases[1]['schedule']['response']['payload']['schedule']['runs']] != ['late', 'early']
            or [r['id'] for r in cases[2]['schedule']['response']['payload']['runs']] != ['early', 'late']):
        raise AssertionError('schedule detail or chronological log order lost')
    items = schedule.records(schedule.BEFORE)

    def expected(item):
        raw = json.dumps(item, ensure_ascii=False, indent=2).encode()
        return dict(mode=0o600, bytes=hashlib.sha256(raw).hexdigest())

    disk = ordered[0]['node']['disk_sha256']
    if (disk != digest({i['id']: expected(i) for i in items})
            or disk == digest({i['id']: expected(dict(reversed(i.items()))) for i in items})):
        raise AssertionError('missing schedule file byte binding')
    rejects('missing schedule boot', side, cases[:18], None)
    rejects('duplicate schedule call', side, [*cases, cases[0]], None)
    rejects('missing schedule result', report, found[:-1])
    for field, value in [('boot', True), ('method', 'scheduleList'), ('related', []), ('negative', True)]:
        wrong = deepcopy(cases)
        wrong[8][field] = value
        rejects('schedule declaration ' + field, side, wrong, None)
    wrong = deepcopy(cases)
    del wrong[8]['schedule']['request']['maxRuns']
    rejects('dropped null schedule limit', side, wrong, None)
    for n, key, value in [(1, 'wire', False), (3, 'sdk', False), (4, 'result', False), (5, 'change', 'removed'),
                          (9, 'timestamp_ok', False), (9, 'change', 'same'), (10, 'shutdown', False),
                          (11, 'continuous', False), (14, 'control_unchanged', 1), (16, 'change', 'removed'),
                          (18, 'exact_bytes', False), (19, 'before_sha256', '0' * 64)]:
        obs = deepcopy(ordered[n - 1]['node'])
        obs['schedule'][key] = value
        rejects('false schedule ' + key, differences, obs, obs, cases[n - 1])
    for key in ('trace_sha256', 'disk_sha256'):
        obs = dict(ordered[8]['node'], **{key: '0' * 64})
        rejects('wrong schedule ' + key, differences, obs, obs, cases[8])
    broken = deepcopy(found)
    reboot = next(r for r in broken if r['step'] == 11)
    obs = reboot['rust']
    obs.update(outcome='assertion', success=False, assertion_ok=False, disk_sha256='0' * 64)
    obs['schedule'].update(continuous=True, before_sha256='0' * 64, change='same')
    reboot.update(result(cases[10], reboot['node'], obs))
    rejects('discontinuous failed schedule reboot', report, broken)
    print(f'real {"0.18.2" if legacy else "0.21.0"} schedules: {counts["matched"]}/22 matched, '
          'two restarts, sorted logs, edit, delete, retry and seven refusals checked', flush=True)
