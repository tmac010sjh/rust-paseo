"""Negative controls over real title RPCs, persisted state and three daemon boots."""
from copy import deepcopy

import run
from catalog import digest
from process import differences
from sdk import side
from workspace_title import JOURNEY


def check_workspace_title(plan, rows, rejects, *, legacy=False):
    subset = [dict(i, cases=selected) for i in plan
              if (selected := [c for c in i['cases'] if c.get('journey') == JOURNEY])]
    found = [r for r in rows if r.get('journey') == JOURNEY]
    cases = sorted((c for i in subset for c in i['cases']), key=lambda c: c['step'])
    ordered = sorted(found, key=lambda r: r['step'])
    report = run.summarize(subset, 'projects', {}, found, legacy=legacy, focused=True)
    labels = ['initial', 'trim', 'retry', 'missing', 'named', 'named-restart', 'blank',
              'derived', 'rename', 'reset', 'cleared', 'cleared-restart']
    if ([c['scenario'] for c in cases] != ['title-' + name for name in labels]
            or [c['boot'] for c in cases] != [1] * 5 + [2] * 6 + [3]
            or [c['step'] for c in cases] != list(range(1, 13))
            or any(not i['unimplemented'] for i in subset)):
        raise AssertionError('missing workspace title coverage or lost API obligation')
    prefix = 'legacy:' if legacy else ''
    for c, r in zip(cases, ordered, strict=True):
        step = c['step']
        write = step in (2, 3, 4, 7, 9, 10)
        method = 'setWorkspaceTitle' if write else 'fetchWorkspaces'
        rpc = 'workspace.title.set.' if write else 'fetch_workspaces_'
        links = [prefix + 'ws:session.in:' + rpc + 'request', prefix + 'ws:session.out:' + rpc + 'response']
        if (c['behavior_id'] != prefix + 'api:client:DaemonClientCore.' + method
                or c['related'] != links or c['negative'] != (step == 4)
                or not r['node']['assertion_ok'] or r['node']['success'] != (step != 4)
                or r['node']['workspace']['change'] != ('replaced' if write and step != 4 else 'same')):
            raise AssertionError('bad Node workspace title step: ' + c['scenario'])
        if not write:
            page = c['workspace']['response']['payload']
            if (('totalCount' in page['pageInfo']) == legacy or any(
                    (key in page['entries'][0]) == legacy
                    for key in ('updatedAt', 'branch', 'baseBranch', 'waitingOn', 'heartbeatCount'))):
                raise AssertionError('wrong workspace directory version')
    rejects('partial title restart', side, cases[:-1], None)
    rejects('duplicate title step', side, [*cases, cases[0]], None)
    for field, value in [('boot', 1), ('step', True), ('method', 'setWorkspaceTitle'),
                         ('behavior_id', cases[1]['behavior_id']), ('related', [prefix + 'ws:session.in:ping']),
                         ('case_id', cases[5]['case_id'].replace('named-restart', 'other-restart')),
                         ('assertion', 'rejection'), ('driver', 'cli')]:
        bad = deepcopy(cases)
        bad[5][field] = value
        rejects('title manifest ' + field, side, bad, None)
    # Recompute the row verdict so this mutation specifically exercises the
    # cross-boot chain, not the per-row checks or a stale status label.
    broken = deepcopy(found)
    reboot = next(r for r in broken if r['step'] == 6)
    bad = reboot['rust']
    bad.update(outcome='assertion', assertion_ok=False, success=False, disk_sha256='0' * 64)
    bad['workspace'].update(change='same', continuous=True, before_sha256='0' * 64)
    reboot.update(status='different', differences=differences(reboot['node'], bad, cases[5]))
    rejects('invented continuous reboot after failure',
            lambda: run.summarize(subset, 'projects', {}, broken, legacy=legacy, focused=True))
    for n, key, value in [(1, 'project_unchanged', False), (2, 'timestamp_ok', False),
                          (2, 'timestamp_format', 'submillis'),
                          (3, 'change', 'same'), (4, 'change', 'replaced'), (4, 'result', False),
                          (5, 'wire', False), (6, 'continuous', False), (7, 'sdk', 1),
                          (9, 'before_sha256', '0' * 64), (12, 'sdk', False)]:
        obs = deepcopy(ordered[n - 1]['node'])
        obs['workspace'][key] = value
        rejects('same wrong title ' + key, differences, obs, obs, cases[n - 1])
    wrong = dict(ordered[5]['node'], disk_sha256=ordered[0]['node']['disk_sha256'])
    rejects('title lost on restart', differences, wrong, wrong, cases[5])
    for n in (4, 6, 12):
        spec = cases[n - 1]['workspace']
        bad = deepcopy(spec['response'])
        if n == 4:
            bad['payload']['requestId'] = cases[2]['workspace']['request']['requestId']
        elif n == 6:
            del bad['payload']['entries'][0]['project']
        else:
            del bad['payload']['entries'][0]['title']
        trace = [{'direction': 'in', 'message': spec['request']}, {'direction': 'out', 'message': bad}]
        wrong = dict(ordered[n - 1]['node'], trace_sha256=digest({'trace': trace, 'wire': [bad]}))
        rejects('same wrong title reply', differences, wrong, wrong, cases[n - 1])
    print(f'real {report["upstream_version"]} workspace titles: {report["matched"]}/12 matched; '
          'trim, retry, refusal, two resets and both restarts checked')
