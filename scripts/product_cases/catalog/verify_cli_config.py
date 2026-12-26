"""Acceptance of actual offline CLI actions, independent of version and Rust gaps."""
from collections import Counter
import copy

import run
from cli_config import cli_config_side
from process import differences


def check_cli_config(plan, binary, oracle, rejects, *, legacy=False):
    items = [dict(item, cases=group) for item in plan
             if (group := [c for c in item['cases'] if c.get('driver') == 'cli-config'])]
    cases = {c['scenario']: c for i in items for c in i['cases']}
    actions = Counter(c['args'][6] for c in cases.values())
    expected = {'get': 6, 'set': 3, 'unset': 1} if legacy else {'get': 11, 'set': 9, 'unset': 3}
    if actions != expected or any('action' not in i['unimplemented'] for i in items):
        raise AssertionError('missing offline commands or partial coverage cleared obligations')
    expected_prefix = 'legacy:config:persisted:' if legacy else 'config:persisted:'
    if (any(not link.startswith(expected_prefix) for c in cases.values() for link in c['related'])
            or expected_prefix + 'daemon.autoArchiveAfterMerge' not in cases['read-retained']['related']):
        raise AssertionError('offline CLI links leaked across versions or absent')
    steps = [c for c in cases.values() if c['journey'] == 'cli-config-edit']
    rejects('missing offline step', cli_config_side, steps[:-1], [binary])
    rejects('duplicate offline step', cli_config_side, [*steps, steps[0]], [binary])
    rows = run.execute(items, binary, oracle)
    report = run.summarize(items, 'daemon', {}, rows, legacy=legacy, focused=True)
    actual = {r['scenario']: r for r in rows}
    if any(not r['node']['assertion_ok'] for r in rows):
        raise AssertionError('Node offline contract drift: ' + ', '.join(
            r['scenario'] for r in rows if not r['node']['assertion_ok']))
    if any(r['node']['success'] for r in rows if r['kind'] == 'rejection'):
        raise AssertionError('Node rejection counted as success')
    if bool(report['no_dual_success']) == any(r['rust']['success'] for r in rows):
        raise AssertionError('wrong offline dual success accounting')
    for name in ('cli-config-empty', 'cli-config-edit'):
        group = sorted((r for r in rows if r['journey'] == name), key=lambda r: r['step'])
        for n, row in enumerate(group, 1):
            if row['step'] != n or row['boot'] != n:
                raise AssertionError('missing CLI boot')
            for peer in ('node', 'rust'):
                if n > 1 and group[n - 2][peer]['disk_sha256'] != row[peer]['before_sha256']:
                    raise AssertionError('CLI state did not carry over to the next process')
    # Mutate both observations to catch an equal-but-invalid comparison.
    fail = 'invalid-type' if legacy else 'literal-not-boolean'
    save = 'enable' if legacy else 'json-boolean'
    for name, field, bad in [
            (fail, 'change', 'replaced'), (fail, 'error', 'missing-command'),
            (fail, 'success', True), (save, 'home_hint', False), (save, 'private', False),
            (save, 'disk_sha256', '0' * 64), ('read-retained', 'before_sha256', None),
            ('read-unset', 'stdout_sha256', actual['read-retained']['node']['stdout_sha256'])]:
        obs = dict(actual[name]['node'], **{field: bad})
        rejects('offline ' + field, differences, obs, obs, cases[name])

    def summarize(faulty):
        return run.summarize(items, 'daemon', {}, faulty, legacy=legacy, focused=True)

    for field, value in [('step', 0), ('step', True), ('boot', 1.0), ('extra', True)]:
        faulty = copy.deepcopy(rows)
        next(r for r in faulty if r['step'] == 1)[field] = value
        rejects('offline metadata ' + field, summarize, faulty)
    # Even a peer which fails the action must have started from the file left
    # by its previous process. Recompute the delta so this tests continuity.
    faulty = copy.deepcopy(rows)
    row = next(r for r in faulty if r['journey'] == 'cli-config-edit' and r['step'] == 2)
    row['rust'].update(before_sha256='b' * 64, assertion_ok=False, success=False)
    row['differences'] = differences(row['node'], row['rust'], cases[row['scenario']])
    row['status'] = 'different'
    rejects('offline file discontinuity', summarize, faulty)
    if not legacy:
        a, b = cases['literal-string'], cases['boolean-not-string']
        if (a['args'] != [*b['args'], '--string'] or 'config:persisted:daemon.appendSystemPrompt' not in a['related']
                or actual['false-is-set']['node']['stdout_sha256'] == actual['read-unset']['node']['stdout_sha256']):
            raise AssertionError('lost literal vs JSON or false vs unset distinction')
        for key in ('retry-boolean', 'retry-remove'):
            obs = actual[key]['node']
            if obs['change'] != 'replaced' or obs['before_sha256'] != obs['disk_sha256']:
                raise AssertionError('missing atomic rewrite on offline CLI retry')
    print(f'real {report["upstream_version"]} Node/Rust offline config: {report["matched"]}/{len(rows)} matched; '
          f'{sum(r["rust"]["error"] == "missing-command" for r in rows)} missing-command rejections')
