"""Host registration state and CLI outputs from two real, local daemons."""
from copy import deepcopy

import run
from cli_config import encode, fingerprint
from cli_host import JOURNEY, hosts
from cli_list import list_groups
from process import differences, result


def check_hosts(items, rows, rejects, legacy):
    subset = [dict(item, cases=group) for item in items
              if (group := [c for c in item['cases'] if c.get('journey') == JOURNEY])]
    found = [r for r in rows if r.get('journey') == JOURNEY]
    cases = sorted((c for i in subset for c in i['cases']), key=lambda c: c['step'])
    ordered = sorted(found, key=lambda r: r['step'])
    report = run.summarize(subset, 'transport', {}, found, legacy=legacy, focused=True)
    commands = ['ls', 'inspect', 'add', 'enable', 'update', 'update', 'inspect', 'update',
                'disable', 'update', 'inspect', 'rm', 'rm', 'ls']
    if ([c['args'][3] for c in cases] != commands or cases[4]['args'] != cases[5]['args']
            or [r['step'] for r in ordered if r['kind'] == 'rejection'] != [3, 4, 8, 13]
            or [r['step'] for r in ordered if r['node']['change'] == 'replaced'] != [5, 6, 9, 10, 12]
            or any(not r['node']['assertion_ok'] for r in ordered)):
        raise AssertionError('missing host CLI steps, retry, rejections or atomic replacements')
    prefix = 'legacy:' if legacy else ''
    for n, c in enumerate(cases, 1):
        operations = [] if n == 3 else [('listHosts', 'list')]
        if n in (5, 6, 9, 10):
            operations.append(('updateHost', 'update'))
        if n == 12:
            operations.append(('removeHost', 'remove'))
        links = [prefix + link for method, action in operations for link in (
            'api:client:DaemonClientCore.' + method, 'ws:session.in:hosts.' + action + '.request',
            'ws:session.out:hosts.' + action + '.response')]
        if (c['related'] != links or c['behavior_id'] != prefix + 'cli:host.' + commands[n - 1]
                or c['step'] != n or c['domain'] != 'transport'):
            raise AssertionError('host operation detached from actual CLI or RPC')
    rejects('missing host directory read', list_groups, cases[1:])
    for step, index, arg in [(4, 4, 'hst_fixture'), (5, 10, 'team=wrong'), (10, 6, ' ')]:
        bad = deepcopy(cases)
        bad[step - 1]['args'][index] = arg
        rejects('host argument altered', list_groups, bad)
    leaked = dict(hosts('initial')[0], connection='fixture')
    for step, key, value in [(1, 'disk_mode', 0o644), (2, 'stdout_sha256', fingerprint(encode(leaked))),
                             (3, 'exit_code', 0), (5, 'disk_value', 'initial'), (6, 'change', 'same'),
                             (7, 'before_sha256', '0' * 64), (8, 'no_staging', 1), (9, 'change', 'modified'),
                             (10, 'disk_sha256', '1' * 64), (12, 'disk_mode', True),
                             (13, 'stderr_sha256', ordered[3]['node']['stderr_sha256']),
                             (14, 'disk_value', 'absent')]:
        bad = dict(ordered[step - 1]['node'], **{key: value})
        rejects('identical bad host evidence ' + key, differences, bad, bad, cases[step - 1])
    # A failed edit must still account for the previous file on that same side.
    for side in ('node', 'rust'):
        row = ordered[4]
        bad = dict(row[side], before_sha256='2' * 64, assertion_ok=False, success=False)
        peers = dict(node=row['node'], rust=row['rust'])
        peers[side] = bad
        changed = result(cases[4], peers['node'], peers['rust'])
        faulty = [changed if r is row else r for r in found]
        rejects('host file handoff ' + side, lambda: run.summarize(subset, 'transport', {}, faulty, legacy=legacy, focused=True))
    print(f'real {report["upstream_version"]} host directory: {report["matched"]}/14 matched, '
          'five writes, four refusals and client file continuity checked')
