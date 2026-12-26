"""Real CLI list journeys and changes that must not pass as equivalent."""
from collections import Counter
import copy
import json
from pathlib import Path
import sys

import run
from cli_config import fingerprint
from cli_list import attach_cli_list, cli_list_side, list_groups
from process import differences, result
from stored_agents import JOURNEY, RECORDS
from verify_cli_host import check_hosts


def execute_checked(items, cases, binary, oracle):
    # Observe real launches without wrapping or replacing Popen. Do not keep
    # process environments, resolved homes or unreviewed argv in evidence.
    node, base = oracle
    pending = Counter((case['journey'] == JOURNEY, *command, *case['args']) for case in cases
                      for command in ((str(binary),), (node, str(base / 'cli/bin/paseo'))))
    active = True

    def observe(event, values):
        if not active or event != 'subprocess.Popen':
            return
        _, argv, cwd, env = values
        if Path(cwd).name != 'work':  # Daemon runs in the private root.
            return
        command = tuple(map(str, argv))
        root = Path(cwd).parent
        files = list((root / '.paseo/agents').glob('*/*.json'))
        invocation = (bool(files), *command)
        if pending[invocation] <= 0:
            raise AssertionError('unexpected list invocation, fixture or candidate')
        if files:
            records = [json.loads(p.read_bytes()) for p in files]
            if (len(records) != len(RECORDS) or {r['id'][:7] for r in records} != RECORDS.keys()
                    or any(r['cwd'] != str(cwd) or r['lastStatus'] != 'closed' or r['resumeOnStartup'] is not False
                           or 'persistence' in r for r in records)):
                raise AssertionError('missing or unsafe durable agent records')
        pending[invocation] -= 1
        target = (Path(cwd) / command[command.index('--home') + 1]).resolve()
        if (target != root / '.paseo' or Path(env['HOME']) != root / 'user'
                or Path(env['PASEO_HOME']) != root / 'user/fallback' or 'PASEO_HOST' in env):
            raise AssertionError('CLI --home precedence not exercised')

    sys.addaudithook(observe)
    try:
        rows = run.execute(items, binary, oracle)
    finally:
        active = False  # Python hooks live until interpreter shutdown.
    if any(pending.values()):
        raise AssertionError('missing real CLI list launch')
    return rows


def check_legacy_split(cases, rows, oracle, current, rejects):
    plan, new_oracle = current
    new = [c for i in plan for c in i['cases'] if c.get('driver') == 'cli-list']
    rejects('new CLI on historical server profile', cli_list_side, new, oracle)
    rejects('old CLI on current server profile', cli_list_side, cases, new_oracle)
    rejects('one journey spliced across versions', list_groups, [*cases[:-1], new[-1]])
    for old, row, now in zip(cases, rows, new, strict=True):
        if (any(old[k] != now[k] for k in ('args', 'step', 'journey', 'domain', 'scenario'))
                or old['behavior_id'] != 'legacy:' + now['behavior_id']
                or old['case_id'] != now['case_id'].replace('.v021.', '.v0182.')
                or any(not link.startswith('legacy:') for link in old['related'])):
            raise AssertionError('wrong CLI list version or command')
        if old['scenario'] in ('label-no-equals', 'label-no-key', 'stored-no-equals', 'stored-empty-key'):
            if old['expect'] != ('ids' if old['journey'] == JOURNEY else 'json') or now['expect'] != 'invalid-label':
                raise AssertionError('unreviewed cross-version label expectations')
            rejects('legacy label cannot satisfy current refusal', differences, row['node'], row['node'], now)
        elif old['expect'] != now['expect'] or old.get('short_ids') != now.get('short_ids'):
            raise AssertionError('unexpected CLI list outcome drift')


def check_cli_list(plan, binary, oracle, rejects, *, legacy=False, current=None):
    items = [dict(i, cases=cs) for i in plan
             if (cs := [c for c in i['cases'] if c.get('driver') == 'cli-list'])]
    cases = [c for item in items for c in item['cases']]
    if (Counter(c['domain'] for c in cases) != {'agents': 23, 'projects': 7, 'terminal': 4,
                                              'services': 2, 'transport': 14}
            or sum(c['journey'] == JOURNEY for c in cases) != 13
            or any('action' not in i['unimplemented'] for i in items)
            or any(len(c['related']) != (0 if c['assertion'] == 'rejection' else 3)
                   for c in cases if c['journey'] != 'cli-host')):
        raise AssertionError('missing CLI list actions, obligations or associations')
    wire = ('legacy:' if legacy else '') + 'ws:session.in:fetch_workspaces_request'
    rejects('detached CLI list call', lambda p: attach_cli_list(p, legacy=legacy),
            [dict(i, cases=[]) for i in plan if i['behavior_id'] != wire])
    agents = [c for c in cases if c['domain'] == 'agents']
    rejects('missing populated CLI journey', list_groups, [c for c in agents if c['journey'] != JOURNEY])
    altered = copy.deepcopy(agents)
    next(c for c in altered if c['scenario'] == 'stored-default')['short_ids'].reverse()
    rejects('reordered list of short IDs', list_groups, altered)
    rejects('dropped CLI list step', list_groups, agents[:-1])
    rejects('duplicate CLI list step', list_groups, agents + [agents[0]])
    for key, value in [('step', True), ('boot', True), ('args', ['--json']), ('related', ['cli:ls']),
                       ('expect', 'silent'), ('behavior_id', 'cli:terminal.ls')]:
        altered = copy.deepcopy(agents)
        first = min(altered, key=lambda c: c['step'])
        first[key] = value
        rejects('mutated CLI list ' + key, list_groups, altered)

    rows = execute_checked(items, cases, binary, oracle)
    report = run.summarize(items, 'all', {}, rows, legacy=legacy, focused=True)
    if legacy:
        check_legacy_split(cases, rows, oracle, current, rejects)
    if failures := [r['case_id'] for r in rows if not r['node']['assertion_ok']]:
        raise AssertionError('Node CLI list contract drift: ' + ', '.join(failures))
    check_hosts(items, rows, rejects, legacy)
    if (sum(r['node']['success'] for r in rows) != (41 if legacy else 37)
            or sum(r['node']['client_change'] == 'created' for r in rows) != 6
            or any((d in report['no_dual_success']) == any(r['rust']['success'] for r in rows if r['domain'] == d)
                   for d in {c['domain'] for c in cases})):
        raise AssertionError('CLI list success or client lifecycle not accounted for')
    pairs = {(c['domain'], c['scenario']): (c, row) for c, row in zip(cases, rows, strict=True)}
    for name in ('home-conflict', 'home-same-path', 'home-repeat'):
        case, row = pairs['projects', name]
        duplicate = case['args'][1] == case['args'][-2]
        if (duplicate != (name == 'home-repeat') or row['node']['success'] != duplicate
                or row['node']['client_after'] != ('private' if duplicate else 'absent')):
            raise AssertionError('incorrect duplicate --home selection or validation order')
    visible = {'stored-default': b'b000002\na000001\nc000003\n', 'stored-miss': b'',
               'stored-background': b'b000002\nd000004\na000001\nc000003\n',
               'stored-all': b'e000005\nb000002\nd000004\na000001\nc000003\n'}
    if legacy:
        visible.update({'stored-no-equals': visible['stored-default'], 'stored-empty-key': b'c000003\n'})
    for scenario, expected in visible.items():
        if pairs['agents', scenario][1]['node']['stdout_sha256'] != fingerprint(expected):
            raise AssertionError('incorrect populated CLI ordering or visibility: ' + scenario)
    names = ('label-no-equals', 'label-no-key', 'thinking-space')
    transitions = ('created', 'same', 'same') if legacy else ('same', 'same', 'created')
    if tuple(pairs['agents', name][1]['node']['client_change'] for name in names) != transitions:
        raise AssertionError('wrong connection order for label or thinking validation')
    wrong_label = pairs['agents', 'thinking-space' if legacy else 'label-no-equals'][1]['node']['stderr_sha256']
    for domain, name, key, value in [
            ('agents', 'stored-default', 'record_boot', 'same'),
            ('agents', 'stored-global', 'id_output', 'full'),
            ('agents', 'stored-default', 'stdout_sha256', fingerprint(b'a000001\nb000002\nc000003\n')),
            ('agents', 'stored-retry', 'records_unchanged', False),
            ('agents', 'stored-equals', 'registries_unchanged', 1),
            ('agents', 'stored-last-label', 'stdout_sha256', fingerprint(b'a000001\n')),
            ('agents', 'stored-miss', 'stdout_sha256', fingerprint(b'\n')),
            ('agents', 'stored-intersection', 'stdout_sha256', fingerprint(b'b000002\nc000003\n')),
            ('agents', 'stored-thinking', 'stdout_sha256', fingerprint(b'')),
            ('agents', 'label-no-key', 'stderr_sha256', wrong_label),
            ('agents', 'thinking-space', 'client_after', 'absent'),
            ('agents', 'thinking-space', 'exit_code', True),
            ('agents', 'first-json', 'stdout_sha256', fingerprint(b'[]')),
            ('agents', 'quiet-over-json', 'stdout_sha256', fingerprint(b'[]\n')),
            ('agents', 'retry-json', 'client_change', 'replaced'),
            ('projects', 'home-conflict', 'client_after', 'private'),
            ('projects', 'home-same-path', 'stderr_sha256', fingerprint(b'')),
            ('projects', 'home-repeat', 'fallback_unchanged', False),
            ('projects', 'first-json', 'client_after', 'permissions'),
            ('projects', 'background', 'cwd_unchanged', False),
            ('terminal', 'all-conflicts-workspace', 'stderr_sha256', '0' * 64),
            ('terminal', 'cwd', 'config_unchanged', 1),
            ('services', 'all', 'client_before', 'invalid')]:
        case, row = pairs[domain, name]
        bad = dict(row['node'], **{key: value})
        rejects('CLI list equal bad evidence: ' + name + '/' + key, differences, bad, bad, case)

    case, row = pairs['agents', 'stored-default']
    full = b'b0000020-0000-4000-8000-000000000000\na0000010-0000-4000-8000-000000000000\nc0000030-0000-4000-8000-000000000000\n'
    long_ids = dict(row['node'], stdout_sha256=fingerprint(full), id_output='full', assertion_ok=False, success=False)
    if 'id_output' not in differences(row['node'], long_ids, case):
        raise AssertionError('full IDs were normalized into short IDs')
    fabricated = dict(long_ids, id_output='short')
    rejects('false populated list classification', differences, fabricated, fabricated, case)

    # Missing state cannot be credited even when output and exit are identical.
    case, row = pairs['agents', 'retry-json']
    impossible = dict(row['node'], client_change='created', assertion_ok=False, success=False)
    rejects('existing client cannot be created', differences, impossible, impossible, case)
    absent = dict(row['node'], client_after='absent', client_before='absent', assertion_ok=False, success=False)
    altered = result(case, row['node'], absent)
    if altered['status'] != 'different' or 'client_after' not in altered['differences']:
        raise AssertionError('same empty array hid missing CLI client file')
    # Force a broken handoff on a failed row regardless of candidate support.
    faulty = [result(case, absent, r['rust']) if r is row else r for r in rows]
    rejects('CLI list state skipped after successful action',
            lambda: run.summarize(items, 'all', {}, faulty, legacy=legacy, focused=True))
    same_streams = sum(all(r['node'][k] == r['rust'][k] for k in ('exit_code', 'stdout_sha256', 'stderr_sha256'))
                       for r in rows)
    print(f'real {report["upstream_version"]} CLI lists: {report["matched"]}/{len(rows)} matched; '
          f'{same_streams} identical exits + streams; client lifecycle and populated filtering checked')
