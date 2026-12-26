"""Exercise the pinned candidate and verify CLI continuity across two real boots."""
import json
from pathlib import Path
import sys

from cli_config import encode
from oracle import LEGACY_VERSION, VERSION, runtime_base
from process import differences, result
import restart_inspect as inspect
import run


def checked_execution(item, binary, oracle, legacy):
    node, base = oracle
    version = LEGACY_VERSION if legacy else VERSION
    expected = []
    for command, daemon in [([node, base / 'cli/bin/paseo'], [node, run.HERE / 'common/cli-peer.mjs',
                                                              runtime_base(base), version]),
                            ([binary], [binary, '--home', '$home', 'daemon', 'start', '--foreground',
                                        '--listen', '127.0.0.1:0', '--json'])]:
        for case in item['cases']:
            if inspect.first(case):
                expected.append((True, daemon))
            expected.append((False, [*command, *case['args']]))
    active, roots = True, []

    def observe(event, values):
        if not active or event != 'subprocess.Popen':
            return
        _, argv, cwd, env = values
        if not expected:
            raise AssertionError('extra process during restart-inspect')
        boot, template = expected.pop(0)
        root = Path(cwd) if boot else Path(cwd).parent
        home = root / '.paseo'
        if boot:
            roots.append(root)
        if (not roots or root != roots[-1] or env.get('PASEO_HOST') is not None
                or Path(env['PASEO_HOME']) != (home if boot else root / 'user/fallback')
                or list(map(str, argv)) != [str(home if part == '$home' else part) for part in template]
                or not boot and (Path(cwd) != root / 'work' or not (home / 'paseo.pid').is_file())):
            raise AssertionError('wrong candidate, order or home in restart-inspect')

    sys.addaudithook(observe)
    try:
        rows = run.execute([item], binary, oracle)
    finally:
        active = False
    if expected or len(roots) != 4 or roots[0] != roots[1] or roots[2] != roots[3] or roots[0] == roots[2]:
        raise AssertionError('restart did not use two separate persistent homes')
    return rows


def check_inspect(item, binary, oracle, rejects, legacy):
    batch = item['cases']
    inspect.check_batch(batch, legacy)
    rejects('mixed inspect profile', inspect.check_batch, batch, not legacy)
    rejects('missing inspect restart', inspect.check_batch, batch[:6], legacy)
    for field, value in [('args', ['inspect']), ('boot', 1), ('step', 7.0), ('related', []),
                         ('expect', 'b000002'), ('behavior_id', inspect.RECOVERY)]:
        changed = [*batch[:6], dict(batch[6], **{field: value}), *batch[7:]]
        rejects('changed inspect ' + field, run.execute, [dict(item, cases=changed)], binary, oracle)

    def report(rows):
        return run.summarize([item], 'agents', {}, rows, legacy=legacy, focused=True)

    rows = checked_execution(item, binary, oracle, legacy)
    summary = report(rows)
    if (len(rows) != 15 or sum(r['node']['success'] for r in rows) != 10
            or any(not r['node']['assertion_ok'] for r in rows)
            or summary['unimplemented_count'] != 1
            or [r['step'] for r in rows if 'record_boot' in r['node']] != [1, 7]
            or [r['step'] for r in rows if 'shutdown_unchanged' in r['node']] != [6, 15]
            or len({rows[i]['node']['stdout_sha256'] for i in (0, 5, 6, 14)}) != 1):
        raise AssertionError('inspect evidence or open restart obligation drift')
    rejects('missing second daemon', report, rows[:6])
    rejects('duplicate boot', report, [*rows[:6], *rows[:6], *rows[12:]])
    rejects('unlinked replay', report, [dict(rows[0], related=[]), *rows[1:]])
    for i, field, value in [(6, 'record_boot', 'same'), (5, 'shutdown_unchanged', False),
                            (6, 'cwd_substituted', 1), (6, 'client_change', 'replaced'),
                            (6, 'records_unchanged', False), (6, 'registries_unchanged', False),
                            (7, 'stdout_sha256', rows[6]['node']['stdout_sha256']),
                            (3, 'stderr_sha256', rows[11]['node']['stderr_sha256']),
                            (1, 'inspect_mismatches', ['Id']), (1, 'exit_code', False)]:
        bad = dict(rows[i]['node'], **{field: value})
        rejects('inspect ' + field, differences, bad, bad, batch[i])
    # Even a failed first action in the new process cannot start with a fresh client file.
    wrong = dict(rows[6]['node'], client_before='absent', client_change='created',
                 assertion_ok=False, success=False)
    broken = rows.copy()
    broken[6] = result(batch[6], wrong, rows[6]['rust'])
    rejects('lost inspect client on restart', report, broken)
    doc = json.loads(inspect.streams(batch[6])[1])
    for key, value in [('Id', 'other'), ('Archived', 0), ('Status', 'idle'), ('CreatedAt', None)]:
        if inspect.mismatches(batch[6], encode(dict(doc, **{key: value}))) != [key]:
            raise AssertionError('lost inspect field or type: ' + key)
    path = Path('/fixture/work')
    for value in ('$work', str(path) + '/other'):
        if inspect.normalize(encode(dict(doc, Cwd=value)), path)[1]:
            raise AssertionError('normalized a false working directory')
    print(f'real {LEGACY_VERSION if legacy else VERSION} CLI restart-inspect: {summary["matched"]}/15 matched, '
          'two boots per peer and first lookup checked', flush=True)
