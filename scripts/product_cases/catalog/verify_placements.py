"""Negative controls for reviewed post-subcommand option evidence."""
from collections import Counter

from extension_placements import check_placements
import extension_lists
from verify_actions import verify_actions
from verify_local import verify_local
from verify_restart import verify_restart
from extensions import digest, sha


def verify_placements(report, rejects):
    index, results = report['inventory'], report['results']
    rows = [r for r in results if 'placement' in r]
    root = results[0]['control_sha256']
    placements = index['additional_global_placements']
    remaining = {s for s in report['unimplemented'] if s.startswith('placement:')}
    covered = {group + '.ls:' + flag for group in ('project', 'workspace', 'agent', 'host')
               for flag in ('--format', '--no-headers', '--no-color', '--quiet')}
    actions = verify_actions(results, rejects) | verify_local(results, rejects) | verify_restart(results, rejects)
    expected = {'placement:' + s for s in placements if not s.endswith(':--version') and s not in covered | actions}
    if (len(placements) != 129 or len(set(placements)) != 129 or remaining != expected
            or remaining or {r['placement'] for r in rows} != set(placements)
            or len({tuple(r['args']) for r in rows}) != len(rows)
            or any(r['args'][-1] != '--help' for r in rows)
            or Counter(r['check'] for r in rows) != {'help': 179, 'version': 75, 'rejection': 129}):
        raise AssertionError('missing or wrongly discharged Rust option placements')
    for label, changed in [('unknown', placements + ['agent.ls:--future']),
                           ('missing', placements[1:]), ('duplicated', placements + placements[:1])]:
        rejects('placement ' + label, check_placements,
                dict(index, additional_global_placements=changed), rows, root)
    rejects('missing placement result', check_placements, index, rows[1:], root)
    rejects('duplicate placement result', check_placements, index, [rows[1], *rows[1:]], root)
    rejects('wrong root version', check_placements, index, rows, '0' * 64)

    def corrupt(label, original, **changes):
        row = dict(original, **changes)
        row.pop('evidence_sha256')
        row['evidence_sha256'] = digest(row)
        bad = [row if r is original else r for r in rows]
        rejects('placement ' + label, check_placements, index, bad, root)

    versions = [r for r in rows if r['check'] == 'version']
    errors = [r for r in rows if r['check'] == 'rejection']
    help_row = next(r for r in rows if r['check'] == 'help')
    corrupt('swapped flag', help_row, placement=errors[-1]['placement'])
    corrupt('unguarded invocation', help_row, args=help_row['args'][:-1])
    corrupt('wrong domain', versions[0], domain='agents')
    corrupt('wrong path', versions[0], stdout_sha256=versions[-1]['stdout_sha256'])
    corrupt('wrong contents', versions[0], version='99.88.77',
            stdout_sha256=sha(b'rust-paseo-agent-archive 99.88.77\n'))
    corrupt('help control', help_row, control_sha256='0' * 64, stdout_sha256='0' * 64)
    corrupt('error message', errors[0], stderr_sha256=errors[-1]['stderr_sha256'])
    corrupt('failed parser', errors[0], exit_code=1)
    corrupt('skipped', errors[-1], skipped=True)
    print(f'Rust-only global options: {len(rows)} probes at {len(placements)} placements, '
          f'{len(remaining)} pending action checks')
    verify_rendering(results, covered, rejects)


def verify_rendering(results, covered, rejects):
    rows = [r for r in results if r.get('journey', '').startswith('render-')]
    actual = {'.'.join(r['args'][:2]) + ':' + flag for r in rows for flag in r['args'][2:]}
    if (len(rows) != 48 or covered - actual or sum(r['tty'] for r in rows) != 4
            or not all(r['assertion_ok'] for r in rows)):
        raise AssertionError('missing candidate list render actions')
    for i in range(0, len(rows), 12):
        group = rows[i:i+12]
        streams = [r['stdout_sha256'] for r in group]
        if (len(set(streams)) != 6 or [r['exit_code'] for r in group] != [0] * 10 + [1, 0]
                or streams[0] != streams[1] or streams[0] != streams[2] or streams[0] != streams[9]
                or streams[3] != streams[5] or streams[5] != streams[11] or streams[6] != streams[7]
                or not group[9]['tty'] or group[10]['trace'][-1] != 'rpc_error'):
            raise AssertionError('invalid output precedence, refusal or recovery')
    check = extension_lists.check_lists
    rejects('missing render action', check, rows[:-1])
    rejects('duplicate render action', check, rows + rows[:1])
    rejects('reordered render action', check, [rows[1], rows[0], *rows[2:]])
    for i, key, value in [(0, 'args', rows[12]['args']), (1, 'step', 2.0), (2, 'trace', rows[14]['trace']),
                          (3, 'stdout_sha256', rows[4]['stdout_sha256']), (4, 'unchanged', False),
                          (5, 'stdout_sha256', rows[0]['stdout_sha256']), (6, 'exit_code', False),
                          (7, 'kind', 'rejection'), (8, 'stdout_sha256', rows[0]['stdout_sha256']),
                          (9, 'tty', False), (10, 'stderr_sha256', sha(b'')), (11, 'skipped', True)]:
        wrong = dict(rows[i], **{key: value})
        wrong.pop('evidence_sha256')
        wrong['evidence_sha256'] = digest(wrong)
        rejects('altered render ' + key, check, [*rows[:i], wrong, *rows[i+1:]])
    print('Rust-only list rendering: 48 actions on four paths, including four private terminal checks')
