"""Check exact lifecycle transitions and mutate the real private restart results."""
from extensions import digest, sha


def verify_restart(results, rejects):
    rows = [r for r in results if r.get('journey') == 'daemon-restart']
    if len(rows) != 14 or not all(r['assertion_ok'] for r in rows):
        raise AssertionError('missing or failed private restart actions')
    import extension_restart
    flags = {'--format', '--quiet', '--no-color', '--no-headers'}
    positive = [r for r in rows if r['kind'] == 'positive']
    streams = [r['normalized_sha256'] for r in rows]
    if (len(positive) != 12 or not flags <= {a for r in positive for a in r['args'][2:]}
            or [r['step'] for r in rows] != list(range(1, 15))
            or [r['exit_code'] for r in rows] != [0] * 10 + [1, 1, 0, 0]
            or [r['previous'] for r in rows] != ['absent'] + ['clean'] * 9 + ['live', 'paused', 'killed', 'clean']
            or [r['journal'] for r in rows] != ['created'] + ['replaced'] * 9 + ['same'] * 2 + ['replaced'] * 2
            or rows[10]['stderr_sha256'] == rows[11]['stderr_sha256'] or '--force' in rows[11]['args']
            or '--force' not in rows[12]['args'] or '--kill-timeout' not in rows[12]['args']
            or len(set(streams[:6])) != 3 or len({streams[i] for i in (0, 1, 2, 8, 9)}) != 1
            or len({streams[i] for i in (3, 5, 12, 13)}) != 1 or not rows[9]['tty']
            or streams[6] != streams[7] or streams[6] != sha(b'daemon\n')):
        raise AssertionError('wrong private restart lifecycle, command or output')
    check = extension_restart.check
    rejects('missing restart', check, rows[:-1])
    rejects('extra restart', check, rows + rows[:1])
    rejects('swapped restart', check, rows[::-1])
    for i, key, value in [(0, 'previous', 'clean'), (1, 'step', 2.0), (3, 'normalized_sha256', streams[0]),
                          (4, 'disk_ok', 1), (5, 'owner_ok', False), (9, 'tty', False),
                          (10, 'stderr_sha256', rows[11]['stderr_sha256']), (11, 'journal', 'replaced'),
                          (11, 'exit_code', True), (12, 'previous', 'clean'), (12, 'args', rows[11]['args']),
                          (12, 'elapsed_ok', False), (13, 'skipped', True)]:
        bad = dict(rows[i], **{key: value})
        bad.pop('evidence_sha256')
        bad['evidence_sha256'] = digest(bad)
        rejects('altered private restart ' + key, check, [*rows[:i], bad, *rows[i+1:]])
    print('Rust-only restart: 14 steps, timeout, forced replacement and clean recovery checked')
    return {'daemon.restart:' + flag for flag in flags}
