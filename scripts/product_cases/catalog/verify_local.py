"""Local daemon render coverage and mutations on the candidate's actual results."""
from pathlib import Path
from tempfile import TemporaryDirectory

from cli_list import file_state
import extension_daemon
from extensions import digest, sha


def check_publication():
    with TemporaryDirectory(prefix='rp13b-publication-') as tmp:
        pid = Path(tmp) / 'paseo.pid'
        staged = Path(tmp) / 'ready'
        pid.write_bytes(b'{}')
        staged.write_bytes(b'{"ready":true}')
        staged.chmod(0o600)
        original = file_state(pid)

        class PublishingPath(type(pid)):
            # Force a real rename between the path safety check and open.
            def lstat(self):
                info = super().lstat()
                staged.replace(pid)
                return info

        observed = file_state(PublishingPath(pid))
        if staged.exists() or observed != file_state(pid) or observed.identity == original.identity:
            raise AssertionError('mixed attributes and contents from two PID publications')
        for link in ('symbolic', 'hard'):
            if link == 'symbolic':
                staged.symlink_to(pid.name)
            else:
                staged.hardlink_to(pid)
            try:
                file_state(staged)
            except RuntimeError:
                pass
            else:
                raise AssertionError('accepted a linked publication')
            staged.unlink()


def verify_local(results, rejects):
    check_publication()
    rows = [r for r in results if r.get('journey', '').startswith('local-daemon-')]
    if len(rows) != 50 or not all(r['assertion_ok'] for r in rows):
        raise AssertionError('missing or failed local daemon action')
    flags = ('--format', '--quiet', '--no-color', '--no-headers')
    commands = ('status', 'stop', 'set-password', 'start')
    for op in commands:
        group = [r for r in rows if r['journey'] == 'local-daemon-' + op]
        local = op in ('start', 'set-password')
        accepted = [r for r in group if r['kind'] == 'positive']
        streams = [r['normalized_sha256'] for r in group]
        if ([r['exit_code'] for r in group] != [0] * 10 + [1] * (2 if local else 1) + [0]
                or any(r['args'][:2] != ['daemon', op] for r in group)
                or any('--foreground' not in r['args'] for r in group if op == 'start')
                or any('--remove' not in r['args'] for r in group if op == 'set-password')
                or not set(flags) <= {flag for r in accepted for flag in r['args'][2:]}
                or len(accepted) != 11 or len(set(streams[:6])) != 3 or streams[0] != streams[8]
                or streams[0] != streams[9] or not group[9]['tty'] or streams[3] != streams[-1]
                or streams[6] != sha(b'daemon' + bytes([10])) or streams[6] != streams[7]
                or any(r['config_change'] != ('replaced' if op == 'set-password' and not r['exit_code']
                                              else 'same') for r in group)):
            raise AssertionError('invalid daemon action semantics for ' + op)
        if local and (group[10]['stderr_sha256'] == group[11]['stderr_sha256'] or group[11]['explicit_home']
                      or any('--host' not in r['args'] for r in group[10:12])):
            raise AssertionError('missing local-only rejection for ' + op)
    check = extension_daemon.check
    rejects('missing local step', check, rows[:-1])
    rejects('duplicate local step', check, rows + rows[:1])
    rejects('local order', check, rows[::-1])
    for i, key, value in [(0, 'args', rows[1]['args']), (1, 'step', 2.0), (3, 'normalized_sha256', None),
                          (10, 'exit_code', True), (24, 'config_change', 'same'), (26, 'disk_ok', False),
                          (30, 'normalized_sha256', streams[3]), (37, 'owner_ok', False),
                          (47, 'stderr_sha256', rows[48]['stderr_sha256']), (48, 'explicit_home', True),
                          (49, 'skipped', True)]:
        bad = dict(rows[i], **{key: value})
        bad.pop('evidence_sha256')
        bad['evidence_sha256'] = digest(bad)
        rejects('altered local ' + key, check, [*rows[:i], bad, *rows[i+1:]])
    print('Rust-only daemon: 50 local actions including repeated start and offline config preservation')
    return {f'daemon.{op}:{flag}' for op in commands for flag in flags} | {
        'daemon.start:--host', 'daemon.start:--json', 'daemon.set-password:--host'}
