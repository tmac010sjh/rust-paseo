"""Corrupt redacted evidence after real doctor runs against the offline peer."""
from extension_doctor import check_doctor
from extension_remote import check_remote
from extensions import digest


def verify_doctor(report, rejects):
    rows = [r for r in report['results'] if r.get('journey') == 'doctor-peer']
    if ([r['scenario'] for r in rows] != ['protocol', 'no-capability', 'disabled', 'connected',
                                         'disconnected', 'unknown', 'rpc-error', 'wrong-id-timeout',
                                         'hello-timeout', 'recovered']
            or any(not r['assertion_ok'] for r in rows)
            or [r['exit_code'] for r in rows] != [1] + [0] * 9
            or [len(r['trace']) for r in rows] != [2, 2, 4, 4, 4, 4, 4, 4, 2, 4]
            or any(gap.startswith('doctor:') for gap in report['unimplemented'])):
        raise AssertionError('incomplete local doctor coverage')
    rejects('missing doctor timeout', check_doctor, rows[:8] + rows[9:])
    rejects('duplicate doctor response', check_doctor, rows[:-1] + [rows[3]])
    for n, key, value in [(0, 'exit_code', 0), (1, 'trace', rows[2]['trace']), (2, 'unchanged', False),
                          (3, 'normalized_sha256', rows[4]['normalized_sha256']), (4, 'step', 5.0),
                          (5, 'observation', 'other'), (6, 'trace', rows[7]['trace']),
                          (7, 'deadline_ok', False), (8, 'trace', ['hello']), (9, 'skipped', True)]:
        row = dict(rows[n], **{key: value})
        row.pop('evidence_sha256')
        row['evidence_sha256'] = digest(row)
        rejects('doctor peer ' + key, check_doctor, [*rows[:n], row, *rows[n + 1:]])
    print('Rust-only offline peer: 10 doctor scenarios including protocol, relay states and two deadlines')
    verify_remote(report, rejects)


def verify_remote(report, rejects):
    rows = [r for r in report['results'] if r.get('journey') == 'doctor-remote']
    if ([r['scenario'] for r in rows] != ['offline', 'offline-table', 'blank', 'mixed-home', 'mixed-hosts',
                                         'mixed-env', 'protocol', 'no-capability', 'disabled', 'connected',
                                         'disconnected', 'unknown', 'rpc-error', 'wrong-id-timeout',
                                         'hello-timeout', 'recovered']
            or [r['exit_code'] for r in rows] != [0, 0] + [1] * 5 + [0] * 9
            or [len(r['trace']) for r in rows] != [0] * 6 + [2, 2] + [4] * 6 + [1, 4]
            or not all(r['assertion_ok'] for r in rows)):
        raise AssertionError('incomplete remote doctor coverage')
    rejects('missing offline target', check_remote, rows[1:])
    rejects('duplicate remote doctor', check_remote, [rows[1], *rows[1:]])
    for n, key, value in [(0, 'trace', ['hello']), (1, 'stdout_sha256', rows[0]['stdout_sha256']),
                          (2, 'exit_code', False), (3, 'stderr_sha256', rows[4]['stderr_sha256']),
                          (4, 'args', rows[8]['args']), (5, 'kind', 'positive'), (6, 'exit_code', 0),
                          (7, 'unchanged', False), (8, 'scenario', 'connected'), (9, 'step', 10.0),
                          (10, 'stdout_sha256', '0' * 64), (11, 'assertion_ok', 1), (12, 'skipped', True),
                          (13, 'deadline_ok', False), (14, 'trace', ['hello', 'hello']), (15, 'trace', [])]:
        row = dict(rows[n], **{key: value})
        row.pop('evidence_sha256')
        row['evidence_sha256'] = digest(row)
        rejects('remote doctor ' + key, check_remote, [*rows[:n], row, *rows[n + 1:]])
    print('Rust-only remote doctor: 16 CLI actions, six without connections, one silent handshake, two deadlines')
