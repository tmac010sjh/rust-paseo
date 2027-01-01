"""Independent coverage and evidence mutations for CLI actions on an offline peer."""
from pathlib import Path

import extension_actions
from extension_lists import check_request
from extensions import digest, sha

PATHS = ('host.add', 'host.inspect', 'host.disable', 'host.enable', 'host.update', 'host.rm',
         'project.create', 'project.rename', 'project.delete', 'workspace.archive', 'agent.inspect', 'agent.import',
         'agent.stop', 'agent.archive', 'agent.send', 'agent.logs', 'agent.run')
FLAGS = ('--format', '--no-color', '--no-headers', '--quiet')


def verify_actions(results, rejects):
    rows = [r for r in results if r.get('journey', '').startswith('action-')]
    if len(rows) != 204 or not all(r['assertion_ok'] for r in rows):
        raise AssertionError('missing or failed Rust render actions')
    for i, path in enumerate(PATHS):
        batch = rows[i * 12:(i + 1) * 12]
        streams = [r['stdout_sha256'] for r in batch]
        success = [r for r in batch if r['kind'] == 'positive']
        flags = {arg for r in success for arg in r['args'][2:]}
        count = 2 if path in ('host.add', 'host.inspect', 'project.rename', 'agent.inspect', 'agent.import') else 4
        if (any(r['behavior_id'] != 'rust:cli:' + path or r['args'][:2] != path.split('.')
                or len(r['trace']) != count for r in batch)
                or [r['step'] for r in batch] != list(range(1, 13))
                or [r['exit_code'] for r in batch] != [0] * 10 + [1, 0]
                or len(success) != 11 or not set(FLAGS) <= flags or '--json' not in flags
                or batch[10]['trace'][-1] != 'rpc_error' or batch[10]['args'] != batch[11]['args']
                or batch[10]['trace'][:-1] != batch[11]['trace'][:-1]
                or streams[0] != streams[1] or streams[0] != streams[2] or streams[0] != streams[9]
                or streams[3] != streams[5] or streams[3] != streams[11] or not batch[9]['tty']
                or len({streams[j] for j in (0, 3, 4)}) != 3
                or (streams[0] == streams[8]) != (path not in ('project.create', 'project.rename', 'agent.send', 'agent.run'))):
            raise AssertionError('missing action semantics for ' + path)
        if path == 'agent.run':
            expected = ['fetch_workspaces_request', 'fetch_workspaces_response', 'agent.create.request']
            if (any(r['trace'][:3] != expected or '--no-wait' not in r['args'] for r in batch)
                    or any(r['trace'][3] != 'agent.create.response' for r in success)
                    or streams[6] != sha(b'abcdeff0-0000-4000-8000-000000000001\n')):
                raise AssertionError('missing offline workspace, create or agent ID')
        if path == 'agent.logs':
            if streams[6] != sha('[User] 甲'.encode() + bytes([10])) or streams[7] != sha(b''):
                raise AssertionError('lost quiet log behavior')
        elif streams[6] != streams[7] or streams[6] in (sha(b''), streams[0], streams[3]):
            raise AssertionError('wrong quiet output for ' + path)
    check = extension_actions.check
    rejects('omitted action', check, rows[:-1])
    rejects('extra action', check, [*rows, rows[0]])
    rejects('reordered actions', check, [rows[1], rows[0], *rows[2:]])
    for i, key, value in [(0, 'args', rows[1]['args']), (1, 'step', 2.0), (2, 'trace', []),
                          (3, 'stdout_sha256', rows[4]['stdout_sha256']), (4, 'unchanged', False),
                          (9, 'tty', False), (10, 'stderr_sha256', sha(b'')), (11, 'skipped', True),
                          (30, 'trace', rows[30]['trace'][2:]), (59, 'exit_code', False),
                          (177, 'kind', 'rejection'), (179, 'case_sha256', rows[178]['case_sha256'])]:
        bad = dict(rows[i], **{key: value})
        bad.pop('evidence_sha256')
        bad['evidence_sha256'] = digest(bad)
        rejects('altered action ' + key, check, [*rows[:i], bad, *rows[i + 1:]])
    for request, field, bad in [({'cwd': '$cwd'}, 'cwd', '/wrong'),
                                ({'messageId': '$uuid'}, 'messageId', '11111111-1111-1111-8111-111111111111'),
                                ({'limit': 1}, 'limit', True), ({'limit': 1}, 'requestId', 'cli-1-2')]:
        message = dict(request, requestId='cli-1-1')
        message[field] = bad
        rejects('wrong render request ' + field, check_request,
                dict(type='session', message=message), request, 'cli-1-1', Path('.'))
    print('Rust-only rendering: 204 actions on 17 paths with correlated errors and retries')
    return {path + ':' + flag for path in PATHS for flag in FLAGS} | {'agent.logs:--json'}
