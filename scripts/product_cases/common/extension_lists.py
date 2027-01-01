"""Exercise post-subcommand render flags on fixed, nonempty Rust CLI responses."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import select
import socket
import subprocess
import tempfile
import termios

from extension_doctor import read_cli_hello, receive, reply
from extensions import digest, sha
from oracle import isolated_env


# The left side describes the wire input. The right side describes the display
# records and column order independently. No CLI output is used as a fixture.
AGENT_ID = 'abcdeff0-0000-4000-8000-00000000000'
FUTURE = '2099-01-01T00:00:00Z'
COLUMNS = {
    # Quiet output uses the same seven characters as the ID column, even on collisions.
    'agent': ('shortId', [('ID', 'shortId'), ('NAME', 'name'), ('PROVIDER', 'provider'), ('THINKING', 'thinking'),
                     ('STATUS', 'status'), ('CWD', 'cwd'), ('CREATED', 'created')]),
    'project': ('projectId', [('PROJECT ID', 'projectId'), ('NAME', 'name'), ('KIND', 'kind'), ('PATH', 'path')]),
    'workspace': ('workspaceId', [('WORKSPACE ID', 'workspaceId'), ('PROJECT', 'project'), ('NAME', 'name'),
                                  ('ISOLATION', 'isolation'), ('CWD', 'cwd')]),
    'host': ('registrationId', [('ID', 'registrationId'), ('LABEL', 'label'), ('SERVER', 'serverId'),
                               ('ENABLED', 'enabled'), ('STATUS', 'status')]),
}
FLAGS = ('--format', '--no-color', '--no-headers', '--quiet')
COVERED = {f'{group}.ls:{flag}' for group in COLUMNS for flag in FLAGS}
STEPS = [
    ('default', [], 'table'), ('table', ['--format', 'table'], 'table'),
    ('alias', ['--format=cli'], 'table'), ('json', ['-o', 'json'], 'json'),
    ('yaml', ['--format', 'yaml'], 'yaml'), ('override', ['--format', 'yaml', '--json'], 'json'),
    ('quiet', ['--quiet'], 'ids'), ('short-quiet', ['--json', '-q'], 'ids'),
    ('no-headers', ['--no-headers'], 'body'), ('no-color', ['--no-color'], 'table'),
    ('refused', ['--format=json'], 'error'), ('recovered', ['--format=json'], 'json'),
]


MANAGER = 'fixture-manager'


def host_summary(row):
    rid = row['registrationId']
    return dict(registrationId=rid, serverId=row['serverId'], label=row['label'],
                source=dict(id='local', key=rid), metadata=row.get('metadata', {}),
                enabled=row['enabled'], status=row['status'], targetDescription='local fixture',
                lastOnlineAt=None, nextRetryAt=None, error=None)


def host_directory(rows):
    return {'self': {'serverId': MANAGER}, 'hosts': [host_summary(row) for row in rows]}


def stop_error(agent, pid):
    details = (f'phase=cancel_agent; currentAgent={agent}; confirmedStopped=[]; '
               f'requestPrefix=cli-{pid}-; inspect the target and retry stop to confirm termination')
    error = dict(code='action_refused', message='Fixture refused', details=details)
    return (json.dumps(dict(error=error), indent=2) + '\n').encode()


def fixture(group):
    page = dict(hasMore=False, nextCursor=None)
    if group == 'agent':
        # Future dates exercise the clock-skew branch without masking timestamps.
        agents = [dict(id=AGENT_ID + str(i), provider='pi', cwd='/fixture', createdAt=FUTURE,
                       updatedAt=FUTURE, status=status, title=title)
                  for i, status, title in [(1, 'idle', '甲'), (2, 'running', 'Beta')]]
        request = dict(type='fetch_agents_request', scope='active', page=dict(limit=200))
        payload = dict(entries=[dict(agent=a) for a in agents], pageInfo=page)
        rows = [dict(id=AGENT_ID + str(i), shortId='abcdeff', name=title, provider='pi', thinking='auto',
                     status=status, cwd='/fixture', created='just now', background=False, labels={}, workspaceId=None)
                for i, title, status in [(2, 'Beta', 'running'), (1, '甲', 'idle')]]
        return request, 'fetch_agents_response', payload, rows
    if group == 'project':
        records = [dict(projectId='p1', projectDisplayName='甲', projectRootPath='/p1', projectKind='non_git'),
                   dict(projectId='p2', projectDisplayName='Beta', projectRootPath='/p2', projectKind='git')]
        rows = [dict(projectId='p1', name='甲', kind='non_git', path='/p1'),
                dict(projectId='p2', name='Beta', kind='git', path='/p2')]
        return dict(type='project.list.request'), 'project.list.response', dict(projects=records), rows
    if group == 'workspace':
        records = [dict(id='w1', projectDisplayName='甲', name='a', workspaceDirectory='/a', workspaceKind='directory'),
                   dict(id='w2', projectDisplayName='Beta', name='b', workspaceDirectory='/b', workspaceKind='worktree')]
        request = dict(type='fetch_workspaces_request', page=dict(limit=200), filter=dict(includeBackground=False))
        rows = [dict(workspaceId='w1', project='甲', name='a', cwd='/a', isolation='local', background=False),
                dict(workspaceId='w2', project='Beta', name='b', cwd='/b', isolation='worktree', background=False)]
        return request, 'fetch_workspaces_response', dict(entries=records, pageInfo=page), rows
    if group == 'host':
        rows = [dict(registrationId='h1', label='甲', serverId='srv_a', enabled=False, status='disabled'),
                dict(registrationId='h2', label='Beta', serverId='srv_b', enabled=False, status='disabled')]
        return dict(type='hosts.list.request'), 'hosts.list.response', dict(directory=host_directory(rows)), [host_summary(row) for row in rows]
    raise ValueError('unreviewed Rust list path')


def scalar(value):
    return json.dumps(value, ensure_ascii=False)


def yaml(value, indent=''):
    pairs = value.items() if isinstance(value, dict) else enumerate(value)
    for key, child in pairs:
        head = indent + (scalar(key) + ':' if isinstance(value, dict) else '-')
        if child and isinstance(child, (list, dict)):
            yield head
            yield from yaml(child, indent + '  ')
        else:
            yield head + ' ' + json.dumps(child, ensure_ascii=False, separators=(',', ':'))


def render(group, rows, fmt):
    key, columns = COLUMNS[group]
    # paseo-storage enables serde_json preserve_order for the linked CLI.
    if fmt == 'json':
        return json.dumps(rows, ensure_ascii=False, indent=2)
    if fmt == 'yaml':
        return '\n'.join(yaml(rows))
    if fmt == 'ids':
        return '\n'.join(row[key] for row in rows)
    if fmt not in ('table', 'body'):
        raise ValueError('unreviewed Rust list format')
    lines = [[label for label, _ in columns]] if fmt == 'table' else []
    for row in rows:
        lines.append([row[k] if isinstance(row[k], str) else scalar(row[k]) for _, k in columns])
    widths = [max(map(len, col)) for col in zip(*lines, strict=True)]
    return '\n'.join('  '.join([*(v.ljust(widths[i]) for i, v in enumerate(line[:-1])), line[-1]]) for line in lines)


def cases():
    for group in COLUMNS:
        request, kind, payload, rows = fixture(group)
        for step, (scenario, options, fmt) in enumerate(STEPS, 1):
            args = [group, 'ls', *options]
            if fmt == 'error':
                response = ('rpc_error', dict(requestType=request['type'], code='list_refused', error='Fixture refused'))
                err = json.dumps(dict(error=dict(code='list_refused', message='Fixture refused')), indent=2)
                outputs = (1, sha(b''), sha((err + '\n').encode()))
            else:
                response = (kind, payload)
                outputs = (0, sha((render(group, rows, fmt) + '\n').encode()), sha(b''))
            meta = dict(domain='extensions', behavior_id=f'rust:cli:{group}.ls', journey=f'render-{group}-list',
                        case_id=f'rp13b.extensions.cli.{group}.ls.render-{scenario}.r1', step=step,
                        scenario=scenario, args=args, tty=scenario == 'no-color',
                        kind='rejection' if fmt == 'error' else 'positive')
            meta['case_sha256'] = digest([meta, request, response, outputs])
            yield meta, [(request, response)], outputs


@contextmanager
def terminal(enabled):
    if not enabled:
        yield None, subprocess.PIPE
        return
    master, slave = os.openpty()
    try:
        modes = termios.tcgetattr(slave)
        modes[1] &= ~termios.OPOST
        termios.tcsetattr(slave, termios.TCSANOW, modes)
        yield master, slave
    finally:
        os.close(slave)
        os.close(master)


def read_terminal(master):
    data = b''
    while select.select([master], [], [], 0)[0]:
        if len(data) > 8192:
            raise ValueError('oversized terminal output')
        chunk = os.read(master, 4096)
        if not chunk:
            break
        data += chunk
    return data


def check_request(frame, request, key, cwd):
    expected = dict(request, requestId=key)
    if expected.get('cwd') == '$cwd':
        expected['cwd'] = str(cwd.resolve())
    if expected.get('messageId') == '$uuid':
        message_id = frame['message']['messageId']
        if not re.fullmatch('[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}', message_id):
            raise ValueError('invalid message ID')
        expected['messageId'] = message_id
    if digest(frame) != digest(dict(type='session', message=expected)):
        raise ValueError('unexpected render request')


def exchange(listener, pid, calls, cwd):
    conn, _ = listener.accept()
    with conn, conn.makefile('rb') as stream:
        conn.settimeout(6)
        read_cli_hello(stream, conn, pid)
        hello = dict(status='server_info', protocolVersion=1, version='0.21.0')
        if calls[0][0]['type'].startswith('hosts.'):
            hello.update(serverId=MANAGER, features=dict(connectedHosts=True))
        if calls[-1][0]['type'] == 'send_agent_message_request':
            hello.update(features=dict(nonAgentMessageQueue=True))
        reply(conn, 'status', **hello)
        trace = []
        for n, (request, (kind, fields)) in enumerate(calls, 1):
            frame = receive(stream)
            key = f'cli-{pid}-{n}'
            check_request(frame, request, key, cwd)
            if kind == 'send_agent_message_response':
                fields = dict(fields, accepted=True, agentId=request['agentId'],
                              messageId=frame['message']['messageId'])
            reply(conn, kind, requestId=key, **fields)
            trace.extend([frame['message']['type'], kind])
        if stream.read(1) not in (b'', b'\x88'):
            raise ValueError('unexpected additional request')
        return trace


def valid(row, outputs):
    return row['unchanged'] and (row['exit_code'], row['stdout_sha256'], row['stderr_sha256']) == outputs


def probe(binary, meta, calls, outputs):
    with tempfile.TemporaryDirectory(prefix='rp13b-render-') as tmp, socket.socket() as listener:
        root = Path(tmp)
        home = root / 'home'
        home.mkdir(mode=0o700)
        before = (home.stat().st_ctime_ns, root.stat().st_ctime_ns)
        listener.bind(('127.0.0.1', 0))
        port = listener.getsockname()[1]
        if port == 6767:
            raise RuntimeError('reserved list port')
        listener.listen(1)
        listener.settimeout(6)
        args = [binary, '--host', f'ws://127.0.0.1:{port}/ws', *meta['args']]
        env = dict(isolated_env(home), PATH=str(root / 'empty'), TERM='xterm-256color')
        del env['NO_COLOR']
        with terminal(meta['tty']) as (master, stdout), subprocess.Popen(
                args, cwd=root, env=env, stdin=subprocess.DEVNULL, start_new_session=True,
                stdout=stdout, stderr=subprocess.PIPE) as proc:
            try:
                trace = exchange(listener, proc.pid, calls, root)
                out, err = proc.communicate(timeout=6)
                if master is not None:
                    out = read_terminal(master)
            except (OSError, ValueError, AssertionError, KeyError, TypeError, AttributeError, subprocess.TimeoutExpired):
                raise RuntimeError('Rust render exchange failed: ' + meta['case_id']) from None
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.communicate()
        if select.select([listener], [], [], 0)[0]:
            raise RuntimeError('unexpected second list connection')
        unchanged = (list(root.iterdir()) == [home] and not home.is_symlink() and not any(home.iterdir())
                     and before == (home.stat().st_ctime_ns, root.stat().st_ctime_ns))
        if meta['behavior_id'] == 'rust:cli:agent.stop' and meta['scenario'] == 'refused':
            agent = calls[-1][0]['agentId']
            # Only normalize after validating the complete live PID-bound diagnostic.
            if err == stop_error(agent, proc.pid):
                err = stop_error(agent, '$PID')
            else:
                unchanged = False
        row = dict(meta, exit_code=proc.returncode, stdout_sha256=sha(out), stderr_sha256=sha(err),
                   trace=trace, unchanged=unchanged)
        row['assertion_ok'] = valid(row, outputs)
        row['evidence_sha256'] = digest(row)
        return row


def check_lists(rows):
    check_rendering(rows, cases())


def check_rendering(rows, contracts):
    fields = {'exit_code', 'stdout_sha256', 'stderr_sha256', 'trace', 'unchanged', 'assertion_ok', 'evidence_sha256'}
    for row, (meta, calls, outputs) in zip(rows, contracts, strict=True):
        if (not isinstance(row, dict) or row.keys() != meta.keys() | fields
                or digest({k: row[k] for k in meta}) != digest(meta)
                or type(row['exit_code']) is not int or type(row['unchanged']) is not bool
                or row['trace'] != [label for request, response in calls for label in (request['type'], response[0])]
                or any(not isinstance(row[k], str) or not re.fullmatch('[0-9a-f]{64}', row[k])
                       for k in ('stdout_sha256', 'stderr_sha256'))
                or row['assertion_ok'] is not valid(row, outputs)
                or row['evidence_sha256'] != digest({k: v for k, v in row.items() if k != 'evidence_sha256'})):
            raise ValueError('inconsistent Rust render evidence: ' + meta['case_id'])
