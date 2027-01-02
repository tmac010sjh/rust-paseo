"""Private WS receipts for CLI actions. No daemon, model or session dispatch."""
from contextlib import nullcontext
import json
import os
from pathlib import Path
import re
import select
import socket
import subprocess
import tempfile
import time

from . import host_peer
from .node_batch import admitted_node
from .profiles import catalog, unique
from cli_config import encode, fingerprint
from cli_list import classify, file_state, transition
from extension_actions import SNAPSHOT
from extension_lists import read_terminal, terminal
from .render_history import fixture
from oracle import isolated_env
from prompt_file import UUID, greeting, receive, reply, upgrade

HOSTS = ['localhost', '.example.test']
WORKSPACE = dict(id='w-one', workspaceDirectory='/fixture', projectId='p-one',
                 projectDisplayName='fixture', projectRootPath='/fixture', projectKind='non_git',
                 workspaceKind='directory', name='fixture', status='done', activityAt=None)
CAPS = dict.fromkeys(('supportsStreaming', 'supportsSessionPersistence', 'supportsDynamicModes',
                      'supportsMcpServers', 'supportsReasoningStream', 'supportsToolInvocations'), False)
AGENT = dict(SNAPSHOT, status='running', model=None, lastUserMessageAt=None, capabilities=CAPS,
             currentModeId=None, availableModes=[], pendingPermissions=[], persistence=None, labels={})
LOOKUP = 'fetch_workspaces_request'
CREATE = 'agent.create.request'
RELOAD = 'daemon.config.reload.request'
OFFER = 'daemon.get_pairing_offer.request'


def status(version, case):
    if case['path'] in ('host.add', 'host.ls'):
        return host_peer.status(version, case['step'])
    return dict(status='server_info', protocolVersion=1, serverId='rp13l-server', version=version,
                features=dict(creationLifecycle=True, daemonConfigReload=True, agentRequestReceipts=True,
                              workspaceMultiplicity=True, backgroundWorkspaces=True, providerOptionControls=True))


def requests(case, side):
    node = side == 'node'
    if case['path'] == 'host.ls':
        if case['step'] not in host_peer.LIST_NO_RPC:
            yield dict(type=host_peer.LIST)
        return
    if case['path'] == 'host.add':
        if case['step'] not in ('missing', 'disabled'):
            yield dict(type=host_peer.ADD, input=dict(connection=host_peer.TARGET, label='本机',
                                                     metadata=host_peer.METADATA))
        return
    if case['path'] == 'onboard':
        yield dict(type=RELOAD)
        if not node and case['step'] != 'refused':
            yield dict(type=OFFER)
        return
    query = dict(query='w-one') if node else dict(includeBackground=True)
    yield dict(type=LOOKUP, filter=query, page=dict(limit=200))
    config = dict(provider='pi', cwd='/fixture', title='甲')
    extra = dict(**config, idempotencyKey='$key', subscribe=True) if node else {}
    yield dict(type=CREATE, config=config, workspaceId='w-one', initialPrompt='  甲  ',
               labels={'key':'a=b'}, **extra)


def receipt(kind, step):
    if kind == LOOKUP:
        return 'fetch_workspaces_response', dict(entries=[WORKSPACE],
            pageInfo=dict(hasMore=False, prevCursor=None, nextCursor=None))
    if kind not in (CREATE, RELOAD, OFFER, host_peer.ADD, host_peer.LIST):
        raise ValueError('unreviewed action request')
    if step == 'refused':
        return 'rpc_error', dict(requestType=kind, code='action_refused', error='Fixture refused')
    if kind == host_peer.ADD:
        return 'hosts.add.response', dict(host=host_peer.added())
    if kind == host_peer.LIST:
        _, response, fields, _ = fixture('host')
        return response, dict(directory=host_peer.list_directory(fields['directory']['hosts'], step))
    if kind == RELOAD:
        return 'daemon.config.reload.response', dict(appliedPaths=[], restartRequiredPaths=[],
                                                      overrideControlledPaths=[])
    if kind == OFFER:
        return 'daemon.get_pairing_offer.response', dict(url='', qr=None, relayEnabled=False)
    return 'agent.create.response', dict(agent=AGENT, error=None)


def hello(version, side):
    if side == 'node':
        return greeting(version)
    return dict(type='hello', clientId='rust-cli-$pid', clientType='cli', protocolVersion=1,
                capabilities=dict(selective_agent_timeline=True, owned_subscriptions=True,
                                  agent_active_turn_behaviors=True))


def trace(messages):
    return [dict(type=m['type'], sha256=catalog.digest(m)) for m in messages]


def contract(version, case, side):
    messages = [hello(version, side), dict(type='status', payload=status(version, case))]
    for i, msg in enumerate(requests(case, side), 1):
        key = f'$request-{i}'
        kind, payload = receipt(msg['type'], case['step'])
        messages.extend((dict(msg, requestId=key), dict(type=kind, payload=dict(payload, requestId=key))))
    return trace(messages)


def read_hello(stream, pid, version, side, client):
    actual = receive(stream)
    state = file_state(client)
    if side == 'node':
        if classify(state) != 'private' or actual['clientId'] != state.data.decode():
            raise ValueError('unbound CLI identity')
        actual['clientId'] = '$file'
        if 'clientInfo' in actual:
            name = re.sub('[.]local$', '', socket.gethostname(), flags=re.I).strip()[:128]
            if not name or actual['clientInfo']['name'] != name:
                raise ValueError('unbound CLI hostname')
            actual['clientInfo']['name'] = '$hostname'
    elif actual['clientId'] == f'rust-cli-{pid}':
        actual['clientId'] = 'rust-cli-$pid'
    else:
        raise ValueError('unbound Rust CLI identity')
    if catalog.digest(actual) != catalog.digest(hello(version, side)):
        raise ValueError('unexpected CLI greeting')
    return actual, state


def exchange(listener, proc, version, case, side, client, ids):
    conn, _ = listener.accept()
    with conn, conn.makefile('rb') as stream:
        conn.settimeout(8)
        upgrade(stream, conn)
        actual, identity = read_hello(stream, proc.pid, version, side, client)
        info = status(version, case)
        reply(conn, 'status', **info)
        # Node ignores server_info without a manager ID. Let its own 15s
        # handshake deadline expire. A peer timeout is never a CLI receipt.
        if side == 'node' and case['path'] == 'host.ls' and 'serverId' not in info:
            conn.settimeout(25)
        messages = [actual, dict(type='status', payload=info)]
        request_ids = []
        for i, expected in enumerate(requests(case, side), 1):
            frame = receive(stream)
            message = frame['message']
            key = message['requestId']
            if side == 'node':
                if not UUID.fullmatch(key) or key in ids:
                    raise ValueError('invalid request ID')
                ids.add(key)
                if expected['type'] == CREATE:
                    token = message['idempotencyKey']
                    if not UUID.fullmatch(token) or token in ids:
                        raise ValueError('invalid operation ID')
                    ids.add(token)
                    message['idempotencyKey'] = '$key'
            elif key != f'cli-{proc.pid}-{i}':
                raise ValueError('unbound Rust request ID')
            request_ids.append(key)
            if catalog.digest(frame) != catalog.digest(dict(type='session', message=dict(expected, requestId=key))):
                raise ValueError('unreviewed action message: ' + case['case_id'])
            kind, payload = receipt(expected['type'], case['step'])
            reply(conn, kind, requestId=key, **payload)
            marker = f'$request-{i}'
            messages.extend((dict(message, requestId=marker), dict(type=kind, payload=dict(payload, requestId=marker))))
        if stream.read(1) not in (b'', b'\x88'):
            raise ValueError('extra action or unexpected wait')
        return request_ids, trace(messages), identity


def initial(listen):
    return dict(version=1, daemon=dict(listen=listen, relay=dict(enabled=False), mcp=dict(enabled=False)))


def disk(state, listen):
    if state is None or state.mode != 0o600:
        raise ValueError('missing or unsafe action configuration')
    config = json.loads(state.data, object_pairs_hook=unique)
    daemon = config['daemon']
    if (daemon['listen'] != listen or daemon['relay']['enabled'] is not False
            or daemon['mcp']['enabled'] is not False or state.data.count(listen.encode()) != 1):
        raise ValueError('action changed private endpoint')
    hosts = daemon.get('hostnames', '$absent')
    if hosts not in ('$absent', HOSTS, [*HOSTS, 'other.test']):
        raise ValueError('unreviewed host configuration')
    return dict(sha256=fingerprint(state.data.replace(listen.encode(), b'$listen')), hostnames=hosts)


def connected(listener, proc):
    # Onboard prints before connecting. Readable stdout does not imply a local rejection.
    end = time.monotonic() + 15
    while time.monotonic() < end:
        if select.select([listener], [], [], 0.05)[0]:
            return True
        if proc.poll() is not None:
            return False
    raise ValueError('action connection timeout')


def bind_streams(out, err, keys):
    # A literal placeholder from the CLI is not evidence that it echoed the current request.
    for i, key in enumerate(keys, 1):
        marker = f'$request-{i}'.encode()
        if marker in out or marker in err:
            raise ValueError('unbound CLI output placeholder')
        out = out.replace(key.encode(), marker)
        err = err.replace(key.encode(), marker)
    return out, err


def bind_timeout_home(err, home):
    # The diagnostic and its suggested command must name this same private home.
    path = json.dumps(str(home), ensure_ascii=False)[1:-1].encode()
    if b'$home' in err or err.count(path) != 2:
        raise ValueError('unbound host timeout home')
    return err.replace(path, b'$home')


def execute(program, version, side, cases, *, render_exchange=None, seen_ids=None):
    # Admit the launcher once before the connection deadline and the private PATH.
    launcher = admitted_node(program[0]) if side == 'node' else nullcontext(program[0])
    with (launcher as executable, tempfile.TemporaryDirectory(prefix='rp13l-action-') as tmp,
          socket.create_server(('127.0.0.1', 0), backlog=1) as listener):
        root = Path(tmp)
        home, user = root / 'home', root / 'user'
        for path in (home, user):
            path.mkdir(mode=0o700)
        port = listener.getsockname()[1]
        if port == 6767:
            raise ValueError('reserved action port')
        listen = f'127.0.0.1:{port}'
        # The instance is this test process. Its only socket cannot forward RPCs.
        lock = dict(pid=os.getpid(), listen=listen, startedAt='2026-01-01T00:00:00Z', hostname='test-host',
                    uid=os.getuid(), bootId=Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
                    processStartTicks=int(Path('/proc/self/stat').read_text().rsplit(')', 1)[1].split()[19]))
        pid, config, client = (home / name for name in ('paseo.pid','config.json','cli-client-id'))
        for path, data in ((pid, lock), (config, initial(listen))):
            path.write_bytes(encode(data))
            path.chmod(0o600)
        owner, before, old = file_state(pid), file_state(config), None
        env = dict(isolated_env(user), PASEO_HOME=str(user / 'fallback'), PATH='/usr/bin:/bin')
        if render_exchange is not None:
            env.update(PATH=str(root / 'empty'), TERM='xterm-256color')
            del env['NO_COLOR']
        ids, rows = set() if seen_ids is None else seen_ids, []
        for case in cases:
            # Keep the original inode live through multiple atomic renames by onboard.
            tty = render_exchange is not None and case['tty']
            with config.open('rb'), terminal(tty) as (master, stdout), subprocess.Popen(
                    [executable, *program[1:], *case['args']], cwd=root, env=env, start_new_session=True,
                    umask=0o077, stdin=subprocess.DEVNULL, stdout=stdout, stderr=subprocess.PIPE) as proc:
                try:
                    keys, observed, identity = [], [], None
                    if connected(listener, proc):
                        handler = render_exchange or exchange
                        keys, observed, identity = handler(listener, proc, version, case, side, client, ids)
                    out, err = proc.communicate(timeout=8)
                    if master is not None:
                        out = read_terminal(master)
                finally:
                    if proc.poll() is None:
                        proc.kill()
                        proc.communicate()
            if (select.select([listener], [], [], 0)[0] or proc.returncode < 0 or home.is_symlink()
                    or user.is_symlink() or any(user.iterdir()) or set(root.iterdir()) != {home, user}
                    or set(home.iterdir()) - {config, pid, client} or file_state(pid) != owner):
                raise ValueError('unexpected CLI connection, termination or filesystem effects')
            after, new = file_state(config), file_state(client)
            if observed and new != identity:
                raise ValueError('CLI identity changed after hello')
            out, err = bind_streams(out, err, keys)
            if side == 'node' and case['path'] == 'host.ls' and case['step'] in host_peer.NO_MANAGER:
                err = bind_timeout_home(err, home)
            if case['path'] == 'onboard':
                out = out.replace(str(home).encode(), b'$home').replace(listen.encode(), b'$listen')
                for marker in (b'PID ', b'"pid":'):
                    out = out.replace(marker + str(os.getpid()).encode(), marker + b'$pid')
            rows.append(dict(exit=proc.returncode, stdout=fingerprint(out), stderr=fingerprint(err),
                             trace=observed,
                             client_before=classify(old), client_after=classify(new),
                             client_change=transition(old, new), config_before=disk(before, listen),
                             config_after=disk(after, listen), config_change=transition(before, after)))
            before, old = after, new
        return rows
