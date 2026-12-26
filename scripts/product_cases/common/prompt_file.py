"""Real send CLIs and a private receipt-only WS peer for bug-20261221-686a41."""
import json
import os
from pathlib import Path
import re
import select
import socket
import subprocess
import sys
import tempfile

from cli_config import encode, fingerprint
from cli_list import classify, consistent_client, file_state, transition
from oracle import CATALOG, LEGACY_VERSION, VERSION, isolated_env

sys.path.insert(0, str(CATALOG.parents[1]))
try:
    from cli_outcomes.peer import AGENT, receive, reply, upgrade
finally:
    sys.path.pop(0)

JOURNEY = 'send-prompt-file'
BUG = 'history:bug-20261221-686a41'
SEND = 'send_agent_message_request'
RECEIPT = 'send_agent_message_response'
LOOKUP = 'fetch_agent_request'
UUID = re.compile(r'[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}')
# client/dist/connection/index.js, protocol/dist/client-capabilities.js
BASE = '''agent_active_turn_behaviors terminal_chunked_replay binary_chunking_v1 hello_rejection
owned_subscriptions all_providers selective_agent_timeline reasoning_merge_enum custom_mode_icons
terminal_reflowable_snapshot provider_subagents projected_subagent_timeline project_updates
compact_provider_snapshots provider_snapshot_references timeline_replacement_invalidation
timeline_notifications plugin_timeline_items workspace_setup_blocked workspace_setup_observation
plugin_binary_payloads background_agents explicit_event_subscriptions'''.split()
CURRENT = ['evolvable_hello_rejection', 'timeline_rewind_operations', 'timeline_provider_switches',
           'workspace_waiting_status']
STEPS = [
    ('below', 16383, None, 'sent'), ('limit', 16384, None, 'sent'),
    ('above', 16385, None, 'sent'), ('retry', 16385, None, 'sent'),
    ('steer', 32768, 'steer', 'sent'), ('queued', 32768, 'queue', 'queued'),
    ('refused', 16385, 'interrupt', 'rejected'), ('recover', 16385, 'interrupt', 'sent'),
]


def cases(legacy):
    prefix, tag = ('legacy:', 'v0182') if legacy else ('', 'v021')
    for step, (label, length, mode, receipt) in enumerate(STEPS, 1):
        args = ['--home', '../home', 'send', AGENT, '--prompt-file', 'prompt.txt', '--no-wait', '--json']
        if mode:
            args.extend(['--behavior', mode])
        links = ['cli:send', 'api:client:DaemonClientCore.sendAgentMessage',
                 'ws:session.in:' + SEND, 'ws:session.out:' + RECEIPT]
        yield dict(case_id=f'rp13b.agents.cli.send.prompt-file-{label}.{tag}.r1', domain='agents',
                   behavior_id=prefix + BUG, related=[prefix + link for link in links],
                   scenario='prompt-file-' + label, journey=JOURNEY, step=step, boot=1,
                   driver='cli-send', args=args, length=length, mode=mode, receipt=receipt,
                   assertion='rejection' if receipt == 'rejected' else 'cli-send')


def prompt(case):
    # The same path is rewritten between actions. Keep leading and trailing whitespace.
    suffix = '中文\t\n'.encode()
    return b'  ' + b'x' * (case['length'] - 2 - len(suffix)) + suffix


def digest(data):
    return fingerprint(json.dumps(data, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode())


def greeting(version):
    caps = BASE + (CURRENT if version == VERSION else [])
    return dict(type='hello', protocolVersion=1, clientType='cli', clientId='$file', appVersion=version,
                **(dict(clientInfo=dict(appKind='cli', name='$hostname', platform='linux', osName='Linux'))
                   if version == VERSION else {}),
                capabilities=dict.fromkeys(caps, True))


def receipt(case):
    if case['receipt'] == 'rejected':
        return dict(accepted=False, error='Fixture refused message')
    if case['receipt'] == 'queued':
        return dict(accepted=True, error=None, deliveryStatus='queued', activeTurnBehavior='queue',
                    guidance='已排队，等待当前轮次结束')
    return dict(accepted=True, error=None)


def response_digest(fields):
    return digest(dict(type=RECEIPT, payload=dict(requestId='$request', agentId=AGENT, **fields)))


def expected(case):
    version = LEGACY_VERSION if case['behavior_id'].startswith('legacy:') else VERSION
    response = receipt(case)
    if case['receipt'] == 'rejected':
        status, out, err = 1, b'', encode({'error': {'code': 'SEND_FAILED',
            'message': 'Failed to send message: ' + response['error']}})
    else:
        data = dict(agentId=AGENT, status=case['receipt'])
        if case['receipt'] == 'queued':
            data.update(activeTurnBehavior='queue', message=response['guidance'])
        else:
            data['message'] = 'Message sent, not waiting for completion'
        status, out, err = 0, encode(data), b''
    contents = prompt(case)
    request = dict(type=SEND, requestId='$request', agentId=AGENT, messageId='$message',
                   text=contents.decode())
    if case['mode']:
        request['activeTurnBehavior'] = case['mode']
    first = case['step'] == 1
    return dict(exit_code=status, stdout_sha256=fingerprint(out), stderr_sha256=fingerprint(err),
                hello_sha256=digest(greeting(version)), sequence=[SEND], request_sha256=digest(request),
                receipt_sha256=response_digest(response), valid_ids=True,
                sent_bytes=len(contents), text_sha256=fingerprint(contents), closed=True,
                client_before='absent' if first else 'private', client_after='private',
                client_change='created' if first else 'same', unchanged=True)


def exchange(listener, case, version, proc, client, ids):
    # If the command failed locally it has no delivery evidence. Never open an outbound socket.
    ready = select.select([listener, proc.stdout], [], [], 15)[0]
    if not ready:
        raise RuntimeError('prompt-file connection timeout')
    if listener not in ready:
        return dict(hello_sha256=None, sequence=[], request_sha256=None, sent_bytes=None,
                    text_sha256=None, receipt_sha256=None, valid_ids=False, closed=False)
    conn, _ = listener.accept()
    with conn, conn.makefile('rb') as stream:
        conn.settimeout(8)
        upgrade(stream, conn)
        hello = receive(stream)
        if not isinstance(hello, dict) or hello.get('type') != 'hello' or 'auth' in hello:
            raise ValueError('unexpected prompt-file handshake')
        state = file_state(client)
        private_id = classify(state) == 'private' and hello.get('clientId') == state.data.decode()
        if private_id:
            hello['clientId'] = '$file'
        elif hello.get('clientId') == f'rust-cli-{proc.pid}':
            hello['clientId'] = 'rust-cli-$pid'
        info = hello.get('clientInfo')
        hostname = re.sub('[.]local$', '', socket.gethostname(), flags=re.I).strip()[:128]
        if isinstance(info, dict) and hostname:
            if info.get('name') == hostname:
                info['name'] = '$hostname'
            elif info.get('name') == '$hostname':
                raise ValueError('unexpected hostname placeholder')
        reply(conn, 'status', status='server_info', protocolVersion=1, serverId='rp13b-server',
              version=version, features={'nonAgentMessageQueue': True})
        sequence = []
        for _ in range(2):
            frame = receive(stream)
            if set(frame) != {'type', 'message'} or frame['type'] != 'session':
                raise ValueError('unexpected prompt-file envelope')
            message = frame['message']
            key, kind = message['requestId'], message['type']
            if not isinstance(key, str) or not key or key in ids or message.get('agentId') != AGENT:
                raise ValueError('wrong prompt-file identifier')
            ids.add(key)
            sequence.append(kind)
            if kind == LOOKUP and len(sequence) == 1 and set(message) == {'type', 'requestId', 'agentId'}:
                reply(conn, 'fetch_agent_response', requestId=key, agent=dict(id=AGENT, provider='pi',
                      status='idle', cwd='/fixture', createdAt='2026-01-01T00:00:00Z', updatedAt='2026-01-01T00:00:00Z'))
                continue
            if kind != SEND:
                raise ValueError('unreviewed RPC before prompt-file receipt')
            mid = message.get('messageId')
            unique = isinstance(mid, str) and bool(UUID.fullmatch(mid)) and mid not in ids
            if unique:
                ids.add(mid)
                message['messageId'] = '$message'
            if UUID.fullmatch(key):
                message['requestId'] = '$request'
            elif key == f'cli-{proc.pid}-{len(sequence)}':
                message['requestId'] = f'cli-$pid-{len(sequence)}'
            text = message.get('text')
            raw = text.encode() if isinstance(text, str) else None
            fields = receipt(case)
            reply(conn, RECEIPT, requestId=key, agentId=AGENT, **fields)
            return dict(hello_sha256=digest(hello), sequence=sequence, request_sha256=digest(message),
                        receipt_sha256=response_digest(fields),
                        valid_ids=private_id and unique and bool(UUID.fullmatch(key)),
                        sent_bytes=None if raw is None else len(raw), text_sha256=fingerprint(raw),
                        closed=stream.read(1) in (b'', b'\x88'))
    raise ValueError('no prompt-file delivery')


def check_version(base, legacy):
    if json.loads((base / 'cli/package.json').read_bytes()).get('version') != (
            LEGACY_VERSION if legacy else VERSION):
        raise ValueError('wrong CLI version for prompt file')


def check_batch(batch, legacy):
    if digest(batch) != digest(list(cases(legacy))):
        raise ValueError('unreviewed prompt-file argv or missing step')


def side(batch, program, legacy):
    check_batch(batch, legacy)
    version = LEGACY_VERSION if legacy else VERSION
    with tempfile.TemporaryDirectory(prefix='rp13b-send-') as tmp, socket.socket() as listener:
        root = Path(tmp)
        home, cwd, user = root / 'home', root / 'work', root / 'user'
        for path in home, cwd, user:
            path.mkdir(mode=0o700)
        listener.bind(('127.0.0.1', 0))
        port = listener.getsockname()[1]
        if port == 6767:
            raise RuntimeError('reserved port')
        listener.listen(1)
        listen = f'127.0.0.1:{port}'
        lock = dict(pid=os.getpid(), listen=listen, startedAt='2026-01-01T00:00:00Z', hostname='test-host',
                    uid=os.getuid(), bootId=Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
                    processStartTicks=int(Path('/proc/self/stat').read_text().rsplit(')', 1)[1].split()[19]))
        files = {home / 'paseo.pid': lock, home / 'config.json': dict(version=1,
                 daemon=dict(listen=listen, relay=dict(enabled=False)))}
        for path, data in files.items():
            path.write_bytes(encode(data))
            path.chmod(0o600)
        initial = {p: file_state(p) for p in files}
        src, client = cwd / 'prompt.txt', home / 'cli-client-id'
        env = dict(isolated_env(user), PASEO_HOME=str(user / 'fallback'), PATH='/usr/bin:/bin')
        rows, ids, last = [], set(), None
        for case in batch:
            if (any(d.is_symlink() or not d.is_dir() for d in (home, cwd, user)) or src.is_symlink()
                    or file_state(client) != last or any(file_state(p) != state for p, state in initial.items())):
                raise RuntimeError('unsafe prompt-file directory')
            src.write_bytes(prompt(case))
            src.chmod(0o600)
            before, first = src.stat(), file_state(client)
            with subprocess.Popen([*program, *case['args']], cwd=cwd, env=env, start_new_session=True,
                                  stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
                try:
                    row = exchange(listener, case, version, proc, client, ids)
                    out, err = proc.communicate(timeout=8)
                except (OSError, AssertionError, KeyError, AttributeError, TypeError, ValueError):
                    raise RuntimeError('prompt-file exchange failed: ' + case['scenario']) from None
                finally:
                    if proc.poll() is None:
                        proc.kill()
                        proc.communicate()
            if select.select([listener], [], [], 0)[0]:
                raise RuntimeError('extra prompt-file connection')
            last = file_state(client)
            unchanged = (not any(d.is_symlink() for d in (home, cwd, user, src)) and not any(user.iterdir())
                         and set(root.iterdir()) == {user, home, cwd} and list(cwd.iterdir()) == [src]
                         and not set(home.iterdir()) - files.keys() - {client}
                         and all(file_state(p) == state for p, state in initial.items())
                         and os.path.samestat(before, src.stat()) and src.stat().st_ctime_ns == before.st_ctime_ns
                         and src.read_bytes() == prompt(case))
            row.update(exit_code=proc.returncode, stdout_sha256=fingerprint(out), stderr_sha256=fingerprint(err),
                       client_before=classify(first), client_after=classify(last), client_change=transition(first, last),
                       unchanged=unchanged)
            ok = row == expected(case)
            row.update(assertion_ok=ok, success=ok and case['receipt'] != 'rejected')
            rows.append(row)
        return rows


def differences(node, rust, case):
    want = expected(case)
    delta = []
    for peer, obs in (('node', node), ('rust', rust)):
        if not isinstance(obs, dict) or obs.keys() != {*want, 'assertion_ok', 'success'}:
            raise ValueError('missing or unknown prompt-file evidence')
        delivered = obs['sequence'] in ([SEND], [LOOKUP, SEND])
        wire = ('hello_sha256', 'request_sha256', 'receipt_sha256')
        valid = all(obs[k] == v for k, v in want.items())
        if (type(obs['exit_code']) is not int
                or any(type(obs[k]) is not bool for k in ('unchanged', 'valid_ids', 'closed'))
                or not consistent_client(obs)
                or (obs['sent_bytes'] is not None and (type(obs['sent_bytes']) is not int or obs['sent_bytes'] < 0))
                or (obs['text_sha256'] is None) != (obs['sent_bytes'] is None)
                or any((obs[k] is not None) != delivered for k in wire)
                or (not delivered and (obs['sequence'] != [] or obs['sent_bytes'] is not None
                                       or obs['valid_ids'] or obs['closed']))
                or any(not isinstance(obs[k], str) or not re.fullmatch('[a-f0-9]{64}', obs[k])
                       for k in ('stdout_sha256', 'stderr_sha256', *wire, 'text_sha256')
                       if k in ('stdout_sha256', 'stderr_sha256') or obs[k] is not None)
                or obs['assertion_ok'] is not valid or obs['success'] is not (valid and not want['exit_code'])):
            raise ValueError('inconsistent prompt-file evidence')
        if not valid:
            delta.append(peer + '.assertion')
    return delta + [k for k in want if node[k] != rust[k]]


def check_history(batch, results, legacy):
    group = [c for c in batch if c.get('driver') == 'cli-send']
    if not group:
        return
    check_batch(group, legacy)
    rows = [r for r in results if r['driver'] == 'cli-send']
    for peer in ('node', 'rust'):
        previous = 'absent'
        for row in rows:
            obs = row[peer]
            if obs['client_before'] != previous:
                raise ValueError('discontinuous prompt-file client: ' + row['case_id'])
            previous = obs['client_after']
