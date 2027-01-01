"""Run the RP-13B peers privately with the reviewed Rust greeting."""
import re
from types import FunctionType

from . import action_peer, host_actions, host_peer
from .profiles import VERSION, catalog
import extension_actions
import extension_doctor
import extension_lists
import extension_remote


def check_rejection(row):
    """Validate the full receipt before comparing outputs from different homes."""
    if not isinstance(row, dict) or row.get('observation') not in ('json-ok', 'json-low'):
        raise ValueError('missing doctor protocol rejection')
    label = row['observation']
    raw = row.get('stdout_sha256')
    normalized = extension_doctor.normalized('protocol', label)
    if (not isinstance(raw, str) or not re.fullmatch('[0-9a-f]{64}', raw)
            or raw in (extension_doctor.EMPTY, normalized)):
        raise ValueError('missing raw doctor output')
    expected = dict(extension_doctor.identity('protocol'), exit_code=1, trace=['hello', 'status'],
                    stderr_sha256=extension_doctor.EMPTY, observation=label, normalized_sha256=normalized,
                    unchanged=True, deadline_ok=True, assertion_ok=True)
    receipt = dict(expected, stdout_sha256=raw)
    receipt['evidence_sha256'] = extension_doctor.digest(receipt)
    if catalog.digest(row) != catalog.digest(receipt):
        raise ValueError('changed doctor protocol rejection')
    return expected


def public_rejection(binary):
    row = extension_doctor.probe(binary, 'protocol')
    check_rejection(row)
    return row


def check_doctor_pair(public, results):
    expected = check_rejection(public)
    repeats = [r for r in results if r.get('case_id') == expected['case_id']]
    if (len(repeats) != 1 or check_rejection(repeats[0]) != expected
            or repeats[0]['stdout_sha256'] == public['stdout_sha256']):
        raise ValueError('missing or reused independent doctor rejection')


def check_hello(frame, pid):
    expected = dict(action_peer.hello(VERSION, 'rust'), clientId=f'rust-cli-{pid}')
    if catalog.digest(frame) != catalog.digest(expected):
        raise ValueError('unexpected Rust CLI hello')


def read_hello(stream, conn, pid):
    extension_doctor.upgrade(stream, conn)
    check_hello(extension_doctor.receive(stream), pid)


def _bind(fn, name, original, replacement):
    # These public drivers import their peer by name. Give each function its
    # own globals so concurrent public calls still use the original contract.
    if name not in fn.__code__.co_names or fn.__globals__.get(name) is not original:
        raise ValueError('changed public peer dependency')
    private = FunctionType(fn.__code__, {**fn.__globals__, name: replacement},
                           fn.__name__, fn.__defaults__, fn.__closure__)
    private.__kwdefaults__ = fn.__kwdefaults__
    return private


_doctor = _bind(extension_doctor.exchange, 'read_cli_hello', extension_doctor.read_cli_hello, read_hello)
probe = _bind(extension_doctor.probe, 'exchange', extension_doctor.exchange, _doctor)
probe_remote = _bind(extension_remote.probe_remote, 'exchange', extension_doctor.exchange, _doctor)


def _host_reply(conn, kind, **fields):
    extension_lists.reply(conn, kind, **host_peer.render_payload(kind, fields))


_plain = _bind(extension_lists.exchange, 'read_cli_hello', extension_doctor.read_cli_hello, read_hello)
_hosts = _bind(_plain, 'reply', extension_lists.reply, _host_reply)


def is_queue(calls):
    if not calls or calls[-1][0]['type'] != 'send_agent_message_request':
        return False
    read = (dict(type='fetch_agent_request', agentId='abcdeff'),
            ('fetch_agent_response', dict(agent=extension_actions.SNAPSHOT)))
    send = dict(type='send_agent_message_request', agentId=extension_actions.AGENT, text='甲',
                messageId='$uuid', activeTurnBehavior='queue')
    queued = ('send_agent_message_response', dict(deliveryStatus='queued', activeTurnBehavior='queue',
                                                   guidance='Later'))
    refused = ('rpc_error', dict(requestType=send['type'], code='action_refused', error='Fixture refused'))
    if not any(catalog.digest(calls) == catalog.digest([read, (send, reply)]) for reply in (queued, refused)):
        raise ValueError('changed public queue contract')
    return True


def queue_payload(kind, fields, message):
    if kind == 'status':
        expected = dict(status='server_info', protocolVersion=1, version=VERSION)
        if catalog.digest(fields) != catalog.digest(expected):
            raise ValueError('changed public queue greeting')
        return dict(fields, features=dict(nonAgentMessageQueue=True))
    if message is None or fields['requestId'] != message['requestId']:
        raise ValueError('unbound queue response')
    if kind == 'send_agent_message_response':
        # Node sends the fixture prefix directly. The receipt identifies the resolved agent.
        if message['agentId'] not in ('abcdeff', extension_actions.AGENT):
            raise ValueError('unknown queue target')
        return dict(fields, accepted=True, agentId=extension_actions.AGENT, messageId=message['messageId'])
    return fields


def _queue(listener, pid, calls, cwd):
    # Keep the validated frame local to this exchange. The shared template only has '$uuid'.
    message = None

    def check_request(frame, request, key, cwd):
        nonlocal message
        extension_lists.check_request(frame, request, key, cwd)
        message = frame['message']

    def reply(conn, kind, **fields):
        extension_lists.reply(conn, kind, **queue_payload(kind, fields, message))

    checked = _bind(_plain, 'check_request', extension_lists.check_request, check_request)
    return _bind(checked, 'reply', extension_lists.reply, reply)(listener, pid, calls, cwd)


def exchange(listener, pid, calls, cwd):
    if is_queue(calls):
        return _queue(listener, pid, calls, cwd)
    peer = _hosts if calls and calls[0][0]['type'] in ('hosts.add.request', 'hosts.list.request') else _plain
    return peer(listener, pid, calls, cwd)


render = _bind(extension_lists.probe, 'exchange', extension_lists.exchange, exchange)


def check_host_rejection(row):
    expected = host_actions.expected(VERSION, host_actions.cases(VERSION)[0], 'rust')
    control = dict(source='rp13b.extensions.cli.host.add.action-json.r1',
                   case_id='rp13l.extensions.host.add.public-status.r1', exit_code=1,
                   stdout_sha256=expected['stdout'], stderr_sha256=expected['stderr'],
                   trace=[], unchanged=True)
    if catalog.digest(row) != catalog.digest(control):
        raise ValueError('missing or changed host rejection on public status')


def public_host_rejection(binary):
    # With only the CLI hello corrected, keep the public server_info unchanged.
    # No RPC is allowed. This is separate from the successful render journey.
    meta, calls, outputs = next(case for case in extension_actions.cases()
                                if case[0]['case_id'] == 'rp13b.extensions.cli.host.add.action-json.r1')
    if (meta['args'] != ['host', 'add', host_peer.TARGET, '--label', '本机', '--meta', 'keep=1',
                         '--meta', 'remove=x', '-o', 'json'] or calls[0][0]['type'] != host_peer.ADD):
        raise ValueError('changed public host action')
    result = render(binary, meta, [], outputs)
    if result['assertion_ok'] is not False:
        raise ValueError('review updated public host status')
    row = dict(source=meta['case_id'], case_id='rp13l.extensions.host.add.public-status.r1',
               **{k: result[k] for k in ('exit_code', 'stdout_sha256', 'stderr_sha256', 'trace', 'unchanged')})
    check_host_rejection(row)
    return row


def _list_cases():
    cases = [case for case in extension_lists.cases()
             if case[0]['behavior_id'] == 'rust:cli:host.ls' and case[0]['scenario'] in ('default', 'json')]
    # Bind both positive contracts, including the original calls, rows and output hashes.
    if catalog.digest(cases) != 'b5e9a08ee1707220d5530014b3546cbdd151c97e943902aeb05bfed208311285':
        raise ValueError('changed public host list contract')
    return cases


def check_list_rejections(rows):
    case, = [c for c in host_actions.cases(VERSION) if c['step'] == 'hello-public']
    denied = host_actions.expected(VERSION, case, 'rust')
    text = (b'Error: CLI stopped before the host request. '
            b'Update the managing daemon to use connected hosts (connectedHosts).\n')
    expected = []
    for meta, _, _ in _list_cases():
        scenario = meta['scenario']
        expected.append(dict(case_id=f'rp13l.extensions.host.ls.public-{scenario}.r1',
                             source=meta['case_id'], args=meta['args'], status_sha256=denied['trace'][1]['sha256'],
                             exit_code=1, trace=[], unchanged=True, assertion_ok=False,
                             stdout_sha256=denied['stdout'],
                             stderr_sha256=denied['stderr'] if scenario == 'json' else action_peer.fingerprint(text)))
    if catalog.digest(rows) != catalog.digest(expected):
        raise ValueError('missing or changed public host list rejection')


def public_list_rejections(binary):
    """Observe the unmodified public status. An empty call sequence forbids even one RPC."""
    sent = []

    def record(conn, kind, **fields):
        extension_lists.reply(conn, kind, **fields)
        sent.append(catalog.digest(dict(type=kind, payload=fields)))

    exchange = _bind(extension_lists.exchange, 'reply', extension_lists.reply, record)
    observe = _bind(extension_lists.probe, 'exchange', extension_lists.exchange, exchange)
    rows = []
    for meta, _, outputs in _list_cases():
        sent.clear()
        row = observe(binary, meta, [], outputs)
        extension_lists.check_rendering([row], [(meta, [], outputs)])
        status, = sent
        rows.append(dict(case_id=f"rp13l.extensions.host.ls.public-{meta['scenario']}.r1",
                         source=row['case_id'], status_sha256=status,
                         **{k: row[k] for k in ('args', 'exit_code', 'trace', 'unchanged', 'assertion_ok',
                                                'stdout_sha256', 'stderr_sha256')}))
    check_list_rejections(rows)
    return rows


def check_send_rejection(row):
    error = dict(code='unsupported_capability', message='CLI stopped before sending. '
                 'Update the destination daemon to queue user messages (nonAgentMessageQueue).')
    expected = dict(source='rp13b.extensions.cli.agent.send.action-json.r1',
                    case_id='rp13l.extensions.agent.send.public-status.r1', exit_code=1,
                    stdout_sha256=action_peer.fingerprint(b''),
                    stderr_sha256=action_peer.fingerprint(action_peer.encode(dict(error=error))),
                    trace=['fetch_agent_request', 'fetch_agent_response'], unchanged=True)
    if catalog.digest(row) != catalog.digest(expected):
        raise ValueError('missing or changed queue rejection on public status')


def public_send_rejection(binary):
    # Keep the original status. The lookup may complete, but a send must never follow.
    meta, calls, outputs = next(case for case in extension_actions.cases()
                               if case[0]['case_id'] == 'rp13b.extensions.cli.agent.send.action-json.r1')
    if not is_queue(calls):
        raise ValueError('missing public queue action')
    result = render(binary, meta, calls[:1], outputs)
    row = dict(source=meta['case_id'], case_id='rp13l.extensions.agent.send.public-status.r1',
               **{k: result[k] for k in ('exit_code', 'stdout_sha256', 'stderr_sha256', 'trace', 'unchanged')})
    check_send_rejection(row)
    return row
