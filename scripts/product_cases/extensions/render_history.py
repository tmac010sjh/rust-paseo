"""The sparse host and refusal controls from the original RP-13L observation.

These views are private to this replay. The ordinary product runner keeps its
current manager, full summaries, queue acknowledgement and PID-bound refusal.
"""
import json
from types import FunctionType, SimpleNamespace

from .profiles import catalog
import extension_actions as actions
import extension_lists as lists
from extension_lists import check_request, read_cli_hello, receive, reply


def bind(fn, name, original, replacement):
    # These public drivers import their peer by name. Give each function its
    # own globals so concurrent public calls still use the original contract.
    if name not in fn.__code__.co_names or fn.__globals__.get(name) is not original:
        raise ValueError('changed public peer dependency')
    private = FunctionType(fn.__code__, {**fn.__globals__, name: replacement},
                           fn.__name__, fn.__defaults__, fn.__closure__)
    private.__kwdefaults__ = fn.__kwdefaults__
    return private


def sparse(fn):
    # Preserve the row order used to issue the original JSON and YAML receipts.
    fn = bind(fn, 'host_directory', lists.host_directory, lambda rows: dict(hosts=rows))
    return bind(fn, 'host_summary', lists.host_summary, lambda row: row)


fixture = sparse(lists.fixture)
host_contracts = sparse(actions.host_contracts)
list_cases = bind(lists.cases, 'fixture', lists.fixture, fixture)


def refusal(agent, pid):
    if agent != actions.AGENT or pid != '$PID':
        raise ValueError('unexpected refusal fixture')
    payload = dict(error=dict(code='action_refused', message='Fixture refused'))
    return (json.dumps(payload, indent=2) + '\n').encode()


_contracts = [*host_contracts(), *actions.project_contracts(), *actions.agent_contracts()]
action_cases = bind(bind(actions.cases, 'CONTRACTS', actions.CONTRACTS, _contracts),
                    'stop_error', lists.stop_error, refusal)


def check_current():
    cases = [case for case in (*lists.cases(), *actions.cases()) if case[0]['args'][0] == 'host']
    if catalog.digest(cases) != 'd60a45cf52fc7d1a8deee9f3ec6862623b6b37f4619c5bd34583bee1642fe28e':
        raise ValueError('changed current host contracts')


def exchange(listener, pid, calls, cwd):
    # Empty calls exercise a greeting without capabilities. No RPC is allowed.
    conn, _ = listener.accept()
    with conn, conn.makefile('rb') as stream:
        conn.settimeout(6)
        read_cli_hello(stream, conn, pid)
        reply(conn, 'status', status='server_info', protocolVersion=1, version='0.21.0')
        trace = []
        for n, (request, (kind, fields)) in enumerate(calls, 1):
            frame = receive(stream)
            key = f'cli-{pid}-{n}'
            check_request(frame, request, key, cwd)
            reply(conn, kind, requestId=key, **fields)
            trace.extend([frame['message']['type'], kind])
        if stream.read(1) not in (b'', b'\x88'):
            raise ValueError('unexpected additional request')
        return trace


probe = bind(lists.probe, 'exchange', lists.exchange, exchange)


def summarize(reverse, summary, rows):
    # Each checker consumes the archived contract and the unmodified live rows.
    # Private bindings leave the shared checker and its imports untouched.
    old_lists = SimpleNamespace(
        STEPS=lists.STEPS, COLUMNS=lists.COLUMNS, COVERED=lists.COVERED,
        check_lists=bind(lists.check_lists, 'cases', lists.cases, list_cases))
    old_actions = SimpleNamespace(
        COUNT=actions.COUNT, COVERED=actions.COVERED,
        check=bind(actions.check, 'cases', actions.cases, action_cases))
    check = bind(reverse.summarize_extensions, 'extension_lists', lists, old_lists)
    check = bind(check, 'extension_actions', actions, old_actions)
    return check(summary, rows)
