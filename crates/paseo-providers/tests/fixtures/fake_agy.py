#!/usr/bin/python3
"""Offline native event/step_update/result peer; see official headless docs.

Only temporary HOME is accessed. No sockets, real agy, SDK, or model APIs.
Control RPCs are deliberately rejected, just as documented by Google.
"""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

home = Path(os.environ['HOME'])
assert home == Path.cwd() and home != Path('/home/ubuntu')
case = os.environ.get('FAKE_AGY_CASE', 'normal')
shape = os.environ.get('FAKE_AGY_SHAPE', 'stream')
args = sys.argv[1:]
(home / 'argv.json').write_text(json.dumps(args))
(home / 'pid').write_text(str(os.getpid()))


def send(value):
    data = (json.dumps(value, ensure_ascii=False) + '\r\n').encode()
    step = 1 if case == 'fragmented' else len(data)
    for i in range(0, len(data), step):
        os.write(1, data[i:i + step])


if args in [['models'], ['--help']]:
    with (home / 'discovery-calls').open('a') as file:
        file.write(args[0] + '\n')
    if case == 'probe_gate':
        while not (home / 'release-probe').exists():
            time.sleep(0.005)
    if case == 'probe_descendant':
        child = subprocess.Popen(['/usr/bin/python3', '-c', 'import signal,time;signal.signal(signal.SIGTERM,signal.SIG_IGN);time.sleep(60)'])
        (home / 'descendant').write_text(str(child.pid))
    if case in ['probe_timeout', 'probe_descendant']:
        time.sleep(60)
    if case == 'probe_failure':
        sys.exit(17)
    if case == 'probe_oversize':
        os.write(1, b'x' * 65536)
        time.sleep(60)
    if args == ['--help']:
        print('Usage of agy: --print --input-format --output-format', file=sys.stderr, flush=True)
    elif case == 'probe_bad_json':
        print('{broken', flush=True)
    elif case == 'probe_table':
        print('gemini-test\tGemini Test\nclaude-test\tClaude Test', flush=True)
    else:
        print(json.dumps({'models': [{'id': 'gemini-test', 'name': 'Gemini Test', 'efforts': ['low', 'high']},
                                    {'id': 'claude-test', 'name': 'Claude Test'}]}), flush=True)
    sys.exit(0)


def flag(name):
    return args[args.index(name) + 1]


# Recent agy takes the argument after bare --print as the prompt, even
# when it is --input-format, then exits 2 before reading any user frames.
assert '--print=' in args and '--print' not in args
assert flag('--input-format') == flag('--output-format') == 'stream-json'
assert flag('--mode') in ['auto', 'accept-edits', 'plan']
if os.environ.get('FAKE_AGY_EFFORT'):
    assert flag('--effort') == os.environ['FAKE_AGY_EFFORT']
if os.environ.get('FAKE_AGY_MODEL'):
    assert flag('--model') == os.environ['FAKE_AGY_MODEL']
if '--dangerously-skip-permissions' in args:
    assert flag('--mode') == 'auto'
assert '--resume' not in args
native = flag('--conversation') if '--conversation' in args else 'agy-native'
count = 10 if '--conversation' in args else 0
if case == 'mismatch':
    native = 'wrong-native'
if case == 'early_error':
    send({'event': 'result', 'result': {'conversation_id': '', 'status': 'ERROR', 'response': '',
                                      'error': 'authentication failed or timed out', 'num_turns': 0}})
    sys.exit(1)


def init():
    send({'event': 'init', 'conversation_id': native,
          'init': {'cwd': str(home), 'tools': ['run_command'],
                   'permission_mode': 'always-proceed' if '--dangerously-skip-permissions' in args else 'request-review'}})


if case != 'lazy_init':
    init()
if case == 'idle_exit':
    sys.exit(0)
if case == 'descendant':
    child = subprocess.Popen(['/usr/bin/python3', '-c', 'import signal,time;signal.signal(signal.SIGTERM,signal.SIG_IGN);time.sleep(60)'])
    (home / 'descendant').write_text(str(child.pid))
if case == 'slow_stdin':
    assert len(sys.stdin.buffer.read(128)) == 128
    (home / 'not-reading').write_text('1')
    time.sleep(60)


def step(index, kind, state, **fields):
    send({'event': 'step_update', 'step_update': {'conversation_id': native, 'step_index': index,
                                               'step_type': kind, 'state': state, **fields}})


for line in sys.stdin:
    frame = json.loads(line)
    with (home / 'inputs.jsonl').open('a') as file:
        file.write(json.dumps(frame) + '\n')
    if frame.get('event') in ['control_request', 'control_response']:
        send({'event': 'result', 'result': {'conversation_id': native, 'status': 'ERROR', 'response': '',
                                          'error': 'control messages are unsupported', 'num_turns': count}})
        sys.exit(2)
    assert set(frame) == {'event', 'message'} and frame['event'] == 'user', frame
    assert frame['message']['content']
    if case == 'lazy_init' and count == 0:
        init()
    count += 1
    base = count * 4
    if case == 'invalid_field':
        field = frame['message']['content']
        if field in ('text_delta', 'thinking_delta'):
            step(base, 'agent_response', 'ACTIVE', **{field: 42})
        elif field == 'tool_info':
            step(base, 'tool', 'ACTIVE', tool_info={})
        else:
            result = {'status': 'SUCCESS', 'num_turns': count, 'response': ''}
            result[field] = 42 if field == 'conversation_id' else 'invalid'
            send({'event': 'result', 'result': result})
        continue
    if case.startswith('http_'):
        status = case.split('_')[1]
        step(base, 'user_input', 'DONE')
        step(base + 1, 'agent_response', 'ACTIVE', text_delta='partial')
        terminal = {'event': 'result', 'result': {'conversation_id': native,
                    'status': 'ERROR' if count == 1 else 'SUCCESS', 'response': 'partial', 'num_turns': count}}
        if count == 1:
            terminal['result']['error'] = f'HTTP {status}: offline upstream detail'
        send(terminal)
        continue
    if case == 'turn_stall':
        step(base, 'user_input', 'DONE')
        step(base + 1, 'agent_response', 'ACTIVE', text_delta='working')
        while True:
            time.sleep(60)
    if case == 'crash':
        sys.exit(23)
    if case == 'zero_exit':
        sys.exit(0)
    if case == 'malformed':
        os.write(1, b'not JSON\n')
        time.sleep(60)
    if case == 'partial':
        os.write(1, b'{"event":"step_update"')
        sys.exit(0)
    if case == 'oversize':
        os.write(1, b'x' * 65536 + b'\n')
        time.sleep(60)
    if case == 'stderr':
        os.write(2, b'x' * 200000)
    if case in ['interrupt', 'ignore_interrupt']:
        if case == 'ignore_interrupt':
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
        step(base + 1, 'agent_response', 'ACTIVE', text_delta='working')
        while True:
            time.sleep(60)
    if case == 'flood':
        for index in range(20000):
            step(base + 1, 'agent_response', 'ACTIVE', text_delta='x')
            if index == 20:
                (home / 'flooding').write_text('1')
        continue
    step(base, 'user_input', 'DONE')
    tool = {'name': 'run_command', 'parameters': {'CommandLine': 'echo offline'}}
    if shape == 'stream':
        step(base + 1, 'agent_response', 'ACTIVE', text_delta='Hello ')
        step(base + 1, 'agent_response', 'DONE', text_delta='🌏\u2028\n')
        step(base + 2, 'tool', 'ACTIVE', tool_name='run_command', tool_info=tool)
    if case == 'thinking':
        step(base + 3, 'agent_response', 'ACTIVE', thinking_delta='reason')
    denied = case == 'denied'
    result = {'error': {'type': 'TOOL_ERROR', 'message': 'hook denied'}} if case == 'tool_error' else ({} if denied else {'output': 'ok'})
    step(base + 2, 'tool', 'ERROR' if case == 'tool_error' else 'DONE', tool_name='run_command', tool_info={**tool, **result})
    if shape == 'stream':
        # A final answer step follows the tool; final response may contain either
        # the full concatenation or only the last step (both covered by tests).
        step(base + 3, 'agent_response', 'DONE', text_delta=' done')
        response = 'Hello 🌏\u2028\n done'
    else:
        response = 'Hello 🌏\u2028\n done'
        step(base + 3, 'agent_response', 'DONE', text_delta=response)
    if case == 'denied':
        response = ''
    status = 'ERROR' if case == 'failed_result' else 'SUCCESS'
    terminal = {'event': 'result', 'result': {'conversation_id': native, 'status': status, 'response': response,
                                            'num_turns': count, 'usage': {'thinking_tokens': 200}}}
    if denied:
        terminal['result']['denied_actions'] = [{'action': 'command', 'display_name': 'RunCommand'}]
    if status == 'ERROR':
        terminal['result']['error'] = 'agent failed'
    send(terminal)
    send(terminal) if status == 'SUCCESS' else None
    if case == 'completed_exit':
        sys.exit(9)
