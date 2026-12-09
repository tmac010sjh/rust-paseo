#!/usr/bin/python3
"""Strict, offline W2.3 peer. Never invokes agy, opens sockets, or reads real HOME."""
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
    # Split every Unicode character and frame header across writes.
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
        print('Usage of agy: --print --input-format --output-format', flush=True)
    elif case == 'probe_bad_json':
        print('{broken', flush=True)
    elif case == 'probe_table':
        print('Available models:\nID NAME\ngemini-test Gemini Test\nclaude-test Claude Test', flush=True)
    else:
        print(json.dumps({'models': [
            {'id': 'gemini-test', 'name': 'Gemini Test', 'efforts': ['low', 'high']},
            {'id': 'claude-test', 'name': 'Claude Test'}
        ]}), flush=True)
    sys.exit(0)


def flag(name):
    return args[args.index(name) + 1]


assert '--print' in args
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
if case == 'mismatch':
    native = 'wrong-native'
send({'type': 'system', 'subtype': 'init', 'conversation_id': native})
if case == 'idle_exit':
    sys.exit(0)
if case == 'descendant':
    child = subprocess.Popen(['/usr/bin/python3', '-c', 'import signal,time;signal.signal(signal.SIGTERM,signal.SIG_IGN);time.sleep(60)'])
    (home / 'descendant').write_text(str(child.pid))

ordinal = 0
pending = None


def finish(denied=False):
    global pending
    tool = 'tool-' + str(ordinal)
    if shape == 'stream':
        send({'type': 'user', 'message': {'role': 'user', 'content': [
            {'type': 'tool_result', 'tool_use_id': tool, 'content': 'denied' if denied else 'ok', 'is_error': denied}
        ]}})
        send({'type': 'assistant', 'message': {'id': 'message-' + str(ordinal), 'content': [
            {'type': 'text', 'text': 'Hello 🌏\u2028\n done'},
            {'type': 'thinking', 'thinking': 'reason'},
            {'type': 'tool_use', 'id': tool, 'name': 'Bash', 'input': {'command': 'echo offline'}}
        ]}})
    else:
        send({'type': 'tool_result', 'tool_call_id': tool, 'result': 'denied' if denied else 'ok', 'is_error': denied})
        send({'type': 'text_delta', 'message_id': 'message-' + str(ordinal), 'text': ' done'})
    terminal = {'type': 'result', 'uuid': 'result-' + str(ordinal), 'conversation_id': native,
                'subtype': 'success', 'is_error': False, 'result': 'Hello 🌏\u2028\n done'}
    if case == 'turn_end':
        terminal = {'type': 'turn_end', 'uuid': 'result-' + str(ordinal), 'status': 'completed'}
    send(terminal)
    # The recent-terminal dedup window must also work after the next Send.
    send(terminal)
    if case == 'completed_exit':
        sys.exit(9)
    pending = None


if case == 'slow_stdin':
    # Consume only a prefix so the parent can prove its large write cannot finish.
    assert len(sys.stdin.buffer.read(128)) == 128
    (home / 'not-reading').write_text('1')
    time.sleep(60)

for line in sys.stdin:
    frame = json.loads(line)
    with (home / 'inputs.jsonl').open('a') as file:
        file.write(json.dumps(frame) + '\n')
    if frame['type'] == 'user':
        assert pending is None
        assert frame['message']['role'] == 'user'
        assert frame['session_id'] in ['', native]
        assert frame['message']['content']
        ordinal += 1
        tool = 'tool-' + str(ordinal)
        message = 'message-' + str(ordinal)
        if case == 'crash':
            sys.exit(23)
        if case == 'zero_exit':
            sys.exit(0)
        if case == 'malformed':
            os.write(1, b'not JSON\n')
            time.sleep(60)
        if case == 'partial':
            os.write(1, b'{"type":"text_delta"')
            sys.exit(0)
        if case == 'oversize':
            os.write(1, b'x' * 65536 + b'\n')
            time.sleep(60)
        if case == 'stderr':
            os.write(2, b'x' * 200000)
        if case == 'slow_stdin':
            (home / 'not-reading').write_text('1')
            time.sleep(60)
        if case in ['interrupt', 'ignore_interrupt']:
            send({'type': 'text_delta', 'text': 'working'})
            pending = 'interrupt'
            continue
        if case == 'flood':
            for index in range(20000):
                send({'type': 'text_delta', 'text': 'x'})
                if index == 40:
                    (home / 'flooding').write_text('1')
            pending = 'interrupt'
            continue
        if shape == 'stream':
            def event(value):
                send({'type': 'stream_event', 'event': value})
            event({'type': 'message_start', 'message': {'id': message}})
            event({'type': 'content_block_start', 'index': 0, 'content_block': {'type': 'text', 'text': 'Hello '}})
            event({'type': 'content_block_delta', 'index': 0, 'delta': {'type': 'text_delta', 'text': '🌏\u2028\n'}})
            event({'type': 'content_block_start', 'index': 1, 'content_block': {'type': 'thinking', 'thinking': ''}})
            event({'type': 'content_block_delta', 'index': 1, 'delta': {'type': 'thinking_delta', 'thinking': 'reason'}})
            event({'type': 'content_block_start', 'index': 2, 'content_block': {'type': 'tool_use', 'id': tool, 'name': 'Bash', 'input': {}}})
            event({'type': 'content_block_delta', 'index': 2, 'delta': {'type': 'input_json_delta', 'partial_json': '{"command":'}})
            event({'type': 'content_block_delta', 'index': 2, 'delta': {'type': 'input_json_delta', 'partial_json': '"echo offline"}'}})
            event({'type': 'content_block_stop', 'index': 2})
            event({'type': 'message_stop'})
        else:
            send({'type': 'text_delta', 'message_id': message, 'text': 'Hello 🌏\u2028\n'})
            send({'type': 'thinking_delta', 'message_id': message, 'text': 'reason'})
            send({'type': 'tool_call', 'id': tool, 'name': 'Bash', 'input': {'command': 'echo offline'}})
        if '--dangerously-skip-permissions' in args:
            finish()
            continue
        pending = 'permission-' + str(ordinal)
        request = {'tool_name': 'Bash', 'tool_use_id': tool, 'input': {'command': 'echo offline'}}
        if shape == 'stream':
            send({'type': 'control_request', 'request_id': pending, 'request': {'subtype': 'can_use_tool', **request}})
        else:
            send({'type': 'permission_request', 'request_id': pending, **request})
    elif frame['type'] in ['control_response', 'permission_response']:
        response = frame['response']
        if frame['type'] == 'control_response':
            assert response['subtype'] == 'success'
            assert response['request_id'] == pending
            response = response['response']
        else:
            assert frame['request_id'] == pending
        assert response['toolUseID'] == 'tool-' + str(ordinal)
        assert response['behavior'] in ['allow', 'deny']
        if response['behavior'] == 'allow':
            assert response['updatedInput'] == {'command': 'echo allowed'}
        else:
            assert response['message'] == 'test deny'
        finish(response['behavior'] == 'deny')
    elif frame['type'] == 'control_request':
        assert frame['request']['subtype'] == 'interrupt'
        if case == 'ignore_interrupt':
            continue
        assert pending == 'interrupt'
        send({'type': 'control_response', 'response': {'subtype': 'success', 'request_id': frame['request_id']}})
        send({'type': 'turn_end', 'status': 'interrupted', 'uuid': 'interrupt-' + str(ordinal)})
        pending = None
    else:
        raise AssertionError('unexpected input: ' + str(frame))
