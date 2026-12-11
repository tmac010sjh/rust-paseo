#!/usr/bin/python3
"""Deterministic offline Pi RPC subprocess for W4.2. Never imports an agent SDK.

Both Node and Rust execute this exact peer. Each prompt selects an agent index;
all peers wait for an owned epoch file before emitting 20 deltas/s. Absolute
monotonic deadlines avoid accumulating sleep drift. No model or network calls.
"""
import json
import os
from pathlib import Path
import sys
import threading
import time

if '--version' in sys.argv:
    print('0.0.0')
    sys.exit(0)

root = Path(sys.argv[0]).resolve().parent
config = json.loads((root / 'stream-config.json').read_text())
output_lock = threading.Lock()
stopping = threading.Event()
stream = None
session_file = root / f'peer-session-{os.getpid()}.jsonl'
session_file.write_text(json.dumps({'type': 'session', 'version': 3,
                                    'id': f'bench-{os.getpid()}', 'cwd': str(root)}) + '\n')


def emit(value):
    with output_lock:
        print(json.dumps(value, separators=(',', ':')), flush=True)


def log(kind, **fields):
    fd = os.open(root / 'peer-processes.jsonl', os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
    try:
        os.write(fd, (json.dumps({'kind': kind, 'pid': os.getpid(), **fields}) + '\n').encode())
    finally:
        os.close(fd)


def reply(message, data):
    emit({'type': 'response', 'id': message['id'], 'command': message['type'],
          'success': True, 'data': data})


def produce(agent):
    gate = root / 'stream-epoch'
    while not gate.exists():
        if stopping.wait(0.005):
            return
    epoch = float(gate.read_text())
    emit({'type': 'agent_start'})
    seq = 0
    while not stopping.is_set():
        deadline = epoch + seq / config['stream_hz']
        if stopping.wait(max(0, deadline - time.monotonic())):
            break
        seq += 1
        text = json.dumps({'agent': agent, 'seq': seq, 'payload': 'x' * config['payload_bytes']},
                          separators=(',', ':'))
        # One assistant message per business delta bounds projected logs --tail
        # pages while keeping the turn and provider process continuously active.
        emit({'type': 'message_start', 'message': {
            'role': 'assistant', 'content': [], 'responseId': f'bench-{agent}-{seq}'}})
        emit({'type': 'message_update', 'assistantMessageEvent': {
            'type': 'text_delta', 'contentIndex': 0, 'delta': text}})
    log('stream_stopped', agent=agent, emitted=seq)


log('spawn')
try:
    for line in sys.stdin:
        message = json.loads(line)
        kind = message.get('type')
        if kind == 'get_state':
            reply(message, {'sessionId': f'bench-{os.getpid()}', 'sessionFile': str(session_file),
                            'model': None, 'thinkingLevel': 'off', 'messageCount': 0,
                            'isStreaming': stream is not None, 'isCompacting': False,
                            'autoCompactionEnabled': False})
        elif kind == 'prompt':
            text = message['message']
            # Pi extension probes are handled as no-turn prompts by the Node runtime.
            if text.startswith('bench-stream:'):
                agent = int(text.split(':', 1)[1])
                if stream is not None or not 0 <= agent < config['agents']:
                    raise ValueError('invalid_stream_prompt')
                log('prompt', agent=agent)
                reply(message, {'agentInvoked': True})
                stream = threading.Thread(target=produce, args=(agent,), daemon=True)
                stream.start()
            else:
                reply(message, {'agentInvoked': False})
        elif kind == 'abort':
            stopping.set()
            if stream is not None:
                stream.join(2)
            reply(message, {})
            emit({'type': 'agent_end', 'willRetry': False,
                  'messages': [{'role': 'assistant', 'stopReason': 'aborted'}]})
            emit({'type': 'agent_settled'})
        elif kind == 'get_commands':
            reply(message, {'commands': []})
        elif kind == 'get_available_models':
            reply(message, {'models': []})
        elif kind == 'get_session_stats':
            reply(message, {'tokens': {'input': 0, 'output': 0, 'total': 0}, 'cost': 0})
        else:
            reply(message, {})
finally:
    stopping.set()
    if stream is not None:
        stream.join(2)
