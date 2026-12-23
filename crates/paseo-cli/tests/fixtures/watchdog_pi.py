#!/usr/bin/python3
"""Deterministic Pi RPC peer: local printf only, no models or credentials."""
import json
import os
import subprocess
import sys
import time
from pathlib import Path

session = Path(sys.argv[sys.argv.index('--session') + 1])
if not session.exists() or not session.stat().st_size:
    session.write_text(json.dumps({'type': 'session', 'version': 3, 'id': 'watchdog-native', 'cwd': os.getcwd()}) + '\n')

def emit(frame):
    # Only this offline fixture's fixed frames are captured; no real provider runs.
    with session.with_name(session.name + '.events.jsonl').open('a') as out:
        out.write(json.dumps(frame) + '\n')
    print(json.dumps(frame), flush=True)

def reply(cmd):
    emit({'type': 'response', 'id': cmd['id'], 'success': True, 'data': {'sessionId': 'watchdog-native', 'agentInvoked': True}})

def store(message):
    with session.open('a') as out:
        out.write(json.dumps({'type': 'message', 'message': message}) + '\n')

for line in sys.stdin:
    cmd = json.loads(line)
    if cmd['type'] != 'prompt':
        if cmd['type'] == 'get_state' and Path('no-handshake').exists():
            time.sleep(30)
            continue
        reply(cmd)
        continue
    mode = cmd['message']
    store({'role': 'user', 'content': mode})
    if mode == 'no-ack':
        time.sleep(30)
        continue
    reply(cmd)
    if mode == 'exit':
        sys.exit(7)
    if mode == 'stream-cut':
        os.close(1)
        time.sleep(30)
        continue
    if mode in ('thinking', 'silent'):
        if mode == 'thinking':
            emit({'type': 'message_update', 'assistantMessageEvent': {'type': 'thinking_delta', 'delta': 'considering the solution'}})
        continue
    emit({'type': 'tool_execution_start', 'toolCallId': 'local-printf', 'toolName': 'bash', 'args': {'command': 'printf watchdog-ok'}})
    result = subprocess.run(['/usr/bin/printf', 'watchdog-ok'], check=True, capture_output=True, text=True).stdout
    Path('tool-ran').write_text(result)
    store({'role': 'assistant', 'content': [{'type': 'toolCall', 'id': 'local-printf', 'name': 'bash', 'arguments': {'command': 'printf watchdog-ok'}}]})
    store({'role': 'toolResult', 'toolCallId': 'local-printf', 'toolName': 'bash', 'content': [{'type': 'text', 'text': result}]})
    emit({'type': 'tool_execution_end', 'toolCallId': 'local-printf', 'toolName': 'bash', 'result': {'content': [{'type': 'text', 'text': result}]}, 'isError': False})
    emit({'type': 'agent_end', 'willRetry': False, 'messages': []})
    emit({'type': 'agent_settled'})
