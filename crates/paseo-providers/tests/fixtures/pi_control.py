#!/usr/bin/python3
"""One-slot RPC peer. Only the parent can release an outstanding inspect."""
import json
from pathlib import Path
import sys
import time


def emit(**fields):
    print(json.dumps(fields), flush=True)


for line in sys.stdin:
    command = json.loads(line)
    kind = command['type']
    with open('commands', 'a', encoding='utf-8') as log:
        print(kind, file=log)
    if 'id' not in command:
        break
    request_id = command['id']
    state = {}
    if kind == 'get_state':
        if request_id == 'open-state':
            state = {'sessionId': 'session', 'model': {'provider': '', 'id': 'missing'}}
        else:
            Path('pending').touch()
            deadline = time.monotonic() + 12
            while not Path('resume').exists():
                if time.monotonic() > deadline:
                    sys.exit(3)
                time.sleep(0.005)
            emit(type='response', id='stale', success=True, data={})
            emit(type='extension_ui_request', method='notify',
                 message='paseo_submitted_user_entry {"id":"stale"}')
            state = {'sessionId': 'session', 'model': {'provider': 'fixture', 'id': ''}}
    elif kind == 'prompt':
        emit(type='thinking_level_changed', level='low')
        state = {'agentInvoked': True}
    elif kind == 'abort':
        emit(type='response', id=request_id, success=False, error='still running')
        continue
    elif kind == 'steer':
        emit(type='response', id=request_id, success=True, data={})
        emit(type='agent_end', messages=[])
        emit(type='agent_settled')
        continue
    elif kind != 'clear_queue':
        sys.exit(4)
    emit(type='response', id=request_id, success=True, data=state)
