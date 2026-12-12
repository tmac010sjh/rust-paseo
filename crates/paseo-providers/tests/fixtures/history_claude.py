#!/usr/bin/python3
"""Isolated Claude native-control peer. No network, credentials or model."""
import json
import os
import pathlib
import re
import sys
import time
import uuid

home = pathlib.Path(os.environ['HOME'])
(home / 'pid').write_text(str(os.getpid()))
args = sys.argv[1:]
session_id = args[args.index('--resume') + 1] if '--resume' in args else (
    args[args.index('--session-id') + 1] if '--session-id' in args else '00000000-0000-4000-8000-000000000100')
config = pathlib.Path(os.environ.get('CLAUDE_CONFIG_DIR', str(home / '.claude')))
project = re.sub(r'[^a-zA-Z0-9]', '-', os.path.realpath(os.getcwd()))
transcript = config / 'projects' / project / (session_id + '.jsonl')
scenario = os.environ.get('MOCK_SCENARIO', 'normal')


def emit(frame):
    print(json.dumps(frame), flush=True)


for line in sys.stdin:
    frame = json.loads(line)
    with (home / 'wire.jsonl').open('a') as out:
        out.write(json.dumps(frame) + '\n')
    if frame['type'] == 'control_request':
        request = frame['request']
        emit({'type': 'control_response', 'response': {'subtype': 'success', 'request_id': frame['request_id']}})
        if request['subtype'] == 'initialize':
            emit({'type': 'system', 'subtype': 'init', 'session_id': session_id})
    elif frame['type'] == 'user':
        if scenario == 'active_turn':
            emit({'type': 'stream_event', 'session_id': session_id, 'event': {'type': 'message_start', 'message': {'id': 'assistant-id'}}})
            time.sleep(30)
            continue
        transcript.parent.mkdir(parents=True, exist_ok=True)
        with transcript.open('a') as out:
            out.write(json.dumps({'type': 'user', 'uuid': frame.get('uuid', str(uuid.uuid4())), 'parentUuid': None, 'sessionId': session_id, 'message': frame['message']}) + '\n')
        emit({'type': 'result', 'subtype': 'success', 'session_id': session_id, 'result': ''})
