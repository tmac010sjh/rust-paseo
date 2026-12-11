#!/usr/bin/python3
"""Offline Pi peer for CLI crash recovery; persists the same identity it reports."""
import json
import os
import sys
from pathlib import Path

session_id = 'offline'
session_file = Path(sys.argv[sys.argv.index('--session') + 1]) if '--session' in sys.argv else None
if session_file:
    if session_file.exists() and session_file.stat().st_size:
        session_id = json.loads(session_file.read_text().splitlines()[0])['id']
    else:
        session_file.write_text(json.dumps({'type': 'session', 'version': 3, 'id': session_id, 'cwd': os.getcwd()}) + '\n')
for line in sys.stdin:
    message = json.loads(line)
    print(json.dumps({'type': 'response', 'id': message['id'], 'success': True, 'data': {'sessionId': session_id}}), flush=True)
    if message['type'] == 'prompt' and message['message'] != 'hold':
        print(json.dumps({'type': 'agent_end', 'messages': []}), flush=True)
        print(json.dumps({'type': 'agent_settled'}), flush=True)
