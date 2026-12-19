#!/usr/bin/python3
"""Isolated Pi RPC peer: deliver a controlled gateway failure, without network I/O."""
import json
import os
import sys
from pathlib import Path

session = Path(sys.argv[sys.argv.index('--session') + 1])
if session.exists() and session.stat().st_size:
    session_id = json.loads(session.read_text().splitlines()[0])['id']
else:
    session_id = 'settled-error-cancel-fixture'
    session.write_text(json.dumps({
        'type': 'session', 'version': 3, 'id': session_id, 'cwd': os.getcwd(),
    }) + '\n')

for line in sys.stdin:
    message = json.loads(line)
    print(json.dumps({
        'type': 'response', 'id': message['id'], 'command': message['type'],
        'success': True, 'data': {'sessionId': session_id},
    }), flush=True)
    if message['type'] == 'prompt':
        print(json.dumps({
            'type': 'agent_end', 'willRetry': False,
            'messages': [{'role': 'assistant', 'stopReason': 'error',
                          'errorMessage': 'om API error (403): insufficient balance'}],
        }), flush=True)
        print(json.dumps({'type': 'agent_settled'}), flush=True)
