#!/usr/bin/python3
"""Replay bug-20261220-b2141a offline: a Pi RPC peer whose model quota/rate-limit
rejects every retry and then settles the turn as failed. No network I/O."""
import json
import os
import sys
from pathlib import Path

session = Path(sys.argv[sys.argv.index('--session') + 1])
if session.exists() and session.stat().st_size:
    session_id = json.loads(session.read_text().splitlines()[0])['id']
else:
    session_id = 'quota-429-fixture'
    session.write_text(json.dumps({
        'type': 'session', 'version': 3, 'id': session_id, 'cwd': os.getcwd(),
    }) + '\n')

ERROR = (
    'ed API error (429): {"code":"gift_api_limited",'
    '"message":"The account\'s concurrent request limit has been reached.",'
    '"type":"rate_limit_error"}'
)


def emit(frame):
    print(json.dumps(frame), flush=True)


def attempt(retry):
    message = {
        'role': 'assistant', 'content': [], 'stopReason': 'error',
        'provider': 'ed', 'model': 'deepseek-v4.1-flash-1214', 'errorMessage': ERROR,
    }
    emit({'type': 'message_start', 'message': {'role': 'assistant'}})
    emit({'type': 'message_end', 'message': message})
    emit({'type': 'agent_end', 'willRetry': retry, 'messages': [message]})


for line in sys.stdin:
    message = json.loads(line)
    if message['type'] == 'prompt':
        emit({'type': 'response', 'id': message['id'], 'success': True,
              'data': {'agentInvoked': True}})
        # Four throttled attempts (as recorded in the incident's native session),
        # then the terminal failure the daemon must surface as `lastError`.
        for number in range(1, 4):
            attempt(True)
            emit({'type': 'auto_retry_start', 'attempt': number})
        attempt(False)
        emit({'type': 'agent_settled'})
    elif message['type'] == 'get_state':
        emit({'type': 'response', 'id': message['id'], 'success': True,
              'data': {'sessionId': session_id,
                       'model': {'provider': 'ed', 'id': 'deepseek-v4.1-flash-1214'}}})
    else:
        emit({'type': 'response', 'id': message['id'], 'success': True,
              'data': {'sessionId': session_id}})
