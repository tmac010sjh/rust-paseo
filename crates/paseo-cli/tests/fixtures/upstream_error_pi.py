#!/usr/bin/python3
"""Replay the incident's upstream failures offline; never call an external model."""
import json
import os
import sys
import time
from pathlib import Path

session = Path(sys.argv[sys.argv.index('--session') + 1])
if not session.exists() or not session.stat().st_size:
    session.write_text(json.dumps({
        'type': 'session', 'version': 3, 'id': 'upstream-error-native',
        'cwd': os.getcwd(),
    }) + '\n')


def emit(frame):
    print(json.dumps(frame), flush=True)


def reply(command, data):
    emit({'type': 'response', 'id': command['id'], 'success': True, 'data': data})


def attempt(error, retry):
    message = {
        'role': 'assistant', 'content': [], 'stopReason': 'error',
        'provider': 'xc', 'model': 'gpt-6.1-sol',
    }
    if error is not None:
        message['errorMessage'] = error
    emit({'type': 'message_start', 'message': {'role': 'assistant'}})
    emit({'type': 'message_end', 'message': message})
    emit({'type': 'agent_end', 'willRetry': retry, 'messages': [message]})


for line in sys.stdin:
    command = json.loads(line)
    if command['type'] == 'get_state':
        reply(command, {'sessionId': 'upstream-error-native',
                        'model': {'provider': 'xc', 'id': 'gpt-6.1-sol'}})
    elif command['type'] == 'prompt':
        reply(command, {'agentInvoked': True})
        if command['message'].splitlines()[0] == 'recover':
            emit({'type': 'agent_end', 'willRetry': False, 'messages': []})
        else:
            for number in range(1, 9):
                attempt('xc API error (503): {"message":"Service temporarily unavailable","type":"api_error"}', True)
                emit({'type': 'auto_retry_start', 'attempt': number})
            Path('retry-ready').touch()
            deadline = time.monotonic() + 15
            while not Path('finish-retry').exists():
                if time.monotonic() >= deadline:
                    raise RuntimeError('test did not release retry barrier')
                time.sleep(0.01)
            if command['message'].splitlines()[0] == 'exhausted-retry':
                final_error = 'ed API error (429): {"code":"gift_api_limited","message":"The account\'s concurrent request limit has been reached.","type":"rate_limit_error"}'
                emit({'type': 'auto_retry_end', 'success': False, 'finalError': final_error})
                # Terminal assistant frames can omit the exhausted retry's diagnostic.
                attempt(None, False)
            else:
                attempt('xc API error (403): {"code":"non_agent_workload_not_allowed","type":"permission_error"}', False)
        emit({'type': 'agent_settled'})
    else:
        reply(command, {})
