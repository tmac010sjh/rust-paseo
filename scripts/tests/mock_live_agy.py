#!/usr/bin/python3 -B
"""Offline stand-in installed only after the real model picker opens in agy-dry."""
import json
from pathlib import Path
import re
import sys
import time

from live_approval import authorize, with_effort

home = Path.home()
args = with_effort(sys.argv[1:])
resume = '--conversation' in args
line = sys.stdin.buffer.readline(1024)
authorize(line, home / ('permit-resume' if resume else 'permit'), home / 'dry.calls')
code = home / 'dry.code'
if resume:
    assert args[-1] == 'dry-session'
    response = code.read_text()
else:
    code.write_text(re.search(r'CODE-[A-F0-9]{10}', json.loads(line)['message']['content'])[0])
    response = 'READY'
print(json.dumps({'event': 'init', 'conversation_id': 'dry-session'}), flush=True)
# Model an actual step so the create response precedes the answer and the
# hosted client has time to subscribe to the newly opened conversation.
print(json.dumps({'event': 'step_update', 'step_update': {
    'step_type': 'agent_response', 'step_index': 0, 'state': 'ACTIVE'}}), flush=True)
time.sleep(1)
print(json.dumps({'event': 'result', 'result': {'conversation_id': 'dry-session',
      'status': 'SUCCESS', 'response': response, 'num_turns': 2 if resume else 1}}), flush=True)
# Match the native stream transport lifetime.
sys.stdin.buffer.read()
