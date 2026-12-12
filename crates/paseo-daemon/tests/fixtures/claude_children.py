#!/usr/bin/python3
"""Isolated native Claude peer: stdin/stdout + task gate in the test home only."""
import json, os, time
from pathlib import Path

def emit(message):
    print(json.dumps(message), flush=True)

native = "offline-child-session"
for line in __import__('sys').stdin:
    message = json.loads(line)
    if message.get('type') == 'control_request':
        emit({'type':'control_response','response':{'subtype':'success','request_id':message['request_id'],'response':{}}})
        if message['request']['subtype'] == 'initialize':
            emit({'type':'system','subtype':'init','session_id':native})
    elif message.get('type') == 'user':
        emit({'type':'stream_event','session_id':native,'event':{'type':'message_start','message':{'id':'parent-answer'}}})
        emit({'type':'system','subtype':'task_started','task_id':'task','tool_use_id':'child','task_type':'local_agent','subagent_type':'Explore','description':'offline task','prompt':'read local fixtures'})
        emit({'type':'system','subtype':'task_started','task_id':'shell','tool_use_id':'shell','task_type':'local_bash','subagent_type':'general-purpose'})
        for tokens in [1000, 1000, 1001, 1049]:
            emit({'type':'system','subtype':'task_progress','task_id':'task','usage':{'total_tokens':tokens}})
        gate = Path(os.environ['CHILD_TEST_GATE'])
        deadline = time.monotonic() + 20
        while not gate.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        if not gate.exists():
            raise RuntimeError('isolated child test gate deadline')
        for tokens in [2000, 2000, 2001]:
            emit({'type':'system','subtype':'task_notification','task_id':'task','status':'completed','usage':{'total_tokens':tokens}})
        emit({'type':'result','subtype':'success','is_error':False,'session_id':native,'uuid':'result','result':'parent final'})
