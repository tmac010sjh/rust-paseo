#!/usr/bin/python3
"""Offline Pi RPC peer. No model, network, shell or agent orchestration."""
import json
import os
import sys
import uuid
from pathlib import Path

log_path = Path(sys.argv[0]).parent / 'peer.jsonl'

def log(kind, **fields):
    fd = os.open(log_path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
    try:
        os.write(fd, (json.dumps({'kind': kind, 'pid': os.getpid(), **fields}, ensure_ascii=False) + '\n').encode())
    finally:
        os.close(fd)

def emit(value):
    print(json.dumps(value, ensure_ascii=False), flush=True)

def reply(message, data):
    emit({'type': 'response', 'id': message['id'], 'command': message['type'], 'success': True, 'data': data})

session_file = Path(sys.argv[sys.argv.index('--session') + 1]) if '--session' in sys.argv else None
session_id = 'compat-offline-session'
if session_file:
    if session_file.exists() and session_file.stat().st_size:
        session_id = json.loads(session_file.read_text().splitlines()[0])['id']
    else:
        session_id = str(uuid.uuid4())
        session_file.write_text(json.dumps({'type': 'session', 'version': 3, 'id': session_id, 'cwd': os.getcwd()}) + '\n')
log('spawn')
for line in sys.stdin:
    msg = json.loads(line)
    kind = msg.get('type')
    if Path(sys.argv[0]).name.startswith('claude'):
        if kind == 'control_request':
            subtype = msg['request']['subtype']
            payload = (
                {'models': [{'value': 'offline-claude', 'displayName': 'Offline Claude', 'description': 'Isolated offline model'}]}
                if subtype == 'initialize' else {}
            )
            emit({'type': 'control_response', 'response': {'subtype': 'success', 'request_id': msg['request_id'], 'response': payload}})
            if subtype == 'initialize':
                emit({'type': 'system', 'subtype': 'init', 'session_id': 'compat-offline-session'})
            elif subtype == 'interrupt':
                log('abort')
                emit({'type': 'result', 'subtype': 'error_during_execution', 'is_error': True, 'session_id': 'compat-offline-session', 'uuid': 'interrupted'})
        elif kind == 'user':
            content = msg['message']['content']
            text = content if isinstance(content, str) else content[0]['text']
            log('prompt', text=text)
            emit({'type': 'stream_event', 'session_id': 'compat-offline-session', 'event': {'type': 'message_start', 'message': {'id': 'compat-message'}}})
            emit({'type': 'stream_event', 'session_id': 'compat-offline-session', 'event': {'type': 'content_block_start', 'index': 0, 'content_block': {'type': 'text', 'text': ''}}})
            for delta in ['compat-reply:', text]:
                emit({'type': 'stream_event', 'session_id': 'compat-offline-session', 'event': {'type': 'content_block_delta', 'index': 0, 'delta': {'type': 'text_delta', 'text': delta}}})
            if text != 'compat-hold':
                emit({'type': 'result', 'subtype': 'success', 'is_error': False, 'session_id': 'compat-offline-session', 'uuid': 'compat-result', 'result': 'compat-reply:' + text})
    elif kind == 'get_available_models':
        reply(msg, {'models': [{'provider': 'offline', 'id': 'fixture', 'name': 'Offline Pi', 'reasoning': True, 'contextWindow': 8192}]})
    elif kind == 'get_state':
        reply(msg, {'sessionId': session_id, 'model': {'provider': 'offline', 'id': 'fixture'}, 'thinkingLevel': 'off'})
    elif kind == 'prompt':
        text = msg['message']
        log('prompt', text=text)
        reply(msg, {'agentInvoked': True})
        emit({'type': 'message_start', 'message': {'role': 'assistant', 'content': []}})
        for delta in ['compat-reply:', text]:
            emit({'type': 'message_update', 'assistantMessageEvent': {'type': 'text_delta', 'delta': delta}})
        if text != 'compat-hold':
            emit({'type': 'agent_end', 'willRetry': False, 'messages': []})
            emit({'type': 'agent_settled'})
    elif kind == 'abort':
        log('abort')
        reply(msg, {})
        emit({'type': 'agent_end', 'willRetry': False, 'messages': [{'role': 'assistant', 'stopReason': 'aborted'}]})
        emit({'type': 'agent_settled'})
    else:
        reply(msg, {})
