#!/usr/bin/python3
"""Offline native prompt-history/recovery peer. No model, files are synthetic."""
import json
import os
import sys
import time

scenario = os.environ['MOCK_SCENARIO']
if scenario == 'stall_once_read':
    try:
        descriptor = os.open('history-stall-claimed', os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        scenario = 'legacy'
    else:
        os.close(descriptor)
        scenario = 'stall_read'
thread = 'source'
with open('pid', 'w') as marker:
    marker.write(str(os.getpid()))

def emit(frame, value=None, error=False):
    print(json.dumps({'id': frame['id'], 'error' if error else 'result': value}), flush=True)

def failed(frame):
    emit(frame, {'code': -32000, 'message': 'private synthetic RPC text'}, error=True)

def touch(name):
    with open(name, 'w') as marker:
        marker.write('synthetic checkpoint')

def wait_release():
    touch('history-stalled')
    while not os.path.exists('release-history'):
        time.sleep(.005)

messages = [('m1', 't1'), ('m2', 't2'), ('m3', 't2'), ('m4', 't3')]
for line in sys.stdin:
    frame = json.loads(line)
    with open('wire.jsonl', 'a') as log:
        log.write(json.dumps(frame) + '\n')
    method, params = frame.get('method'), frame.get('params', {})
    if method == 'initialize':
        emit(frame, {'userAgent': 'codex/0.155.0'})
    elif method == 'initialized':
        pass
    elif method in ('thread/start', 'thread/resume'):
        if scenario == 'delayed_resume':
            # Queue a second send during the handshake, then gate only history.
            time.sleep(0.5)
            scenario = 'controlled_read'
        thread = params.get('threadId', 'source')
        assert thread in ('source', 'forked')
        emit(frame, {'thread': {'id': thread}})
    elif method == 'thread/read':
        assert params['threadId'] == thread
        if not params['includeTurns']:
            if scenario == 'metadata_error':
                failed(frame)
            elif scenario == 'controlled_read' or scenario == 'stall_read':
                wait_release()
                emit(frame, {'thread': {'historyMode': 'legacy'}})
            else:
                paginated = scenario in ('paginated', 'isolated_pages', 'page_error',
                                         'repeat_cursor', 'page_budget', 'malformed_page')
                mode = 'paginated' if paginated else 'legacy'
                emit(frame, {'thread': {'historyMode': mode}})
        elif scenario == 'frame_budget':
            emit(frame, {'thread': {'turns': [], 'unused': 'x' * 16384}})
        else:
            entries = messages[:1] if thread == 'forked' else messages
            turns = [{'id': turn, 'items': [{'type': 'userMessage', 'id': mid}]} for mid, turn in entries]
            emit(frame, {'thread': {'turns': turns}})
    elif method == 'thread/items/list':
        assert params['threadId'] == thread and params['sortDirection'] == 'asc'
        cursor = params.get('cursor')
        if scenario == 'isolated_pages':
            # Both processes use the same opaque cursors, with private page contents.
            if cursor == 'middle':
                wait_release()
                if os.path.exists('disconnect'):
                    sys.exit(23)
            entries, following = {
                None: ([('m3', 't1'), ('m1', 't2')], 'middle'),
                'middle': ([('m1', 't3'), ('m2', 't3')], 'last'),
                'last': ([('m3', 't4')], None),
            }[cursor]
            rows = [{'turnId': f'{thread}-{turn}', 'item': {'type': 'userMessage', 'id': f'{thread}-{mid}'}}
                    for mid, turn in entries]
            emit(frame, {'data': rows, 'nextCursor': following})
        elif thread == 'forked':
            emit(frame, {'data': [{'turnId': 't1', 'item': {'type': 'userMessage', 'id': 'm1'}}], 'nextCursor': None})
        elif scenario == 'page_error' and cursor is not None:
            failed(frame)
        elif scenario == 'repeat_cursor':
            emit(frame, {'data': [], 'nextCursor': 'same'})
        elif scenario == 'page_budget':
            emit(frame, {'data': [], 'nextCursor': str(int(cursor or '0') + 1)})
        elif scenario == 'malformed_page' and cursor is not None:
            emit(frame, {'data': None})
        else:
            entries = messages[:2] if cursor is None else messages[2:]
            emit(frame, {'data': [{'turnId': turn, 'item': {'type': 'userMessage', 'id': mid}} for mid, turn in entries], 'nextCursor': 'next' if cursor is None else None})
    elif method == 'thread/fork':
        assert params['threadId'] == 'source'
        thread = 'forked'
        emit(frame, {'thread': {'id': 'forked'}, 'model': 'test-model', 'modelProvider': 'offline', 'serviceTier': None, 'cwd': os.getcwd(), 'approvalPolicy': 'on-request', 'approvalsReviewer': 'user', 'sandbox': {}})
    elif method == 'thread/rollback':
        assert params == {'threadId': 'forked', 'numTurns': 2}
        thread = 'forked'
        emit(frame, {'thread': {'id': thread}})
    elif method == 'turn/start':
        assert params['threadId'] == thread
        touch('turn-started')
        emit(frame, {'turn': {'id': 'continued'}})
        if scenario != 'active_turn':
            print(json.dumps({'method': 'turn/completed', 'params': {'threadId': thread, 'turn': {'id': 'continued', 'status': 'completed'}}}), flush=True)
    elif method == 'turn/interrupt':
        emit(frame, {})
        print(json.dumps({'method': 'turn/completed', 'params': {'threadId': thread, 'turn': {'id': 'continued', 'status': 'interrupted'}}}), flush=True)
    else:
        raise AssertionError(('unexpected native method', method))
