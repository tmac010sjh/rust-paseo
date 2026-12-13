#!/usr/bin/python3
"""Offline Codex app-server rewind peer; synthetic state and no network/model."""
import json
import os
import sys
import time

scenario = os.environ.get('MOCK_SCENARIO', 'legacy')
thread = 'source'
mode = 'paginated' if scenario in ('paginated', 'repeat_cursor', 'page_budget') else 'legacy'
messages = [('m1', 't1'), ('m2', 't2'), ('m3', 't2'), ('m4', 't3')]
with open('pid', 'w') as marker:
    marker.write(str(os.getpid()))

def emit(value):
    print(json.dumps(value), flush=True)

def fail(frame):
    emit({'id':frame['id'], 'error':{'code':-32000, 'message':'synthetic private error must not escape'}})

for line in sys.stdin:
    frame = json.loads(line)
    with open('wire.jsonl', 'a') as log:
        log.write(json.dumps(frame) + '\n')
    method = frame.get('method')
    params = frame.get('params', {})
    if method == 'initialize':
        emit({'id':frame['id'], 'result':{'userAgent':'codex/0.156.0' if scenario == 'modern' else 'codex/0.155.0'}})
    elif method == 'initialized':
        pass
    elif method in ('thread/start', 'thread/resume'):
        assert params.get('threadId', 'source') == 'source'
        emit({'id':frame['id'], 'result':{'thread':{'id':'source'}}})
    elif method == 'thread/read' and not params['includeTurns']:
        if scenario == 'metadata_error':
            fail(frame)
        else:
            emit({'id':frame['id'], 'result':{'thread':{'historyMode':mode}}})
    elif method == 'thread/read':
        if scenario == 'history_error':
            fail(frame)
        else:
            items = messages if scenario != 'duplicate' else messages + [messages[-1]]
            if scenario == 'prompt_budget':
                items = [(f'm{i}', f't{i}') for i in range(8193)]
            if scenario == 'index_budget':
                items = [(f'm{i}' + 'x' * 1000, f't{i}' + 'y' * 1000) for i in range(3000)]
            if scenario == 'row_budget':
                turns = [{'id':'t1','items':[{'type':'agentMessage','id':f'a{i}'} for i in range(65537)]}]
            else:
                turns = [{'id':turn, 'items':[{'type':'userMessage','id':message}]} for message,turn in items]
            if scenario == 'malformed_history':
                turns = [{'id':42, 'items':[]}]
            if scenario == 'wrong_id':
                emit({'id':str(frame['id']), 'result':{'thread':{'turns':[]}}})
            emit({'id':frame['id'], 'result':{'thread':{'turns':turns}}})
    elif method == 'thread/items/list':
        if scenario in ('repeat_cursor', 'page_budget'):
            page = int(params.get('cursor', '0'))
            emit({'id':frame['id'], 'result':{'data':[], 'nextCursor':str(1 if scenario == 'repeat_cursor' else page + 1)}})
            continue
        page = messages[:2] if 'cursor' not in params else messages[2:]
        emit({'id':frame['id'], 'result':{'data':[{'turnId':turn, 'item':{'type':'userMessage','id':message}} for message,turn in page], 'nextCursor':'next' if 'cursor' not in params else None}})
    elif method == 'thread/fork':
        assert params['threadId'] == 'source'
        assert params['cwd'] == os.getcwd()
        assert params['model'] == 'test-model'
        assert params['config'] == {'approval_policy':'on-request','sandbox_mode':'workspace-write'}
        assert params['excludeTurns'] is True and params['persistExtendedHistory'] is True
        if scenario == 'fork_error':
            fail(frame)
        elif scenario == 'stall':
            with open('fork-stalled', 'w') as marker:
                marker.write('fork received; deliberately no response')
            while True:
                time.sleep(1)
        else:
            result = {'thread':{'id':'forked'}, 'model':'test-model','modelProvider':'offline', 'serviceTier':None, 'cwd':os.getcwd(), 'approvalPolicy':'on-request', 'approvalsReviewer':'user', 'sandbox':{}}
            if scenario == 'malformed_fork':
                result['thread']['id'] = 42
            if scenario == 'mismatch_cwd':
                result['cwd'] = '/wrong/cwd'
            emit({'id':frame['id'], 'result':result})
    elif method == 'thread/rollback':
        assert params == {'threadId':'forked','numTurns':2}
        if scenario == 'rollback_error':
            fail(frame)
        else:
            emit({'id':frame['id'], 'result':{'thread':{'id':42 if scenario == 'malformed_rollback' else 'forked'}}})
    elif method == 'turn/start':
        # This assertion checks the daemon caller's selected continuation, not a
        # fake peer automatically accepting whatever thread the adapter sends.
        expected = 'source' if scenario.endswith('error') or scenario.startswith('malformed_') or scenario == 'mismatch_cwd' else 'forked'
        assert params['threadId'] == expected, (scenario, params)
        thread = expected
        emit({'id':frame['id'], 'result':{'turn':{'id':'continued'}}})
        emit({'method':'turn/completed','params':{'threadId':thread,'turn':{'id':'continued','status':'completed'}}})
    else:
        raise AssertionError(('unexpected method',method))
