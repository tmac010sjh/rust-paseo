#!/usr/bin/python3 -I
"""Offline Pi RPC peer. No network, credentials or process launches."""
import json
import os
from pathlib import Path
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]


def trace(event):
    with (ROOT / 'peer.events').open('a') as stream:
        print(os.getpid(), event, file=stream)


def emit(kind, **frame):
    print(json.dumps(dict(type=kind, **frame)), flush=True)
    if kind != 'response':
        trace(kind)


def reply(prompt):
    if prompt == 'hold':
        trace('hold')  # remain active until a real stop/abort, no terminal on our own
        return
    prefix, number = prompt.split()
    if prefix != 'rp13d' or not number.isdecimal():
        raise ValueError('unexpected fixture prompt')
    message = {'role': 'assistant', 'responseId': f'offline-{number}', 'content': []}
    emit('message_start', message=message)
    emit('message_update', assistantMessageEvent={'type': 'text_delta', 'delta': 'reply '})
    # A reader that waits for history instead of observing the live delta cannot pass.
    deadline = time.monotonic() + 15
    while not (ROOT / 'finish').exists():
        if time.monotonic() >= deadline:
            raise TimeoutError
        time.sleep(0.01)
    emit('message_update', assistantMessageEvent={'type': 'text_delta', 'delta': number})
    message.update(content=[{'type': 'text', 'text': f'reply {number}'}], stopReason='stop')
    emit('message_end', message=message)
    emit('agent_end', willRetry=False, messages=[message])
    emit('agent_settled')


def main():
    session = Path(sys.argv[sys.argv.index('--session') + 1])
    if not session.resolve().is_relative_to(ROOT) or session.is_symlink():
        raise ValueError('non-fixture session')
    if not session.exists() or not session.stat().st_size:
        session.write_text(json.dumps({'type': 'session', 'version': 3, 'id': str(uuid.uuid4()),
                                       'cwd': str(Path.cwd())}) + '\n')
    with session.open() as stream:
        session_id = json.loads(stream.readline())['id']
    holding = False
    for line in sys.stdin:
        request = json.loads(line)
        kind = request['type']
        data = {'sessionId': session_id, 'model': {'provider': 'offline', 'id': 'rp-13d'}} if kind == 'get_state' else {}
        if kind == 'prompt':
            data = {'agentInvoked': True}
        emit('response', command=kind, id=request['id'], success=True, data=data)
        if kind == 'prompt':
            holding = request['message'] == 'hold'
            reply(request['message'])
        elif kind == 'abort' and holding:
            # Session teardown may also send abort after a completed turn.
            holding = False
            trace('abort')
            emit('agent_end', willRetry=False, messages=[])
            emit('agent_settled')


if __name__ == '__main__':
    main()
