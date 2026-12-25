#!/usr/bin/python3
"""Offline Pi RPC peer shared by both targets. No SDK, model or network calls.

PRD rp-4e-stream-integrity: atomic epoch/state publication, actual thread
liveness, bounded per-second source evidence, and owned temporary sessions.
The paired timeline benchmark reuses a daemon-owned session file when one is
provided; existing history is read without being overwritten.
"""
import json
import math
import os
from pathlib import Path
import stat
import sys
import threading
import time


def session_path(root, argv):
    path = root / f'peer-session-{os.getpid()}.jsonl'
    if '--session' in argv:
        index = argv.index('--session') + 1
        if index >= len(argv):
            raise ValueError('invalid_peer_session')
        path = Path(argv[index])
    if (not path.is_absolute() or not path.resolve().is_relative_to(root)
            or path.is_symlink() or path.suffix != '.jsonl'):
        raise ValueError('invalid_peer_session')
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(descriptor, 'r+') as file:
        metadata = os.fstat(file.fileno())
        if not stat.S_ISREG(metadata.st_mode):
            raise ValueError('invalid_peer_session')
        if metadata.st_size:
            # The daemon may have created and populated this session before
            # launching the peer. Keep its identity and history intact.
            return path
        file.write(json.dumps({'type': 'session', 'version': 3,
                              'id': f'bench-{os.getpid()}', 'cwd': str(Path.cwd())}) + '\n')
    return path


class Peer:
    def __init__(self, root, argv):
        self.root = root
        self.config = json.loads((root / 'stream-config.json').read_text())
        self.output_lock = threading.Lock()
        self.stopping = threading.Event()
        self.stream = None
        self.session_file = session_path(root, argv)
        first_line = self.session_file.read_text().splitlines()[0]
        self.session_id = json.loads(first_line)['id']

    def emit(self, value):
        with self.output_lock:
            print(json.dumps(value, separators=(',', ':')), flush=True)

    def log(self, kind, **fields):
        descriptor = os.open(self.root / 'peer-processes.jsonl',
                             os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
        try:
            os.write(descriptor, (json.dumps({'kind': kind, 'pid': os.getpid(),
                                             **fields}) + '\n').encode())
        finally:
            os.close(descriptor)

    def state(self, agent, phase, emitted, error_code=None):
        destination = self.root / f'peer-state-{agent}.json'
        temporary = destination.with_suffix('.tmp')
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(descriptor, 'w') as file:
            json.dump({'agent': agent, 'pid': os.getpid(), 'phase': phase,
                       'thread_alive': phase in ('waiting', 'emitting'),
                       'emitted': emitted, 'updated': time.monotonic(),
                       'error_code': error_code}, file, allow_nan=False)
        temporary.replace(destination)

    def reply(self, message, data):
        self.emit({'type': 'response', 'id': message['id'], 'command': message['type'],
                   'success': True, 'data': data})

    def produce(self, agent):
        seq, error_code = 0, None
        try:
            self.state(agent, 'waiting', 0)
            self.log('stream_waiting', agent=agent)
            gate = self.root / 'stream-epoch'
            last_state = time.monotonic()
            while not gate.exists():
                if self.stopping.wait(0.005):
                    return
                if time.monotonic() - last_state >= 1:
                    self.state(agent, 'waiting', 0)
                    last_state = time.monotonic()
            try:
                epoch = float(gate.read_text())
                if not math.isfinite(epoch) or epoch <= 0:
                    raise ValueError('invalid_stream_epoch')
            except (OSError, ValueError):
                error_code = 'invalid_stream_epoch'
                return
            self.emit({'type': 'agent_start'})
            while not self.stopping.is_set():
                deadline = epoch + seq / self.config['stream_hz']
                if self.stopping.wait(max(0, deadline - time.monotonic())):
                    break
                if (self.root / 'stream-stop').exists():
                    break
                next_seq = seq + 1
                text = json.dumps({'agent': agent, 'seq': next_seq,
                                   'payload': 'x' * self.config['payload_bytes']},
                                  separators=(',', ':'))
                # Explicit message identity bounds logs --tail pages on both targets.
                self.emit({'type': 'message_start', 'message': {
                    'role': 'assistant', 'content': [], 'responseId': f'bench-{agent}-{next_seq}'}})
                self.emit({'type': 'message_update', 'assistantMessageEvent': {
                    'type': 'text_delta', 'contentIndex': 0, 'delta': text}})
                seq = next_seq
                if seq == 1 or time.monotonic() - last_state >= 1:
                    self.state(agent, 'emitting', seq)
                    last_state = time.monotonic()
        except (OSError, ValueError, TypeError, KeyError):
            error_code = 'peer_output_failed'
        finally:
            self.state(agent, 'failed' if error_code else 'stopped', seq, error_code)
            self.log('stream_failed' if error_code else 'stream_stopped',
                     agent=agent, emitted=seq, error_code=error_code)
            if not error_code and (self.root / 'stream-stop').exists():
                self.emit({'type': 'agent_end', 'willRetry': False,
                           'messages': [{'role': 'assistant', 'stopReason': 'complete'}]})
                self.emit({'type': 'agent_settled'})

    def run(self):
        self.log('spawn')
        try:
            for line in sys.stdin:
                message = json.loads(line)
                kind = message.get('type')
                if kind == 'get_state':
                    self.reply(message, {'sessionId': self.session_id,
                        'sessionFile': str(self.session_file), 'model': None,
                        'thinkingLevel': 'off', 'messageCount': 0,
                        'isStreaming': bool(self.stream and self.stream.is_alive()
                                            and not self.stopping.is_set()),
                        'isCompacting': False, 'autoCompactionEnabled': False})
                elif kind == 'prompt':
                    text = message['message']
                    if text.startswith('bench-stream:'):
                        agent = int(text.split(':', 1)[1])
                        if self.stream is not None or not 0 <= agent < self.config['agents']:
                            raise ValueError('invalid_stream_prompt')
                        self.log('prompt', agent=agent)
                        self.stream = threading.Thread(target=self.produce, args=(agent,), daemon=True)
                        self.stream.start()
                        self.reply(message, {'agentInvoked': True})
                    else:
                        self.reply(message, {'agentInvoked': False})
                elif kind == 'abort':
                    self.stopping.set()
                    if self.stream is not None:
                        self.stream.join(2)
                    self.reply(message, {})
                    self.emit({'type': 'agent_end', 'willRetry': False,
                               'messages': [{'role': 'assistant', 'stopReason': 'aborted'}]})
                    self.emit({'type': 'agent_settled'})
                elif kind == 'get_commands':
                    self.reply(message, {'commands': []})
                elif kind == 'get_available_models':
                    self.reply(message, {'models': []})
                elif kind == 'get_session_stats':
                    self.reply(message, {'tokens': {'input': 0, 'output': 0, 'total': 0}, 'cost': 0})
                else:
                    self.reply(message, {})
        finally:
            self.stopping.set()
            if self.stream is not None:
                self.stream.join(2)


if __name__ == '__main__':
    if '--version' in sys.argv:
        print('0.0.0')
    else:
        try:
            Peer(Path(sys.argv[0]).resolve().parent, sys.argv[1:]).run()
        except (OSError, ValueError, TypeError, KeyError):
            print('peer_rpc_failed', file=sys.stderr)
            sys.exit(1)
