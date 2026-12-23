#!/usr/bin/python3 -I
"""Run an existing offline peer, changing only how its bursts reach stdout."""
import fcntl
import io
import json
import os
import runpy
import sys
import termios
import time

assert os.environ['HOME'] == os.getcwd()
plan = os.environ['PIPE_PLAN']
tail = os.environ['PIPE_TAIL']
write = os.write
burst = io.BytesIO()
greeting = None


def drain_pipe():
    # Otherwise adjacent writes may coalesce before the runtime ever reads the
    # incomplete code point. FIONREAD on the pipe writer counts unread bytes.
    deadline = time.monotonic() + 3
    while fcntl.ioctl(1, termios.FIONREAD, bytes(4)) != bytes(4):
        if time.monotonic() >= deadline:
            raise TimeoutError('stdout not drained')
        time.sleep(0.001)


def chunks(lines):
    if plan == 'whole':
        return lines
    data = b''.join(lines)
    # The middle write starts and ends inside JSON and spans intervening lines.
    cuts = {2, len(data) - 5}
    if plan == 'split':
        # Split inside every UTF-8 sequence, escape and CRLF (never decode
        # individual pieces). Keep the same bytes as the other two layouts.
        for i, byte in enumerate(data):
            if byte & 0xc0 == 0x80 or data[i-1:i] in (b'\\', b'\r'):
                cuts.add(i)
    else:
        assert plan == 'batch'
    bounds = [0, *sorted(cuts), len(data)]
    return [data[a:b] for a, b in zip(bounds, bounds[1:])]


def publish():
    if not burst.tell():
        return
    data = burst.getvalue()
    burst.seek(0)
    burst.truncate()
    # Echo the actual input in both deltas and snapshots, not a counter that
    # would look right even if a peer received the first prompt twice.
    # Pi already substitutes the prompt in stream.jsonl.
    if greeting is not None:
        data = data.replace(b'Hello ', json.dumps(greeting, ensure_ascii=False)[1:-1].encode() + b' ')
    lines = data.splitlines()  # bytes, not str: U+2028 is not a frame delimiter
    last = json.loads(lines[-1])
    terminal = (last.get('type') in ('agent_settled', 'result') or
                last.get('event') == 'result' or last.get('method') == 'turn/completed')
    eof = terminal and tail != 'live'
    if eof and len(lines) > 1 and lines[-2] == lines[-1]:
        # Never leave a complete duplicate in front of the tail under test.
        lines.pop()
    lines = [line + (b'\r\n' if i % 2 == 0 else b'\n') for i, line in enumerate(lines)]
    if eof and tail in ('bare', 'truncated'):
        lines[-1] = lines[-1].rstrip(b'\r\n')
        if tail == 'truncated':
            lines[-1] = lines[-1][:-1]  # remove the closing brace

    parts = chunks(lines)
    assert b''.join(parts) == b''.join(lines)
    if '🌏'.encode() in data:
        if plan == 'split':
            assert all('🌏'.encode() not in part for part in parts)
        if plan == 'batch' and len(lines) >= 3:
            assert any(part.count(b'\n') >= 2 for part in parts)
    for i, part in enumerate(parts):
        if i:
            drain_pipe()
        if write(1, part) != len(part):
            raise OSError('short pipe write')
    if eof:
        os._exit(0)


class Requests:
    # Flush before each blocking read, including handshake and approval waits.
    # mock_peer reads stdin.buffer; fake_pi and fake_agy iterate over stdin.
    def readline(self):
        global greeting
        publish()
        line = sys.__stdin__.buffer.readline()
        if line:
            frame = json.loads(line)
            if frame.get('type') == 'user' or frame.get('event') == 'user':
                greeting = frame['message']['content']
            elif frame.get('method') == 'turn/start':
                greeting = frame['params']['input'][0]['text']
        return line

    def __iter__(self):
        return iter(self.readline, b'')


# Capture both output APIs, leaving the peers' log and session file writes alone.
sys.stdin = Requests()
sys.stdin.buffer = sys.stdin
sys.stdout = io.TextIOWrapper(burst)
os.write = lambda fd, data: burst.write(data) if fd == 1 else write(fd, data)
try:
    runpy.run_path(os.environ['PIPE_PEER'])
except SystemExit as exit_status:
    if exit_status.code == 0:
        publish()  # Pi --mode json never reads stdin
    raise
