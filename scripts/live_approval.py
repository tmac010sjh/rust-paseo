#!/usr/bin/python3 -B
"""Private agy executable for W4.4. Charge every user frame before forwarding it."""
import fcntl
import json
import os
from pathlib import Path
import re
import select
import subprocess
import sys

BINARY = '/home/ubuntu/.local/bin/agy'
TARGET = Path('/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4d-live-browser-e2e')
COUNTER = TARGET / 'agy.calls'
PREFIX = ['--print=', '--input-format', 'stream-json', '--output-format', 'stream-json',
          '--mode', 'auto', '--model', 'gemini-4-hydrogen-low', '--effort', 'low']


def charge(counter):
    # One durable byte per request, even across parallel starts or a failed run.
    with counter.open('a+b') as ledger:
        fcntl.flock(ledger, fcntl.LOCK_EX)
        ledger.seek(0)
        if ledger.read(4) not in (b'', b'1', b'11'):
            raise ValueError('budget exhausted or corrupt')
        ledger.write(b'1')
        ledger.flush()
        os.fsync(ledger.fileno())


def validate(args):
    tail = args[len(PREFIX):]
    if args[:len(PREFIX)] != PREFIX or (tail and not (
            len(tail) == 2 and tail[0] == '--conversation' and re.fullmatch('[a-zA-Z0-9_-]{1,128}', tail[1]))):
        raise ValueError('unexpected model or options')


def with_effort(args):
    # The hosted model picker sends a model slug but has no effort control.
    if '--effort' not in args:
        pos = len(PREFIX) - 2
        args = args[:pos] + ['--effort', 'low'] + args[pos:]
    validate(args)
    return args


def authorize(line, permit, counter):
    frame = json.loads(line)
    prompt = permit.read_text()
    if not 0 < len(prompt.encode()) <= 200 or frame != {'event': 'user', 'message': {'content': prompt}}:
        raise ValueError('unexpected user frame')
    permit.unlink()  # one explicitly armed message, never retry
    charge(counter)


def main(args):
    os.umask(0o077)
    home = Path(os.environ['HOME'])
    if home.parts[-2:] != ('paseo', 'provider-home') or not (home / 'rp-4d').is_file():
        return 75
    if args in (['models'], ['--help']):
        os.execv(BINARY, [BINARY, *args])
    args = with_effort(args)
    line = sys.stdin.buffer.readline(1024)
    if not line.endswith(b'\n'):
        return 75
    permit = home / ('permit-resume' if '--conversation' in args else 'permit')
    authorize(line, permit, COUNTER)
    # A follow-up must use a fresh --conversation process. Keep the stream
    # open until shutdown, but propagate early CLI exits to the daemon.
    with subprocess.Popen([BINARY, *args], stdin=subprocess.PIPE) as child:
        child.stdin.write(line)
        child.stdin.flush()
        while child.poll() is None:
            if select.select([sys.stdin], [], [], 0.1)[0]:
                break
    return child.returncode


if __name__ == '__main__':
    try:
        sys.exit(main(sys.argv[1:]))
    except (OSError, KeyError, ValueError):
        sys.exit(75)
