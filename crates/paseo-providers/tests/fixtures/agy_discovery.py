#!/usr/bin/python3
"""Offline discovery peer. Never reads the parent user's configuration."""
import os
import signal
import sys
from pathlib import Path

assert Path.home() == Path.cwd()
arg, = sys.argv[1:]
with open("calls", "a", encoding="ascii") as log:
    print(arg, os.getpid(), file=log)

if arg == "--help":
    print("--input-format")
    print("--output-format --print", file=sys.stderr)
else:
    assert arg == "models"
    mode = os.environ["DISCOVERY_CASE"]
    if mode == "timeout":
        # Keep the output pipes open in both processes. Block before fork so
        # TERM cannot terminate either process during initialization.
        signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM})
        helper = os.fork()
        signal.alarm(15)
        if helper:
            Path("helper").write_text(str(helper), encoding="ascii")
            assert signal.sigwait({signal.SIGTERM}) == signal.SIGTERM
            Path("term").touch()
        while True:
            signal.pause()
    elif mode == "invalid":
        sys.stdout.buffer.write(b"\xff")
    else:
        assert mode == "verbose"
        sys.stderr.buffer.write(b"offline diagnostic\n" * 16384)
        sys.stderr.flush()
        print('[{"id":"offline-model","name":"Example","private":true}]')
