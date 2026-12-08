#!/usr/bin/env python3
"""Offline PTY peer. All paths and process ownership belong to the test fixture."""
import json
import os
import signal
import sys
import termios
import tty

# The orphan deliberately leaves the shell's process group/session. The shared
# PTY supervisor must reap it even when it ignores TERM and HUP.
child = os.fork()
if child == 0:
    os.setsid()
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    signal.signal(signal.SIGHUP, signal.SIG_IGN)
    while True:
        signal.pause()

tty.setraw(0)
with open(sys.argv[1], "w", encoding="utf8") as ready:
    json.dump({"pid": os.getpid(), "child": child, "home": os.environ.get("HOME")}, ready)

pending = b""
while True:
    data = os.read(0, 4096)
    if not data:
        break
    pending += data
    while b"\n" in pending:
        command, pending = pending.split(b"\n", 1)
        if command.startswith(b"echo:"):
            os.write(1, command[5:] + b"\n")
        elif command.startswith(b"emit:"):
            # Synthetic ANSI vectors supplied by isolated integration/Oracle tests.
            os.write(1, bytes.fromhex(command[5:].decode("ascii")))
        elif command == b"binary":
            os.write(1, b"RAW:\x00\xff\xc3\x28:END\n")
        elif command == b"size":
            rows, cols = termios.tcgetwinsize(0)
            os.write(1, f"SIZE:{rows}x{cols}\n".encode())
        elif command == b"exit":
            os.write(1, b"FINAL\n")
            sys.exit(0)
        elif command == b"pause":
            os.write(1, b"PAUSED\n")
            while True:
                signal.pause()
