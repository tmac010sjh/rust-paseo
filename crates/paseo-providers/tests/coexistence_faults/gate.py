#!/usr/bin/python3 -I
"""Pause existing offline peers at a live turn, without changing their frames."""
import io
import json
import os
import runpy
import signal
import socket
import sys


leader = os.getpid()
assert os.getpgrp() == leader and os.getcwd() == os.environ["HOME"]

# Inherit the disposition across fork so even the earliest TERM is ignored.
# The kill cases also retain stdout so the actor must observe the leader's
# death independently of pipe EOF. Other cases leave only stderr open.
hold_stdout = os.environ["COEX_HOLD_STDOUT"] == "1"
previous = signal.signal(signal.SIGTERM, signal.SIG_IGN)
child = os.fork()
if child == 0:
    os.close(0)
    if not hold_stdout:
        os.close(1)
    signal.alarm(45)
    while True:
        signal.pause()
signal.signal(signal.SIGTERM, previous)
with open("groups.jsonl", "a") as log:
    print(json.dumps([leader, child]), file=log)

control = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
control.bind(f"gate-{leader}")
control.settimeout(30)
write = os.write
line = bytearray()


def checkpoint(frame):
    return (frame.get("type") == "message_update"  # Pi multi
            or frame.get("request", {}).get("subtype") == "can_use_tool"
            or frame.get("method") == "item/commandExecution/requestApproval"
            or frame.get("step_update", {}).get("text_delta") == "Hello ")


def forward(fd, data):
    # The native fixtures split frames across writes, including inside UTF-8.
    n = write(fd, data)
    if fd == 1:
        line.extend(data[:n])
        if line.endswith(b"\n"):
            frame = json.loads(line)
            line.clear()
            if checkpoint(frame):
                action = control.recv(16)
                if action == b"exit":
                    os._exit(31)
                if action == b"zero":
                    os._exit(0)
                if action == b"kill":
                    assert hold_stdout
                    os.kill(leader, signal.SIGKILL)
                assert action == b"continue"
    return n


class PiOutput(io.FileIO):
    def write(self, data):
        return forward(1, data)


# Native peers use os.write, Pi uses sys.stdout.buffer.
os.write = forward
sys.stdout = io.TextIOWrapper(PiOutput(1, "wb", closefd=False))
runpy.run_path("provider-mock")
