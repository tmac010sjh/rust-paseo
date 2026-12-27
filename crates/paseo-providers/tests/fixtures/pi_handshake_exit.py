#!/usr/bin/python3
"""One real handshake, an unrelated response, then EOF before admission."""
import json
import os
from pathlib import Path
import signal
import sys

assert os.environ["PI_OFFLINE"] == "1" and Path.home() == Path.cwd()
assert Path(sys.argv[sys.argv.index("--extension") + 1]).is_file()
request = json.loads(sys.stdin.readline())
assert request == {"type": "get_state", "id": "open-state"}
Path("received").write_text("get_state open-state\n", encoding="ascii")
print('{"type":"response","id":"other","success":true}', flush=True)
if os.environ["EXIT_CASE"] == "exit":
    os._exit(31)

# Deliberately retain stdin. This process remains live until the owner
# requests cleanup after observing EOF on stdout.
signal.signal(signal.SIGTERM, lambda *_: os._exit(23))
signal.alarm(15)
os.close(1)
while True:
    signal.pause()
