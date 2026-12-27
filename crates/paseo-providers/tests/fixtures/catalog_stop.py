#!/usr/bin/python3 -I
"""Hold a partial native discovery reply until the actor shuts down."""
import json
import os
from pathlib import Path
import signal
import sys

signal.alarm(20)
signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM})
assert Path.home() == Path.cwd()
request = json.loads(sys.stdin.readline())
if sys.argv[1:] == ["app-server"]:
    assert request["method"] == "initialize" and request["id"] == 1
    name = "initialize 1"
else:
    assert "--no-session-persistence" in sys.argv
    assert request["type"] == "control_request" and request["request_id"] == "catalog-init"
    assert request["request"]["subtype"] == "initialize"
    name = "control_request catalog-init"
os.write(1, b'{"incomplete":')
Path("stage").write_text(str(os.getpid()), encoding="ascii")
Path("stage").rename("ready")
signal.sigwait({signal.SIGTERM})
# The writer must release stdin without submitting another command.
assert sys.stdin.read() == ""
Path("stopped").write_text(name + "\nTERM\n", encoding="ascii")
