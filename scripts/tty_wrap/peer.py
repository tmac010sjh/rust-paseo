"""One raw foreground PTY. Newline delimits a write; an empty write probes size."""
import json
import os
import signal
import sys
import termios
import tty
from pathlib import Path

signal.alarm(45)
if not (os.isatty(0) and os.isatty(1) and os.tcgetpgrp(0) == os.getpgrp()):
    raise SystemExit('not a foreground PTY')
tty.setraw(0, termios.TCSANOW)
witness = Path(sys.argv[1])


def acknowledge(step):
    # Never put the size or a synchronization marker on the measured screen.
    cols, rows = os.get_terminal_size(1)
    temporary = witness.with_suffix('.tmp')
    temporary.write_text(json.dumps(dict(pid=os.getpid(), step=step, cols=cols, rows=rows)))
    temporary.replace(witness)


acknowledge(0)
for index, line in enumerate(sys.stdin.buffer, 1):
    if not line.endswith(b'\n') or len(line) > 128:
        raise SystemExit('bad input')
    data = line[:-1]
    if not data.decode('utf-8').isprintable():
        raise SystemExit('non-printable input')
    if data and os.write(1, data) != len(data):
        raise SystemExit('short write')
    acknowledge(index)
