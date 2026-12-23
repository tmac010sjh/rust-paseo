"""Foreground PTY witness. No shell, terminal-driver echo or simulated sizes."""
import os
import re
import signal
import subprocess
import sys
import termios
import tty
from pathlib import Path


def resized(_signum, _frame):
    size = os.get_terminal_size(0)
    os.write(1, f"WINCH {size.lines} {size.columns}\n".encode())


signal.alarm(45)
if not os.isatty(1) or os.tcgetpgrp(0) != os.getpgrp():
    raise SystemExit("not a foreground PTY")
tty.setraw(0, termios.TCSANOW)
signal.signal(signal.SIGWINCH, resized)
ready = Path(sys.argv[1])
ready.with_suffix(".tmp").write_text(str(os.getpid()))
ready.with_suffix(".tmp").replace(ready)

for line in sys.stdin.buffer:
    if not re.fullmatch(rb"[AB]-[0-9]+\n", line):
        raise SystemExit("invalid marker")
    size = subprocess.check_output(["/usr/bin/stty", "size"], timeout=2)
    os.write(1, b"STTY " + size + b"ECHO " + line)
