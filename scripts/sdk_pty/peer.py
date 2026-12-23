"""A foreground PTY witness. Input commands are not output markers."""
import os
from pathlib import Path
import re
import signal
import sys
import termios
import tty

signal.alarm(50)
cwd = Path.cwd()
if (cwd != Path(sys.argv[1]) or cwd.name not in ('L', 'R') or
        not os.isatty(1) or os.tcgetpgrp(0) != os.getpgrp()):
    raise SystemExit(2)
tty.setraw(0, termios.TCSANOW)
Path('pid.tmp').write_text(str(os.getpid()))
Path('pid.tmp').replace('pid')
source = sys.stdin.buffer
terminal = source.readline().removesuffix(b'\n')
if not re.fullmatch(rb'[\w-]{1,60}', terminal):
    raise SystemExit(3)

# Source (cwd + ID) is fixed before the first output. The sequence comes
# from input so a misrouted binary input is detectable independently too.
prefix = b'@' + cwd.name.encode() + b':' + terminal + b':'
with open('emitted', 'xb', buffering=0) as journal:
    for command in source:
        if command == b'exit\n':
            journal.write(command)
            raise SystemExit(0)
        if not re.fullmatch(rb'\d{3}\n', command):
            raise SystemExit(4)
        line = prefix + command[:-1] + b'!\r\n'
        if os.write(1, line) != len(line):
            raise SystemExit(5)
        journal.write(command)
raise SystemExit(6)
