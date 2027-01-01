"""Own the registered supervisor of the SDK fixture's intentionally killed daemon."""
import ctypes
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import time


def reap_guardian(receipt):
    match = re.fullmatch(rb'([1-9][0-9]{0,9}) ([0-9]{1,20})', receipt)
    if not match:
        return False
    pid = int(match[1])
    if not 1 < pid < 2**31:
        return False
    # Match the exact start time recorded before SIGKILL. Never signal by PID.
    stat = Path(f'/proc/{pid}/stat').read_bytes().rsplit(b') ', 1)[1].split()
    if int(stat[1]) != os.getpid() or int(stat[2]) != pid or stat[19] != match[2]:
        return False
    until = time.monotonic() + 3
    while time.monotonic() < until:
        child, status = os.waitpid(pid, os.WNOHANG)
        if child == pid:
            # The supervisor reports normal EOF or its own peer's SIGTERM.
            return os.WIFEXITED(status) and os.WEXITSTATUS(status) in (0, 128 + signal.SIGTERM)
        time.sleep(0.01)
    return False


def main():
    if ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) != 0:
        return 1
    with tempfile.TemporaryFile() as receipt:
        fd = receipt.fileno()
        outcome = subprocess.run(['node', *sys.argv[1:]], pass_fds=(fd,),
                                 env=dict(os.environ, LIFECYCLE_GUARDIAN_FD=str(fd)))
        if outcome.returncode:
            return outcome.returncode if outcome.returncode > 0 else 128 - outcome.returncode
        receipt.seek(0)
        return 0 if reap_guardian(receipt.read(64)) else 1


if __name__ == '__main__':
    sys.exit(main())
