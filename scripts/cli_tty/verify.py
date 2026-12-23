#!/usr/bin/env python3
"""RP-9C: verify one pinned CLI against an offline daemon via PTYs and pipes."""

import argparse
from contextlib import ExitStack, contextmanager
import errno
import fcntl
import json
import os
from pathlib import Path
import pty
import selectors
import signal
import subprocess
import sys
import tempfile
import termios
import time

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from artifact_pin.pin import PinError, pinned_cli
from benchlib.process import isolated_env
from cli_tty.contract import MISSING, check, seed, verify_output


CHANNELS = {"pty-narrow": 32, "pty-wide": 240, "pipe": None}
MODES = ((), ("--no-color",), ("--json",), ("--quiet",),
         ("--json", "--no-color"), ("--quiet", "--no-color"))


@contextmanager
def owned(argv, **options):
    child = subprocess.Popen(argv, start_new_session=True, **options)
    try:
        yield child
    finally:
        for stream in (child.stdout, child.stderr):
            if stream is not None:
                stream.close()
        try:
            if child.poll() is None:
                os.killpg(child.pid, signal.SIGTERM)
                child.wait(timeout=4)
        except (ProcessLookupError, subprocess.TimeoutExpired):
            pass
        finally:
            # The session leader may have exited while descendants still hold FDs.
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            child.wait(timeout=2)


def await_endpoint(home, daemon):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        check(daemon.poll() is None, "daemon exited before ready")
        try:
            record = json.loads((home / "paseo.pid").read_bytes())
        except (FileNotFoundError, json.JSONDecodeError):
            record = {}
        if record.get("listen"):
            host, _, port = record["listen"].partition(":")
            check(record["pid"] == daemon.pid and host == "127.0.0.1" and port.isdecimal()
                  and 0 < int(port) <= 65535 and int(port) != 6767, "wrong daemon owner or endpoint")
            return
        time.sleep(0.02)
    raise TimeoutError("daemon did not publish an endpoint")


def drain(child, master):
    """Drain both streams through EOF, including any bytes buffered after exit."""
    deadline = time.monotonic() + 5
    out, err = bytearray(), bytearray()
    with selectors.DefaultSelector() as selector:
        selector.register(master if master is not None else child.stdout, selectors.EVENT_READ, out)
        selector.register(child.stderr, selectors.EVENT_READ, err)
        while selector.get_map():
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError("CLI output timeout")
            for key, _ in selector.select(left):
                try:
                    chunk = os.read(key.fd, 65536)
                except OSError as exc:
                    if key.fd != master or exc.errno != errno.EIO:
                        raise
                    chunk = b""  # Linux PTY master after the last slave closes.
                if not chunk:
                    selector.unregister(key.fd)
                    continue
                key.data.extend(chunk)
                check(len(key.data) <= 256 * 1024, "excessive CLI output")
    code = child.wait(timeout=max(0, deadline - time.monotonic()))
    return code, bytes(out), bytes(err)


def controlling_tty():
    # This single-threaded runner starts a new session before this child hook.
    fcntl.ioctl(0, termios.TIOCSCTTY, 0)


def invoke(argv, options, columns):
    with ExitStack() as stack:
        master = slave = None
        if columns is not None:
            master, fd = pty.openpty()
            stack.callback(os.close, master)
            slave = stack.enter_context(os.fdopen(fd, "r+b", buffering=0))
            termios.tcsetwinsize(fd, (24, columns))
            check(slave.isatty() and termios.tcgetwinsize(fd) == (24, columns), "wrong PTY size")
            # Capture actual CLI newlines, not the line discipline's LF -> CRLF.
            attrs = termios.tcgetattr(fd)
            attrs[1] &= ~termios.OPOST
            termios.tcsetattr(fd, termios.TCSANOW, attrs)
        with owned(argv, **options, stdin=slave or subprocess.DEVNULL,
                   stdout=slave or subprocess.PIPE, stderr=subprocess.PIPE,
                   preexec_fn=controlling_tty if slave else None) as child:
            if slave:
                slave.close()  # Only the child should hold the slave while draining.
            return drain(child, master)


def run(binary, root, report):
    env = isolated_env(root)
    commands = root / "bin"
    commands.mkdir()  # No providers, package managers or other host tools on PATH.
    env.update(PATH=str(commands), TERM="xterm-256color", LANG="C.UTF-8", LC_ALL="C.UTF-8")
    work = root / "user/work"
    work.mkdir()
    home = root / "paseo"
    expected = seed(home, work)
    report.update(sha256=binary.sha256, records=len(expected), channels=CHANNELS,
                  modes=[" ".join(flags) or "default" for flags in MODES], case="daemon start")
    argv = [binary.path, "--home", home]
    options = dict(cwd=work, env=env)
    start = [*argv, "daemon", "start", "--foreground", "--listen", "127.0.0.1:0"]
    with owned(start, **options, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
               stderr=subprocess.DEVNULL) as daemon:
        await_endpoint(home, daemon)
        for name, width in CHANNELS.items():
            for flags in MODES:
                for command, args in (("ls", ["ls"]), ("inspect_missing", ["inspect", MISSING])):
                    report["case"] = f"{name}/{command}/{' '.join(flags) or 'default'}"
                    check(daemon.poll() is None, "daemon exited during verification")
                    result = invoke([*argv, *flags, *args], options, width)
                    verify_output(result, expected, flags, tty=width is not None, missing=command != "ls")
                    report[command] += 1
        report["case"] = "daemon shutdown"
        check(daemon.poll() is None, "unexpected daemon exit")
    check(daemon.returncode == 0, "unclean daemon shutdown")


def interrupt(signum, _frame):
    if signum == signal.SIGALRM:
        raise TimeoutError("overall deadline exceeded")
    raise KeyboardInterrupt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    report = dict(ok=False, case="pin CLI", ls=0, inspect_missing=0)
    for sig in (signal.SIGTERM, signal.SIGHUP, signal.SIGALRM):
        signal.signal(sig, interrupt)
    signal.alarm(60)
    try:
        with tempfile.TemporaryDirectory(prefix="cli-tty-", dir="/tmp") as tmp:
            root = Path(tmp)
            with pinned_cli(args.binary, parent=root) as binary:
                run(binary, root, report)
        report.pop("case")
        report["ok"] = True
    except (AssertionError, PinError, TimeoutError, json.JSONDecodeError) as exc:
        report["error"] = str(exc)
    except (OSError, subprocess.SubprocessError, UnicodeError, KeyboardInterrupt) as exc:
        report["error"] = type(exc).__name__
    finally:
        signal.alarm(0)
    print(json.dumps(report), file=sys.stdout if report["ok"] else sys.stderr)
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
