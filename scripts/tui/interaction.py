"""Drive the compiled example through a real controlling PTY, not piped keys."""

import fcntl
import os
import pty
import select
import signal
import struct
import subprocess
import termios
import time
import unicodedata
from contextlib import contextmanager

ENTER = b"\x1b[?1049h\x1b[?25l"
LEAVE = b"\x1b[?25h\x1b[?1049l"
START = b"\x1b[H\x1b[2J"
END = b"\x1b[H"


def controlling_tty():
    os.setsid()
    fcntl.ioctl(0, termios.TIOCSCTTY, 0)


class Display:
    def __init__(self, master):
        self.master = master
        self.pending = b""
        self.resize(80, 6)

    def resize(self, cols, rows):
        self.cols, self.rows = cols, rows
        fcntl.ioctl(self.master, termios.TIOCSWINSZ, struct.pack("HHHH", rows, cols, 0, 0))

    def until(self, marker, deadline):
        while marker not in self.pending:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([self.master], [], [], remaining)[0]:
                raise AssertionError(f"PTY timed out waiting for {marker!r}")
            self.pending += os.read(self.master, 16384)
            assert len(self.pending) < 65536, "unexpected PTY output flood"
        data, self.pending = self.pending.split(marker, 1)
        assert b"CANARY" not in data
        return data

    def screen(self, *wanted, keys=b""):
        if keys:
            assert os.write(self.master, keys) == len(keys)
        deadline = time.monotonic() + 5
        # A single write can arrive in several reads. Inspect complete repaints,
        # never the accumulated scrollback or a stale string from an earlier key.
        while True:
            assert self.until(START, deadline) == b""
            body = self.until(END, deadline).decode()
            if all(needle in body for needle in wanted):
                break
        if self.rows > 2:
            body, footer = body.split(f"\x1b[{self.rows};1H")
            lines = [*body.split("\r\n"), footer]
        else:
            lines = body.split("\r\n")
        assert len(lines) <= self.rows
        for line in lines:
            assert all(c.isprintable() for c in line), "untrusted control byte on PTY"
            assert sum(2 if unicodedata.east_asian_width(c) in "WF" else 1 for c in line) <= self.cols
        return lines


@contextmanager
def viewer(tui, path, env, finish, code):
    master, slave = pty.openpty()
    proc = None
    try:
        display = Display(master)
        before = termios.tcgetattr(slave)
        proc = subprocess.Popen([tui, "--replay", path], env=env, stdin=slave, stdout=slave,
                                stderr=slave, preexec_fn=controlling_tty)
        assert display.until(ENTER, time.monotonic() + 5) == b""
        display.screen("4/4 doctor ok", "home ok", "q quit")
        during = termios.tcgetattr(slave)
        assert before != during and not during[3] & (termios.ICANON | termios.ECHO)
        yield display
        if isinstance(finish, bytes):
            os.write(master, finish)
        else:
            proc.send_signal(finish)
        display.until(LEAVE, time.monotonic() + 5)
        assert proc.wait(timeout=5) == code
        assert termios.tcgetattr(slave) == before, "terminal modes were not restored exactly"
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        os.close(slave)
        os.close(master)


def redirected(tui, replay, env):
    # A terminal on just one side must not cause raw mode, escape output or a
    # wait for keyboard input. Check both halves of a shell pipeline.
    master, slave = pty.openpty()
    try:
        before = termios.tcgetattr(slave)
        p = subprocess.run([tui, "--replay", replay], stdin=slave, capture_output=True,
                           env=env, check=True, timeout=5)
        assert p.stdout.startswith(b"Paseo frames=4") and b"\x1b" not in p.stdout and not p.stderr
        p = subprocess.run([tui], input=b"[]", stdout=slave, stderr=subprocess.PIPE,
                           env=env, check=True, timeout=5)
        output = Display(master).until(b"(empty)", time.monotonic() + 5)
        assert output.startswith(b"Paseo frames=1") and b"\x1b" not in output and not p.stderr
        assert termios.tcgetattr(slave) == before
    finally:
        os.close(slave)
        os.close(master)


def exercise(tui, replay, env):
    original = replay.read_bytes()
    redirected(tui, replay, env)
    with viewer(tui, replay, env, b"q", 0) as d:
        d.screen("3/4 doctor error", "home error", keys=b"p")
        d.screen("4/4 doctor ok", keys=b"n")
        d.screen("3/4 doctor error", keys=b"\x1b[D")
        d.screen("2/4 status", "connectedDaemon not_probed", keys=b"p")
        d.screen("1/4 sessions 7/7", "上海发布", "Build", keys=b"p")
        assert "上海发布" not in "".join(d.screen("row=2/7", "Migration", keys=b"j"))
        d.screen("row=3/7", "Review", keys=b"\x1b[B")
        d.screen("row=2/7", keys=b"k")
        d.screen("row=4/7", "归档", keys=b"G")
        d.screen("row=1/7", keys=b"g")

        # Exercise a Chinese code point split across two separate keyboard reads.
        d.screen("Enter apply", keys=b"/")
        query = "发布".encode()
        d.screen("sessions 7/7", "Enter apply", keys=query[:1])
        matches = d.screen("sessions 2/7", "/发布", keys=query[1:])
        assert "上海发布" in matches[1] and "北京发布" in matches[2]
        d.screen("sessions 2/7", "/发 ", keys=b"\x7f")
        d.screen("sessions 0/7", "(empty)", keys=b"x")
        d.screen("sessions 7/7", "Enter apply", keys=b"\x15")
        d.screen("sessions 1/7", "Build", "filter=build", keys=b"build\r")
        d.screen("sessions 1/7", "filter=build", keys=b"/idle\x1b")
        d.screen("sessions 7/7", "q quit", keys=b"/\r")

        # No keypress to force redraw. The last column cannot fit a third CJK cell.
        d.resize(21, 5)
        narrow = d.screen("1/4 sessions 7/7")
        assert narrow[1] == "running a000001 上海"
        d.resize(1, 1)
        assert d.screen("r") == ["r"]
        d.resize(100, 12)
        d.screen("上海发布", "归档 [hidden]", "filter=")
        d.screen("/" + "a" * 64 + "  Enter apply", keys=b"/" + b"a" * 80)
        d.screen("sessions 7/7", "filter=", keys=b"\x1b")
        d.screen("2/4 status", keys=b"\x1b[C")
        d.screen("3/4 doctor error", "relay skipped", keys=b"n")
        d.screen("4/4 doctor ok", "daemon skipped", keys=b"n")

    for finish, code in [(b"\x03", 130), (signal.SIGINT, 130), (signal.SIGTERM, 143)]:
        with viewer(tui, replay, env, finish, code) as d:
            d.screen("Enter apply", keys=b"/")
    assert replay.read_bytes() == original
