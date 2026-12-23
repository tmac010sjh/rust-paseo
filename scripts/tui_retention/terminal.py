"""Real controlling PTY; consume one complete repaint per key byte."""

import os
import pty
import signal
import subprocess
import termios
import time

from interaction import Display, ENTER, LEAVE, controlling_tty
from replay import LONG_QUERY, QUERY, compare


def navigate(display, window, check_limit):
    last = len(window.frames) - 1
    height = display.rows - 2
    screens = 0

    def page(key, index, query="", top=0, editing=False):
        nonlocal screens
        title, rows = window.view(index, query)
        if top == "end":
            top = max(0, len(rows) - height)
        header = f"{title}  row={top + 1}/{len(rows)} {window.totals}  Paseo (read-only)"
        footer = (f"/{query}  Enter apply  Esc cancel" if editing else
                  f"q quit  / find  j/k scroll  p/n frame  filter={query}")
        expected = [header, *rows[top:top + height], footer]
        screens += 1
        try:
            # No marker search: a wrong first repaint must fail, not be skipped.
            compare(expected, display.screen(keys=key))
        except (AssertionError, ValueError, OSError) as exc:
            raise AssertionError(f"PTY screen={screens} key={key!r} {title} top={top + 1} "
                                 f"filter={query!r}: {exc or type(exc).__name__}") from exc

    def edit(index, text):
        page(b"/", index, editing=True)
        partial = ""
        for char in text:
            encoded = char.encode()
            for byte in encoded[:-1]:
                page(bytes([byte]), index, partial, editing=True)
            partial += char
            page(encoded[-1:], index, partial, editing=True)

    # Walk backward without a filter. A second p at the oldest frame cannot
    # wrap or expose an evicted snapshot. Check both scroll clamps as well.
    page(b"", last)
    page(b"n", last)
    page(b"G", last, top="end")
    for index in reversed(range(last)):
        page(b"p", index)
    page(b"p", 0)
    page(b"k", 0)
    page(b"j", 0, top=1)
    page(b"G", 0, top="end")
    page(b"j", 0, top="end")
    page(b"g", 0)

    # Commit at the oldest retained frame, then visit every newer frame with
    # that same filter. Each frame switch must reset even a nonzero offset.
    edit(0, QUERY)
    page(b"\r", 0, QUERY)
    page(b"G", 0, QUERY, "end")
    for index in range(1, last + 1):
        page(b"n", index, QUERY)
        page(b"G", index, QUERY, "end")  # includes short, empty and truncated views
        page(b"j", index, QUERY, "end")
    page(b"n", last, QUERY)
    for top in range(1, 5):
        page(b"j", last, QUERY, top)
    page(b"k", last, QUERY, 3)
    page(b"g", last, QUERY)
    page(b"k", last, QUERY)
    page(b"G", last, QUERY, "end")
    page(b"p", last - 1, QUERY)  # no matches; hidden ID suffix doesn't count
    page(b"n", last, QUERY)
    edit(last, "absent")
    page(b"\x1b", last, QUERY)
    if check_limit:
        edit(last, LONG_QUERY)
        page(b"x", last, LONG_QUERY, editing=True)  # ignore scalar 65
        page(b"\r", last, LONG_QUERY)
    edit(last, "")
    page(b"\r", last)
    page(b"G", last, top="end")
    return screens


def check_pty(tui, env, path, window, count):
    # The stock viewer() asserts a four-frame startup. Reuse its PTY primitives
    # but let the generated window determine the very first expected screen.
    finish, code = {32: (b"\x03", 130), 33: (signal.SIGTERM, 143)}.get(count, (b"q", 0))
    master, slave = pty.openpty()
    proc = None
    try:
        display = Display(master)
        display.resize(200, 6)  # room for the entire 64-scalar filter and four rows
        before = termios.tcgetattr(slave)
        proc = subprocess.Popen([tui, "--replay", path], env=env, stdin=slave, stdout=slave,
                                stderr=slave, preexec_fn=controlling_tty)
        assert not display.until(ENTER, time.monotonic() + 5), "output before PTY enter"
        during = termios.tcgetattr(slave)
        assert before != during and not during[3] & (termios.ICANON | termios.ECHO), "not raw"
        screens = navigate(display, window, count == 33)
        if isinstance(finish, bytes):
            assert os.write(master, finish) == len(finish), "short PTY quit write"
        else:
            proc.send_signal(finish)
        assert not display.until(LEAVE, time.monotonic() + 5), "unexpected output before PTY leave"
        actual = proc.wait(timeout=5)
        assert actual == code, f"PTY {finish!r}: expected exit {code}, got {actual}"
        assert termios.tcgetattr(slave) == before, "termios not restored exactly"
        return screens, code
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        os.close(slave)
        os.close(master)
