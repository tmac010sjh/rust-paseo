#!/usr/bin/env python3
"""Offline PTY regression for the filtered viewport of the real paseo_tui."""

import json
import signal
import sys
import tempfile
import unicodedata
from contextlib import chdir
from pathlib import Path

HERE = Path(__file__).resolve().parent
# The shared verifier imports interaction and offline as sibling scripts.
sys.path.insert(0, str(HERE.parent / "tui"))
from interaction import viewer
from offline import SAMPLE
from verify import programs


QUERY = "发布e\u0301"  # decomposed, deliberately distinct from both e and é
NAMES = (
    "巡检", QUERY + "上海", "发布e", QUERY + "北京", "发布é", QUERY + "天津",
    QUERY + "重庆", "联调", QUERY + "广州", QUERY + "深圳", "发布e",
    QUERY + "杭州", QUERY + "南京", QUERY + "成都", QUERY + "武汉",
)
# One-based session IDs, not positions in the filtered list.
PREFIX = (2, 3, 4, 6, 7, 9, 10, 11, 12, 13, 14, 15)
MATCHES = (2, 4, 6, 7, 9, 10, 12, 13, 14, 15)


def replay_bytes():
    sessions = [{"id": f"s{i:06}-session", "status": "running", "name": name, "provider": "pi"}
                for i, name in enumerate(NAMES, 1)]
    # Keep the status and both doctor frames, including viewer()'s startup screen.
    return json.dumps(sessions, ensure_ascii=False).encode() + b"\n" + SAMPLE.read_bytes().partition(b"\n")[2]


def current(d, expected, keys=b""):
    # Multi-byte writes may cause intermediate repaints. Display.screen consumes
    # one complete clear-to-home repaint at a time, never accumulated scrollback.
    markers = (expected[0], expected[-1]) if len(keys) > 1 else ()
    actual = d.screen(*markers, keys=keys)
    assert actual == expected, (d.cols, d.rows, keys, actual, expected)
    return actual


def page(d, keys=b"", *, top=1, matches=MATCHES, query=QUERY, editing=False):
    header = (f"1/4 sessions {len(matches)}/{len(NAMES)}  row={top}/{len(matches)} "
              "bad=0 dropped=0  Paseo (read-only)")
    footer = (f"/{query}  Enter apply  Esc cancel" if editing else
              f"q quit  / find  j/k scroll  p/n frame  filter={query}")
    visible = matches[top - 1:top - 1 + d.rows - 2]
    rows = [f"running s{i:06} {NAMES[i - 1]} pi" for i in visible]
    return current(d, [header, *rows, footer], keys)


def filter_and_scroll(d):
    page(d, b"ppp", matches=range(1, len(NAMES) + 1), query="")
    partial = page(d, b"/" + QUERY[:-1].encode(), matches=PREFIX, query=QUERY[:-1], editing=True)
    mark = QUERY[-1].encode()
    current(d, partial, mark[:1])  # wait for a paint between UTF-8 bytes
    page(d, mark[1:], editing=True)
    current(d, partial, b"\x7f")
    page(d, mark, editing=True)
    page(d, b"\r")
    page(d, b"jjjj", top=5)  # cross one full four-row page
    page(d, b"\x1b[A", top=4)
    return page(d, b"j", top=5)  # s000009, not the fifth unfiltered session


def cells(line):
    return sum(0 if unicodedata.combining(c) else 2 if unicodedata.east_asian_width(c) in "WF" else 1
               for c in line)


def shrink(d, selected):
    header, *rows, footer = selected
    # The ASCII status, ID and spaces occupy 16 cells. At 19 columns there is
    # only one spare cell for 布. The renderer budgets two for U+0301; it paints zero.
    for cols, height, title, used in [(19, 4, "发", 18), (20, 4, "发布", 20), (23, 3, QUERY, 21)]:
        d.resize(cols, height)
        body = [row[:16] + title for row in rows[:height - 2]]
        screen = current(d, [header[:cols], *body, footer[:cols]])
        assert all(cells(line) == used <= cols for line in screen[1:-1])
    d.resize(15, 2)
    current(d, [header[:15], "running s000009"])
    d.resize(15, 1)
    current(d, ["running s000009"])
    d.resize(1, 1)
    current(d, ["r"])


def restore(d, selected):
    d.resize(80, 6)
    current(d, selected)  # no key to force a repaint or reselect the item

    # A new selection made with no header/footer must survive as well. Simply
    # painting a cached copy of the previous wide viewport would now be wrong.
    d.resize(15, 1)
    current(d, ["running s000009"])
    current(d, ["running s000010"], b"j")
    d.resize(80, 6)
    page(d, top=6)

    d.resize(80, 3)
    page(d, top=6)
    page(d, b"G", top=10)
    d.resize(80, 6)
    page(d, top=7)  # clamp to the last full page; s000015 must still be visible
    page(d, b"k", top=6)
    page(d, b"g")
    current(d, ["2/4 status  row=1/2 bad=0 dropped=0  Paseo (read-only)",
                "localDaemon stopped", "connectedDaemon not_probed", selected[-1]], b"n")
    page(d, b"p")


def main():
    if not __debug__:
        raise SystemExit("assertions required; do not run with -O")
    _, tui = programs()
    with tempfile.TemporaryDirectory(dir=HERE) as tmp, chdir(tmp):
        home = Path(tmp) / "user"
        home.mkdir(mode=0o700)
        env = {"HOME": str(home), "PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "TERM": "xterm-256color"}
        replay = Path(tmp) / "sessions.jsonl"
        original = replay_bytes()
        replay.write_bytes(original)
        # viewer checks raw mode, exit code, cursor/alternate screen and exact termios.
        for finish, code in [(b"q", 0), (b"\x03", 130), (signal.SIGINT, 130), (signal.SIGTERM, 143)]:
            with viewer(tui, replay, env, finish, code) as d:
                selected = filter_and_scroll(d)
                shrink(d, selected)
                if finish == b"q":
                    restore(d, selected)
            assert replay.read_bytes() == original and not any(home.iterdir())
            print(f"PASS filtered PTY resize, exit={finish!r} ({code}), terminal restored")


if __name__ == "__main__":
    main()
