#!/usr/bin/env python3
"""Local verification peer. Each ACK follows a flush, including writes on the old fd."""
from contextlib import ExitStack, redirect_stdout
import io
import json
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from chaos_resume.run import emit


def write_rounds(stream, count):
    # Real chaos_resume formatting. Valid whitespace padding stresses byte throughput
    # without inflating the number of records or relying on a sparse file.
    for n in range(1, count + 1):
        with io.StringIO() as lines, redirect_stdout(lines):
            emit("started", number=n)
            emit("committed", number=n, elapsed_ms=n, failed=[])
            pair = lines.getvalue().encode()
        stream.write(pair.rjust(1024))


def main():
    os.umask(0o077)
    home = Path.cwd()
    if (home.parent.parent != Path("/tmp") or not home.parent.name.startswith("rp7u-")
            or home != Path.home() or ".paseo" in home.parts):
        return 2
    path = home / "events.jsonl"
    old = None
    with ExitStack() as handles:
        active = handles.enter_context(path.open("xb"))
        for request in sys.stdin:
            op, *args = json.loads(request)
            if op == "rotate":
                path.rename(home / "events.jsonl.1")
                old = active
                active = handles.enter_context(path.open("xb"))
            elif op == "replace":
                path.unlink()
                active = handles.enter_context(path.open("xb"))
            elif op == "truncate":
                active.seek(0)
                active.truncate()
            elif op == "raw":
                active.write(bytes.fromhex(args[0]))
            elif op == "old":
                old.write(bytes.fromhex(args[0]))
                old.flush()
            elif op == "emit":
                with io.StringIO() as buf, redirect_stdout(buf):
                    for event in args:
                        emit(**event)
                    active.write(buf.getvalue().encode())
            elif op == "oversize":
                block = b"x" * 65536
                for _ in range(args[0] * 16):
                    active.write(block)
            elif op == "rounds":
                write_rounds(active, args[0])
            else:
                return 2
            active.flush()
            print("ok", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
