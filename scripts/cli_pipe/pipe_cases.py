"""Byte oracles for the finite fixture, and an unbuffered Linux pipe reader."""
import asyncio
import fcntl
import json
import os
import select
import struct
import termios
import time

from cli_history.oracle import CheckError, require


FORMATS = ("table", "json", "yaml")
MODES = ("full", "pause", "close")


def wire(fmt, agent, rows):
    """Expected whole document, boundary after one item, and write failure.

    The fixture contains only string fields. Check the complete wire image,
    including IDs, escaping, sequence, final fence and terminal newline, rather
    than trusting one of the three CLI reads to define the expected output.
    """
    if fmt == "table":
        first = f"[User] {rows[0][1]}\n".encode()
        rest = b"".join(text.encode() + b"\n" for _, text in rows[1:])
        return first + rest, first, b"Error: Cannot write log output\n"

    items = [{"type": kind, "text": text, "messageId": f"bench-0-{seq}"}
             for seq, (kind, text) in enumerate(rows)]
    items[0].update(messageId="pipe-start", clientMessageId="pipe-start")
    if fmt == "json":
        doc = json.dumps({"agentId": agent, "items": items}, indent=2) + "\n"
        # Each item is a flat object. Include its separator, no next-item bytes.
        end = doc.index("\n    },\n") + len("\n    },\n")
        error = {"error": {"code": "OUTPUT_FAILED", "message": "Cannot write output"}}
        return doc.encode(), doc[:end].encode(), (json.dumps(error, indent=2) + "\n").encode()

    require(fmt == "yaml", "unknown_format")
    header = f'"agentId": "{agent}"\n"items":\n'
    blocks = ["  -\n" + "".join(f'    "{key}": {json.dumps(value)}\n'
                               for key, value in item.items()) for item in items]
    error = b'"error":\n  "code": "OUTPUT_FAILED"\n  "message": "Cannot write output"\n'
    return (header + "".join(blocks)).encode(), (header + blocks[0]).encode(), error


async def receive(reader, count):
    # FileIO is non-blocking and unbuffered. In particular there is no asyncio
    # StreamReader transport draining stdout during the pause or before close.
    data = bytearray()
    while len(data) < count:
        chunk = reader.read(min(65536, count - len(data)))
        if chunk is None:
            await asyncio.sleep(0.001)
        elif not chunk:
            break
        else:
            data.extend(chunk)
    return bytes(data)


def pending(reader):
    return struct.unpack("I", fcntl.ioctl(reader, termios.FIONREAD, bytes(4)))[0]


async def pause(child, reader, writer, stats, sample_live):
    # Linux can have all pipe page slots occupied with fewer than capacity
    # bytes queued. Test the kernel's POLLOUT readiness, not n == capacity.
    poll = select.poll()
    poll.register(writer, select.POLLOUT)
    while poll.poll(0):
        require(child.returncode is None, "exited_before_backpressure")
        await asyncio.sleep(0.005)
    # Allow small table writes to finish packing the last occupied page.
    await asyncio.sleep(0.02)
    start = time.monotonic()
    queued = pending(reader)
    stats.update(queued_bytes=queued, live=await sample_live())
    await asyncio.sleep(0.2)
    require(queued > 0 and pending(reader) == queued and not poll.poll(0)
            and child.returncode is None, "backpressure_not_sustained")
    stats["paused_ms"] = round((time.monotonic() - start) * 1000, 1)


def check_result(mode, wire_image, data, exit_code, stderr):
    whole, first, error = wire_image
    early = mode == "close"
    require(mode in MODES, "unknown_mode")
    require(b"panic" not in stderr.lower(), "cli_panic")
    require(exit_code == (1 if early else 0), "wrong_cli_exit")
    require(stderr == (error if early else b""), "wrong_stderr")
    expected = first if early else whole
    if data != expected:
        offset = next((i for i, pair in enumerate(zip(data, expected)) if pair[0] != pair[1]),
                      min(len(data), len(expected)))
        raise CheckError(f"stdout_mismatch byte={offset} expected={len(expected)} actual={len(data)}")


async def exercise(fixture, fmt, mode, image, stats, sample_live):
    whole, first, _ = image
    r, w = os.pipe()
    with os.fdopen(r, "rb", buffering=0) as reader, os.fdopen(w, "wb", buffering=0) as writer:
        os.set_blocking(r, False)
        capacity = fcntl.fcntl(r, fcntl.F_GETPIPE_SZ)
        stats["capacity_bytes"] = capacity
        require(len(whole) - len(first) > capacity, "history_too_small")
        async with fixture.child("logs", fixture.agent, "--format", fmt, stdout=writer) as child:
            if mode != "pause":
                writer.close()
            data = b""
            if mode != "full":
                data = await receive(reader, len(first))
                require(data == first and child.returncode is None, "wrong_first_item_or_exit")
                if mode == "pause":
                    await pause(child, reader, writer, stats, sample_live)
                    writer.close()  # No parent copy to mask EOF on resume.
            if mode == "close":
                reader.close()  # Only the first item was consumed. Never drain the rest.
            else:
                # One extra byte distinguishes EOF from a complete-looking prefix.
                data += await receive(reader, len(whole) - len(data) + 1)
                require(len(data) <= len(whole), "extra_stdout")
            async with asyncio.timeout(4):
                code = await child.wait()
                stderr = await child.stderr.read()
                require(len(stderr) <= 4096, "excessive_stderr")
            stats.update(exit=code, read_bytes=len(data), stderr_bytes=len(stderr),
                         panic=b"panic" in stderr.lower(), complete=data == whole)
            check_result(mode, image, data, code, stderr)
            if mode == "close":
                stats["result"] = "expected_write_failure"
                stats["diagnostic"] = "Cannot write log output" if fmt == "table" else "OUTPUT_FAILED"
            else:
                stats["result"] = "complete"
