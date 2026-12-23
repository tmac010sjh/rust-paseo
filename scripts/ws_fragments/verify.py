"""Exercise benchlib's real WS client against a temporary, offline TCP peer."""

import asyncio
import os
from pathlib import Path
import socket
import struct
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.process import isolated_env
from benchlib.websocket import WebSocketError
from peer import CLOSE, CONT, PING, PONG, TEXT, check, frame, loopback_pair


BURST = 64


def message(seq):
    return f"消息序号={seq}：你好，分片！"


async def expect_text(client, seq, expected):
    actual = await client.receive_text()
    check(actual == expected, f"missing, repeated, reordered or corrupt message at {seq}")


async def expect_close(client, peer, code=1000):
    # Read once past the expected sequence: even an extra copy of the last
    # message must fail, rather than being discarded by local cleanup.
    payload = struct.pack("!H", code) + "结束".encode()
    peer.writer.write(frame(CLOSE, payload))
    await peer.writer.drain()
    try:
        await client.receive_text()
    except WebSocketError as error:
        check(str(error) == "peer_closed" and client.closed, "incorrect close state")
    else:
        raise AssertionError("unexpected text before Close")
    await peer.expect_control(CLOSE, payload)


async def fragments(client, peer):
    for seq in range(8):
        text = message(seq)
        raw = text.encode()
        ping = bytes((seq, 0, 255))
        # Split 消 across three frames. Withhold FIN until the masked Pong
        # arrives, so a client that buffers control frames cannot pass.
        peer.writer.write(frame(TEXT, raw[:1], final=False) + frame(PING, ping)
                          + frame(CONT, raw[1:2], final=False) + frame(PONG, b"unsolicited"))
        await peer.writer.drain()
        async with asyncio.TaskGroup() as tasks:
            receiving = tasks.create_task(expect_text(client, seq, text))
            await peer.expect_control(PONG, ping)
            check(not receiving.done(), "text delivered before FIN")
            peer.writer.write(frame(CONT, raw[2:]))
            await peer.writer.drain()
    await expect_close(client, peer)


def burst_message(seq):
    # Exercise both 16-bit and 64-bit continuation lengths.
    return message(seq) + "x" * (32768 if seq % 2 else 65536)


async def slow_reader(client, peer):
    peer.writer.get_extra_info("socket").setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 32768)
    client.writer.get_extra_info("socket").setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 131072)
    outbound = peer.writer.transport
    outbound.set_write_buffer_limits(high=32768, low=0)
    peer.writer.write(frame(TEXT, message(0).encode()))
    await peer.writer.drain()
    await expect_text(client, 0, message(0))

    async def send_burst():
        for seq in range(1, BURST + 1):
            raw = burst_message(seq).encode()
            peer.writer.write(frame(TEXT, raw[:2], final=False) + frame(CONT, raw[2:]))
            await peer.writer.drain()

    async with asyncio.TaskGroup() as tasks:
        sending = tasks.create_task(send_burst())
        # Stop consuming until StreamReader itself pauses TCP reads. The sender
        # has no artificial gate: it can only be waiting on a real drain().
        while client.writer.transport.is_reading() or not outbound.get_write_buffer_size():
            check(not sending.done(), "burst finished without backpressure")
            await asyncio.sleep(0.002)
        await asyncio.sleep(0.05)
        pending = outbound.get_write_buffer_size()
        check(not sending.done() and pending > 0, "no sustained write pressure")
        for seq in range(1, BURST + 1):
            await expect_text(client, seq, burst_message(seq))
    check(client.writer.transport.is_reading(), "reader did not resume")
    await expect_close(client, peer)
    return f"{BURST + 1} messages, {pending} bytes pending during pause"


async def unfinished_message(client, peer):
    for seq in range(3):
        peer.writer.write(frame(TEXT, message(seq).encode()))
        await peer.writer.drain()
        await expect_text(client, seq, message(seq))
    raw = message(3).encode()
    peer.writer.write(frame(TEXT, raw[:1], final=False))
    return raw[1:]


async def close_between_frames(client, peer):
    await unfinished_message(client, peer)
    await expect_close(client, peer, 1001)


async def eof_in_frame(client, peer):
    rest = await unfinished_message(client, peer)
    peer.writer.write(frame(CONT, rest)[:-2])
    await peer.writer.drain()
    peer.writer.write_eof()  # Real TCP FIN, no WebSocket Close.
    try:
        await client.receive_text()
    except asyncio.IncompleteReadError as error:
        check(error.expected == len(rest) and error.partial == rest[:-2], "wrong truncation")
    else:
        raise AssertionError("truncated text was delivered")
    await client.close()
    await peer.expect_control(CLOSE, b"")


async def main():
    for case in (fragments, slow_reader, close_between_frames, eof_in_frame):
        before = asyncio.all_tasks()
        async with asyncio.timeout(10), loopback_pair() as (client, peer):
            detail = await case(client, peer)
        check(not (asyncio.all_tasks() - before), f"{case.__name__}: leaked task")
        print(f"PASS {case.__name__}" + (f" ({detail})" if detail else ""))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="ws-fragments-") as root:
        env = isolated_env(Path(root))
        os.environ.clear()
        os.environ.update(env)
        asyncio.run(main())
