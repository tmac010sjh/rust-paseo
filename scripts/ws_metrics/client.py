"""One owned WS peer. Commands and acknowledgements use anonymous pipes only."""

import asyncio
import json
from pathlib import Path
import struct
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.real import PaseoSession
from benchlib.websocket import LocalWebSocket
from metrics_contract.contract import require


async def serve(commands):
    endpoint, name, token = json.loads(await commands.readline())
    ws = await LocalWebSocket.connect(endpoint)
    session = None
    try:
        await ws.send_text(json.dumps({
            "type": "hello", "clientId": "ws-metrics-" + name, "clientType": "cli",
            "protocolVersion": 1, "auth": {"kind": "localCredential", "token": token},
        }))
        reply = json.loads(await ws.receive_text())
        message = reply["message"]
        require(reply["type"] == "session" and message["type"] == "status"
                and message["payload"]["status"] == "server_info", "hello_failed")
        session = PaseoSession(ws)
        print("hello", flush=True)
        while True:
            command = await commands.readline()
            require(not session.failed and not ws.closed and not ws.writer.is_closing(), "lost_peer")
            if command == b"close\n":
                await ws._send(8, struct.pack("!H", 1000))
                ws.closed = True  # session.close() should not send a second Close.
                break
            # PaseoSession checks requestId, response type and RPC errors.
            if command == b"projects\n":
                payload = await session.request({"type": "project.list.request"})
                require(payload.get("projects") == [], "project_list")
            elif command == b"clients\n":
                payload = await session.request({"type": "daemon.clients.list.request",
                                                 "observe": False, "includeInternal": True})
                # Grace-period entries for disconnected clients may still exist.
                # Neither the response length nor a server gauge drives our ledger.
                current = [row for row in payload["sessions"] if row.get("isCurrentSession") is True]
                require(len(current) == 1 and current[0]["socketCount"] == 1, "current_client")
            else:
                raise ValueError("unexpected_command")
            sys.stdout.buffer.write(command)
            sys.stdout.buffer.flush()
    finally:
        await (session or ws).close()
    print("close", flush=True)


async def main():
    commands = asyncio.StreamReader(limit=1024)
    transport, _ = await asyncio.get_running_loop().connect_read_pipe(
        lambda: asyncio.StreamReaderProtocol(commands), sys.stdin.buffer)
    try:
        async with asyncio.timeout(45):
            await serve(commands)
    finally:
        transport.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except TimeoutError:
        print("timeout", flush=True)
        sys.exit(1)
    except Exception:
        sys.exit(1)  # Never expose the credential, server payload or command pipe.
