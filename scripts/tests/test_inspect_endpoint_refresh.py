#!/usr/bin/env python3
"""Real CLI regression: endpoint refresh after hello, before inspect's RPC.
Run with --binary /absolute/path/to/rust-paseo. No model calls or production home.
"""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import struct
import subprocess
import tempfile
import time


def exact(stream, count):
    result = b""
    while len(result) < count:
        chunk = stream.recv(count - len(result))
        if not chunk:
            raise RuntimeError("test peer closed unexpectedly")
        result += chunk
    return result


def receive_frame(stream):
    first, second = exact(stream, 2)
    assert first & 15 == 1, "expected hello text"
    count = second & 127
    if count == 126:
        count = struct.unpack("!H", exact(stream, 2))[0]
    elif count == 127:
        count = struct.unpack("!Q", exact(stream, 8))[0]
    assert count < 65536, "unexpected oversized hello"
    mask = exact(stream, 4) if second & 128 else None
    payload = exact(stream, count)
    if mask:
        payload = bytes(value ^ mask[index % 4] for index, value in enumerate(payload))
    return json.loads(payload)


def send_frame(stream, value):
    payload = json.dumps(value).encode()
    header = bytes([129, len(payload)]) if len(payload) < 126 else bytes([129, 126]) + struct.pack("!H", len(payload))
    stream.sendall(header + payload)


def run(binary):
    with tempfile.TemporaryDirectory(prefix="paseo-inspect-refresh-") as directory:
        home = Path(directory)
        env = {"HOME": directory, "PATH": "/usr/bin:/bin"}
        base = [str(binary), "--home", directory]
        child = None

        def command(*args):
            return subprocess.run(base + list(args), env=env, cwd=home,
                                  capture_output=True, text=True, timeout=20)

        def publish(value):
            staged = home / "paseo.pid.test-next"
            staged.write_text(json.dumps(value))
            staged.chmod(0o600)
            staged.replace(home / "paseo.pid")

        identifier = "00000000-0000-4000-8000-000000000074"
        (home / "agents").mkdir()
        (home / "agents" / (identifier + ".json")).write_text(json.dumps({
            "id": identifier, "provider": "pi", "cwd": directory,
            "createdAt": "2026-12-08T00:00:00.000Z",
            "updatedAt": "2026-12-08T01:00:00.000Z", "lastStatus": "idle",
        }))
        try:
            started = command("daemon", "start", "--listen", "127.0.0.1:0", "--timeout", "10", "--json")
            assert started.returncode == 0, "isolated daemon startup failed"
            ready = json.loads((home / "paseo.pid").read_text())
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                listener.listen(1)
                listener.settimeout(10)
                old = dict(ready, listen="127.0.0.1:" + str(listener.getsockname()[1]))
                old.pop("unixSocket", None)
                publish(old)
                child = subprocess.Popen(base + ["inspect", identifier, "--json"],
                                         env=env, cwd=home, stdout=subprocess.PIPE,
                                         stderr=subprocess.PIPE, text=True)
                stream, _ = listener.accept()
                with stream:
                    stream.settimeout(10)
                    headers = b""
                    while not headers.endswith(b"\r\n\r\n"):
                        headers += exact(stream, 1)
                        assert len(headers) < 16384
                    fields = {}
                    for line in headers.decode().split("\r\n")[1:]:
                        if ":" in line:
                            key, value = line.split(":", 1)
                            fields[key.lower()] = value.strip()
                    # RFC 6455 interoperability handshake, not a security probe.
                    accept = base64.b64encode(hashlib.sha1(
                        (fields["sec-websocket-key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()
                    ).digest())
                    stream.sendall(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept + b"\r\n\r\n")
                    assert receive_frame(stream)["type"] == "hello"
                    os.kill(child.pid, signal.SIGSTOP)
                    deadline = time.monotonic() + 3
                    while True:
                        state = (Path("/proc") / str(child.pid) / "status").read_text()
                        if any(line.startswith("State:") and "T" in line for line in state.splitlines()):
                            break
                        assert time.monotonic() < deadline, "test CLI did not stop"
                        time.sleep(0.005)
                    send_frame(stream, {"type": "session", "message": {"type": "status", "payload": {
                        "status": "server_info", "serverId": ready["serverId"]
                    }}})
                    # Let the hello response reach the stopped process, then
                    # reset the old peer before it can write its first RPC.
                    time.sleep(0.05)
                    stream.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                publish(ready)
                os.kill(child.pid, signal.SIGCONT)
                stdout, stderr = child.communicate(timeout=12)
                error = json.loads(stderr).get("error", {}).get("code") if stderr else None
                print(json.dumps({"inspect_exit": child.returncode, "error_code": error}))
                assert child.returncode == 0, "inspect failed after endpoint refresh: " + str(error)
                assert json.loads(stdout)["Id"] == identifier
                followup = command("inspect", identifier, "--json")
                assert followup.returncode == 0, "inspect did not recover"
        finally:
            if child is not None and child.poll() is None:
                os.kill(child.pid, signal.SIGCONT)
                child.kill()
                child.wait(timeout=5)
            stopped = command("daemon", "stop", "--force", "--timeout", "3", "--json")
            assert stopped.returncode == 0, "isolated daemon cleanup failed"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    args = parser.parse_args()
    run(args.binary.resolve(strict=True))
