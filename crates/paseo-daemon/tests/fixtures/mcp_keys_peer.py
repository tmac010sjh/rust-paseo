"""Offline PTY: report actual input bytes or stop consuming them for backpressure."""
import os
import signal
import sys
import tty

tty.setraw(0)
# Enable application cursor keys and the Kitty keyboard protocol.
os.write(1, b"\x1b[?1h\x1b[>1uREADY\r\n")
if sys.argv[1] == "bytes":
    data = bytearray()
    while len(data) < 128:
        chunk = os.read(0, 128)
        if not chunk:
            break
        data.extend(chunk)
        if b"\x04" in data:
            break
    os.write(1, data.hex().encode("ascii") + b"\r\n")
else:
    os.read(0, 1)
    os.write(1, b"BLOCKED\r\n")

while True:
    signal.pause()
