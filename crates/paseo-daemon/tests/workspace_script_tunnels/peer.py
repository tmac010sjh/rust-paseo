#!/usr/bin/python3 -I
"""Single-process local echo peer. Does not read configuration or credentials."""
import os
import socket
import sys
import time

# The second grant exercises fixed argv and a separate service environment.
assert sys.argv[1:] in ([], ['api'])
name = 'api' if sys.argv[1:] else 'web'
port = int(os.environ['PASEO_PORT'])
assert os.environ['HOST'] == '127.0.0.1'
assert os.environ[f'PASEO_SERVICE_{name.upper()}_PORT'] == str(port)
assert os.environ['PASEO_URL'] == f'http://localhost:{port}'
with open('starts', 'a', encoding='ascii') as out:
    out.write('start\n')
for _ in range(500):
    if not os.path.exists('wait-for-bind'):
        break
    time.sleep(0.02)
else:
    raise SystemExit(18)
with socket.socket() as server:
    server.bind(('127.0.0.1', port))
    server.listen(8)
    with open('ready' if name == 'web' else 'ready-api', 'w', encoding='ascii') as ready:
        ready.write(str(port))
    while True:
        stream, _ = server.accept()
        with stream:
            data = stream.recv(128)
            if data == b'exit':
                raise SystemExit(17)
            if data:
                prefix = b'echo-' if name == 'web' else b'api-'
                stream.sendall(prefix + data)
