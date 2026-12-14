#!/usr/bin/python3 -I
"""Local echo peer. Does not read configuration or credentials."""
import json
import os
import select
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
if os.path.exists('with-child'):
    # Fork before binding so only the service leader owns the listener.
    child = os.fork()
    if child == 0:
        time.sleep(30)
        os._exit(0)
    with open('processes.json', 'w', encoding='ascii') as out:
        json.dump([os.getpid(), child], out)
with socket.socket() as server:
    server.bind(('127.0.0.1', port))
    server.listen(8)
    with open('ready' if name == 'web' else 'ready-api', 'w', encoding='ascii') as ready:
        ready.write(str(port))
    clients = set()
    accepted = 0
    prefix = b'echo-' if name == 'web' else b'api-'
    while True:
        readable, _, _ = select.select([server, *clients], [], [])
        for stream in readable:
            if stream is server:
                clients.add(server.accept()[0])
                accepted += 1
                continue
            data = stream.recv(128)
            if data == b'exit':
                raise SystemExit(17)
            if data == b'?':
                stream.sendall(accepted.to_bytes(4, 'big'))
            elif data:
                stream.sendall(prefix + data)
            else:
                clients.remove(stream)
                stream.close()
