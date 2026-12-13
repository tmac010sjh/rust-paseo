#!/usr/bin/env python3
"""Isolated real CLI TTY regression. Never emit credential or config content."""
import json
import os
import pathlib
import pty
import select
import signal
import subprocess
import sys
import termios
import time

binary, root = sys.argv[1:]
current = 'initialization'
child = None
results = []
try:
    vectors = [
        ('utf8-backspace', ['synthetic-密码\x7f\n'.encode(), 'synthetic-密\n'.encode()], None),
        ('mismatch', [b'synthetic-one\n', b'synthetic-two\n'], 'PASSWORD_MISMATCH'),
        ('cancel', [b'\x03'], 'PASSWORD_CANCELLED'),
        ('sigterm', [None], 'PASSWORD_CANCELLED'),
        ('overlong', [b'a' * 73 + b'\n'], 'INVALID_PASSWORD'),
        ('empty', [b'\n'], 'PASSWORD_REQUIRED'),
        ('invalid-utf8', [b'\xff\n'], 'PASSWORD_INPUT_FAILED'),
    ]
    for current, inputs, expected_error in vectors:
        home = pathlib.Path(root) / current
        home.mkdir(mode=0o700)
        config = home / 'config.json'
        config.write_text(json.dumps({'future': 'preserved', 'daemon': {'auth': {'mode': 'nodeCompatible'}}}))
        config.chmod(0o600)
        before = config.read_bytes()
        master, slave = pty.openpty()
        previous = termios.tcgetattr(slave)
        observed = b''
        echoed = b''
        try:
            child = subprocess.Popen([binary, '--home', str(home), 'daemon', 'set-password', '--json'],
                                     stdin=slave, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=os.environ)
            pending = list(inputs)
            deadline = time.monotonic() + 15
            prompts_seen = 0
            while child.poll() is None:
                if time.monotonic() > deadline:
                    raise RuntimeError('deadline')
                ready, _, _ = select.select([child.stderr, master], [], [], 0.1)
                if master in ready:
                    echoed += os.read(master, 4096)
                if child.stderr in ready:
                    observed += os.read(child.stderr.fileno(), 4096)
                    expected = [b'New daemon password: ', b'Confirm daemon password: ']
                    while prompts_seen < 2 and expected[prompts_seen] in observed:
                        assert pending
                        value = pending.pop(0)
                        if value is None:
                            child.send_signal(signal.SIGTERM)
                        else:
                            os.write(master, value)
                        prompts_seen += 1
            stdout, stderr = child.communicate(timeout=1)
            observed += stderr
            os.set_blocking(master, False)
            while True:
                try:
                    part = os.read(master, 4096)
                    if not part:
                        break
                    echoed += part
                except BlockingIOError:
                    break
            # No input is permitted on the terminal's echo channel at all.
            assert echoed == b''
            assert termios.tcgetattr(slave) == previous
            for value in inputs:
                if value is None:
                    continue
                value = value.rstrip(b'\r\n')
                if len(value) >= 3:
                    assert value not in stdout + observed
            if expected_error:
                assert child.returncode != 0 and stdout == b''
                # Fixed prompt text precedes the structured error on stderr.
                error = json.loads(observed[observed.index(b'{'):])
                assert error['error']['code'] == expected_error
                assert config.read_bytes() == before
            else:
                assert child.returncode == 0 and not pending
                result = json.loads(stdout)
                assert result['action'] == 'password_set'
                assert result['appliedLive'] is False and result['passwordConfigured'] is True
                assert config.stat().st_mode & 0o077 == 0
                after = json.loads(config.read_text())
                assert after['future'] == 'preserved' and after['daemon']['auth']['mode'] == 'nodeCompatible'
                assert isinstance(after['daemon']['auth']['password'], str)
            results.append({'case': current, 'passed': True, 'echo_restored': True, 'no_credentials_in_output': True})
        finally:
            if child and child.poll() is None:
                child.kill()
                child.wait(timeout=3)
            child = None
            os.close(master)
            os.close(slave)
    print(json.dumps({'passed': True, 'cases': results}))
except BaseException:
    if child and child.poll() is None:
        child.kill()
        child.wait(timeout=3)
    print(json.dumps({'passed': False, 'case': current, 'diagnostics': 'redacted'}))
    sys.exit(1)
