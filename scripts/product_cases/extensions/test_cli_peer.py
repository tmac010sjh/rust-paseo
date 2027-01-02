"""Verify the public protocol refusal independently of the scoped regression."""
from copy import deepcopy
import json
import os
from pathlib import Path
import select
import socket
import subprocess
import tempfile
import unittest

from scripts.product_cases.extensions import cli_peer, evidence, profiles
from scripts.product_cases.extensions.node_batch import node_batch
from scripts.product_cases.extensions.test_recount import check_public_doctor, check_public_status
import extension_doctor
import extension_lists
import extension_remote
from oracle import isolated_env, resolve_oracle


class Greeting(unittest.TestCase):
    def test_exact_pid_and_typed_capabilities(self):
        hello = dict(type='hello', clientType='cli', protocolVersion=1, clientId='rust-cli-42',
                     capabilities=dict(selective_agent_timeline=True, owned_subscriptions=True,
                                       agent_active_turn_behaviors=True))
        cli_peer.check_hello(hello, 42)
        for field in hello['capabilities']:
            for value in (None, False, 1):
                frame = deepcopy(hello)
                if value is None:
                    del frame['capabilities'][field]
                else:
                    frame['capabilities'][field] = value
                with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                    cli_peer.check_hello(frame, 42)
        for patch in (dict(clientId='rust-cli-43'), dict(protocolVersion=True), dict(extra=True),
                      dict(capabilities=dict(hello['capabilities'], extra=True))):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                cli_peer.check_hello(dict(hello, **patch), 42)

    def test_old_handshake_failure_is_not_a_protocol_rejection(self):
        old = dict(case_id='rp13b.extensions.cli.doctor.peer-protocol.r1',
                   error='doctor peer exchange failed: protocol', cause='unexpected Rust CLI hello')
        for bad in (None, {}, old, dict(old, assertion_ok=True)):
            with self.assertRaises(ValueError):
                cli_peer.check_rejection(bad)

    def test_doctor_recount_rejects_templates_without_opencode(self):
        def receipt(label, normalized, home):
            low = label == 'json-low'
            output = extension_doctor.doctor_output(home, 0 if low else 2**31, 2**32, low, 'json',
                                                    peer=extension_doctor.expectations('protocol'))
            row = dict(extension_doctor.identity('protocol'), exit_code=1, trace=['hello', 'status'],
                       observation=label, normalized_sha256=normalized, stdout_sha256=extension_doctor.sha(output),
                       stderr_sha256=extension_doctor.EMPTY, unchanged=True, deadline_ok=True, assertion_ok=True)
            return dict(row, evidence_sha256=extension_doctor.digest(row))

        # Exercise both disk states even on a host with ample free space.
        for label, previous in (
            ('json-ok', '03839dd16e62df79ff511fd9b439f45bb809470504f98fb35e98990de7bb816d'),
            ('json-low', 'dcd0e85a165b6861dbf874c4c5c98e23211970e5f897922f3ab50e9e9fd30ae0'),
        ):
            with self.subTest(label=label):
                current = extension_doctor.normalized('protocol', label)
                check_public_doctor(receipt(label, current, '/public'), [receipt(label, current, '/local')])
                with self.assertRaisesRegex(ValueError, 'changed doctor protocol receipt'):
                    check_public_doctor(receipt(label, previous, '/public'), [receipt(label, previous, '/local')])

    @unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
    def test_same_exit_does_not_hide_node_parser_rejection(self):
        # Resolve the launcher before the probe clears PATH for the CLI.
        self.enterContext(node_batch())
        for version in (profiles.VERSION, profiles.LEGACY_VERSION):
            legacy = version == profiles.LEGACY_VERSION
            folder = profiles.CATALOG / 'legacy' if legacy else profiles.CATALOG
            verify = profiles.legacy.verify_legacy_snapshot if legacy else profiles.catalog.verify_snapshot
            snapshot = verify((folder / 'snapshot.json').read_bytes())
            node, base = resolve_oracle(snapshot['packages'], legacy=legacy)
            cid = evidence.case_id(version, 'cli.doctor.protocol')
            # Match the public probe's sole file and empty PATH. Node must not reach the socket.
            with self.subTest(case_id=cid), tempfile.TemporaryDirectory() as tmp, socket.socket() as listener:
                root = Path(tmp)
                home = root / 'home'
                home.mkdir(mode=0o700)
                listener.bind(('127.0.0.1', 0))
                port = listener.getsockname()[1]
                self.assertNotEqual(port, 6767)
                listener.listen(1)
                pid = home / 'paseo.pid'
                pid.write_text(json.dumps({'listen': f'127.0.0.1:{port}'}))
                pid.chmod(0o600)
                before = extension_doctor.file_state(pid)
                env = dict(isolated_env(home), PATH=str(root / 'empty'))
                proc = subprocess.run([node, base / 'cli/bin/paseo', '--home', home, 'doctor', '--json'],
                                      cwd=root, env=env, stdin=subprocess.DEVNULL,
                                      capture_output=True, timeout=20)
                self.assertFalse(select.select([listener], [], [], 0)[0])
                self.assertEqual(list(root.iterdir()), [home])
                self.assertFalse(home.is_symlink())
                self.assertEqual(list(home.iterdir()), [pid])
                self.assertTrue(extension_doctor.file_state(pid) == before)
                self.assertEqual(proc.returncode, 1)
                self.assertEqual(extension_doctor.sha(proc.stdout), extension_doctor.EMPTY)
                self.assertEqual(extension_doctor.sha(proc.stderr),
                                 extension_doctor.sha(b"error: unknown command 'doctor'\n"))
                rust = cli_peer.public_rejection(os.environ['RP13L_TEST_CLI'])
                self.assertEqual(rust['exit_code'], proc.returncode)
                self.assertEqual(rust['trace'], ['hello', 'status'])
                self.assertNotEqual(rust['stderr_sha256'], extension_doctor.sha(proc.stderr))

    @unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
    def test_public_protocol_rejection_and_independent_replay(self):
        binary = os.environ['RP13L_TEST_CLI']
        public = cli_peer.public_rejection(binary)
        local = cli_peer.probe(binary, 'protocol')
        remote = cli_peer.probe_remote(binary, 'protocol')
        self.assertEqual(remote['case_id'], extension_remote.identity('protocol')['case_id'])
        for receipt in (public, local, remote):
            self.assertEqual(receipt['trace'], ['hello', 'status'])
            self.assertEqual(receipt['exit_code'], 1)
            self.assertIs(receipt['assertion_ok'], True)
        self.assertNotEqual(public['stdout_sha256'], local['stdout_sha256'])
        for check in (cli_peer.check_doctor_pair, check_public_doctor):
            check(public, [local, remote])
            for rows in ([], [remote], [local, local], [public]):
                with self.subTest(check=check.__name__, count=len(rows)), self.assertRaises(ValueError):
                    check(public, rows)
            for field, value in (
                ('exit_code', True), ('exit_code', 0), ('step', True), ('scenario', 'connected'),
                ('case_sha256', remote['case_sha256']), ('case_id', remote['case_id']),
                ('trace', ['status', 'hello']), ('trace', ['hello']),
                ('trace', ['hello', 'status', 'daemon.get_status.request']),
                ('unchanged', 1), ('deadline_ok', False), ('assertion_ok', 1),
                ('observation', 'other'), ('normalized_sha256', public['stdout_sha256']),
                ('stderr_sha256', public['stdout_sha256']), ('stdout_sha256', extension_doctor.EMPTY),
                ('stdout_sha256', public['normalized_sha256']), ('stdout_sha256', 'invalid'),
                ('extra', False), ('evidence_sha256', 'a' * 64),
            ):
                for side, source in (('public', public), ('local', local)):
                    altered = dict(source, **{field: value})
                    if field != 'evidence_sha256':
                        del altered['evidence_sha256']
                        altered['evidence_sha256'] = extension_doctor.digest(altered)
                    with self.subTest(check=check.__name__, side=side, field=field), self.assertRaises(ValueError):
                        if side == 'public':
                            check(altered, [local])
                        else:
                            check(public, [altered])
        case, = (case for case in extension_lists.cases()
                 if case[0]['case_id'] == 'rp13b.extensions.cli.agent.ls.render-default.r1')
        row = cli_peer.render(binary, *case)
        extension_lists.check_rendering([row], [case])
        self.assertIs(row['assertion_ok'], True)
        cli_peer.check_doctor_pair(cli_peer.public_rejection(binary), [local])
        self.assertIs(extension_lists.read_cli_hello, extension_doctor.read_cli_hello)
        self.assertIs(extension_remote.exchange, extension_doctor.exchange)

    @unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
    def test_public_status_recount_requires_the_original_refusals(self):
        binary = os.environ['RP13L_TEST_CLI']
        host = cli_peer.public_host_rejection(binary)
        send = cli_peer.public_send_rejection(binary)
        stderr = host['stderr_sha256']
        check_public_status(host, send, stderr)
        for change, left, right, other in (
                ('wrong-error', host, dict(send, stderr_sha256=stderr), stderr),
                ('null-error', host, dict(send, stderr_sha256=None), stderr),
                ('extra-host', dict(host, unexpected=False), send, stderr),
                ('extra-send', host, dict(send, unexpected=False), stderr),
                ('host-action', host, send, send['stderr_sha256']),
                ('both-host-errors', dict(host, stderr_sha256=send['stderr_sha256']), send, send['stderr_sha256']),
                ('exit-type', host, dict(send, exit_code=True), stderr),
                ('extra-send-event', host, dict(send, trace=[*send['trace'], 'send_agent_message_request']), stderr)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                check_public_status(left, right, other)
