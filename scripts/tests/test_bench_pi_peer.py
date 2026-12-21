"""The offline benchmark peer must honor Pi's explicit persistence contract."""
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.process import isolated_env
from benchlib.release import PEER


class PeerPersistence(unittest.TestCase):
    def test_explicit_reserved_session_is_initialized_and_preserved_on_restart(self):
        with tempfile.TemporaryDirectory(prefix='p3-peer-test-') as tmp:
            root = Path(tmp)
            env = isolated_env(root)
            peer = root / 'pi-bench-peer'
            shutil.copyfile(PEER, peer)
            (root / 'stream-config.json').write_text(json.dumps(
                {'agents': 1, 'stream_hz': 20, 'payload_bytes': 128}))
            # The daemon reserves an empty private file before Pi starts.
            session = root / 'paseo' / 'reserved.jsonl'
            session.touch(mode=0o600)
            cwd = root / 'workspace'
            cwd.mkdir()

            def launch():
                result = subprocess.run(
                    [sys.executable, str(peer), '--mode', 'rpc', '--session', str(session)],
                    cwd=cwd, env=env, input='{"id":"state","type":"get_state"}\n',
                    text=True, capture_output=True, timeout=10, check=True,
                    start_new_session=True)
                reply, = map(json.loads, result.stdout.splitlines())
                self.assertTrue(reply['success'])
                self.assertEqual(reply['command'], 'get_state')
                self.assertEqual(reply['data']['sessionFile'], str(session))
                return reply['data']['sessionId']

            identity = launch()
            header = json.loads(session.read_text())
            self.assertEqual(header, {'type': 'session', 'version': 3,
                                      'id': identity, 'cwd': str(cwd)})
            self.assertEqual(session.stat().st_mode & 0o777, 0o600)
            # A second process must preserve the first native identity and any
            # existing history, rather than truncate it or invent another ID.
            with session.open('a') as stored:
                stored.write('{"type":"message","id":"history-marker"}\n')
            before = session.read_bytes()
            self.assertEqual(launch(), identity)
            self.assertEqual(session.read_bytes(), before)
            self.assertEqual(list(root.glob('peer-session-*.jsonl')), [])


if __name__ == '__main__':
    unittest.main()
