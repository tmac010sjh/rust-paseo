"""Exercise the installed OpenCode and Rust binaries without any model credentials."""
import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import shutil
from pathlib import Path
import subprocess
import tempfile
import threading
import time


class LocalModel(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        self.server.requests += 1
        payload = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        messages = payload['messages']
        last = messages[-1]['content']
        text = 'offline-first'
        call = None
        prompt = last[0].get('text') if isinstance(last, list) and last else last
        # OpenCode also submits title requests with the first user message
        # to small_model. Only the conversation requests have tools attached.
        if payload.get('tools') and prompt in ('first message', 'second message', 'follow up', 'stream reply'):
            self.server.selected.append((prompt, payload['model']))
        if prompt in ('second message', 'follow up'):
            history = [str(m['content']) for m in messages if m['role'] == 'assistant']
            previous = 'offline-first' if prompt == 'second message' else 'offline-second'
            text = 'offline-second' if prompt == 'second message' else 'offline-resumed'
            if not any(previous in entry for entry in history):
                text = 'history-missing'
        if prompt in ('allow read', 'deny read', 'cancel read', 'crash read') and payload.get('tools'):
            path = self.server.cwd / 'sample.txt'
            call = {'index': 0, 'id': 'read_local', 'type': 'function',
                    'function': {'name': 'read', 'arguments': json.dumps({'filePath': str(path)})}}
        if messages[-1]['role'] == 'tool':
            text = 'read-allowed' if 'fixture-content' in str(last) else 'read-denied'
            self.server.results.append(text)
        self.send_response(200)
        self.send_header('Content-Type', 'text/event-stream')
        self.end_headers()

        def chunk(delta, finish):
            choice = {'index': 0, 'delta': delta, 'finish_reason': finish}
            event = {'id': 'test', 'object': 'chat.completion.chunk', 'created': 1,
                     'model': payload['model'], 'choices': [choice]}
            self.wfile.write(('data: ' + json.dumps(event) + '\n\n').encode())
            self.wfile.flush()

        if prompt == 'stream reply':
            chunk({'role': 'assistant', 'content': 'stream-'}, None)
            # The SDK must observe the first delta before the model can finish.
            for _ in range(200):
                if (self.server.cwd / 'first-delta').exists():
                    text = 'done'
                    break
                time.sleep(0.05)
            else:
                text = 'buffered'
            chunk({'content': text}, 'stop')
        elif call:
            chunk({'role': 'assistant', 'tool_calls': [call]}, 'tool_calls')
        else:
            chunk({'role': 'assistant', 'content': text}, 'stop')
        self.wfile.write(b'data: [DONE]\n\n')


def verify(args, root, server):
    home = root / 'paseo'
    cwd = root / 'work'
    cwd.mkdir()
    (cwd / 'sample.txt').write_text('fixture-content')
    server.cwd = cwd
    server.requests = 0
    server.results = []
    server.selected = []
    config = {'enabled_providers': ['local'], 'model': 'local/default', 'small_model': 'local/default',
              'permission': {'read': 'ask'},
              'provider': {'local': {'npm': '@ai-sdk/openai-compatible', 'name': 'local',
                           'options': {'baseURL': f'http://127.0.0.1:{server.server_port}/v1'},
                           'models': {'probe': {'name': 'Probe'}, 'default': {'name': 'Default'}}}}}
    config_dir = home / 'provider-home/.config/opencode'
    config_dir.mkdir(parents=True)
    (config_dir / 'opencode.json').write_text(json.dumps(config))
    (root / 'opencode').symlink_to(args.opencode.absolute())
    env = dict(HOME=str(root), PATH=f'{root}:/usr/bin:/bin', OPENCODE_DISABLE_MODELS_FETCH='1',
               OPENCODE_DISABLE_AUTOUPDATE='1', OPENCODE_DISABLE_DEFAULT_PLUGINS='1')
    binary = args.binary.absolute()

    def invoke(*command):
        return subprocess.run([binary, '--home', home, *command, '--json'], env=env, cwd=cwd,
                              timeout=65, capture_output=True)

    def run(*command):
        proc = invoke(*command)
        if proc.returncode:
            raise RuntimeError(f'{command[0]} failed ({proc.returncode})')
        return json.loads(proc.stdout)

    def start():
        instance = run('daemon', 'start', '--listen', '127.0.0.1:0', '--timeout', '20')
        listen = instance['listen']
        assert listen.startswith('127.0.0.1:') and listen.split(':')[1] not in ('0', '6767')
        return instance

    for label, executable in [('CLI', binary), ('OpenCode', root / 'opencode'), ('Node', args.node)]:
        version = subprocess.check_output([executable, '--version'], cwd=cwd, env=env, timeout=10)
        print(label, version.decode().strip(), flush=True)
    try:
        start()
        checks = run('doctor', '--offline')['checks']
        assert 'opencode' in next(c['details']['found'] for c in checks if c['name'] == 'providers')
        unknown = invoke('run', 'invalid selection', '--provider', 'opencode/local/missing', '--no-wait')
        assert unknown.returncode == 1 and b'Provider startup failed' in unknown.stderr
        assert server.requests == 0
        print('Native model rejection without fallback passed', flush=True)
        first = run('run', 'first message', '--provider', 'opencode', '--model', 'local/probe',
                    '--mode', 'plan', '--wait-timeout', '45s')
        assert first['provider'] == 'opencode' and first['status'] == 'completed'
        agent = first['agentId']
        assert run('send', agent, 'second message')['status'] == 'completed'
        run('daemon', 'stop')
        instance = start()
        assert run('send', agent, 'follow up')['status'] == 'completed'
        log = json.dumps(run('logs', agent)['items'])
        assert all(log.count('offline-' + label) == 1 for label in ('first', 'second', 'resumed'))
        assert server.selected == [(p, 'probe') for p in ('first message', 'second message', 'follow up')]
        assert run('inspect', agent)['Mode'] == 'plan'
        print('CLI doctor, model selection, three turns, restart and replay suppression passed', flush=True)
        subprocess.run([args.node, Path(__file__).with_name('client.mjs').resolve(),
                        args.modules.absolute(), home, instance['listen'], cwd, str(instance['pid'])],
                       check=True, env=env, cwd=cwd, timeout=180)
        assert server.results == ['read-allowed'], server.results
        assert server.selected[-1] == ('stream reply', 'probe')
    finally:
        if (home / 'paseo.pid').exists():
            run('daemon', 'stop')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--opencode', type=Path, required=True)
    parser.add_argument('--modules', type=Path, required=True)
    parser.add_argument('--node', default=shutil.which('node') or 'node')
    options = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory, ThreadingHTTPServer(('127.0.0.1', 0), LocalModel) as model:
        threading.Thread(target=model.serve_forever, daemon=True).start()
        try:
            verify(options, Path(directory), model)
        finally:
            model.shutdown()
