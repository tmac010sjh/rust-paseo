#!/usr/bin/python3 -I
"""Offline Pi RPC fixture. Hold the first turn until interrupted by the daemon."""
import base64
import hashlib
import json
from pathlib import Path
import re
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]


def record(kind, message):
    def sender(match):
        actual = hashlib.sha256(match[1].encode()).hexdigest()
        if actual != (ROOT / 'sender.sha256').read_text():
            raise ValueError('misattributed Pi delivery')
        return ' source-agent-id="$sender"'

    parts = message.split('\n\n')
    if (kind, message) not in (('prompt', 'hold'), ('abort', '')):
        if len(parts) % 2:
            raise ValueError('missing message marker')
        for i in range(0, len(parts), 2):
            text = parts[i]
            if not re.fullmatch(r'message-(queue|steer|interrupt|foreign|conflict|default|release)', text):
                raise ValueError('unexpected Pi input')
            marker, count = re.subn(r' source-agent-id="([^"]+)"', sender, parts[i + 1])
            step = text.removeprefix('message-')
            origin = ('source-server-id="offline-source"' if step == 'foreign'
                      else 'source-agent-title="rp13l-source"')
            expected = (f'<paseo-message kind="agent-message" message-id="rp13l-{step}" '
                        f'source-agent-id="$sender" {origin} length="{len(text)}"/>')
            # A closed sender has no live title on Node. Preserve omission in the evidence.
            if step in ('default', 'release'):
                if not (ROOT / 'native-first.sha256').is_file():
                    raise ValueError('second boot message before restart')
                if ' source-agent-title=' not in marker:
                    expected = expected.replace(' source-agent-title="rp13l-source"', '')
            if count != 1 or marker != expected:
                raise ValueError('unexpected message envelope')
            parts[i + 1] = marker
    normalized = '\n\n'.join(parts)
    with (ROOT / 'commands').open('a') as out:
        print(json.dumps(dict(command=kind, message=normalized)), file=out)


def emit(kind, **fields):
    print(json.dumps(dict(type=kind, **fields)), flush=True)


def settle():
    emit('agent_end', willRetry=False, messages=[])
    emit('agent_settled')


def open_session():
    # Node lets Pi allocate its first file. Rust reserves an empty one before launch.
    session_id = str(uuid.uuid4())
    path = ROOT / f'pi-{session_id}.jsonl'
    if '--session' in sys.argv:
        path = Path(sys.argv[sys.argv.index('--session') + 1])
    if not path.is_absolute() or not path.resolve().is_relative_to(ROOT) or path.is_symlink():
        raise ValueError('session outside isolated fixture')
    if not path.exists():
        path.touch(mode=0o600, exist_ok=False)
    if not path.is_file() or path.stat().st_mode & 0o077:
        raise ValueError('unsafe Pi session file')
    if not path.stat().st_size:
        path.write_text(json.dumps(dict(type='session', version=3, id=session_id, cwd=str(Path.cwd()))) + '\n')
    header, *entries = [json.loads(line) for line in path.read_text().splitlines()]
    if (header['type'] != 'session' or header['version'] != 3 or header['cwd'] != str(Path.cwd())
            or not isinstance(header['id'], str) or not header['id']):
        raise ValueError('invalid Pi session header')
    parent, seen = None, set()
    for entry in entries:
        if (entry['type'] != 'message' or entry['message']['role'] != 'user'
                or entry['parentId'] != parent or not entry['id'] or entry['id'] in seen):
            raise ValueError('invalid Pi transcript')
        parent = entry['id']
        seen.add(parent)
    return path, header['id'], entries


def capture_history(req, entries):
    # Pi handles this internal extension command before ordinary prompt admission.
    encoded = req['message'].removeprefix('/paseo_capture_entries ')
    if not re.fullmatch(r'[A-Za-z0-9_-]+', encoded):
        raise ValueError('invalid Pi history payload')
    payload = json.loads(base64.urlsafe_b64decode(encoded + '=' * (-len(encoded) % 4)))
    key = payload['requestId']
    if (payload != dict(requestId=key, reason='history') or not isinstance(key, str)
            or str(uuid.UUID(key)) != key):
        raise ValueError('invalid Pi history request')
    tree = [dict(id=e['id'], parentId=e['parentId'], text=e['message']['content']) for e in entries]
    result = dict(reason='command', requestId=key, treeEntries=tree)
    emit('extension_ui_request', id=str(uuid.uuid4()), method='notify',
         message='PASEO_ENTRY_CAPTURE ' + json.dumps(result))
    emit('response', id=req['id'], command='prompt', success=True, data=dict(disposition='handled'))


def main():
    if Path(__file__).resolve() != ROOT / 'empty/pi' or not (ROOT / '.paseo').is_dir():
        raise ValueError('requires an isolated Pi fixture')
    path, session_id, entries = open_session()
    active = False
    for line in sys.stdin:
        req = json.loads(line)
        kind = req['type']
        data = {}
        if kind == 'get_state':
            data = dict(sessionId=session_id, sessionFile=str(path), messageCount=len(entries),
                        model=dict(provider='offline', id='rp13l'))
        if kind == 'prompt' and req['message'].startswith('/paseo_capture_entries '):
            capture_history(req, entries)
            continue
        if kind == 'steer' and not active:
            raise ValueError('steer outside the held Pi turn')
        if kind in ('prompt', 'steer', 'follow_up'):
            record(kind, req['message'])
            parent = entries[-1]['id'] if entries else None
            message = dict(role='user', content=req['message'], timestamp=time.time_ns() // 1_000_000)
            entry = dict(type='message', id=str(uuid.uuid4()), parentId=parent, message=message)
            with path.open('a') as out:
                print(json.dumps(entry), file=out)
            entries.append(entry)
            data = dict(agentInvoked=True)
        if kind == 'abort' and active:
            record(kind, '')
            # Both Pi adapters retire a still-active turn when abort is acknowledged.
            # Deliver its terminal events first, even across separate pipe reads.
            active = False
            settle()
        emit('response', id=req.get('id'), command=kind, success=True, data=data)
        if kind == 'prompt':
            active = req['message'] == 'hold'
            if not active:
                settle()


if __name__ == '__main__':
    main()
