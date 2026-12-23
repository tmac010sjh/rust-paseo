"""Offline Pi v3 fixture. The reader acknowledges each stable on-disk prefix."""
import json
from pathlib import Path


def row(**fields):
    return json.dumps(fields, ensure_ascii=False).encode('utf-8')


def user(entry, parent):
    return row(type='message', id=entry, parentId=parent,
               message={'role': 'user', 'content': 'same prompt 🌱'})


def history(root, abandoned, fork):
    reply = f'reply-{root}'
    base = b'\n'.join([
        row(type='session', version=3, id='tail-test', cwd=str(Path.cwd())),
        user(root, None),
        row(type='message', id=reply, parentId=root,
            message={'role': 'assistant', 'content': [{'type': 'text', 'text': 'ok'}]}),
        user(abandoned, reply),
    ]) + b'\n'
    return base, user(fork, reply)


def barrier(stage):
    print(stage, flush=True)
    assert input() == 'next'


assert Path.cwd() == Path.home()
path = Path('session.jsonl')
base, tail = history('root', 'lost', 'fork')
other, leaf = history('seed', 'skip', 'leaf')
cut = tail.index('🌱'.encode()) + 2

# Keep the original inode open even through replacement.
with path.open('xb') as out:
    for stage, part in [
        ('base', base),
        ('utf8', tail[:cut]),
        ('json', tail[cut:-1]),
        ('bare', tail[-1:]),
        ('lf', b'\n'),
    ]:
        out.write(part)
        out.flush()
        barrier(stage)

    # Same session, cwd and byte length; only the file and branch IDs change.
    replacement = Path('replacement.jsonl')
    replacement.write_bytes(other + leaf + b'\n')
    replacement.replace(path)
    barrier('replace')
