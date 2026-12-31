"""Resolve a reviewed public npm tree or the read-only upstream mirror."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

CATALOG = Path(__file__).resolve().parents[1] / 'catalog'
LOCAL = CATALOG / 'oracle/node_modules/@getpaseo'
MIRROR = Path('/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo')
PACKAGES = ('cli', 'client', 'protocol', 'relay', 'server')
VERSION = '0.21.0'
LEGACY_VERSION = '0.18.2'
LEGACY_MIRROR = Path('/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo')
LEGACY_LOCAL = CATALOG / 'legacy/node_modules/@getpaseo'


def isolated_env(home):
    return {'PATH': os.environ['PATH'], 'HOME': str(home), 'PASEO_HOME': str(home),
            'TMPDIR': str(home.parent), 'NO_COLOR': '1', 'LANG': 'C.UTF-8',
            'TZ': 'UTC', 'TERM': 'dumb', 'RUST_BACKTRACE': '0'}


def package_digest(root):
    """Digest relative names and file contents; dependencies belong to npm's lock."""
    state = hashlib.sha256()
    for path in sorted(root.rglob('*')):
        rel = path.relative_to(root)
        if 'node_modules' in rel.parts:
            continue
        if path.is_symlink():
            raise ValueError('unexpected link inside oracle package')
        if path.is_file():
            state.update(rel.as_posix().encode() + b'\0')
            state.update(hashlib.sha256(path.read_bytes()).digest())
    return state.hexdigest()


def runtime_base(base):
    # Global npm nests the legacy server tree; npm ci hoists it. Never import
    # the CLI itself from the nested path or mix siblings from different trees.
    nested = base / 'cli/node_modules/@getpaseo'
    return nested if (nested / 'server').is_dir() else base


def resolve_oracle(expected, *, legacy=False):
    mirror, local, version = ((LEGACY_MIRROR, LEGACY_LOCAL, LEGACY_VERSION)
                              if legacy else (MIRROR, LOCAL, VERSION))
    mode = os.environ.get('PRODUCT_CASES_ORACLE')
    if mode is None:
        mode = 'mirror' if mirror.is_dir() else 'npm'
    if mode not in ('mirror', 'npm'):
        raise ValueError('PRODUCT_CASES_ORACLE must be mirror or npm')
    base = mirror if mode == 'mirror' else local
    node = shutil.which('node')
    if not node or not base.is_dir():
        raise ValueError('missing Node or upstream tree; see README npm ci instructions')
    if set(expected) != set(PACKAGES):
        raise ValueError('incomplete package pin set')
    runtime = runtime_base(base)
    if not legacy and runtime != base:
        raise ValueError('unexpected nested current CLI server; check SDK source identity')
    for package in PACKAGES:
        root = (base if package == 'cli' else runtime) / package
        manifest = json.loads((root / 'package.json').read_bytes())
        if (manifest.get('name') != '@getpaseo/' + package or manifest.get('version') != version
                or package_digest(root) != expected[package]):
            raise ValueError(f'upstream version or source drift: {package}')
    return node, base


def export_registration(oracle, surface):
    node, base = oracle
    with tempfile.TemporaryDirectory(prefix='rp13b-export-') as tmp:
        home = Path(tmp) / 'home'
        home.mkdir(mode=0o700)
        p = subprocess.run([node, str(CATALOG / f'export-{surface}.mjs'), str(base)],
                           cwd=tmp, env=isolated_env(home), stdin=subprocess.DEVNULL,
                           capture_output=True, timeout=90)
        if p.returncode:
            raise ValueError(f'{surface} registration export failed')
        return json.loads(p.stdout)


def compare_cli(expected, live):
    # Python compares True == 1. A Commander flag and an integer default
    # have distinct JSON types even when their Python values compare equal.
    def same(a, b):
        return json.dumps(a, sort_keys=True) == json.dumps(b, sort_keys=True)
    if same(expected, live):
        return
    def paths(tree):
        return {tuple(c['path']): c for c in tree['commands']}
    old, new = paths(expected), paths(live)
    changed = ['.'.join(k) or 'root' for k in old if not same(old[k], new.get(k))]
    options = expected['options'].keys() | live['options'].keys()
    flags = sorted(k for k in options if k not in expected['options'] or k not in live['options']
                   or not same(expected['options'][k], live['options'][k]))
    raise ValueError(f'CLI registration drift: new={len(new.keys() - old.keys())}, '
                     f'missing/changed={changed}, changed options={flags}, check order')


def verify_sources(snapshot, *, legacy=False):
    for name, digest in snapshot['files'].items():
        if hashlib.sha256((CATALOG / name).read_bytes()).hexdigest() != digest:
            raise ValueError(f'stale source snapshot: {name}')
    oracle = resolve_oracle(snapshot['packages'], legacy=legacy)
    name = 'legacy/cli-tree.json' if legacy else 'cli-tree.json'
    tree = json.loads((CATALOG / name).read_bytes())
    compare_cli(tree, export_registration(oracle, 'cli'))
    return oracle, tree


if __name__ == '__main__':
    _, tree = verify_sources(json.loads((CATALOG / 'snapshot.json').read_bytes()))
    print(f'@getpaseo {VERSION}: five packages verified; '
          f'{len(tree["commands"])} Commander paths including root')
