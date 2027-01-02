"""Run the same standalone Rust client against the two isolated daemons."""
from contextlib import nullcontext
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tempfile

from . import evidence, journey
from .node_batch import admitted_node
from .profiles import HERE, unique
from sdk import child, endpoint
from oracle import isolated_env

LABELS = ('first', 'retry', 'reopen')
# The reviewed daemon package version is observable. A version change needs review.
REVIEWED_RUST_VERSION = '0.1.0'


def case_ids(version):
    return [evidence.case_id(version, 'rust-sdk.status.' + label) for label in LABELS]


def observe(raw, code, config_same):
    if code != 0:
        raise ValueError('missing status response')
    data = json.loads(raw, object_pairs_hook=unique)
    if (not isinstance(data, dict) or set(data) != {'version', 'running'}
            or data['running'] is not True or not isinstance(data['version'], str)
            or not re.fullmatch(r'[0-9]+\.[0-9]+\.[0-9]+(?:[-+][a-zA-Z0-9.+-]+)?', data['version'])):
        raise ValueError('unexpected status response')
    return dict(**data, stdout_sha256=hashlib.sha256(raw).hexdigest(), config_same=config_same)


def _status_line(version):
    # sdk/rust/examples/status.rs prints exactly one compact JSON line.
    return (json.dumps(dict(running=True, version=version), separators=(',', ':')) + '\n').encode()


def expected_rows(version):
    """Rebuild the reviewed status receipts independently of the submitted observations."""
    def receipt(daemon_version, label):
        output = hashlib.sha256(_status_line(daemon_version)).hexdigest()
        data = dict(running=True, version=daemon_version, stdout_sha256=output, config_same=True)
        if label != 'first':
            data['shutdown_config_same'] = True
        return data

    rows = []
    for label, cid in zip(LABELS, case_ids(version), strict=True):
        node, rust = receipt(version, label), receipt(REVIEWED_RUST_VERSION, label)
        rows.append(dict(case_id=cid, node=node, rust=rust, differences=evidence.delta(node, rust)))
    return rows


def blocked(version, rows):
    if not isinstance(rows, list) or len(rows) != len(LABELS):
        raise ValueError('missing Rust SDK status execution')
    mismatch = False
    for label, cid, row in zip(LABELS, case_ids(version), rows, strict=True):
        if (set(row) != {'case_id','node','rust','differences'}
                or row['case_id'] != cid
                or row['node']['version'] != version
                or row['differences'] != evidence.delta(row['node'],row['rust'])):
            raise ValueError('unbound Rust SDK status result')
        mismatch |= bool(row['differences'])
        for side in ('node','rust'):
            data = row[side]
            flags = {'config_same'} if label == 'first' else {'config_same','shutdown_config_same'}
            if (set(data) != {'version','running','stdout_sha256'} | flags
                    or data['running'] is not True or any(type(data[k]) is not bool for k in flags)):
                raise ValueError('incomplete Rust SDK status evidence')
            expected = observe(_status_line(data['version']), 0, data['config_same'])
            if expected['stdout_sha256'] != data['stdout_sha256']:
                raise ValueError('changed Rust SDK status output')
            mismatch |= not all(data[k] for k in flags)
    return mismatch


def peer(profile, status, cli=None):
    # Start both Node boots directly so the PID in each receipt belongs to the daemon.
    launcher = admitted_node(profile['oracle'][0]) if cli is None else nullcontext(cli)
    with launcher as executable, tempfile.TemporaryDirectory(prefix='rp13l-status-') as tmp:
        root = Path(tmp)
        home = root / '.paseo'
        for folder in (home, root / 'empty', root / 'static'):
            folder.mkdir(mode=0o700)
        env = dict(isolated_env(home), HOME=tmp, PATH=str(root / 'empty'),
                   GIT_CONFIG_GLOBAL='/dev/null', GIT_CONFIG_NOSYSTEM='1')
        config = home / 'config.json'
        initial = json.dumps(journey.initial(1)).encode()
        config.write_bytes(initial)
        config.chmod(0o600)
        key = home / 'local-credential'
        args = ([executable, HERE / 'rust_status.mjs', profile['runtime']]
                if cli is None else [executable, '--home', home, 'daemon', 'start', '--foreground',
                                     '--listen', '127.0.0.1:0', '--json'])
        rows = {}
        for labels in (('first','retry'), ('reopen',)):
            with child(args, root, env, umask=0o077) as daemon:
                address = endpoint(daemon, home)
                if key.is_symlink() or not key.is_file() or key.stat().st_mode & 0o077:
                    raise ValueError('invalid private home')
                for label in labels:
                    result = subprocess.run([status, address, key], cwd=root, env=env, timeout=20,
                                            stdin=subprocess.DEVNULL, capture_output=True)
                    if result.stderr or daemon.poll() is not None:
                        raise ValueError('client or daemon error')
                    rows[label] = observe(result.stdout, result.returncode, config.read_bytes() == initial)
            if daemon.returncode:
                raise ValueError('unclean status shutdown')
            rows[labels[-1]]['shutdown_config_same'] = config.read_bytes() == initial
        return rows


def execute(version, profile, status, cli):
    node, rust = peer(profile, status), peer(profile, status, cli)
    rows = [dict(case_id=evidence.case_id(version, 'rust-sdk.status.' + label),
                 node=node[label], rust=rust[label], differences=evidence.delta(node[label], rust[label]))
            for label in LABELS]
    blocked(version, rows)
    return rows
