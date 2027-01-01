"""Rebuild both RP-13B plans and retain the independently reviewed replay blockers."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys

from .node_batch import load_in_batch, node_batch
from .pins import HISTORY_SHA256, INCIDENTS_SHA256

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
# The common runner uses unqualified imports (including reverse and extensions).
sys.path[:0] = [str(HERE.parent / 'common'), str(HERE.parent), str(ROOT)]
import run
import catalog
import legacy
import obligations
import regressions
from oracle import CATALOG, VERSION, LEGACY_VERSION, runtime_base, verify_sources


def isolated_program(program):
    """Keep the selected Node launcher and its queue even with an empty child PATH."""
    entry = Path(program[0])
    if entry.name == 'node' and entry.is_absolute() and os.access(entry, os.X_OK):
        with entry.open('rb') as stream:
            if stream.readline(64) == b'#!/usr/bin/env bash\n':
                return ['/bin/bash', *program]
    return program


def unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate JSON key')
        result[key] = value
    return result


def read(path):
    return json.loads(path.read_bytes(), object_pairs_hook=unique)


def file_hash(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def reviewed_snapshot(old):
    folder = CATALOG / 'legacy' if old else CATALOG
    verify = legacy.verify_legacy_snapshot if old else catalog.verify_snapshot
    return verify((folder / 'snapshot.json').read_bytes())


def read_pinned(name, snapshot):
    """Parse exactly the bytes checked against the reviewed catalog."""
    data = (CATALOG / name).read_bytes()
    if hashlib.sha256(data).hexdigest() != snapshot['files'][name]:
        raise ValueError(f'stale source snapshot: {name}')
    return json.loads(data, object_pairs_hook=unique)


def pending_incidents():
    # Archive membership alone permits swapping one genuine PRD for another.
    path = HERE / 'incidents.json'
    if path.is_symlink() or not path.is_file():
        raise ValueError('missing pending incident inventory')
    data = path.read_bytes()
    if hashlib.sha256(data).hexdigest() != INCIDENTS_SHA256:
        raise ValueError('changed pending incident inventory')
    return json.loads(data, object_pairs_hook=unique)


def check_incidents(reviewed, sources):
    if not isinstance(reviewed, dict) or reviewed.get('versions') != [VERSION, LEGACY_VERSION]:
        raise ValueError('invalid historical registration versions')
    # Report missing registrations even when the same catalog also lacks their pins.
    rows = reviewed.get('regressions')
    if not isinstance(rows, list) or any(
            not isinstance(r, list) or not r or not isinstance(r[0], str) for r in rows):
        raise ValueError('invalid historical registration list')
    registered = {'bug-' + r[0] + '.md' for r in rows}
    if len(registered) != len(rows) or registered != sources.keys():
        raise ValueError('historical registration drift: '
                         f'unregistered={sorted(sources.keys() - registered)}, '
                         f'unknown={len(registered - sources.keys())}, duplicates={len(rows) - len(registered)}')
    if reviewed.get('sources_sha256') != sources:
        raise ValueError('RP-13B incident source drift')
    # Source names alone cannot bind owners, step order or the unarchived PRD's digest.
    if catalog.digest(reviewed) != HISTORY_SHA256:
        raise ValueError('changed historical replay assignments or source pins')
    archive = regressions.archived_sources(regressions.CATALOG)
    if (sources.keys() - archive.keys() != {'bug-20261218-7ac681.md'}
            or not archive.items() <= sources.items()):
        raise ValueError('historical sources disagree with the reviewed archive')
    # These seven sources now have catalog reservations but no execution witness.
    pending = pending_incidents()
    name = 'bug-20261221-08e96c.md'
    if len(pending) != 7 or name not in pending or not pending.items() <= archive.items():
        raise ValueError('review pending incident inputs')
    # Public checkouts include the reviewed digest, but not the host's addendum.
    path = regressions.PRDS / name
    if path.is_symlink():
        raise ValueError('invalid historical addendum')
    try:
        current = path.read_bytes()
    except FileNotFoundError:
        return pending
    original, _, addition = current.partition('\n## 第 286 轮主干集成回归\n'.encode())
    before = '7696b458f6c370812c62de219e93d9a62e4e29891697a7ecd5f83ae42be6104d'
    if (not addition.strip() or hashlib.sha256(original).hexdigest() != before
            or hashlib.sha256(current).hexdigest() != pending.get(name)):
        raise ValueError('unexpected historical addendum')
    return pending


def history_inputs():
    """Bind one replay catalog to both public snapshots before exporting either version."""
    data = (CATALOG / 'history.json').read_bytes()
    reviewed = json.loads(data, object_pairs_hook=unique)
    # Keep the concrete missing-source diagnostic ahead of a generic pin mismatch.
    pending = check_incidents(reviewed, regressions.sources())
    snapshots = {VERSION: reviewed_snapshot(False), LEGACY_VERSION: reviewed_snapshot(True)}
    digest = hashlib.sha256(data).hexdigest()
    if any(snapshot['files']['history.json'] != digest for snapshot in snapshots.values()):
        raise ValueError('stale source snapshot: history.json')
    return reviewed, pending, snapshots


def load_public():
    """Load the current public plan with the same contract as catalog.load()."""
    return load_in_batch(catalog.load)


def public_plan():
    """Load the public plan for a Rust-only regression without retaining a Node path."""
    _, plan = load_public()
    return plan


def profiles():
    _, pending, snapshots = history_inputs()
    # Only the serial exports share a slot. Later actions must use the
    # caller's launcher, even when the caller holds a longer-lived batch.
    launcher = shutil.which('node')
    with node_batch():
        return _export_profiles(snapshots, launcher), pending


def _export_profiles(snapshots, launcher):
    result = {}
    for version, snapshot in snapshots.items():
        old = version == LEGACY_VERSION
        folder = CATALOG / 'legacy' if old else CATALOG
        oracle, tree = verify_sources(snapshot, legacy=old)
        cases = read_pinned('legacy-cases.json' if old else 'cases.json', snapshot)
        plan = catalog.compile_plan(cases, tree, version=version)
        for loader in (catalog.load_wire, catalog.load_api, catalog.load_config):
            plan.extend(loader(oracle, catalog.DOMAINS, legacy=old))
        catalog.load_sdk(plan, legacy=old)
        catalog.attach_cli_config(plan, legacy=old)
        if not old:
            catalog.attach_cli_plugin(plan)
        catalog.attach_cli_list(plan, legacy=old)
        regressions.attach_history(plan, legacy=old)
        obligations.reserve(plan, old)
        catalog.validate_plan(plan, snapshot)
        obligations.bind(plan, old, catalog.digest)
        run.select(plan, 'all')
        result[version] = dict(folder=folder, oracle=(launcher, oracle[1]), tree=tree, plan=plan,
                               runtime=runtime_base(oracle[1]), snapshot=file_hash(folder / 'snapshot.json'))
    return result
