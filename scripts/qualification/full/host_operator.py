"""Run the non-historical host operator verifier's independent Node journeys."""
from collections import Counter
from pathlib import Path
import shutil

from runtime import bundle, check, decode

SOURCE = Path('scripts/product_cases/host_operator')
DELIVERY = str(SOURCE / 'delivery.mjs')
PROBE = str(SOURCE / 'probe.mjs')
# Preserve the depth of relative imports without modifying catalog sources.
STAGE = Path('target/fixtures/host_operator')
MARKER = 'Delivery oracle: 0.18.2 and 0.21.0 agree on 3 marked messages and the 33,070-byte event.'
# Only deterministic milestones. RPC polling and transient IDs are not cases.
OPERATIONS = {
    'default': {'hosts.link.open': 2, 'active': 12, 'resolved-wait': 2, 'registration-source': 3,
                'virtual-capability-refresh': 1, 'watch-release-reconnect': 1, 'sibling-close-survived': 2},
    'restart-only': {'durable-restart': 1},
    'routed-restart': {'routed-durable-restart': 1},
    'manager-restart': {'manager-restart': 1},
    'lookup-only': {'lookup-direct': 3, 'lookup-delivery': 5, 'lookup-routed': 3, 'wait-alias': 6},
    'ownership-only': {'reference-ownership': 2, 'registration-ownership': 1},
    'release-only': {'release-channel': 7},
    'scope-only': {'link-scope-close': 3},
    'direct-behaviors': {'direct-hello': 3, 'direct-idle': 8},
    'receipts-only': {'generated-receipt': 9},
}


def declared(root, files, pins, matrix):
    sources = {p: bundle.sha256(root / p) for p in files
               if Path(p).parent == SOURCE and p.endswith(('.mjs', '.py'))}
    check(sources == pins, 'host_operator_source_drift')
    expected = [{'id': name, 'args': ['{debug}'] + ([] if name == 'default' else ['--' + name]),
                 'proof': 'host-operator'} for name in OPERATIONS]
    check(matrix.get(PROBE) == expected and matrix.get(DELIVERY) == [
        {'id': 'delivery', 'args': [], 'proof': 'host-operator'}], 'host_operator_matrix_drift')


def stage(tree, files):
    dest = tree.root / STAGE
    dest.mkdir(parents=True)
    staged = []
    for path in map(Path, files):
        if path.parent == SOURCE and path.suffix == '.mjs':
            shutil.copyfile(tree.root / path, dest / path.name)
            staged.append(str(STAGE / path.name))
    tree.relocate(staged)


def proof(name, output):
    if name == 'delivery':
        return output.decode().strip() == MARKER
    rows = decode(output)
    if not isinstance(rows, list) or not rows or not all(isinstance(row, dict) for row in rows):
        return False
    expected = OPERATIONS[name]
    known = {op for group in OPERATIONS.values() for op in group}
    observed = Counter(row['operation'] for row in rows if row.get('operation') in known)
    return observed == expected and not any(row.get('humanControl') or row.get('unsupported') or
                                             row.get('skipped') or row.get('failure') for row in rows)
