"""Enumerate the Rust-only contracts. The dual export doesn't include these."""
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path('scripts/product_cases/common').resolve()))
import reverse
import extensions
import extension_placements
import extension_worker
import extension_doctor
import extension_remote


def names():
    declared = json.loads((reverse.CATALOG / 'reverse.json').read_bytes())
    inventory = reverse.inventory(declared, reverse.wire_index(), *reverse.node_registry())
    for probe in extensions.PROBES:
        yield extensions.identity(probe)
    for meta, _ in extension_placements.cases(inventory):
        yield meta
    yield from extension_worker.worker_cases()
    for name in reverse.NAMES:
        yield extension_doctor.identity(name)
    for name in reverse.REMOTE:
        yield extension_remote.identity(name)
    for module in (reverse.extension_lists, reverse.extension_actions, reverse.extension_daemon,
                   reverse.extension_restart):
        for meta, *_ in module.cases():
            yield meta


if __name__ == '__main__':
    print(json.dumps([row['case_id'] for row in names()]))
