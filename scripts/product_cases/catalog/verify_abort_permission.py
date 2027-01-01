"""Compare idle aborts and missing-agent permissions with both pinned SDKs."""
import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import run
from candidate import candidate
from scripts.product_cases.extensions.node_batch import node_batch
from verify_signals import GROUPS


def select_signals(plan):
    # Keep each complete journey on one connection, including repeated IDs.
    targets = GROUPS['daemon'] + GROUPS['agents']
    subset = [dict(item, cases=batch) for item in plan
              if (batch := [c for c in item['cases'] if 'signal' in c and c['scenario'] in targets])]
    if sorted(c['scenario'] for item in subset for c in item['cases']) != sorted(targets):
        raise AssertionError('missing or duplicate abort/permission scenario')
    return subset


def check_profile(binary, identity, *, legacy):
    oracle, plan = run.load_legacy() if legacy else run.load()
    subset = select_signals(plan)
    rows = run.execute(subset, binary, oracle)
    # Recompute correlation, sequence and trace digests from the declarations.
    # Silence and expected RPC errors are matches, never positive SDK successes.
    report = run.summarize(subset, 'all', identity, rows, legacy=legacy, focused=True)
    version = report['upstream_version']
    for row in sorted(rows, key=lambda r: (r['journey'], r['step'])):
        obs = row['rust']
        print(version, row['scenario'], row['status'], f"received={obs['received']}",
              f"wire_count={obs['signal']['wire_count']}", f"correlated={obs['correlated']}",
              f"trace_equal={obs['trace_sha256'] == row['node']['trace_sha256']}",
              ' '.join(obs['sequence']), *row['differences'])
    return report['unresolved_differences']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, help='exact candidate, otherwise queue a build of HEAD')
    args = parser.parse_args()
    with candidate(args.binary) as (binary, identity), node_batch():
        print('rust-paseo', identity['sha256'])
        failures = sum(check_profile(binary, identity, legacy=old) for old in (True, False))
    return int(failures != 0)


if __name__ == '__main__':
    raise SystemExit(main())
