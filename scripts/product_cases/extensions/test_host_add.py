"""A changed host add peer or two identically wrong receipts must fail review."""
from copy import deepcopy
import unittest
from unittest.mock import patch

from scripts.product_cases.extensions import action_peer, evidence, host_actions, host_peer, review
from scripts.product_cases.extensions.test_host_actions import check_hosts
from scripts.product_cases.extensions.test_ledger import host_rows


def mutations(rows):
    for step, change in (('missing', 'status'), ('disabled', 'client'), ('first', 'args'),
                         ('first', 'hello'), ('first', 'request'), ('first', 'response'),
                         ('refused', 'error'), ('refused', 'differences'),
                         ('retry', 'output'), ('retry', 'config')):
        changed = deepcopy(rows)
        add = {row['step']: row for row in changed if row['path'] == 'host.add'}
        row = add[step]
        if change == 'args':
            row['args'] = [*row['args'], '--quiet']
        elif change == 'differences':
            row['differences'] = []
            yield change, changed
            continue
        else:
            for side in ('node', 'rust'):
                receipt = row[side]
                if change == 'status':
                    receipt['trace'][1] = add['disabled'][side]['trace'][1]
                elif change in ('hello', 'request', 'response'):
                    index = {'hello': 0, 'request': 2, 'response': 3}[change]
                    receipt['trace'][index]['sha256'] = evidence.DIGEST('changed ' + change)
                elif change == 'client':
                    receipt['client_change'] = 'created'
                elif change == 'config':
                    config = dict(receipt['config_before'], sha256=evidence.DIGEST('changed config'))
                    receipt['config_before'] = receipt['config_after'] = config
                elif change == 'error':
                    receipt['stderr'] = add['missing'][side]['stderr']
                elif change == 'output':
                    receipt['stdout'] = action_peer.fingerprint(b'{}\n')
        row['differences'] = evidence.delta(row['node'], row['rust'])
        yield change, changed


class HostAdd(unittest.TestCase):
    def test_joint_changes_fail_both_reviews(self):
        for version in review.VERSIONS:
            rows = host_rows(version)
            check_hosts(version, rows)
            for change, changed in mutations(rows):
                for verify in (host_actions.blocked, check_hosts):
                    with self.subTest(version=version, change=change, check=verify.__name__), self.assertRaises(ValueError):
                        verify(version, changed)

    def test_peer_metadata_cannot_redefine_the_reviewed_contract(self):
        for version in review.VERSIONS:
            rows = host_rows(version)
            # Mutate the peer fixture and all dependent frames, keeping CLI args unchanged.
            with patch.dict(host_peer.METADATA, keep=1):
                for row in rows[:5]:
                    for side in ('node', 'rust'):
                        row[side]['trace'] = action_peer.contract(version, row, side)
                        if row[side]['exit'] == 0:
                            row[side]['stdout'] = action_peer.fingerprint(action_peer.encode(host_peer.added()))
                    row['differences'] = evidence.delta(row['node'], row['rust'])
                for verify in (host_actions.blocked, check_hosts):
                    with self.subTest(version=version, check=verify.__name__), self.assertRaises(ValueError):
                        verify(version, rows)
