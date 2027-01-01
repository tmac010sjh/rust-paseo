"""The Rust SDK status example is a distinct client, separate from official JS actions."""
from copy import deepcopy
import os
from pathlib import Path
import unittest

from scripts.product_cases.extensions import build, evidence, ledger, profiles, review, rust_status


def status_rows(version):
    raw = ('{"running":true,"version":"' + version + '"}\n').encode()
    rows = []
    for label in ('first', 'retry', 'reopen'):
        node = rust_status.observe(raw, 0, True)
        rust = rust_status.observe(raw.replace(version.encode(), b'0.1.0'), 0, True)
        if label != 'first':
            node['shutdown_config_same'] = rust['shutdown_config_same'] = True
        rows.append(dict(case_id=evidence.case_id(version, 'rust-sdk.status.' + label),
                         node=node, rust=rust, differences=['stdout_sha256', 'version']))
    return rows


class Status(unittest.TestCase):
    def test_never_erase_version_or_missing_runtime(self):
        raw = b'{"running":true,"version":"0.21.0"}'
        one = rust_status.observe(raw, 0, True)
        for wrong in (raw.replace(b'true', b'1'), raw.replace(b'true', b'false'),
                      raw.replace(b'"0.21.0"', b'null'), raw[:-1] + b',"other":1}',
                      raw[:-1] + b',"running":true}'):
            with self.assertRaises(ValueError):
                rust_status.observe(wrong, 0, True)
        with self.assertRaises(ValueError):
            rust_status.observe(raw, 1, True)
        self.assertEqual(evidence.delta(one, rust_status.observe(raw.replace(b'21', b'22'), 0, True)),
                         ['stdout_sha256', 'version'])
        self.assertEqual(evidence.delta(one, rust_status.observe(raw, 0, False)), ['config_same'])

    def test_status_is_versioned_typed_and_ordered(self):
        for version in review.VERSIONS:
            rows = status_rows(version)
            self.assertTrue(rust_status.blocked(version, rows))
            for invalid in ([], rows[:2], rows[::-1], rows + rows[:1]):
                with self.assertRaises(ValueError):
                    rust_status.blocked(version, invalid)
            for change in ('status','version','digest','shutdown','differences'):
                mutated = deepcopy(rows)
                row = mutated[1]
                if change == 'status':
                    row['rust']['running'] = 1
                elif change == 'version':
                    row['node']['version'] = '9.9.9'
                elif change == 'digest':
                    row['rust']['stdout_sha256'] = 'a'*64
                elif change == 'shutdown':
                    del row['node']['shutdown_config_same']
                else:
                    row['differences'] = []
                with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                    rust_status.blocked(version, mutated)

    @unittest.skipUnless(os.environ.get('RP13L_STATUS_DIR'), 'requires staged Rust SDK status and CLI')
    def test_real_status_restart_and_mutations(self):
        folder = Path(os.environ['RP13L_STATUS_DIR']).resolve(strict=True)
        status, cli = folder / build.STATUS, folder / build.CLI
        hashes = {path: profiles.file_hash(path) for path in (status, cli)}
        plans, _ = profiles.profiles()
        for version, profile in plans.items():
            rows = rust_status.execute(version, profile, status, cli)
            with self.subTest(version=version):
                self.assertEqual([row['case_id'] for row in rows], rust_status.case_ids(version))
                for row in rows:
                    for peer in ('node', 'rust'):
                        self.assertIs(row[peer]['config_same'], True)
                        self.assertIs(row[peer].get('shutdown_config_same', True), True)
                ledger.verify(ledger.execution(status_rows(version)), ledger.execution(rows))
                self.assertTrue(rust_status.blocked(version, rows))
                altered = deepcopy(rows)
                altered[1]['rust']['version'] = '99.99.99'
                altered[1]['differences'] = evidence.delta(altered[1]['node'], altered[1]['rust'])
                for invalid in (altered, rows[:-1], rows[::-1]):
                    with self.assertRaises(ValueError):
                        rust_status.blocked(version, invalid)
                # Isolate the shutdown check from any existing version mismatch.
                control = [dict(row, rust=deepcopy(row['node']), differences=[]) for row in rows]
                self.assertFalse(rust_status.blocked(version, control))
                expected = ledger.execution(control)
                for side in ('node', 'rust'):
                    control[-1][side]['shutdown_config_same'] = False
                self.assertTrue(rust_status.blocked(version, control))
                with self.assertRaises(ValueError):
                    ledger.verify(expected, ledger.execution(control))
        self.assertEqual(hashes, {path: profiles.file_hash(path) for path in hashes})
