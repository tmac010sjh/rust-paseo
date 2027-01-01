"""Recheck CLI host errors and persistence on real, isolated installations."""
from copy import deepcopy
import json
import os
import unittest

from scripts.artifact_pin.pin import pinned_cli
from scripts.product_cases.extensions import claims, profiles, review
import cli_host
import cli_list
import process
from cli_config import encode, fingerprint


def check_cli_history(version, dual, sources):
    """Recount from public rows without the collector's expected rows or summary."""
    run = profiles.run
    legacy = version == profiles.LEGACY_VERSION
    if (version not in review.VERSIONS or dual['upstream_version'] != version
            or dual['snapshot_sha256'] != (run.LEGACY_SHA256 if legacy else run.SNAPSHOT_SHA256)):
        raise ValueError('wrong host history version')
    cases = [c for c in cli_list.list_cases(legacy=legacy) if c['journey'] == cli_host.JOURNEY]
    rows = [r for r in dual['results'] if r.get('journey') == cli_host.JOURNEY]
    by_id = {r['case_id']: r for r in rows}
    if len(rows) != 14 or len(by_id) != 14 or by_id.keys() != {c['case_id'] for c in cases}:
        raise ValueError('incomplete CLI host history')
    ordered = run.dispatch.checked_batch(cases, [by_id[c['case_id']] for c in cases])
    cli_list.check_list_history(cases, ordered)
    output, disk = [], []
    mismatch = False
    for step, (case, row) in enumerate(zip(cases, ordered, strict=True), 1):
        node, rust = row['node'], row['rust']
        delta = run.differences(node, rust, case)
        if (not node['assertion_ok'] or delta != row['differences']
                or row['status'] != ('different' if delta else 'matched')):
            raise ValueError('incorrect host CLI verdict')
        mismatch |= bool(delta)
        # Reconstruct Rust output from the Node bytes and the exact four refusals.
        code, out, err = cli_host.streams(case)
        if step in (3, 8):
            reason = {3: "'broken' for '--meta <META>': expected key=value",
                      8: "'=bad' for '--meta <META>': key must not be empty"}[step]
            code = 2
            err = f"error: invalid value {reason}\n\nFor more information, try '--help'.\n".encode()
        elif step in (4, 13):
            err = encode({'error': {'code': 'host_unknown', 'message': 'Unknown host registration'}})
        elif step != 14:
            if out.count(b'"id": "local"') != 1:
                raise ValueError('missing Node source')
            out = out.replace(b'"id": "local"', b'"id": "owner"')
            output.append(row['case_id'])
        streams = rust['exit_code'], rust['stdout_sha256'], rust['stderr_sha256']
        if streams != (code, fingerprint(out), fingerprint(err)):
            raise ValueError('incorrect host CLI streams')
        if (rust['client_before'], rust['client_after'], rust['client_change']) != ('absent', 'absent', 'same'):
            raise ValueError('unexpected client file')
        if (rust['change'] != ('replaced' if step in (5, 6, 9, 10, 12) else 'same')
                or rust['disk_mode'] != 0o600 or not all(rust[key] is True for key in
                    ('no_staging', 'config_unchanged', 'cwd_unchanged', 'fallback_unchanged'))):
            raise ValueError('unexpected host file side effect')
        checksum, label = node['disk_sha256'], node['disk_value']
        if 5 <= step <= 11:
            host, = json.loads(cli_host.contents(case['after']))
            host['source']['id'] = 'owner'
            fields = list(host)
            fields.insert(2, fields.pop(fields.index('connection')))
            raw = json.dumps([{k: host[k] for k in fields}], ensure_ascii=False, separators=(',', ':'))
            checksum, label = fingerprint(raw.encode()), 'other'
            disk.append(row['case_id'])
        if (rust['disk_sha256'], rust['disk_value']) != (checksum, label):
            raise ValueError('unexpected persisted directory')
    if sources != dict(output=output, disk=disk):
        raise ValueError('detached host source differences')
    return mismatch


def changes(rows):
    for step in (3, 4, 8, 13):
        yield f'error-{step}', {step: dict(stderr_sha256=profiles.catalog.digest('other error'))}
        yield f'exit-{step}', {step: dict(exit_code=3)}
    yield 'rejection-output', {8: dict(stdout_sha256=rows[6]['rust']['stdout_sha256'])}
    yield 'success-error', {7: dict(stderr_sha256=rows[7]['rust']['stderr_sha256'])}
    yield 'client-created', {1: dict(client_after='invalid', client_change='created'),
                             2: dict(client_before='invalid', client_change='removed')}
    yield 'retry-skipped', {6: dict(change='same')}
    yield 'retry-in-place', {6: dict(change='modified')}
    yield 'retry-permissions', {5: dict(disk_mode=0o644), 6: dict(before_mode=0o644)}
    yield 'rejection-write', {8: dict(change='replaced')}
    for key in ('no_staging', 'config_unchanged', 'cwd_unchanged', 'fallback_unchanged'):
        yield key, {6: {key: False}}


@unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
class HostHistory(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.batches = {}
        with pinned_cli(os.environ['RP13L_TEST_CLI']) as cli:
            for version in review.VERSIONS:
                legacy = version == profiles.LEGACY_VERSION
                folder = profiles.CATALOG / 'legacy' if legacy else profiles.CATALOG
                snapshot = folder / 'snapshot.json'
                oracle, _ = profiles.verify_sources(profiles.read(snapshot), legacy=legacy)
                cases = [c for c in cli_list.list_cases(legacy=legacy) if c['journey'] == cli_host.JOURNEY]
                rows = profiles.run.run_cli_list(cases, cli.path, oracle)
                cli_list.check_list_history(cases, rows)
                cls.batches[version] = cases, dict(upstream_version=version, results=rows, case_count=len(rows),
                                                   snapshot_sha256=profiles.file_hash(snapshot))

    def test_recomputed_public_differences_do_not_hide_changed_errors_or_side_effects(self):
        for version, (cases, dual) in self.batches.items():
            sources = claims.host_source_differences(version, dual)
            self.assertTrue(check_cli_history(version, dual, sources))
            for name, edits in changes(dual['results']):
                changed = deepcopy(dual)
                rows = changed['results']
                for step, patch in edits.items():
                    row = rows[step-1]
                    rows[step-1] = process.result(cases[step-1], row['node'], dict(row['rust'], **patch))
                cli_list.check_list_history(cases, rows)
                with self.subTest(version=version, change=name), self.assertRaises(ValueError):
                    claims.host_source_differences(version, changed)
                with self.subTest(version=version, recount=name), self.assertRaises(ValueError):
                    check_cli_history(version, changed, sources)

    def test_order_and_source_attribution(self):
        for version, (_, dual) in self.batches.items():
            other, = [d for v, (_, d) in self.batches.items() if v != version]
            rows = dual['results']
            grouped = dict(dual, results=sorted(rows, key=lambda r: r['behavior_id']))
            sources = claims.host_source_differences(version, grouped)
            self.assertTrue(check_cli_history(version, grouped, sources))
            with self.assertRaises(ValueError):
                check_cli_history(version, grouped, dict(sources, disk=sources['output']))
            for invalid in (rows[:-1], rows[1:] + [rows[-1]], other['results']):
                altered = dict(dual, results=invalid, case_count=len(invalid))
                with self.assertRaises(ValueError):
                    claims.host_source_differences(version, altered)
                with self.assertRaises(ValueError):
                    check_cli_history(version, altered, sources)
