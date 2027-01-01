"""Registering a historical replay must not turn it into execution evidence."""
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch

from scripts.product_cases.extensions import audit, ledger, profiles
from scripts.product_cases.extensions.test_pending import pending_rows

WAIT = 'bug-20261221-08e96c.md'
REPLAYS = {
    'bug-20261216-138852.md': ('stop', 'bound-stop-control-and-confirm-reaping'),
    WAIT: ('wait', 'report-progress-during-long-quiet-round'),
    'bug-20261221-2e3513.md': ('send', 'use-shared-admission-without-per-pi-quota'),
    'bug-20261222-3205ac.md': ('send', 'release-idle-timeline-writers-and-descriptors'),
    'bug-20261222-450237.md': ('send', 'bound-claude-first-turn-timeout-retries'),
    'bug-20261222-472617.md': ('send', 'reap-provider-after-handshake-timeout'),
    'bug-20261222-4f0864.md': ('inspect', 'refresh-reachability-after-restart'),
}


def history_indexes():
    reviewed, pending, snapshots = profiles.history_inputs()
    indexes = {}
    for version, snapshot in snapshots.items():
        legacy = version == profiles.LEGACY_VERSION
        cases = profiles.read_pinned('legacy-cases.json' if legacy else 'cases.json', snapshot)
        tree = profiles.read_pinned('legacy/cli-tree.json' if legacy else 'cli-tree.json', snapshot)
        plan = profiles.catalog.compile_plan(cases, tree, version=version)
        indexes[legacy] = {row['behavior_id']: row for row in plan}
    return reviewed, pending, indexes


def substitutions(sources):
    pending = {name: sources[name] for name in REPLAYS}
    other = 'bug-20261216-2f9261.md'
    for name in REPLAYS:
        changed = pending.copy()
        del changed[name]
        changed[other] = sources[other]
        yield name, changed


class PublicHistory(unittest.TestCase):
    """Exercise the real source loader with only the files in a public checkout."""

    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        docs = root / 'docs/prd'
        docs.mkdir(parents=True)
        catalog = root / 'catalog'
        catalog.mkdir()
        self.public = docs / 'bug-20261218-7ac681.md'
        self.wait = docs / WAIT
        self.archive = catalog / 'archived-sources.json'
        shutil.copyfile(profiles.regressions.PRDS / self.public.name, self.public)
        shutil.copyfile(profiles.CATALOG / self.archive.name, self.archive)
        self.reviewed = profiles.read(profiles.CATALOG / 'history.json')
        self.enterContext(patch.object(profiles.regressions, 'PRDS', docs))
        self.enterContext(patch.object(profiles.regressions, 'CATALOG', catalog))

    def check(self):
        return profiles.check_incidents(self.reviewed, profiles.regressions.sources())

    def test_index_only_history_keeps_all_seven_replays_pending(self):
        self.assertEqual(self.check(), {name: self.reviewed['sources_sha256'][name] for name in REPLAYS})
        self.public.unlink()
        with self.assertRaises(ValueError):
            self.check()

    def test_archive_member_cannot_replace_a_pending_replay(self):
        folder = self.archive.parent
        path = folder / 'incidents.json'
        shutil.copyfile(profiles.HERE / path.name, path)
        with patch.object(profiles, 'HERE', folder):
            self.assertEqual(self.check().keys(), REPLAYS.keys())
            for name, changed in substitutions(self.reviewed['sources_sha256']):
                profiles.run.write_report(path, changed)
                with self.subTest(source=name), self.assertRaisesRegex(ValueError, 'incident'):
                    self.check()
            path.unlink()
            with self.assertRaisesRegex(ValueError, 'incident'):
                self.check()
            path.symlink_to(self.archive)
            with self.assertRaisesRegex(ValueError, 'incident'):
                self.check()

    def test_mounted_addendum_and_invalid_links_cannot_fall_back(self):
        self.wait.write_bytes(b'changed')
        with self.assertRaises(ValueError):
            self.check()
        self.wait.unlink()
        self.wait.symlink_to(self.wait.with_suffix('.missing'))
        with self.assertRaises(ValueError):
            self.check()

    def test_missing_or_replaced_archive_cannot_supply_evidence(self):
        self.archive.write_bytes(b'{}')
        with self.assertRaises(ValueError):
            self.check()
        self.archive.unlink()
        with self.assertRaises(ValueError):
            self.check()


class Incidents(unittest.TestCase):
    def copy_catalog(self):
        catalog = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (catalog / 'legacy').mkdir()
        for name in ('cases.json', 'legacy-cases.json', 'cli-tree.json', 'legacy/cli-tree.json',
                     'history.json', 'snapshot.json', 'legacy/snapshot.json'):
            shutil.copyfile(profiles.CATALOG / name, catalog / name)
        return catalog

    def test_history_indexes_require_both_reviewed_snapshots(self):
        for name, label in (('snapshot.json', 'catalog'), ('legacy/snapshot.json', 'legacy')):
            catalog = self.copy_catalog()
            changed = profiles.read(catalog / name)
            del changed['files']['history.json']
            profiles.run.write_report(catalog / name, changed)
            with (self.subTest(snapshot=name), patch.object(profiles, 'CATALOG', catalog),
                  self.assertRaisesRegex(ValueError, f'^unreviewed {label} snapshot$')):
                history_indexes()

    def test_restoring_history_after_read_cannot_validate_an_unpinned_input(self):
        catalog = self.copy_catalog()
        history = catalog / 'history.json'
        approved = history.read_bytes()
        # Preserve the canonical assignments but change the bytes covered by both snapshots.
        history.write_bytes(approved + b' ')
        read_bytes = Path.read_bytes

        def restore_after_read(path):
            data = read_bytes(path)
            if path == history:
                history.write_bytes(approved)
            return data

        with patch.object(profiles, 'CATALOG', catalog):
            with (patch.object(Path, 'read_bytes', restore_after_read),
                  self.assertRaisesRegex(ValueError, r'^stale source snapshot: history\.json$')):
                history_indexes()
            reviewed, pending, indexes = history_indexes()
            self.assertEqual(len(reviewed['regressions']), 39)
            self.assertEqual(pending.keys(), REPLAYS.keys())
            self.assertEqual(indexes.keys(), {False, True})

    def test_history_indexes_use_the_bytes_checked_against_each_snapshot(self):
        catalog = self.copy_catalog()
        original = profiles.CATALOG
        files = ('cases.json', 'cli-tree.json', 'legacy-cases.json', 'legacy/cli-tree.json')
        expected = history_indexes()
        read_bytes = Path.read_bytes

        def replace_after_read(path):
            data = read_bytes(path)
            if path in inputs:
                path.write_bytes(b'{}')
            return data

        inputs = {catalog / name for name in files}
        with patch.object(profiles, 'CATALOG', catalog):
            with patch.object(Path, 'read_bytes', replace_after_read):
                self.assertEqual(history_indexes(), expected)
            for name in files:
                with self.subTest(name=name), self.assertRaisesRegex(ValueError, 'stale source snapshot: ' + name):
                    history_indexes()
                shutil.copyfile(original / name, catalog / name)
            self.assertEqual(history_indexes(), expected)

    def test_all_reviewed_assignments_and_public_source_are_bound(self):
        reviewed, pending, indexes = history_indexes()
        sources = profiles.regressions.sources()
        # A stale input would reject every mutation for the same unrelated reason.
        self.assertEqual(pending.keys(), REPLAYS.keys())
        rows = reviewed['regressions']
        for legacy, prefix, tag in ((False, '', 'v021'), (True, 'legacy:', 'v0182')):
            history = profiles.regressions.history_plan(reviewed, sources, indexes[legacy], legacy=legacy)
            self.assertEqual({item['source'] for item in history}, sources.keys())
            self.assertEqual(sum(len(item['pending_case_ids']) for item in history), 42)
            for item, (name, domain, command, *steps) in zip(history, rows, strict=True):
                # PRD filenames can have a descriptive suffix after the date and short ID.
                date, short_id, *_ = name.split('-')
                bug = f'bug-{date}-{short_id}'
                self.assertEqual(item['source'], f'bug-{name}.md')
                self.assertEqual(item['behavior_id'], prefix + 'history:' + bug)
                self.assertEqual(item['domain'], domain)
                self.assertEqual(item['anchor'], prefix + 'cli:' + command)
                self.assertEqual(item['unimplemented'], ['replay:' + step for step in steps])
                self.assertEqual(list(item['pending_case_ids'].items()), [
                    ('replay:' + step, f'rp13b.{domain}.history.{bug}.{step}.{tag}.r1') for step in steps])
                self.assertEqual(item['cases'], [])
        first, *rest = rows
        self.assertEqual(first[:3], ['20261216-047d08-agent-recovery', 'agents', 'inspect'])
        self.assertEqual(len(first[3:]), 2)
        for change in ([*first[:2], 'logs', *first[3:]], [*first[:3], *reversed(first[3:])],
                       first[:-1], [*first, 'extra']):
            with self.subTest(row=change), self.assertRaisesRegex(ValueError, 'historical replay assignments'):
                profiles.check_incidents(dict(reviewed, regressions=[change, *rest]), sources)
        with self.subTest(change='unknown-field'), self.assertRaisesRegex(ValueError, 'historical replay assignments'):
            profiles.check_incidents(dict(reviewed, skipped=[]), sources)
        public = 'bug-20261218-7ac681.md'
        changed = {**sources, public: 'a' * 64}
        with self.subTest(change='public-repin'), self.assertRaisesRegex(ValueError, 'source pins'):
            profiles.check_incidents(dict(reviewed, sources_sha256=changed), changed)

    def test_source_pins_cannot_hide_changed_replay_assignments(self):
        reviewed = profiles.read(profiles.CATALOG / 'history.json')
        sources = profiles.regressions.sources()
        rows = reviewed['regressions']
        with self.subTest(change='versions'), self.assertRaises(ValueError):
            profiles.check_incidents(dict(reviewed, versions=reviewed['versions'][::-1]), sources)
        with self.subTest(change='order'), self.assertRaises(ValueError):
            profiles.check_incidents(dict(reviewed, regressions=rows[::-1]), sources)
        for source, (command, step) in REPLAYS.items():
            name = source.removeprefix('bug-').removesuffix('.md')
            i = rows.index([name, 'agents', command, step])
            for change in ([name], [name, 'projects', command, step],
                           [name, 'agents', 'logs', step], [name, 'agents', command, step + '-other'],
                           [*rows[i], 'extra']):
                altered = [*rows[:i], change, *rows[i+1:]]
                with self.subTest(source=source, change=change), self.assertRaises(ValueError):
                    profiles.check_incidents(dict(reviewed, regressions=altered), sources)

    def test_old_catalog_reports_the_same_six_missing_sources_in_both_plans(self):
        reviewed, _, indexes = history_indexes()
        sources = profiles.regressions.sources()
        six = set(REPLAYS) - {WAIT}
        old = dict(reviewed, regressions=[r for r in reviewed['regressions'] if 'bug-' + r[0] + '.md' not in six],
                   sources_sha256={k: v for k, v in reviewed['sources_sha256'].items() if k not in six})
        for legacy, index in indexes.items():
            with self.subTest(legacy=legacy):
                history = profiles.regressions.history_plan(reviewed, sources, index, legacy=legacy)
                self.assertEqual({item['source'] for item in history}, sources.keys())
                with self.assertRaises(ValueError) as caught:
                    profiles.regressions.history_plan(old, sources, index, legacy=legacy)
                self.assertEqual(str(caught.exception), f'historical PRD drift: new={sorted(six)}, missing=[]')
        catalog = self.copy_catalog()
        profiles.run.write_report(catalog / 'history.json', old)
        with patch.object(profiles, 'CATALOG', catalog), self.assertRaises(ValueError) as caught:
            profiles.history_inputs()
        self.assertIn(f'unregistered={sorted(six)}', str(caught.exception))

    def test_source_hashes_cannot_hide_missing_or_repeated_registrations(self):
        reviewed = profiles.read(profiles.CATALOG / 'history.json')
        sources = profiles.regressions.sources()
        rows = reviewed['regressions']
        six = set(REPLAYS) - {WAIT}
        old = [r for r in rows if 'bug-' + r[0] + '.md' not in six]
        self.assertEqual((len(rows), len(old)), (39, 33))
        self.assertEqual(profiles.check_incidents(reviewed, sources).keys(), REPLAYS.keys())
        for change, altered in (
                ('old-catalog', old),
                ('same-count', old + old[:6]),
                ('duplicate', rows + [rows[0]]),
                ('unknown', [['20990101-abcdef', *rows[0][1:]], *rows[1:]]),
                ('empty', [[], *rows[1:]]),
                ('missing', None)):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, 'historical registration'):
                profiles.check_incidents(dict(reviewed, regressions=altered), sources)

    def test_merged_sources_remain_blocking_without_rewriting_the_catalog(self):
        reviewed = profiles.read(profiles.CATALOG / 'history.json')
        before = profiles.catalog.digest(reviewed)
        sources = profiles.regressions.sources()
        self.assertEqual(len(sources), 39)
        self.assertEqual(reviewed['sources_sha256'], sources)
        pending = profiles.check_incidents(reviewed, sources)
        self.assertEqual(pending, {name: sources[name] for name in REPLAYS})
        self.assertEqual(profiles.catalog.digest(reviewed), before)

    def test_source_drift_and_joint_repin_are_rejected(self):
        reviewed = profiles.read(profiles.CATALOG / 'history.json')
        sources = profiles.regressions.sources()
        with self.assertRaises(ValueError):
            profiles.check_incidents(reviewed, {**sources, 'unexpected.md': 'b' * 64})
        for name in REPLAYS:
            missing = sources.copy()
            del missing[name]
            changed = {**sources, name: 'a' * 64}
            for pins, files in ((sources, missing), (missing, sources), (sources, changed),
                                (changed, changed), (missing, missing)):
                with self.subTest(source=name), self.assertRaises(ValueError):
                    profiles.check_incidents(dict(reviewed, sources_sha256=pins), files)

    def test_both_plans_keep_versioned_replays_open(self):
        plans, pending = profiles.profiles()
        self.assertEqual(pending.keys(), REPLAYS.keys())
        registrations = audit.registrations()
        expected_counts = {profiles.VERSION: 2914, profiles.LEGACY_VERSION: 2673}
        for version, prefix, tag in ((profiles.VERSION, '', 'v021'), (profiles.LEGACY_VERSION, 'legacy:', 'v0182')):
            plan = plans[version]['plan']
            rows = pending_rows(plan)
            # Check both reviewed tables independently of the last full behavior run.
            for key, actual, expected in (
                ('upstream', plans[version]['snapshot'], registrations[version]['upstream']),
                ('plan', ledger.digest(plan), registrations[version]['plan']),
                ('pending', ledger.digest(rows), ledger.PUBLIC_PENDING[version]),
            ):
                with self.subTest(version=version, field=key):
                    self.assertEqual(actual, expected)
            links = [dict(behavior_id=c['behavior_id'], case_id=c['case_id'], related=c.get('related', []))
                     for item in plan for c in item['cases']]
            self.assertEqual(ledger.digest(rows), ledger.digest(profiles.obligations.report(plan, links)))
            self.assertEqual(sum(len(r['pending_case_ids']) for r in rows), expected_counts[version])
            history = {r['source']: r for r in rows if 'source' in r}
            self.assertEqual(len(history), 39)
            self.assertEqual(sum(len(r['pending_case_ids']) for r in history.values()), 42)
            scheduled = set()
            for kind, key in (('dual', 'cases'), ('reference', 'reference_cases')):
                ids = [c['case_id'] for item in plan for c in item.get(key, ())]
                self.assertEqual((len(ids), ledger.digest(ids)), ledger.PUBLIC_ORDERS[version][kind])
                scheduled.update(ids)
            for name, (command, step) in REPLAYS.items():
                with self.subTest(version=version, source=name):
                    row = history[name]
                    bug = name.removesuffix('.md')
                    cid = f'rp13b.agents.history.{bug}.{step}.{tag}.r1'
                    self.assertEqual(row['behavior_id'], prefix + 'history:' + bug)
                    self.assertEqual(row['anchor'], prefix + 'cli:' + command)
                    self.assertEqual(row['unimplemented'], ['replay:' + step])
                    self.assertEqual(row['pending_case_ids'], {'replay:' + step: cid})
                    self.assertEqual(row['linked_case_ids'], [])
                    self.assertNotIn(cid, scheduled)
            # The verified plan must reject both a reassigned anchor and a false execution.
            wait, = [item for item in plan if item.get('source') == WAIT]
            retry, = [c for item in plan for c in item['cases'] if '.prompt-file-retry.' in c['case_id']]
            for patch in (dict(anchor=prefix + 'cli:send'), dict(cases=[retry])):
                with self.subTest(version=version, field=next(iter(patch))), self.assertRaises(ValueError):
                    profiles.run.select([dict(wait, **patch)], 'all', focused=True)
