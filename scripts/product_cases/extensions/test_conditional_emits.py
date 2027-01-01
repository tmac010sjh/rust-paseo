"""Independently audit conditional reply names without granting behavior parity."""
import os
import re
import unittest

from scripts.artifact_pin.pin import pinned_cli
from scripts.product_cases.extensions import audit, inventory, profiles, sdk_events

# Reviewed branch order, including the third arm in git_routes. A source lead is
# not an execution witness. Keep this independent of the pinned literal scanner.
SITES = {
    'dispatch.rs': [('agent.queue.withdraw.response', 'agent.queue.promote.response'),
                    ('fetch_workspaces_response', 'fetch_agents_response')],
    'git_routes.rs': [('checkout.commits.file_diff.response', 'subscribe_checkout_diff_response',
                       'checkout.diff.get.response')],
    'provider_catalog.rs': [('list_provider_models_response', 'list_provider_modes_response'),
                            ('list_provider_features_response', 'provider.controls.list.response')],
    'terminal_collections.rs': [('terminals_changed', 'list_terminals_response')],
}


def branches(text):
    """Only accept literal results in the tag argument, never the predicate or payload."""
    start = r'\b(?:message|reply)\s*\(\s*(?=if\b)'
    arm = r'\{\s*"([\w./-]+)"\s*\}'
    chain = re.compile(r'(?:if\s+[^{};]+' + arm + r'\s*else\s*)+' + arm + r'\s*,')
    for site in re.finditer(start, text):
        match = chain.match(text, site.end())
        if not match:
            raise ValueError('unreviewed conditional reply')
        yield tuple(re.findall(arm, match[0]))


def sources():
    sites = {}
    for path in sorted(inventory.DAEMON.rglob('*.rs')):
        if 'tests' in path.parts or path.stem.endswith(('tests', '_bench')):
            continue
        if found := list(branches(path.read_text())):
            sites[str(path.relative_to(inventory.DAEMON))] = found
    return sites


class ConditionalReplies(unittest.TestCase):
    def test_scanner_covers_each_reviewed_site(self):
        for path, groups in SITES.items():
            leads = inventory.literals((inventory.DAEMON / path).read_text())
            emitted = {tag for kind, tag in leads if kind == 'emit'}
            for group in groups:
                with self.subTest(path=path, replies=group):
                    self.assertFalse(set(group) - emitted)

    def test_reviewed_branches(self):
        self.assertEqual(sources(), SITES)
        code = '''
            reply(if kind == "list_request" { "list_response" }
                  else if legacy { "legacy.response" } else { "new/response" }, payload);
            message(if changed { "delta" } else { "snapshot" }, json!({"note": "other"}));
            reply("fixed", if choice { "not.a.tag" } else { "also.not.a.tag" });
        '''
        expected = [('list_response', 'legacy.response', 'new/response'), ('delta', 'snapshot')]
        self.assertEqual(list(branches(code)), expected)
        for pair in expected:
            for tag in pair:
                with self.subTest(branch=tag):
                    self.assertNotEqual(list(branches(code.replace(tag, 'unexpected.event'))), expected)
        with self.assertRaisesRegex(ValueError, 'unreviewed'):
            list(branches(code.replace('"legacy.response"', 'dynamic_tag()')))

    @unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
    def test_observed_directory_responses_have_rust_emitters(self):
        plans, _ = profiles.profiles()
        sites = sources()
        self.assertEqual(sites, SITES)
        found = {tag for groups in sites.values() for group in groups for tag in group}
        rust = inventory.rust_sources()
        self.assertFalse({name for name in found if ('emit', name) not in rust})
        frozen = audit.registrations()
        with pinned_cli(os.environ['RP13L_TEST_CLI']) as cli:
            for version, profile in plans.items():
                node = inventory.node_sources(profile)
                shared = {name for name in found if ('emit', name) in node}
                only_rust = set() if version == profiles.VERSION else {
                    'agent.queue.withdraw.response', 'agent.queue.promote.response'}
                self.assertEqual(found - shared, only_rust)
                group = frozen[version]['groups']['emit']
                self.assertEqual(found.intersection(group['shared']), shared)
                self.assertEqual(found.intersection(group['rust_only']), only_rust)
                cases = [c for c in sdk_events.contract(version) if c.get('journey') == 'workspace-title'
                         or c['scenario'] in ('empty-agents', 'empty-terminals')]
                self.assertEqual(len(cases), 14)
                rows = profiles.run.run_sdk(cases, cli.path, profile['oracle'])
                profiles.run.dispatch.checked_batch(cases, rows)
                seen = []
                for case, row in zip(cases, rows, strict=True):
                    if case['method'] not in ('fetchAgents', 'fetchWorkspaces', 'listTerminals'):
                        continue
                    (request, reply), = case['exchanges']
                    self.assertIn(reply, shared)
                    seen.append(reply)
                    for side in ('node', 'rust'):
                        self.assertEqual(row[side]['sequence'], ['in:' + request, 'out:' + reply])
                    print(row['case_id'], reply, row['status'], row['differences'], flush=True)
                self.assertCountEqual(seen, ['fetch_agents_response', 'list_terminals_response',
                                             *['fetch_workspaces_response'] * 6])
