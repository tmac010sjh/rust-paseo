"""The standalone SDK must not disappear behind the CLI's internal client."""
from copy import deepcopy
import unittest

from scripts.product_cases.extensions import audit, inventory, ledger, profiles, review


class RustSDK(unittest.TestCase):
    def test_independent_workspace_is_pinned(self):
        folder = profiles.ROOT / 'sdk/rust'
        expected = {'Cargo.toml', 'Cargo.lock', 'examples/status.rs'} | {
            str(p.relative_to(folder)) for p in (folder / 'src').rglob('*.rs')}
        self.assertEqual(set(ledger.inputs()['rust_sdk']), expected)

    def test_public_and_private_positions(self):
        for version in review.VERSIONS:
            groups = audit.registrations()[version]['groups']
            methods = set(groups['sdk-method']['rust_only'])
            self.assertTrue({'Client.rpc', 'Client.connect_watching', 'Events.recv',
                             'Config.with_password'} <= methods)
            self.assertFalse({'Request.new', 'Watch.route', 'Driver.run'} & methods)
            self.assertIn('Event.Reconnected', groups['sdk-variant']['rust_only'])
            self.assertIn('Config.event_capacity', groups['sdk-default']['rust_only'])
            self.assertIn('Config.connect_timeout', groups['sdk-field']['rust_only'])

    def test_signature_event_and_default_mutations(self):
        record = dict(commands=[], client=[], sdk=[
            ['method', 'Client.rpc', 'pub async fn rpc(&self)'],
            ['variant', 'Event.Gap', 'Gap(Gap)'],
            ['default', 'Config.max_in_flight', '128']])
        old = inventory.registration(record)
        frozen = inventory.freeze(old, old)
        for index, change in enumerate(['fn rpc()', 'Gap', '129']):
            mutated = deepcopy(record)
            mutated['sdk'][index][-1] = change
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, 'sdk-'):
                inventory.verify(frozen, old, inventory.registration(mutated))
