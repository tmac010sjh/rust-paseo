"""Separate a host manager's downstream traffic from its replies to the caller."""
import unittest

from scripts.product_cases.extensions import audit, inventory, ledger, profiles

ROUTES = {'hosts.link.open.request', 'hosts.link.ack.request', 'hosts.route.open.request',
          'hosts.route.frame.request', 'hosts.route.close.request'}
SENT = ROUTES - {'hosts.link.ack.request', 'hosts.route.open.request'}
REPLIES = {'hosts.changed', 'hosts.link.open.response', 'hosts.route.open.response',
           'hosts.route.frame', 'hosts.route.closed'}
FRAMES = {'ws.in:hello', 'ws.in:ping', 'ws.in:session'}


class HostFrames(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rust = inventory.rust_sources()

    def test_channel_requests_include_ack_close_and_data(self):
        routes = {name for kind, name in self.rust if kind == 'route'}
        events = {name for kind, name in self.rust if kind == 'emit'}
        for name in sorted(ROUTES):
            with self.subTest(name=name):
                self.assertIn(name, routes)
        for name in REPLIES:
            self.assertIn(name, events)
            self.assertNotIn(name, routes)

    def test_client_frames_are_not_server_events(self):
        events = {name for kind, name in self.rust if kind == 'emit'}
        self.assertFalse(events & (SENT | {'hello', 'ping'}))
        self.assertEqual({name for kind, name in self.rust if kind == 'host-send'},
                         FRAMES | {'session.in:' + name for name in SENT})

    def test_two_oracles_bind_the_exact_wire_layer(self):
        frozen = audit.registrations()
        for version, profile in profiles.profiles()[0].items():
            node = inventory.node_sources(profile)
            with self.subTest(version=version):
                self.assertEqual({n for k, n in node if k == 'host-send'},
                                 FRAMES | {'session.in:' + name for name in ROUTES})
                groups = inventory.freeze(node, self.rust)
                for surface in ('route', 'emit', 'host-send'):
                    ledger.verify(frozen[version]['groups'][surface], groups[surface])
                rows = ledger.details(profile, version, node, self.rust, groups)
                prefix = '' if version == profiles.VERSION else 'legacy:'
                for row in rows:
                    if row['surface'] == 'host-send':
                        self.assertEqual(row['anchor'], prefix + 'ws:' + row['position'])
                        self.assertEqual(row['direction'], 'node_only' if row['position'] in
                                         {'session.in:hosts.link.ack.request',
                                          'session.in:hosts.route.open.request'} else 'shared')
                        self.assertEqual(row['decision'], 'pending' if row['direction'] == 'node_only'
                                         else 'unverified')

    def test_direction_and_unknown_messages_are_not_filtered_by_name(self):
        source = (inventory.DAEMON / 'hosts.rs').read_text().split('#[cfg(test)]')[0]
        current = inventory.host_literals(source)
        changes = [
            ('"type":"ping"', '"type":"surprise"', ('host-send', 'ws.in:surprise')),
            ('"type":"hosts.link.open.request"', '"type":"ping"', ('host-send', 'session.in:ping')),
            ('"hosts.route.frame",', '"hosts.link.open.request",', ('emit', 'hosts.link.open.request')),
            ('"hosts.link.ack.request" =>', '"unexpected" =>', ('route', 'unexpected')),
        ]
        for before, after, key in changes:
            with self.subTest(key=key):
                self.assertEqual(source.count(before), 1)
                changed = inventory.host_literals(source.replace(before, after))
                self.assertIn(key, changed)
                self.assertNotIn(key, current)
                with self.assertRaisesRegex(ValueError, key[0]):
                    inventory.verify(inventory.freeze(current, current), current, changed)
