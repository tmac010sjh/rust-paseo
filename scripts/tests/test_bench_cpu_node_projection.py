"""The offline Node projection check must not conflate delivery and row count."""

import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bench_daemon_cpu_node_projection import projection_evidence


class ProjectionTests(unittest.TestCase):
    def setUp(self):
        self.data = dict(in_memory=True, durable=False, registry=True, agents={
            str(i): dict(after_prompt=4, ids=4, valid=4, text='private') for i in range(10)})
        self.tail = dict(provider_sources_stopped=True, final_source_emitted=dict.fromkeys(self.data['agents'], 4))

    def test_redacted_match_uses_every_agent(self):
        summary = projection_evidence(self.data, self.tail)
        self.assertTrue(summary['every_source_matches'])
        self.assertNotIn('private', json.dumps(summary))
        for key in ('ids', 'valid', 'after_prompt'):
            with self.subTest(key=key):
                self.data['agents']['9'][key] -= 1
                self.assertFalse(projection_evidence(self.data, self.tail)['every_source_matches'])
                self.data['agents']['9'][key] += 1

    def test_requires_stopped_sources_and_complete_evidence(self):
        self.tail['provider_sources_stopped'] = False
        self.assertFalse(projection_evidence(self.data, self.tail)['every_source_matches'])
        self.tail['provider_sources_stopped'] = True
        self.data['agents'].pop('2')
        result = projection_evidence(self.data, self.tail)
        self.assertFalse(result['every_source_matches'])
        self.assertIsNone(result['by_agent']['2']['valid'])

    def test_untrusted_counts_cannot_be_published(self):
        for value in (True, 'private', -1, 1.5):
            self.data['agents']['3']['valid'] = value
            with self.assertRaises(ValueError):
                projection_evidence(self.data, self.tail)
