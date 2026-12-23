"""Offline mutations; the verifier additionally requires the real daemon run."""

import asyncio
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from metrics_contract.contract import ContractError, PREFIX
from ledger import ENDPOINTS, JSON_FIELDS, Ledger, Sample, SERIES, STABLE_PAIRS, parse, settle


def diagnostics():
    histogram = dict(boundsMs=[1, 5, 10, 25, 50, 100, 250, 1000],
                     buckets=[0] * 9, count=0, sumMs=0)
    return {
        "health": dict(schemaVersion=1, phase="ready", uptimeMs=10, activeSessions=0,
                       activeConnections=1, recoveredSessions=0, gcRemoved=0, logDropped=0),
        "runtime": dict(activeProviderProcesses=0, queueDepth=0, storageOperations=0,
                        requests=histogram, streamFirstByte=histogram.copy()),
        "process": dict(rssBytes=None, openFileDescriptors=None),
    }


class ContractTests(unittest.TestCase):
    def test_required_json(self):
        self.assertEqual(parse("/diagnostics", json.dumps(diagnostics())), Sample(0, 1, 0, 0))
        for name in JSON_FIELDS:
            doc = diagnostics()
            parent = doc
            *keys, key = name.split(".")
            for part in keys:
                parent = parent[part]
            parent[key] = None
            with self.assertRaisesRegex(ContractError, "missing_metric:" + name):
                parse("/diagnostics", json.dumps(doc))
            del parent[key]
            with self.assertRaisesRegex(ContractError, "missing_metric:" + name):
                parse("/diagnostics", json.dumps(doc))

    def test_missing_prometheus_even_at_idle(self):
        for name in SERIES:
            text = "".join(PREFIX + key + " 0\n" for key in SERIES if name != key)
            with self.assertRaisesRegex(ContractError, "missing_metric:" + PREFIX + name):
                parse("/metrics", text)

    def test_bad_fields(self):
        for bad in (None, False, -1, 1.0, "1", 2**64):
            doc = diagnostics()
            doc["health"]["activeSessions"] = bad
            with self.assertRaises(ContractError):
                parse("/diagnostics", json.dumps(doc))
        duplicate = '{"health":{},' + json.dumps(diagnostics())[1:]
        with self.assertRaisesRegex(ContractError, "diagnostics_json"):
            parse("/diagnostics", duplicate)

    def test_ledger_requires_real_transitions(self):
        book = Ledger()
        book.acknowledge("A", "hello")
        with self.assertRaisesRegex(ContractError, "duplicate_open"):
            book.acknowledge("A", "hello")
        book.acknowledge("A", "projects")
        book.acknowledge("A", "exit")
        for event in ("close", "clients"):
            with self.assertRaisesRegex(ContractError, "not_connected"):
                book.acknowledge("A", event)
        book.acknowledge("A", "hello")
        book.acknowledge("A", "clients")
        book.acknowledge("A", "close")
        self.assertEqual(book.expected(), Sample(0, 1, 2, 1))
        self.assertEqual((book.opened, book.closed, book.exited), (2, 1, 1))


class WindowTests(unittest.IsolatedAsyncioTestCase):
    async def test_stability_restarts_for_either_endpoint(self):
        book = Ledger()
        book.acknowledge("A", "hello")
        book.acknowledge("A", "clients")
        seen = []

        async def read(path):
            seen.append(path)
            return Sample(1, 3 if len(seen) == 4 else 2, 1, 0)

        point, row = await settle(book, Sample(0, 1, 0, 0), read, interval=0)
        self.assertEqual(seen, list(ENDPOINTS) * (STABLE_PAIRS + 2))
        self.assertEqual(point.ws, 1)
        self.assertEqual(row["delta"], {"requests": 1, "storage": 0})

    async def test_sampling_does_not_hide_leaks_or_create_rpcs(self):
        for sample, error in ((Sample(0, 0, 0, 0), "missing_sampler"),
                              (Sample(0, 2, 0, 0), "settle_timeout:.*connections"),
                              (Sample(1, 1, 0, 0), "settle_timeout:.*sessions"),
                              (Sample(0, 1, 1, 0), "overcount:requests"),
                              (Sample(0, 1, 0, 1), "overcount:storage")):
            async def read(path):
                return sample
            with self.assertRaisesRegex(ContractError, error):
                await settle(Ledger(), None, read, timeout=0.02)

    async def test_dropped_increment_and_reset(self):
        book = Ledger(requests=1, storage=1)

        async def read(path):
            return Sample(0, 1, 1, 0)

        with self.assertRaisesRegex(ContractError, "settle_timeout:.*storage"):
            await settle(book, Sample(0, 1, 0, 0), read, timeout=0.02)
        with self.assertRaisesRegex(ContractError, "regression:storage"):
            await settle(book, Sample(0, 1, 1, 1), read)

    async def test_stalled_scrape(self):
        async def read(path):
            await asyncio.Event().wait()
        with self.assertRaisesRegex(ContractError, "settle_timeout:/diagnostics"):
            await settle(Ledger(), None, read, timeout=0.02)


if __name__ == "__main__":
    unittest.main()
