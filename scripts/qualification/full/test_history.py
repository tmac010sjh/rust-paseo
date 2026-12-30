"""Public history discovery must not mask missing or changed source files."""
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from product import review_history
from runtime import CAT, ROOT


class HistoryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.docs = self.root / 'docs/prd'
        self.docs.mkdir(parents=True)
        (self.root / CAT).mkdir(parents=True)
        for name in ('history.json', 'archived-sources.json'):
            shutil.copyfile(ROOT / CAT / name, self.root / CAT / name)
        self.archive = self.root / CAT / 'archived-sources.json'
        self.public = self.docs / 'bug-20261218-7ac681.md'
        shutil.copyfile(ROOT / 'docs/prd' / self.public.name, self.public)
        self.private = self.docs / next(iter(json.loads(self.archive.read_bytes())))

    def test_public_document_remains_required(self):
        self.assertFalse(review_history(self.root).failure)
        self.public.unlink()
        self.assertEqual(review_history(self.root).failure, 'historical_prd_drift')

    def test_present_source_overrides_archived_fingerprint(self):
        self.private.write_text('changed')
        self.assertEqual(review_history(self.root).failure, 'historical_prd_drift')
        self.private.unlink()
        self.private.symlink_to(self.public)
        self.assertEqual(review_history(self.root).failure, 'invalid_historical_source')

    def test_missing_or_edited_archive_fails_closed(self):
        self.archive.write_text('{}')
        self.assertEqual(review_history(self.root).failure, 'history_unavailable')
        self.archive.unlink()
        self.assertEqual(review_history(self.root).failure, 'history_unavailable')
