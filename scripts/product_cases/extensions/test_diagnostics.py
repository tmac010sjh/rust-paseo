"""A failed extensions run must remain diagnosable without publishing a draft."""
from contextlib import redirect_stderr
from io import StringIO
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts.product_cases.extensions import audit, ledger, profiles, regression
from scripts.product_cases.extensions import render_history


@unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
class Diagnostics(unittest.TestCase):
    def test_wrapped_public_rejection_keeps_locations_only(self):
        log = StringIO()
        cid = 'rp13b.extensions.cli.host.ls.render-default.r1'
        case, = [c for c in render_history.list_cases() if c[0]['case_id'] == cid]
        try:
            render_history.probe(os.environ['RP13L_TEST_CLI'], *case)
        except RuntimeError as exc:
            self.assertEqual(str(exc), 'Rust render exchange failed: ' + cid)
            self.assertIs(type(exc.__context__), ValueError)
            with redirect_stderr(log):
                self.assertEqual(audit.incomplete(profiles.VERSION + ' extensions', exc), 2)
        else:
            self.fail('expected public host list exchange failure')
        for kind in ('RuntimeError', 'ValueError'):
            self.assertRegex(log.getvalue(), rf'{kind} extension_lists\.py:[0-9]+')
        for value in ('Rust render exchange failed', cid, str(profiles.ROOT)):
            self.assertNotIn(value, log.getvalue())

    def test_same_failures_changed_stderr_keeps_field_digests(self):
        plans, _ = profiles.profiles()
        report = regression.execute(plans[profiles.VERSION]['plan'], os.environ['RP13L_TEST_CLI'])
        live = audit.observations()
        live[profiles.VERSION]['extensions'] = regression.fingerprint(report)
        with tempfile.TemporaryDirectory() as tmp, patch.object(audit, 'ROOT', Path(tmp)):
            audit.verify_observations(live, report)
            self.assertFalse(list(Path(tmp).iterdir()))
            # The public rejection checks for a nonempty error and a known substring.
            cid = 'rp13b.extensions.cli.doctor.unknown-option.r1'
            row = next(r for r in report['results'] if r['case_id'] == cid)
            row['stderr_sha256'] = ledger.digest('changed error details')
            del row['evidence_sha256']
            row['evidence_sha256'] = regression.digest(row)
            render_history.summarize(regression.reverse, report['inventory'], report['results'])
            live[profiles.VERSION]['extensions'] = regression.fingerprint(report)
            log = StringIO()
            with redirect_stderr(log), self.assertRaisesRegex(ValueError, 'unreviewed ledger drift'):
                audit.verify_observations(live, report)
            files = list(Path(tmp).rglob('extension-fields.json'))
            self.assertEqual(len(files), 1)
            path = files[0]
            self.assertIn(str(path.relative_to(tmp)), log.getvalue())
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertEqual(list(path.parent.iterdir()), [path])
            fields = profiles.read(path)
            self.assertEqual(list(fields), regression.case_ids())
            self.assertEqual(fields[cid][ledger.digest('stderr_sha256')], ledger.digest(row['stderr_sha256']))
            self.assertTrue(all(ledger.fingerprint(k) and ledger.fingerprint(v)
                                for record in fields.values() for k, v in record.items()))
            self.assertNotIn(row['stderr_sha256'], path.read_text() + log.getvalue())

            # A file in place of the output directory must not mask the drift.
            with patch.object(audit, 'ROOT', path), redirect_stderr(log), self.assertRaisesRegex(
                    ValueError, 'unreviewed ledger drift'):
                audit.verify_observations(live, report)
            self.assertIn('diagnostic unavailable', log.getvalue())
