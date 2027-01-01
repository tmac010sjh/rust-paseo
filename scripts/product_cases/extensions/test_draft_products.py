"""A draft must retain the exact five private executables after Cargo staging ends."""
from pathlib import Path
import tempfile
import unittest

from scripts.product_cases.extensions import audit, build, profiles, test_draft


class DraftProducts(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)
        self.revision = build.revision()
        self.products = {}
        for name, (crate, _) in build.SOURCES.items():
            source = self.folder / name
            source.write_bytes(name.encode())
            source.chmod(0o500)
            root = crate if name in (build.HELPER, build.STATUS) else profiles.ROOT
            meta = dict(source='queued', git_sha=self.revision, sha256=profiles.file_hash(source),
                        lock_sha256=profiles.file_hash(root / 'Cargo.lock'))
            self.products[name] = (source, meta)
        self.identities = {name: meta for name, (_, meta) in self.products.items()}

    def test_private_copies_survive_source_cleanup_and_cannot_be_overwritten(self):
        audit.retain_products(self.folder, self.products, self.revision)
        stage = self.folder / 'products'
        self.assertEqual(stage.stat().st_mode & 0o777, 0o700)
        with self.assertRaises(FileExistsError):
            audit.retain_products(self.folder, self.products, self.revision)
        for name, (source, _) in self.products.items():
            self.assertFalse(source.samefile(stage / name))
            source.unlink()
            self.assertEqual((stage / name).stat().st_mode & 0o777, 0o500)
        test_draft.check_products(stage, self.identities, self.revision)

    def test_invalid_batch_never_publishes_a_manifest(self):
        for field in ('missing', 'git_sha', 'source', 'sha256', 'lock_sha256'):
            batch = self.products.copy()
            path, metadata = batch.pop(build.STATUS)
            if field != 'missing':
                batch[build.STATUS] = (path, dict(metadata, **{field: 'wrong'}))
            with self.subTest(field=field), self.assertRaises(ValueError):
                audit.retain_products(self.folder, batch, self.revision)
            self.assertFalse((self.folder / 'products').exists())

    def test_recount_rejects_changed_permissions_even_when_bytes_match(self):
        audit.retain_products(self.folder, self.products, self.revision)
        stage = self.folder / 'products'
        for path, mode in ((stage, 0o755), (stage / 'manifest.json', 0o644),
                           (stage / build.CLI, 0o4500), (stage / build.STATUS, 0o700)):
            with self.subTest(name=path.name, mode=oct(mode)):
                original = path.stat().st_mode & 0o7777
                path.chmod(mode)
                try:
                    with self.assertRaises(ValueError):
                        test_draft.check_products(stage, self.identities, self.revision)
                finally:
                    path.chmod(original)
                test_draft.check_products(stage, self.identities, self.revision)

    def test_recount_rejects_non_file_manifest_before_reading(self):
        audit.retain_products(self.folder, self.products, self.revision)
        stage = self.folder / 'products'
        manifest = stage / 'manifest.json'
        manifest.unlink()
        manifest.mkdir(mode=0o600)
        with self.assertRaises(ValueError):
            test_draft.check_products(stage, self.identities, self.revision)

    def test_recount_rejects_replacement_or_mismatched_report(self):
        audit.retain_products(self.folder, self.products, self.revision)
        stage = self.folder / 'products'
        partial = self.identities.copy()
        del partial[build.CLI]
        with self.assertRaises(ValueError):
            test_draft.check_products(stage, partial, self.revision)
        copy = stage / build.CLI
        copy.unlink()
        copy.symlink_to(self.products[build.CLI][0])
        with self.assertRaises(ValueError):
            test_draft.check_products(stage, self.identities, self.revision)
        copy.unlink()
        copy.write_bytes(b'changed')
        copy.chmod(0o500)
        with self.assertRaises(ValueError):
            test_draft.check_products(stage, self.identities, self.revision)
