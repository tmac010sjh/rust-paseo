"""Cargo provenance must include the worktree and a successful, single build."""
import json
import unittest

from scripts.product_cases.extensions import build
from scripts.product_cases.extensions.profiles import ROOT


class Provenance(unittest.TestCase):
    def test_local_queue_for_both_wrapper_and_queue(self):
        env = build.queued_env()
        self.assertEqual(env.get('BUILD_FARM_ADMIN_LOCAL'), '1')
        self.assertEqual(env.get('RUST_PASEO_FORCE_LOCAL'), '1')
        self.assertEqual(env.get('RUST_PASEO_OFFLOAD'), '0')
        self.assertEqual(env.get('CARGO_INCREMENTAL'), '1')
        self.assertEqual(env.get('RUST_PASEO_ISOLATE_HEAVY_WORKTREES'), '0')

    def test_incomplete_or_wrong_source(self):
        name = 'rust-paseo'
        crate = ROOT / 'crates/paseo-cli'
        artifact = dict(reason='compiler-artifact', executable='/cache/' + name,
                        manifest_path=str(crate / 'Cargo.toml'),
                        target=dict(name=name, kind=['bin'], src_path=str(crate / 'src/main.rs')))
        end = dict(reason='build-finished', success=True)
        for lines in ([artifact], [artifact, dict(end, success=1)], [artifact, end, end],
                      [artifact, artifact, end], [dict(artifact, manifest_path='stale'), end],
                      [dict(artifact, target=dict(artifact['target'], src_path='/other/main.rs')), end]):
            with self.subTest(lines=lines), self.assertRaises(ValueError):
                build.artifact(name, [json.dumps(row) for row in lines])

    def test_only_workspace_registry_dependencies(self):
        package = dict(name='serde', version='1.0.229', source='registry+example', checksum='a'*64)
        helper = dict(name=build.HELPER, version='0.1.0', dependencies=['serde'])
        build.verify_packages([package], [helper, package])
        for rows in ([package], [helper], [helper, package, package],
                     [helper, dict(package, checksum='b'*64)], [helper, dict(package, version='1.0.228')],
                     [helper, dict(package, source='registry+other')], [helper, package, dict(name='paseo-cli')]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                build.verify_packages([package], rows)

    def test_joint_stream_requires_all_three_reviewed_products(self):
        targets = (build.CLI, build.DAEMON, build.TUI)
        rows = []
        for key in targets:
            folder, source = build.SOURCES[key]
            rows.append(json.dumps(dict(reason='compiler-artifact', executable='/cache/' + key,
                manifest_path=str(folder / 'Cargo.toml'), target=dict(name=key,
                kind=['example' if key == build.TUI else 'bin'], src_path=str(folder / source)))))
        end = json.dumps(dict(reason='build-finished', success=True))
        for key in targets:
            self.assertEqual(build.artifact(key, [*rows, end], joint=True).name, key)
        for invalid in (rows[1:], rows[:-1], rows + rows[:1]):
            with self.assertRaises(ValueError):
                build.artifact(build.DAEMON, [*invalid, end], joint=True)

    def test_status_is_an_example_in_the_standalone_workspace(self):
        artifact = dict(reason='compiler-artifact', executable='/cache/status',
                        manifest_path=str(build.SDK / 'Cargo.toml'),
                        target=dict(name='status', kind=['example'],
                                    src_path=str(build.SDK / 'examples/status.rs')))
        end = json.dumps(dict(reason='build-finished', success=True))
        self.assertEqual(build.artifact('status', [json.dumps(artifact), end]).name, 'status')
        for wrong in (dict(artifact, manifest_path=str(ROOT / 'Cargo.toml')),
                      dict(artifact, target=dict(artifact['target'], kind=['bin']))):
            with self.assertRaises(ValueError):
                build.artifact('status', [json.dumps(wrong), end])
