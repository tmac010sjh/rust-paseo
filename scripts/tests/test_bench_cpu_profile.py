"""Offline perf call-stack capture regression. No host process is attached."""

import json
import importlib.util
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from benchlib import profile  # noqa: E402

PROFILE_CLI = SCRIPTS / 'bench_daemon_cpu_profile.py'
PROFILE_MODULE_SPEC = importlib.util.spec_from_file_location(
    'bench_daemon_cpu_profile', PROFILE_CLI)
PROFILE_MODULE = importlib.util.module_from_spec(PROFILE_MODULE_SPEC)
PROFILE_MODULE_SPEC.loader.exec_module(PROFILE_MODULE)

REPORT_WITH_SYMBOLS = """# To display the perf.data header info, please use --header/--header-only options.
#
#
# Total Lost Samples: 3
#
# Samples: 1K  of event 'cycles'
# Event count (approx.): 24265202688
#
# Overhead  Symbol                  Shared Object
# ........  ......................  ................
#
    91.24%  [.] tokio_worker_poll     paseo-daemon
     7.03%  [.] tracing_core_dispatch paseo-daemon
     1.06%  [.] serde_json_encode     paseo-daemon
     0.42%  [.] memcpy                libc.so.6
     0.05%  [k] 0xffffd14f1f8f96f8  [unknown]
     0.00%  [.] drop_in_place        paseo-daemon
"""

KERNEL_ONLY_REPORT = """# Total Lost Samples: 0
#
# Samples: 20  of event 'cycles'
#
# Overhead  Symbol                  Shared Object
# ........  ......................  ................
#
    38.05%  [k] 0xffffd14f1f44d36c  [unknown]
    36.30%  [k] 0xffffd14f1f4bfaa8  [unknown]
"""

NO_ROWS_REPORT = """# Total Lost Samples: 0
#
# Samples: 0  of event 'cycles'
#
# Overhead  Symbol                  Shared Object
# ........  ......................  ................
#
"""

NO_SAMPLES_REPORT = """perf: something odd happened
"""

RESTRICTED_STDERR = """WARNING: Kernel address maps (/proc/{kallsyms,modules}) are restricted,
check /proc/sys/kernel/kptr_restrict and /proc/sys/kernel/perf_event_paranoid.

Samples in kernel functions may not be resolved if a suitable vmlinux
file is not found in the buildid cache or in the vmlinux path.

Samples in kernel modules can't be resolved as well.
"""


class VersionTests(unittest.TestCase):
    def test_version_tuple_and_missing_version(self):
        self.assertEqual(profile.parse_version('perf version 7.0.14'), (7, 0, 14))
        self.assertEqual(profile.parse_version('perf version 6.8'), (6, 8))
        self.assertIsNone(profile.parse_version('not a perf build'))
        self.assertIsNone(profile.parse_version('perf version ' + '.'.join(['1'] * 6)))
        with self.assertRaises(ValueError):
            profile.parse_version(None)


class DiscoveryTests(unittest.TestCase):
    def _discover(self, available, running):
        def version_of(path):
            key = Path(path).parent.name
            return {'version': available.get(key), 'executable': key in available}

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / 'tools'
            for name in available:
                target = root / name / 'perf'
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text('#!/bin/sh\nexit 1\n')
            system = Path(directory) / 'perf'
            system.write_text('#!/bin/sh\nexit 1\n')
            return profile.discover(release=running, tools_root=root,
                                    system_entry=system, version_of=version_of)

    def test_exact_release_preferred_over_newer_other_release(self):
        result = self._discover(
            {'7.0.0-1013-oracle': (7, 0, 13), '7.0.0-1020-oracle': (7, 0, 14)},
            running='7.0.0-1013-oracle')
        self.assertEqual(result['selection_reason'], 'running_release')
        self.assertTrue(result['selected']['path'].endswith('7.0.0-1013-oracle/perf'))

    def test_newest_other_release_fallback_is_explicit(self):
        result = self._discover(
            {'7.0.0-1012-oracle': (7, 0, 12), '7.0.0-1020-oracle': (7, 0, 14)},
            running='7.0.0-1013-oracle')
        self.assertEqual(result['selection_reason'], 'other_release_fallback')
        self.assertTrue(result['selected']['path'].endswith('7.0.0-1020-oracle/perf'))
        self.assertTrue(result['system_entry_is_wrapper'])

    def test_no_usable_perf_is_reported_not_guessed(self):
        result = self._discover({}, running='7.0.0-1013-oracle')
        self.assertIsNone(result['selected'])
        self.assertEqual(result['selection_reason'], 'no_usable_perf')
        self.assertFalse(any(row['executable'] for row in result['candidates']))


class ReportParsingTests(unittest.TestCase):
    def test_scaled_sample_header_and_rows(self):
        parsed = profile.parse_report(REPORT_WITH_SYMBOLS)
        self.assertEqual(parsed['samples'], 1024)
        self.assertTrue(parsed['samples_scaled'])
        self.assertEqual(parsed['event'], 'cycles')
        self.assertEqual(parsed['lost_samples'], 3)
        self.assertEqual(parsed['event_count'], 24265202688)
        self.assertEqual(parsed['row_count'], 6)
        self.assertEqual(parsed['unresolved_kernel_rows'], 1)
        self.assertAlmostEqual(parsed['userspace_pct'], 99.75, places=6)
        self.assertAlmostEqual(parsed['kernel_pct'], 0.05, places=6)
        self.assertAlmostEqual(parsed['overhead_sum_pct'], 99.80, places=6)
        self.assertEqual(parsed['top_userspace'][0]['symbol'], 'tokio_worker_poll')
        self.assertEqual(parsed['top_userspace'][0]['object'], 'paseo-daemon')
        self.assertTrue(profile.userspace_symbolized(parsed))

    def test_kernel_only_report_is_not_symbolized(self):
        parsed = profile.parse_report(KERNEL_ONLY_REPORT)
        self.assertEqual(parsed['userspace_pct'], 0)
        self.assertEqual(parsed['top_userspace'], [])
        self.assertEqual(parsed['unresolved_kernel_rows'], 2)
        self.assertFalse(profile.userspace_symbolized(parsed))

    def test_zero_sample_and_missing_header_are_rejected(self):
        with self.assertRaises(ValueError) as empty:
            profile.parse_report(NO_ROWS_REPORT)
        self.assertEqual(str(empty.exception), 'perf_report_missing_rows')
        with self.assertRaises(ValueError) as missing:
            profile.parse_report(NO_SAMPLES_REPORT)
        self.assertEqual(str(missing.exception), 'perf_report_missing_samples')
        # A nonzero sample header with no data rows is still unusable, not zero CPU.
        with self.assertRaises(ValueError) as header_only:
            profile.parse_report(NO_ROWS_REPORT.replace('# Samples: 0', '# Samples: 4'))
        self.assertEqual(str(header_only.exception), 'perf_report_missing_rows')

    def test_row_limit_and_non_text_input_are_rejected(self):
        with self.assertRaises(ValueError):
            profile.parse_report(b'bytes')
        many = ['# Samples: 9  of event \'cycles\'', '# Overhead  Symbol  Object',
                '# ........  ......  ......']
        many += ['    1.00%%  [.] sym%d  obj' % index
                 for index in range(profile.MAX_ROWS + 1)]
        with self.assertRaises(ValueError) as limit:
            profile.parse_report('\n'.join(many))
        self.assertEqual(str(limit.exception), 'perf_report_row_limit')


class DiagnosticsTests(unittest.TestCase):
    def test_restricted_kallsyms_is_never_silently_complete(self):
        result = profile.stderr_diagnostics(RESTRICTED_STDERR)
        self.assertFalse(result['kernel_symbolization_possible'])
        self.assertEqual(result['codes'],
                         ['kernel_kallsyms_restricted', 'kernel_modules_unresolved'])
        self.assertEqual(result['stderr_bytes'], len(RESTRICTED_STDERR))
        with self.assertRaises(ValueError):
            profile.stderr_diagnostics(None)

    def test_clean_stderr_allows_kernel_symbolization(self):
        result = profile.stderr_diagnostics('')
        self.assertTrue(result['kernel_symbolization_possible'])
        self.assertEqual(result['codes'], [])


class SummaryTests(unittest.TestCase):
    TOOL = {'path': '/usr/lib/linux-tools/7.0.0-1020-oracle/perf',
            'release': '7.0.0-1020-oracle', 'version': (7, 0, 14),
            'source': 'tools_root', 'executable': True}
    RECORD = {'exit_code': 0, 'timed_out': False, 'wall_seconds': 1.5}

    def test_symbolized_userspace_capture_with_lost_samples_is_unusable(self):
        summary = profile.summarize(self.TOOL, self.RECORD,
                                    report=REPORT_WITH_SYMBOLS,
                                    stderr_text=RESTRICTED_STDERR)
        self.assertTrue(summary['acceptance']['userspace_symbolized'])
        self.assertFalse(summary['acceptance']['profile_usable'])
        self.assertFalse(summary['acceptance']['kernel_symbolized'])
        self.assertFalse(summary['acceptance']['eligible'])
        self.assertIn('perf_samples_lost', summary['acceptance']['reasons'])
        self.assertIn('kernel_symbols_restricted', summary['acceptance']['reasons'])
        self.assertEqual(summary['measurement_kind'], 'perf_callstack_capture')
        self.assertEqual(summary['tool']['version'], [7, 0, 14])

    def test_zero_loss_symbolized_userspace_capture_is_usable(self):
        report = REPORT_WITH_SYMBOLS.replace('Total Lost Samples: 3',
                                             'Total Lost Samples: 0')
        summary = profile.summarize(self.TOOL, self.RECORD, report=report,
                                    stderr_text=RESTRICTED_STDERR)
        self.assertTrue(summary['acceptance']['profile_usable'])
        self.assertNotIn('perf_samples_lost', summary['acceptance']['reasons'])

    def test_failed_record_is_unavailable_not_partial(self):
        summary = profile.summarize(self.TOOL, {'exit_code': 244, 'timed_out': False,
                                                'wall_seconds': 0.1},
                                    report=None, stderr_text='',
                                    error='record_failed')
        self.assertIsNone(summary['report'])
        self.assertFalse(summary['acceptance']['userspace_symbolized'])
        self.assertIn('report_unavailable', summary['acceptance']['reasons'])
        self.assertIn('no_named_userspace_symbols', summary['acceptance']['reasons'])

    def test_invalid_report_text_is_rejected_not_zeroed(self):
        summary = profile.summarize(self.TOOL, self.RECORD, report='garbage',
                                    stderr_text='')
        self.assertIsNone(summary['report'])
        self.assertIn('perf_report_missing_samples', summary['acceptance']['reasons'])

    def test_record_payload_is_validated(self):
        with self.assertRaises(ValueError):
            profile.summarize(self.TOOL, None, report=REPORT_WITH_SYMBOLS,
                              stderr_text='')


class IdentityTests(unittest.TestCase):
    def test_identity_match_reads_stat_without_attach(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fake = root / '4242'
            fake.mkdir()
            raw = ('4242 (na)me) S ' + ' '.join(['0'] * 18) + ' 777 ' +
                   ' '.join(['0'] * 50))
            (fake / 'stat').write_text(raw)
            self.assertTrue(profile.identity_matches(4242, 777, proc_root=root))
            self.assertFalse(profile.identity_matches(4242, 778, proc_root=root))
            self.assertFalse(profile.identity_matches(4243, 777, proc_root=root))
            with self.assertRaises(ValueError):
                profile.identity_matches(0, 1, proc_root=root)

    def test_isolated_env_excludes_credentials(self):
        env = profile.isolated_perf_env('/tmp/rp4g-root')
        self.assertNotIn('http_proxy', env)
        self.assertNotIn('HTTPS_PROXY', env)
        self.assertEqual(env['HOME'], '/tmp/rp4g-root/perf-home')
        self.assertEqual(env['TMPDIR'], '/tmp/rp4g-root/perf-tmp')
        self.assertNotIn('PASEO_HOME', env)


class AttachTests(unittest.TestCase):
    """Attach is proven with a fake perf that never touches a real target."""

    def _fake_tool(self, directory, script):
        path = Path(directory) / 'perf'
        path.write_text(script)
        path.chmod(0o755)
        return {'path': str(path), 'release': 'test', 'version': (7, 0, 14),
                'source': 'tools_root', 'executable': True}

    def _target(self, directory, start_ticks=4242):
        proc = Path(directory) / 'proc'
        pid_dir = proc / '4242'
        pid_dir.mkdir(parents=True)
        # fields[0] is state and fields[19] is starttime after splitting on ')'.
        fields = ['0'] * 20
        fields[0] = 'S'
        fields[19] = str(start_ticks)
        (pid_dir / 'stat').write_text('4242 (na)me) ' + ' '.join(fields) + '\n')
        return proc

    def test_identity_mismatch_refuses_before_any_attach(self):
        with tempfile.TemporaryDirectory() as directory:
            tool = self._fake_tool(directory, '#!/bin/sh\nexit 0\n')
            proc = self._target(directory)
            with self.assertRaises(ValueError) as mismatch:
                profile.run_attach(4242, 9999, Path(directory) / 'perf.data',
                                   tool=tool, seconds=0.2, proc_root=proc)
            self.assertEqual(str(mismatch.exception), 'perf_identity_mismatch')
            self.assertFalse((Path(directory) / 'perf.data').exists())

    def test_ignored_sigint_is_force_killed_and_capture_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            tool = self._fake_tool(directory, '#!/bin/sh\ntrap "" INT\nsleep 30\n')
            proc = self._target(directory)
            data = Path(directory) / 'perf.data'
            data.write_bytes(b'perf-data')
            result = profile.run_attach(4242, 4242, data, tool=tool,
                                        seconds=0.3, proc_root=proc, settle=0.1)
            self.assertTrue(result['still_attached'])
            self.assertTrue(result['stopped_by_our_sigint'])
            self.assertTrue(result['timed_out'])
            self.assertFalse(profile.capture_succeeded(result, data))
            self.assertGreaterEqual(result['wall_seconds'], 0.3)
            summary = profile.summarize(tool, result, report=REPORT_WITH_SYMBOLS,
                                        stderr_text='')
            self.assertFalse(summary['acceptance']['eligible'])

    def test_sigint_stop_accepts_zero_exit_and_nonempty_capture(self):
        with tempfile.TemporaryDirectory() as directory:
            tool = self._fake_tool(directory, '#!/bin/sh\ntrap "exit 0" INT\n'
                                              'while :; do sleep 0.02; done\n')
            proc = self._target(directory)
            data = Path(directory) / 'perf.data'
            data.write_bytes(b'perf-data')
            result = profile.run_attach(4242, 4242, data, tool=tool,
                                        seconds=0.3, proc_root=proc, settle=2)
            self.assertEqual(result['exit_code'], 0)
            self.assertTrue(result['still_attached'])
            self.assertFalse(result['attach_stopped_early'])
            self.assertTrue(result['stopped_by_our_sigint'])
            self.assertTrue(profile.capture_succeeded(result, data))
            summary = profile.summarize(tool, result, report=REPORT_WITH_SYMBOLS,
                                        stderr_text='')
            self.assertTrue(summary['attach']['stopped_by_our_sigint'])
            self.assertFalse(summary['acceptance']['eligible'])

    def test_capture_succeeded_requires_written_data(self):
        good = {'exit_code': 0, 'timed_out': False, 'wall_seconds': 1.0}
        with tempfile.TemporaryDirectory() as directory:
            data = Path(directory) / 'perf.data'
            self.assertFalse(profile.capture_succeeded(good, data))
            data.write_bytes(b'')
            self.assertFalse(profile.capture_succeeded(good, data))
            data.write_bytes(b'perf-data')
            self.assertTrue(profile.capture_succeeded(good, data))
            attached = {'exit_code': -2, 'timed_out': False,
                        'still_attached': True, 'attach_stopped_early': False,
                        'stopped_by_our_sigint': True}
            self.assertTrue(profile.capture_succeeded(attached, data))
            attached['exit_code'] = 2
            self.assertFalse(profile.capture_succeeded(attached, data))
            attached['exit_code'] = 0
            attached['stopped_by_our_sigint'] = False
            self.assertFalse(profile.capture_succeeded(attached, data))
            with self.assertRaises(ValueError):
                profile.capture_succeeded(None, data)

    def test_target_identity_change_blocks_report_parsing(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            target = root / 'owned-target'
            target.write_text('#!/bin/sh\nprintf "ready\\n"\ntrap "exit 0" TERM\n'
                              'while :; do sleep 0.02; done\n')
            target.chmod(0o755)
            record = {'exit_code': 0, 'timed_out': False, 'wall_seconds': 0.3,
                      'stdout': '', 'stderr': '', 'still_attached': True,
                      'attach_stopped_early': False, 'stopped_by_our_sigint': True}
            with mock.patch.object(PROFILE_MODULE, 'build_attach_target',
                                   return_value=(str(target), 'test_target')), \
                 mock.patch.object(PROFILE_MODULE.profile, 'run_attach',
                                   return_value=record), \
                 mock.patch.object(PROFILE_MODULE.profile, 'identity_matches',
                                   return_value=False), \
                 mock.patch.object(PROFILE_MODULE.profile, 'run_report') as report:
                summary, _, status = PROFILE_MODULE.run_attach_probe(
                    root, {'path': '/unused/perf', 'release': 'test',
                           'version': (7, 0), 'source': 'test'},
                    0.3, 1, 199, None, None)
            report.assert_not_called()
            self.assertEqual(status, 0)
            self.assertIn('target_identity_changed', summary['acceptance']['reasons'])
            self.assertIsNone(summary['report'])
            self.assertFalse(summary['acceptance']['userspace_symbolized'])

    def test_attach_that_exits_early_is_reported_not_zeroed(self):
        with tempfile.TemporaryDirectory() as directory:
            tool = self._fake_tool(directory, '#!/bin/sh\nexit 0\n')
            proc = self._target(directory)
            data = Path(directory) / 'perf.data'
            data.write_bytes(b'partial-data')
            result = profile.run_attach(4242, 4242, data, tool=tool,
                                        seconds=1.0, proc_root=proc, settle=2)
            self.assertTrue(result['attach_stopped_early'])
            self.assertFalse(result['still_attached'])
            self.assertEqual(result['exit_code'], 0)
            self.assertFalse(result['stopped_by_our_sigint'])
            self.assertFalse(profile.capture_succeeded(result, data))
            summary = profile.summarize(tool, result, report=None,
                                        stderr_text='', error='record_failed')
            self.assertTrue(summary['attach']['stopped_early'])
            self.assertFalse(summary['acceptance']['userspace_symbolized'])

    def test_record_mode_has_no_attach_block(self):
        record = {'exit_code': 0, 'timed_out': False, 'wall_seconds': 1.0}
        summary = profile.summarize({'path': '/x/perf', 'release': 't',
                                     'version': (7, 0, 14), 'source': 'tools_root'},
                                    record, report=REPORT_WITH_SYMBOLS,
                                    stderr_text='')
        self.assertIsNone(summary['attach'])

    def test_invalid_attach_seconds_are_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            tool = self._fake_tool(directory, '#!/bin/sh\nexit 0\n')
            proc = self._target(directory)
            for value in (0, -1, float('nan'), float('inf'), '5'):
                with self.subTest(value=value), self.assertRaises(ValueError):
                    profile.run_attach(4242, 4242, Path(directory) / 'p.data',
                                       tool=tool, seconds=value, proc_root=proc)


class CliTests(unittest.TestCase):
    def test_report_subcommand_parses_fixture_file(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / 'perf-report.txt'
            source.write_text(REPORT_WITH_SYMBOLS)
            result = subprocess.run([sys.executable, '-B', str(PROFILE_CLI),
                                     'report', '--input', str(source)],
                                    text=True, capture_output=True, timeout=60)
        self.assertEqual(result.returncode, 0, result.stderr)
        parsed = json.loads(result.stdout)
        self.assertTrue(parsed['userspace_symbolized'])
        self.assertEqual(parsed['samples'], 1024)

    def test_report_subcommand_rejects_unsymbolized_file(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / 'perf-report.txt'
            source.write_text(NO_SAMPLES_REPORT)
            result = subprocess.run([sys.executable, '-B', str(PROFILE_CLI),
                                     'report', '--input', str(source)],
                                    text=True, capture_output=True, timeout=60)
        self.assertEqual(result.returncode, 2)
        payload = json.loads(result.stdout)
        self.assertEqual(payload['error'], 'perf_report_invalid')

    def test_discover_subcommand_reports_selection_reason(self):
        result = subprocess.run([sys.executable, '-B', str(PROFILE_CLI), 'discover'],
                                text=True, capture_output=True, timeout=120)
        self.assertEqual(result.returncode, 0, result.stderr)
        payload = json.loads(result.stdout)
        self.assertIn(payload['selection_reason'],
                      {'running_release', 'other_release_fallback',
                       'system_entry_without_version', 'no_usable_perf'})

    @unittest.skipUnless(profile.discover()['selected'], 'no usable perf on host')
    def test_real_probe_symbolizes_owned_synthetic_workload(self):
        with tempfile.TemporaryDirectory(prefix='rp-4g-profile-probe-') as directory:
            output = Path(directory) / 'probe.json'
            result = subprocess.run(
                [sys.executable, '-B', str(PROFILE_CLI), 'probe',
                 '--work-root', directory, '--output', str(output),
                 '--timeout', '240'],
                text=True, capture_output=True, timeout=300)
            payload = json.loads(output.read_text())
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout[-800:])
        self.assertEqual(payload['record']['exit_code'], 0)
        self.assertFalse(payload['record']['timed_out'])
        self.assertGreater(payload['report']['samples'], 0)
        self.assertTrue(payload['acceptance']['userspace_symbolized'])
        self.assertFalse(payload['acceptance']['eligible'])
        symbols = [row['symbol'] for row in payload['report']['top_userspace']]
        self.assertTrue(any(not name.startswith('0x') for name in symbols), symbols)
        if not payload['diagnostics']['kernel_symbolization_possible']:
            self.assertIn('kernel_symbols_restricted', payload['acceptance']['reasons'])
            self.assertFalse(payload['acceptance']['kernel_symbolized'])

    @unittest.skipUnless(profile.discover()['selected'], 'no usable perf on host')
    def test_real_attach_probe_freezes_owned_target_identity(self):
        with tempfile.TemporaryDirectory(prefix='rp-4g-profile-attach-') as directory:
            output = Path(directory) / 'attach.json'
            result = subprocess.run(
                [sys.executable, '-B', str(PROFILE_CLI), 'probe', '--mode', 'attach',
                 '--seconds', '2', '--work-root', directory, '--output', str(output),
                 '--timeout', '240'],
                text=True, capture_output=True, timeout=300)
            payload = json.loads(output.read_text())
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout[-800:])
        self.assertEqual(payload['workload']['kind'], 'c_attach_target')
        self.assertEqual(payload['target']['identity_frozen'], True)
        self.assertTrue(payload['target']['identity_unchanged_after_capture'])
        self.assertTrue(payload['target']['capture_before_target_exit'])
        self.assertFalse(payload['attach']['stopped_early'])
        self.assertTrue(payload['attach']['stopped_by_our_sigint'])
        self.assertGreater(payload['report']['samples'], 0)
        self.assertTrue(payload['acceptance']['userspace_symbolized'])
        self.assertFalse(payload['acceptance']['eligible'])
        symbols = [row['symbol'] for row in payload['report']['top_userspace']]
        self.assertIn('rp4g_spin', symbols)
        # The recorded target is ours and is gone afterwards; no host attach happened.
        self.assertEqual(payload['target']['exit_code'], 0)

    def test_invalid_attach_duration_precedes_discovery_and_work_files(self):
        with tempfile.TemporaryDirectory() as directory, \
                mock.patch.object(profile, 'discover', side_effect=AssertionError('perf discovery')), \
                mock.patch.object(PROFILE_MODULE, 'fail', return_value=2) as failure:
            root = Path(directory) / 'untouched'
            for seconds in ('0.19', '3601', 'nan', 'inf'):
                with self.subTest(seconds=seconds):
                    failure.reset_mock()
                    self.assertEqual(PROFILE_MODULE.main([
                        'probe', '--mode', 'attach', '--seconds', seconds, '--work-root', str(root)]), 2)
                    failure.assert_called_once_with('invalid_attach_seconds', mock.ANY)
                    self.assertFalse(root.exists())

    def test_attach_mode_rejects_out_of_range_seconds(self):
        with tempfile.TemporaryDirectory() as directory:
            result = subprocess.run(
                [sys.executable, '-B', str(PROFILE_CLI), 'probe', '--mode', 'attach',
                 '--seconds', '0', '--work-root', directory],
                text=True, capture_output=True, timeout=120)
        self.assertEqual(result.returncode, 2)
        self.assertEqual(json.loads(result.stdout)['error'], 'invalid_attach_seconds')


if __name__ == '__main__':
    unittest.main()
