"""Validate the receipts written by the two offline browser journeys."""
import os
from pathlib import Path
import re

from ledger import Evidence
from runtime import SmokeError, bundle, check, decode

QUESTIONS = 'scripts/codex-questions-e2e.mjs'
SESSIONS = 'tests/web-workspace-sessions.mjs'
ARGS = {QUESTIONS: ['{daemon}', '{upstream}', '{playwright}'],
        SESSIONS: ['{playwright}', '{daemon}']}
CHECKS = ['choice', 'free text', 'hidden secret', 'multi-select', 'dismiss', 'MCP approval',
          'active turn steer', 'reconnect', 'async follow-up']


def declared(root, sources, matrix):
    check({path: bundle.sha256(root / path) for path in ARGS} == sources, 'web_source_drift')
    actual = {path for path, variants in matrix.items() if any(v['proof'] == 'web-result' for v in variants)}
    check(actual == ARGS.keys() and all(matrix[path] == [dict(id='default', args=args, proof='web-result')]
                                        for path, args in ARGS.items()), 'web_matrix_drift')


def destination(tree, path):
    target = tree.root / 'target'
    folder = target / Path(path).stem
    check(not target.is_symlink() and not os.path.lexists(folder), 'stale_web_result')
    return folder / 'result.json'


def valid(receipt, path, stdout, daemon, version):
    if (receipt.parent.parent.is_symlink() or receipt.parent.is_symlink()
            or receipt.is_symlink() or not receipt.is_file()
            or receipt.stat().st_nlink != 1 or receipt.stat().st_size > 8192):
        return False
    data = decode(receipt.read_bytes())
    if not isinstance(data, dict):
        return False
    if not isinstance(version, str) or not re.fullmatch(r'[1-9][0-9]*(?:\.[0-9]+){3}', version):
        return False
    if path == QUESTIONS:
        expected = dict(passed=True, browser=version, offline=True, checks=CHECKS)
        line = 'Official Web client passed ' + ', '.join(CHECKS)
    else:
        expected = dict(web='0.21.0', observer='0.21.0', provider='controlled-provider.py',
                        daemonSha256=daemon, browser=version, projects=1, visibleWorkspaces=2,
                        webAgents=2, distinctIds=True, historyIsolated=True, restart=True,
                        backgroundSeparate=True, legacyReuse=True, mcpAgents=2, mcpDirectoryReuse=True,
                        restoredAgentsAfterMcp=4, restoredHistories=4)
        # Node prints a multi-line object. Check every field against the
        # independent expectations, not a substring of the success banner.
        fields = [f"  {k}: {str(v).lower() if isinstance(v, bool) else repr(v)}"
                  for k, v in expected.items()]
        line = 'PASS {\n' + ',\n'.join(fields) + '\n}'
    return (data == expected and all(type(data[k]) is type(v) for k, v in expected.items())
            and stdout == (line + '\n').encode())


def execute(tree, path, command, extra, run):
    receipt = destination(tree, path)
    digest = bundle.sha256(tree.daemon)
    result = run(command, extra=extra, seconds=1800)
    if result.returncode:
        return Evidence(result.returncode, 0, [], 'scenario_exit')
    # Compare against the selected executable, including a system Chromium.
    version = run([extra['PASEO_TEST_CHROMIUM'], '--version'], seconds=15)
    match = re.search(rb'\b([0-9]+(?:\.[0-9]+){3})\b', version.stdout)
    if version.returncode or not match:
        return Evidence(result.returncode, 0, [], 'web_browser_version')
    try:
        if (valid(receipt, path, result.stdout, digest, match[1].decode())
                and bundle.sha256(tree.daemon) == digest):
            return Evidence(0, 1, [('default', 'passed')])
    except (OSError, ValueError, RecursionError, SmokeError):
        pass
    return Evidence(0, 0, [], 'web_result_invalid')
