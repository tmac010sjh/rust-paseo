#!/usr/bin/env python3
"""Offline validator for rp-4d-live-browser-e2e sanitized report (zero live API calls)."""

import hashlib
import json
import re
import sys
from pathlib import Path

REPORT_PATH = Path("docs/validation/rp-4d-live-browser-e2e.json")
FORBIDDEN_PATTERNS = [
    r"BEGIN [A-Z ]*PRIVATE KEY",
    r"paseo\.bearer\.[A-Za-z0-9_-]{8,}",
    r"localCredential[\"']?\s*[:=]\s*[\"'][A-Za-z0-9_-]{12,}",
    r"password[\"']?\s*[:=]\s*[\"'][^\"']{8,}",
]


def verify_run(run: dict, scenario: str, mode: str) -> None:
    if run['passed'] is not True or run['scenario'] != scenario or run['mode'] != mode:
        raise ValueError('unexpected run or failed scenario')
    if run['errors'] != dict(console=0, page=0, rpc=0, unsupported=0, http=0):
        raise ValueError('missing or nonzero browser error counters')
    stages = {'release-cli-status', 'catalog', 'seed', 'hosted-page', 'pair', 'sidebar', 'picker'}
    if scenario == 'pi':
        stages.update(['seed-history', 'pi-select', 'submit', 'read-stream', 'resume', 'replay', 'stop', 'terminal', 'archive'])
        required = ('preexisting_history', 'long_stored', 'resume', 'stopped', 'archived')
        render, frames = run['render'], run['first_turn_frames']
        if not (16384 < run['prompt_bytes'] <= 1048576 and render['thinking'] and render['tool_card']
                and render['partial'] and render['changes'] > 1 and frames['text'] > 1 and frames['reasoning']
                and frames['tools'] >= 2 and frames['tools'] == run['frames_before_reload']['tools']
                and run['frames']['canceled'] and run['terminal']['before'] != run['terminal']['after']):
            raise ValueError('incomplete Pi streaming, tool or terminal evidence')
    else:
        stages.update(['agy-submit', 'agy-resume', 'agy-replay'])
        required = ('live_first', 'native_resume')
        if run['assistant_rows'] < 2 or run['frames_before_reload']['text'] < 2:
            raise ValueError('missing agy answers')
    if not all(run[key] is True for key in (*required, 'replay', 'pi_visible', 'agy_visible', 'hydrogen_visible')):
        raise ValueError('missing browser checks')
    for provider in ('pi', 'antigravity'):
        if not run[provider]['found'] or run[provider]['error']:
            raise ValueError('provider catalog failed')
    for counts in (run['frames_before_reload'], run['frames']):
        if not (counts['hello'] and counts['advertised'] and counts['directory']) or counts['rpc'] or counts['unsupported']:
            raise ValueError('incomplete handshake or protocol errors')
        if mode == 'relay' and not counts['offered']:
            raise ValueError('missing Relay codec offer')
    times = run['stages_ms']
    if not stages <= times.keys() or not all(type(ms) is int and ms >= 0 for ms in times.values()):
        raise ValueError('invalid stage timings')
    if run['network']['connected'] < 2 or run['network']['denied_6767'] < 1:
        raise ValueError('missing reconnect or blocked default-port probe')


def verify_images(digests: dict) -> None:
    names = {f'pi-{mode}-{step}.webp' for mode in ('direct', 'relay') for step in ('read', 'replay', 'terminal')}
    names.update({'agy-picker.webp', 'agy-live.webp', 'agy-replay.webp'})
    if set(digests) != names:
        raise ValueError('incomplete screenshot set')
    for name in names:
        image = (REPORT_PATH.with_suffix('') / name).read_bytes()
        if image[:4] != b'RIFF' or image[8:12] != b'WEBP' or hashlib.sha256(image).hexdigest() != digests[name]:
            raise ValueError(f'invalid screenshot {name}')


def main() -> int:
    if not REPORT_PATH.is_file():
        print(f"ERROR: missing report {REPORT_PATH}", file=sys.stderr)
        return 1
    raw = REPORT_PATH.read_text(encoding="utf-8")
    for pat in FORBIDDEN_PATTERNS:
        if re.search(pat, raw):
            print(f"ERROR: report matched forbidden secret pattern: {pat}", file=sys.stderr)
            return 1
    data = json.loads(raw)
    if not isinstance(data, dict):
        print("ERROR: report must be a JSON object", file=sys.stderr)
        return 1
    if data.get("overall_passed") is not True:
        print("ERROR: overall_passed must be true", file=sys.stderr)
        return 1

    pi_live = data.get("pi_live")
    if not isinstance(pi_live, dict) or pi_live.get("passed") is not True:
        print("ERROR: pi_live.passed must be true", file=sys.stderr)
        return 1
    if "gpt-6.3-astra" not in str(pi_live.get("model", "")):
        print("ERROR: pi_live.model must reference gpt-6.3-astra", file=sys.stderr)
        return 1

    agy_live = data.get("antigravity_live")
    if not isinstance(agy_live, dict) or agy_live.get("passed") is not True:
        print("ERROR: antigravity_live.passed must be true", file=sys.stderr)
        return 1
    if agy_live.get("model") != "gemini-4-hydrogen-low" or agy_live.get("effort") != "low":
        print("ERROR: antigravity_live must use model=gemini-4-hydrogen-low and effort=low", file=sys.stderr)
        return 1
    calls = agy_live.get("agy_live_calls")
    if type(calls) is not int or not (2 <= calls <= 3):
        print('ERROR: two completed agy turns require 2..3 attempts', file=sys.stderr)
        return 1
    try:
        for mode in ('direct', 'relay'):
            verify_run(pi_live[mode], 'pi', mode)
        verify_run(agy_live, 'agy', 'direct')
        if calls != 2 + len(agy_live['failed_attempts']):
            raise ValueError('inconsistent agy budget')
        verify_images(data['screenshots_sha256'])
    except (OSError, KeyError, TypeError, ValueError) as error:
        print(f'ERROR: invalid rp-4d evidence ({error})', file=sys.stderr)
        return 1

    print(
        f"OK: rp-4d evidence verified (pi={pi_live.get('model')}, "
        f"antigravity={agy_live.get('model')}/{agy_live.get('effort')}, agy_live_calls={calls})"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
