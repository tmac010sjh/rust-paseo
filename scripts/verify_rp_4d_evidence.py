#!/usr/bin/env python3
"""Offline validator for rp-4d-live-browser-e2e sanitized report (zero live API calls)."""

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
    if not isinstance(calls, int) or not (1 <= calls <= 3):
        print(f"ERROR: antigravity_live.agy_live_calls must be int in 1..3, got {calls!r}", file=sys.stderr)
        return 1

    print(
        f"OK: rp-4d evidence verified (pi={pi_live.get('model')}, "
        f"antigravity={agy_live.get('model')}/{agy_live.get('effort')}, agy_live_calls={calls})"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
