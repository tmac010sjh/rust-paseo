"""Private, single-threaded wait4 worker; never multiplex live CLI trees."""

import base64
import json
import os
from pathlib import Path
import resource
import signal
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.cpu_lifecycle import run_owned_tree

MAX_REQUEST_BYTES = 1 * 1024 * 1024


def usage():
    value = resource.getrusage(resource.RUSAGE_SELF)
    return {'user_us': round(value.ru_utime * 1_000_000),
            'system_us': round(value.ru_stime * 1_000_000)}


def main():
    stopping = False

    def request_stop(_signum, _frame):
        # Never raise or reap inside a handler: it may interrupt Popen/wait4.
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, request_stop)
    persistent = sys.argv[1:] == ['--persistent']
    previous = {'user_us': 0, 'system_us': 0}
    if persistent:
        print('ready', flush=True)
    while not stopping:
        raw = sys.stdin.buffer.readline(MAX_REQUEST_BYTES + 1)
        if not raw or stopping:
            break
        if len(raw) > MAX_REQUEST_BYTES:
            raise ValueError('lifecycle_worker_request_too_large')
        request = json.loads(raw)
        if not isinstance(request, dict) or set(request) != {
                'argv', 'timeout_seconds', 'kill_grace_seconds', 'max_output_bytes'}:
            raise ValueError('invalid_lifecycle_worker_request')
        # run_owned_tree checks for a single thread and zero children on
        # *every* invocation and records fresh RUSAGE_CHILDREN endpoints.
        result = run_owned_tree(
            request['argv'], isolated_helper=True, cwd=Path.cwd(), env=os.environ.copy(),
            cancel_requested=lambda: stopping,
            timeout_seconds=request['timeout_seconds'],
            kill_grace_seconds=request['kill_grace_seconds'],
            max_output_bytes=request['max_output_bytes'],
        )
        # Charge startup once. Subsequent snapshots also include the preceding
        # reply serialization, not the entire worker lifetime again.
        current = usage()
        payload = {
            'schema_version': 1,
            'trace': result.trace,
            'report': result.report,
            'stdout_b64': base64.b64encode(result.stdout).decode('ascii'),
            'collector_usage': {key: current[key] - previous[key] for key in current},
        }
        previous = current
        print(json.dumps(payload, separators=(',', ':'), allow_nan=False), flush=True)
        if not persistent or not result.report['workload_successful']:
            break


if __name__ == '__main__':
    try:
        main()
    except (OSError, ValueError, TypeError, KeyError, json.JSONDecodeError,
            base64.binascii.Error, OverflowError, RuntimeError):
        # Keep all arbitrary argv, environment, paths and command output out of
        # the parent report. The parent maps this to one fixed error code.
        sys.exit(2)
