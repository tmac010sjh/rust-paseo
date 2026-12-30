"""Reuse the SDK's readiness, example, credential and shutdown assertions."""
import importlib.util
import os
from pathlib import Path
import subprocess
import sys


def main():
    directory = Path(sys.argv[1])
    spec = importlib.util.spec_from_file_location('sdk_verify', 'sdk/rust/verify.py')
    sdk = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(sdk)

    def suite(binary, env, required, seconds):
        # Let the parent reconcile every test ID, including future additions.
        result = subprocess.run([binary, '--test-threads=1', '--format=pretty', '--show-output'],
                                env=env, cwd=directory, timeout=seconds, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT)
        sys.stdout.buffer.write(result.stdout)
        sys.stdout.flush()
        result.check_returncode()

    sdk.suite = suite
    sdk.run_real(directory, dict(os.environ))


if __name__ == '__main__':
    main()
