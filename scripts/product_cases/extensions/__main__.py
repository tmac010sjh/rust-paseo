"""Run the public extensions suite through the shared runner."""
import sys

from .profiles import run


if __name__ == '__main__':
    sys.argv[1:1] = ['--suite', 'extensions']
    raise SystemExit(run.main())
