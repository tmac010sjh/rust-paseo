#!/usr/bin/env python3
"""Execute only the supplied package on a matching native Linux runner."""
from verify import main

if __name__ == '__main__':
    raise SystemExit(main(require_archive=True))
