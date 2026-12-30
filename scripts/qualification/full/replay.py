#!/usr/bin/env python3
"""Repeat the owning shard of a reported ID. Never issues a release verdict."""
from run import main

if __name__ == '__main__':
    raise SystemExit(main(replay=True))
