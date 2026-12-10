#!/usr/bin/env python3
"""Thin launcher shim delegating rust-paseo to the unified agent-swarm engine."""

from __future__ import annotations

import sys
from pathlib import Path

AGENT_SWARM_ROOT = Path("/home/ubuntu/ws/project/agent-swarm")
ENGINE_DIR = AGENT_SWARM_ROOT / "engine"
if str(ENGINE_DIR) not in sys.path:
    sys.path.insert(0, str(ENGINE_DIR))

from launcher import main as swarm_main  # noqa: E402

DEFAULT_PRESET = str(AGENT_SWARM_ROOT / "presets" / "rust-paseo.ui.json")


def main(argv: list[str] | None = None) -> int:
    cli_args = list(sys.argv[1:] if argv is None else argv)
    if not any(a == "--ui-preset" or a.startswith("--ui-preset=") for a in cli_args):
        cli_args = ["--ui-preset", DEFAULT_PRESET, *cli_args]
    return swarm_main(cli_args)


if __name__ == "__main__":
    raise SystemExit(main())
