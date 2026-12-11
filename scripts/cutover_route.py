#!/usr/bin/env python3
"""Private synthetic sandbox route controller; never accepts a production home."""
from __future__ import annotations

import os
from pathlib import Path
import re
import stat
import tempfile

from cutover_verify import (RoutingDrill, SafeArgumentParser, Sandbox, VerificationError,
                            canonical, no_link_path, read_regular, require)

MARKER = b"synthetic-cutover-live-v1\n"


def endpoint(value: str) -> str:
    match = re.fullmatch(r"127\.0\.0\.1:([1-9][0-9]{0,4})", value)
    require(bool(match) and 0 < int(match[1]) <= 65535 and int(match[1]) != 6767,
            "unsafe_endpoint")
    return value


def attach(root: Path) -> Sandbox:
    root = no_link_path(root)
    # TMPDIR is redirected inside the sandbox for children; it is not the
    # authority for the parent-owned root (and must never widen this boundary).
    require(root.parent == Path("/tmp").resolve()
            and root.name.startswith("paseo-cutover-"), "unowned_live_sandbox")
    info = root.stat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid()
            and stat.S_IMODE(info.st_mode) == 0o700, "unowned_live_sandbox")
    require(read_regular(root / ".cutover-live") == MARKER, "invalid_live_marker")
    # Borrow the existing bounded IO helpers without acquiring cleanup ownership.
    sandbox = Sandbox.__new__(Sandbox)
    sandbox.root = root
    return sandbox


class LiveRoute(RoutingDrill):
    """The same durable algorithm, reconstructed exclusively from a private plan."""

    def __init__(self, sandbox: Sandbox, endpoints: tuple[str, str] | None = None):
        self.sandbox = sandbox
        self.directory = sandbox.path(sandbox.root / "routing")
        self.route = self.directory / "route.json"
        self.journal = self.directory / "rollback.json"
        self.sockets = []
        if endpoints is not None:
            node, rust = map(endpoint, endpoints)
            require(node != rust, "duplicate_endpoint")
            self.directory.mkdir(mode=0o700)
            sandbox.new_file(self.directory / "lock", b"")
            self.original = {"schema_version": 1, "generation": 0, "active": "node", "endpoint": node}
            self.candidate = {"schema_version": 1, "generation": 1, "active": "rust", "endpoint": rust}
            sandbox.atomic_json(self.directory / "plan.json", self.rollback_plan())
            sandbox.atomic_json(self.route, self.original)
        else:
            plan = sandbox.read_json(self.directory / "plan.json")
            require(isinstance(plan, dict), "invalid_live_plan")
            for key, generation, active in (("original", 0, "node"), ("candidate", 1, "rust")):
                row = plan.get(key)
                require(isinstance(row, dict), "invalid_live_plan")
                expected = {"schema_version": 1, "generation": generation, "active": active,
                            "endpoint": endpoint(row.get("endpoint", ""))}
                require(canonical(row) == canonical(expected), "invalid_live_plan")
            self.original, self.candidate = plan["original"], plan["candidate"]
            require(self.original["endpoint"] != self.candidate["endpoint"], "duplicate_endpoint")
            require(canonical(plan) == canonical(self.rollback_plan()), "invalid_live_plan")

    def current(self) -> dict:
        # Independent fd pins a complete old or new inode across rename. Do not
        # use the snapshot reader here: unlink changes ctime/nlink of the old fd.
        path = self.sandbox.path(self.route)
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            require(stat.S_ISREG(info.st_mode) and info.st_nlink in (0, 1)
                    and info.st_size <= 4096, "invalid_live_route")
            value = stream.read(4097)
        from cutover_verify import parse_json
        row = parse_json(value)
        require(canonical(row) in (canonical(self.original), canonical(self.candidate)), "stale_route")
        return row


def main(argv=None):
    parser = SafeArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("init", "switch", "rollback"))
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--node")
    parser.add_argument("--rust")
    try:
        args = parser.parse_args(argv)
        sandbox = attach(args.root)
        if args.action == "init":
            require(args.node is not None and args.rust is not None, "missing_endpoint")
            LiveRoute(sandbox, (args.node, args.rust))
            elapsed = None
        else:
            require(args.node is None and args.rust is None, "unexpected_endpoint")
            route = LiveRoute(sandbox)
            elapsed = route.rollback() if args.action == "rollback" else route.switch()
        result = {"status": "passed", "action": args.action, "route_elapsed_ms": elapsed}
    except (VerificationError, OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
        result = {"status": "failed", "error_code": str(exc) if isinstance(exc, VerificationError) else "route_io_error"}
    print(canonical(result).decode())
    return 0 if result["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
