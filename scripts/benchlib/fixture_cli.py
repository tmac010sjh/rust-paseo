"""Lean synchronous CLI for the offline fixture; never a Paseo CLI substitute."""

import sys

if sys.argv[1:] == ["--version"]:
    print("bench-fixture-v1 (not rust-paseo)")
    sys.exit(0)

import json
import os
import socket


def main():
    # Fixed private argv contract, deliberately avoid importing the daemon/asyncio.
    if len(sys.argv) != 7:
        raise ValueError("invalid_fixture_args")
    args = dict(zip(sys.argv[1::2], sys.argv[2::2]))
    if set(args) != {"--home", "--operation", "--agent"}:
        raise ValueError("invalid_fixture_args")
    home = args["--home"]
    if not os.path.isfile(os.path.join(home, ".bench-owned")):
        raise ValueError("unowned_fixture_home")
    with open(os.path.join(home, "fixture-endpoint.json")) as file:
        port = json.load(file)["port"]
    if type(port) is not int or not 0 < port <= 65535 or port == 6767:
        raise ValueError("unsafe_fixture_endpoint")
    request = {"id": 1, "op": args["--operation"], "agent": int(args["--agent"])}
    with socket.create_connection(("127.0.0.1", port), timeout=10) as connection:
        connection.sendall((json.dumps(request) + "\n").encode())
        with connection.makefile("rb") as reader:
            result = json.loads(reader.readline(65_536))
    if result.get("id") != 1 or "error" in result or "result" not in result:
        raise ValueError("invalid_cli_response")
    print(json.dumps(result["result"]))


try:
    main()
except (OSError, ValueError, KeyError):
    print("fixture_cli_failed", file=sys.stderr)
    sys.exit(1)
