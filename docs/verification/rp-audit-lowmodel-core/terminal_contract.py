"""Compare historical Terminal requests and the current explicit-cwd contract."""
import asyncio
import json
from pathlib import Path
import tempfile

from local_daemon import HERE, ROOT, foreground, private_env
from benchlib.real import PaseoSession, REPLIES
from benchlib.websocket import WebSocketError


async def exercise(root):
    # Extend the benchmark client's response names in this process only.
    for name in ("create_terminal", "list_terminals", "kill_terminal"):
        REPLIES[name + "_request"] = name + "_response"
    env = private_env(root)
    cwd = root / "workspace"
    cwd.mkdir(mode=0o700)
    results, requests = {}, {}
    async with foreground(root, env) as (child, endpoint, credential):
        async def connect():
            return await PaseoSession.connect(endpoint, credential)

        control = await connect()
        try:
            created = await control.request({"type": "workspace.create.request",
                                             "source": {"kind": "directory", "path": str(cwd)}})
            wid = created["workspace"]["id"]
            assert isinstance(wid, str) and wid

            async def terminals():
                response = await control.request({"type": "list_terminals_request", "workspaceId": wid})
                return [record["id"] for record in response["terminals"]]

            async def trial(fields):
                assert not await terminals()
                peer = await connect()
                try:
                    try:
                        response = await peer.request({"type": "create_terminal_request",
                                                       "workspaceId": wid, "command": "/bin/cat", **fields})
                    except WebSocketError as exc:
                        if str(exc) != "rpc_error":
                            raise
                        return str(exc)
                    terminal = response["terminal"]
                    assert terminal["cwd"] == str(cwd) and terminal["workspaceId"] == wid
                    tid = terminal["id"]
                    assert tid and await terminals() == [tid]
                    closed = await peer.request({"type": "kill_terminal_request", "terminalId": tid})
                    assert closed["success"] is True and closed["terminalId"] == tid
                    return "created_and_closed"
                finally:
                    await peer.close()
                    assert not await terminals() and child.returncode is None

            explicit = {"cwd": str(cwd)}
            nulls = dict(agentId=None, args=None, defaultColors=None, size=None)
            for name, fields in (("control", explicit), ("workspace_only", {}),
                                 ("explicit_nulls", {**explicit, **nulls}),
                                 ("historical", nulls), ("control_after", explicit)):
                requests[name] = dict(type="create_terminal_request", requestId=name, workspaceId=wid,
                                      command="/bin/cat", **fields)
                results[name] = await trial(fields)
            assert results["control"] == results["control_after"] == "created_and_closed"
        finally:
            await control.close()
    # Check the very same field sets against the two published JS parsers.
    node = Path("/home/ubuntu/ws/project/.tools/node")
    bases = {"0.18.2": node / "lib/node_modules/@getpaseo/cli/node_modules",
             "0.21.0": ROOT.parents[4] / "upstream-ref/latest/node_modules"}
    verdicts = {}
    for version, base in bases.items():
        package = base / "@getpaseo/protocol"
        assert json.loads((package / "package.json").read_bytes())["version"] == version
        script = """
            import { readFileSync } from 'node:fs'
            const { CreateTerminalRequestSchema } = await import(process.argv[1])
            const rows = JSON.parse(readFileSync(0, 'utf8'))
            const accepted = Object.entries(rows).filter(([_, row]) =>
                CreateTerminalRequestSchema.safeParse(row).success)
            console.log(JSON.stringify(accepted.map(([name]) => name)))
        """
        proc = await asyncio.create_subprocess_exec(
            node / "bin/node", "--input-type=module", "-e", script,
            (package / "dist/messages.js").as_uri(), cwd=root, env=env,
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL)
        try:
            output, _ = await asyncio.wait_for(proc.communicate(json.dumps(requests).encode()), 12)
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
        assert proc.returncode == 0
        verdicts[version] = json.loads(output)
        assert verdicts[version] == [k for k, v in results.items() if v == "created_and_closed"]
    return dict(rust=results, accepted=verdicts)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("requires normal Python assertions")
    with tempfile.TemporaryDirectory(dir=HERE, prefix=".terminal-") as folder:
        print(json.dumps(asyncio.run(exercise(Path(folder))), sort_keys=True))
