"""Private foreground daemon shared by the offline evidence probes."""
from contextlib import asynccontextmanager
import asyncio
import json
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
SCRIPTS = ROOT / "scripts"
BIN = ROOT.parents[4] / "shared-dev/debug/paseo-daemon"
sys.dont_write_bytecode = True
sys.path.insert(0, str(SCRIPTS))

from benchlib.process import isolated_env
from benchlib.websocket import local_endpoint


def private_env(root):
    # This helper is only used by standalone probes.
    os.environ.clear()
    os.environ.update(PATH=os.defpath, LC_ALL="C.UTF-8")
    env = isolated_env(root)
    os.environ.update(env)
    return env


@asynccontextmanager
async def foreground(root, env):
    home = root / "paseo"
    (home / "config.json").write_text('{"daemon":{"relay":{"enabled":false}}}')
    child = await asyncio.create_subprocess_exec(
        BIN, "--home", home, "--listen", "127.0.0.1:0", cwd=root, env=env,
        stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL, start_new_session=True)
    try:
        ready = json.loads(await asyncio.wait_for(child.stdout.readline(), timeout=15))
        assert ready["event"] == "listening"
        endpoint = "ws://" + ready["address"] + "/ws"
        local_endpoint(endpoint)
        record = json.loads((home / "paseo.pid").read_bytes())
        assert record["pid"] == child.pid and record["listen"] == ready["address"]
        assert os.path.samefile(f"/proc/{child.pid}/exe", BIN)
        yield child, endpoint, (home / "local-credential").read_text().strip()
    finally:
        if child.returncode is None:
            child.terminate()
        try:
            await asyncio.wait_for(child.wait(), timeout=15)
        except asyncio.TimeoutError:
            child.kill()
            await child.wait()
            raise
    assert child.returncode == 0 and not (home / "paseo.pid").exists()
