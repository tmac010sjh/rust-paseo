"""Pass the argv following -- through exec, reporting only an OS error number."""
import json
import os
from pathlib import Path
import sys

Path("launch.json").write_text(json.dumps({"pid": os.getpid(), "args": sys.argv[1:]}), encoding="utf8")
assert sys.argv[1:3] == ["one argument", "--"]
try:
    os.execv(sys.argv[3], sys.argv[3:])
except OSError as error:
    print(f"paseo-supervisor-exec-error:{error.errno}", file=sys.stderr, flush=True)
    sys.exit(127)
