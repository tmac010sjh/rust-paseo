"""Run the existing doctor lifecycle cases, keeping temp data under the report."""
import json
from pathlib import Path
import socket
import tempfile

from local_daemon import BIN, HERE
from doctor_cycle.verify import Cycle, LOOPBACK, owned


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(dir=HERE, prefix=".doctor-") as tmp:
        cycle = Cycle(BIN.with_name("rust-paseo"), Path(tmp))
        with socket.create_server((LOOPBACK, 0)) as relay, owned(
                ["/bin/sleep", "120"], cycle.options) as bystander:
            cycle.run(bystander, relay)
        print(json.dumps(dict(scenarios=cycle.passed, reports=len(cycle.passed) * 2)))
