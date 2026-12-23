"""RP-8N: serial read attempts, including the failed leg of a fallback."""
from contextlib import contextmanager
import time

from benchlib.websocket import WebSocketError
from upgrade_drain.loopback import require
from upgrade_drain.probes import Samples, reason


DISCONNECTS = ("peer_closed", "session_read_failed")


class Observations:
    def __init__(self, clock=time.monotonic):
        self.clock = clock
        self.origin = clock()
        self.streams = {name: Samples() for name in ("entry", "held_old", "readiness")}
        self.requests = []
        self.last = {}

    def ms(self, instant):
        return round((instant - self.origin) * 1000, 3)

    def elapsed_ms(self):
        return self.ms(self.clock())

    @contextmanager
    def read(self, phase, stream, target, via, *, retry_of=None):
        """The caller verifies server_info and the RPC before normal context exit."""
        request = len(self.last) + 1
        if retry_of is not None:
            previous = self.last[retry_of]
            require(stream == previous["stream"] == "entry" and previous["attempt"] == 1
                    and previous["phase"] == "candidate_exit" and previous["error"] in DISCONNECTS
                    and target == "old" and via == "fresh", "invalid_retry")
            request = retry_of
        start = self.clock()
        error = None
        try:
            yield request
        except BaseException as exc:
            error = (str(exc) if isinstance(exc, WebSocketError) and str(exc) in DISCONNECTS
                     else reason(exc))
            raise
        finally:
            end = self.clock()
            self.streams[stream].record(start, end, error)
            row = {"request": request, "attempt": 1 if retry_of is None else 2,
                   "phase": phase, "stream": stream, "via": via, "target": target,
                   "served_by": target if error is None else None, "error": error,
                   "start_ms": self.ms(start), "end_ms": self.ms(end)}
            self.requests.append(row)
            self.last[request] = row

    def report(self):
        end = self.clock()
        streams = {name: series.report(end) for name, series in self.streams.items()}
        return {"requests": self.requests, "streams": streams,
                "attempts": len(self.requests), "failed_attempts": sum(
                    s["failures"] for s in streams.values()),
                "logical_reads": len(self.last),
                "failed_reads": sum(row["error"] is not None for row in self.last.values()),
                "longest_unavailable_ms": max(streams[name]["longest_unavailable_ms"]
                                              for name in ("entry", "held_old"))}
