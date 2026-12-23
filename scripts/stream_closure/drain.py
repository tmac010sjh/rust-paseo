"""Stop/drain adapter for an existing benchlib StreamIntegrity (PRD rp-6n).

The caller quiesces the producers and hands off exclusive reading of the
subscriptions. A FIFO fence must come from the forwarding side, never from a
reader noticing an empty queue. See audit.audit for the publishable result.
"""
import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import asdict, dataclass
import math
from typing import Literal, TYPE_CHECKING

if TYPE_CHECKING:
    from benchlib.integrity import StreamIntegrity


@dataclass(frozen=True)
class Watermark:
    """Producer acknowledgement, counting successful writes, not deliveries."""
    agent: int
    generation: str
    final_seq: int
    state: Literal['stopped', 'failed']


class SourceCounter:
    """Single writer, one activation. Freeze only after the producer quiesces."""
    def __init__(self, agent: int, generation: str):
        if type(agent) is not int or not 0 <= agent < 1000:
            raise ValueError('invalid_agent')
        if not isinstance(generation, str) or not 0 < len(generation) <= 128:
            raise ValueError('invalid_generation')
        self._agent = agent
        self._generation = generation
        self._emitted = 0
        self._failed = False
        self._stopped = False

    @property
    def emitted(self):
        return self._emitted

    def written(self, seq: int):
        """Call after a successful source write, never per subscriber."""
        if self._stopped:
            raise RuntimeError('already_stopped')
        if type(seq) is not int or seq != self._emitted + 1:
            self._failed = True
            raise ValueError('source_discontinuity')
        self._emitted = seq

    def stop(self, *, failed=False) -> Watermark:
        if self._stopped:
            raise RuntimeError('already_stopped')
        self._stopped = True
        state = 'failed' if failed or self._failed else 'stopped'
        return Watermark(self._agent, self._generation, self._emitted, state)


@dataclass(frozen=True)
class Fence:
    """Last item on a subscription, ordered after all its in-flight events."""
    subscription: int
    watermark: Watermark


async def _consume(integrity, index, read, deadline):
    loop = asyncio.get_running_loop()
    try:
        async with asyncio.timeout_at(deadline):
            while loop.time() < deadline:
                try:
                    item = await read()
                except TimeoutError:
                    break
                except Exception:
                    return {'state': 'read_failed'}
                # A busy event loop can run the reader before the timeout callback.
                if loop.time() >= deadline:
                    break
                if isinstance(item, Fence):
                    return {'state': 'fenced', **asdict(item), 'events': integrity.stats.counts[index]}
                integrity.observe(index, item)
                # Queue.get may not suspend on a backlog. Give siblings a turn.
                await asyncio.sleep(0)
    except TimeoutError:
        pass
    return {'state': 'timeout'}


async def drain(integrity: 'StreamIntegrity', sources: Mapping[str, dict],
                watermarks: Mapping[str, Watermark], readers: Sequence[Callable[[], Awaitable]],
                *, start_generations: Mapping[str, str], timeout: float) -> dict:
    """Continue the same observers under one shared deadline and return local evidence.

    `start_generations` binds subscriptions to the original activations;
    `sources` is a pre-stop sample including each then-current `generation`.
    `watermarks` is keyed by the same string agent IDs.
    `readers[i]` yields normal StreamIntegrity records then a Fence; reads must
    support cancellation. Missing/failed stops are not drainable. The returned
    bundle contains private source diagnostics; publish only audit(bundle).
    """
    config = integrity.config
    if type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0:
        raise ValueError('invalid_drain_timeout')
    if len(readers) != config.connections:
        raise ValueError('invalid_reader_count')
    samples = {str(a): dict(sources.get(str(a), {})) for a in range(config.agents)}
    marks = {a: dict(asdict(watermarks[a]), start_generation=start_generations.get(a))
             for a in samples if a in watermarks}
    deadline = asyncio.get_running_loop().time() + timeout
    tasks = {}
    async with asyncio.TaskGroup() as group:
        for i, read in enumerate(readers):
            mark = marks.get(str(i % config.agents))
            if mark and mark['state'] == 'stopped':
                tasks[str(i)] = group.create_task(_consume(integrity, i, read, deadline))
    # External cancellation propagates out of the TaskGroup. An individual
    # reader's cancelled Future must not discard evidence from its siblings.
    results = {i: {'state': 'read_failed'} if task.cancelled() else task.result()
               for i, task in tasks.items()}
    return {'config': {'connections': config.connections, 'agents': config.agents},
            'stream_diagnostics': integrity.report(samples),
            'stream_closure': {'version': 1, 'watermarks': marks, 'drains': results}}
