#!/usr/bin/env python3
"""Loopback TCP consumer of a synthetic cutover route; no HTTP/UI or auth bypass."""
from __future__ import annotations
import asyncio
import signal
from pathlib import Path
from cutover_route import LiveRoute, attach
from cutover_verify import SafeArgumentParser, VerificationError, canonical


async def serve(root: Path):
    route = LiveRoute(attach(root))
    stopping = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stopping.set)
    connections = {}
    tasks = set()

    async def accept(reader, writer):
        task = asyncio.current_task()
        tasks.add(task)
        upstream = None
        try:
            if len(connections) >= 64:
                return
            state = route.current()
            # Store before await so route changes cannot leave an untracked old connection.
            connections[writer] = canonical(state)
            host, port = state["endpoint"].split(":")
            remote_reader, upstream = await asyncio.wait_for(asyncio.open_connection(host, int(port)), 1)
            if canonical(route.current()) != canonical(state) or writer.is_closing():
                return

            async def pump(source, destination):
                while data := await source.read(64 * 1024):
                    destination.write(data)
                    await destination.drain()
            pumps = [asyncio.create_task(pump(reader, upstream)),
                     asyncio.create_task(pump(remote_reader, writer))]
            try:
                done, _ = await asyncio.wait(pumps, return_when=asyncio.FIRST_COMPLETED)
                for complete in done:
                    complete.result()
            finally:
                for pump_task in pumps:
                    pump_task.cancel()
                await asyncio.gather(*pumps, return_exceptions=True)
        except (OSError, asyncio.TimeoutError, VerificationError):
            pass  # No raw frames, credentials or network diagnostics in logs.
        finally:
            connections.pop(writer, None)
            for stream in (writer, upstream):
                if stream is not None:
                    stream.close()
            for stream in (writer, upstream):
                if stream is not None:
                    try:
                        await stream.wait_closed()
                    except OSError:
                        pass
            tasks.discard(task)

    async def monitor():
        while not stopping.is_set():
            try:
                current = canonical(route.current())
                for writer, generation in list(connections.items()):
                    if generation != current:
                        writer.close()
            except (VerificationError, OSError, ValueError):
                # Fail closed if the route cannot be trusted.
                for writer in list(connections):
                    writer.close()
                stopping.set()
            await asyncio.sleep(0.01)

    server = await asyncio.start_server(accept, "127.0.0.1", 0, limit=64 * 1024)
    port = server.sockets[0].getsockname()[1]
    if port == 6767:
        server.close()
        await server.wait_closed()
        raise VerificationError("production_port_forbidden")
    print(canonical({"event": "listening", "address": f"127.0.0.1:{port}"}).decode(), flush=True)
    watcher = asyncio.create_task(monitor())
    try:
        await stopping.wait()
    finally:
        server.close()
        await server.wait_closed()
        watcher.cancel()
        await asyncio.gather(watcher, return_exceptions=True)
        for writer in list(connections):
            writer.close()
        for task in list(tasks):
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


def main(argv=None):
    parser = SafeArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    try:
        args = parser.parse_args(argv)
        asyncio.run(serve(args.root))
        return 0
    except (VerificationError, OSError, ValueError, KeyError, TypeError):
        print('{"status":"failed","error_code":"proxy_failed"}', flush=True)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
