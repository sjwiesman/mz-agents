"""Measures how many invocation credits one worker process should advertise.

    uv run python scripts/credit_bench.py
    uv run python scripts/credit_bench.py --scenarios local,fetch --credits 1,4,16

A worker process serves one WebSocket and runs bodies on a pool of as many threads as it has credits. The
runtime keeps `credits` invocations in flight on that connection, the most the worker granted, and starts the
next as each finishes. A body spins `body_us` of CPU, split evenly around `fetches` blocking fetches: each
sends `fetch`, and the runtime answers `values` after a lookup of `fetch_ms`, as phase 2 does. `rtt_ms`
delays every message by half of it, as a network between runtime and worker would.

Per (scenario, credits) it prints invocations per second and the p50 and p99 latency of one invocation, from
the runtime sending it to the answer arriving. After each scenario it prints the knee: the fewest credits
reaching 90% of the best throughput, against Little's law, the best throughput times the latency of one
invocation alone.

Every credit beyond the knee adds latency, not throughput: the invocation waits in the worker's queue, and
under phase 2 the runtime holds its read transaction and database connection open while it waits.
"""

from __future__ import annotations

import argparse
import asyncio
import concurrent.futures
import json
import multiprocessing
import socket
import statistics
import time
from typing import Any

SCENARIOS: dict[str, dict[str, float]] = {
    # The scenarios' median body (0.26 ms) with its snapshot already sent: transport and GIL bound.
    "local": {"body_us": 250, "fetches": 0, "fetch_ms": 0, "rtt_ms": 0},
    # Phase 2 on Materialize: one mid-round fetch at the scenarios' median lookup (6.2 ms).
    "fetch": {"body_us": 250, "fetches": 1, "fetch_ms": 6.2, "rtt_ms": 0},
    # Phase 2 with a dependent chain: three fetches per invocation.
    "chain": {"body_us": 250, "fetches": 3, "fetch_ms": 6.2, "rtt_ms": 0},
    # A worker 10 ms from the runtime, no fetches.
    "remote": {"body_us": 250, "fetches": 0, "fetch_ms": 0, "rtt_ms": 10},
    # A worker 10 ms away with one fetch.
    "remote_fetch": {"body_us": 250, "fetches": 1, "fetch_ms": 6.2, "rtt_ms": 10},
    # A body that rebuilds an agent framework's state, as `langchain_invoices` does (about 23 ms a round).
    "heavy": {"body_us": 20_000, "fetches": 0, "fetch_ms": 0, "rtt_ms": 0},
}


def _spin(us: float) -> None:
    """Burns `us` of this thread's CPU time, so threads waiting on the GIL do not count it."""
    end = time.thread_time() + us / 1e6
    while time.thread_time() < end:
        pass


def _serve(port: int, threads: int) -> None:
    """The worker: runs each `invoke` on a body thread, which blocks on each fetch until `values` arrives."""
    from websockets.asyncio.server import ServerConnection, serve

    pool = concurrent.futures.ThreadPoolExecutor(threads)

    async def handle(conn: ServerConnection) -> None:
        loop = asyncio.get_running_loop()
        waiting: dict[int, concurrent.futures.Future[None]] = {}
        tasks: set[asyncio.Task] = set()

        def body(i: int, body_us: float, fetches: int) -> None:
            part = body_us / (fetches + 1)
            for _ in range(fetches):
                _spin(part)
                answer: concurrent.futures.Future[None] = concurrent.futures.Future()
                waiting[i] = answer
                asyncio.run_coroutine_threadsafe(conn.send(json.dumps({"id": i, "fetch": ["k"]})), loop)
                answer.result()
            _spin(part)

        async def invoke(m: dict[str, Any]) -> None:
            await loop.run_in_executor(pool, body, m["id"], m["body_us"], m["fetches"])
            await conn.send(json.dumps({"id": m["id"], "done": True}))

        async for raw in conn:
            m = json.loads(raw)
            if "values" in m:
                waiting.pop(m["id"]).set_result(None)
                continue
            task = asyncio.create_task(invoke(m))
            tasks.add(task)
            task.add_done_callback(tasks.discard)

    async def main() -> None:
        async with serve(handle, "127.0.0.1", port, compression=None, max_size=None) as server:
            await server.serve_forever()

    asyncio.run(main())


async def _cell(ports: list[int], scenario: dict[str, float], credits: int, seconds: float) -> dict[str, float]:
    """Keeps `credits` invocations in flight on each worker connection for about `seconds` after a warm-up."""
    from websockets.asyncio.client import ClientConnection, connect

    half = scenario["rtt_ms"] / 2000
    fetch_s = scenario["fetch_ms"] / 1000
    done: dict[int, asyncio.Future[None]] = {}
    conns = [await connect(f"ws://127.0.0.1:{p}", compression=None, max_size=None) for p in ports]
    try:
        background: set[asyncio.Task] = set()

        def later(coro: Any) -> None:
            task = asyncio.create_task(coro)
            background.add(task)
            task.add_done_callback(background.discard)

        async def send(ws: ClientConnection, message: dict[str, Any]) -> None:
            if half:
                await asyncio.sleep(half)
            await ws.send(json.dumps(message))

        async def answer(ws: ClientConnection, i: int) -> None:
            if half:
                await asyncio.sleep(half)
            await asyncio.sleep(fetch_s)
            await send(ws, {"id": i, "values": {"k": 1}})

        async def arrive(m: dict[str, Any]) -> None:
            if half:
                await asyncio.sleep(half)
            done.pop(m["id"]).set_result(None)

        async def reader(ws: ClientConnection) -> None:
            async for raw in ws:
                m = json.loads(raw)
                later(answer(ws, m["id"]) if "fetch" in m else arrive(m))

        reads = [asyncio.create_task(reader(ws)) for ws in conns]
        next_id = 0
        latencies: list[float] = []

        async def one(ws: ClientConnection) -> None:
            nonlocal next_id
            next_id += 1
            i = next_id
            fut = asyncio.get_running_loop().create_future()
            done[i] = fut
            started = time.perf_counter()
            await send(ws, {"id": i, "invoke": {}, "body_us": scenario["body_us"], "fetches": int(scenario["fetches"])})
            await fut
            latencies.append(time.perf_counter() - started)

        async def slot(ws: ClientConnection, until: float) -> int:
            n = 0
            while time.perf_counter() < until:
                await one(ws)
                n += 1
            return n

        def slots(until: float) -> list[Any]:
            return [slot(ws, until) for ws in conns for _ in range(credits)]

        await asyncio.gather(*slots(time.perf_counter() + 0.3))  # Warm-up.
        latencies.clear()
        started = time.perf_counter()
        counts = await asyncio.gather(*slots(started + seconds))
        elapsed = time.perf_counter() - started
        for read in reads:
            read.cancel()
    finally:
        for ws in conns:
            await ws.close()
    latencies.sort()
    return {
        "per_s": round(sum(counts) / elapsed),
        "p50_ms": round(statistics.median(latencies) * 1000, 2),
        "p99_ms": round(latencies[min(len(latencies) - 1, int(0.99 * len(latencies)))] * 1000, 2),
    }


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--scenarios", default=",".join(SCENARIOS), help=f"of {', '.join(SCENARIOS)}")
    parser.add_argument("--credits", default="1,2,4,8,16,32,64,128", help="invocations in flight")
    parser.add_argument("--procs", type=int, default=1, help="worker processes, one connection each")
    parser.add_argument("--seconds", type=float, default=2.0, help="time per cell")
    parser.add_argument("--out", help="also write the results as JSON")
    args = parser.parse_args()
    credits = [int(c) for c in args.credits.split(",")]
    results: dict[str, Any] = {}
    for name in args.scenarios.split(","):
        scenario = SCENARIOS[name]
        print(f"\n{name}: {scenario}", flush=True)
        rows: dict[int, dict[str, float]] = {}
        for c in credits:
            ports = [_free_port() for _ in range(args.procs)]
            workers = [multiprocessing.Process(target=_serve, args=(p, c), daemon=True) for p in ports]
            for w in workers:
                w.start()
            time.sleep(0.5)
            try:
                rows[c] = asyncio.run(_cell(ports, scenario, c, args.seconds))
            finally:
                for w in workers:
                    w.terminate()
                    w.join()
            print(
                f"  credits {c:>4}/proc  {rows[c]['per_s']:>6}/s"
                f"  p50 {rows[c]['p50_ms']:>7} ms  p99 {rows[c]['p99_ms']:>7} ms"
            )
        best = max(r["per_s"] for r in rows.values())
        knee = min(c for c, r in rows.items() if r["per_s"] >= 0.9 * best)
        alone = rows[min(rows)]["p50_ms"] if min(rows) == 1 else None
        little = None if alone is None else round(best * alone / 1000, 1)
        print(f"  best {best}/s, knee {knee} credits, Little's law {little}", flush=True)
        results[name] = {"scenario": scenario, "rows": rows, "best": best, "knee": knee, "little": little}
    if args.out:
        with open(args.out, "w") as f:
            json.dump(results, f, indent=2)


if __name__ == "__main__":
    main()
