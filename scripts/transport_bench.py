"""Measures what one invocation costs over the worker connection.

    uv run python scripts/transport_bench.py

Every row runs the same invocation, `tests/protocol/blender/02-run1-pending-warm.json` on
`tests/sdk/blender_app.py`, and prints microseconds per invocation for each number of invocations in
flight.

in_process   one attempt of an `Invocation` run directly: the body and the protobuf codec, with no connection
websocket    a dispatcher and its listener in this process, and a worker (`Worker.run`) in a process of
             its own, as it would run beside a runtime: one `Invoke` out and one `RoundResult` back each
"""

from __future__ import annotations

import argparse
import asyncio
import json
import multiprocessing as mp
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))  # tests.sdk.blender_app is not installed.

FIXTURE = ROOT / "tests/protocol/blender/02-run1-pending-warm.json"
WARMUP = 200


def _invoke() -> bytes:
    return bytes.fromhex(json.loads(FIXTURE.read_text())["wire"]["request"])


def _serve_worker(url: str) -> None:
    from mz_workflows.sdk.worker import Worker
    from tests.sdk import blender_app

    asyncio.run(Worker(blender_app.ENDPOINT).run(url, backoff=0.05))


def _in_process(n: int) -> float:
    from mz_workflows.protocol import InvokeResponse
    from mz_workflows.protocol.v2 import codec, pb
    from mz_workflows.sdk.invoke import Invocation
    from tests.sdk import blender_app

    data = _invoke()

    def one() -> bytes:
        answer = Invocation(blender_app.ENDPOINT, codec.invoke_request(pb.Invoke.FromString(data))).attempt()
        assert isinstance(answer, InvokeResponse)
        return codec.round_result(answer).SerializeToString()

    for _ in range(WARMUP):
        one()
    started = time.perf_counter()
    for _ in range(n):
        one()
    return (time.perf_counter() - started) / n * 1e6


async def _websocket(in_flights: list[int], n: int) -> dict[int, float]:
    from mz_workflows.protocol.v2 import pb
    from mz_workflows.runtime.dispatch import Dispatcher, Kind
    from mz_workflows.runtime.listener import listen, port_of
    from mz_workflows.runtime.registry import Registry
    from tests.sdk import blender_app

    pool = blender_app.CODE_VERSION
    dispatcher = Dispatcher(Registry([blender_app.ENDPOINT.manifest()]).pool_of)
    server = await listen(dispatcher, "127.0.0.1", 0)
    worker = mp.get_context("spawn").Process(
        target=_serve_worker, args=(f"ws://127.0.0.1:{port_of(server)}/connect",), daemon=True
    )
    worker.start()
    message = pb.Invoke.FromString(_invoke())
    try:
        while not dispatcher.connected(pool):
            await asyncio.sleep(0.01)

        async def one(gate: asyncio.Semaphore) -> None:
            async with gate:
                lease = await dispatcher.lease(pool, Kind.INVOKE)
                assert lease is not None
                result = await dispatcher.send(lease, message)
                assert result.status == pb.RoundResult.PENDING, result

        out: dict[int, float] = {}
        for in_flight in in_flights:
            gate = asyncio.Semaphore(in_flight)
            await asyncio.gather(*[one(gate) for _ in range(WARMUP)])
            started = time.perf_counter()
            await asyncio.gather(*[one(gate) for _ in range(n)])
            out[in_flight] = (time.perf_counter() - started) / n * 1e6
        return out
    finally:
        worker.terminate()
        server.close()
        await dispatcher.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--invocations", type=int, default=3000, help="invocations per measurement")
    parser.add_argument("--in-flight", default="1,4", help="invocations in flight, comma-separated")
    parser.add_argument("--out", type=Path, help="also write the results as JSON")
    args = parser.parse_args()
    in_flights = [int(f) for f in args.in_flight.split(",")]
    results: dict[str, dict[str, float]] = {"in_process": {"1": _in_process(args.invocations)}}
    measured = asyncio.run(_websocket(in_flights, args.invocations))
    results["websocket"] = {str(f): us for f, us in measured.items()}
    width = max(len(name) for name in results)
    print(f"{'':{width}}  " + "  ".join(f"{f:>4} in flight" for f in in_flights))
    for name, row in results.items():
        cells = "  ".join(f"{row[str(f)]:>14.0f}" if str(f) in row else f"{'':>14}" for f in in_flights)
        print(f"{name:{width}}  {cells}")
    if args.out:
        args.out.write_text(json.dumps(results, indent=2) + "\n")


if __name__ == "__main__":
    main()
