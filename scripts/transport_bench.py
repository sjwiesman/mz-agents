"""Measures what one invocation costs over each candidate runtime-to-endpoint transport.

    uv run python scripts/transport_bench.py

Every row runs the same invocation, `tests/protocol/blender/03-run1-r3-pending.json` on
`tests/sdk/blender_app.py`, and prints microseconds per invocation for each (batch size, requests in
flight) pair. The endpoint of each transport runs in its own process, as it would beside a runtime.

in_process          `invoke_batch` called directly: the body alone
in_process_json     the same, with the batch and its results written and parsed as JSON
http                httpx to the endpoint's Starlette app under uvicorn: today's transport
grpc_unary          one grpc.aio unary call per batch, the JSON batch as its bytes
grpc_stream         one grpc.aio bidirectional stream, one message per batch, answered by request ID
tcp_stream          length-prefixed frames on one asyncio TCP connection, answered by request ID
websocket           one `websockets` connection, one binary message per batch, answered by request ID
websocket_drain     the same messages, but the server takes every message already received in one go and runs
                    them in one hop off the event loop, answering each as its own message

The gRPC rows need grpcio (a dev dependency) and are left out without it. Each stream server runs each
batch on the default executor, as the HTTP endpoint does, so all rows pay the same hop off the event loop.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import multiprocessing as mp
import socket
import struct
import sys
import time
from collections.abc import Awaitable, Callable, Coroutine
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))  # tests.sdk.blender_app is not installed.

FIXTURE = ROOT / "tests/protocol/blender/03-run1-r3-pending.json"
SHAPES = "1x1,1x4,16x1,16x4"  # (batch size)x(batches in flight)
WARMUP = 50


def _request() -> dict[str, Any]:
    return json.loads(FIXTURE.read_text())["request"]


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _answer(body: bytes) -> bytes:
    """Runs a `{"id", "requests"}` batch and returns `{"id", "results"}`, both JSON."""
    from mz_workflows.protocol import wire
    from mz_workflows.sdk.invoke import invoke_batch
    from tests.sdk import blender_app

    m = wire.loads(body)
    return wire.dumps({"id": m["id"], "results": invoke_batch(blender_app.ENDPOINT, m["requests"], None)}).encode()


def _serve_http(port: int) -> None:
    import uvicorn

    from tests.sdk import blender_app

    uvicorn.run(blender_app.ENDPOINT.app(), host="127.0.0.1", port=port, log_level="error")


def _serve_websocket(port: int) -> None:
    from websockets.asyncio.server import ServerConnection, serve

    async def handle(conn: ServerConnection) -> None:
        loop = asyncio.get_running_loop()

        async def answer(body: bytes) -> None:
            await conn.send(await loop.run_in_executor(None, _answer, body))

        running: set[asyncio.Task] = set()
        async for body in conn:
            task = asyncio.create_task(answer(body if isinstance(body, bytes) else body.encode()))
            running.add(task)
            task.add_done_callback(running.discard)

    async def main() -> None:
        async with serve(handle, "127.0.0.1", port, compression=None, max_size=None) as server:
            await server.serve_forever()

    asyncio.run(main())


def _serve_websocket_drain(port: int) -> None:
    from websockets.asyncio.server import ServerConnection, serve

    def answer_all(bodies: list[bytes]) -> list[bytes]:
        return [_answer(b) for b in bodies]

    async def handle(conn: ServerConnection) -> None:
        loop = asyncio.get_running_loop()
        inbox: asyncio.Queue[bytes] = asyncio.Queue()

        async def receive() -> None:
            async for body in conn:
                inbox.put_nowait(body if isinstance(body, bytes) else body.encode())

        receiving = asyncio.create_task(receive())
        try:
            while True:
                bodies = [await inbox.get()]
                while not inbox.empty():
                    bodies.append(inbox.get_nowait())
                for out in await loop.run_in_executor(None, answer_all, bodies):
                    await conn.send(out)
        finally:
            receiving.cancel()

    async def main() -> None:
        async with serve(handle, "127.0.0.1", port, compression=None, max_size=None) as server:
            await server.serve_forever()

    asyncio.run(main())


def _serve_tcp(port: int) -> None:
    async def handle(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
        loop = asyncio.get_running_loop()
        try:
            while True:
                (n,) = struct.unpack(">I", await r.readexactly(4))
                body = await r.readexactly(n)
                out = await loop.run_in_executor(None, _answer, body)
                w.write(struct.pack(">I", len(out)) + out)
        except asyncio.IncompleteReadError:
            pass

    async def main() -> None:
        server = await asyncio.start_server(handle, "127.0.0.1", port)
        await server.serve_forever()

    asyncio.run(main())


def _serve_grpc(port: int) -> None:
    import grpc

    def same(b: bytes) -> bytes:
        return b

    async def unary(body: bytes, _ctx: Any) -> bytes:
        return await asyncio.get_running_loop().run_in_executor(None, _answer, body)

    async def stream(requests: Any, _ctx: Any) -> Any:
        loop = asyncio.get_running_loop()
        answers: asyncio.Queue[asyncio.Future[bytes]] = asyncio.Queue()

        async def read() -> None:
            async for body in requests:
                f = loop.run_in_executor(None, _answer, body)
                f.add_done_callback(answers.put_nowait)

        reading = asyncio.ensure_future(read())
        while not (reading.done() and answers.empty()):
            getting = asyncio.ensure_future(answers.get())
            await asyncio.wait({getting, reading}, return_when=asyncio.FIRST_COMPLETED)
            if getting.done():
                yield getting.result().result()
            else:
                getting.cancel()

    async def main() -> None:
        server = grpc.aio.server()
        handler = grpc.method_handlers_generic_handler(
            "bench.Endpoint",
            {
                "Invoke": grpc.unary_unary_rpc_method_handler(unary, same, same),
                "Session": grpc.stream_stream_rpc_method_handler(stream, same, same),
            },
        )
        server.add_generic_rpc_handlers((handler,))
        server.add_insecure_port(f"127.0.0.1:{port}")
        await server.start()
        await server.wait_for_termination()

    asyncio.run(main())


async def _drive(
    send: Callable[[int, list[dict[str, Any]]], Awaitable[bytes]], batch: int, in_flight: int, n: int
) -> float:
    """Sends `n` invocations as batches of `batch`, `in_flight` at a time, and returns µs per invocation.
    `send` writes the batch in its transport's envelope, under request ID `i`, and returns the answer's bytes."""
    from mz_workflows.protocol import wire

    req = _request()
    gate = asyncio.Semaphore(in_flight)
    counter = iter(range(1, 10**9))

    async def one() -> None:
        async with gate:
            i = next(counter)
            wire.loads(await send(i, [req] * batch))

    for _ in range(WARMUP):
        await one()
    batches = max(1, n // batch)
    started = time.perf_counter()
    await asyncio.gather(*[one() for _ in range(batches)])
    return (time.perf_counter() - started) / (batches * batch) * 1e6


async def _http(port: int, batch: int, in_flight: int, n: int) -> float:
    import httpx

    from mz_workflows.protocol import wire

    headers = {"Mz-Agents-Protocol": "1", "content-type": "application/json"}
    async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", headers=headers) as client:

        async def send(_i: int, requests: list[dict[str, Any]]) -> bytes:
            r = await client.post("/invoke", content=wire.dumps({"protocol": 1, "requests": requests}))
            r.raise_for_status()
            return r.content

        return await _drive(send, batch, in_flight, n)


async def _framed(
    read: Callable[[], Awaitable[bytes]], write: Callable[[bytes], Awaitable[None]], batch: int, in_flight: int, n: int
) -> float:
    """Drives a stream whose answers carry the `id` of the request they answer, in any order."""
    from mz_workflows.protocol import wire

    waiting: dict[int, asyncio.Future[bytes]] = {}

    async def reader() -> None:
        while True:
            out = await read()
            waiting.pop(wire.loads(out)["id"]).set_result(out)

    reading = asyncio.create_task(reader())

    async def send(i: int, requests: list[dict[str, Any]]) -> bytes:
        waiting[i] = asyncio.get_running_loop().create_future()
        await write(wire.dumps({"id": i, "requests": requests}).encode())
        return await waiting[i]

    try:
        return await _drive(send, batch, in_flight, n)
    finally:
        reading.cancel()


async def _websocket(port: int, batch: int, in_flight: int, n: int) -> float:
    from websockets.asyncio.client import connect

    async with connect(f"ws://127.0.0.1:{port}", compression=None, max_size=None) as conn:

        async def read() -> bytes:
            out = await conn.recv()
            return out if isinstance(out, bytes) else out.encode()

        async def write(body: bytes) -> None:
            await conn.send(body)

        return await _framed(read, write, batch, in_flight, n)


async def _tcp(port: int, batch: int, in_flight: int, n: int) -> float:
    r, w = await asyncio.open_connection("127.0.0.1", port)

    async def read() -> bytes:
        (size,) = struct.unpack(">I", await r.readexactly(4))
        return await r.readexactly(size)

    async def write(body: bytes) -> None:
        w.write(struct.pack(">I", len(body)) + body)

    try:
        return await _framed(read, write, batch, in_flight, n)
    finally:
        w.close()


async def _grpc_unary(port: int, batch: int, in_flight: int, n: int) -> float:
    import grpc

    from mz_workflows.protocol import wire

    async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
        call = channel.unary_unary("/bench.Endpoint/Invoke")

        async def send(i: int, requests: list[dict[str, Any]]) -> bytes:
            return await call(wire.dumps({"id": i, "requests": requests}).encode())

        return await _drive(send, batch, in_flight, n)


async def _grpc_stream(port: int, batch: int, in_flight: int, n: int) -> float:
    import grpc

    async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
        call = channel.stream_stream("/bench.Endpoint/Session")()

        async def read() -> bytes:
            return await call.read()

        try:
            return await _framed(read, call.write, batch, in_flight, n)
        finally:
            await call.done_writing()


def _in_process(json_both_ways: bool, n: int) -> float:
    from mz_workflows.protocol import wire
    from mz_workflows.sdk.invoke import invoke_batch
    from tests.sdk import blender_app

    req = _request()
    body = wire.dumps({"protocol": 1, "id": 1, "requests": [req]}).encode()
    for _ in range(WARMUP):
        invoke_batch(blender_app.ENDPOINT, [req], None)
    started = time.perf_counter()
    for _ in range(n):
        if json_both_ways:
            wire.loads(_answer(body))
        else:
            invoke_batch(blender_app.ENDPOINT, [req], None)
    return (time.perf_counter() - started) / n * 1e6


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--invocations", type=int, default=3000, help="invocations per measurement")
    parser.add_argument("--shapes", default=SHAPES, help="(batch size)x(batches in flight), comma-separated")
    parser.add_argument("--transports", help="only these transports, comma-separated")
    parser.add_argument("--out", type=Path, help="also write the results as JSON")
    args = parser.parse_args()
    shapes = [s.strip() for s in args.shapes.split(",")]
    pairs = [(int(b), int(f)) for b, f in (s.split("x") for s in shapes)]

    try:
        import grpc  # noqa: F401
    except ImportError:
        has_grpc = False
    else:
        has_grpc = True

    transports: dict[str, tuple[Callable[[int], None], Callable[..., Coroutine[Any, Any, float]]]] = {
        "http": (_serve_http, _http),
        "tcp_stream": (_serve_tcp, _tcp),
        "websocket": (_serve_websocket, _websocket),
        "websocket_drain": (_serve_websocket_drain, _websocket),
    }
    if has_grpc:
        transports["grpc_unary"] = (_serve_grpc, _grpc_unary)
        transports["grpc_stream"] = (_serve_grpc, _grpc_stream)
    if args.transports:
        wanted = args.transports.split(",")
        transports = {k: v for k, v in transports.items() if k in wanted}

    results: dict[str, dict[str, float]] = {
        "in_process": {"1x1": _in_process(False, args.invocations)},
        "in_process_json": {"1x1": _in_process(True, args.invocations)},
    }
    ctx = mp.get_context("spawn")
    servers: dict[Callable[[int], None], int] = {}
    processes = []
    for serve, _ in transports.values():
        if serve not in servers:
            servers[serve] = _free_port()
            p = ctx.Process(target=serve, args=(servers[serve],), daemon=True)
            p.start()
            processes.append(p)
    time.sleep(3)  # Each server binds and imports the endpoint.
    try:
        for name, (serve, drive) in transports.items():
            results[name] = {f"{b}x{f}": asyncio.run(drive(servers[serve], b, f, args.invocations)) for b, f in pairs}
    finally:
        for p in processes:
            p.terminate()

    print(f"µs per invocation, by (batch size)x(batches in flight); {args.invocations} invocations each")
    print(f"{'transport':<16}" + "".join(f"{s:>9}" for s in shapes))
    for name, row in results.items():
        print(f"{name:<16}" + "".join(f"{row[s]:>9.0f}" if s in row else f"{'':>9}" for s in shapes))
    if not has_grpc:
        print("(gRPC rows need grpcio, which the dev dependency group installs)")
    if args.out:
        args.out.write_text(json.dumps({"invocations": args.invocations, "us_per_invocation": results}, indent=2))


if __name__ == "__main__":
    main()
